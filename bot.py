"""Pocket Option EMA + MACD + ZigZag + candle confirmation alert bot. Informational only; never places trades.
OTC only: EMA 50/150, MACD 12/26/9, confirmed ZigZag market structure and candle confirmation use completed 10-second candles.
Install: pip install requests
Railway start command: python bot_ema_zigzag_10s.py
"""
import os, sys, csv, time, json, threading, logging
from collections import defaultdict, deque
from datetime import datetime, timezone
import requests

# ---------------- SETTINGS ----------------
API_KEY = os.getenv('OTCHARTS_API_KEY') or os.getenv('OTC_API_KEY', '')
TG_TOKEN = os.getenv('BOT_TOKEN') or os.getenv('TG_TOKEN') or os.getenv('TELEGRAM_BOT_TOKEN', '')
CHAT_ID = os.getenv('ALERT_CHAT_ID') or os.getenv('TG_CHAT_ID') or os.getenv('CHAT_ID', '')
BASE_URL = os.getenv('OTCHARTS_BASE_URL', 'https://otcharts.com').rstrip('/')

DEFAULT_PAIRS = 'EURUSD,GBPUSD,AUDUSD,USDJPY,USDCAD,USDCHF,NZDUSD,EURGBP,EURJPY,GBPJPY'
BASE_PAIRS = [x.strip().upper().replace('/', '').replace('-', '') for x in os.getenv('PAIRS', DEFAULT_PAIRS).split(',') if x.strip()]
BASE_PAIRS = list(dict.fromkeys(BASE_PAIRS))[:10]
OTC_SYMBOLS = [x + '_otc' for x in BASE_PAIRS]
FOREX_SYMBOLS = BASE_PAIRS[:]

# --- Strategy: MACD crossover + EMA trend + confirmed ZigZag structure + candle confirmation ---
EMA_FAST = 50
EMA_SLOW = 150
EMA_MIN_GAP_PIPS = float(os.getenv('EMA_MIN_GAP_PIPS', '0.5'))  # reject flat/weak EMA separation
ZIGZAG_DEPTH = 1  # confirm each ZigZag pivot after one completed candle to its right
MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9
MIN_CANDLE_BODY_RATIO = float(os.getenv('MIN_CANDLE_BODY_RATIO', '0.70'))
MIN_CANDLE_RANGE_RATIO = float(os.getenv('MIN_CANDLE_RANGE_RATIO', '1.50'))
CANDLE_CLOSE_EDGE_RATIO = 0.15  # max wick on the closing side, as a share of the range
MIN_BREAKOUT_RATIO = float(os.getenv('MIN_BREAKOUT_RATIO', '0.20'))  # breakout distance / avg range of 10 candles
# Strategy 2: SMA 20 + RSI
MA_RSI_ENABLED = os.getenv('MA_RSI_ENABLED', '1') == '1'
MA_PERIOD = 20
RSI_PERIOD = 14
MA_TF = 300  # strategy 2 candles: 5 minutes
MA_EXPIRY = int(os.getenv('MA_EXPIRY_SECONDS', '300'))
MA_MAX_SIGNAL_AGE = 30  # seconds after the 5m candle closes
RSI_CROSS_LOOKBACK = 1  # RSI must cross 50 on the signal candle itself
MA_MACD_MIN_HIST_PIPS = float(os.getenv('MA_MACD_MIN_HIST_PIPS', '0.02'))  # strategy 2 crossover strength
MACD_MIN_PEAK_PIPS = float(os.getenv('MACD_MIN_PEAK_PIPS', '0.5'))  # how high/low MACD must reach before the cross
MACD_PEAK_LOOKBACK = 12  # candles searched for that peak/bottom
MACD_MIN_HIST_PIPS = float(os.getenv('MACD_MIN_HIST_PIPS', '0.08'))  # minimum crossover strength
EMA_TOUCH_TOLERANCE_PIPS = float(os.getenv('EMA_TOUCH_TOLERANCE_PIPS', '0.2'))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))


SIGNAL_LOG = os.getenv('SIGNAL_LOG', 'signals_two_strategies_v12.csv')              # use a Railway Volume path (e.g. /data/signals.csv) to keep it
PAYOUT_ASSUMED = float(os.getenv('PAYOUT_ASSUMED', '0.85'))      # only used to print the break-even win rate


SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-EMA-ZigZag-Alerts/1.0'})
LOCK = threading.RLock()
CANDLES = {'otc': defaultdict(lambda: deque(maxlen=800)), 'forex': defaultdict(lambda: deque(maxlen=800))}
LIVE_BUCKETS = defaultdict(dict)
LAST_ALERT = {}
LAST_PROCESSED = {}
LAST_TICK = {}
STOP = threading.Event()
FOREX_ENABLED = False
DIAG_COUNTS = defaultdict(lambda: defaultdict(int))
LAST_REJECT = {}
BACKFILL = {}  # symbol -> history repair pending; no signals while present
PENDING = []
RESULTS = []

class Redact(logging.Filter):
    """Never let the Telegram token / API key reach the logs (requests errors contain the full URL)."""
    def filter(self, record):
        msg = record.getMessage()
        for secret in (TG_TOKEN, API_KEY):
            if secret:
                msg = msg.replace(secret, '***')
        record.msg, record.args = msg, ()
        return True


_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
_handler.addFilter(Redact())
logging.basicConfig(level=logging.INFO, handlers=[_handler])
logging.getLogger('urllib3').setLevel(logging.WARNING)
log = logging.getLogger('ema-zigzag-bot')


def pip_size(symbol):
    return 0.01 if 'JPY' in symbol else 0.0001


def dec(symbol):
    return 3 if 'JPY' in symbol else 5


def api_get(path, params=None, timeout=20, stream=False):
    r = SESSION.get(BASE_URL + path, params=params, timeout=timeout, stream=stream)
    if not r.ok:
        try: detail = r.json()
        except Exception: detail = r.text[:300]
        raise RuntimeError(f'OTCharts HTTP {r.status_code}: {detail}')
    return r


def telegram(method, payload=None, timeout=15):
    if not TG_TOKEN:
        return None
    r = requests.post(f'https://api.telegram.org/bot{TG_TOKEN}/{method}', json=payload or {}, timeout=timeout)
    r.raise_for_status()
    data = r.json()
    if not data.get('ok'):
        raise RuntimeError(data.get('description', 'Telegram error'))
    return data.get('result')


def send(text):
    log.info(text.replace('\n', ' | '))
    if TG_TOKEN and CHAT_ID:
        try: telegram('sendMessage', {'chat_id': CHAT_ID, 'text': text})
        except Exception as e: log.warning('Telegram send failed: %s', type(e).__name__)


def parse_candle(row, venue):
    t = float(row.get('time', 0))
    # Pocket Option OTC candles use broker clock UTC+2 in OTCharts.
    if venue == 'otc': t -= 7200
    return {'time': int(t), 'open': float(row['open']), 'high': float(row['high']),
            'low': float(row['low']), 'close': float(row['close'])}


def seed_history(venue, symbol, tf, limit=450):
    data = api_get('/v1/candles', {'venue': venue, 'symbol': symbol, 'tf': tf, 'limit': limit}).json()
    rows = data.get('candles') or data.get('data') or []
    parsed = [parse_candle(x, venue) for x in rows]
    with LOCK:
        q = CANDLES[venue][symbol]
        q.clear()
        for c in parsed: q.append(c)
    log.info('Warm-up %s %s: %s candles', venue, symbol, len(parsed))


def fetch_10s_history(symbol):
    """Build completed 10s candles from 5s history (both halves required)."""
    data = api_get('/v1/candles', {'venue': 'otc', 'symbol': symbol, 'tf': 5, 'limit': 500}).json()
    grouped = defaultdict(dict)
    for x in data.get('candles') or []:
        c = parse_candle(x, 'otc')
        grouped[c['time'] // 10 * 10][c['time']] = c
    out = []
    now = time.time()
    for b, parts in sorted(grouped.items()):
        if sorted(parts) != [b, b + 5] or b + 10 > now:  # incomplete or still forming
            continue
        a, z = parts[b], parts[b + 5]
        out.append({'time': b, 'open': a['open'], 'high': max(a['high'], z['high']),
                    'low': min(a['low'], z['low']), 'close': z['close']})
    return out


def merge_candles(symbol, candles, overwrite):
    """Merge by time: keeps the queue sorted with no duplicates."""
    with LOCK:
        q = CANDLES['otc'][symbol]
        by_time = {c['time']: c for c in q}
        for c in candles:
            if overwrite or c['time'] not in by_time:
                by_time[c['time']] = c
        q.clear()
        q.extend(by_time[t] for t in sorted(by_time))


def mark_stream_restart():
    """After a (re)connect the first candle of every pair is partial and there may be a gap."""
    with LOCK:
        for sym in OTC_SYMBOLS:
            LIVE_BUCKETS[sym].clear()
            BACKFILL[sym] = {'due': None, 'need': None, 'tries': 0}


def backfill_loop():
    while not STOP.is_set():
        with LOCK:
            due = [(s, j) for s, j in BACKFILL.items() if j['due'] is not None and time.time() >= j['due']]
        for sym, job in due:
            try:
                rows = fetch_10s_history(sym)
                # History is the complete record, so it also repairs candles cut by a disconnect.
                merge_candles(sym, rows, overwrite=True)
                ok = any(c['time'] == job['need'] for c in rows)
            except Exception as e:
                log.warning('Backfill %s failed: %s', sym, e)
                ok = False
            with LOCK:
                if BACKFILL.get(sym) is not job:   # stream restarted meanwhile
                    continue
                job['tries'] += 1
                if ok or job['tries'] >= 5:
                    del BACKFILL[sym]
                    log.info('Backfill %s %s', sym, 'done' if ok else 'gave up')
                else:
                    job['due'] = time.time() + 5 * job['tries']
        STOP.wait(1)


def add_tick(symbol, raw_time, price):
    # OTCharts Pocket Option feed clock is UTC+2; convert to UTC bucket.
    ts = int(float(raw_time)) - 7200
    LAST_TICK[symbol] = ts
    bucket = ts // 10 * 10
    with LOCK:
        cur = LIVE_BUCKETS[symbol].get('current')
        if cur is None:
            LIVE_BUCKETS[symbol]['current'] = {'time': bucket, 'open': price, 'high': price, 'low': price, 'close': price, 'partial': True}
            return
        if bucket < cur['time']:
            return
        if bucket == cur['time']:
            cur['high'] = max(cur['high'], price); cur['low'] = min(cur['low'], price); cur['close'] = price
            return
        # Append the last completed bucket even if the feed skipped one or more
        # intervals. Missing intervals are never fabricated.
        if cur.get('partial'):
            # Joined mid-candle: take this candle from history instead.
            if symbol in BACKFILL:
                BACKFILL[symbol].update(due=time.time() + 3, need=cur['time'])
        else:
            merge_candles(symbol, [cur.copy()], overwrite=True)
        LIVE_BUCKETS[symbol]['current'] = {'time': bucket, 'open': price, 'high': price, 'low': price, 'close': price}


def otc_stream_loop():
    symbols = ','.join(OTC_SYMBOLS)
    while not STOP.is_set():
        try:
            log.info('Opening OTC live stream for %d symbols', len(OTC_SYMBOLS))
            r = api_get('/v1/stream', {'venue': 'otc', 'symbol': symbols}, timeout=(15, 45), stream=True)
            event = None
            mark_stream_restart()
            for raw in r.iter_lines(decode_unicode=True):
                if STOP.is_set(): break
                if not raw: event = None; continue
                if raw.startswith('event:'):
                    event = raw.split(':', 1)[1].strip(); continue
                if raw.startswith('data:'):
                    try: payload = json.loads(raw.split(':', 1)[1].strip())
                    except Exception: continue
                    if event == 'tick' or ('price' in payload and 'symbol' in payload and 'time' in payload):
                        sym = payload.get('symbol')
                        if sym in OTC_SYMBOLS:
                            add_tick(sym, payload['time'], float(payload['price']))
                    elif event in ('closed', 'dropped', 'replaced'):
                        log.warning('OTC stream %s: %s', event, payload)
            r.close()
        except Exception as e:
            log.warning('OTC stream reconnect: %s', e)
        STOP.wait(3)


def forex_poll_loop():
    # One request per real-market pair per minute; do not poll candle history more frequently.
    if not FOREX_ENABLED:
        return
    while not STOP.is_set():
        now = time.time()
        # poll shortly after each minute closes
        delay = 2 - (now % 60)
        if delay > 0: STOP.wait(delay)
        for sym in FOREX_SYMBOLS:
            if STOP.is_set(): break
            try:
                data = api_get('/v1/candles', {'venue': 'forex', 'symbol': sym, 'tf': 60, 'limit': 400}).json()
                rows = data.get('candles') or data.get('data') or []
                parsed = [parse_candle(x, 'forex') for x in rows]
                with LOCK:
                    q = CANDLES['forex'][sym]
                    for c in parsed:
                        if not q or c['time'] > q[-1]['time']:
                            q.append(c)
                        elif c['time'] == q[-1]['time']:
                            q[-1] = c
                if not rows: log.warning('No forex candles for %s', sym)
            except Exception as e:
                log.warning('Forex %s fetch failed: %s', sym, e)
        # keep the loop aligned; 10 pairs x 1 request per minute


def aggregate(rows, bucket_sec, tf):
    """Merge candles of length tf into completed candles of length bucket_sec."""
    out, cur = [], None
    for c in rows:
        b = c['time'] // bucket_sec * bucket_sec
        if cur is None or cur['time'] != b:
            if cur is not None:
                out.append(cur)
            cur = {'time': b, 'open': c['open'], 'high': c['high'], 'low': c['low'], 'close': c['close']}
        else:
            cur['high'] = max(cur['high'], c['high'])
            cur['low'] = min(cur['low'], c['low'])
            cur['close'] = c['close']
    # keep the last bucket only if its final source candle closes the bucket
    if cur is not None and rows[-1]['time'] + tf >= cur['time'] + bucket_sec:
        out.append(cur)
    return out


def ema(vals, n):
    k = 2.0 / (n + 1)
    e = vals[0]
    out = [e]
    for v in vals[1:]:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def trend_state(rows, symbol, venue, min_pips=EMA_MIN_GAP_PIPS):
    """Trend requires EMA 50/150 separation of at least the configured pip threshold."""
    if venue != 'otc' or len(rows) < EMA_SLOW + 5:
        return 'RANGE', 0.0
    closes = [c['close'] for c in rows]
    fast, slow = ema(closes, EMA_FAST), ema(closes, EMA_SLOW)
    gap = (fast[-1] - slow[-1]) / pip_size(symbol)
    if abs(gap) < min_pips:
        return 'RANGE', gap
    if fast[-1] > slow[-1]:
        return 'UP', gap
    if fast[-1] < slow[-1]:
        return 'DOWN', gap
    return 'RANGE', gap


def zigzag_pivots(rows, depth=ZIGZAG_DEPTH):
    """Return confirmed ZigZag pivots only. With depth=1, a pivot is usable after one candle closes to its right."""
    if depth < 1 or len(rows) < 2 * depth + 5:
        return []
    pivots = []
    # The last `depth` candles cannot confirm a pivot yet, so they are deliberately excluded.
    for i in range(depth, len(rows) - depth):
        window = rows[i - depth:i + depth + 1]
        high = rows[i]['high']
        low = rows[i]['low']
        is_high = high == max(c['high'] for c in window) and sum(c['high'] == high for c in window) == 1
        is_low = low == min(c['low'] for c in window) and sum(c['low'] == low for c in window) == 1
        if is_high == is_low:  # neither pivot, or an ambiguous outside candle
            continue
        pivot = {'type': 'H' if is_high else 'L', 'price': high if is_high else low,
                 'index': i, 'time': rows[i]['time']}
        if pivots and pivots[-1]['type'] == pivot['type']:
            # Keep only the more extreme point when consecutive pivots have the same type.
            more_extreme = (pivot['price'] > pivots[-1]['price']) if pivot['type'] == 'H' else (pivot['price'] < pivots[-1]['price'])
            if more_extreme:
                pivots[-1] = pivot
        else:
            pivots.append(pivot)
    return pivots


def zigzag_structure(rows):
    """Bullish = higher high + higher low; bearish = lower high + lower low, using confirmed pivots."""
    pivots = zigzag_pivots(rows)
    if len(pivots) < 4:
        return 'UNCONFIRMED', pivots
    last4 = pivots[-4:]
    types = ''.join(p['type'] for p in last4)
    if types not in ('LHLH', 'HLHL'):
        return 'RANGE', pivots
    highs = [p['price'] for p in last4 if p['type'] == 'H']
    lows = [p['price'] for p in last4 if p['type'] == 'L']
    if len(highs) == 2 and len(lows) == 2:
        if highs[1] > highs[0] and lows[1] > lows[0]:
            return 'UP', pivots
        if highs[1] < highs[0] and lows[1] < lows[0]:
            return 'DOWN', pivots
    return 'RANGE', pivots


def macd_values(rows):
    closes = [c['close'] for c in rows]
    if len(closes) < MACD_SLOW + MACD_SIGNAL + 5:
        return None, None, None
    fast, slow = ema(closes, MACD_FAST), ema(closes, MACD_SLOW)
    line = [a - b for a, b in zip(fast, slow)]
    sig = ema(line, MACD_SIGNAL)
    return line[-1], sig[-1], line[-1] - sig[-1]


def candle_shape(candle, prev, direction):
    """Marubozu-like (body 75%+) or engulfing the previous opposite-colour body. '' = neither."""
    o, c, po, pc = candle['open'], candle['close'], prev['open'], prev['close']
    span = candle['high'] - candle['low']
    down = direction == 'PUT'
    if span <= 0 or (c >= o if down else c <= o):
        return ''
    opposite = pc > po if down else pc < po
    engulf = opposite and (o >= pc and c <= po if down else o <= pc and c >= po)
    if engulf:
        return 'ابتلاعية هابطة' if down else 'ابتلاعية صاعدة'
    if abs(c - o) / span >= 0.75 - 1e-6:
        return 'ماروبوزو هابطة' if down else 'ماروبوزو صاعدة'
    return ''


def candle_confirmation(candle, previous_rows, direction):
    """Return (failed_reasons, body_pct, range_ratio). No failed reasons = confirmed."""
    span = candle['high'] - candle['low']
    if span <= 0 or len(previous_rows) < 10:
        return ['candle_invalid'], 0.0, 0.0
    body = abs(candle['close'] - candle['open']) / span
    # Average range of the 10 candles before the signal candle (flat candles included).
    avg = sum(c['high'] - c['low'] for c in previous_rows[-10:]) / 10
    relative = span / avg if avg > 0 else 0.0
    prev = previous_rows[-1]
    eps = 1e-6  # float tolerance for exact 60% / 1.20x values
    failed = []
    if direction == 'CALL':
        if candle['close'] <= prev['high']: failed.append('no_breakout_high')
        elif candle['close'] - prev['high'] < MIN_BREAKOUT_RATIO * avg - 1e-9: failed.append('weak_breakout')
        if candle['close'] <= candle['open']: failed.append('candle_wrong_color')
        if (candle['high'] - candle['close']) / span > CANDLE_CLOSE_EDGE_RATIO + eps: failed.append('close_far_from_edge')
    else:
        if candle['close'] >= prev['low']: failed.append('no_breakout_low')
        elif prev['low'] - candle['close'] < MIN_BREAKOUT_RATIO * avg - 1e-9: failed.append('weak_breakout')
        if candle['close'] >= candle['open']: failed.append('candle_wrong_color')
        if (candle['close'] - candle['low']) / span > CANDLE_CLOSE_EDGE_RATIO + eps: failed.append('close_far_from_edge')
    if not candle_shape(candle, prev, direction): failed.append('weak_shape')
    if body < MIN_CANDLE_BODY_RATIO - eps: failed.append('weak_body')
    if relative < MIN_CANDLE_RANGE_RATIO - eps: failed.append('small_range')
    return failed, body * 100, relative


CSV_FIELDS = ['utc_time', 'venue', 'symbol', 'direction', 'trend', 'ema50', 'ema150',
              'zigzag_state', 'zigzag_last_pivot', 'macd', 'macd_signal', 'macd_hist', 'candle_body_pct', 'entry', 'exit', 'expiry_s', 'suggested_s', 'result', 'strategy']


def track_signal(venue, sym, signal):
    """Track sent signals for outcome scoring at 20/30/60 seconds."""
    tf = 10
    close_t = signal['time'] + signal.get('bar', tf)
    dc = dec(sym.replace('_otc', ''))
    with LOCK:
        for expiry in ((signal['expiry'],) if 'bar' in signal else (20, 30, 60)):
            PENDING.append({'venue': venue, 'sym': sym, 'dir': signal['direction'],
                            'entry': signal['price'], 'due': close_t + expiry,
                            'exp': expiry, 'suggested': signal['expiry'],
                            'trend': signal['trend'], 'ema50': signal['ema50'],
                            'ema150': signal['ema150'], 'zigzag_state': signal['zigzag_state'],
                            'zigzag_last_pivot': signal['zigzag_last_pivot'], 'macd': signal['macd'], 'macd_signal': signal['macd_signal'], 'macd_hist': signal['macd_hist'], 'candle_body_pct': signal['candle_body_pct'], 'tf': tf, 'sig_time': close_t, 'strategy': signal.get('strategy', 'EMA')})




def record_result(row):
    RESULTS.append(row)
    try:
        new = not os.path.exists(SIGNAL_LOG)
        with open(SIGNAL_LOG, 'a', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
            if new:
                w.writeheader()
            w.writerow(row)
    except Exception as e:
        log.warning('Could not write %s: %s', SIGNAL_LOG, type(e).__name__)


def resolve_pending():
    try:
        done, now = [], time.time()
        with LOCK:
            keep = []
            for p in PENDING:
                rows = CANDLES[p['venue']][p['sym']]
                exit_c = None
                for c in reversed(rows):          # earliest candle that closes at/after the expiry time
                    if c['time'] + p['tf'] >= p['due']:
                        exit_c = c
                    else:
                        break
                if exit_c is None:
                    if now <= p['due'] + 180:
                        keep.append(p)
                    continue
                if exit_c['time'] + p['tf'] - p['due'] > 2 * p['tf']:
                    continue                      # feed gap: no reliable exit price
                ex = exit_c['close']
                if ex == p['entry']:
                    res = 'DRAW'
                elif (ex > p['entry']) == (p['dir'] == 'CALL'):
                    res = 'WIN'
                else:
                    res = 'LOSS'
                dc = dec(p['sym'].replace('_otc', ''))
                done.append({'utc_time': datetime.fromtimestamp(p['sig_time'], timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                             'venue': p['venue'], 'symbol': p['sym'].replace('_otc', ''), 'direction': p['dir'],
                             'trend': p['trend'], 'ema50': f"{p['ema50']:.{dc}f}", 'ema150': f"{p['ema150']:.{dc}f}",
                             'zigzag_state': p['zigzag_state'], 'zigzag_last_pivot': p['zigzag_last_pivot'],
                             'macd': f"{p['macd']:.8f}", 'macd_signal': f"{p['macd_signal']:.8f}",
                             'macd_hist': f"{p['macd_hist']:.8f}", 'candle_body_pct': f"{p['candle_body_pct']:.1f}",
                             'entry': f"{p['entry']:.{dc}f}", 'exit': f"{ex:.{dc}f}",
                             'expiry_s': p['exp'], 'suggested_s': p['suggested'], 'result': res, 'strategy': p['strategy']})
            PENDING[:] = keep
        for row in done:
            record_result(row)
    except Exception as e:
        log.warning('resolve_pending: %s', type(e).__name__)


def load_results():
    global SIGNAL_LOG
    try:
        if os.path.exists(SIGNAL_LOG):
            with open(SIGNAL_LOG, encoding='utf-8') as f:
                header = next(csv.reader(f), [])
            if header != CSV_FIELDS:
                base, ext = os.path.splitext(SIGNAL_LOG)
                SIGNAL_LOG = os.getenv('EMA_ZIGZAG_SIGNAL_LOG', base + '_ema_zigzag' + (ext or '.csv'))
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            rd = csv.DictReader(f)
            rows = list(rd)
        for r in rows:
            # Only load rows recorded by this EMA/MACD/ZigZag strategy; older strategy rows are ignored.
            if not all(k in r for k in ('ema50', 'ema150', 'zigzag_state', 'zigzag_last_pivot')):
                continue
            r['expiry_s'] = int(r['expiry_s'])
            r['suggested_s'] = int(r['suggested_s'])
            RESULTS.append(r)
        log.info('Loaded %d EMA/MACD/ZigZag results from %s', len(RESULTS), SIGNAL_LOG)
    except FileNotFoundError:
        pass
    except Exception as e:
        log.warning('Could not read %s: %s', SIGNAL_LOG, type(e).__name__)


def _wl(rs):
    w = sum(1 for r in rs if r['result'] == 'WIN')
    l = sum(1 for r in rs if r['result'] == 'LOSS')
    return w, l, (100.0 * w / (w + l) if w + l else 0.0)


def stats_text():
    if not RESULTS:
        return _stats_block(RESULTS, '')
    parts = []
    for code, name in (('EMA', 'EMA + MACD + ZigZag'), ('MA_RSI', 'MA 20 + RSI + MACD')):
        rs = [r for r in RESULTS if r.get('strategy', 'EMA') == code]
        if rs:
            parts.append(_stats_block(rs, name))
    return '\n\n'.join(parts)


def _stats_block(RESULTS, name):
    if not RESULTS:
        return 'ما فيه نتائج بعد. كل إشارة تُسجَّل نتيجتها بعد 20/30/60 ثانية.'
    lines = [f'📊 إحصائيات {len(RESULTS)} نتيجة | {name}']
    for expiry in sorted({r['expiry_s'] for r in RESULTS}):
        rs = [r for r in RESULTS if r['expiry_s'] == expiry]
        if rs:
            w, l, pct = _wl(rs)
            lines.append(f'• {expiry}ث: {w} ربح / {l} خسارة = {pct:.0f}%')
    suggested = [r for r in RESULTS if r['expiry_s'] == r['suggested_s']]
    if suggested:
        w, l, pct = _wl(suggested)
        lines.append(f'بالمدة المقترحة: {w} / {l} = {pct:.0f}%')
    if len(RESULTS) < 100:
        lines.append('⚠️ العينة أقل من 100 إشارة؛ النسبة أولية وليست ضمانًا.')
    return '\n'.join(lines)


def trend_report():
    names = {'UP': 'صاعد 📈', 'DOWN': 'هابط 📉', 'RANGE': 'غير محدد ↔️'}
    out = ['الترند على فريم 10 ثوانٍ | EMA 50 مقابل EMA 150']
    for sym in OTC_SYMBOLS:
        with LOCK: rows = list(CANDLES['otc'][sym])
        st, gap = trend_state(rows, sym.replace('_otc', ''), 'otc')
        out.append(f'{sym.replace("_otc", "")}: {names[st]} | فرق المتوسطين {gap:+.1f} pip')
    return '\n'.join(out)


def assess_new_strategy(rows, symbol, count_diag=False):
    """Require a MACD cross on the last completed candle, EMA trend, confirmed ZigZag structure, breakout and candle confirmation."""
    key = symbol.replace('_otc', '')
    def hit(reason):
        if count_diag: DIAG_COUNTS[key][reason] += 1
        return None
    if len(rows) < max(EMA_SLOW + 10, MACD_SLOW + MACD_SIGNAL + 12):
        return hit('insufficient_history')
    # The signal candle and the 10 before it must be back to back.
    if any(b['time'] - a['time'] != 10 for a, b in zip(rows[-11:-1], rows[-10:])):
        return hit('candle_gap')
    closes = [c['close'] for c in rows]
    ema50_series, ema150_series = ema(closes, EMA_FAST), ema(closes, EMA_SLOW)
    ema50, ema150 = ema50_series[-1], ema150_series[-1]
    ema_gap_pips = (ema50 - ema150) / pip_size(symbol)
    if abs(ema_gap_pips) < EMA_MIN_GAP_PIPS:
        return hit('ema_gap_too_small')
    zigzag_state, pivots = zigzag_structure(rows)
    macd_line, macd_sig, macd_hist = macd_values(rows)
    if macd_line is None:
        return hit('indicator_not_ready')
    # The crossover must happen on the latest completed candle itself.
    previous_line, previous_sig, _ = macd_values(rows[:-1])
    if previous_line is None:
        return hit('indicator_not_ready')
    bull = previous_line <= previous_sig and macd_line > macd_sig
    bear = previous_line >= previous_sig and macd_line < macd_sig
    last = rows[-1]
    hist_pips = abs(macd_hist) / pip_size(symbol)
    if ema50 > ema150:
        if count_diag: DIAG_COUNTS[key]['ema_up'] += 1
        if not bull: return hit('no_macd_bull_cross')
        if zigzag_state != 'UP': return hit('zigzag_not_bullish')
        direction, trend = 'CALL', 'UP'
    elif ema50 < ema150:
        if count_diag: DIAG_COUNTS[key]['ema_down'] += 1
        if not bear: return hit('no_macd_bear_cross')
        if zigzag_state != 'DOWN': return hit('zigzag_not_bearish')
        direction, trend = 'PUT', 'DOWN'
    else:
        return hit('ema_range')
    if count_diag: DIAG_COUNTS[key]['macd_cross_' + direction.lower()] += 1
    if hist_pips < MACD_MIN_HIST_PIPS:
        if count_diag:
            LAST_REJECT[key] = f'{direction} | مرفوض: قوة تقاطع MACD {hist_pips:.3f} pip والمطلوب {MACD_MIN_HIST_PIPS} pip'
        return hit('weak_macd_cross')
    # PUT: MACD peaked above zero, then crossed down up there. CALL is the mirror.
    sign = 1 if direction == 'PUT' else -1
    recent = [macd_values(rows[:-k])[0] for k in range(1, MACD_PEAK_LOOKBACK + 1)]
    recent = [sign * v / pip_size(symbol) for v in recent if v is not None]
    if not recent or recent[0] <= 0 or max(recent) < MACD_MIN_PEAK_PIPS:
        if count_diag:
            got = max(recent) if recent else 0.0
            LAST_REJECT[key] = f'{direction} | مرفوض: قمة/قاع MACD {sign * got:+.2f} pip والمطلوب {sign * MACD_MIN_PEAK_PIPS:+} pip والتقاطع على نفس جهة الصفر'
        return hit('no_macd_peak')
    failed, body_pct, range_ratio = candle_confirmation(last, rows[-11:-1], direction)
    if failed:
        if count_diag:
            for reason in failed: DIAG_COUNTS[key][reason] += 1
            prev = rows[-2]
            avg = sum(c['high'] - c['low'] for c in rows[-11:-1]) / 10
            moved = last['close'] - prev['high'] if direction == 'CALL' else prev['low'] - last['close']
            LAST_REJECT[key] = (f'{direction} | جسم {body_pct:.1f}% (المطلوب {MIN_CANDLE_BODY_RATIO:.0%}) | '
                                f'مدى {range_ratio:.2f}x (المطلوب {MIN_CANDLE_RANGE_RATIO:.2f}x) | '
                                f'اختراق {moved / pip_size(symbol):.2f} pip (المطلوب {MIN_BREAKOUT_RATIO * avg / pip_size(symbol):.2f} pip) | '
                                + '، '.join(REJECT_LABELS[x] for x in failed))
            log.info('Rejected %s: %s', key, LAST_REJECT[key])
        return None
    if count_diag: DIAG_COUNTS[key]['qualified'] += 1
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'trend': trend, 'ema50': ema50, 'ema150': ema150, 'ema_gap_pips': ema_gap_pips,
            'zigzag_state': zigzag_state,
            'zigzag_last_pivot': (f"{pivots[-1]['type']}@{pivots[-1]['price']:.{dec(symbol)}f}" if pivots else 'N/A'),
            'macd': macd_line,
            'macd_signal': macd_sig, 'macd_hist': macd_hist, 'macd_cross_age': 0, 'macd_peak_pips': sign * max(recent), 'breakout_pips': (last['close'] - rows[-2]['high'] if direction == 'CALL' else rows[-2]['low'] - last['close']) / pip_size(symbol), 'macd_hist_pips': hist_pips, 'shape': candle_shape(last, rows[-2], direction),
            'candle_body_pct': body_pct, 'candle_range_ratio': range_ratio, 'expiry': 30}


REJECT_LABELS = {
    'no_breakout_high': 'رفض: الإغلاق لم يخترق أعلى الشمعة السابقة',
    'no_breakout_low': 'رفض: الإغلاق لم يكسر أدنى الشمعة السابقة',
    'weak_breakout': f'رفض: الاختراق ضعيف (أقل من {MIN_BREAKOUT_RATIO:.0%} من متوسط مدى 10 شمعات)',
    'weak_shape': 'رفض: شكل الشمعة ليس ماروبوزو ولا ابتلاعية',
    'weak_body': f'رفض: جسم الشمعة أقل من {MIN_CANDLE_BODY_RATIO:.0%}',
    'small_range': f'رفض: مدى الشمعة أقل من {MIN_CANDLE_RANGE_RATIO:.2f}x من متوسط 10 شمعات',
    'candle_wrong_color': 'رفض: لون الشمعة عكس الاتجاه',
    'close_far_from_edge': 'رفض: الإغلاق بعيد عن طرف الشمعة',
    'candle_invalid': 'رفض: شمعة بلا مدى أو بيانات ناقصة',
}


def detailed_diag_report():
    labels = {'ema_up':'ترند صاعد','ema_down':'ترند هابط','macd_cross_call':'تقاطع MACD صاعد','macd_cross_put':'تقاطع MACD هابط',
              'no_macd_bull_cross':'رفض: لا يوجد تقاطع MACD صاعد','no_macd_bear_cross':'رفض: لا يوجد تقاطع MACD هابط',
              'zigzag_not_bullish':'رفض: ZigZag لا يؤكد قممًا وقيعانًا صاعدة','zigzag_not_bearish':'رفض: ZigZag لا يؤكد قممًا وقيعانًا هابطة',
              **REJECT_LABELS, 'ema_range':'رفض: المتوسطات بلا اتجاه واضح',
              'qualified':'فرص استوفت الشروط','no_macd_peak':f'رفض: MACD لم يصل قمة/قاع ({MACD_MIN_PEAK_PIPS} pip) قبل التقاطع','weak_macd_cross':f'رفض: تقاطع MACD ضعيف (أقل من {MACD_MIN_HIST_PIPS} pip)','candle_gap':'رفض: فيه شموع ناقصة','insufficient_history':'تاريخ شموع غير كافٍ','indicator_not_ready':'المؤشرات غير جاهزة',
               'ema_gap_too_small':f'رفض: فرق EMA أقل من {EMA_MIN_GAP_PIPS:.1f} pip'}
    out = ['🔬 تشخيص شروط الاستراتيجية (منذ تشغيل البوت)']
    for sym in OTC_SYMBOLS:
        name = sym.replace('_otc','')
        counts = DIAG_COUNTS[name]
        out.append(name + ': ' + (' | '.join(f'{labels.get(k,k)}: {v}' for k,v in counts.items()) if counts else 'لم تسجل تحليلات بعد'))
    if LAST_REJECT:
        out.append('\nآخر رفض لكل زوج:')
        out.extend(f'{k}: {v}' for k, v in list(LAST_REJECT.items()))
    return '\n'.join(out)


def format_new_signal(symbol, signal):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    direction = 'أعلى 🟢 CALL' if signal['direction'] == 'CALL' else 'أقل 🔴 PUT'
    trend = 'صاعد 📈' if signal['trend'] == 'UP' else 'هابط 📉'
    close_time = datetime.fromtimestamp(signal['time'] + 10, timezone.utc)
    macd_dir = 'صاعد' if signal['macd_hist'] > 0 else 'هابط'
    return (f'🔔 إشارة EMA + MACD + ZigZag + الشموع — OTC\n'
            f'⏱ الفريم: 10 ثوانٍ | {name}\nالاتجاه: {direction}\n'
            f'السعر المرجعي: {signal["price"]:.{dc}f}\nالترند: {trend} | EMA 50: {signal["ema50"]:.{dc}f} | EMA 150: {signal["ema150"]:.{dc}f}\n'
            f'فرق EMA: {signal.get("ema_gap_pips", 0.0):+.2f} pip | MACD: {macd_dir} | قوة التقاطع {signal["macd_hist_pips"]:.3f} pip | قمة/قاع MACD {signal["macd_peak_pips"]:+.2f} pip\n'
            f'ZigZag: {"هيكل صاعد HH/HL" if signal["zigzag_state"] == "UP" else "هيكل هابط LH/LL"} | آخر نقطة مؤكدة: {signal["zigzag_last_pivot"]}\n'
            f'شكل الشمعة: {signal["shape"]} | اختراق الشمعة السابقة: {signal["breakout_pips"]:.2f} pip | جسم الشمعة: {signal["candle_body_pct"]:.0f}% | حجمها النسبي: {signal["candle_range_ratio"]:.2f}x\n'
            f'⏳ الانتهاء المقترح: {signal["expiry"]} ثانية | إغلاق شمعة التأكيد: {close_time.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')



def rsi(closes, period):
    """Wilder RSI of the last close; None when there is not enough data."""
    if len(closes) <= period:
        return None
    diffs = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(d, 0) for d in diffs[:period]) / period
    loss = sum(max(-d, 0) for d in diffs[:period]) / period
    for d in diffs[period:]:
        gain = (gain * (period - 1) + max(d, 0)) / period
        loss = (loss * (period - 1) + max(-d, 0)) / period
    if gain + loss == 0:
        return 50.0
    return 100.0 * gain / (gain + loss)


def ma_rsi_state(rows):
    closes = [c['close'] for c in rows]
    ma = sum(closes[-MA_PERIOD:]) / MA_PERIOD
    value = rsi(closes, RSI_PERIOD)
    if value is not None and closes[-1] > ma and value > 50:
        return 'CALL', ma, value
    if value is not None and closes[-1] < ma and value < 50:
        return 'PUT', ma, value
    return None, ma, value


def assess_ma_rsi(rows, symbol):
    """Strong MACD cross on the last candle, with price vs MA 20 and RSI agreeing with it."""
    if len(rows) < 100 or rows[-1]['time'] - rows[-2]['time'] != MA_TF:
        return None
    direction, ma, value = ma_rsi_state(rows)
    if direction is None:
        return None
    line, sig, hist = macd_values(rows)
    prev_line, prev_sig, _ = macd_values(rows[:-1])
    if line is None or prev_line is None:
        return None
    if direction == 'CALL':
        crossed = prev_line <= prev_sig and line > sig
    else:
        crossed = prev_line >= prev_sig and line < sig
    hist_pips = abs(hist) / pip_size(symbol)
    if not crossed or hist_pips < MA_MACD_MIN_HIST_PIPS:
        return None
    # CALL: MACD bottomed below zero and is crossing up from there. PUT is the mirror.
    sign = 1 if direction == 'PUT' else -1
    recent = [macd_values(rows[:-k])[0] for k in range(1, MACD_PEAK_LOOKBACK + 1)]
    recent = [sign * v / pip_size(symbol) for v in recent if v is not None]
    if not recent or recent[0] <= 0 or max(recent) < MACD_MIN_PEAK_PIPS:
        return None
    # RSI must have just broken through 50 in the signal direction.
    closes = [c['close'] for c in rows]
    before = [rsi(closes[:-k], RSI_PERIOD) for k in range(1, RSI_CROSS_LOOKBACK + 1)]
    if not any(v is not None and (v <= 50 if direction == 'CALL' else v >= 50) for v in before):
        return None
    last = rows[-1]
    return {'strategy': 'MA_RSI', 'direction': direction, 'price': last['close'], 'time': last['time'],
            'ma': ma, 'rsi': value, 'hist_pips': hist_pips, 'peak_pips': sign * max(recent), 'expiry': MA_EXPIRY, 'bar': MA_TF,
            # unused by this strategy, kept so both share the same results file
            'trend': '', 'ema50': 0.0, 'ema150': 0.0, 'zigzag_state': '', 'zigzag_last_pivot': '',
            'macd': line, 'macd_signal': sig, 'macd_hist': hist, 'candle_body_pct': 0.0}


def format_ma_rsi(symbol, signal):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    call = signal['direction'] == 'CALL'
    close_time = datetime.fromtimestamp(signal['time'] + MA_TF, timezone.utc)
    return (f'🔵 الاستراتيجية 2: MA 20 + RSI + MACD — OTC\n'
            f'⏱ الفريم: 5 دقائق | {name}\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر: {signal["price"]:.{dc}f} {"فوق" if call else "تحت"} MA 20: {signal["ma"]:.{dc}f}\n'
            f'RSI: {signal["rsi"]:.1f} (اخترق 50 {"لأعلى" if call else "لأسفل"})\n'
            f'MACD: تقاطع {"صاعد" if call else "هابط"} | قوته {signal["hist_pips"]:.3f} pip | {"قاع" if call else "قمة"} MACD {signal["peak_pips"]:+.2f} pip\n'
            f'⏳ الانتهاء المقترح: {signal["expiry"]} ثانية | إغلاق الشمعة: {close_time.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')


def handle_ma_rsi(sym, rows):
    signal = assess_ma_rsi(rows, sym.replace('_otc', ''))
    if not signal:
        return
    age = time.time() - (signal['time'] + MA_TF)
    last_tick = LAST_TICK.get(sym)
    if age > MA_MAX_SIGNAL_AGE or last_tick is None or time.time() - last_tick > 4:
        log.info('Skipped 5m signal %s: late (%.0fs) or live feed stale', sym, age)
        return
    key = ('ma_rsi', sym)   # own cooldown, independent of strategy 1
    now = time.time()
    if now - LAST_ALERT.get(key, 0) < COOLDOWN_SECONDS:
        return
    send(format_ma_rsi(sym, signal))
    LAST_ALERT[key] = now
    track_signal('otc', sym, signal)


def ma_rsi_loop():
    """Fetch 5m candles right after each 5m close (one request per pair, retried until the candle appears)."""
    done_boundary = None
    while not STOP.is_set():
        now = time.time()
        boundary = int(now // MA_TF * MA_TF)
        if boundary == done_boundary or not 3 <= now - boundary <= MA_MAX_SIGNAL_AGE:
            STOP.wait(1)
            continue
        waiting = list(OTC_SYMBOLS)
        while waiting and time.time() - boundary <= MA_MAX_SIGNAL_AGE and not STOP.is_set():
            for sym in list(waiting):
                try:
                    data = api_get('/v1/candles', {'venue': 'otc', 'symbol': sym, 'tf': MA_TF, 'limit': 300}).json()
                    rows = sorted((parse_candle(x, 'otc') for x in data.get('candles') or []), key=lambda c: c['time'])
                    rows = [c for c in rows if c['time'] + MA_TF <= boundary]  # drop the forming candle
                    if rows and rows[-1]['time'] == boundary - MA_TF:
                        waiting.remove(sym)
                        handle_ma_rsi(sym, rows)
                except Exception as e:
                    log.warning('5m strategy %s: %s', sym, e)
            if waiting:
                STOP.wait(3)
        if waiting:
            log.warning('5m candle not received in time: %s', ', '.join(waiting))
        done_boundary = boundary


def entry_is_fresh(sym, sig):
    """Fail closed unless the live OTC feed and the confirmation candle are fresh."""
    try:
        with LOCK:
            cur = LIVE_BUCKETS[sym].get('current')
        last_tick = LAST_TICK.get(sym)
        if cur is None or last_tick is None:
            log.info('Skipped signal %s: live tick/current candle unavailable', sym)
            return False

        now = time.time()
        close_time = sig['time'] + 10
        signal_age = now - close_time
        feed_age = now - last_tick
        if signal_age < -1 or signal_age > MAX_SIGNAL_AGE_SECONDS:
            log.info('Skipped late signal %s: signal age %.2fs (limit %ss)',
                     sym, signal_age, MAX_SIGNAL_AGE_SECONDS)
            return False
        if feed_age < -1 or feed_age > 4:
            log.info('Skipped signal %s: live feed stale/future by %.2fs', sym, feed_age)
            return False
        if cur.get('time', 0) < close_time:
            log.info('Skipped signal %s: next live candle has not started yet', sym)
            return False

        pip = pip_size(sym.replace('_otc', ''))
        drift = abs(cur['close'] - sig['price']) / pip
        if drift > MAX_DRIFT_PIPS + 1e-9:
            log.info('Skipped late signal %s: price drift %.2f pip (limit %.2f)',
                     sym, drift, MAX_DRIFT_PIPS)
            return False
        return True
    except Exception as e:
        log.warning('Skipped signal %s: freshness check failed (%s)', sym, type(e).__name__)
        return False




def handle_new_strategy(sym, rows):
    signal = assess_new_strategy(rows, sym.replace('_otc', ''), count_diag=True)
    if not signal or not entry_is_fresh(sym, signal):
        return
    key = ('otc', sym)
    now = time.time()
    if now - LAST_ALERT.get(key, 0) < COOLDOWN_SECONDS:
        return
    send(format_new_signal(sym, signal))
    LAST_ALERT[key] = now
    track_signal('otc', sym, signal)


def scan_loop():
    while not STOP.is_set():
        for sym in OTC_SYMBOLS:
            with LOCK:
                if sym in BACKFILL:
                    continue
                rows = list(CANDLES['otc'][sym])
            if len(rows) < EMA_SLOW + 10:
                continue
            last_t = rows[-1]['time']
            key = ('otc', sym)
            if LAST_PROCESSED.get(key) == last_t:
                continue
            LAST_PROCESSED[key] = last_t
            try:
                handle_new_strategy(sym, rows)
            except Exception as e:
                log.warning('EMA/ZigZag %s failed: %s: %s', sym, type(e).__name__, e)
        resolve_pending()
        STOP.wait(1)




def telegram_loop():
    if not TG_TOKEN: return
    offset = None
    try:
        info = telegram('getWebhookInfo') or {}
        if info.get('url'):
            log.warning('Telegram webhook is configured; removing it because this bot uses getUpdates polling')
            telegram('deleteWebhook', {'drop_pending_updates': False})
    except Exception as e:
        log.warning('Telegram webhook check failed: %s', type(e).__name__)
    while not STOP.is_set():
        try:
            params = {'timeout': 20}
            if offset is not None: params['offset'] = offset
            r = requests.get(f'https://api.telegram.org/bot{TG_TOKEN}/getUpdates', params=params, timeout=30)
            if r.status_code == 409:
                log.error('Telegram 409 Conflict: another bot instance is polling this token. Keep only one Railway replica/process.')
                STOP.wait(10)
                continue
            r.raise_for_status()
            for update in r.json().get('result', []):
                offset = update['update_id'] + 1
                msg = update.get('message') or {}
                chat = str((msg.get('chat') or {}).get('id', ''))
                txt = (msg.get('text') or '').strip().lower()
                if not chat or (CHAT_ID and chat != str(CHAT_ID)): continue
                if txt in ('/start','/help'):
                    telegram('sendMessage', {'chat_id': chat, 'text':
                        'البوت تنبيهات فقط وعلى OTC بفريم 10 ثوانٍ.\n'
                        'الاستراتيجية: تقاطع MACD على آخر شمعة مكتملة + EMA50/150 للترند فقط + ZigZag المؤكد + اختراق الشمعة السابقة + قوة الشمعة (جسم 70%+ ومدى 1.50x+) + تقاطع MACD قوي + شمعة ماروبوزو أو ابتلاعية.\n'
                        'CALL: تقاطع MACD صاعد على آخر شمعة مكتملة، EMA50 فوق EMA150، وZigZag يؤكد قمة أعلى وقاعًا أعلى وإغلاق فوق أعلى الشمعة السابقة.\n'
                        'PUT: تقاطع MACD هابط على آخر شمعة مكتملة، EMA50 تحت EMA150، وZigZag يؤكد قمة أدنى وقاعًا أدنى وإغلاق تحت أدنى الشمعة السابقة.\n'
                        'لا نشترط تقاطع المتوسطات ولا اشتراط السعر فوق/تحت EMA50؛ المتوسطات للترند فقط. الانتهاء 30 ثانية.\n'
                        '/status حالة التشغيل | /diag تشخيص الاتصال | /diagstrategy تشخيص شروط الإشارات | /trend الترند الحالي | /stats النتائج.'})
                elif txt == '/diagstrategy':
                    report = detailed_diag_report()
                    for i in range(0, len(report), 4000):
                        telegram('sendMessage', {'chat_id': chat, 'text': report[i:i + 4000]})
                elif txt == '/stats':
                    telegram('sendMessage', {'chat_id': chat, 'text': stats_text()})
                elif txt == '/trend':
                    telegram('sendMessage', {'chat_id': chat, 'text': trend_report()})
                elif txt in ('/status', '/diag'):
                    with LOCK:
                        counts = {v: {k: len(q) for k, q in CANDLES[v].items()} for v in CANDLES}
                        latest = {v: {k: (q[-1]['time'] if q else None) for k, q in CANDLES[v].items()} for v in CANDLES}
                        ticks = dict(LAST_TICK)
                    if txt == '/status':
                        report = (f'البوت يعمل. OTC={len(OTC_SYMBOLS)} زوج، Forex={len(FOREX_SYMBOLS) if FOREX_ENABLED else 0} زوج.\n'
                                  f'الشموع المحمّلة: {json.dumps(counts, ensure_ascii=False)}')
                    else:
                        otc_stream = ', '.join(f'{x}: {"وصلت بيانات" if x in ticks else "لم تصل بيانات بعد"}' for x in OTC_SYMBOLS)
                        report = ('🔬 تشخيص البوت\n'
                                  f'OTC: {len(OTC_SYMBOLS)} زوج | Forex مفعّل: {"نعم" if FOREX_ENABLED else "لا"}\n'
                                  f'عدد الشموع: {json.dumps(counts, ensure_ascii=False)}\n'
                                  f'آخر إغلاق UTC: {json.dumps(latest, ensure_ascii=False)}\n'
                                  f'حالة بث OTC: {otc_stream}\n'
                                  'شروط الاستراتيجية: تقاطع MACD على آخر شمعة مكتملة + EMA50/150 للترند فقط + ZigZag المؤكد + اختراق الشمعة السابقة + قوة الشمعة (جسم 70%+ ومدى 1.50x+) + تقاطع MACD قوي + شمعة ماروبوزو أو ابتلاعية. استخدم /diagstrategy لتفصيل أسباب رفض الإشارات.' )
                    telegram('sendMessage', {'chat_id': chat, 'text': report})
        except Exception as e:
            log.warning('Telegram polling: %s', type(e).__name__); STOP.wait(3)


def startup():
    global FOREX_ENABLED
    if not API_KEY: raise SystemExit('ضع OTCHARTS_API_KEY في Railway Variables')
    if not TG_TOKEN or not CHAT_ID: raise SystemExit('ضع BOT_TOKEN و ALERT_CHAT_ID في Railway Variables')
    # Verify account books first; no secret is printed.
    venues = None
    for attempt in range(1, 7):                  # a temporary API error must not crash the deployment
        try:
            venues = api_get('/v1/venues').json().get('venues', [])
            break
        except Exception as e:
            log.warning('OTCharts /v1/venues attempt %d/6 failed: %s', attempt, e)
            if attempt == 6: raise
            time.sleep(5 * attempt)
    access = {v['id']: v.get('open', False) for v in venues}
    if not access.get('otc'): raise SystemExit('حساب OTCharts لا يفتح كتاب otc (Pocket Option OTC).')
    FOREX_ENABLED = False  # OTC-only, on 10-second candles.
    # Warm-up: one historical request per OTC pair, 5-second candles aggregated into 10-second candles.
    for sym in OTC_SYMBOLS:
        try: merge_candles(sym, fetch_10s_history(sym), overwrite=True)
        except Exception as e: log.warning('OTC history %s unavailable: %s', sym, e)
    load_results()
    send('✅ بدأ البوت باستراتيجية EMA 50/150 (حد أدنى للفارق 0.5 pip) + MACD + ZigZag المؤكد على OTC بفريم 10 ثوانٍ. CALL عند الترند الصاعد وهيكل ZigZag صاعد (قمة أعلى وقاع أعلى)، وPUT عند الترند الهابط وهيكل ZigZag هابط (قمة أدنى وقاع أدنى)، مع تقاطع MACD على آخر شمعة مكتملة، واختراق الشمعة السابقة، وشمعة قوية (جسم 70%+ ومدى 1.50x+) + تقاطع MACD قوي + شمعة ماروبوزو أو ابتلاعية. الانتهاء المقترح 30 ثانية. تنبيهات فقط دون تنفيذ صفقات.')


def main():
    startup()
    threads = [threading.Thread(target=otc_stream_loop, daemon=True),
               threading.Thread(target=forex_poll_loop, daemon=True),
               threading.Thread(target=scan_loop, daemon=True),
               threading.Thread(target=backfill_loop, daemon=True),
               *([threading.Thread(target=ma_rsi_loop, daemon=True)] if MA_RSI_ENABLED else []),
               threading.Thread(target=telegram_loop, daemon=True)]
    for t in threads: t.start()
    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        STOP.set()

if __name__ == '__main__':
    main()
