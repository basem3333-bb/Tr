"""Pocket Option OTC alert bot: ZigZag (5,5,3 + 12,5,3) turn + confirmation candle + RSI 14 on 1-minute candles. Expiry 3 minutes. Never places trades."""
import os, sys, csv, time, json, threading, logging, math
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

# --- Strategy A: ZigZag turn + confirmation candle + RSI, 1-minute candles ---
TF = 60
EXPIRY = 180
# --- Strategy C: EMA50/150 + MACD cross + confirmed ZigZag structure + strong breakout, 10s ---
C_TF = 10
C_EXPIRY = 30
C_EMA_FAST = 50
C_EMA_SLOW = 150
C_MACD_FAST = 12
C_MACD_SLOW = 26
C_MACD_SIGNAL = 9
C_MACD_CROSS_LOOKBACK = 1  # crossover on the latest completed candle only
C_ZZ_LEFT = 5
C_ZZ_RIGHT = 3
# Standard Bill Williams Fractal: 2 candles left + 2 completed candles right.
FRACTAL_LEFT = int(os.getenv('FRACTAL_LEFT', '2'))
FRACTAL_RIGHT = int(os.getenv('FRACTAL_RIGHT', '2'))
# Platform settings confirmed by user:
# ZigZag #1 = Depth 5, Deviation 5 points, Backstep 3
# ZigZag #2 = Depth 12, Deviation 5 points, Backstep 3
ZZ_DEPTH = 5
ZZ_DEVIATION = 5
ZZ2_DEPTH = 12
ZZ2_DEVIATION = 5
ZZ_BACKSTEP = 3
RSI_PERIOD = 14
# Strategy A quality filters (configurable via Railway environment variables)
A_MIN_RSI_CALL = float(os.getenv('A_MIN_RSI_CALL', '55'))
A_MAX_RSI_PUT = float(os.getenv('A_MAX_RSI_PUT', '45'))
A_MIN_BODY_PCT = float(os.getenv('A_MIN_BODY_PCT', '60'))
MIN_CANDLES = 30
MAX_BREAK_PIPS = 2.0
C_MACD_MIN_HIST_PIPS = float(os.getenv('C_MACD_MIN_HIST_PIPS', '0.08'))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))


SIGNAL_LOG_A = os.getenv('SIGNAL_LOG_A', os.getenv('SIGNAL_LOG', 'signals_A_v3.csv'))
SIGNAL_LOG_C = os.getenv('SIGNAL_LOG_C', 'signals_C_v3.csv')
PAYOUT_ASSUMED = float(os.getenv('PAYOUT_ASSUMED', '0.85'))      # only used to print the break-even win rate


SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-EMA-ZigZag-Alerts/1.0'})
LOCK = threading.RLock()
CANDLES = {'otc': defaultdict(lambda: deque(maxlen=800)), 'forex': defaultdict(lambda: deque(maxlen=800))}
LIVE_BUCKETS = defaultdict(dict)
LAST_ALERT = {'A': {}, 'C': {}}
LAST_PROCESSED = {'A': {}, 'C': {}}
LAST_TICK = {}
STOP = threading.Event()
FOREX_ENABLED = False
DIAG_COUNTS = {'A': defaultdict(lambda: defaultdict(int)), 'C': defaultdict(lambda: defaultdict(int))}
LAST_REJECT = {}
BACKFILL = {}  # symbol -> history repair pending; no signals while present
CSV_FIELDS_A = ['utc_time', 'strategy', 'symbol', 'direction', 'pivot_type', 'pivot', 'rsi', 'confirm_body_pct', 'confirm_close', 'confirm_level', 'break_distance_pips', 'entry', 'exit', 'expiry_s', 'suggested_s', 'result']
CSV_FIELDS_C = ['utc_time', 'strategy', 'symbol', 'direction', 'ema50', 'ema150', 'macd_gap_pips', 'structure', 'body_pct', 'range_ratio', 'confirm_close', 'entry', 'exit', 'expiry_s', 'suggested_s', 'result']
PENDING = {'A': [], 'C': []}
RESULTS = {'A': [], 'C': []}
DIAG_NAMES = {'A': 'A — ZigZag + تأكيد + RSI', 'C': 'C — EMA + MACD + ZigZag + اختراق قوي'}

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
log = logging.getLogger('zigzag-rsi-bot')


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
        for item in PENDING['A'] + PENDING['C']:   # price at expiry = last tick at or before it
            if item['sym'] != symbol or 'exit' in item:
                continue
            if ts <= item['due']:
                item['last'] = (ts, price)
            else:
                seen = item.get('last')
                item['exit'] = seen[1] if seen and item['due'] - seen[0] <= 3 else None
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


        # keep the loop aligned; 10 pairs x 1 request per minute
























def record_result(strategy, row):
    if row['result'] != 'UNKNOWN':
        RESULTS[strategy].append(row)
    path = SIGNAL_LOG_A if strategy == 'A' else SIGNAL_LOG_C
    fields = CSV_FIELDS_A if strategy == 'A' else CSV_FIELDS_C
    try:
        new = not os.path.exists(path)
        with open(path, 'a', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, fieldnames=fields)
            if new: w.writeheader()
            w.writerow(row)
    except Exception as e:
        log.warning('Could not write strategy %s log: %s', strategy, type(e).__name__)


def resolve_pending():
    now = time.time()
    for strategy in ('A', 'C'):
        expiry = EXPIRY if strategy == 'A' else C_EXPIRY
        keep, done = [], []
        with LOCK:
            for item in PENDING[strategy]:
                if now < item['due'] or ('exit' not in item and now < item['due'] + 10):
                    keep.append(item)
                    continue
                if 'exit' not in item:   # no tick arrived after expiry
                    seen = item.get('last')
                    item['exit'] = seen[1] if seen and item['due'] - seen[0] <= 3 else None
                ex, entry = item['exit'], item['entry']
                name = item['sym'].replace('_otc', ''); dc = dec(name)
                if ex is None: res = 'UNKNOWN'
                elif ex == entry: res = 'DRAW'
                else: res = 'WIN' if (ex > entry) == (item['dir'] == 'CALL') else 'LOSS'
                row = {'utc_time': datetime.fromtimestamp(item['sig_time'], timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                       'strategy': strategy, 'symbol': name, 'direction': item['dir'],
                       'confirm_close': f"{item['confirm_close']:.{dc}f}", 'entry': f'{entry:.{dc}f}',
                       'exit': '' if ex is None else f'{ex:.{dc}f}', 'expiry_s': expiry, 'suggested_s': expiry, 'result': res}
                if strategy == 'A':
                    row.update(pivot_type=item['pivot_type'], pivot=f"{item['pivot']:.{dc}f}", rsi=f"{item['rsi']:.1f}",
                               confirm_body_pct=f"{item['confirm_body_pct']:.1f}", confirm_level=f"{item['confirm_level']:.{dc}f}",
                               break_distance_pips=f"{item['break_distance_pips']:.2f}")
                else:
                    row.update(ema50=f"{item['ema50']:.{dc}f}", ema150=f"{item['ema150']:.{dc}f}",
                               macd_gap_pips=f"{item['macd_gap_pips']:.3f}", structure=item['structure'],
                               body_pct=f"{item['body_pct']:.1f}", range_ratio=f"{item['range_ratio']:.2f}")
                done.append(row)
            PENDING[strategy][:] = keep
        for row in done:
            record_result(strategy, row)
        if done:
            save_pending()


def load_results():
    global SIGNAL_LOG_A, SIGNAL_LOG_C
    for strategy, path, fields in (('A', SIGNAL_LOG_A, CSV_FIELDS_A), ('C', SIGNAL_LOG_C, CSV_FIELDS_C)):
        try:
            if not os.path.exists(path): continue
            with open(path, encoding='utf-8') as f:
                rd = csv.DictReader(f)
                if rd.fieldnames != fields:
                    base, ext = os.path.splitext(path)
                    path = base + '_v2' + (ext or '.csv')
                    if strategy == 'A': SIGNAL_LOG_A = path
                    else: SIGNAL_LOG_C = path
                    log.warning('Old CSV header detected for strategy %s; new results will use %s', strategy, path)
                    if os.path.exists(path):
                        with open(path, encoding='utf-8') as f2:
                            for row in csv.DictReader(f2):
                                if row.get('result') in ('WIN','LOSS','DRAW'):
                                    row['expiry_s'] = int(row['expiry_s']); row['suggested_s'] = int(row['suggested_s'])
                                    RESULTS[strategy].append(row)
                    continue
                for row in rd:
                    if row.get('strategy') != strategy or row.get('result') not in ('WIN','LOSS','DRAW'):
                        continue
                    row['expiry_s'] = int(row['expiry_s']); row['suggested_s'] = int(row['suggested_s'])
                    RESULTS[strategy].append(row)
            log.info('Loaded %d results for strategy %s from %s', len(RESULTS[strategy]), strategy, path)
        except Exception as e:
            log.warning('Could not read strategy %s log: %s', strategy, type(e).__name__)


def _wl(rs):
    w = sum(1 for r in rs if r['result'] == 'WIN')
    l = sum(1 for r in rs if r['result'] == 'LOSS')
    return w, l, (100.0 * w / (w + l) if w + l else 0.0)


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












def to_minutes(rows):
    """1-minute candles built from complete sets of six 10s candles."""
    groups = defaultdict(list)
    for c in rows:
        groups[c['time'] // TF * TF].append(c)
    out = []
    for t, g in sorted(groups.items()):
        g = sorted(g, key=lambda x: x['time'])
        if len(g) == 6 and [c['time'] for c in g] == [t+i*10 for i in range(6)]:
            out.append({'time': t, 'open': g[0]['open'], 'high': max(c['high'] for c in g),
                        'low': min(c['low'] for c in g), 'close': g[-1]['close']})
    return out


def _confirmed_zigzag_pivot(rows, pivot_idx, depth, direction, deviation_points, symbol):
    """Causal pivot approximation for one platform ZigZag setting.
    Requires `depth` bars ending at pivot and 3 completed bars after it.
    Deviation is in platform points (1 point = 0.1 pip).
    """
    left = rows[pivot_idx - depth + 1:pivot_idx + 1]
    right = rows[pivot_idx + 1:pivot_idx + 1 + ZZ_BACKSTEP]
    if len(left) != depth or len(right) != ZZ_BACKSTEP:
        return False
    pivot = rows[pivot_idx]
    deviation_price = deviation_points * pip_size(symbol) / 10.0
    if direction == 'CALL':
        extreme = min(c['low'] for c in left + right)
        unique = sum(c['low'] == pivot['low'] for c in left + right) == 1
        reversal = max(c['high'] for c in right) - pivot['low']
        return pivot['low'] == extreme and unique and reversal + 1e-12 >= deviation_price
    extreme = max(c['high'] for c in left + right)
    unique = sum(c['high'] == pivot['high'] for c in left + right) == 1
    reversal = pivot['high'] - min(c['low'] for c in right)
    return pivot['high'] == extreme and unique and reversal + 1e-12 >= deviation_price


def fractal_at(rows, pivot_idx, direction):
    """True only for a fully confirmed 2-left/2-right fractal pivot."""
    left = rows[pivot_idx-FRACTAL_LEFT:pivot_idx]
    right = rows[pivot_idx+1:pivot_idx+1+FRACTAL_RIGHT]
    if len(left) != FRACTAL_LEFT or len(right) != FRACTAL_RIGHT:
        return False
    window = left + [rows[pivot_idx]] + right
    if direction == 'CALL':
        value = rows[pivot_idx]['low']
        return value == min(c['low'] for c in window) and sum(c['low'] == value for c in window) == 1
    value = rows[pivot_idx]['high']
    return value == max(c['high'] for c in window) and sum(c['high'] == value for c in window) == 1


def confirmed_fractals(rows):
    """Return confirmed fractal highs/lows as (index, price) pairs."""
    highs, lows = [], []
    for i in range(FRACTAL_LEFT, len(rows)-FRACTAL_RIGHT):
        if fractal_at(rows, i, 'PUT'):
            highs.append((i, rows[i]['high']))
        if fractal_at(rows, i, 'CALL'):
            lows.append((i, rows[i]['low']))
    return highs, lows


def zigzag_turn(rows, symbol):
    """Require both configured ZigZags to confirm the same pivot:
    #1 Depth 5 / Deviation 5 / Backstep 3 AND #2 Depth 12 / Deviation 5 / Backstep 3.
    """
    pivot_idx = len(rows) - 1 - ZZ_BACKSTEP
    if pivot_idx < max(ZZ_DEPTH, ZZ2_DEPTH) - 1:
        return None
    for direction in ('CALL', 'PUT'):
        fast_ok = _confirmed_zigzag_pivot(rows, pivot_idx, ZZ_DEPTH, direction, ZZ_DEVIATION, symbol)
        slow_ok = _confirmed_zigzag_pivot(rows, pivot_idx, ZZ2_DEPTH, direction, ZZ2_DEVIATION, symbol)
        if fast_ok and slow_ok:
            price = rows[pivot_idx]['low'] if direction == 'CALL' else rows[pivot_idx]['high']
            return direction, price, rows[pivot_idx]['time']
    return None


def assess(rows, symbol, count_diag=False):
    """Evaluate Strategy A only on completed, contiguous 1-minute candles."""
    def hit(reason):
        if count_diag:
            DIAG_COUNTS['A'][symbol][reason] += 1
        return None

    if len(rows) < max(MIN_CANDLES, ZZ2_DEPTH + ZZ_BACKSTEP + 2):
        return hit('تاريخ غير كافٍ')

    recent = rows[-max(ZZ2_DEPTH + ZZ_BACKSTEP + 3, 30):]
    if any(b['time'] - a['time'] != TF for a, b in zip(recent, recent[1:])):
        return hit('شموع ناقصة أو غير مرتبة')

    last, prev = rows[-1], rows[-2]
    for c in (last, prev):
        if not all(math.isfinite(float(c[k])) for k in ('open', 'high', 'low', 'close')):
            return hit('بيانات شمعة غير صالحة')
        if c['high'] < max(c['open'], c['close']) or c['low'] > min(c['open'], c['close']) or c['high'] < c['low']:
            return hit('تركيب OHLC غير صالح')

    turn = zigzag_turn(rows, symbol)
    if not turn:
        return hit('لم يؤكد ZigZag بعمق 5 و12 نفس القاع/القمة')

    direction, pivot_price, pivot_time = turn
    pivot_idx = len(rows) - 1 - ZZ_BACKSTEP
    if not fractal_at(rows, pivot_idx, direction):
        return hit('Fractal غير مؤكد على نفس قمة/قاع ZigZag')
    candle_range = last['high'] - last['low']
    if candle_range <= 0:
        return hit('مدى شمعة التأكيد صفر')

    body = abs(last['close'] - last['open'])
    body_pct = 100.0 * body / candle_range

    if direction == 'CALL':
        confirmed = last['close'] > last['open'] and last['close'] > prev['high']
        confirm_level = prev['high']
        pivot_type = 'قاع مؤكد'
        if not confirmed:
            return hit('شمعة CALL لم تغلق فوق قمة السابقة')
        if body_pct + 1e-9 < A_MIN_BODY_PCT:
            return hit(f'جسم شمعة CALL أضعف من {A_MIN_BODY_PCT:.0f}%')
    else:
        confirmed = last['close'] < last['open'] and last['close'] < prev['low']
        confirm_level = prev['low']
        pivot_type = 'قمة مؤكدة'
        if not confirmed:
            return hit('شمعة PUT لم تغلق تحت قاع السابقة')
        if body_pct + 1e-9 < A_MIN_BODY_PCT:
            return hit(f'جسم شمعة PUT أضعف من {A_MIN_BODY_PCT:.0f}%')

    pip = pip_size(symbol)
    break_distance_pips = ((last['close'] - confirm_level) if direction == 'CALL'
                           else (confirm_level - last['close'])) / pip
    if not math.isfinite(break_distance_pips) or break_distance_pips <= 0:
        return hit('إغلاق دون مستوى الاختراق المطلوب')
    if break_distance_pips > MAX_BREAK_PIPS + 1e-6:
        return hit('تجاوز مستوى الكسر أكثر من 2 pip')

    value = rsi([c['close'] for c in rows], RSI_PERIOD)
    if value is None:
        return hit('بيانات RSI غير كافية')
    if direction == 'CALL' and value < A_MIN_RSI_CALL:
        return hit(f'RSI CALL أقل من {A_MIN_RSI_CALL:.0f}')
    if direction == 'PUT' and value > A_MAX_RSI_PUT:
        return hit(f'RSI PUT أعلى من {A_MAX_RSI_PUT:.0f}')

    hit('استوفت الشروط')
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'pivot_price': pivot_price, 'pivot_time': pivot_time, 'pivot_type': pivot_type,
            'fractal': 'قاع' if direction == 'CALL' else 'قمة', 'rsi': value, 'confirm_body_pct': body_pct, 'confirm_level': confirm_level,
            'break_distance_pips': break_distance_pips}


def format_signal(symbol, sig):
    name = symbol.replace('_otc', ''); dc = dec(name); call = sig['direction'] == 'CALL'
    closed = datetime.fromtimestamp(sig['time'] + TF, timezone.utc)
    return (f'🔔 استراتيجية A — ZigZag مزدوج + شمعة تأكيد + RSI | OTC\n'
            f'⏱ الفريم: دقيقة | {name}\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر المرجعي: {sig["price"]:.{dc}f}\n'
            f'ZigZag: {sig["pivot_type"]} عند {sig["pivot_price"]:.{dc}f} (الأول Depth 5 والثاني Depth 12، وكلاهما Deviation 5 وBackstep 3؛ تأكيد بعد 3 شموع) | Fractal: {sig["fractal"]} مؤكد\n'
            f'شمعة التأكيد: جسم {sig["confirm_body_pct"]:.1f}% | الإغلاق {sig["price"]:.{dc}f} '
            f'| مستوى الكسر {sig["confirm_level"]:.{dc}f} '
            f'| تجاوز بمقدار {sig["break_distance_pips"]:.2f} pip\n'
            f'فلتر الجودة: جسم ≥ {A_MIN_BODY_PCT:.0f}% | RSI CALL ≥ {A_MIN_RSI_CALL:.0f} / PUT ≤ {A_MAX_RSI_PUT:.0f}\n'
            f'RSI 14: {sig["rsi"]:.1f}\n⏳ الانتهاء: 3 دقائق | إغلاق الشمعة: {closed.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')


def pending_path():
    return SIGNAL_LOG_A + '.pending.json'


def save_pending():
    with LOCK:
        try:
            with open(pending_path() + '.tmp', 'w', encoding='utf-8') as f:
                json.dump(PENDING, f)
            os.replace(pending_path() + '.tmp', pending_path())
        except OSError as e:
            log.warning('Could not save pending signals: %s', e)


def load_pending():
    try:
        with open(pending_path(), encoding='utf-8') as f:
            saved = json.load(f)
        with LOCK:
            for st in ('A', 'C'):
                PENDING[st][:] = saved.get(st, [])
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as e:
        log.warning('Could not restore pending signals: %s', e)


def track_signal(sym, sig, alert_price):
    now = time.time()
    with LOCK:
        PENDING['A'].append({'sym':sym,'dir':sig['direction'],'entry':alert_price,'confirm_close':sig['price'],
                             'sig_time':now,'due':now+EXPIRY,
                             'pivot':sig['pivot_price'],'pivot_type':sig['pivot_type'],'rsi':sig['rsi'],
                             'confirm_body_pct':sig['confirm_body_pct'],'confirm_level':sig['confirm_level'],
                             'break_distance_pips':sig['break_distance_pips']})
    save_pending()


def ema(values, period):
    if len(values) < period: return None
    alpha = 2.0 / (period + 1)
    value = sum(values[:period]) / period
    for x in values[period:]: value = alpha*x + (1-alpha)*value
    return value


def ema_series(values, period):
    if len(values) < period: return []
    alpha=2.0/(period+1); value=sum(values[:period])/period
    out=[None]*(period-1)+[value]
    for x in values[period:]:
        value=alpha*x+(1-alpha)*value; out.append(value)
    return out


def macd_values(closes):
    """Return aligned MACD/signal pairs for completed candles only."""
    fast = ema_series(closes, C_MACD_FAST)
    slow = ema_series(closes, C_MACD_SLOW)
    if not slow:
        return []
    macd = [fast[i] - slow[i] for i in range(len(closes))
            if fast[i] is not None and slow[i] is not None]
    if len(macd) < C_MACD_SIGNAL + 1:
        return []
    signal = ema_series(macd, C_MACD_SIGNAL)
    return [(m, sg) for m, sg in zip(macd, signal) if sg is not None]


def recent_macd_cross(pairs, direction, lookback):
    """Find a directional crossover in the last N closed candles, still un-reversed now."""
    if len(pairs) < 2:
        return None
    start = max(1, len(pairs) - max(1, lookback))
    for i in range(len(pairs) - 1, start - 1, -1):
        prev_macd, prev_signal = pairs[i - 1]
        cur_macd, cur_signal = pairs[i]
        if direction == 'CALL' and prev_macd <= prev_signal and cur_macd > cur_signal:
            return len(pairs) - i  # 1 = latest completed candle
        if direction == 'PUT' and prev_macd >= prev_signal and cur_macd < cur_signal:
            return len(pairs) - i
    return None


def confirmed_swings(rows):
    highs=[]; lows=[]; left=C_ZZ_LEFT; right=C_ZZ_RIGHT
    for i in range(left, len(rows)-right):
        w=rows[i-left:i+right+1]
        if rows[i]['high'] == max(c['high'] for c in w) and sum(c['high']==rows[i]['high'] for c in w)==1: highs.append((i,rows[i]['high']))
        if rows[i]['low'] == min(c['low'] for c in w) and sum(c['low']==rows[i]['low'] for c in w)==1: lows.append((i,rows[i]['low']))
    return highs, lows


def assess_c(rows, symbol, count_diag=False):
    def reject(reason):
        if count_diag: DIAG_COUNTS['C'][symbol][reason] += 1
        return None
    if len(rows) < 180: return reject('تاريخ غير كافٍ')
    if any(b['time']-a['time'] != C_TF for a,b in zip(rows[-12:-1],rows[-11:])): return reject('شموع ناقصة')
    closes=[x['close'] for x in rows]
    e50=ema(closes,C_EMA_FAST); e150=ema(closes,C_EMA_SLOW)
    if e50 is None or e150 is None: return reject('تعذر حساب EMA')
    gap=abs(e50-e150)/pip_size(symbol)
    if gap < 0.5: return reject('فارق EMA أقل من 0.5 pip')
    direction='CALL' if e50>e150 else 'PUT'
    last,prev=rows[-1],rows[-2]
    m=macd_values(closes)
    if len(m) < 2: return reject('بيانات MACD غير كافية')
    mnow,snow=m[-1]
    cross_age=recent_macd_cross(m, direction, C_MACD_CROSS_LOOKBACK)
    if cross_age is None:
        if direction == 'CALL' and mnow <= snow:
            return reject(f'لا يوجد تقاطع MACD صاعد خلال آخر {C_MACD_CROSS_LOOKBACK} شموع مكتملة')
        if direction == 'PUT' and mnow >= snow:
            return reject(f'لا يوجد تقاطع MACD هابط خلال آخر {C_MACD_CROSS_LOOKBACK} شموع مكتملة')
        return reject(f'تقاطع MACD غير موجود أو انعكس قبل نهاية نافذة {C_MACD_CROSS_LOOKBACK} شموع')
    if abs(mnow-snow)/pip_size(symbol) < C_MACD_MIN_HIST_PIPS: return reject('تقاطع MACD ضعيف')
    highs,lows=confirmed_swings(rows[:-1])
    if len(highs)<2 or len(lows)<2: return reject('قمم/قيعان ZigZag مؤكدة غير كافية')
    hh=highs[-1][1]>highs[-2][1]; lh=highs[-1][1]<highs[-2][1]
    hl=lows[-1][1]>lows[-2][1]; ll=lows[-1][1]<lows[-2][1]
    structure='HH/HL' if direction=='CALL' else 'LH/LL'
    if direction=='CALL' and not (hh and hl): return reject('هيكل ZigZag ليس HH/HL')
    if direction=='PUT' and not (lh and ll): return reject('هيكل ZigZag ليس LH/LL')
    fhighs, flows = confirmed_fractals(rows[:-1])
    if len(fhighs) < 2 or len(flows) < 2:
        return reject('قمم/قيعان Fractal مؤكدة غير كافية')
    fhh = fhighs[-1][1] > fhighs[-2][1]
    flh = fhighs[-1][1] < fhighs[-2][1]
    fhl = flows[-1][1] > flows[-2][1]
    fll = flows[-1][1] < flows[-2][1]
    if direction == 'CALL' and not (fhh and fhl):
        return reject('هيكل Fractal ليس قمة أعلى وقاع أعلى')
    if direction == 'PUT' and not (flh and fll):
        return reject('هيكل Fractal ليس قمة أدنى وقاع أدنى')
    avg=sum(c['high']-c['low'] for c in rows[-11:-1])/10
    rng=last['high']-last['low']; body=abs(last['close']-last['open'])
    body_pct=100*body/rng if rng>0 else 0
    ratio=rng/avg if avg>0 else 0
    if body_pct<70: return reject('جسم الشمعة أقل من 70%')
    if ratio<1.5: return reject('مدى الشمعة أقل من 1.5x متوسط 10')
    threshold=0.2*avg
    if direction=='CALL':
        if not (last['close']>last['open'] and last['close']>prev['high']+threshold): return reject('اختراق صاعد غير كافٍ')
    else:
        if not (last['close']<last['open'] and last['close']<prev['low']-threshold): return reject('اختراق هابط غير كافٍ')
    level=prev['high'] if direction=='CALL' else prev['low']
    broke=abs(last['close']-level)/pip_size(symbol)
    if broke > MAX_BREAK_PIPS + 1e-6: return reject('تجاوز مستوى الكسر أكثر من 2 pip')
    if count_diag: DIAG_COUNTS['C'][symbol]['استوفت الشروط'] += 1
    return {'direction':direction,'confirm_level':level,'break_distance_pips':broke,'price':last['close'],'time':last['time'],'ema50':e50,'ema150':e150,
            'macd_gap_pips':abs(mnow-snow)/pip_size(symbol),'macd_cross_age':cross_age,'structure':structure,'fractal_structure':'HH/HL' if direction=='CALL' else 'LH/LL','body_pct':body_pct,'range_ratio':ratio}


def format_signal_c(symbol,sig):
    name=symbol.replace('_otc',''); dc=dec(name); call=sig['direction']=='CALL'
    return (f'🔔 استراتيجية C — EMA + MACD + ZigZag + اختراق قوي | OTC\n'
            f'⏱ الفريم: 10 ثوانٍ | {name}\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر المرجعي: {sig["price"]:.{dc}f}\nEMA50: {sig["ema50"]:.{dc}f} | EMA150: {sig["ema150"]:.{dc}f}\n'
            f'MACD: تقاطع {"صاعد" if call else "هابط"} قبل {sig["macd_cross_age"]} شمعة مكتملة | ZigZag: {sig["structure"]} | Fractal: {sig["fractal_structure"]}\n'
            f'قوة جسم الشمعة: {sig["body_pct"]:.0f}% | المدى: {sig["range_ratio"]:.2f}x\n'
            f'قوة التقاطع: {sig["macd_gap_pips"]:.3f} pip | تجاوز الكسر: {sig["break_distance_pips"]:.2f} pip\n'
            '⏳ الانتهاء: 30 ثانية\n⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')


def track_signal_c(sym,sig,alert_price):
    now = time.time()
    with LOCK:
        PENDING['C'].append({'sym':sym,'dir':sig['direction'],'entry':alert_price,'confirm_close':sig['price'],
            'sig_time':now,'due':now+C_EXPIRY,
            'ema50':sig['ema50'],'ema150':sig['ema150'],'macd_gap_pips':sig['macd_gap_pips'],
            'structure':sig['structure'],'body_pct':sig['body_pct'],'range_ratio':sig['range_ratio']})
    save_pending()


def stats_text(strategy):
    rs=RESULTS[strategy]; title=DIAG_NAMES[strategy]
    if not rs: return f'📊 نتائج {title}: لا توجد نتائج مسجلة بعد.'
    w,l,pct=_wl(rs); expiry=EXPIRY if strategy=='A' else C_EXPIRY
    msg=f'📊 نتائج {title}\nعدد النتائج: {len(rs)} | ربح: {w} | خسارة: {l} | تعادل: {sum(r["result"]=="DRAW" for r in rs)}\nنسبة الفوز: {pct:.1f}% | الانتهاء: {expiry} ثانية'
    if len(rs)<100: msg+='\n⚠️ العينة أقل من 100 نتيجة؛ النسبة أولية.'
    return msg


def diag_report(strategy=None):
    strategies=(strategy,) if strategy else ('A','C')
    blocks=[]
    for st in strategies:
        out=[f'🔬 تشخيص {DIAG_NAMES[st]} (منذ التشغيل)']
        for sym in OTC_SYMBOLS:
            name=sym.replace('_otc',''); counts=DIAG_COUNTS[st].get(name)
            out.append(name+': '+(' | '.join(f'{k}: {v}' for k,v in counts.items()) if counts else 'لم تسجل تحليلات بعد'))
        blocks.append('\n'.join(out))
    return '\n\n'.join(blocks)


def entry_is_fresh(sym, sig, tf):
    try:
        with LOCK: cur=LIVE_BUCKETS[sym].get('current')
        last_tick=LAST_TICK.get(sym)
        if cur is None or last_tick is None: return False
        now=time.time(); close_time=sig['time']+tf
        if now-close_time < -1 or now-close_time > MAX_SIGNAL_AGE_SECONDS: return False
        if now-last_tick < -1 or now-last_tick > 4: return False
        if cur.get('time',0)<close_time: return False
        pip=pip_size(sym.replace('_otc',''))
        if abs(cur['close']-sig['price'])/pip > MAX_DRIFT_PIPS+1e-9: return False
        return True
    except Exception as e:
        log.warning('Freshness check failed for %s: %s',sym,type(e).__name__); return False


def live_price_ok(sym, sig):
    with LOCK:
        cur = LIVE_BUCKETS[sym].get('current')
    if not cur:
        return None
    sign = 1 if sig['direction'] == 'CALL' else -1
    moved = sign * (cur['close'] - sig['confirm_level']) / pip_size(sym.replace('_otc', ''))
    return cur['close'] if 0 < moved <= MAX_BREAK_PIPS + 1e-6 else None


def scan_loop():
    last_pivot={}
    while not STOP.is_set():
        for sym in OTC_SYMBOLS:
            with LOCK:
                if sym in BACKFILL: continue
                raw=list(CANDLES['otc'][sym])
            if not raw: continue
            # Strategy A: evaluate once per completed minute (last 10s candle at :50).
            if raw[-1]['time']%TF==TF-10 and LAST_PROCESSED['A'].get(sym)!=raw[-1]['time']:
                LAST_PROCESSED['A'][sym]=raw[-1]['time']
                try:
                    mins=to_minutes(raw)
                    if mins and mins[-1]['time']==raw[-1]['time']-(TF-10):
                        sig=assess(mins,sym.replace('_otc',''),count_diag=True)
                        if sig and last_pivot.get(('A',sym))!=sig['pivot_time'] and entry_is_fresh(sym,sig,TF) and time.time()-LAST_ALERT['A'].get(sym,0)>=COOLDOWN_SECONDS:
                            price=live_price_ok(sym,sig)
                            if price is not None:
                                send(format_signal(sym,sig)); LAST_ALERT['A'][sym]=time.time(); last_pivot[('A',sym)]=sig['pivot_time']; track_signal(sym,sig,price)
                except Exception as e: log.warning('Strategy A %s failed: %s: %s',sym,type(e).__name__,e)
            # Strategy C: every newly completed 10s candle.
            if LAST_PROCESSED['C'].get(sym)!=raw[-1]['time']:
                LAST_PROCESSED['C'][sym]=raw[-1]['time']
                try:
                    sig=assess_c(raw,sym.replace('_otc',''),count_diag=True)
                    if sig and entry_is_fresh(sym,sig,C_TF) and time.time()-LAST_ALERT['C'].get(sym,0)>=COOLDOWN_SECONDS:
                        price=live_price_ok(sym,sig)
                        if price is not None:
                            send(format_signal_c(sym,sig)); LAST_ALERT['C'][sym]=time.time(); track_signal_c(sym,sig,price)
                except Exception as e: log.warning('Strategy C %s failed: %s: %s',sym,type(e).__name__,e)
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
                        'تنبيهات فقط على OTC. A: ZigZag بعمق 5 و12 + شمعة تأكيد + RSI على الدقيقة/3 دقائق. C: EMA50/150 + تقاطع MACD + هيكل ZigZag + اختراق قوي على 10 ثوانٍ/30 ثانية.\n/status | /diag | /diagA | /diagC | /statsA | /statsC'})
                elif txt in ('/diagstrategy','/diaga'):
                    telegram('sendMessage', {'chat_id': chat, 'text': diag_report('A')})
                elif txt == '/diagc':
                    telegram('sendMessage', {'chat_id': chat, 'text': diag_report('C')})
                elif txt == '/diagall':
                    telegram('sendMessage', {'chat_id': chat, 'text': diag_report()})
                elif txt == '/statsa':
                    telegram('sendMessage', {'chat_id': chat, 'text': stats_text('A')})
                elif txt == '/statsc':
                    telegram('sendMessage', {'chat_id': chat, 'text': stats_text('C')})
                elif txt == '/stats':
                    telegram('sendMessage', {'chat_id': chat, 'text': stats_text('A')+'\n\n'+stats_text('C')})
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
                                  'A: ZigZag مزدوج بعمق 5 و12 مؤكد بعد 3 شموع + شمعة كسر + RSI (1m/3m). C: EMA50/150 + MACD + ZigZag HH/HL أو LH/LL + شمعة اختراق قوية (10s/30s).')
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
    load_pending()
    send('✅ بدأ البوت باستراتيجيتين مستقلتين على OTC: A = ZigZag + شمعة تأكيد + RSI (فريم دقيقة/انتهاء 3 دقائق). C = EMA50/150 + MACD (تقاطع قوي على آخر شمعة مكتملة) + ZigZag + اختراق قوي (فريم 10 ثوانٍ/انتهاء 30 ثانية). التنبيهات فقط دون تنفيذ صفقات.')


def main():
    startup()
    threads = [threading.Thread(target=otc_stream_loop, daemon=True),
               threading.Thread(target=scan_loop, daemon=True),
               threading.Thread(target=backfill_loop, daemon=True),
               threading.Thread(target=telegram_loop, daemon=True)]
    for t in threads: t.start()
    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        STOP.set()

if __name__ == '__main__':
    main()
