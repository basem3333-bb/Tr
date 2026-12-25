"""Pocket Option EMA + MACD + Stochastic + candle confirmation alert bot. Informational only; never places trades.
OTC only: EMA 50/150, MACD 12/26/9, Stochastic 5,5,5 and candle confirmation use completed 10-second candles.
Install: pip install requests
Railway start command: python bot_ema_stochastic_10s.py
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

# --- Single strategy: EMA 50/150 + MACD 12/26/9 + Stochastic 5,5,5 + candle confirmation ---
EMA_FAST = 50
EMA_SLOW = 150
STOCH_K_PERIOD = 5
STOCH_K_SMOOTH = 5
STOCH_D_PERIOD = 5
STOCH_BUY_LEVEL = 20.0
STOCH_SELL_LEVEL = 80.0
MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9
MIN_CANDLE_BODY_RATIO = float(os.getenv('MIN_CANDLE_BODY_RATIO', '0.45'))
MIN_CANDLE_RANGE_RATIO = float(os.getenv('MIN_CANDLE_RANGE_RATIO', '0.75'))
CANDLE_CLOSE_EDGE_RATIO = float(os.getenv('CANDLE_CLOSE_EDGE_RATIO', '0.25'))
EMA_TOUCH_TOLERANCE_PIPS = float(os.getenv('EMA_TOUCH_TOLERANCE_PIPS', '0.2'))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))


SIGNAL_LOG = os.getenv('SIGNAL_LOG', 'signals_ema_stoch.csv')              # use a Railway Volume path (e.g. /data/signals.csv) to keep it
PAYOUT_ASSUMED = float(os.getenv('PAYOUT_ASSUMED', '0.85'))      # only used to print the break-even win rate


SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-EMA-MACD-Stochastic-Alerts/2.0'})
LOCK = threading.RLock()
CANDLES = {'otc': defaultdict(lambda: deque(maxlen=800)), 'forex': defaultdict(lambda: deque(maxlen=800))}
LIVE_BUCKETS = defaultdict(dict)
LAST_ALERT = {}
LAST_PROCESSED = {}
LAST_TICK = {}
STOP = threading.Event()
FOREX_ENABLED = True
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
log = logging.getLogger('ema-stoch-bot')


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


def add_tick(symbol, raw_time, price):
    # OTCharts Pocket Option feed clock is UTC+2; convert to UTC bucket.
    ts = int(float(raw_time)) - 7200
    LAST_TICK[symbol] = ts
    bucket = ts // 10 * 10
    with LOCK:
        cur = LIVE_BUCKETS[symbol].get('current')
        if cur is None:
            LIVE_BUCKETS[symbol]['current'] = {'time': bucket, 'open': price, 'high': price, 'low': price, 'close': price}
            return
        if bucket < cur['time']:
            return
        if bucket == cur['time']:
            cur['high'] = max(cur['high'], price); cur['low'] = min(cur['low'], price); cur['close'] = price
            return
        # Append the last completed bucket even if the feed skipped one or more
        # intervals. Missing intervals are never fabricated.
        CANDLES['otc'][symbol].append(cur.copy())
        LIVE_BUCKETS[symbol]['current'] = {'time': bucket, 'open': price, 'high': price, 'low': price, 'close': price}


def otc_stream_loop():
    symbols = ','.join(OTC_SYMBOLS)
    while not STOP.is_set():
        try:
            log.info('Opening OTC live stream for %d symbols', len(OTC_SYMBOLS))
            r = api_get('/v1/stream', {'venue': 'otc', 'symbol': symbols}, timeout=(15, 45), stream=True)
            event = None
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


def trend_state(rows, symbol, venue, min_pips=None):
    """Trend is determined only by EMA 50 versus EMA 150 on completed 10s OTC candles."""
    if venue != 'otc' or len(rows) < EMA_SLOW + 5:
        return 'RANGE', 0.0
    closes = [c['close'] for c in rows]
    fast, slow = ema(closes, EMA_FAST), ema(closes, EMA_SLOW)
    gap = (fast[-1] - slow[-1]) / pip_size(symbol)
    if fast[-1] > slow[-1]:
        return 'UP', gap
    if fast[-1] < slow[-1]:
        return 'DOWN', gap
    return 'RANGE', gap


def stochastic_values(rows):
    """Classic Stochastic (5,5,5): raw %K, smoothed %K, then %D; completed candles only."""
    need = STOCH_K_PERIOD + STOCH_K_SMOOTH + STOCH_D_PERIOD - 2
    if len(rows) < need:
        return None, None
    raw = []
    for i in range(STOCH_K_PERIOD - 1, len(rows)):
        window = rows[i - STOCH_K_PERIOD + 1:i + 1]
        highest = max(c['high'] for c in window)
        lowest = min(c['low'] for c in window)
        span = highest - lowest
        raw.append(50.0 if span <= 0 else 100.0 * (rows[i]['close'] - lowest) / span)
    if len(raw) < STOCH_K_SMOOTH + STOCH_D_PERIOD - 1:
        return None, None
    smooth_k = [sum(raw[i - STOCH_K_SMOOTH + 1:i + 1]) / STOCH_K_SMOOTH
                for i in range(STOCH_K_SMOOTH - 1, len(raw))]
    if len(smooth_k) < STOCH_D_PERIOD:
        return None, None
    d = sum(smooth_k[-STOCH_D_PERIOD:]) / STOCH_D_PERIOD
    return smooth_k[-1], d


def macd_values(rows):
    """MACD (12,26,9) from completed candle closes; returns line, signal, histogram."""
    closes = [c['close'] for c in rows]
    if len(closes) < MACD_SLOW + MACD_SIGNAL + 5:
        return None, None, None
    fast = ema(closes, MACD_FAST)
    slow = ema(closes, MACD_SLOW)
    line = [a - b for a, b in zip(fast, slow)]
    sig = ema(line, MACD_SIGNAL)
    return line[-1], sig[-1], line[-1] - sig[-1]


def candle_confirmation(candle, direction, recent_rows=None):
    """Check candle direction, body strength, relative candle size and close location."""
    span = candle['high'] - candle['low']
    if span <= 0:
        return False, 0.0, 0.0
    body_ratio = abs(candle['close'] - candle['open']) / span
    prior_ranges = [(c['high'] - c['low']) for c in (recent_rows or [])[-10:] if c['high'] > c['low']]
    avg_range = (sum(prior_ranges) / len(prior_ranges)) if prior_ranges else span
    range_ratio = span / avg_range if avg_range > 0 else 0.0
    if range_ratio < MIN_CANDLE_RANGE_RATIO:
        return False, body_ratio * 100.0, range_ratio
    if direction == 'CALL':
        valid = (candle['close'] > candle['open'] and body_ratio >= MIN_CANDLE_BODY_RATIO
                 and (candle['high'] - candle['close']) / span <= CANDLE_CLOSE_EDGE_RATIO)
    else:
        valid = (candle['close'] < candle['open'] and body_ratio >= MIN_CANDLE_BODY_RATIO
                 and (candle['close'] - candle['low']) / span <= CANDLE_CLOSE_EDGE_RATIO)
    return valid, body_ratio * 100.0, range_ratio


CSV_FIELDS = ['utc_time', 'venue', 'symbol', 'direction', 'trend', 'ema50', 'ema150',
              'stoch_k', 'stoch_d', 'macd', 'macd_signal', 'macd_hist', 'candle_body_pct',
              'entry', 'exit', 'expiry_s', 'suggested_s', 'result']


def track_signal(venue, sym, signal):
    """Track sent signals for outcome scoring at 20/30/60 seconds."""
    tf = 10
    close_t = signal['time'] + tf
    dc = dec(sym.replace('_otc', ''))
    with LOCK:
        for expiry in (20, 30, 60):
            PENDING.append({'venue': venue, 'sym': sym, 'dir': signal['direction'],
                            'entry': signal['price'], 'due': close_t + expiry,
                            'exp': expiry, 'suggested': signal['expiry'],
                            'trend': signal['trend'], 'ema50': signal['ema50'],
                            'ema150': signal['ema150'], 'stoch_k': signal['stoch_k'],
                            'stoch_d': signal['stoch_d'], 'macd': signal['macd'],
                            'macd_signal': signal['macd_signal'], 'macd_hist': signal['macd_hist'],
                            'candle_body_pct': signal['candle_body_pct'], 'tf': tf, 'sig_time': close_t})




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
                             'stoch_k': f"{p['stoch_k']:.1f}", 'stoch_d': f"{p['stoch_d']:.1f}",
                             'macd': f"{p['macd']:.8f}", 'macd_signal': f"{p['macd_signal']:.8f}",
                             'macd_hist': f"{p['macd_hist']:.8f}", 'candle_body_pct': f"{p['candle_body_pct']:.1f}",
                             'entry': f"{p['entry']:.{dc}f}", 'exit': f"{ex:.{dc}f}",
                             'expiry_s': p['exp'], 'suggested_s': p['suggested'], 'result': res})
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
                SIGNAL_LOG = os.getenv('EMA_STOCH_SIGNAL_LOG', base + '_ema_stoch' + (ext or '.csv'))
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            rd = csv.DictReader(f)
            rows = list(rd)
        for r in rows:
            # Only load rows recorded by this EMA/MACD/Stochastic/candle strategy; incompatible older logs are ignored.
            if not all(k in r for k in ('ema50', 'ema150', 'stoch_k', 'stoch_d', 'macd', 'macd_signal', 'macd_hist', 'candle_body_pct')):
                continue
            r['expiry_s'] = int(r['expiry_s'])
            r['suggested_s'] = int(r['suggested_s'])
            RESULTS.append(r)
        log.info('Loaded %d EMA/Stochastic results from %s', len(RESULTS), SIGNAL_LOG)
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
        return 'ما فيه نتائج بعد. كل إشارة تُسجَّل نتيجتها بعد 20/30/60 ثانية.'
    lines = [f'📊 إحصائيات {len(RESULTS)} نتيجة | استراتيجية EMA 50/150 + MACD 12/26/9 + Stochastic 5,5,5 + تأكيد الشمعة']
    for expiry in (20, 30, 60):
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


def assess_new_strategy(rows, symbol):
    """MACD crossover + EMA trend filter + Stochastic level + price/candle confirmation."""
    if len(rows) < max(EMA_SLOW + 10, MACD_SLOW + MACD_SIGNAL + 12):
        return None
    closes = [c['close'] for c in rows]
    ema50_series = ema(closes, EMA_FAST)
    ema150_series = ema(closes, EMA_SLOW)
    ema50, ema150 = ema50_series[-1], ema150_series[-1]
    stoch_k, stoch_d = stochastic_values(rows)
    macd_line, macd_signal, macd_hist = macd_values(rows)
    prev_macd_line, prev_macd_signal, prev_macd_hist = macd_values(rows[:-1])
    if stoch_k is None or macd_line is None or prev_macd_line is None:
        return None

    # MACD must cross on the latest completed candle. EMA is only a trend filter;
    # an EMA crossover is deliberately NOT required.
    macd_bull_cross = prev_macd_line <= prev_macd_signal and macd_line > macd_signal
    macd_bear_cross = prev_macd_line >= prev_macd_signal and macd_line < macd_signal
    last, prev = rows[-1], rows[-2]

    if ema50 > ema150 and last['close'] > ema50 and macd_bull_cross and stoch_k <= STOCH_BUY_LEVEL:
        direction, trend = 'CALL', 'UP'
        price_ok = last['close'] > prev['close']
    elif ema50 < ema150 and last['close'] < ema50 and macd_bear_cross and stoch_k >= STOCH_SELL_LEVEL:
        direction, trend = 'PUT', 'DOWN'
        price_ok = last['close'] < prev['close']
    else:
        return None

    # Price must confirm the signal direction, and the completed candle must be
    # directional, have a meaningful body, and not be unusually tiny.
    if not price_ok:
        return None
    candle_ok, body_pct, range_ratio = candle_confirmation(last, direction, rows[-11:-1])
    if not candle_ok:
        return None

    expiry = 30
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'trend': trend, 'ema50': ema50, 'ema150': ema150,
            'stoch_k': stoch_k, 'stoch_d': stoch_d,
            'macd': macd_line, 'macd_signal': macd_signal, 'macd_hist': macd_hist,
            'candle_body_pct': body_pct, 'candle_range_ratio': range_ratio, 'expiry': expiry}


def format_new_signal(symbol, signal):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    direction = 'أعلى 🟢 CALL' if signal['direction'] == 'CALL' else 'أقل 🔴 PUT'
    trend = 'صاعد 📈' if signal['trend'] == 'UP' else 'هابط 📉'
    close_time = datetime.fromtimestamp(signal['time'] + 10, timezone.utc)
    macd_dir = 'صاعد' if signal['macd_hist'] > 0 else 'هابط'
    return (f'🔔 إشارة EMA + MACD + Stochastic + الشموع — OTC\n'
            f'⏱ الفريم: 10 ثوانٍ | {name}\n'
            f'الاتجاه: {direction}\n'
            f'السعر المرجعي: {signal["price"]:.{dc}f}\n'
            f'الترند: {trend} | EMA 50: {signal["ema50"]:.{dc}f} | EMA 150: {signal["ema150"]:.{dc}f}\n'
            f'MACD (12,26,9): {macd_dir} | الخط {signal["macd"]:.6f} | الإشارة {signal["macd_signal"]:.6f} | الهيستوجرام {signal["macd_hist"]:.6f}\n'
            f'Stochastic (5,5,5): %K {signal["stoch_k"]:.1f} | %D {signal["stoch_d"]:.1f}\n'
            f'تأكيد السعر: نعم | جسم الشمعة: {signal["candle_body_pct"]:.0f}% | حجمها مقابل متوسط 10 شموع: {signal["candle_range_ratio"]:.2f}x\n'
            f'⏳ الانتهاء المقترح: {signal["expiry"]} ثانية\n'
            f'وقت إغلاق شمعة التأكيد: {close_time.strftime("%H:%M:%S")} UTC\n'
            '⚡ الإشارة بعد إغلاق شمعة 10 ثوانٍ؛ التأخير قد يغيّر سعر الدخول.\n'
            '⚠️ تنبيه تجريبي فقط؛ البوت لا يفتح صفقات تلقائيًا.')



def entry_is_fresh(sym, sig):
    """OTC only: drop a signal that is already stale (delayed feed, or price already ran away
    from the confirmation close), so an alert never asks for a late entry."""
    try:
        with LOCK:
            cur = LIVE_BUCKETS[sym].get('current')
        last_tick = LAST_TICK.get(sym)
        if cur is None or last_tick is None:
            return True
        pip = pip_size(sym.replace('_otc', ''))
        age = last_tick - (sig['time'] + 10)
        drift = abs(cur['close'] - sig['price']) / pip
        if age > MAX_SIGNAL_AGE_SECONDS or drift > MAX_DRIFT_PIPS + 1e-9:
            log.info('Skipped late signal %s: age %ss, drift %.2f pip', sym, age, drift)
            return False
    except Exception:
        return True
    return True




def handle_new_strategy(sym, rows):
    signal = assess_new_strategy(rows, sym.replace('_otc', ''))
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
            with LOCK: rows = list(CANDLES['otc'][sym])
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
                log.warning('EMA/MACD/Stochastic %s failed: %s: %s', sym, type(e).__name__, e)
        resolve_pending()
        STOP.wait(1)




def telegram_loop():
    if not TG_TOKEN: return
    offset = None
    while not STOP.is_set():
        try:
            params = {'timeout': 20}
            if offset is not None: params['offset'] = offset
            r = requests.get(f'https://api.telegram.org/bot{TG_TOKEN}/getUpdates', params=params, timeout=25)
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
                        'الاستراتيجية: تقاطع MACD الفعلي + اتجاه EMA 50/150 + Stochastic + تحليل السعر وحجم الشمعة.\n'
                        'CALL: تقاطع MACD صاعد على آخر شمعة مكتملة، EMA50 فوق EMA150 والسعر فوق EMA50، وStochastic %K≤20، مع شمعة صاعدة قوية.\n'
                        'PUT: تقاطع MACD هابط على آخر شمعة مكتملة، EMA50 تحت EMA150 والسعر تحت EMA50، وStochastic %K≥80، مع شمعة هابطة قوية.\n'
                        'لا نشترط تقاطع المتوسطات؛ نستخدمها لتحديد الترند فقط.\n'
                        'الانتهاء المقترح 30 ثانية، وتُسجّل نتائج 20/30/60 ثانية.\n'
                        '/status حالة التشغيل | /diag تشخيص | /trend الترند الحالي | /stats نتائج الإشارات.'})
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
                                  'الشروط: تقاطع MACD حديث + EMA50/150 لتحديد الترند فقط (دون اشتراط تقاطعهما) + السعر يؤكد الاتجاه + Stochastic (%K≤20 شراء أو ≥80 بيع) + جسم وحجم شمعة مناسب.' )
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
    FOREX_ENABLED = False  # This version is intentionally OTC-only, on 10-second candles.
    # Warm-up: one historical request per OTC pair, 5-second candles aggregated into 10-second candles.
    for sym in OTC_SYMBOLS:
        try:
            data = api_get('/v1/candles', {'venue':'otc','symbol':sym,'tf':5,'limit':500}).json()
            raw = data.get('candles') or []
            parsed = [parse_candle(x,'otc') for x in raw]
            grouped = defaultdict(list)
            for c in parsed:
                b = c['time'] // 10 * 10
                grouped[b].append(c)
            with LOCK:
                q=CANDLES['otc'][sym]; q.clear()
                for b, parts in sorted(grouped.items()):
                    # A complete 10s warm-up candle must contain both 5s halves.
                    starts = sorted({x['time'] for x in parts})
                    if len(starts) != 2 or starts[1] - starts[0] != 5 or starts[0] // 10 * 10 != b:
                        continue
                    parts.sort(key=lambda x: x['time'])
                    q.append({'time': b, 'open': parts[0]['open'],
                              'high': max(x['high'] for x in parts),
                              'low': min(x['low'] for x in parts),
                              'close': parts[-1]['close']})
        except Exception as e: log.warning('OTC history %s unavailable: %s', sym, e)
    load_results()
    send('✅ بدأ البوت باستراتيجية OTC بفريم 10 ثوانٍ: يشترط تقاطع MACD الفعلي على آخر شمعة مكتملة، مع EMA50/150 لتحديد الترند فقط دون اشتراط تقاطعهما، والسعر يؤكد الاتجاه، وStochastic %K≤20 للشراء أو ≥80 للبيع، وشمعة تأكيد بجسم قوي وحجم مناسب مقارنة بمتوسط آخر 10 شموع. تنبيهات فقط دون تنفيذ صفقات.')


def main():
    startup()
    threads = [threading.Thread(target=otc_stream_loop, daemon=True),
               threading.Thread(target=forex_poll_loop, daemon=True),
               threading.Thread(target=scan_loop, daemon=True),
               threading.Thread(target=telegram_loop, daemon=True)]
    for t in threads: t.start()
    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        STOP.set()

if __name__ == '__main__':
    main()
