"""Pocket Option supply/demand alert bot. Informational only; never places trades.
OTC: builds genuine 10-second candles from OTCharts live ticks (warm-up from 5s bars).
Forex: reads genuine 1-minute candles from OTCharts REST.
Install: pip install requests pandas
Railway start command: python pocket_option_sd_10s_bot.py
"""
import os, sys, csv, time, json, threading, logging
from collections import defaultdict, deque
from datetime import datetime, timezone
import requests
import pandas as pd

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

MIN_TOUCHES = int(os.getenv('MIN_TOUCHES', '2'))   # rejections needed to form a zone (2 = bounced twice)
CANDLE_ZONE_MAX_PIPS = float(os.getenv('CANDLE_ZONE_MAX_PIPS', '2.0'))  # max width of a merged candle zone
MAX_ZONE_WIDTH_PIPS = float(os.getenv('MAX_ZONE_WIDTH_PIPS', '1.0'))
MAX_ENTRY_DISTANCE_PIPS = float(os.getenv('MAX_ENTRY_DISTANCE_PIPS', '0.1'))
CONFIRM_BODY = float(os.getenv('CONFIRM_BODY', '0.65'))
MIN_REJECTION_WICK_RATIO = float(os.getenv('MIN_REJECTION_WICK_RATIO', '0.20'))
MAX_ZONES = int(os.getenv('MAX_ZONES', '6'))
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))  # OTC: skip a signal that reaches the scanner later than this
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))             # OTC: skip if price already ran this far from the confirmation close
FLIP_ZONES = os.getenv('FLIP_ZONES', '1') == '1'            # broken support -> resistance (and the reverse) after a retest
FLIP_BREAK_PIPS = float(os.getenv('FLIP_BREAK_PIPS', '0.5'))  # a close this far beyond the zone counts as a real break
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
ZONE_COOLDOWN_SECONDS = int(os.getenv('ZONE_COOLDOWN_SECONDS', '900'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))  # 0 = no payout filter; OTCharts may omit payout

# --- zone quality + trend filter ---
TREND_FILTER = os.getenv('TREND_FILTER', 'with').lower()  # with | not_against | off
TREND_MIN_PIPS = float(os.getenv('TREND_MIN_PIPS', '3.0'))       # EMA9-EMA21 gap (1m for OTC, 5m for forex) to call a trend
MIN_REACTION_PIPS = float(os.getenv('MIN_REACTION_PIPS', '2.0')) # a pivot counts only if price moved this far away after it
APPROACH_PIPS = float(os.getenv('APPROACH_PIPS', '0.8'))         # price must come from at least this far before touching the zone
ZONE_MAX_AGE = int(os.getenv('ZONE_MAX_AGE', '500'))             # ignore zones whose last pivot is older than N candles
SIGNAL_LOG = os.getenv('SIGNAL_LOG', 'signals.csv')              # use a Railway Volume path (e.g. /data/signals.csv) to keep it
PAYOUT_ASSUMED = float(os.getenv('PAYOUT_ASSUMED', '0.85'))      # only used to print the break-even win rate

# --- strategy 2: candle strength + momentum (no support/resistance) ---
MOM_ENABLED = os.getenv('MOM_ENABLED', '1') == '1'
MOM_BODY_RATIO = float(os.getenv('MOM_BODY_RATIO', '0.65'))              # body / full range of the trigger candle
MOM_MAX_ADVERSE_WICK = float(os.getenv('MOM_MAX_ADVERSE_WICK', '0.20'))  # wick on the side the trade goes against
MOM_STRENGTH_MULT = float(os.getenv('MOM_STRENGTH_MULT', '1.3'))         # body must be >= this x average body (14 candles)
MOM_MIN_ATR_PIPS = float(os.getenv('MOM_MIN_ATR_PIPS', '0.5'))           # skip dead markets
MOM_MIN_PULLBACK_PIPS = float(os.getenv('MOM_MIN_PULLBACK_PIPS', '0.5')) # net pullback before the trigger candle
MOM_COOLDOWN_SECONDS = int(os.getenv('MOM_COOLDOWN_SECONDS', '120'))
MOM_IMPULSE_CANDLES = int(os.getenv('MOM_IMPULSE_CANDLES', '3'))         # consecutive candles with the trend before the pullback
MOM_MAX_PULLBACK_CANDLES = int(os.getenv('MOM_MAX_PULLBACK_CANDLES', '3'))
MOM_TREND_MIN_PIPS = float(os.getenv('MOM_TREND_MIN_PIPS', '5.0'))       # this strategy wants a clearly stronger trend than the others
MOM_MAX_IMPULSE_CANDLES = int(os.getenv('MOM_MAX_IMPULSE_CANDLES', '5'))  # a longer run is probably an exhausted move
MOM_ROOM_PIPS = float(os.getenv('MOM_ROOM_PIPS', '3.0'))                 # skip if an opposing zone is this close ahead (0 = off)
MOM_RSI_LIMIT = float(os.getenv('MOM_RSI_LIMIT', '75'))                  # CALL needs RSI <= this, PUT needs RSI >= 100 - this
MOM_MAX_RETRACE = float(os.getenv('MOM_MAX_RETRACE', '0.7'))             # pullback may undo at most 70% of the impulse
EARLY_NOTICE_SECONDS = 10  # revalidate after one fresh OTC candle (10 seconds); fixed to avoid stale 60s notices
FINAL_CHECK_GRACE_SECONDS = int(os.getenv('FINAL_CHECK_GRACE_SECONDS', '12'))

SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-SupplyDemand-Alerts/1.0'})
LOCK = threading.RLock()
CANDLES = {'otc': defaultdict(lambda: deque(maxlen=800)), 'forex': defaultdict(lambda: deque(maxlen=800))}
LIVE_BUCKETS = defaultdict(dict)
LAST_ALERT = {}
LAST_ZONE_ALERT = {}
LAST_PROCESSED = {}
LAST_TICK = {}
STOP = threading.Event()
FOREX_ENABLED = True
PENDING = []
RESULTS = []
# One scheduled entry per strategy/pair. A new early notice is not sent while one is pending.
PENDING_ENTRIES = {}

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
log = logging.getLogger('sd-bot')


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
    """Return (UP | DOWN | RANGE, EMA9-EMA21 gap in pips) on a bigger timeframe."""
    if not rows:
        return 'RANGE', 0.0
    pip = pip_size(symbol)
    tf, bucket = (10, 60) if venue == 'otc' else (60, 300)
    big = aggregate(rows, bucket, tf)
    if len(big) < 30:
        return 'RANGE', 0.0
    closes = [c['close'] for c in big]
    fast, slow = ema(closes, 9), ema(closes, 21)
    gap = (fast[-1] - slow[-1]) / pip
    slope = (slow[-1] - slow[-6]) / pip
    mp = TREND_MIN_PIPS if min_pips is None else min_pips
    if gap >= mp and slope > 0:
        return 'UP', gap
    if gap <= -mp and slope < 0:
        return 'DOWN', gap
    return 'RANGE', gap


CSV_FIELDS = ['utc_time', 'venue', 'symbol', 'direction', 'trend', 'touches', 'zone', 'zone_type',
              'entry', 'exit', 'expiry_s', 'suggested_s', 'result']


def track_signal(venue, sym, s):
    """Remember a sent signal so its outcome can be scored at 20/30/60 s (forex: 60 s)."""
    tf = 10 if venue == 'otc' else 60
    close_t = s['time'] + tf
    z = s.get('zone')
    dc = dec(sym.replace('_otc', ''))
    zone_txt = f"{z['lo']:.{dc}f}-{z['hi']:.{dc}f}" if z else '-'
    ztype = 'momentum' if s.get('kind') == 'momentum' else ('flip' if z.get('flipped') else 'normal')
    with LOCK:
        for e in ((20, 30, 60) if venue == 'otc' else (60,)):
            PENDING.append({'venue': venue, 'sym': sym, 'dir': s['direction'], 'entry': s['price'],
                            'due': close_t + e, 'exp': e, 'suggested': s['expiry'],
                            'trend': s.get('trend', 'RANGE'), 'touches': z['touches'] if z else 0,
                            'zone': zone_txt, 'tf': tf, 'sig_time': close_t, 'zone_type': ztype})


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
                             'trend': p['trend'], 'touches': p['touches'], 'zone': p['zone'],
                             'zone_type': p['zone_type'],
                             'entry': f"{p['entry']:.{dc}f}", 'exit': f"{ex:.{dc}f}",
                             'expiry_s': p['exp'], 'suggested_s': p['suggested'], 'result': res})
            PENDING[:] = keep
        for row in done:
            record_result(row)
    except Exception as e:
        log.warning('resolve_pending: %s', type(e).__name__)


def load_results():
    try:
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            rd = csv.DictReader(f)
            old_fields, rows = rd.fieldnames, list(rd)
        for r in rows:
            r['expiry_s'] = int(r['expiry_s'])
            r['suggested_s'] = int(r['suggested_s'])
            r.setdefault('zone_type', 'normal')
            RESULTS.append(r)
        if rows and old_fields != CSV_FIELDS:      # file written by an older version: upgrade its columns
            with open(SIGNAL_LOG, 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction='ignore')
                w.writeheader()
                w.writerows(rows)
        log.info('Loaded %d past results from %s', len(RESULTS), SIGNAL_LOG)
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
    sigs = [r for r in RESULTS if r['expiry_s'] == 60]
    be = 100.0 / (1 + PAYOUT_ASSUMED)
    lines = [f'📊 إحصائيات {len(sigs)} إشارة | نقطة التعادل ≈ {be:.0f}% (عائد {PAYOUT_ASSUMED*100:.0f}%)',
             'حسب مدة الانتهاء:']
    for e in (20, 30, 60):
        rs = [r for r in RESULTS if r['expiry_s'] == e]
        if rs:
            w, l, p = _wl(rs)
            lines.append(f'• {e}ث: {w} ربح / {l} خسارة = {p:.0f}%')
    sug = [r for r in RESULTS if r['expiry_s'] == r['suggested_s']]
    if sug:
        w, l, p = _wl(sug)
        lines.append(f'بالمدة المقترحة من البوت: {w} / {l} = {p:.0f}%')
    lines.append('حسب الترند (مدة 60ث):')
    groups = (('مع الترند', [r for r in sigs if (r['direction'], r['trend']) in (('CALL', 'UP'), ('PUT', 'DOWN'))]),
              ('عرضي', [r for r in sigs if r['trend'] == 'RANGE']),
              ('ضد الترند', [r for r in sigs if (r['direction'], r['trend']) in (('CALL', 'DOWN'), ('PUT', 'UP'))]))
    for name, rs in groups:
        if rs:
            w, l, p = _wl(rs)
            lines.append(f'• {name}: {w} / {l} = {p:.0f}%')
    lines.append('حسب نوع الإشارة (مدة 60ث):')
    for tname, name in (('flip', 'منقلبة (دعم↔مقاومة)'), ('normal', 'عرض وطلب عادية'), ('momentum', 'شموع وزخم')):
        rs = [r for r in sigs if r.get('zone_type', 'normal') == tname]
        if rs:
            w, l, p = _wl(rs)
            lines.append(f'• {name}: {w} / {l} = {p:.0f}%')
    if len(sigs) < 100:
        lines.append('⚠️ العينة أقل من 100 إشارة، لا تعتمد على النسبة بعد.')
    return '\n'.join(lines)


def trend_report():
    names = {'UP': 'صاعد 📈', 'DOWN': 'هابط 📉', 'RANGE': 'عرضي ↔️'}
    out = [f'الترند (فريم دقيقة) | الفلتر: {TREND_FILTER}']
    for sym in OTC_SYMBOLS:
        with LOCK: rows = list(CANDLES['otc'][sym])
        st, gap = trend_state(rows, sym.replace('_otc', ''), 'otc')
        out.append(f'{sym.replace("_otc", "")}: {names[st]} ({gap:+.1f} pip)')
    return '\n'.join(out)


def zone_cap(pip):
    return CANDLE_ZONE_MAX_PIPS * pip


def zones_from_candles(rows, symbol):
    """Support/resistance zones taken from the SHAPE of swing candles, not from a price number.
    Support zone    = the swing-low candle's lower wick + lower body edge (low -> min(open, close)).
    Resistance zone = the swing-high candle's upper body edge + upper wick (max(open, close) -> high).
    Swing candles whose areas overlap are merged; a zone needs MIN_TOUCHES (default 2) separate
    rejections, each followed by a real move away (MIN_REACTION_PIPS). Broken zones are discarded."""
    if len(rows) < 40:
        return []
    df = pd.DataFrame(list(rows))
    pip = pip_size(symbol)
    max_width = zone_cap(pip)
    tol = 0.2 * pip
    min_react = MIN_REACTION_PIPS * pip
    O = df.open.astype(float).values
    H = df.high.astype(float).values
    L = df.low.astype(float).values
    C = df.close.astype(float).values
    pivots = []   # (kind, idx, zone_lo, zone_hi)
    # Confirmed 3-left/3-right swings; the last 3 bars cannot be confirmed yet.
    for i in range(3, len(df) - 3):
        body_hi, body_lo = max(O[i], C[i]), min(O[i], C[i])
        if H[i] >= H[i-3:i+4].max() and H[i] - L[i+1:i+13].min() >= min_react:
            pivots.append(('R', i, float(body_hi), float(H[i])))
        if L[i] <= L[i-3:i+4].min() and H[i+1:i+13].max() - L[i] >= min_react:
            pivots.append(('S', i, float(L[i]), float(body_lo)))

    zones = []
    for kind in ('S', 'R'):
        items = sorted((lo, hi, idx) for k, idx, lo, hi in pivots if k == kind)
        groups = []
        for lo, hi, idx in items:
            g = groups[-1] if groups else None
            if g and lo <= g['hi'] + tol and max(g['hi'], hi) - g['lo'] <= max_width:
                g['items'].append((lo, hi, idx))
                g['hi'] = max(g['hi'], hi)
            else:
                groups.append({'items': [(lo, hi, idx)], 'lo': lo, 'hi': hi})

        for g in groups:
            # one rejection = one swing event: pivots closer than 3 bars are the same event
            unique = []
            for lo, hi, idx in sorted(g['items'], key=lambda x: x[2]):
                if not unique or idx - unique[-1][2] >= 3:
                    unique.append((lo, hi, idx))
                elif (kind == 'S' and lo < unique[-1][0]) or (kind == 'R' and hi > unique[-1][1]):
                    unique[-1] = (lo, hi, idx)
            if len(unique) < MIN_TOUCHES:
                continue
            lo = min(u[0] for u in unique)
            hi = max(u[1] for u in unique)
            if hi - lo > max_width + 1e-12:
                continue
            last_pivot_idx = max(u[2] for u in unique)
            if len(df) - last_pivot_idx > ZONE_MAX_AGE:
                continue                          # stale zone
            # A zone that price closed through is not deleted: a broken support becomes resistance
            # (and a broken resistance becomes support) and is traded on the retest.
            later = C[last_pivot_idx + 1:]
            out_kind, flipped, brk = kind, False, FLIP_BREAK_PIPS * pip
            if kind == 'S' and len(later) and (later < lo).any():
                broke = (later < lo - brk).nonzero()[0]
                if not FLIP_ZONES or len(broke) == 0:
                    continue
                after = later[broke[0] + 1:]
                if len(after) and (after > hi).any():
                    continue                      # price took the zone back: not a clean flip
                out_kind, flipped = 'R', True
            elif kind == 'R' and len(later) and (later > hi).any():
                broke = (later > hi + brk).nonzero()[0]
                if not FLIP_ZONES or len(broke) == 0:
                    continue
                after = later[broke[0] + 1:]
                if len(after) and (after < lo).any():
                    continue
                out_kind, flipped = 'S', True
            zones.append({'kind': out_kind, 'lo': lo, 'hi': hi, 'touches': len(unique),
                          'last_pivot_idx': last_pivot_idx, 'flipped': flipped})
    zones.sort(key=lambda z: (-z['touches'], z['hi'] - z['lo']))
    return zones[:MAX_ZONES]


def assess(rows, symbol, venue):
    if len(rows) < 40:
        return None

    # Only completed candles are expected in rows.
    last = rows[-1]
    pip = pip_size(symbol)
    rng = last['high'] - last['low']
    if rng <= 0:
        return None

    body = abs(last['close'] - last['open'])
    body_ratio = body / rng
    if body_ratio < CONFIRM_BODY:
        return None

    zones = zones_from_candles(rows[:-1], symbol)
    trend, trend_pips = trend_state(rows, symbol, venue)
    prev = rows[-9:-1]
    best = None
    for z in zones:
        width = z['hi'] - z['lo']
        if width > zone_cap(pip) + 1e-12:
            continue

        if z['kind'] == 'S':
            # Demand: price must touch the zone, reject it, and close above its upper edge.
            touched = last['low'] <= z['hi'] and last['high'] >= z['lo']
            held = last['close'] > z['hi']
            aligned = last['close'] > last['open']
            rejection_wick = min(last['open'], last['close']) - last['low']
            dist = max(last['close'] - z['hi'], 0.0)
            direction = 'CALL'
        else:
            # Supply: price must touch the zone, reject it, and close below its lower edge.
            touched = last['high'] >= z['lo'] and last['low'] <= z['hi']
            held = last['close'] < z['lo']
            aligned = last['close'] < last['open']
            rejection_wick = last['high'] - max(last['open'], last['close'])
            dist = max(z['lo'] - last['close'], 0.0)
            direction = 'PUT'

        # Require a visible rejection wick; avoids treating a plain directional candle as rejection.
        wick_ratio = rejection_wick / rng
        if not (touched and held and aligned):
            continue
        if wick_ratio < MIN_REJECTION_WICK_RATIO:
            continue
        if dist > MAX_ENTRY_DISTANCE_PIPS * pip + 1e-12:
            continue

        # Trend filter: never fade the 1-minute trend (a demand zone inside a downtrend is usually just a pause).
        if TREND_FILTER != 'off':
            if direction == 'CALL' and trend == 'DOWN':
                continue
            if direction == 'PUT' and trend == 'UP':
                continue
            if TREND_FILTER == 'with' and trend == 'RANGE':
                continue
        # Approach: price must have travelled into the zone, not been chopping inside it.
        if direction == 'CALL' and max(c['high'] for c in prev) < z['hi'] + APPROACH_PIPS * pip:
            continue
        if direction == 'PUT' and min(c['low'] for c in prev) > z['lo'] - APPROACH_PIPS * pip:
            continue

        # Expiry remains a heuristic; validate each duration with demo results.
        if body_ratio >= 0.80 and z['touches'] >= 4 and wick_ratio >= 0.20:
            expiry = 20
        elif body_ratio >= 0.70 and z['touches'] >= 3:
            expiry = 30
        else:
            expiry = 60

        score = (z['touches'] * 10
                 + body_ratio * 5
                 + wick_ratio * 3
                 - dist / pip
                 - width / pip
                 + (5 if z.get('flipped') else 0))
        if best is None or score > best['score']:
            best = {'direction': direction, 'zone': z, 'body': body_ratio,
                    'wick': wick_ratio, 'dist': dist, 'expiry': expiry,
                    'score': score, 'price': last['close'], 'time': last['time'],
                    'trend': trend, 'trend_pips': trend_pips}
    return best


def format_signal(venue, symbol, s):
    name = symbol.replace('_otc', '')
    market = 'OTC' if venue == 'otc' else 'FOREX'
    d = 'أعلى 🟢 CALL' if s['direction'] == 'CALL' else 'أقل 🔴 PUT'
    pip = pip_size(name); dc = dec(name); z = s['zone']
    t = datetime.fromtimestamp(s['time'] + (10 if venue == 'otc' else 60), timezone.utc)
    tr = {'UP': 'صاعد 📈', 'DOWN': 'هابط 📉', 'RANGE': 'عرضي ↔️'}[s.get('trend', 'RANGE')]
    tr += f' ({s.get("trend_pips", 0.0):+.1f} pip)'
    if z.get('flipped'):
        zt = '🔄 دعم انكسر وصار مقاومة (إعادة اختبار)' if z['kind'] == 'R' else '🔄 مقاومة انكسرت وصارت دعم (إعادة اختبار)'
    else:
        zt = 'مقاومة عادية' if z['kind'] == 'R' else 'دعم عادي'
    return (f'🔔 إشارة عرض وطلب — {market}\n'
            f'⏱ الفريم: {"10 ثوانٍ" if venue == "otc" else "1 دقيقة"} | {name}\n'
            f'الاتجاه: {d}\nالسعر المرجعي: {s["price"]:.{dc}f}\n'
            f'المنطقة: {z["lo"]:.{dc}f} – {z["hi"]:.{dc}f} | {z["touches"]} لمسات\n'
            f'نوع المنطقة: {zt}\n'
            f'ترند السوق (دقيقة): {tr}\n'
            f'تأكيد جسم الشمعة: {s["body"]*100:.0f}% | ذيل الرفض: {s.get("wick", 0)*100:.0f}% | البعد عن أقرب حد للمنطقة: {s["dist"]/pip:.2f} pip\n'
            f'⏳ الانتهاء المقترح: {s["expiry"]} ثانية\n'
            f'وقت إغلاق شمعة التأكيد: {t.strftime("%H:%M:%S")} UTC\n'
            '⚡ ادخل خلال ثوانٍ من وصول الرسالة؛ التأخير يغيّر سعر الدخول ويضعف الإشارة.\n'
            '⚠️ تنبيه تجريبي للمراجعة على حساب تجريبي؛ لا يفتح صفقات تلقائيًا.')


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


def atr_pips(rows, n, pip):
    """Average true range of the last n candles, in pips."""
    trs = []
    for i in range(len(rows) - n, len(rows)):
        c, p = rows[i], rows[i - 1]
        trs.append(max(c['high'] - c['low'], abs(c['high'] - p['close']), abs(c['low'] - p['close'])))
    return sum(trs) / len(trs) / pip


def rsi_value(closes, n=14):
    """Wilder RSI of a close series."""
    if len(closes) < n + 1:
        return 50.0
    gains = losses = 0.0
    for i in range(1, n + 1):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0.0)
        losses += max(-d, 0.0)
    ag, al = gains / n, losses / n
    for i in range(n + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (n - 1) + max(d, 0.0)) / n
        al = (al * (n - 1) + max(-d, 0.0)) / n
    if al == 0:
        return 100.0 if ag > 0 else 50.0
    return 100.0 - 100.0 / (1.0 + ag / al)


def assess_momentum(rows, symbol, venue):
    """Strategy 2, no zones: impulse -> pullback -> confirmation, INSIDE a clear 1-minute trend.
    CALL = uptrend, MOM_IMPULSE_CANDLES+ consecutive bullish candles, then 1..MOM_MAX_PULLBACK_CANDLES bearish
    candles that undo at most MOM_MAX_RETRACE of the impulse, then a strong bullish confirmation candle that closes
    back above the open of the last pullback candle. Candle strength: body >= MOM_BODY_RATIO of its range, tiny wick
    against the trade, body >= MOM_STRENGTH_MULT x the average body. Filters: ATR (market alive), RSI (not exhausted)."""
    if len(rows) < 60:
        return None
    pip = pip_size(symbol)
    trend, tpips = trend_state(rows, symbol, venue, MOM_TREND_MIN_PIPS)
    if trend == 'RANGE':
        return None
    direction = 'CALL' if trend == 'UP' else 'PUT'
    last, prev = rows[-1], rows[-2]
    rng = last['high'] - last['low']
    if rng <= 0:
        return None
    body = abs(last['close'] - last['open'])
    if (last['close'] > last['open']) != (direction == 'CALL') or last['close'] == last['open']:
        return None
    body_ratio = body / rng
    if body_ratio < MOM_BODY_RATIO:
        return None
    adverse = ((last['high'] - last['close']) if direction == 'CALL' else (last['close'] - last['low'])) / rng
    if adverse > MOM_MAX_ADVERSE_WICK:
        return None
    bodies = [abs(r['close'] - r['open']) for r in rows[-16:-2]]
    avg_body = sum(bodies) / len(bodies)
    if avg_body <= 0 or body < MOM_STRENGTH_MULT * avg_body:
        return None
    atr = atr_pips(rows[:-1], 14, pip)
    if atr < MOM_MIN_ATR_PIPS:
        return None
    sgn = 1 if direction == 'CALL' else -1
    # 1) pullback = 1..MOM_MAX_PULLBACK_CANDLES consecutive candles against the trend, right before the trigger
    k = 0
    while k < len(rows) - 2 and (rows[-2 - k]['close'] - rows[-2 - k]['open']) * sgn < 0:
        k += 1
    if k < 1 or k > MOM_MAX_PULLBACK_CANDLES:
        return None
    # 2) impulse = consecutive candles WITH the trend, right before the pullback
    j = 0
    while j < len(rows) - 2 - k and (rows[-2 - k - j]['close'] - rows[-2 - k - j]['open']) * sgn > 0:
        j += 1
    if j < MOM_IMPULSE_CANDLES or j > MOM_MAX_IMPULSE_CANDLES:
        return None
    pb_first, pb_last = rows[-1 - k], rows[-2]
    imp_first, imp_last = rows[-1 - k - j], rows[-2 - k]
    pullback = (pb_first['open'] - pb_last['close']) * sgn / pip
    impulse = (imp_last['close'] - imp_first['open']) * sgn / pip
    if impulse < atr or pullback < MOM_MIN_PULLBACK_PIPS or pullback > MOM_MAX_RETRACE * impulse:
        return None
    # 3) confirmation: the trigger candle recovers the last pullback candle
    if (last['close'] - pb_last['open']) * sgn <= 0:
        return None
    r = rsi_value([c['close'] for c in rows[-100:]])
    if (direction == 'CALL' and not 40 <= r <= MOM_RSI_LIMIT) or (direction == 'PUT' and not 100 - MOM_RSI_LIMIT <= r <= 60):
        return None
    # Room: do not trade straight into a wall. Reuse the supply/demand zones (incl. flipped ones) as the map.
    room = None
    if MOM_ROOM_PIPS > 0:
        price = last['close']
        for z in zones_from_candles(rows[:-1], symbol):
            if direction == 'CALL' and z['kind'] == 'R' and z['hi'] >= price:
                gap = max(z['lo'] - price, 0.0) / pip
            elif direction == 'PUT' and z['kind'] == 'S' and z['lo'] <= price:
                gap = max(price - z['hi'], 0.0) / pip
            else:
                continue
            if gap <= MOM_ROOM_PIPS:
                return None
            room = gap if room is None else min(room, gap)
    return {'kind': 'momentum', 'direction': direction, 'price': last['close'], 'time': last['time'],
            'expiry': 30 if venue == 'otc' else 60, 'trend': trend, 'trend_pips': tpips,
            'body': body_ratio, 'strength': body / avg_body, 'rsi': r, 'atr': atr, 'pullback': pullback,
            'impulse_n': j, 'pullback_n': k, 'retrace': pullback / impulse, 'room': room}


def format_momentum_signal(venue, symbol, s):
    name = symbol.replace('_otc', '')
    market = 'OTC' if venue == 'otc' else 'FOREX'
    d = 'أعلى 🟢 CALL' if s['direction'] == 'CALL' else 'أقل 🔴 PUT'
    dc = dec(name)
    t = datetime.fromtimestamp(s['time'] + (10 if venue == 'otc' else 60), timezone.utc)
    tr = {'UP': 'صاعد 📈', 'DOWN': 'هابط 📉', 'RANGE': 'عرضي ↔️'}[s['trend']] + f' ({s["trend_pips"]:+.1f} pip)'
    up = s['direction'] == 'CALL'
    room_txt = 'لا توجد منطقة معاكسة قريبة ✅' if s.get('room') is None else f'{s["room"]:.1f} pip حتى أقرب منطقة معاكسة ✅'
    pat = (f'{s["impulse_n"]} شموع {"صاعدة" if up else "هابطة"} ← تصحيح {s["pullback_n"]} '
           f'{"هابط" if up else "صاعد"} ← شمعة تأكيد {"صاعدة" if up else "هابطة"}')
    return (f'🔔 إشارة شموع وزخم (بدون دعم ومقاومة) — {market}\n'
            f'⏱ الفريم: {"10 ثوانٍ" if venue == "otc" else "1 دقيقة"} | {name}\n'
            f'الاتجاه: {d}\nالسعر المرجعي: {s["price"]:.{dc}f}\n'
            f'النمط: {pat}\n'
            f'قوة الشمعة: جسم {s["body"]*100:.0f}% من مداها | {s["strength"]:.1f}× متوسط الأجسام\n'
            f'RSI: {s["rsi"]:.0f} | ATR: {s["atr"]:.1f} pip | التصحيح: {s["pullback"]:.1f} pip ({s["retrace"]*100:.0f}% من الاندفاع)\n'
            f'ترند السوق (دقيقة): {tr}\n'
            f'المساحة أمامك: {room_txt}\n'
            f'⏳ الانتهاء المقترح: {s["expiry"]} ثانية\n'
            f'وقت إغلاق شمعة التأكيد: {t.strftime("%H:%M:%S")} UTC\n'
            '⚡ ادخل خلال ثوانٍ من وصول الرسالة؛ التأخير يغيّر سعر الدخول ويضعف الإشارة.\n'
            '⚠️ تنبيه تجريبي للمراجعة على حساب تجريبي؛ لا يفتح صفقات تلقائيًا.')



def handle_sd(venue, sym, rows):
    sig = assess(rows, sym.replace('_otc', ''), venue)
    if not sig:
        return
    if venue == 'otc' and not entry_is_fresh(sym, sig):
        return
    alert_key = (venue, sym)
    zone = sig['zone']
    pip = pip_size(sym.replace('_otc', ''))
    zone_key = (venue, sym, zone['kind'], round(zone['lo'] / pip), round(zone['hi'] / pip))
    now = time.time()
    if now - LAST_ALERT.get(alert_key, 0) < COOLDOWN_SECONDS:
        return
    if now - LAST_ZONE_ALERT.get(zone_key, 0) < ZONE_COOLDOWN_SECONDS:
        return
    # Cooldown starts on the early notice to avoid repeated scheduled alerts.
    LAST_ALERT[alert_key] = now
    LAST_ZONE_ALERT[zone_key] = now
    schedule_early_entry('supply/demand', venue, sym, sig)


def handle_momentum(venue, sym, rows):
    sig = assess_momentum(rows, sym.replace('_otc', ''), venue)
    if not sig:
        return
    if venue == 'otc' and not entry_is_fresh(sym, sig):
        return
    key = ('mom', venue, sym)
    now = time.time()
    if now - LAST_ALERT.get(key, 0) < MOM_COOLDOWN_SECONDS:
        return
    LAST_ALERT[key] = now
    schedule_early_entry('momentum', venue, sym, sig)


def strategy_assessment(name, venue, sym, rows):
    """Re-run the selected strategy using the latest completed candles."""
    plain = sym.replace('_otc', '')
    if name == 'supply/demand':
        return assess(rows, plain, venue)
    if name == 'momentum':
        return assess_momentum(rows, plain, venue)
    return None


def strategy_formatter(name, venue, sym, sig):
    if name == 'supply/demand':
        return format_signal(venue, sym, sig)
    return format_momentum_signal(venue, sym, sig)


def schedule_early_entry(name, venue, sym, sig):
    """Send a heads-up now and revalidate the same strategy/direction after 10 seconds."""
    now = time.time()
    key = (name, venue, sym)
    conflict = False
    with LOCK:
        # Opposite pending directions on the same pair are ambiguous: cancel both.
        for old_key, old in list(PENDING_ENTRIES.items()):
            if old['venue'] == venue and old['sym'] == sym and old['direction'] != sig['direction']:
                PENDING_ENTRIES.pop(old_key, None)
                conflict = True
        if conflict:
            pass
        else:
            pending = PENDING_ENTRIES.get(key)
            if pending and now < pending['target']:
                return
            target = now + EARLY_NOTICE_SECONDS
            PENDING_ENTRIES[key] = {
                'name': name, 'venue': venue, 'sym': sym,
                'direction': sig['direction'], 'target': target,
                'created': now, 'source_time': sig.get('time', 0),
            }
    if conflict:
        send(f'⚠️ إلغاء التنبيه المبكر للزوج {sym.replace("_otc", "")}: الاستراتيجيتان أعطتا اتجاهين متعارضين. ننتظر فرصة أوضح.')
        return
    name_ar = 'العرض والطلب' if name == 'supply/demand' else 'الشموع والزخم'
    market = 'OTC' if venue == 'otc' else 'Forex'
    direction = 'CALL 🟢 أعلى' if sig['direction'] == 'CALL' else 'PUT 🔴 أقل'
    dc = dec(sym.replace('_otc', ''))
    target_dt = datetime.fromtimestamp(target, timezone.utc)
    send(
        f'⏰ تنبيه مبكر — فرصة محتملة\n'
        f'الاستراتيجية: {name_ar} | {market}\n'
        f'الزوج: {sym.replace("_otc", "")}\n'
        f'الاتجاه المحتمل: {direction}\n'
        f'السعر المرجعي: {sig["price"]:.{dc}f}\n'
        f'موعد إعادة الفحص والدخول المقترح: {target_dt.strftime("%H:%M:%S")} UTC '
        f'(بعد {EARLY_NOTICE_SECONDS} ثانية تقريبًا)\n'
        f'⚠️ ليس دخولًا الآن. سيعيد البوت فحص الشروط عند الموعد، وإذا لم تعد مكتملة سيلغي التنبيه.'
    )


def process_scheduled_entries():
    """At target time, re-assess and send final entry only if the setup still holds."""
    now = time.time()
    with LOCK:
        due = [(k, v.copy()) for k, v in PENDING_ENTRIES.items() if now >= v['target']]
    for key, p in due:
        name, venue, sym = key
        try:
            with LOCK:
                rows = list(CANDLES[venue][sym])
            valid = strategy_assessment(name, venue, sym, rows) if len(rows) >= 40 else None
            if not valid or valid.get('direction') != p['direction']:
                send(
                    f'❌ إلغاء فرصة الدخول\n'
                    f'الاستراتيجية: {"العرض والطلب" if name == "supply/demand" else "الشموع والزخم"}\n'
                    f'الزوج: {sym.replace("_otc", "")}\n'
                    f'السبب: الشروط لم تعد مكتملة أو تغير الاتجاه.'
                )
            elif venue == 'otc' and not entry_is_fresh(sym, valid):
                send(f'❌ إلغاء فرصة الدخول — {sym.replace("_otc", "")}: السعر تحرك أو وصلت البيانات متأخرة.')
            else:
                title = 'العرض والطلب' if name == 'supply/demand' else 'الشموع والزخم'
                send(
                    f'✅ تأكيد الدخول الآن — {title}\n'
                    f'الزوج: {sym.replace("_otc", "")}\n'
                    f'الاتجاه: {"CALL 🟢 أعلى" if valid["direction"] == "CALL" else "PUT 🔴 أقل"}\n'
                    + strategy_formatter(name, venue, sym, valid)
                )
                track_signal(venue, sym, valid)
        except Exception as e:
            log.warning('Scheduled entry %s %s failed: %s', sym, name, type(e).__name__)
        finally:
            with LOCK:
                current = PENDING_ENTRIES.get(key)
                if current and current.get('target') == p['target']:
                    PENDING_ENTRIES.pop(key, None)


def scan_loop():
    while not STOP.is_set():
        for venue, symbols in (('otc', OTC_SYMBOLS), ('forex', FOREX_SYMBOLS)):
            for sym in symbols:
                with LOCK: rows = list(CANDLES[venue][sym])
                if len(rows) < 40: continue
                last_t = rows[-1]['time']
                key = (venue, sym)
                if LAST_PROCESSED.get(key) == last_t: continue
                LAST_PROCESSED[key] = last_t
                for name, fn in (('supply/demand', handle_sd), ('momentum', handle_momentum)):
                    if name == 'momentum' and not MOM_ENABLED:
                        continue
                    try:                         # one failing strategy/pair must not stop the scanner
                        fn(venue, sym, rows)
                    except Exception as e:
                        log.warning('%s %s failed: %s: %s', name, sym, type(e).__name__, e)
        process_scheduled_entries()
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
                        'البوت تنبيهات فقط. OTC: فريم 10 ثوانٍ من بث الأسعار. Forex: فريم دقيقة.\n'
                        f'الاستراتيجية: مناطق دعم ومقاومة من شكل الشموع (ذيل + حافة الجسم)، ارتدت {MIN_TOUCHES} مرات، أقوى منطقتين، تأكيد شمعة ≥{CONFIRM_BODY*100:.0f}%، قرب الدخول ≤{MAX_ENTRY_DISTANCE_PIPS} pip.\n'
                        'الانتهاء يختاره البوت: 20/30/60 ثانية.\n'
                        f'فلتر الترند: {TREND_FILTER} | منطقة تُحسب فقط لو ارتد السعر منها ≥{MIN_REACTION_PIPS} pip. الدعم المكسور يصير مقاومة (والعكس) ويُتداول عند إعادة الاختبار.\n'
                        f'استراتيجية ثانية: شموع وزخم بدون دعم ومقاومة ({"مفعّلة" if MOM_ENABLED else "معطّلة"}): اندفاع {MOM_IMPULSE_CANDLES} شموع ثم تصحيح ثم شمعة تأكيد قوية داخل الترند، مع RSI وATR.\n'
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
                                  f'شروط الفلترة: لمسات≥{MIN_TOUCHES} | عرض المنطقة≤{CANDLE_ZONE_MAX_PIPS} pip | جسم≥{CONFIRM_BODY*100:.0f}% | ذيل رفض≥{MIN_REJECTION_WICK_RATIO*100:.0f}% | بعد≤{MAX_ENTRY_DISTANCE_PIPS} pip')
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
    FOREX_ENABLED = bool(access.get('forex'))
    if not FOREX_ENABLED: log.warning('كتاب forex غير مفتوح في مفتاحك؛ تنبيهات الفوركس الحقيقي لن تعمل حتى تفتح الكتاب.')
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
    # Forex warm-up, one request per pair.
    if access.get('forex'):
        for sym in FOREX_SYMBOLS:
            try: seed_history('forex', sym, 60, 400)
            except Exception as e: log.warning('Forex history %s unavailable: %s', sym, e)
    load_results()
    send(f'✅ بدأ البوت باستراتيجيتين مستقلتين. OTC فريم 10 ثوانٍ، والفوركس الحقيقي فريم دقيقة. تنبيه مبكر قبل الدخول بـ{EARLY_NOTICE_SECONDS} ثانية، ثم إعادة فحص وإلغاء إذا لم تستمر الشروط. التنبيهات فقط دون تنفيذ صفقات.')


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
