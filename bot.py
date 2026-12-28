"""Pocket Option OTC alert bot: ZigZag (5,5,3 + 12,5,3) turn + confirmation candle + RSI 14 on 1-minute candles. Expiry 3 minutes. Never places trades."""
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

# --- Strategy: ZigZag turn + confirmation candle + RSI, 1-minute candles ---
TF = 60
EXPIRY = 180
ZZ_DEPTH = 5
ZZ_DEVIATION = 5      # points (1 point = 0.1 pip)
ZZ_BACKSTEP = 3
ZZ2_DEPTH = 12        # second ZigZag, default settings 12,5,3
RSI_PERIOD = 14
MIN_CANDLES = 30
MAX_PIVOT_PIPS = 6.0   # reject late entries: distance from the ZigZag bottom/top
MAX_BREAK_PIPS = 2.0   # reject if price is further than this past the broken high/low
RSI_BUY_MIN = 55
RSI_SELL_MAX = 45
MIN_BODY = 0.60        # confirmation candle body / range
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))


SIGNAL_LOG = os.getenv('SIGNAL_LOG', 'signals_A_C_v5.csv')              # use a Railway Volume path (e.g. /data/signals.csv) to keep it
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
CSV_FIELDS = ['utc_time', 'strategy', 'symbol', 'direction', 'expiry_s', 'pivot', 'rsi', 'body_pct', 'break_pips',
              'theory_entry', 'alert_price', 'exit', 'exit_theory', 'result', 'result_theory']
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
        # price at expiry = last tick at or before the expiry second
        for p in PENDING:
            if p['sym'] != symbol:
                continue
            for field, due in (('exit', p['due']), ('exit_theory', p['due_theory'])):
                if ts <= due:
                    p['px_' + field] = (ts, price)
                elif field not in p:
                    seen = p.get('px_' + field)
                    p[field] = seen[1] if seen and due - seen[0] <= 3 else None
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


def outcome(direction, entry, exit_price):
    if exit_price == entry:
        return 'TIE'
    return 'WIN' if (exit_price > entry) == (direction == 'CALL') else 'LOSS'


def resolve_pending():
    now = time.time()
    done, keep = [], []
    with LOCK:
        for p in PENDING:
            missing = 'exit' not in p or 'exit_theory' not in p
            if now < p['due'] or (missing and now < p['due'] + 10):
                keep.append(p)
                continue
            for field, due in (('exit', p['due']), ('exit_theory', p['due_theory'])):
                if field not in p:   # no tick after expiry yet
                    seen = p.get('px_' + field)
                    p[field] = seen[1] if seen and due - seen[0] <= 3 else None
            dc = dec(p['sym'].replace('_otc', ''))
            fmt = lambda v, d=dc: '' if v is None else f'{v:.{d}f}'
            result = lambda entry, out: 'UNKNOWN' if out is None else outcome(p['dir'], entry, out)
            done.append({'utc_time': datetime.fromtimestamp(p['alert_time'], timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                         'strategy': p['strategy'], 'symbol': p['sym'].replace('_otc', ''), 'direction': p['dir'],
                         'expiry_s': p['expiry'], 'pivot': fmt(p['pivot']), 'rsi': fmt(p['rsi'], 1),
                         'body_pct': fmt(p['body_pct'], 1), 'break_pips': fmt(p['break_pips'], 2),
                         'theory_entry': fmt(p['theory_entry']), 'alert_price': fmt(p['alert_price']),
                         'exit': fmt(p['exit']), 'exit_theory': fmt(p['exit_theory']),
                         'result': result(p['alert_price'], p['exit']),
                         'result_theory': result(p['theory_entry'], p['exit_theory'])})
        PENDING[:] = keep
    if not done:
        return
    RESULTS.extend(done)
    try:
        new = not os.path.exists(SIGNAL_LOG)
        with open(SIGNAL_LOG, 'a', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
            if new:
                writer.writeheader()
            writer.writerows(done)
    except OSError as e:
        log.warning('Could not write results: %s', e)
    save_pending()


def load_results():
    try:
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != CSV_FIELDS:
                raise SystemExit(f'{SIGNAL_LOG} has old columns: set SIGNAL_LOG to a new file name')
            RESULTS.extend(reader)
        log.info('Loaded %d results from %s', len(RESULTS), SIGNAL_LOG)
    except FileNotFoundError:
        pass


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
    """1-minute candles: only minutes holding all six consecutive 10s candles."""
    groups = defaultdict(list)
    for c in rows:
        groups[c['time'] // TF * TF].append(c)
    out = []
    for t, g in sorted(groups.items()):
        g.sort(key=lambda c: c['time'])
        if [c['time'] for c in g] != list(range(t, t + TF, 10)):
            continue
        out.append({'time': t, 'open': g[0]['open'], 'high': max(c['high'] for c in g),
                    'low': min(c['low'] for c in g), 'close': g[-1]['close']})
    return out


def zigzag(rows, depth, deviation, backstep):
    """Alternating swing points as (index, 'L' or 'H', price)."""
    pivots = []
    for i in range(depth - 1, len(rows)):
        window = rows[i - depth + 1:i + 1]
        for kind, key, best in (('L', 'low', min), ('H', 'high', max)):
            price = rows[i][key]
            if price != best(c[key] for c in window):
                continue
            if not pivots:
                pivots.append((i, kind, price))
                continue
            j, last_kind, last_price = pivots[-1]
            if kind == last_kind:   # same side: move the point if more extreme
                if (price < last_price) if kind == 'L' else (price > last_price):
                    pivots[-1] = (i, kind, price)
            elif i - j >= backstep and abs(price - last_price) >= deviation:
                pivots.append((i, kind, price))
    return pivots


def zigzag_turn(rows, symbol):
    """Each ZigZag is calculated on its own; both must end at the same pivot.
    The confirmation candle (last row) is left out so it cannot create the pivot."""
    deviation = ZZ_DEVIATION * pip_size(symbol) / 10
    history, last = rows[:-1], rows[-1]
    fast = zigzag(history, ZZ_DEPTH, deviation, ZZ_BACKSTEP)
    slow = zigzag(history, ZZ2_DEPTH, deviation, ZZ_BACKSTEP)
    if len(fast) < 2 or len(slow) < 2 or fast[-1][:2] != slow[-1][:2]:
        return None
    index, kind, price = fast[-1]
    if len(rows) - 1 - index > ZZ_BACKSTEP:
        return None
    if (kind == 'L' and last['low'] <= price) or (kind == 'H' and last['high'] >= price):
        return None
    return 'CALL' if kind == 'L' else 'PUT', price, rows[index]['time']


def assess(rows, symbol, count_diag=False):
    def hit(reason):
        if count_diag: DIAG_COUNTS[symbol][reason] += 1
        return None
    if len(rows) < MIN_CANDLES:
        return hit('تاريخ غير كافٍ')
    if any(b['time'] - a['time'] != TF for a, b in zip(rows[-16:-1], rows[-15:])):
        return hit('شموع ناقصة')
    turn = zigzag_turn(rows, symbol)
    if not turn:
        return hit('لا يوجد انعطاف ZigZag')
    direction, pivot_price, pivot_time = turn
    last, prev = rows[-1], rows[-2]
    if direction == 'CALL':
        confirmed = last['close'] > last['open'] and last['close'] > prev['high']
    else:
        confirmed = last['close'] < last['open'] and last['close'] < prev['low']
    if not confirmed:
        return hit('لا يوجد تأكيد شمعة')
    span = last['high'] - last['low']
    body = abs(last['close'] - last['open']) / span if span > 0 else 0.0
    if body < MIN_BODY - 1e-6:
        return hit('جسم الشمعة أقل من 60%')
    level = prev['high'] if direction == 'CALL' else prev['low']
    broke = abs(last['close'] - level) / pip_size(symbol)
    if broke > MAX_BREAK_PIPS + 1e-6:
        return hit('تجاوز مستوى الكسر أكثر من الحد')
    from_pivot = abs(last['close'] - pivot_price) / pip_size(symbol)
    if from_pivot > MAX_PIVOT_PIPS + 1e-6:
        return hit('دخول متأخر: بعيد عن القاع/القمة')
    value = rsi([c['close'] for c in rows], RSI_PERIOD)
    if value is None or not (value >= RSI_BUY_MIN if direction == 'CALL' else value <= RSI_SELL_MAX):
        return hit('RSI خارج الحد (شراء 55+ / بيع 45-)')
    hit('استوفت الشروط')
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'pivot_price': pivot_price, 'pivot_time': pivot_time, 'rsi': value,
            'level': level, 'break_pips': broke, 'from_pivot_pips': from_pivot, 'body_pct': body * 100}


def format_signal(symbol, sig):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    call = sig['direction'] == 'CALL'
    closed = datetime.fromtimestamp(sig['time'] + TF, timezone.utc)
    return (f'🔔 إشارة ZigZag + شمعة تأكيد + RSI — OTC\n'
            f'⏱ الفريم: دقيقة | {name}\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر المرجعي: {sig["price"]:.{dc}f}\n'
            f'ZigZag 5/5/3 و12/5/3: اجتمعا في {"قاع" if call else "قمة"} {sig["pivot_price"]:.{dc}f}\n'
            f'RSI: {sig["rsi"]:.1f} ({"55 أو أعلى" if call else "45 أو أقل"})\n'
            f'شمعة التأكيد: جسم {sig["body_pct"]:.0f}% | تجاوز الكسر {sig["break_pips"]:.2f} pip\n'
            f'التحليل: الدخول يبعد {sig["from_pivot_pips"]:.1f} pip عن {"القاع" if call else "القمة"} (الحد {MAX_PIVOT_PIPS:g})\n'
            f'⏳ مدة الصفقة: 3 دقائق | إغلاق شمعة التأكيد: {closed.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')


def pending_path():
    return SIGNAL_LOG + '.pending.json'


def save_pending():
    """Atomic write, so a restart never finds a half-written file."""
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
            PENDING[:] = saved
        log.info('Restored %d pending signals', len(saved))
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as e:
        log.warning('Could not restore pending signals: %s', e)


def track_signal(sym, sig, alert_price):
    now = time.time()
    expiry = sig.get('expiry', EXPIRY)
    with LOCK:
        PENDING.append({'strategy': sig.get('strategy', 'A'), 'sym': sym, 'dir': sig['direction'], 'expiry': expiry,
                        'theory_entry': sig['price'], 'alert_price': alert_price, 'alert_time': now,
                        'due': now + expiry, 'due_theory': sig['time'] + sig.get('bar', TF) + expiry,
                        'pivot': sig.get('pivot_price'), 'rsi': sig.get('rsi'),
                        'body_pct': sig.get('body_pct', sig.get('candle_body_pct')),
                        'break_pips': sig.get('break_pips', sig.get('breakout_pips'))})
    save_pending()


def stats_text():
    out = []
    for code in ('A', 'C'):
        rs = [r for r in RESULTS if r['strategy'] == code]
        pending = sum(1 for p in PENDING if p['strategy'] == code)
        w, l, pct = _wl(rs)
        tw, tl, tpct = _wl([{'result': r['result_theory']} for r in rs])
        text = (f'📊 استراتيجية {code} | {len(rs)} إشارة | معلّقة: {pending}\n'
                f'من سعر التنبيه: {w} ربح / {l} خسارة = {pct:.0f}%\n'
                f'من سعر الإغلاق النظري: {tw} / {tl} = {tpct:.0f}%')
        if len(rs) < 100:
            text += '\n⚠️ العينة أقل من 100 إشارة؛ النسبة أولية.'
        out.append(text)
    return '\n\n'.join(out)


def breakdown_report():
    """Win rate (from the alert price) by RSI, candle body and breakout distance."""
    def strength(r):   # mirror PUT so 45 counts the same as a CALL at 55
        return float(r['rsi']) if r['direction'] == 'CALL' else 100 - float(r['rsi'])
    groups = (
        ('RSI (البيع معكوس: 45 = 55)', strength, (('55-60', 60), ('60-70', 70), ('70+', 1e9))),
        ('جسم الشمعة %', lambda r: float(r['body_pct']), (('60-70', 70), ('70-85', 85), ('85-100', 1e9))),
        ('تجاوز الكسر pip', lambda r: float(r['break_pips']), (('0-0.5', 0.5), ('0.5-1', 1.0), ('1-2', 1e9))),
    )
    out = ['📈 تقرير استراتيجية A (من سعر التنبيه)']
    for title, value, bands in groups:
        out.append('\n' + title)
        low = -1e9
        for label, high in bands:
            w, l, pct = _wl([r for r in RESULTS if r['strategy'] == 'A' and low <= value(r) < high])
            low = high
            out.append(f'{label}: {w} ربح / {l} خسارة' + (f' = {pct:.0f}%' if w + l else ''))
    out.append('\n⚠️ أي خانة أقل من 30 إشارة لا تعتمد عليها.')
    return '\n'.join(out)


def diag_report():
    out = ['🔬 تشخيص الشروط (منذ التشغيل)']
    for sym in OTC_SYMBOLS:
        name = sym.replace('_otc', '')
        counts = DIAG_COUNTS.get(name)
        out.append(name + ': ' + (' | '.join(f'{k}: {v}' for k, v in counts.items()) if counts else 'لم تسجل تحليلات بعد'))
    return '\n'.join(out)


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
        close_time = sig['time'] + sig.get('bar', TF)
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










# ===== Strategy C: EMA 50/150 + MACD + ZigZag + strong breakout candle (10s, 30s) =====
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
MACD_MIN_PEAK_PIPS = float(os.getenv('MACD_MIN_PEAK_PIPS', '0.5'))  # how high/low MACD must reach before the cross
MACD_PEAK_LOOKBACK = 12  # candles searched for that peak/bottom
MACD_MIN_HIST_PIPS = float(os.getenv('MACD_MIN_HIST_PIPS', '0.08'))  # minimum crossover strength
C_DIAG = defaultdict(lambda: defaultdict(int))
LAST_REJECT = {}
C_PROCESSED = {}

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

def assess_new_strategy(rows, symbol, count_diag=False):
    """Require a MACD cross on the last completed candle, EMA trend, confirmed ZigZag structure, breakout and candle confirmation."""
    key = symbol.replace('_otc', '')
    def hit(reason):
        if count_diag: C_DIAG[key][reason] += 1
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
        if count_diag: C_DIAG[key]['ema_up'] += 1
        if not bull: return hit('no_macd_bull_cross')
        if zigzag_state != 'UP': return hit('zigzag_not_bullish')
        direction, trend = 'CALL', 'UP'
    elif ema50 < ema150:
        if count_diag: C_DIAG[key]['ema_down'] += 1
        if not bear: return hit('no_macd_bear_cross')
        if zigzag_state != 'DOWN': return hit('zigzag_not_bearish')
        direction, trend = 'PUT', 'DOWN'
    else:
        return hit('ema_range')
    if count_diag: C_DIAG[key]['macd_cross_' + direction.lower()] += 1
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
            for reason in failed: C_DIAG[key][reason] += 1
            prev = rows[-2]
            avg = sum(c['high'] - c['low'] for c in rows[-11:-1]) / 10
            moved = last['close'] - prev['high'] if direction == 'CALL' else prev['low'] - last['close']
            LAST_REJECT[key] = (f'{direction} | جسم {body_pct:.1f}% (المطلوب {MIN_CANDLE_BODY_RATIO:.0%}) | '
                                f'مدى {range_ratio:.2f}x (المطلوب {MIN_CANDLE_RANGE_RATIO:.2f}x) | '
                                f'اختراق {moved / pip_size(symbol):.2f} pip (المطلوب {MIN_BREAKOUT_RATIO * avg / pip_size(symbol):.2f} pip) | '
                                + '، '.join(REJECT_LABELS[x] for x in failed))
            log.info('Rejected %s: %s', key, LAST_REJECT[key])
        return None
    if count_diag: C_DIAG[key]['qualified'] += 1
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'trend': trend, 'ema50': ema50, 'ema150': ema150, 'ema_gap_pips': ema_gap_pips,
            'zigzag_state': zigzag_state,
            'zigzag_last_pivot': (f"{pivots[-1]['type']}@{pivots[-1]['price']:.{dec(symbol)}f}" if pivots else 'N/A'),
            'macd': macd_line,
            'macd_signal': macd_sig, 'macd_hist': macd_hist, 'macd_cross_age': 0, 'macd_peak_pips': sign * max(recent), 'breakout_pips': (last['close'] - rows[-2]['high'] if direction == 'CALL' else rows[-2]['low'] - last['close']) / pip_size(symbol), 'macd_hist_pips': hist_pips, 'shape': candle_shape(last, rows[-2], direction),
            'candle_body_pct': body_pct, 'candle_range_ratio': range_ratio, 'expiry': 30}

def c_diag_report():
    labels = {'ema_up':'ترند صاعد','ema_down':'ترند هابط','macd_cross_call':'تقاطع MACD صاعد','macd_cross_put':'تقاطع MACD هابط',
              'no_macd_bull_cross':'رفض: لا يوجد تقاطع MACD صاعد','no_macd_bear_cross':'رفض: لا يوجد تقاطع MACD هابط',
              'zigzag_not_bullish':'رفض: ZigZag لا يؤكد قممًا وقيعانًا صاعدة','zigzag_not_bearish':'رفض: ZigZag لا يؤكد قممًا وقيعانًا هابطة',
              **REJECT_LABELS, 'ema_range':'رفض: المتوسطات بلا اتجاه واضح',
              'qualified':'فرص استوفت الشروط','no_macd_peak':f'رفض: MACD لم يصل قمة/قاع ({MACD_MIN_PEAK_PIPS} pip) قبل التقاطع','weak_macd_cross':f'رفض: تقاطع MACD ضعيف (أقل من {MACD_MIN_HIST_PIPS} pip)','candle_gap':'رفض: فيه شموع ناقصة','insufficient_history':'تاريخ شموع غير كافٍ','indicator_not_ready':'المؤشرات غير جاهزة',
               'ema_gap_too_small':f'رفض: فرق EMA أقل من {EMA_MIN_GAP_PIPS:.1f} pip'}
    out = ['🔬 تشخيص شروط الاستراتيجية (منذ تشغيل البوت)']
    for sym in OTC_SYMBOLS:
        name = sym.replace('_otc','')
        counts = C_DIAG[name]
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


def handle_c(sym, rows):
    sig = assess_new_strategy(rows, sym.replace('_otc', ''), count_diag=True)
    if not sig:
        return
    sig.update(strategy='C', bar=10, expiry=30)
    if not entry_is_fresh(sym, sig) or time.time() - LAST_ALERT.get(('C', sym), 0) < COOLDOWN_SECONDS:
        return
    with LOCK:
        live = LIVE_BUCKETS[sym].get('current')
    sign = 1 if sig['direction'] == 'CALL' else -1
    level = sig['price'] - sign * sig['breakout_pips'] * pip_size(sym.replace('_otc', ''))
    if not live or sign * (live['close'] - level) <= 0:   # price fell back through the breakout
        return
    alert_price = live['close']
    send('🅲 استراتيجية C\n' + format_new_signal(sym, sig))
    LAST_ALERT[('C', sym)] = time.time()
    track_signal(sym, sig, alert_price)


def scan_loop():
    last_pivot = {}
    while not STOP.is_set():
        for sym in OTC_SYMBOLS:
            with LOCK:
                if sym in BACKFILL:
                    continue
                raw = list(CANDLES['otc'][sym])
            # Strategy C: every new 10s candle
            if len(raw) >= EMA_SLOW + 10 and C_PROCESSED.get(sym) != raw[-1]['time']:
                C_PROCESSED[sym] = raw[-1]['time']
                try:
                    handle_c(sym, raw)
                except Exception as e:
                    log.warning('Strategy C %s failed: %s: %s', sym, type(e).__name__, e)
            # act only when a minute has just completed
            if not raw or raw[-1]['time'] % TF != TF - 10 or LAST_PROCESSED.get(sym) == raw[-1]['time']:
                continue
            LAST_PROCESSED[sym] = raw[-1]['time']
            try:
                rows = to_minutes(raw)
                if not rows or rows[-1]['time'] != raw[-1]['time'] - (TF - 10):
                    continue
                sig = assess(rows, sym.replace('_otc', ''), count_diag=True)
                if not sig or last_pivot.get(sym) == sig['pivot_time'] or not entry_is_fresh(sym, sig):
                    continue
                if time.time() - LAST_ALERT.get(sym, 0) < COOLDOWN_SECONDS:
                    continue
                # the live price must also still be within the limit
                with LOCK:
                    live = LIVE_BUCKETS[sym].get('current')
                sign = 1 if sig['direction'] == 'CALL' else -1
                if not live or sign * (live['close'] - sig['level']) / pip_size(sym.replace('_otc', '')) > MAX_BREAK_PIPS:
                    continue
                if sign * (live['close'] - sig['level']) <= 0:   # fell back through the breakout level
                    continue
                if abs(live['close'] - sig['pivot_price']) / pip_size(sym.replace('_otc', '')) > MAX_PIVOT_PIPS:
                    continue
                alert_price = live['close']
                send(format_signal(sym, sig))
                LAST_ALERT[sym] = time.time()
                last_pivot[sym] = sig['pivot_time']
                track_signal(sym, sig, alert_price)
            except Exception as e:
                log.warning('Strategy %s failed: %s: %s', sym, type(e).__name__, e)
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
                        'تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى، والبعد عن القاع/القمة 6 pip كحد أقصى. مدة الصفقة 3 دقائق (استراتيجية A). استراتيجية C: EMA 50/150 + MACD + ZigZag + شمعة اختراق قوية، فريم 10 ثوانٍ ومدة 30 ثانية.\n/status | /diag | /diagstrategy | /stats | /report | /diagc'})
                elif txt == '/diagstrategy':
                    telegram('sendMessage', {'chat_id': chat, 'text': diag_report()})
                elif txt == '/diagc':
                    report = c_diag_report()
                    for i in range(0, len(report), 4000):
                        telegram('sendMessage', {'chat_id': chat, 'text': report[i:i + 4000]})
                elif txt == '/report':
                    telegram('sendMessage', {'chat_id': chat, 'text': breakdown_report()})
                elif txt == '/stats':
                    telegram('sendMessage', {'chat_id': chat, 'text': stats_text()})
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
                                  'تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى، والبعد عن القاع/القمة 6 pip كحد أقصى. مدة الصفقة 3 دقائق (استراتيجية A). استراتيجية C: EMA 50/150 + MACD + ZigZag + شمعة اختراق قوية، فريم 10 ثوانٍ ومدة 30 ثانية.')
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
    send('✅ بدأ البوت. تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى، والبعد عن القاع/القمة 6 pip كحد أقصى. مدة الصفقة 3 دقائق (استراتيجية A). استراتيجية C: EMA 50/150 + MACD + ZigZag + شمعة اختراق قوية، فريم 10 ثوانٍ ومدة 30 ثانية.')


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
