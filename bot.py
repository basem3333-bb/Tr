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
MAX_BREAK_PIPS = 2.0   # reject if price is further than this past the broken high/low
RSI_BUY_MIN = 55
RSI_SELL_MAX = 45
MIN_BODY = 0.60        # confirmation candle body / range
MAX_SIGNAL_AGE_SECONDS = int(os.getenv('MAX_SIGNAL_AGE_SECONDS', '4'))
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))


SIGNAL_LOG = os.getenv('SIGNAL_LOG', 'signals_zigzag_rsi_1m_v2.csv')              # use a Railway Volume path (e.g. /data/signals.csv) to keep it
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
CSV_FIELDS = ['utc_time', 'symbol', 'direction', 'pivot', 'rsi', 'entry', 'exit', 'expiry_s', 'suggested_s', 'result']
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
                             'symbol': p['sym'].replace('_otc', ''), 'direction': p['dir'], 'pivot': p['pivot'], 'rsi': f"{p['rsi']:.1f}",
                             'entry': f"{p['entry']:.{dc}f}", 'exit': f"{ex:.{dc}f}",
                             'expiry_s': EXPIRY, 'suggested_s': EXPIRY, 'result': res})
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
                SIGNAL_LOG = os.getenv('ZIGZAG_SIGNAL_LOG', base + '_zigzag_rsi' + (ext or '.csv'))
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            rd = csv.DictReader(f)
            rows = list(rd)
        for r in rows:
            # Only load rows recorded by this ZigZag/RSI strategy; older strategy rows are ignored.
            if not all(k in r for k in ('pivot', 'rsi', 'expiry_s', 'result')):
                continue
            r['expiry_s'] = int(r['expiry_s'])
            r['suggested_s'] = int(r['suggested_s'])
            RESULTS.append(r)
        log.info('Loaded %d ZigZag/RSI results from %s', len(RESULTS), SIGNAL_LOG)
    except FileNotFoundError:
        pass
    except Exception as e:
        log.warning('Could not read %s: %s', SIGNAL_LOG, type(e).__name__)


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
    return [{'time': t, 'open': g[0]['open'], 'high': max(c['high'] for c in g),
             'low': min(c['low'] for c in g), 'close': g[-1]['close']}
            for t, g in sorted(groups.items()) if len(g) == 6]


def zigzag_turn(rows, symbol):
    """Both ZigZags (5,5,3 and 12,5,3) must turn at the same bottom/top,
    within the last BACKSTEP candles before the current one."""
    need = ZZ_DEVIATION * pip_size(symbol) / 10
    for back in range(1, ZZ_BACKSTEP + 1):
        p = len(rows) - 1 - back
        window, after = rows[p - ZZ_DEPTH + 1:p + 1], rows[p:]
        slow = rows[p - ZZ2_DEPTH + 1:p + 1]
        low, high = rows[p]['low'], rows[p]['high']
        if low == min(c['low'] for c in slow + after) and max(c['high'] for c in window) - low >= need:
            return 'CALL', low, rows[p]['time']
        if high == max(c['high'] for c in slow + after) and high - min(c['low'] for c in window) >= need:
            return 'PUT', high, rows[p]['time']
    return None


def assess(rows, symbol, count_diag=False):
    def hit(reason):
        if count_diag: DIAG_COUNTS[symbol][reason] += 1
        return None
    if len(rows) < MIN_CANDLES:
        return hit('تاريخ غير كافٍ')
    if any(b['time'] - a['time'] != TF for a, b in zip(rows[-9:-1], rows[-8:])):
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
        return hit('تجاوز مستوى الكسر أكثر من 2 pip')
    value = rsi([c['close'] for c in rows], RSI_PERIOD)
    if value is None or not (value >= RSI_BUY_MIN if direction == 'CALL' else value <= RSI_SELL_MAX):
        return hit('RSI خارج الحد (شراء 55+ / بيع 45-)')
    hit('استوفت الشروط')
    return {'direction': direction, 'price': last['close'], 'time': last['time'],
            'pivot_price': pivot_price, 'pivot_time': pivot_time, 'rsi': value,
            'level': level, 'break_pips': broke, 'body_pct': body * 100}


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
            f'⏳ مدة الصفقة: 3 دقائق | إغلاق شمعة التأكيد: {closed.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات تلقائيًا.')


def track_signal(sym, sig):
    with LOCK:
        PENDING.append({'venue': 'otc', 'sym': sym, 'dir': sig['direction'], 'entry': sig['price'],
                        'sig_time': sig['time'] + TF, 'due': sig['time'] + TF + EXPIRY, 'tf': 10,
                        'pivot': sig['pivot_price'], 'rsi': sig['rsi']})


def stats_text():
    if not RESULTS:
        return 'ما فيه نتائج بعد. كل إشارة تُسجَّل نتيجتها بعد 3 دقائق.'
    w, l, pct = _wl(RESULTS)
    text = f'📊 {len(RESULTS)} نتيجة | مدة 3 دقائق: {w} ربح / {l} خسارة = {pct:.0f}%'
    if len(RESULTS) < 100:
        text += '\n⚠️ العينة أقل من 100 إشارة؛ النسبة أولية.'
    return text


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
        close_time = sig['time'] + TF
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










def scan_loop():
    last_pivot = {}
    while not STOP.is_set():
        for sym in OTC_SYMBOLS:
            with LOCK:
                if sym in BACKFILL:
                    continue
                raw = list(CANDLES['otc'][sym])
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
                send(format_signal(sym, sig))
                LAST_ALERT[sym] = time.time()
                last_pivot[sym] = sig['pivot_time']
                track_signal(sym, sig)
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
                        'تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى. مدة الصفقة 3 دقائق.\n/status | /diag | /diagstrategy | /stats'})
                elif txt == '/diagstrategy':
                    telegram('sendMessage', {'chat_id': chat, 'text': diag_report()})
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
                                  'تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى. مدة الصفقة 3 دقائق.')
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
    send('✅ بدأ البوت. تنبيهات فقط على OTC، فريم دقيقة. الشروط: انعطاف تقاطع ZigZag (5/5/3) مع (12/5/3) ثم شمعة تأكيد ثم RSI 14 (شراء 55+، بيع 45-)، جسم 60%+، وتجاوز الكسر 2 pip كحد أقصى. مدة الصفقة 3 دقائق.')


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
