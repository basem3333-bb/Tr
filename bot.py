"""Pocket Option OTC alert bot: breakout of support/resistance, then Stochastic pullback and cross, 10-second candles.
Never places trades."""
import os, csv, time, json, threading, logging
from collections import defaultdict, deque
from datetime import datetime, timezone
import requests

API_KEY = os.getenv('OTCHARTS_API_KEY') or os.getenv('OTC_API_KEY', '')
TG_TOKEN = os.getenv('BOT_TOKEN') or os.getenv('TG_TOKEN') or os.getenv('TELEGRAM_BOT_TOKEN', '')
CHAT_ID = os.getenv('ALERT_CHAT_ID') or os.getenv('TG_CHAT_ID') or os.getenv('CHAT_ID', '')
BASE_URL = os.getenv('OTCHARTS_BASE_URL', 'https://otcharts.com').rstrip('/')
PAIRS = os.getenv('PAIRS', 'EURUSD,GBPUSD,AUDUSD,USDJPY,USDCAD,USDCHF,NZDUSD,EURGBP,EURJPY,GBPJPY')
OTC_SYMBOLS = [p.strip().upper().replace('/', '') + '_otc' for p in PAIRS.split(',') if p.strip()][:10]

TF = 10
EXPIRY = int(os.getenv('EXPIRY_SECONDS', '60'))
STOCH_K, STOCH_SMOOTH, STOCH_D = 8, 3, 3
STOCH_LOW, STOCH_HIGH = 20, 80
CCI_PERIOD = 20
MIN_STOCH_GAP = float(os.getenv('MIN_STOCH_GAP', '3'))  # %K must clear %D by this much
MIN_LEVEL_PIPS = float(os.getenv('MIN_LEVEL_PIPS', '0.5'))  # entry close must be this far past the level
MAX_LEVEL_PIPS = float(os.getenv('MAX_LEVEL_PIPS', '3'))  # and no further than this
SWING = 3              # candles on each side of a swing high/low (the level)
BREAK_LOOKBACK = 5     # the breakout must be at most this many candles old
MAX_SIGNAL_AGE = 4
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
SIGNAL_LOG = os.getenv('SIGNAL_LOG_BS', 'signals_breakout_stoch_10s_v2.csv')
CSV_FIELDS = ['utc_time', 'symbol', 'direction', 'level', 'break_age', 'cci', 'k_before', 'd_before', 'k_after', 'd_after', 'entry', 'exit', 'result']

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('breakout-bot')
SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-Breakout-Alerts/1.0'})
LOCK = threading.RLock()
STOP = threading.Event()
CANDLES = defaultdict(lambda: deque(maxlen=400))
LIVE = {}       # symbol -> forming 1m candle
BACKFILL = {}   # symbol -> history repair pending
LAST_TICK, LAST_ALERT, LAST_PROCESSED = {}, {}, {}
DIAG = defaultdict(lambda: defaultdict(int))
PENDING, RESULTS = [], []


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


def history(symbol):
    """Completed 10-second candles, built from 5s history (both halves required)."""
    data = api_get('/v1/candles', {'venue': 'otc', 'symbol': symbol, 'tf': 5, 'limit': 500}).json()
    halves = defaultdict(dict)
    for x in data.get('candles') or []:
        c = parse_candle(x, 'otc')
        halves[c['time'] // TF * TF][c['time']] = c
    now, out = time.time(), []
    for t, part in sorted(halves.items()):
        if sorted(part) != [t, t + 5] or t + TF > now:
            continue
        a, b = part[t], part[t + 5]
        out.append({'time': t, 'open': a['open'], 'high': max(a['high'], b['high']),
                    'low': min(a['low'], b['low']), 'close': b['close']})
    return out


def merge(symbol, candles):
    with LOCK:
        by_time = {c['time']: c for c in CANDLES[symbol]}
        by_time.update({c['time']: c for c in candles})
        CANDLES[symbol].clear()
        CANDLES[symbol].extend(by_time[t] for t in sorted(by_time))


def mark_stream_restart():
    """After a (re)connect the first candle is partial and there may be a gap: repair from history."""
    with LOCK:
        LIVE.clear()
        for sym in OTC_SYMBOLS:
            BACKFILL[sym] = {'due': None, 'need': None, 'tries': 0}


def backfill_loop():
    while not STOP.is_set():
        with LOCK:
            due = [(s, j) for s, j in BACKFILL.items() if j['due'] is not None and time.time() >= j['due']]
        for sym, job in due:
            try:
                rows = history(sym)
                merge(sym, rows)
                ok = any(c['time'] == job['need'] for c in rows)
            except Exception as e:
                log.warning('Backfill %s failed: %s', sym, e)
                ok = False
            with LOCK:
                if BACKFILL.get(sym) is job:
                    job['tries'] += 1
                    if ok or job['tries'] >= 5:
                        del BACKFILL[sym]
                        log.info('Backfill %s %s', sym, 'done' if ok else 'gave up')
                    else:
                        job['due'] = time.time() + 5 * job['tries']
        STOP.wait(1)


def add_tick(symbol, raw_time, price):
    ts = int(float(raw_time)) - 7200   # OTC feed clock is UTC+2
    LAST_TICK[symbol] = ts
    bucket = ts // TF * TF
    with LOCK:
        for item in PENDING:           # price at expiry = last tick at or before it
            if item['sym'] != symbol or 'exit' in item:
                continue
            if ts <= item['due']:
                item['last'] = (ts, price)
            else:
                seen = item.get('last')
                item['exit'] = seen[1] if seen and item['due'] - seen[0] <= 3 else None
        new = {'time': bucket, 'open': price, 'high': price, 'low': price, 'close': price}
        cur = LIVE.get(symbol)
        if cur is None:
            LIVE[symbol] = dict(new, partial=True)
        elif bucket == cur['time']:
            cur.update(high=max(cur['high'], price), low=min(cur['low'], price), close=price)
        elif bucket > cur['time']:
            if cur.get('partial'):
                if symbol in BACKFILL:
                    BACKFILL[symbol].update(due=time.time() + 3, need=cur['time'])
            else:
                merge(symbol, [cur])
            LIVE[symbol] = new


# ---------------- ANALYSIS ----------------
def stochastic(rows):
    """Slow stochastic 8,3,3 as two lists aligned with rows (None until there is enough data)."""
    raw = [None] * len(rows)
    for i in range(STOCH_K - 1, len(rows)):
        window = rows[i - STOCH_K + 1:i + 1]
        high, low = max(c['high'] for c in window), min(c['low'] for c in window)
        raw[i] = 100 * (rows[i]['close'] - low) / (high - low) if high > low else 50.0

    def average(values, n):
        out = [None] * len(values)
        for i in range(n - 1, len(values)):
            part = values[i - n + 1:i + 1]
            if None not in part:
                out[i] = sum(part) / n
        return out

    k = average(raw, STOCH_SMOOTH)
    return k, average(k, STOCH_D)


def cci(rows):
    typical = [(c['high'] + c['low'] + c['close']) / 3 for c in rows[-CCI_PERIOD:]]
    mean = sum(typical) / len(typical)
    deviation = sum(abs(x - mean) for x in typical) / len(typical)
    return (typical[-1] - mean) / (0.015 * deviation) if deviation else 0.0


def find_breakout(rows, s):
    """Latest candle that CLOSED through the previous swing level. s=1 resistance, s=-1 support."""
    key, best = ('high', max) if s == 1 else ('low', min)
    n = len(rows)
    for b in range(n - 2, n - 2 - BREAK_LOOKBACK, -1):
        # newest swing that was already confirmed before candle b
        for i in range(b - SWING - 1, max(SWING, b - 60), -1):
            level = rows[i][key]
            if level == best(c[key] for c in rows[i - SWING:i + SWING + 1]):
                if s * (rows[b]['close'] - level) > 0 and s * (rows[b - 1]['close'] - level) <= 0:
                    return b, level
                break
    return None


def assess(rows, symbol):
    def hit(reason):
        DIAG[symbol][reason] += 1
        return None
    if len(rows) < 90:
        return hit('تاريخ غير كافٍ')
    if any(b['time'] - a['time'] != TF for a, b in zip(rows[-30:], rows[-29:])):
        return hit('شموع ناقصة')
    k, d = stochastic(rows)
    n, last = len(rows), rows[-1]
    reason = 'ما فيه اختراق حديث'
    for direction, s in (('CALL', 1), ('PUT', -1)):
        found = find_breakout(rows, s)
        if not found:
            continue
        b, level = found
        if s * (last['close'] - level) <= 0:
            reason = 'الاختراق فشل (السعر رجع)'
            continue
        away = s * (last['close'] - level) / pip_size(symbol)
        if away < MIN_LEVEL_PIPS - 1e-6:
            reason = 'السعر ملاصق للمستوى'
            continue
        if away > MAX_LEVEL_PIPS + 1e-6:
            reason = 'السعر بعيد عن المنطقة'
            continue
        extreme = lambda i: k[i] <= STOCH_LOW if s == 1 else k[i] >= STOCH_HIGH
        # a real cross: it starts inside the 20/80 zone and the lines separate clearly
        crossed = lambda i: (s * (k[i - 1] - d[i - 1]) <= 0 and s * (k[i] - d[i]) >= MIN_STOCH_GAP and extreme(i - 1))
        dipped = [i for i in range(b + 1, n) if extreme(i)]
        if not dipped:
            reason = f'ستوكاستيك ما وصل {STOCH_LOW if s == 1 else STOCH_HIGH}'
            continue
        if not crossed(n - 1):
            reason = 'ننتظر تقاطع حقيقي من منطقة 20/80'
            continue
        if any(crossed(i) for i in range(dipped[0], n - 1)):
            reason = 'فات أول تقاطع'
            continue
        now_cci = cci(rows)
        if s * (now_cci - cci(rows[:-1])) <= 0:   # CCI must be moving with the trade
            reason = 'CCI لا يؤكد التقاطع'
            continue
        hit('استوفت الشروط')
        return {'cci': now_cci, 'away': away, 'direction': direction, 'price': last['close'], 'time': last['time'], 'level': level,
                'break_age': n - 1 - b, 'k': k[-1], 'd': d[-1], 'k_before': k[-2], 'd_before': d[-2]}
    return hit(reason)


def format_signal(symbol, sig):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    call = sig['direction'] == 'CALL'
    closed = datetime.fromtimestamp(sig['time'] + TF, timezone.utc)
    return (f'🔔 اختراق + ستوكاستيك | {name} OTC | 10 ثوانٍ\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر: {sig["price"]:.{dc}f}\n'
            f'🧱 {"اختراق مقاومة" if call else "كسر دعم"}: {sig["level"]:.{dc}f} (قبل {sig["break_age"]} شمعة) | البعد {sig["away"]:.1f} pip\n'
            f'ستوكاستيك: وصل {"20 أو أقل" if call else "80 أو أعلى"} تقاطع {"صاعد" if call else "هابط"} من داخلها \nقبل التقاطع: K {sig["k_before"]:.1f} / D {sig["d_before"]:.1f} | بعده: K {sig["k"]:.1f} / D {sig["d"]:.1f}\n'
            f'CCI: {sig["cci"]:.0f} ({"صاعد" if call else "هابط"})\n'
            f'⏳ مدة الصفقة: {EXPIRY} ثانية | إغلاق الشمعة: {closed.strftime("%H:%M:%S")} UTC\n'
            '⚠️ تنبيه تجريبي فقط؛ لا ينفذ البوت صفقات.')


# ---------------- RESULTS ----------------
def save_pending():
    with LOCK:
        try:
            with open(SIGNAL_LOG + '.pending.tmp', 'w', encoding='utf-8') as f:
                json.dump(PENDING, f)
            os.replace(SIGNAL_LOG + '.pending.tmp', SIGNAL_LOG + '.pending')
        except OSError as e:
            log.warning('Could not save pending: %s', e)


def load_saved():
    try:
        with open(SIGNAL_LOG, encoding='utf-8') as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != CSV_FIELDS:
                raise SystemExit(f'{SIGNAL_LOG} له أعمدة قديمة: غيّر SIGNAL_LOG_BS لاسم ملف جديد')
            RESULTS.extend(reader)
    except FileNotFoundError:
        pass
    try:
        with open(SIGNAL_LOG + '.pending', encoding='utf-8') as f:
            PENDING.extend(json.load(f))
    except (FileNotFoundError, ValueError):
        pass


def resolve_pending():
    now, done, keep = time.time(), [], []
    with LOCK:
        for p in PENDING:
            if now < p['due'] or ('exit' not in p and now < p['due'] + 10):
                keep.append(p)
                continue
            seen = p.get('last')
            ex = p['exit'] if 'exit' in p else (seen[1] if seen and p['due'] - seen[0] <= 3 else None)
            if ex is None:
                result = 'UNKNOWN'
            elif ex == p['entry']:
                result = 'DRAW'
            else:
                result = 'WIN' if (ex > p['entry']) == (p['dir'] == 'CALL') else 'LOSS'
            done.append({'utc_time': p['utc_time'], 'symbol': p['sym'].replace('_otc', ''), 'direction': p['dir'],
                         'level': p['level'], 'break_age': p['break_age'], 'cci': p['cci'], 'k_before': p['k_before'], 'd_before': p['d_before'],
                         'k_after': p['k_after'], 'd_after': p['d_after'], 'entry': p['entry'],
                         'exit': '' if ex is None else ex, 'result': result})
        PENDING[:] = keep
    if not done:
        return
    RESULTS.extend(done)
    try:
        new = not os.path.exists(SIGNAL_LOG)
        with open(SIGNAL_LOG, 'a', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
            if new:
                w.writeheader()
            w.writerows(done)
    except OSError as e:
        log.warning('Could not write results: %s', e)
    save_pending()


def stats_text():
    def line(label, rows):
        w = sum(r['result'] == 'WIN' for r in rows)
        l = sum(r['result'] == 'LOSS' for r in rows)
        return f'{label}: {w} ربح / {l} خسارة' + (f' = {100 * w / (w + l):.0f}%' if w + l else '')
    out = [line('📊 الكل', RESULTS), f'معلّقة: {len(PENDING)}']
    out += [line(n, [r for r in RESULTS if r['direction'] == n]) for n in ('CALL', 'PUT')]
    if len(RESULTS) < 100:
        out.append('⚠️ العينة أقل من 100؛ النسبة أولية.')
    return '\n'.join(out)


def diag_report():
    return '\n'.join(['🔬 التشخيص منذ التشغيل'] + [
        s.replace('_otc', '') + f' ({len(CANDLES[s])} شمعة): ' +
        ' | '.join(f'{k}: {v}' for k, v in DIAG.get(s.replace('_otc', ''), {}).items()) for s in OTC_SYMBOLS])


# ---------------- LOOPS ----------------
def scan_loop():
    while not STOP.is_set():
        for sym in OTC_SYMBOLS:
            with LOCK:
                if sym in BACKFILL:
                    continue
                rows = list(CANDLES[sym])
                live = LIVE.get(sym)
            if not rows or LAST_PROCESSED.get(sym) == rows[-1]['time']:
                continue
            LAST_PROCESSED[sym] = rows[-1]['time']
            try:
                sig = assess(rows, sym.replace('_otc', ''))
                if not sig:
                    continue
                now = time.time()
                skipped = DIAG[sym.replace('_otc', '')]
                if not live or now - (sig['time'] + TF) > MAX_SIGNAL_AGE or now - LAST_TICK.get(sym, 0) > 4:
                    skipped['أُلغيت: وصلت متأخرة'] += 1
                    continue
                if abs(live['close'] - sig['price']) / pip_size(sym.replace('_otc', '')) > MAX_DRIFT_PIPS + 1e-9:
                    skipped['أُلغيت: السعر تحرك'] += 1
                    continue
                if now - LAST_ALERT.get(sym, 0) < COOLDOWN_SECONDS:
                    skipped['أُلغيت: فترة انتظار'] += 1
                    continue
                entry = live['close']
                send(format_signal(sym, sig))
                LAST_ALERT[sym] = now
                with LOCK:
                    PENDING.append({'sym': sym, 'dir': sig['direction'], 'entry': entry, 'due': time.time() + EXPIRY,
                                    'level': sig['level'], 'break_age': sig['break_age'], 'cci': round(sig['cci'], 1),
                                    'k_before': round(sig['k_before'], 1), 'd_before': round(sig['d_before'], 1),
                                    'k_after': round(sig['k'], 1), 'd_after': round(sig['d'], 1),
                                    'utc_time': datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')})
                save_pending()
            except Exception as e:
                log.warning('Analysis %s failed: %s: %s', sym, type(e).__name__, e)
        resolve_pending()
        STOP.wait(1)


def telegram_loop():
    offset = 0
    while not STOP.is_set():
        try:
            for u in telegram('getUpdates', {'offset': offset, 'timeout': 10}) or []:
                offset = u['update_id'] + 1
                msg = u.get('message') or {}
                if str((msg.get('chat') or {}).get('id')) != str(CHAT_ID):
                    continue
                txt = (msg.get('text') or '').strip().lower().split('@')[0]
                if txt == '/stats':
                    send(stats_text())
                elif txt in ('/diag', '/status'):
                    report = diag_report()   # Telegram rejects messages over 4096 characters
                    for i in range(0, len(report), 4000):
                        send(report[i:i + 4000])
                elif txt in ('/start', '/help'):
                    send(ABOUT + '\n/status | /stats')
        except Exception as e:
            log.warning('Telegram poll failed: %s', type(e).__name__)
            STOP.wait(5)


ABOUT = 'اختراق الدعم/المقاومة ثم ستوكاستيك (20/80) وتقاطعه مع تأكيد CCI، فريم 10 ثوانٍ ومدة 60 ثانية. تنبيهات فقط.'


def startup():
    if not API_KEY or not TG_TOKEN or not CHAT_ID:
        raise SystemExit('ضع OTCHARTS_API_KEY و BOT_TOKEN و ALERT_CHAT_ID في Railway Variables')
    for sym in OTC_SYMBOLS:
        try:
            merge(sym, history(sym))
        except Exception as e:
            log.warning('History %s unavailable: %s', sym, e)
        log.info('%s: %d candles of 10s', sym, len(CANDLES[sym]))
    load_saved()
    try:
        telegram('deleteWebhook')
    except Exception:
        pass
    send('✅ بدأ البوت. ' + ABOUT)


def main():
    startup()
    for f in (otc_stream_loop, scan_loop, backfill_loop, telegram_loop):
        threading.Thread(target=f, daemon=True).start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        STOP.set()


if __name__ == '__main__':
    main()
