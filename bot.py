"""Pocket Option OTC alert bot: SMA 100 trend + support/resistance zones + candle patterns, 1-minute candles.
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

TF = 60
EXPIRY = int(os.getenv('EXPIRY_SECONDS', '180'))
MA_PERIOD = 100
SLOPE_BARS = 10        # SMA must be falling/rising over this many candles
TREND_BARS = 3         # last closes that must stay on the trend side of the SMA
ZONE_LOOKBACK = 120    # candles searched for support/resistance
SWING = 3              # candles on each side of a swing high/low
MIN_TOUCHES = 2        # swings needed to form a zone
MAX_SIGNAL_AGE = 4
MAX_ZONE_PIPS = float(os.getenv('MAX_ZONE_PIPS', '2'))  # late entry: close too far from the zone
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
SIGNAL_LOG = os.getenv('SIGNAL_LOG_SR', 'signals_sma100_v2.csv')
CSV_FIELDS = ['utc_time', 'symbol', 'direction', 'pattern', 'touches', 'adx', 'cci', 'entry', 'exit', 'result']

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('sma100-bot')
SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-SMA100-Alerts/1.0'})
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
    """Completed 1-minute candles."""
    data = api_get('/v1/candles', {'venue': 'otc', 'symbol': symbol, 'tf': TF, 'limit': 300}).json()
    rows = [parse_candle(x, 'otc') for x in data.get('candles') or []]
    now = time.time()
    return sorted((c for c in rows if c['time'] + TF <= now), key=lambda c: c['time'])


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
def sma(rows, end):
    return sum(c['close'] for c in rows[end - MA_PERIOD:end]) / MA_PERIOD


def trend(rows):
    """'DOWN' / 'UP' only when price has stayed on one side and the SMA slopes the same way."""
    n = len(rows)
    now, before = sma(rows, n), sma(rows, n - SLOPE_BARS)
    sides = [rows[i]['close'] - sma(rows, i + 1) for i in range(n - TREND_BARS, n)]
    if all(x < 0 for x in sides) and now < before:
        return 'DOWN', now
    if all(x > 0 for x in sides) and now > before:
        return 'UP', now
    return None, now


def zones(rows, kind, tolerance):
    """Cluster swing highs (resistance) or lows (support) into (bottom, top, touches).
    Swings only a few candles apart are one touch, not two bounces."""
    key, best = ('high', max) if kind == 'R' else ('low', min)
    points = sorted((rows[i][key], i) for i in range(SWING, len(rows) - SWING)
                    if rows[i][key] == best(c[key] for c in rows[i - SWING:i + SWING + 1]))
    groups = []
    for price, i in points:
        if groups and price - groups[-1][0][0] <= tolerance:
            groups[-1].append((price, i))
        else:
            groups.append([(price, i)])
    out = []
    for g in groups:
        touches, last = 0, None
        for i in sorted(i for _, i in g):
            if last is None or i - last > SWING:
                touches += 1
            last = i
        if touches >= MIN_TOUCHES:
            out.append((g[0][0], g[-1][0], touches))
    return out


def pattern(rows, direction):
    """Name of the candle pattern completed by the last candle, or None."""
    a, b, c = rows[-3:]
    s = -1 if direction == 'PUT' else 1            # mirror bearish patterns into bullish ones
    body = lambda x: s * (x['close'] - x['open'])  # positive = body in the trade direction
    span = c['high'] - c['low']
    if span <= 0:
        return None
    size = abs(c['close'] - c['open'])
    top_wick = c['high'] - max(c['open'], c['close'])
    low_wick = min(c['open'], c['close']) - c['low']
    tail, other = (top_wick, low_wick) if direction == 'PUT' else (low_wick, top_wick)
    down = direction == 'PUT'
    if (body(b) < 0 < body(c) and s * (c['close'] - b['open']) >= 0 and s * (b['close'] - c['open']) >= 0
            and size > abs(b['close'] - b['open'])):
        return 'ابتلاعية هابطة' if down else 'ابتلاعية صاعدة'
    if tail >= 0.6 * span and size <= 0.3 * span and other <= 0.15 * span:
        return 'الشهاب (ذيل علوي طويل)' if down else 'المطرقة (ذيل سفلي طويل)'
    a_size, a_span = abs(a['close'] - a['open']), a['high'] - a['low']
    if (body(a) < 0 and a_span > 0 and a_size >= 0.6 * a_span and abs(b['close'] - b['open']) <= 0.3 * a_size
            and body(c) > 0 and s * (c['close'] - (a['open'] + a['close']) / 2) > 0):
        return 'نجمة المساء' if down else 'نجمة الصباح'
    return None


def indicator_snapshot(rows, period=14):
    """ADX(14) and ATR(14) with Wilder smoothing, CCI(20). Information only, not filters."""
    if len(rows) < period * 3:
        return None
    trs, plus, minus = [], [], []
    for prev, cur in zip(rows, rows[1:]):
        up, down = cur['high'] - prev['high'], prev['low'] - cur['low']
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
        trs.append(max(cur['high'] - cur['low'], abs(cur['high'] - prev['close']), abs(cur['low'] - prev['close'])))
    atr, p, m = (sum(x[:period]) / period for x in (trs, plus, minus))
    dx = []
    for i in range(period - 1, len(trs)):
        if i >= period:
            atr = (atr * (period - 1) + trs[i]) / period
            p = (p * (period - 1) + plus[i]) / period
            m = (m * (period - 1) + minus[i]) / period
        dx.append(100.0 * abs(p - m) / (p + m) if p + m else 0.0)
    adx = sum(dx[:period]) / period
    for value in dx[period:]:
        adx = (adx * (period - 1) + value) / period
    typical = [(x['high'] + x['low'] + x['close']) / 3 for x in rows[-20:]]
    mean = sum(typical) / len(typical)
    mean_dev = sum(abs(x - mean) for x in typical) / len(typical)
    cci = (typical[-1] - mean) / (0.015 * mean_dev) if mean_dev else 0.0
    return {'adx': adx, 'atr': atr, 'cci': cci}


def assess(rows, symbol):
    def hit(reason):
        DIAG[symbol][reason] += 1
        return None
    need = MA_PERIOD + SLOPE_BARS
    if len(rows) < need:
        return hit('تاريخ غير كافٍ')
    if any(b['time'] - a['time'] != TF for a, b in zip(rows[-20:], rows[-19:])):
        return hit('شموع ناقصة')
    side, ma = trend(rows)
    indicators = indicator_snapshot(rows)
    if indicators is None:
        return hit('تاريخ غير كافٍ للمؤشرات')
    if side is None:
        return hit('لا يوجد ترند واضح')
    direction, kind = ('PUT', 'R') if side == 'DOWN' else ('CALL', 'S')
    avg = sum(c['high'] - c['low'] for c in rows[-20:]) / 20
    last3, c = rows[-3:], rows[-1]
    found = None
    for bottom, top, touches in zones(rows[-ZONE_LOOKBACK - 3:-3], kind, 0.5 * avg):
        if kind == 'R':   # pattern reached the zone and closed back under it
            ok = max(x['high'] for x in last3) >= bottom and c['close'] < bottom and max(x['close'] for x in last3) <= top + 0.2 * avg
        else:
            ok = min(x['low'] for x in last3) <= top and c['close'] > top and min(x['close'] for x in last3) >= bottom - 0.2 * avg
        if ok and (found is None or touches > found[2]):
            found = (bottom, top, touches)
    if not found:
        return hit('السعر ليس عند ' + ('مقاومة' if kind == 'R' else 'دعم'))
    away = (found[0] - c['close'] if kind == 'R' else c['close'] - found[1]) / pip_size(symbol)
    if away > MAX_ZONE_PIPS + 1e-6:
        return hit('دخول متأخر: بعيد عن المنطقة')
    name = pattern(rows, direction)
    if not name:
        return hit('لا يوجد نموذج شموع')
    hit('استوفت الشروط')
    return {'direction': direction, 'price': c['close'], 'time': c['time'], 'ma': ma, 'zone': found, 'pattern': name, 'away': away,
            'strength': (c['high'] - c['low']) / avg if avg else 0.0, 'indicators': indicators}


def format_signal(symbol, sig):
    name = symbol.replace('_otc', '')
    dc, pip = dec(name), pip_size(name)
    put = sig['direction'] == 'PUT'
    bottom, top, touches = sig['zone']
    closed = datetime.fromtimestamp(sig['time'] + TF, timezone.utc)
    return (f'🔔 {name} OTC | دقيقة\nالاتجاه: {"أقل 🔴 PUT" if put else "أعلى 🟢 CALL"}\n'
            f'السعر: {sig["price"]:.{dc}f}\n'
            f'📊 الترند: {"هابط" if put else "صاعد"} | السعر {"تحت" if put else "فوق"} MA100 بـ{abs(sig["price"] - sig["ma"]) / pip:.1f} pip، والمتوسط {"نازل" if put else "طالع"}\n'
            f'🧱 {"مقاومة" if put else "دعم"}: {bottom:.{dc}f} - {top:.{dc}f} (ارتد منها {touches} مرات) | السعر يبعد عنها {sig["away"]:.1f} pip\n'
            f'🕯 الشمعة: {sig["pattern"]} | حجمها {sig["strength"]:.1f}x من المتوسط\n'
            f'📈 ADX(14): {sig["indicators"]["adx"]:.1f} | ATR(14): {sig["indicators"]["atr"] / pip:.1f} pip | CCI(20): {sig["indicators"]["cci"]:.1f}\n'
            f'⏳ مدة الصفقة: {EXPIRY // 60} دقائق | إغلاق الشمعة: {closed.strftime("%H:%M:%S")} UTC\n'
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
                raise SystemExit(f'{SIGNAL_LOG} له أعمدة قديمة: غيّر SIGNAL_LOG_SR لاسم ملف جديد')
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
                         'pattern': p['pattern'], 'touches': p['touches'], 'adx': p.get('adx', ''), 'cci': p.get('cci', ''), 'entry': p['entry'],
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
    out += [line(n, [r for r in RESULTS if r['pattern'] == n]) for n in sorted({r['pattern'] for r in RESULTS})]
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
                                    'pattern': sig['pattern'], 'touches': sig['zone'][2],
                                    'adx': round(sig['indicators']['adx'], 1), 'cci': round(sig['indicators']['cci'], 1),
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
                    send(diag_report())
                elif txt in ('/start', '/help'):
                    send(ABOUT + '\n/status | /stats')
        except Exception as e:
            log.warning('Telegram poll failed: %s', type(e).__name__)
            STOP.wait(5)


ABOUT = 'SMA100 للترند + دعم ومقاومة + نماذج شموع. ADX14 وATR14 وCCI20 لعرض قوة الترند والتذبذب والزخم فقط (ليست شروط حجب). فريم دقيقة، انتهاء 3 دقائق، تنبيهات فقط.'


def startup():
    if not API_KEY or not TG_TOKEN or not CHAT_ID:
        raise SystemExit('ضع OTCHARTS_API_KEY و BOT_TOKEN و ALERT_CHAT_ID في Railway Variables')
    for sym in OTC_SYMBOLS:
        try:
            merge(sym, history(sym))
        except Exception as e:
            log.warning('History %s unavailable: %s', sym, e)
        log.info('%s: %d candles of 1m', sym, len(CANDLES[sym]))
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
