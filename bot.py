"""Pocket Option OTC alert bot: MACD(12,26,9) cross + Fractal in the same direction, 1-minute candles.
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
EXPIRY = int(os.getenv('EXPIRY_SECONDS', '300'))
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
FRACTAL_SIDE = 2       # candles on each side (standard Bill Williams fractal)
FRACTAL_MAX_AGE = 5    # the fractal candle must be at most this many candles back
TREND_EMA = 50
MIN_ADX = 20
LEVEL_LOOKBACK = 60    # candles used for the nearest opposing support/resistance
MAX_SIGNAL_AGE = 4
MAX_DRIFT_PIPS = float(os.getenv('MAX_DRIFT_PIPS', '0.3'))
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
SIGNAL_LOG = os.getenv('SIGNAL_LOG_MF', 'signals_macd_fractal_v2.csv')
CSV_FIELDS = ['utc_time', 'symbol', 'direction', 'fractal_age', 'macd_hist_pips', 'pattern', 'adx', 'entry', 'exit', 'result']

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('macd-fractal-bot')
SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-MACD-Fractal-Alerts/1.0'})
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
def ema_series(values, period):
    k, out = 2 / (period + 1), [values[0]]
    for v in values[1:]:
        out.append(out[-1] + k * (v - out[-1]))
    return out


def macd(rows):
    closes = [c['close'] for c in rows]
    line = [f - s for f, s in zip(ema_series(closes, MACD_FAST), ema_series(closes, MACD_SLOW))]
    return line, ema_series(line, MACD_SIGNAL)


def last_fractal(rows):
    """Latest confirmed fractal as ('CALL' for a bottom / 'PUT' for a top, candles back, price).
    A fractal is only known after FRACTAL_SIDE closed candles follow it."""
    for i in range(len(rows) - 1 - FRACTAL_SIDE, FRACTAL_SIDE - 1, -1):
        others = rows[i - FRACTAL_SIDE:i] + rows[i + 1:i + FRACTAL_SIDE + 1]
        low = all(rows[i]['low'] < c['low'] for c in others)
        high = all(rows[i]['high'] > c['high'] for c in others)
        if low != high:   # an outside candle that is both gives no direction
            return ('CALL' if low else 'PUT'), len(rows) - 1 - i, rows[i]['low' if low else 'high']
    return None


def indicator_snapshot(rows, period=14):
    """ADX(14), +DI/-DI, ATR(14) using Wilder smoothing, and CCI(20)."""
    if len(rows) < max(period * 3, 25):
        return None
    trs, plus, minus = [], [], []
    for prev, cur in zip(rows, rows[1:]):
        up, down = cur['high'] - prev['high'], prev['low'] - cur['low']
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
        trs.append(max(cur['high'] - cur['low'], abs(cur['high'] - prev['close']), abs(cur['low'] - prev['close'])))
    atr = sum(trs[:period]) / period
    p, m = sum(plus[:period]) / period, sum(minus[:period]) / period
    dx, atr_series = [], []
    for i in range(period - 1, len(trs)):
        if i >= period:
            atr = (atr * (period - 1) + trs[i]) / period
            p = (p * (period - 1) + plus[i]) / period
            m = (m * (period - 1) + minus[i]) / period
        atr_series.append(atr)
        pdi = 100.0 * p / atr if atr else 0.0
        mdi = 100.0 * m / atr if atr else 0.0
        dx.append(100.0 * abs(pdi - mdi) / (pdi + mdi) if pdi + mdi else 0.0)
    adx = sum(dx[:period]) / period
    for value in dx[period:]:
        adx = (adx * (period - 1) + value) / period
    typical = [(x['high'] + x['low'] + x['close']) / 3 for x in rows[-20:]]
    mean = sum(typical) / len(typical)
    mean_dev = sum(abs(x - mean) for x in typical) / len(typical)
    cci = (typical[-1] - mean) / (0.015 * mean_dev) if mean_dev else 0.0
    recent_atr = sorted(atr_series[-20:])
    median_atr = recent_atr[len(recent_atr) // 2] if recent_atr else atr
    return {'adx': adx, 'atr': atr, 'cci': cci,
            'plus_di': 100.0 * p / atr if atr else 0.0,
            'minus_di': 100.0 * m / atr if atr else 0.0,
            'atr_ratio': atr / median_atr if median_atr else 1.0}


def candle_pattern(rows, direction):
    """Confirmation shape of the last candle in the signal direction, or None."""
    p, c = rows[-2], rows[-1]
    s = 1 if direction == 'CALL' else -1
    span = c['high'] - c['low']
    if span <= 0:
        return None
    body = s * (c['close'] - c['open'])          # positive = body in our direction
    size = abs(c['close'] - c['open'])
    top, bottom = c['high'] - max(c['open'], c['close']), min(c['open'], c['close']) - c['low']
    tail, other = (bottom, top) if s == 1 else (top, bottom)
    if (body > 0 and s * (p['close'] - p['open']) < 0 and size > abs(p['close'] - p['open'])
            and s * (c['close'] - p['open']) >= 0):
        return 'ابتلاعية صاعدة' if s == 1 else 'ابتلاعية هابطة'
    if tail >= 0.6 * span and size <= 0.3 * span and other <= 0.15 * span:
        return 'المطرقة' if s == 1 else 'الشهاب'
    if body >= 0.65 * span:
        return 'شمعة صاعدة قوية' if s == 1 else 'شمعة هابطة قوية'
    return None


def assess(rows, symbol):
    def hit(reason):
        DIAG[symbol][reason] += 1
        return None
    if len(rows) < 60:
        return hit('تاريخ غير كافٍ')
    if any(b['time'] - a['time'] != TF for a, b in zip(rows[-20:], rows[-19:])):
        return hit('شموع ناقصة')
    line, sig = macd(rows)
    if line[-2] <= sig[-2] and line[-1] > sig[-1]:
        direction = 'CALL'
    elif line[-2] >= sig[-2] and line[-1] < sig[-1]:
        direction = 'PUT'
    else:
        return hit('MACD ما تقاطع')
    fractal = last_fractal(rows)
    if not fractal or fractal[1] > FRACTAL_MAX_AGE:
        return hit('ما فيه Fractal قريب')
    if fractal[0] != direction:
        return hit('Fractal عكس اتجاه التقاطع')
    s = 1 if direction == 'CALL' else -1
    price = rows[-1]['close']
    trend = ema_series([c['close'] for c in rows], TREND_EMA)
    if not (s * (price - trend[-1]) > 0 and s * (trend[-1] - trend[-6]) > 0):
        return hit('عكس الترند العام')
    info = indicator_snapshot(rows)
    if info is None or info['adx'] < MIN_ADX:
        return hit('السوق عرضي (ADX ضعيف)')
    if s * (info['plus_di'] - info['minus_di']) <= 0:
        return hit('قوة الاتجاه (DI) لا تؤكد')
    pattern = candle_pattern(rows, direction)
    if not pattern:
        return hit('ما فيه شمعة تأكيد')
    older = rows[-LEVEL_LOOKBACK:-3]
    level = max(c['high'] for c in older) if s == 1 else min(c['low'] for c in older)
    room = s * (level - price)
    if 0 <= room < info['atr']:      # about to hit resistance (CALL) or support (PUT)
        return hit('مقاومة قريبة' if s == 1 else 'دعم قريب')
    hit('استوفت الشروط')
    return {'pattern': pattern, 'adx': info['adx'], 'room_pips': room / pip_size(symbol) if room > 0 else None,
            'level': level, 'ema': trend[-1], 'direction': direction, 'price': rows[-1]['close'], 'time': rows[-1]['time'],
            'fractal_age': fractal[1], 'fractal_price': fractal[2],
            'hist_pips': abs(line[-1] - sig[-1]) / pip_size(symbol)}


def format_signal(symbol, sig):
    name = symbol.replace('_otc', '')
    dc = dec(name)
    call = sig['direction'] == 'CALL'
    closed = datetime.fromtimestamp(sig['time'] + TF, timezone.utc)
    return (f'🔔 MACD + Fractal | {name} OTC | دقيقة\nالاتجاه: {"أعلى 🟢 CALL" if call else "أقل 🔴 PUT"}\n'
            f'السعر: {sig["price"]:.{dc}f}\n'
            f'MACD: تقاطع {"صاعد" if call else "هابط"} | قوته {sig["hist_pips"]:.3f} pip\n'
            f'Fractal: {"قاع" if call else "قمة"} {sig["fractal_price"]:.{dc}f} (قبل {sig["fractal_age"]} شمعات)\n'
            f'📊 الترند: {"صاعد" if call else "هابط"} | EMA {TREND_EMA}: {sig["ema"]:.{dc}f} | ADX {sig["adx"]:.0f}\n'
            f'🕯 الشمعة: {sig["pattern"]}\n'
            f'🧱 {"المقاومة" if call else "الدعم"}: {sig["level"]:.{dc}f} | ' + (f'باقي لها {sig["room_pips"]:.1f} pip\n' if sig['room_pips'] else 'تم اختراقها\n') +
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
                raise SystemExit(f'{SIGNAL_LOG} له أعمدة قديمة: غيّر SIGNAL_LOG_MF لاسم ملف جديد')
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
                         'fractal_age': p['fractal_age'], 'macd_hist_pips': p['macd_hist_pips'], 'pattern': p['pattern'], 'adx': p['adx'], 'entry': p['entry'],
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
                                    'fractal_age': sig['fractal_age'], 'macd_hist_pips': round(sig['hist_pips'], 4),
                                    'pattern': sig['pattern'], 'adx': round(sig['adx'], 1),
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


ABOUT = 'MACD + Fractal مع ترند EMA 50 وADX وشمعة تأكيد ودعم/مقاومة، فريم دقيقة ومدة 5 دقائق. تنبيهات فقط.'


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
