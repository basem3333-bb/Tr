"""Pocket Option supply/demand alert bot. Informational only; never places trades.
OTC: builds genuine 10-second candles from OTCharts live ticks (warm-up from 5s bars).
Forex: reads genuine 1-minute candles from OTCharts REST.
Install: pip install requests pandas
Railway start command: python pocket_option_sd_10s_bot.py
"""
import os, time, json, threading, logging
from collections import defaultdict, deque
from datetime import datetime, timezone, timedelta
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

MIN_TOUCHES = int(os.getenv('MIN_TOUCHES', '3'))
MAX_ZONE_WIDTH_PIPS = float(os.getenv('MAX_ZONE_WIDTH_PIPS', '1.0'))
MAX_ENTRY_DISTANCE_PIPS = float(os.getenv('MAX_ENTRY_DISTANCE_PIPS', '0.2'))
CONFIRM_BODY = float(os.getenv('CONFIRM_BODY', '0.60'))
MIN_REJECTION_WICK_RATIO = float(os.getenv('MIN_REJECTION_WICK_RATIO', '0.15'))
MAX_ZONES_PER_SIDE = 2
COOLDOWN_SECONDS = int(os.getenv('COOLDOWN_SECONDS', '300'))
ZONE_COOLDOWN_SECONDS = int(os.getenv('ZONE_COOLDOWN_SECONDS', '900'))
MIN_PAYOUT = float(os.getenv('MIN_PAYOUT', '0'))  # 0 = no payout filter; OTCharts may omit payout

SESSION = requests.Session()
SESSION.headers.update({'Authorization': f'Bearer {API_KEY}', 'User-Agent': 'PO-SupplyDemand-Alerts/1.0'})
LOCK = threading.RLock()
CANDLES = {'otc': defaultdict(lambda: deque(maxlen=800)), 'forex': defaultdict(lambda: deque(maxlen=800))}
LIVE_BUCKETS = defaultdict(dict)
LAST_ALERT = {}
LAST_ZONE_ALERT = {}
# Pending early alerts keyed by (venue, symbol); final entry is revalidated at target time.
PENDING_ENTRIES = {}
LAST_PROCESSED = {}
LAST_TICK = {}
STOP = threading.Event()
FOREX_ENABLED = True

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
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
        except Exception as e: log.warning('Telegram send failed: %s', e)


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


def zones_from_candles(rows, symbol):
    """Build compact S/R supply-demand zones from confirmed swing pivots.
    A touch is counted only once per distinct swing event; broken zones are discarded.
    """
    if len(rows) < 40:
        return []
    df = pd.DataFrame(list(rows))
    pip = pip_size(symbol)
    max_width = MAX_ZONE_WIDTH_PIPS * pip
    pivots = []
    # Confirmed 3-left/3-right swing points; last 3 bars cannot be confirmed.
    for i in range(3, len(df) - 3):
        hi = float(df.high.iloc[i])
        lo = float(df.low.iloc[i])
        window_hi = float(df.high.iloc[i-3:i+4].max())
        window_lo = float(df.low.iloc[i-3:i+4].min())
        if hi >= window_hi:
            pivots.append(('R', i, hi))
        if lo <= window_lo:
            pivots.append(('S', i, lo))

    zones = []
    for kind in ('S', 'R'):
        vals = sorted((v, idx) for k, idx, v in pivots if k == kind)
        groups = []
        for val, idx in vals:
            if not groups or val - groups[-1]['lo'] > max_width:
                groups.append({'vals': [(val, idx)], 'lo': val, 'hi': val})
            else:
                g = groups[-1]
                g['vals'].append((val, idx))
                g['lo'] = min(g['lo'], val)
                g['hi'] = max(g['hi'], val)

        for g in groups:
            # De-duplicate pivots from the same nearby swing; require temporal spacing.
            unique = []
            for val, idx in sorted(g['vals'], key=lambda x: x[1]):
                if not unique or idx - unique[-1][1] >= 3:
                    unique.append((val, idx))
                elif kind == 'S' and val < unique[-1][0]:
                    unique[-1] = (val, idx)
                elif kind == 'R' and val > unique[-1][0]:
                    unique[-1] = (val, idx)
            if len(unique) < MIN_TOUCHES or g['hi'] - g['lo'] > max_width:
                continue

            lo, hi = g['lo'], g['hi']
            last_pivot_idx = max(idx for _, idx in unique)
            # Discard zone if a later completed candle closed through its far edge.
            later = df.iloc[last_pivot_idx + 1:]
            if kind == 'S' and len(later) and (later.close.astype(float) < lo).any():
                continue
            if kind == 'R' and len(later) and (later.close.astype(float) > hi).any():
                continue

            # Rank zone quality by independent touches and the average rejection
            # distance after each confirmed pivot (next six completed candles).
            reactions = []
            for val, idx in unique:
                after = df.iloc[idx + 1:min(idx + 7, len(df))]
                if len(after):
                    if kind == 'S':
                        reactions.append(max(0.0, float(after.high.max()) - val) / pip)
                    else:
                        reactions.append(max(0.0, val - float(after.low.min())) / pip)
            avg_rebound = sum(reactions) / len(reactions) if reactions else 0.0
            zones.append({'kind': kind, 'lo': lo, 'hi': hi,
                          'touches': len(unique), 'last_pivot_idx': last_pivot_idx,
                          'avg_rebound_pips': avg_rebound})
    # Keep the two strongest supply zones AND the two strongest demand zones.
    selected = []
    for side in ('S', 'R'):
        side_zones = [z for z in zones if z['kind'] == side]
        side_zones.sort(key=lambda z: (-z['touches'], -z['avg_rebound_pips'], z['hi'] - z['lo']))
        selected.extend(side_zones[:MAX_ZONES_PER_SIDE])
    return selected


def assess_rejection(rows, symbol):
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
    best = None
    for z in zones:
        width = z['hi'] - z['lo']
        if width > MAX_ZONE_WIDTH_PIPS * pip + 1e-12:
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

        # Expiry remains a heuristic; validate each duration with demo results.
        if body_ratio >= 0.80 and z['touches'] >= 4 and wick_ratio >= 0.20:
            expiry = 20
        elif body_ratio >= 0.70 and z['touches'] >= 3:
            expiry = 30
        else:
            expiry = 60

        score = (z['touches'] * 10
                 + z.get('avg_rebound_pips', 0.0) * 2
                 + body_ratio * 5
                 + wick_ratio * 3
                 - dist / pip
                 - width / pip)
        if best is None or score > best['score']:
            best = {'direction': direction, 'strategy': 'ارتداد من المنطقة', 'zone': z, 'body': body_ratio,
                    'wick': wick_ratio, 'dist': dist, 'expiry': expiry,
                    'score': score, 'price': last['close'], 'time': last['time']}
    return best



def assess_retest(rows, symbol):
    """Confirmed break of an old valid zone, followed by retest and rejection."""
    if len(rows) < 45:
        return None
    pip = pip_size(symbol)
    last = rows[-1]
    rng = last['high'] - last['low']
    if rng <= 0:
        return None
    body_ratio = abs(last['close'] - last['open']) / rng
    if body_ratio < CONFIRM_BODY:
        return None

    best = None
    # Search recent completed candles for a break. Build zones only from history
    # before that candle so the old zone remains available after being broken.
    for break_idx in range(max(35, len(rows) - 7), len(rows) - 1):
        br = rows[break_idx]
        br_rng = br['high'] - br['low']
        if br_rng <= 0 or abs(br['close'] - br['open']) / br_rng < CONFIRM_BODY:
            continue
        prior_zones = zones_from_candles(rows[:break_idx], symbol)
        for z in prior_zones:
            if z['kind'] == 'S':
                # Old demand/support breaks down and becomes resistance.
                broke = br['open'] >= z['lo'] and br['close'] < z['lo']
                direction = 'PUT'
                stayed_beyond = all(c['close'] < z['lo'] for c in rows[break_idx + 1:-1])
                touched = last['high'] >= z['lo'] and last['low'] <= z['hi']
                rejected = last['close'] < z['lo'] and last['close'] < last['open']
                wick = last['high'] - max(last['open'], last['close'])
                dist = max(z['lo'] - last['close'], 0.0)
            else:
                # Old supply/resistance breaks up and becomes support.
                broke = br['open'] <= z['hi'] and br['close'] > z['hi']
                direction = 'CALL'
                stayed_beyond = all(c['close'] > z['hi'] for c in rows[break_idx + 1:-1])
                touched = last['low'] <= z['hi'] and last['high'] >= z['lo']
                rejected = last['close'] > z['hi'] and last['close'] > last['open']
                wick = min(last['open'], last['close']) - last['low']
                dist = max(last['close'] - z['hi'], 0.0)
            if not (broke and stayed_beyond and touched and rejected):
                continue
            width = z['hi'] - z['lo']
            wick_ratio = wick / rng
            if width > MAX_ZONE_WIDTH_PIPS * pip + 1e-12:
                continue
            if wick_ratio < MIN_REJECTION_WICK_RATIO:
                continue
            if dist > MAX_ENTRY_DISTANCE_PIPS * pip + 1e-12:
                continue

            if body_ratio >= 0.80 and z['touches'] >= 4 and wick_ratio >= 0.20:
                expiry = 20
            elif body_ratio >= 0.70 and z['touches'] >= 3:
                expiry = 30
            else:
                expiry = 60
            score = (z['touches'] * 10 + z.get('avg_rebound_pips', 0.0) * 2
                     + body_ratio * 5 + wick_ratio * 3 - dist / pip - width / pip + 5)
            if best is None or score > best['score']:
                best = {'direction': direction, 'strategy': 'كسر وإعادة اختبار',
                        'zone': z, 'body': body_ratio, 'wick': wick_ratio,
                        'dist': dist, 'expiry': expiry, 'score': score,
                        'price': last['close'], 'time': last['time']}
    return best


def assess(rows, symbol, venue):
    """Run both strategies and return only the strongest qualified setup."""
    rejection = assess_rejection(rows, symbol)
    retest = assess_retest(rows, symbol)
    candidates = [x for x in (rejection, retest) if x is not None]
    return max(candidates, key=lambda x: x['score']) if candidates else None

def format_signal(venue, symbol, s):
    name = symbol.replace('_otc', '')
    market = 'OTC' if venue == 'otc' else 'FOREX'
    d = 'أعلى 🟢 CALL' if s['direction'] == 'CALL' else 'أقل 🔴 PUT'
    pip = pip_size(name); dc = dec(name); z = s['zone']
    t = datetime.fromtimestamp(s['time'] + (10 if venue == 'otc' else 60), timezone.utc)
    return (f'🔔 إشارة عرض وطلب — {market}\n'
            f'📌 الاستراتيجية: {s.get("strategy", "ارتداد من المنطقة")}\n'
            f'⏱ الفريم: {"10 ثوانٍ" if venue == "otc" else "1 دقيقة"} | {name}\n'
            f'الاتجاه: {d}\nالسعر المرجعي: {s["price"]:.{dc}f}\n'
            f'المنطقة: {z["lo"]:.{dc}f} – {z["hi"]:.{dc}f} | {z["touches"]} لمسات\n'
            f'تأكيد جسم الشمعة: {s["body"]*100:.0f}% | ذيل الرفض: {s.get("wick", 0)*100:.0f}% | البعد عن أقرب حد للمنطقة: {s["dist"]/pip:.2f} pip\n'
            f'⏳ الانتهاء المقترح: {s["expiry"]} ثانية\n'
            f'وقت إغلاق شمعة التأكيد: {t.strftime("%H:%M:%S")} UTC\n'
            f'قوة ارتداد المنطقة: {z.get("avg_rebound_pips", 0):.2f} pip\n'
            '⚠️ تنبيه تجريبي للمراجعة على حساب تجريبي؛ لا يفتح صفقات تلقائيًا.')



def zone_identity(sig, symbol):
    z = sig['zone']
    pip = pip_size(symbol)
    return (z['kind'], round(z['lo'] / pip), round(z['hi'] / pip))


def same_setup(original, fresh, symbol):
    """Only confirm at target time if direction, strategy and zone still match."""
    if fresh is None:
        return False
    if original.get('direction') != fresh.get('direction'):
        return False
    if original.get('strategy') != fresh.get('strategy'):
        return False
    return zone_identity(original, symbol) == zone_identity(fresh, symbol)


def format_early_notice(venue, symbol, sig, target_ts):
    name = symbol.replace('_otc', '')
    market = 'OTC' if venue == 'otc' else 'FOREX'
    direction = 'شراء 🟢 CALL' if sig['direction'] == 'CALL' else 'بيع 🔴 PUT'
    target = datetime.fromtimestamp(target_ts, timezone(timedelta(hours=3)))
    return (
        f'👀 فرصة محتملة تحت المراقبة — {market}\n'
        f'📌 الاستراتيجية: {sig.get("strategy", "ارتداد من المنطقة")}\n'
        f'الزوج: {name} | الاتجاه المتوقع: {direction}\n'
        f'🕒 وقت الدخول المستهدف: {target.strftime("%H:%M:%S")} بتوقيت السعودية\n'
        f'⏳ الانتهاء المقترح بعد التأكيد: {sig["expiry"]} ثانية\n'
        f'⚠️ هذا تنبيه استباقي وليس أمراً بالدخول. سيعيد البوت فحص السعر والمنطقة والشمعة عند الموعد؛ وقد يلغي الفرصة إذا تغيرت الشروط.'
    )


def format_final_entry(venue, symbol, sig, target_ts):
    name = symbol.replace('_otc', '')
    market = 'OTC' if venue == 'otc' else 'FOREX'
    direction = 'شراء 🟢 CALL' if sig['direction'] == 'CALL' else 'بيع 🔴 PUT'
    target = datetime.fromtimestamp(target_ts, timezone(timedelta(hours=3)))
    pip = pip_size(name)
    z = sig['zone']
    return (
        f'✅ تأكيد دخول الآن — {market}\n'
        f'📌 الاستراتيجية: {sig.get("strategy", "ارتداد من المنطقة")}\n'
        f'الزوج: {name} | الاتجاه: {direction}\n'
        f'🕒 الموعد المستهدف: {target.strftime("%H:%M:%S")} بتوقيت السعودية\n'
        f'السعر الحالي: {sig["price"]:.{dec(name)}f}\n'
        f'المنطقة: {z["lo"]:.{dec(name)}f} – {z["hi"]:.{dec(name)}f} | {z["touches"]} لمسات\n'
        f'تأكيد الجسم: {sig["body"]*100:.0f}% | ذيل الرفض: {sig.get("wick", 0)*100:.0f}%\n'
        f'⏳ الانتهاء المقترح: {sig["expiry"]} ثانية\n'
        '⚠️ تنبيه تجريبي فقط؛ لا يفتح صفقات تلقائياً.'
    )


def scan_loop():
    while not STOP.is_set():
        now = time.time()

        # Revalidate scheduled opportunities at the target minute, not on the early alert.
        due_items = [(key, item) for key, item in list(PENDING_ENTRIES.items())
                     if now >= item['target_ts'] + 2]
        for key, pending in due_items:
            venue, sym = key
            with LOCK:
                rows = list(CANDLES[venue][sym])
            fresh = assess(rows, sym.replace('_otc', ''), venue) if len(rows) >= 40 else None
            symbol = sym.replace('_otc', '')
            alert_key = (venue, sym)
            if same_setup(pending['signal'], fresh, symbol):
                zone_key = (venue, sym, *zone_identity(fresh, symbol))
                current = time.time()
                if (current - LAST_ALERT.get(alert_key, 0) >= COOLDOWN_SECONDS
                        and current - LAST_ZONE_ALERT.get(zone_key, 0) >= ZONE_COOLDOWN_SECONDS):
                    send(format_final_entry(venue, sym, fresh, pending['target_ts']))
                    LAST_ALERT[alert_key] = current
                    LAST_ZONE_ALERT[zone_key] = current
                else:
                    send(f'⛔ أُلغيت فرصة {symbol}: فترة منع التكرار ما زالت فعالة.')
            else:
                send(f'⛔ أُلغيت فرصة {symbol}: لم تعد شروط الدخول مكتملة عند الموعد. لا تدخل.')
            PENDING_ENTRIES.pop(key, None)

        # Find new setups and send a one-minute-ahead watch notice.
        for venue, symbols in (('otc', OTC_SYMBOLS), ('forex', FOREX_SYMBOLS)):
            for sym in symbols:
                with LOCK:
                    rows = list(CANDLES[venue][sym])
                if len(rows) < 40:
                    continue
                last_t = rows[-1]['time']
                key = (venue, sym)
                if LAST_PROCESSED.get(key) == last_t:
                    continue
                LAST_PROCESSED[key] = last_t

                sig = assess(rows, sym.replace('_otc', ''), venue)
                if not sig:
                    continue
                # Do not stack scheduled entries for the same pair.
                if key in PENDING_ENTRIES:
                    continue

                symbol = sym.replace('_otc', '')
                alert_key = (venue, sym)
                zone_key = (venue, sym, *zone_identity(sig, symbol))
                current = time.time()
                if current - LAST_ALERT.get(alert_key, 0) < COOLDOWN_SECONDS:
                    continue
                if current - LAST_ZONE_ALERT.get(zone_key, 0) < ZONE_COOLDOWN_SECONDS:
                    continue

                # Schedule the next whole minute in Saudi local time.
                target_ts = (int(current // 60) + 1) * 60
                PENDING_ENTRIES[key] = {'signal': sig, 'target_ts': target_ts}
                send(format_early_notice(venue, sym, sig, target_ts))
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
                        'الاستراتيجيات: ارتداد من أقوى مناطق العرض/الطلب، أو كسر حقيقي ثم إعادة اختبار وتأكيد رفض.\n'
                        'الشروط: 3 لمسات مستقلة، عرض ≤1 pip، جسم ≥60%، ذيل رفض ≥15%، قرب ≤0.2 pip.\n'
                        'يرسل تنبيهاً استباقياً قبل موعد الدخول، ثم يعيد فحص الشروط عند الموعد؛ إذا تغيرت يلغي الفرصة.\n/status لعرض حالة التشغيل.'})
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
                                  'الاستراتيجيات: ارتداد + كسر وإعادة اختبار\n'
                                  f'شروط الفلترة: لمسات≥{MIN_TOUCHES} | عرض المنطقة≤{MAX_ZONE_WIDTH_PIPS} pip | جسم≥{CONFIRM_BODY*100:.0f}% | ذيل رفض≥{MIN_REJECTION_WICK_RATIO*100:.0f}% | بعد≤{MAX_ENTRY_DISTANCE_PIPS} pip')
                    telegram('sendMessage', {'chat_id': chat, 'text': report})
        except Exception as e:
            log.warning('Telegram polling: %s', e); STOP.wait(3)


def startup():
    global FOREX_ENABLED
    if not API_KEY: raise SystemExit('ضع OTCHARTS_API_KEY في Railway Variables')
    if not TG_TOKEN or not CHAT_ID: raise SystemExit('ضع BOT_TOKEN و ALERT_CHAT_ID في Railway Variables')
    # Verify account books first; no secret is printed.
    venues = api_get('/v1/venues').json().get('venues', [])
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
    send('✅ بدأ بوت العرض والطلب والاستراتيجيتين. يرسل تنبيهاً استباقياً لموعد الدخول ثم يعيد التحقق عند الموعد. OTC فريم 10 ثوانٍ، والفوركس الحقيقي فريم دقيقة. تنبيهات فقط دون تنفيذ صفقات.')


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
