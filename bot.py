import os
import time
import requests
import pandas as pd
import yfinance as yf

TOKEN = os.environ["BOT_TOKEN"]
API = f"https://api.telegram.org/bot{TOKEN}"
PAYOUT = 0.85  # عدّلها حسب ربح الصفقة في المنصة
BREAKEVEN = 1 / (1 + PAYOUT)
MIN_STRENGTH = 4  # أقل قوة لمنطقة الدعم/المقاومة

REAL = {
    "EURUSD": "EURUSD=X", "GBPUSD": "GBPUSD=X", "USDJPY": "USDJPY=X",
    "AUDUSD": "AUDUSD=X", "USDCAD": "USDCAD=X", "EURJPY": "EURJPY=X",
    "GBPJPY": "GBPJPY=X", "EURGBP": "EURGBP=X", "AUDCAD": "AUDCAD=X",
    "USDCHF": "USDCHF=X",
}
OTC_BASES = ["EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "EURJPY", "EURGBP", "AUDCAD"]
SYMBOLS = dict(REAL)
for _b in OTC_BASES:
    SYMBOLS[_b + "_OTC"] = REAL[_b]  # بديل تقريبي: بيانات الزوج الحقيقي

_cache = {}


def get_data(symbol, interval="5m", period="30d", ttl=120):
    key = (symbol, interval, period)
    now = time.time()
    if key in _cache and now - _cache[key][0] < ttl:
        return _cache[key][1].copy()
    df = yf.download(symbol, interval=interval, period=period,
                     progress=False, auto_adjust=True)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df = df.dropna()
    _cache[key] = (now, df)
    return df.copy()


def utc_index(idx):
    idx = pd.DatetimeIndex(idx)
    return idx.tz_localize("UTC") if idx.tz is None else idx.tz_convert("UTC")


def pip_of(name):
    return 0.01 if "JPY" in name else 0.0001


def fmt(x, name):
    return f"{x:.3f}" if "JPY" in name else f"{x:.5f}"


# ---------- المؤشرات وأشكال الشموع ----------
def add_indicators(df):
    o, h, l, c = df["Open"], df["High"], df["Low"], df["Close"]
    d = c.diff()
    gain = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    df["rsi"] = 100 - 100 / (1 + gain / loss)
    ma = c.rolling(20).mean()
    sd = c.rolling(20).std()
    df["upper"] = ma + 2 * sd
    df["lower"] = ma - 2 * sd
    df["ema20"] = c.ewm(span=20, adjust=False).mean()
    df["ema50"] = c.ewm(span=50, adjust=False).mean()

    body = (c - o).abs()
    rng = h - l
    top = pd.concat([o, c], axis=1).max(axis=1)
    bot = pd.concat([o, c], axis=1).min(axis=1)
    uw = h - top
    lw = bot - l
    po, pc = o.shift(1), c.shift(1)
    df["hammer"] = (lw >= 2 * body) & (uw <= 0.5 * body) & (rng > 0) & (body > 0)
    df["shooting"] = (uw >= 2 * body) & (lw <= 0.5 * body) & (rng > 0) & (body > 0)
    df["bull_eng"] = (pc < po) & (c > o) & (c >= po) & (o <= pc)
    df["bear_eng"] = (pc > po) & (c < o) & (c <= po) & (o >= pc)
    df["doji"] = (rng > 0) & (body <= 0.1 * rng)
    return df


def prepare(name):
    df = add_indicators(get_data(SYMBOLS[name])).dropna().copy()
    df["ts"] = utc_index(df.index)
    return df.to_dict("records")


# ---------- مناطق الدعم والمقاومة (فريمات كبيرة) ----------
def htf_frames(name):
    sym = SYMBOLS[name]
    h1 = get_data(sym, "1h", "180d", ttl=600)
    d1 = get_data(sym, "1d", "2y", ttl=3600)
    h1.index = utc_index(h1.index)
    d1.index = utc_index(d1.index)
    return h1, d1


def pivots(df, k):
    H = df["High"].to_numpy()
    L = df["Low"].to_numpy()
    out = []
    for i in range(k, len(df) - k):
        if H[i] >= H[i - k:i + k + 1].max():
            out.append(float(H[i]))
        if L[i] <= L[i - k:i + k + 1].min():
            out.append(float(L[i]))
    return out


def find_zones(h1, d1, asof=None):
    # asof: لا نستخدم إلا بيانات قبل هذا الوقت (لاختبار بدون غش)
    if asof is not None:
        h1 = h1[h1.index < asof]
        d1 = d1[d1.index.normalize() < asof.normalize()]
    if len(h1) < 50 or len(d1) < 30:
        return []
    tol = float((d1["High"] - d1["Low"]).tail(30).mean()) * 0.15
    lv = [(x, 1) for x in pivots(h1, 4)] + [(x, 2) for x in pivots(d1, 3)]
    if not lv:
        return []
    lv.sort()
    groups, grp = [], [lv[0]]
    for x in lv[1:]:
        if x[0] - grp[0][0] <= tol * 1.5:
            grp.append(x)
        else:
            groups.append(grp)
            grp = [x]
    groups.append(grp)
    zones = []
    for g in groups:
        strength = sum(w for _, w in g)
        if strength < MIN_STRENGTH:
            continue
        prices = [p for p, _ in g]
        center = sum(prices) / len(prices)
        half = max(tol / 2, (max(prices) - min(prices)) / 2)
        zones.append({"low": center - half, "high": center + half,
                      "strength": strength, "kind": "منطقة فريمات كبيرة"})
    return zones


def round_zones(price, name):
    pip = pip_of(name)
    step = 50 * pip
    half = 3 * pip
    base = round(price / step)
    out = []
    for n in range(base - 3, base + 4):
        lvl = n * step
        major = n % 2 == 0
        out.append({"low": lvl - half, "high": lvl + half,
                    "strength": 5 if major else 3,
                    "kind": "رقم رئيسي (00)" if major else "رقم نصفي (50)"})
    return out


def all_zones(name, price, asof=None):
    h1, d1 = htf_frames(name)
    return find_zones(h1, d1, asof) + round_zones(price, name)


def zone_signal(r, htf, name):
    bull = r["hammer"] or r["bull_eng"]
    bear = r["shooting"] or r["bear_eng"]
    if not (bull or bear):
        return None, None
    for z in htf + round_zones(r["Close"], name):
        if bull and r["Low"] <= z["high"] and r["Close"] >= z["low"]:
            return "CALL", z
        if bear and r["High"] >= z["low"] and r["Close"] <= z["high"]:
            return "PUT", z
    return None, None


def zone_text(z, price, name):
    c = (z["low"] + z["high"]) / 2
    dist = abs(price - c) / pip_of(name)
    return f"{fmt(c, name)} | {z['kind']} | قوة {z['strength']} | بعد {dist:.0f} نقطة"


def zones_lines(zones, price, name):
    inside = [z for z in zones if z["low"] <= price <= z["high"]]
    below = sorted([z for z in zones if z["high"] < price],
                   key=lambda z: -z["high"])[:3]
    above = sorted([z for z in zones if z["low"] > price],
                   key=lambda z: z["low"])[:3]
    lines = []
    for z in reversed(above):
        lines.append("🔴 مقاومة: " + zone_text(z, price, name))
    for z in inside:
        lines.append("🟡 داخل منطقة: " + zone_text(z, price, name))
    for z in below:
        lines.append("🟢 دعم: " + zone_text(z, price, name))
    return lines


# ---------- الاستراتيجيات ----------
def sig_rsi(r):
    if r["rsi"] < 30 and r["Close"] <= r["lower"]:
        return "CALL"
    if r["rsi"] > 70 and r["Close"] >= r["upper"]:
        return "PUT"
    return None


def sig_candles(r):
    if (r["hammer"] or r["bull_eng"]) and (r["Low"] <= r["lower"] or r["rsi"] < 40):
        return "CALL"
    if (r["shooting"] or r["bear_eng"]) and (r["High"] >= r["upper"] or r["rsi"] > 60):
        return "PUT"
    return None


STRATEGIES = {"rsi": sig_rsi, "candles": sig_candles}
MODES = ["rsi", "candles", "zones"]


# ---------- ملاحظات ----------
def otc_note(name):
    if name.endswith("_OTC"):
        return ("\n⚠️ OTC: السعر هنا من الزوج الحقيقي كبديل تقريبي، "
                "وشارت OTC في المنصة له تسعير خاص قد يختلف. "
                "تأكد من المناطق على شارت المنصة نفسه.")
    return ""


def stale_note(r):
    age = pd.Timestamp.now(tz="UTC") - r["ts"]
    if age > pd.Timedelta(hours=3):
        return f"\n⚠️ السوق مقفل أو البيانات قديمة (آخر شمعة قبل {age.total_seconds() / 3600:.0f} ساعة)"
    return ""


# ---------- قراءة السوق ----------
def patterns_of(r):
    names = []
    if r["hammer"]:
        names.append("مطرقة 🔨 (انعكاس صعودي محتمل)")
    if r["shooting"]:
        names.append("نجمة الرماية 🌠 (انعكاس هبوطي محتمل)")
    if r["bull_eng"]:
        names.append("ابتلاع صعودي 🟢 (انعكاس صعودي محتمل)")
    if r["bear_eng"]:
        names.append("ابتلاع هبوطي 🔴 (انعكاس هبوطي محتمل)")
    if r["doji"]:
        names.append("دوجي ⚖️ (تردد في السوق)")
    return names


def read_market(name):
    r = prepare(name)[-2]
    if r["ema20"] > r["ema50"] and r["Close"] > r["ema50"]:
        trend = "صاعد 📈"
    elif r["ema20"] < r["ema50"] and r["Close"] < r["ema50"]:
        trend = "هابط 📉"
    else:
        trend = "عرضي ↔️"
    rsi_txt = "تشبّع بيع" if r["rsi"] < 30 else "تشبّع شراء" if r["rsi"] > 70 else "محايد"
    width = r["upper"] - r["lower"]
    pos = (r["Close"] - r["lower"]) / width * 100 if width else 50
    band = "عند الحد السفلي" if pos < 10 else "عند الحد العلوي" if pos > 90 else "داخل النطاق"
    candle = "خضراء 🟩" if r["Close"] > r["Open"] else "حمراء 🟥"
    pats = patterns_of(r)
    pats_txt = "\n".join("• " + p for p in pats) if pats else "• لا يوجد نمط واضح"
    zl = "\n".join(zones_lines(all_zones(name, r["Close"]), r["Close"], name))
    return (f"🔎 قراءة {name}\n"
            f"السعر: {fmt(r['Close'], name)}\n"
            f"الاتجاه: {trend}\n"
            f"RSI: {r['rsi']:.1f} ({rsi_txt})\n"
            f"موقع السعر في Bollinger: {pos:.0f}% ({band})\n"
            f"آخر شمعة: {candle}\n"
            f"الأنماط:\n{pats_txt}\n\n"
            f"المناطق القريبة:\n{zl}"
            f"{stale_note(r)}{otc_note(name)}")


def zones_report(name):
    r = prepare(name)[-2]
    zl = "\n".join(zones_lines(all_zones(name, r["Close"]), r["Close"], name))
    return (f"🧱 مناطق {name}\nالسعر: {fmt(r['Close'], name)}\n\n{zl}"
            f"{stale_note(r)}{otc_note(name)}")


def current_signal(name):
    r = prepare(name)[-2]
    lines = [f"📌 {name} | السعر {fmt(r['Close'], name)} | RSI {r['rsi']:.1f}"]
    s = sig_rsi(r)
    lines.append("RSI+Bollinger: " + (f"🔔 {s}" if s else "لا إشارة"))
    s = sig_candles(r)
    lines.append("الشموع: " + (f"🔔 {s}" if s else "لا إشارة"))
    htf = find_zones(*htf_frames(name))
    s, z = zone_signal(r, htf, name)
    if s:
        lines.append(f"الشموع + المناطق: 🔔 {s}\n   عند: {zone_text(z, r['Close'], name)}")
    else:
        lines.append("الشموع + المناطق: لا إشارة")
    lines.append("مدة الصفقة المقترحة: 5 دقائق")
    return "\n".join(lines) + stale_note(r) + otc_note(name)


def backtest(name, mode="candles", expiry=1):
    recs = prepare(name)
    closes = [x["Close"] for x in recs]
    zcache = {}
    if mode == "zones":
        h1, d1 = htf_frames(name)
    wins = losses = 0
    for i in range(len(recs) - expiry):
        r = recs[i]
        if mode == "zones":
            day = r["ts"].normalize()
            if day not in zcache:
                zcache[day] = find_zones(h1, d1, asof=day)
            sig, _ = zone_signal(r, zcache[day], name)
        else:
            sig = STRATEGIES[mode](r)
        if not sig:
            continue
        up = closes[i + expiry] > closes[i]
        if (sig == "CALL" and up) or (sig == "PUT" and not up):
            wins += 1
        else:
            losses += 1
    n = wins + losses
    if n == 0:
        return f"{name} ({mode}): لا توجد صفقات كافية للاختبار"
    rate = wins / n
    profit = wins * PAYOUT - losses
    verdict = "✅ فوق نقطة التعادل" if rate > BREAKEVEN else "❌ تحت نقطة التعادل (خسارة)"
    return (f"📊 اختبار {name} | استراتيجية: {mode}\n"
            f"(آخر 30 يوم، شمعة 5د)\n"
            f"صفقات: {n} | فوز: {wins} | خسارة: {losses}\n"
            f"نسبة النجاح: {rate:.1%} (التعادل {BREAKEVEN:.1%})\n"
            f"صافي بوحدات الرهان: {profit:+.1f}\n{verdict}\n"
            "تنبيه: النتائج السابقة لا تضمن المستقبل."
            + otc_note(name))


# ---------- تيليجرام ----------
def send(chat_id, text):
    requests.post(f"{API}/sendMessage",
                  json={"chat_id": chat_id, "text": text}, timeout=20)


def handle(chat_id, text):
    parts = text.strip().split()
    cmd = parts[0].lower()
    arg = parts[1].upper() if len(parts) > 1 else "EURUSD"
    mode = parts[2].lower() if len(parts) > 2 else "zones"
    if cmd == "/start":
        send(chat_id, "الأوامر:\n"
                      "/read EURUSD  قراءة السوق والشموع والمناطق\n"
                      "/zones EURUSD  الدعم والمقاومة والأرقام القوية\n"
                      "/signal EURUSD  الإشارة الحالية\n"
                      "/scan  فحص الأزواج الحقيقية\n"
                      "/backtest EURUSD zones  اختبار (zones أو candles أو rsi)\n\n"
                      "الأزواج: " + ", ".join(REAL) +
                      "\nOTC (اكتب مثل EURUSD_OTC): " + ", ".join(b + "_OTC" for b in OTC_BASES))
    elif cmd == "/read" and arg in SYMBOLS:
        send(chat_id, read_market(arg))
    elif cmd == "/zones" and arg in SYMBOLS:
        send(chat_id, zones_report(arg))
    elif cmd == "/signal" and arg in SYMBOLS:
        send(chat_id, current_signal(arg))
    elif cmd == "/scan":
        send(chat_id, "\n\n".join(current_signal(n) for n in REAL))
    elif cmd == "/backtest" and arg in SYMBOLS and mode in MODES:
        send(chat_id, backtest(arg, mode))
    else:
        send(chat_id, "أمر غير معروف. اكتب /start")


def main():
    offset = None
    while True:
        try:
            r = requests.get(f"{API}/getUpdates",
                             params={"timeout": 30, "offset": offset},
                             timeout=40).json()
            for u in r.get("result", []):
                offset = u["update_id"] + 1
                msg = u.get("message")
                if msg and "text" in msg:
                    try:
                        handle(msg["chat"]["id"], msg["text"])
                    except Exception as e:
                        send(msg["chat"]["id"], f"خطأ: {e}")
        except Exception:
            time.sleep(5)


if __name__ == "__main__":
    main()
