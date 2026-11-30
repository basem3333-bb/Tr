import os
import json
import math
import time
import threading
import requests
import pandas as pd
import yfinance as yf

TOKEN = os.environ["BOT_TOKEN"]
API = f"https://api.telegram.org/bot{TOKEN}"
PAYOUT = 0.85  # عدّلها حسب ربح الصفقة في المنصة
BREAKEVEN = 1 / (1 + PAYOUT)
MIN_STRENGTH = 4   # أقل قوة لمنطقة الدعم/المقاومة
STRONG = 5         # المنطقة القوية
ALERT_DELAY = 40   # ثواني الانتظار بعد إغلاق الشمعة (تأخر بيانات Yahoo)
SUBS_FILE = "subs.json"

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


# ---------- الاتجاه وأشكال الشموع ----------
def add_indicators(df):
    o, h, l, c = df["Open"], df["High"], df["Low"], df["Close"]
    df["ema20"] = c.ewm(span=20, adjust=False).mean()
    df["ema50"] = c.ewm(span=50, adjust=False).mean()
    df["slope"] = df["ema50"] - df["ema50"].shift(10)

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


def trend_of(r):
    if r["ema20"] > r["ema50"] and r["Close"] > r["ema50"] and r["slope"] > 0:
        return "up"
    if r["ema20"] < r["ema50"] and r["Close"] < r["ema50"] and r["slope"] < 0:
        return "down"
    return "side"


TREND_TXT = {"up": "صاعد 📈", "down": "هابط 📉", "side": "عرضي ↔️"}


def prepare(name, ttl=120):
    df = add_indicators(get_data(SYMBOLS[name], ttl=ttl)).dropna().copy()
    df["ts"] = utc_index(df.index)
    return df.to_dict("records")


def last_closed(recs):
    """آخر شمعة مكتملة فعلاً (بحسب الوقت وليس الترتيب)."""
    now = pd.Timestamp.now(tz="UTC")
    for r in reversed(recs):
        if r["ts"] + pd.Timedelta(minutes=5) <= now:
            return r
    return recs[-2]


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


_zcache = {}


def htf_zones(name):
    now = time.time()
    c = _zcache.get(name)
    if c and now - c[0] < 600:
        return c[1]
    z = find_zones(*htf_frames(name))
    _zcache[name] = (now, z)
    return z


def all_zones(name, price, asof=None):
    h1, d1 = htf_frames(name)
    return find_zones(h1, d1, asof) + round_zones(price, name)


def zone_signal(r, htf, name, use_trend=True):
    """شمعة انعكاس عند منطقة، وبنفس اتجاه الترند إذا use_trend."""
    bull = r["hammer"] or r["bull_eng"]
    bear = r["shooting"] or r["bear_eng"]
    if not (bull or bear):
        return None, None
    trend = trend_of(r)
    for z in htf + round_zones(r["Close"], name):
        if bull and r["Low"] <= z["high"] and r["Close"] >= z["low"]:
            if not use_trend or trend == "up":
                return "CALL", z
        if bear and r["High"] >= z["low"] and r["Close"] <= z["high"]:
            if not use_trend or trend == "down":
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


# ---------- القراءة والإشارات ----------
def read_market(name):
    r = last_closed(prepare(name))
    candle = "خضراء 🟩" if r["Close"] > r["Open"] else "حمراء 🟥"
    pats = patterns_of(r)
    pats_txt = "\n".join("• " + p for p in pats) if pats else "• لا يوجد نمط واضح"
    zl = "\n".join(zones_lines(all_zones(name, r["Close"]), r["Close"], name))
    return (f"🔎 قراءة {name}\n"
            f"السعر: {fmt(r['Close'], name)}\n"
            f"الاتجاه: {TREND_TXT[trend_of(r)]}\n"
            f"آخر شمعة: {candle}\n"
            f"الأنماط:\n{pats_txt}\n\n"
            f"المناطق القريبة:\n{zl}"
            f"{stale_note(r)}{otc_note(name)}")


def zones_report(name):
    r = last_closed(prepare(name))
    zl = "\n".join(zones_lines(all_zones(name, r["Close"]), r["Close"], name))
    return (f"🧱 مناطق {name}\nالسعر: {fmt(r['Close'], name)}\n\n{zl}"
            f"{stale_note(r)}{otc_note(name)}")


def analyze(name, ttl=120):
    """يرجع (إشارة أو None، النص، الشمعة)."""
    r = last_closed(prepare(name, ttl))
    htf = htf_zones(name)
    trend = trend_of(r)
    head = f"📌 {name} | السعر {fmt(r['Close'], name)} | الاتجاه {TREND_TXT[trend]}"
    s, z = zone_signal(r, htf, name, use_trend=True)
    tail = stale_note(r) + otc_note(name)
    if s:
        word = "صاعدة 🟢" if s == "CALL" else "هابطة 🔴"
        if s == "CALL":
            pat_txt = ("مطرقة 🔨" if r["hammer"] else "ابتلاع صعودي 🟢")
        else:
            pat_txt = ("نجمة الرماية 🌠" if r["shooting"] else "ابتلاع هبوطي 🔴")
        grade = "قوية" if z["strength"] >= STRONG else "عادية"
        return s, (f"{head}\n🔔 التوقع: الشمعة القادمة {word} ({s})\n"
                   f"النمط: {pat_txt}\n"
                   f"المنطقة ({grade}): {zone_text(z, r['Close'], name)}\n"
                   f"مدة الصفقة: 5 دقائق{tail}"), r
    bull = r["hammer"] or r["bull_eng"]
    bear = r["shooting"] or r["bear_eng"]
    if trend == "side":
        why = "الاتجاه عرضي"
    elif not (bull or bear):
        why = "لا يوجد نمط شمعة انعكاس"
    else:
        s0, _ = zone_signal(r, htf, name, use_trend=False)
        why = ("النمط عند منطقة لكن ضد الاتجاه" if s0
               else "النمط بعيد عن مناطق الدعم والمقاومة")
    return None, f"{head}\nلا توجد صفقة: {why}{tail}", r


def current_signal(name):
    return analyze(name)[1]


def scan_all():
    found = []
    for n in REAL:
        try:
            s, txt, _ = analyze(n)
        except Exception:
            continue
        if s:
            found.append(txt)
    if not found:
        return "🔍 لا توجد إشارات الآن على أي زوج. الشروط الثلاثة (ترند + منطقة + شمعة) لم تتحقق معاً."
    return "\n\n".join(found)


# ---------- التنبيهات التلقائية ----------
_subs = set()


def load_subs():
    try:
        with open(SUBS_FILE) as f:
            _subs.update(json.load(f))
    except Exception:
        pass
    for x in os.environ.get("ALERT_CHAT_ID", "").split(","):
        x = x.strip()
        if x.lstrip("-").isdigit():
            _subs.add(int(x))


def save_subs():
    try:
        with open(SUBS_FILE, "w") as f:
            json.dump(list(_subs), f)
    except Exception:
        pass


def alert_pass(seen):
    for n in REAL:
        try:
            s, txt, r = analyze(n, ttl=0)
            if not s:
                continue
            close = r["ts"] + pd.Timedelta(minutes=5)
            lag = (pd.Timestamp.now(tz="UTC") - close).total_seconds()
            key = (n, r["ts"])
            if key in seen or lag > 240:
                continue
            seen.add(key)
            msg = (f"🚨 تنبيه\n{txt}\n"
                   f"⏱ مرّ {lag:.0f} ثانية على بداية الشمعة الجديدة")
            for cid in list(_subs):
                send(cid, msg)
        except Exception:
            continue
    if len(seen) > 500:
        seen.clear()


def alert_loop():
    seen = set()
    while True:
        now = time.time()
        time.sleep(max(1, (int(now // 300) + 1) * 300 + ALERT_DELAY - now))
        if _subs:
            alert_pass(seen)


# ---------- الاختبار ----------
def wilson(w, n, z=1.96):
    p = w / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    m = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (c - m) / d, (c + m) / d


def trades_needed(p_true, p0=None):
    p0 = p0 or BREAKEVEN
    num = 1.96 * math.sqrt(p0 * (1 - p0)) + 0.84 * math.sqrt(p_true * (1 - p_true))
    return math.ceil((num / (p_true - p0)) ** 2)


def backtest(name, mode="trend", expiry=1):
    recs = prepare(name)
    closes = [x["Close"] for x in recs]
    h1, d1 = htf_frames(name)
    zcache = {}
    wins = losses = sw = sl = 0
    for i in range(len(recs) - expiry):
        r = recs[i]
        day = r["ts"].normalize()
        if day not in zcache:
            zcache[day] = find_zones(h1, d1, asof=day)
        sig, z = zone_signal(r, zcache[day], name, use_trend=(mode == "trend"))
        if not sig:
            continue
        up = closes[i + expiry] > closes[i]
        win = (sig == "CALL" and up) or (sig == "PUT" and not up)
        if win:
            wins += 1
        else:
            losses += 1
        if z["strength"] >= STRONG:
            if win:
                sw += 1
            else:
                sl += 1
    n = wins + losses
    if n == 0:
        return f"{name} ({mode}): لا توجد صفقات كافية للاختبار"
    rate = wins / n
    profit = wins * PAYOUT - losses
    lo, hi = wilson(wins, n)
    if lo > BREAKEVEN:
        verdict = "✅ فوق التعادل بثقة إحصائية (لكن جرّب Demo أولاً)"
    elif hi < BREAKEVEN:
        verdict = "❌ خاسرة بثقة إحصائية"
    else:
        verdict = "⚪ غير حاسم: العينة صغيرة أو النتيجة قريبة من التعادل"
    label = "ترند + منطقة + شمعة" if mode == "trend" else "منطقة + شمعة (بدون ترند)"
    strong_line = ""
    if sw + sl > 0:
        strong_line = (f"المناطق القوية فقط: {sw + sl} صفقة | "
                       f"نسبة {sw / (sw + sl):.1%}\n")
    return (f"📊 اختبار {name} | {label}\n"
            f"مدة الصفقة: {expiry * 5} دقيقة (آخر 30 يوم)\n"
            f"صفقات: {n} | فوز: {wins} | خسارة: {losses}\n"
            f"نسبة النجاح: {rate:.1%} (التعادل {BREAKEVEN:.1%})\n"
            f"مجال الثقة 95%: {lo:.1%} إلى {hi:.1%}\n"
            f"{strong_line}"
            f"صافي بوحدات الرهان: {profit:+.1f}\n{verdict}\n"
            f"لتأكيد نسبة 58% تحتاج حوالي {trades_needed(0.58)} صفقة، وعندك {n}.\n"
            "تنبيه: النتائج السابقة لا تضمن المستقبل."
            + otc_note(name))


# ---------- تيليجرام ----------
MODES = ["trend", "zones"]


def send(chat_id, text):
    requests.post(f"{API}/sendMessage",
                  json={"chat_id": chat_id, "text": text}, timeout=20)


def handle(chat_id, text):
    parts = text.strip().split()
    cmd = parts[0].lower()
    arg = parts[1].upper() if len(parts) > 1 else "EURUSD"
    mode = parts[2].lower() if len(parts) > 2 else "trend"
    expiry = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 1
    expiry = max(1, min(expiry, 6))
    if cmd == "/start":
        send(chat_id, "الأوامر:\n"
                      "/signal EURUSD  توقع الشمعة القادمة\n"
                      "/scan  يعرض الأزواج اللي فيها إشارة فقط\n"
                      "/alerts on  تنبيه تلقائي عند كل إشارة (off للإيقاف)\n"
                      "/read EURUSD  قراءة السوق والشموع\n"
                      "/zones EURUSD  الدعم والمقاومة والأرقام القوية\n"
                      "/backtest EURUSD trend 1  اختبار الاستراتيجية\n"
                      "(trend = مع الترند، zones = بدون فلتر الترند)\n"
                      "الرقم الأخير = عدد الشموع: 1=5د، 2=10د، 3=15د\n\n"
                      "الأزواج: " + ", ".join(REAL) +
                      "\nOTC (اكتب مثل EURUSD_OTC): " + ", ".join(b + "_OTC" for b in OTC_BASES))
    elif cmd == "/signal" and arg in SYMBOLS:
        send(chat_id, current_signal(arg))
    elif cmd == "/alerts":
        a = parts[1].lower() if len(parts) > 1 else "status"
        if a == "on":
            _subs.add(chat_id)
            save_subs()
            send(chat_id, "✅ التنبيهات شغّالة: يفحص البوت الأزواج الحقيقية كل 5 دقائق "
                          "ويرسل لك أي إشارة.\n"
                          f"رقم محادثتك: {chat_id}\n"
                          "(لتبقى التنبيهات بعد إعادة النشر، أضف هذا الرقم في Railway "
                          "كمتغير ALERT_CHAT_ID)")
        elif a == "off":
            _subs.discard(chat_id)
            save_subs()
            send(chat_id, "⏹ تم إيقاف التنبيهات.")
        else:
            send(chat_id, "التنبيهات: " + ("شغّالة ✅" if chat_id in _subs else "متوقفة ⏹"))
    elif cmd == "/scan":
        send(chat_id, scan_all())
    elif cmd == "/read" and arg in SYMBOLS:
        send(chat_id, read_market(arg))
    elif cmd == "/zones" and arg in SYMBOLS:
        send(chat_id, zones_report(arg))
    elif cmd == "/backtest" and arg in SYMBOLS and mode in MODES:
        send(chat_id, backtest(arg, mode, expiry))
    else:
        send(chat_id, "أمر غير معروف. اكتب /start")


def main():
    load_subs()
    threading.Thread(target=alert_loop, daemon=True).start()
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
