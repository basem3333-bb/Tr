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
AT_ZONE_PIPS = 3   # أقصى بعد للإغلاق عن حافة المنطقة ليُعتبر السعر 'عند المنطقة'
ALERT_DELAY = 40   # ثواني الانتظار بعد إغلاق الشمعة (تأخر بيانات Yahoo)
DATA_DIR = os.environ.get("DATA_DIR", ".")
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except Exception:
    pass
SUBS_FILE = os.path.join(DATA_DIR, "subs.json")
JOURNAL_FILE = os.path.join(DATA_DIR, "journal.json")
SETTINGS_FILE = os.path.join(DATA_DIR, "settings.json")
COOL_FILE = os.path.join(DATA_DIR, "cool.json")

REAL = {
    "EURUSD": "EURUSD=X", "GBPUSD": "GBPUSD=X", "USDJPY": "USDJPY=X",
    "AUDUSD": "AUDUSD=X", "USDCAD": "USDCAD=X", "EURJPY": "EURJPY=X",
    "GBPJPY": "GBPJPY=X", "EURGBP": "EURGBP=X", "AUDCAD": "AUDCAD=X",
    "USDCHF": "USDCHF=X", "NZDUSD": "NZDUSD=X", "AUDJPY": "AUDJPY=X",
    "CADJPY": "CADJPY=X", "CHFJPY": "CHFJPY=X", "NZDJPY": "NZDJPY=X",
    "EURAUD": "EURAUD=X", "EURCAD": "EURCAD=X", "EURCHF": "EURCHF=X",
    "GBPAUD": "GBPAUD=X", "GBPCAD": "GBPCAD=X", "GBPCHF": "GBPCHF=X",
    "AUDCHF": "AUDCHF=X", "CADCHF": "CADCHF=X", "AUDNZD": "AUDNZD=X",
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


def prefetch(interval, period, ttl):
    """يجلب بيانات كل الأزواج دفعة وحدة (أسرع بكثير من زوج زوج)."""
    now = time.time()
    tickers = []
    for n in REAL:
        t = SYMBOLS[n]
        c = _cache.get((t, interval, period))
        if (not c or now - c[0] >= ttl) and t not in tickers:
            tickers.append(t)
    if not tickers:
        return
    try:
        df = yf.download(tickers, interval=interval, period=period,
                         progress=False, auto_adjust=True,
                         group_by="ticker", threads=True)
        for t in tickers:
            sub = df[t].dropna()
            if len(sub):
                _cache[(t, interval, period)] = (now, sub)
    except Exception:
        pass  # لو فشل الجلب الجماعي، يجلب كل زوج لوحده عند الحاجة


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

    # ميزات التحليل النفسي وهيكل السوق
    df["rng"] = rng
    df["body"] = body
    df["uw"] = uw
    df["lw"] = lw
    df["avg_rng"] = rng.rolling(20).mean().shift(1)
    df["hh20"] = h.rolling(20).max().shift(1)
    df["ll20"] = l.rolling(20).min().shift(1)
    h10, l10 = h.rolling(10).max(), l.rolling(10).min()
    up = (h10 > h10.shift(10)) & (l10 > l10.shift(10))
    dn = (h10 < h10.shift(10)) & (l10 < l10.shift(10))
    df["struct"] = up.astype(int) - dn.astype(int)
    bullc, bearc = c > o, c < o
    df["up3"] = bullc & bullc.shift(1, fill_value=False) & bullc.shift(2, fill_value=False)
    df["dn3"] = bearc & bearc.shift(1, fill_value=False) & bearc.shift(2, fill_value=False)
    df["shrink"] = body < body.shift(1)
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


def find_zones(h1, d1, asof=None, pip=0.0001):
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
        # سقف لعرض المنطقة (بالنقاط) عشان تكون دقيقة وليست نطاق عريض
        half = min(half, _settings.get("zone_pips", 6) / 2 * pip)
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
    z = find_zones(*htf_frames(name), pip=pip_of(name))
    _zcache[name] = (now, z)
    return z


def all_zones(name, price, asof=None):
    h1, d1 = htf_frames(name)
    return find_zones(h1, d1, asof, pip_of(name)) + round_zones(price, name)


def zone_signal(r, htf, name, use_trend=True):
    """شمعة انعكاس عند منطقة، وبنفس اتجاه الترند إذا use_trend."""
    bull = r["hammer"] or r["bull_eng"]
    bear = r["shooting"] or r["bear_eng"]
    if not (bull or bear):
        return None, None
    trend = trend_of(r)
    prox = AT_ZONE_PIPS * pip_of(name)
    zmin = _settings.get("zone_min", STRONG)
    for z in htf + round_zones(r["Close"], name):
        if z["strength"] < zmin:
            continue  # نتجاهل المناطق الأضعف من الحد المطلوب
        if (bull and r["Low"] <= z["high"] and r["Close"] >= z["low"]
                and r["Close"] <= z["high"] + prox):
            if not use_trend or trend == "up":
                return "CALL", z
        if (bear and r["High"] >= z["low"] and r["Close"] <= z["high"]
                and r["Close"] >= z["low"] - prox):
            if not use_trend or trend == "down":
                return "PUT", z
    return None, None


def zone_text(z, price, name):
    c = (z["low"] + z["high"]) / 2
    if z["low"] <= price <= z["high"]:
        where = "السعر داخل المنطقة"
    else:
        d = (price - z["high"]) if price > z["high"] else (z["low"] - price)
        where = f"بعد {d / pip_of(name):.1f} نقطة عن الحافة"
    width = (z["high"] - z["low"]) / pip_of(name)
    return (f"{fmt(z['low'], name)} – {fmt(z['high'], name)} (عرض {width:.1f} نقطة) | "
            f"{z.get('label', z['kind'])} | قوة {z['strength']:.0f} | {where}")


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


def _analyze(name, ttl=120):
    """يرجع (إشارة أو None، النص، الشمعة)."""
    r = last_closed(prepare(name, ttl))
    htf = htf_zones(name)
    trend = trend_of(r)
    head = f"📌 {name} | السعر {fmt(r['Close'], name)} | الاتجاه {TREND_TXT[trend]}"
    s, z = zone_signal(r, htf, name, use_trend=True)
    tail = stale_note(r) + otc_note(name) + proof_note("trend")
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
                   f"مدة الصفقة: 5 دقائق{tail}"), r, z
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
    return None, f"{head}\nلا توجد صفقة: {why}{tail}", r, None


def analyze(name, ttl=120):
    s, txt, r, _ = _analyze(name, ttl)
    return s, txt, r


def current_signal(name):
    return analyze(name)[1]


def exposures(name, sig):
    """التعرض لكل عملة: CALL على EURUSD = شراء يورو وبيع دولار."""
    base, quote = name[:3], name[3:6]
    sgn = 1 if sig == "CALL" else -1
    return {(base, sgn), (quote, -sgn)}


def cluster_signals(items):
    """يجمّع الإشارات اللي تشترك في نفس التعرض لعملة (نفس الرهان تقريباً)."""
    parent = list(range(len(items)))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    owner = {}
    for i, it in enumerate(items):
        for e in exposures(it["name"], it["sig"]):
            if e in owner:
                parent[find(i)] = find(owner[e])
            else:
                owner[e] = i
    groups = {}
    for i, it in enumerate(items):
        groups.setdefault(find(i), []).append(it)
    return list(groups.values())


def group_message(g):
    best = max(g, key=lambda it: it["z"]["strength"])
    if len(g) == 1:
        return best["txt"]
    others = ", ".join(f"{it['name']} {it['sig']}" for it in g if it is not best)
    return (f"⚠️ {len(g)} إشارات مترابطة (نفس الرهان تقريباً، فهي صفقة وحدة وليست {len(g)})\n"
            f"أقواها منطقة:\n{best['txt']}\n"
            f"الباقي بنفس الاتجاه العام: {others}\n"
            "نصيحة: لا تدخل أكثر من صفقة وحدة من هذي المجموعة.")


def collect_signals(ttl=60):
    items = []
    for n in REAL:
        try:
            sg, txt, r, z = _analyze(n, ttl)
        except Exception:
            continue
        if sg:
            items.append({"name": n, "sig": sg, "txt": txt, "r": r, "z": z})
    return items


def scan_all():
    prefetch("5m", "30d", 60)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    items = collect_signals(ttl=120)
    if not items:
        return "🔍 لا توجد إشارات الآن على أي زوج. الشروط الثلاثة (ترند + منطقة + شمعة) لم تتحقق معاً."
    return "\n\n".join(group_message(g) for g in cluster_signals(items))


# ---------- دفتر صفقات Demo ----------
_journal = {}


def load_journal():
    try:
        with open(JOURNAL_FILE) as f:
            _journal.update(json.load(f))
    except Exception:
        pass


def save_journal():
    try:
        with open(JOURNAL_FILE, "w") as f:
            json.dump(_journal, f)
    except Exception:
        pass


def jget(chat_id):
    return _journal.setdefault(str(chat_id), {"trades": [], "payout": PAYOUT})


def journal_stats(chat_id):
    j = jget(chat_id)
    t = j["trades"]
    n = len(t)
    if n == 0:
        return ("📒 دفترك فاضي. بعد كل صفقة Demo اكتب /win أو /loss "
                "(واسم الزوج اختياري، مثل /win EURUSD).")
    w = sum(1 for x in t if x["r"] == "W")
    l = n - w
    pay = j.get("payout", PAYOUT)
    be = 1 / (1 + pay)
    lo, hi = wilson(w, n)
    if lo > be:
        verdict = "✅ فوق التعادل بثقة إحصائية"
    elif hi < be:
        verdict = "❌ تحت التعادل بثقة إحصائية"
    else:
        verdict = "⚪ غير حاسم: العينة صغيرة أو النتيجة قريبة من التعادل"
    target = min(0.95, be + 0.04)
    last = "".join("✅" if x["r"] == "W" else "❌" for x in t[-10:])
    return (f"📒 دفتر صفقاتك (Demo)\n"
            f"صفقات: {n} | فوز: {w} | خسارة: {l}\n"
            f"نسبتك: {w / n:.1%} | التعادل ({pay:.0%} عائد): {be:.1%}\n"
            f"مجال الثقة 95%: {lo:.1%} إلى {hi:.1%}\n"
            f"صافي بوحدات الرهان: {w * pay - l:+.1f}\n{verdict}\n"
            f"لتأكيد نسبة {target:.0%} تحتاج حوالي {trades_needed(target, be)} صفقة، وعندك {n}.\n"
            f"آخر {min(10, n)}: {last}")


# ---------- التحليل النفسي للشموع وهيكل السوق ----------
KIND_TXT = {
    "sweep": "فخ اختراق (سحب سيولة): السعر اخترق قمة/قاع ورجع، والمتداولين علقوا",
    "exhaust": "إنهاك الحركة: 3 شموع متتالية بزخم يضعف وفتيل رفض",
    "momentum": "زخم قوي بنفس اتجاه هيكل السوق",
}
STRUCT_TXT = {1: "هيكل صاعد (قمم وقيعان أعلى)", -1: "هيكل هابط (قمم وقيعان أدنى)",
              0: "سوق عرضي (بدون هيكل واضح)"}


def psy_signals(r):
    out = []
    rng = r["rng"]
    if rng <= 0 or r["avg_rng"] <= 0:
        return out
    big = rng >= r["avg_rng"]
    if big and r["High"] > r["hh20"] and r["Close"] < r["hh20"] and r["uw"] >= 0.5 * rng:
        out.append(("sweep", "PUT"))
    if big and r["Low"] < r["ll20"] and r["Close"] > r["ll20"] and r["lw"] >= 0.5 * rng:
        out.append(("sweep", "CALL"))
    if r["up3"] and r["shrink"] and r["uw"] >= 0.4 * rng:
        out.append(("exhaust", "PUT"))
    if r["dn3"] and r["shrink"] and r["lw"] >= 0.4 * rng:
        out.append(("exhaust", "CALL"))
    if r["body"] / rng >= 0.7 and rng >= 1.5 * r["avg_rng"]:
        cp = (r["Close"] - r["Low"]) / rng
        if cp >= 0.85 and r["struct"] == 1:
            out.append(("momentum", "CALL"))
        if cp <= 0.15 and r["struct"] == -1:
            out.append(("momentum", "PUT"))
    return out


def psy_sig(r, mode):
    for kind, d in psy_signals(r):
        if mode in ("psy", kind):
            return d, kind
    return None, None


def psy_read(name, ttl=120):
    """يرجع (إشارة أو None، النص)."""
    r = last_closed(prepare(name, ttl))
    rng = r["rng"]
    cp = (r["Close"] - r["Low"]) / rng if rng > 0 else 0.5
    ratio = r["body"] / rng if rng > 0 else 0
    bull = r["Close"] > r["Open"]
    if ratio <= 0.1:
        who = "تردد (دوجي): لا أحد يسيطر"
    elif bull:
        who = ("المشترون مسيطرون (إغلاق قرب القمة)" if cp >= 0.7
               else "صعود لكن البائعين ضغطوا من القمة")
    else:
        who = ("البائعون مسيطرون (إغلاق قرب القاع)" if cp <= 0.3
               else "هبوط لكن المشترين دعموا من القاع")
    wick = ""
    if rng > 0 and r["lw"] >= 0.5 * rng:
        wick = "\n• فتيل سفلي طويل: رُفضت الأسعار المنخفضة، المشترون دخلوا"
    elif rng > 0 and r["uw"] >= 0.5 * rng:
        wick = "\n• فتيل علوي طويل: رُفضت الأسعار المرتفعة، البائعون دخلوا"
    k = rng / r["avg_rng"] if r["avg_rng"] > 0 else 1
    size = ("حركة قوية (حماس أو ذعر)" if k >= 1.5
            else "هدوء وانتظار" if k <= 0.6 else "حركة عادية")
    head = (f"🧠 {name} | السعر {fmt(r['Close'], name)}\n"
            f"• الشمعة: {who}{wick}\n"
            f"• الحجم: {size} ({k:.1f}× المعتاد)\n"
            f"• السوق: {STRUCT_TXT[int(r['struct'])]}")
    sigs = psy_signals(r)
    tail = stale_note(r) + otc_note(name) + proof_note("psy")
    if not sigs:
        return None, head + "\n\nلا توجد إشارة نفسية الآن." + tail
    kind, d = sigs[0]
    word = "صاعدة 🟢" if d == "CALL" else "هابطة 🔴"
    return d, (head + f"\n\n🔔 التوقع: الشمعة القادمة {word} ({d})\n"
               f"السبب: {KIND_TXT[kind]}\nمدة الصفقة: 5 دقائق" + tail)


def psy_scan():
    prefetch("5m", "30d", 60)
    found = []
    for n in REAL:
        try:
            d, txt = psy_read(n, ttl=60)
        except Exception:
            continue
        if d:
            found.append(txt)
    return "\n\n".join(found) if found else "🔍 لا توجد إشارات نفسية الآن على أي زوج."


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


# ---------- بوابة التحقق: لا تنبيه إلا من استراتيجية اجتازت الفحص ----------
VALIDATE_MODES = ["trend", "zones", "sd", "sdt", "psy", "sweep", "exhaust", "momentum"]
_validation = {"ts": 0, "results": {}, "running": False, "notified": None}
MIN_TRADES = 300
GATE_Z = 2.58  # ثقة 99% لأننا نختبر عدة استراتيجيات


def validate_all():
    if _validation["running"]:
        return
    _validation["running"] = True
    try:
        prefetch("5m", "30d", 60)
        prefetch("1h", "180d", 600)
        prefetch("1d", "2y", 3600)
        res = {}
        for mode in VALIDATE_MODES:
            W = L = 0
            for n in REAL:
                try:
                    w, l, _, _ = run_backtest(n, mode, 1)
                except Exception:
                    continue
                W += w
                L += l
            N = W + L
            if N:
                lo, _hi = wilson(W, N, GATE_Z)
                res[mode] = {"n": N, "w": W, "rate": W / N, "lo": lo,
                             "ok": N >= MIN_TRADES and lo > BREAKEVEN}
            else:
                res[mode] = {"n": 0, "w": 0, "rate": 0.0, "lo": 0.0, "ok": False}
        _validation["results"] = res
        _validation["ts"] = time.time()
    finally:
        _validation["running"] = False


def validation_summary():
    res = _validation["results"]
    if not res:
        return "⏳ الفحص لسه ما انتهى."
    lines = ["📋 فحص الاستراتيجيات",
             f"(كل الأزواج، آخر 30 يوم، 5 دقائق، ثقة 99%)\nالتعادل: {BREAKEVEN:.1%}\n"]
    for m in VALIDATE_MODES:
        r = res[m]
        icon = "✅" if r["ok"] else "❌"
        lines.append(f"{icon} {LABELS[m]}: {r['rate']:.1%} من {r['n']} صفقة "
                     f"(الحد الأدنى {r['lo']:.1%})")
    ok = [LABELS[m] for m in VALIDATE_MODES if res[m]["ok"]]
    if ok:
        lines.append("\nاجتازت الفحص: " + "، ".join(ok) +
                     "\n⚠️ الفحص على نفس البيانات اللي اخترنا منها، فجرّبها Demo أولاً.")
    else:
        lines.append("\nلا توجد استراتيجية اجتازت الفحص: كلها إما تحت التعادل أو "
                     "ما تثبت ميزة بثقة. لا توجد إشارة نقدر نسميها حقيقية.")
    if _settings.get("gate", True) and not res["trend"]["ok"]:
        lines.append("🔕 لذلك أوقفت التنبيهات التلقائية. (/gate off لتجاهل الفحص)")
    return "\n".join(lines)


def notify_validation():
    res = _validation["results"]
    ok = sorted(m for m, r in res.items() if r["ok"])
    if _validation.get("notified") != ok:
        _validation["notified"] = ok
        for cid in list(_subs):
            try:
                send(cid, validation_summary())
            except Exception:
                pass


def run_validation_async(chat_id=None):
    def job():
        validate_all()
        if chat_id:
            send(chat_id, validation_summary())
    threading.Thread(target=job, daemon=True).start()


def validation_loop():
    time.sleep(20)
    while True:
        try:
            validate_all()
            notify_validation()
        except Exception:
            pass
        time.sleep(86400)


def allowed_sources():
    if not _settings.get("gate", True):
        return {"trend"}
    res = _validation["results"]

    def ok(m):
        return bool(res.get(m) and res[m]["ok"])
    src = set()
    if ok("trend"):
        src.add("trend")
    if ok("sd"):
        src.add("sd")
    elif ok("sdt"):
        src.add("sdt")
    return src


def collect_sd_items(ttl, need_trend):
    items = []
    for n in REAL:
        try:
            d, txt, r, z = _sd_full(n, ttl)
        except Exception:
            continue
        if not d:
            continue
        if need_trend and not ((d == "CALL" and r["struct"] == 1) or
                               (d == "PUT" and r["struct"] == -1)):
            continue
        items.append({"name": n, "sig": d, "txt": txt, "r": r, "z": z})
    return items


_settings = {"cooldown": 30, "gate": True}  # دقائق بين تنبيهات نفس الزوج/نفس العملة
_cool = {}


def proof_note(mode):
    r = _validation["results"].get(mode)
    if r and r["ok"]:
        return ""
    return "\n⚠️ هذي الاستراتيجية غير مثبتة إحصائياً (/validate)"


def load_cool():
    """يسترجع فواصل التنبيه بعد إعادة التشغيل (حتى ما يتكرر تنبيه بالغلط)."""
    try:
        with open(COOL_FILE) as f:
            now = time.time()
            for k, v in json.load(f).items():
                if v > now:
                    p = k.split("|")
                    _cool[(p[0], p[1]) if p[0] == "pair" else (p[0], p[1], int(p[2]))] = v
    except Exception:
        pass


def save_cool():
    try:
        with open(COOL_FILE, "w") as f:
            json.dump({"|".join(map(str, k)): v for k, v in _cool.items()}, f)
    except Exception:
        pass


def load_settings():
    try:
        with open(SETTINGS_FILE) as f:
            _settings.update(json.load(f))
    except Exception:
        pass


def save_settings():
    try:
        with open(SETTINGS_FILE, "w") as f:
            json.dump(_settings, f)
    except Exception:
        pass


def cool_keys(it):
    keys = [("pair", it["name"])]
    keys += [("exp", c, sg) for c, sg in exposures(it["name"], it["sig"])]
    return keys


def cooled(it, now):
    return any(_cool.get(k, 0) > now for k in cool_keys(it))


def arm(it, now):
    for k in cool_keys(it):
        _cool[k] = now + _settings["cooldown"] * 60


def alert_pass(seen):
    src = allowed_sources()
    if not src:
        return
    prefetch("5m", "30d", 60)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    raw = []
    if "trend" in src:
        raw += collect_signals(ttl=60)
    if "sd" in src:
        raw += collect_sd_items(60, False)
    if "sdt" in src:
        raw += collect_sd_items(60, True)
    items = []
    for it in raw:
        r = it["r"]
        close = r["ts"] + pd.Timedelta(minutes=5)
        lag = (pd.Timestamp.now(tz="UTC") - close).total_seconds()
        key = (it["name"], r["ts"])
        if key in seen or lag > 240:
            continue
        seen.add(key)
        it["lag"] = lag
        items.append(it)
    now = time.time()
    items = [it for it in items if not cooled(it, now)]
    for g in cluster_signals(items):
        for it in g:
            arm(it, now)
        best = max(g, key=lambda it: it["z"]["strength"])
        msg = ("🚨 تنبيه\n" + group_message(g) +
               f"\n⏱ مرّ {best['lag']:.0f} ثانية على بداية الشمعة الجديدة")
        for cid in list(_subs):
            try:
                send(cid, msg)
            except Exception:
                pass
    if items:
        save_cool()
    if len(seen) > 500:
        seen.clear()


def alert_loop():
    seen = set()
    try:
        prefetch("1h", "180d", 600)
        prefetch("1d", "2y", 3600)
    except Exception:
        pass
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


# ---------- مناطق العرض والطلب (Supply & Demand) ----------
def pattern_up(r):
    return bool(r["hammer"] or r["bull_eng"] or
                (r["Close"] > r["Open"] and r["rng"] > 0 and r["lw"] >= 0.35 * r["rng"]))


def pattern_dn(r):
    return bool(r["shooting"] or r["bear_eng"] or
                (r["Close"] < r["Open"] and r["rng"] > 0 and r["uw"] >= 0.35 * r["rng"]))


def sd_run(recs, prox=0.0, max_age=300):
    """
    يمرّ على الشموع بالترتيب (بدون نظر للمستقبل):
    - منطقة طلب/عرض = شموع هادئة (قاعدة) تبعها اندفاع قوي خرج منها.
    - المنطقة 'طازجة' حتى أول لمسة. عند اللمسة مع شمعة رفض تُعطى إشارة.
    يرجع (الإشارات حسب رقم الشمعة، المناطق الطازجة المتبقية).
    """
    zones, sigs = [], {}
    for i, r in enumerate(recs):
        keep = []
        for z in zones:
            if i - z["i"] > max_age:
                continue
            if z["kind"] == "demand":
                if r["Low"] <= z["high"]:
                    if (z["low"] < r["Close"] <= z["high"] + prox
                            and pattern_up(r) and i not in sigs):
                        sigs[i] = ("CALL", z)
                    continue
            else:
                if r["High"] >= z["low"]:
                    if (z["low"] - prox <= r["Close"] < z["high"]
                            and pattern_dn(r) and i not in sigs):
                        sigs[i] = ("PUT", z)
                    continue
            keep.append(z)
        zones = keep
        avg, rng = r["avg_rng"], r["rng"]
        if i >= 3 and avg > 0 and rng > 0 and r["body"] >= 1.8 * avg and r["body"] / rng >= 0.6:
            base = []
            for j in range(i - 1, max(i - 4, -1), -1):
                b = recs[j]
                if b["rng"] <= avg:
                    base.append(b)
                else:
                    break
            if base:
                zl = min(b["Low"] for b in base)
                zh = max(b["High"] for b in base)
                if zh - zl <= 1.5 * avg:
                    st = r["body"] / avg
                    if r["Close"] > r["Open"] and r["Close"] > zh:
                        zones.append({"kind": "demand", "label": "منطقة طلب",
                                      "low": zl, "high": zh, "i": i, "strength": st})
                    elif r["Close"] < r["Open"] and r["Close"] < zl:
                        zones.append({"kind": "supply", "label": "منطقة عرض",
                                      "low": zl, "high": zh, "i": i, "strength": st})
    return sigs, zones


def _sd_full(name, ttl=120):
    """يرجع (إشارة أو None، النص)."""
    recs = prepare(name, ttl)
    r = last_closed(recs)
    idx = next(k for k in range(len(recs) - 1, -1, -1) if recs[k] is r)
    sigs, zones = sd_run(recs[:idx + 1], AT_ZONE_PIPS * pip_of(name))
    price = r["Close"]
    rng = r["rng"]
    cp = (r["Close"] - r["Low"]) / rng if rng > 0 else 0.5
    ratio = r["body"] / rng if rng > 0 else 0
    if ratio <= 0.1:
        who = "تردد (دوجي)"
    elif r["Close"] > r["Open"]:
        who = "المشترون مسيطرون" if cp >= 0.7 else "صعود مع ضغط بيع من القمة"
    else:
        who = "البائعون مسيطرون" if cp <= 0.3 else "هبوط مع دعم شراء من القاع"
    dem = sorted([z for z in zones if z["kind"] == "demand" and z["high"] < price],
                 key=lambda z: -z["high"])[:2]
    sup = sorted([z for z in zones if z["kind"] == "supply" and z["low"] > price],
                 key=lambda z: z["low"])[:2]
    lines = [f"🏦 {name} | السعر {fmt(price, name)}",
             f"• الشمعة: {who}",
             f"• السوق: {STRUCT_TXT[int(r['struct'])]}"]
    for z in reversed(sup):
        lines.append("🔴 عرض (مقاومة): " + zone_text(z, price, name))
    for z in dem:
        lines.append("🟢 طلب (دعم): " + zone_text(z, price, name))
    if not dem and not sup:
        lines.append("• لا توجد مناطق عرض/طلب طازجة قريبة")
    tail = stale_note(r) + otc_note(name) + proof_note("sd")
    if idx in sigs:
        d, z = sigs[idx]
        word = "صاعدة 🟢" if d == "CALL" else "هابطة 🔴"
        why = ("ارتداد من منطقة طلب قوية مع شمعة رفض (المشترون دخلوا)" if d == "CALL"
               else "ارتداد من منطقة عرض قوية مع شمعة رفض (البائعون دخلوا)")
        lines.append(f"\n🔔 التوقع: الشمعة القادمة {word} ({d})\n"
                     f"السبب: {why}\nالمنطقة: {zone_text(z, price, name)}\n"
                     "مدة الصفقة: 5 دقائق")
        return d, "\n".join(lines) + tail, r, z
    lines.append("\nلا توجد إشارة (لا لمسة منطقة مع شمعة رفض).")
    return None, "\n".join(lines) + tail, r, None


def sd_read(name, ttl=120):
    d, txt, _, _ = _sd_full(name, ttl)
    return d, txt


def sd_scan():
    prefetch("5m", "30d", 60)
    found = []
    for n in REAL:
        try:
            d, txt = sd_read(n, ttl=60)
        except Exception:
            continue
        if d:
            found.append(txt)
    return "\n\n".join(found) if found else "🔍 لا توجد إشارات عرض/طلب الآن على أي زوج."


LABELS = {
    "trend": "ترند + منطقة + شمعة",
    "zones": "منطقة + شمعة (بدون ترند)",
    "sweep": "فخ الاختراق (سحب سيولة)",
    "exhaust": "إنهاك الحركة",
    "momentum": "زخم مع هيكل السوق",
    "psy": "التحليل النفسي (الثلاثة معاً)",
    "sd": "عرض وطلب طازجة + شمعة رفض",
    "sdt": "عرض وطلب طازجة + شمعة رفض + مع هيكل السوق",
}
PSY_MODES = ["sweep", "exhaust", "momentum", "psy", "sd", "sdt"]


_zday = {}


def run_backtest(name, mode, expiry):
    recs = prepare(name)
    closes = [x["Close"] for x in recs]
    if mode in ("sd", "sdt"):
        sigs, _ = sd_run(recs, AT_ZONE_PIPS * pip_of(name))
        wins = losses = sw = sl = 0
        for i, (sig, z) in sigs.items():
            if i >= len(recs) - expiry:
                continue
            st = recs[i]["struct"]
            if mode == "sdt" and not ((sig == "CALL" and st == 1) or (sig == "PUT" and st == -1)):
                continue
            up = closes[i + expiry] > closes[i]
            win = (sig == "CALL" and up) or (sig == "PUT" and not up)
            if win:
                wins += 1
            else:
                losses += 1
            if z["strength"] >= 3:
                if win:
                    sw += 1
                else:
                    sl += 1
        return wins, losses, sw, sl
    zone_mode = mode in ("trend", "zones")
    if zone_mode:
        h1, d1 = htf_frames(name)
        zcache = _zday.setdefault(name, {})
    wins = losses = sw = sl = 0
    for i in range(len(recs) - expiry):
        r = recs[i]
        strong = False
        if zone_mode:
            day = r["ts"].normalize()
            if day not in zcache:
                zcache[day] = find_zones(h1, d1, asof=day, pip=pip_of(name))
            sig, z = zone_signal(r, zcache[day], name, use_trend=(mode == "trend"))
            strong = bool(z) and z["strength"] >= STRONG
        else:
            sig, _ = psy_sig(r, mode)
        if not sig:
            continue
        up = closes[i + expiry] > closes[i]
        win = (sig == "CALL" and up) or (sig == "PUT" and not up)
        if win:
            wins += 1
        else:
            losses += 1
        if strong:
            if win:
                sw += 1
            else:
                sl += 1
    return wins, losses, sw, sl


def format_result(title, mode, expiry, wins, losses, sw=0, sl=0, extra=""):
    n = wins + losses
    if n == 0:
        return f"{title} ({mode}): لا توجد صفقات كافية للاختبار"
    rate = wins / n
    profit = wins * PAYOUT - losses
    lo, hi = wilson(wins, n)
    if lo > BREAKEVEN:
        verdict = "✅ فوق التعادل بثقة إحصائية (لكن جرّب Demo أولاً)"
    elif hi < BREAKEVEN:
        verdict = "❌ خاسرة بثقة إحصائية"
    else:
        verdict = "⚪ غير حاسم: العينة صغيرة أو النتيجة قريبة من التعادل"
    strong_line = ""
    if sw + sl > 0:
        strong_line = (f"المناطق القوية فقط: {sw + sl} صفقة | "
                       f"نسبة {sw / (sw + sl):.1%}\n")
    return (f"📊 {title} | {LABELS[mode]}\n"
            f"مدة الصفقة: {expiry * 5} د (آخر 30 يوم)\n"
            f"{extra}"
            f"صفقات: {n} | فوز: {wins} | خسارة: {losses}\n"
            f"نسبة النجاح: {rate:.1%} (التعادل {BREAKEVEN:.1%})\n"
            f"مجال الثقة 95%: {lo:.1%} إلى {hi:.1%}\n"
            f"{strong_line}"
            f"صافي بوحدات الرهان: {profit:+.1f}\n{verdict}\n"
            f"لتأكيد نسبة 58% تحتاج حوالي {trades_needed(0.58)} صفقة، وعندك {n}.\n"
            "تنبيه: النتائج السابقة لا تضمن المستقبل.")


def backtest(name, mode="trend", expiry=1):
    w, l, sw, sl = run_backtest(name, mode, expiry)
    return format_result(f"اختبار {name}", mode, expiry, w, l, sw, sl) + otc_note(name)


def backtest_all(mode="psy", expiry=1):
    """يجمع نتائج كل الأزواج الحقيقية (عينة أكبر = ثقة أعلى)."""
    prefetch("5m", "30d", 60)
    W = L = ok = above = 0
    for n in REAL:
        try:
            w, l, _, _ = run_backtest(n, mode, expiry)
        except Exception:
            continue
        if w + l == 0:
            continue
        ok += 1
        W += w
        L += l
        if w / (w + l) > BREAKEVEN:
            above += 1
    extra = f"الأزواج المختبرة: {ok} | فوق التعادل: {above}\n"
    return format_result("اختبار كل الأزواج", mode, expiry, W, L, 0, 0, extra)


# ---------- تيليجرام ----------
MODES = ["trend", "zones", "sweep", "exhaust", "momentum", "psy", "sd", "sdt"]


def chunks(text, limit=3900):
    out, cur = [], ""
    for part in text.split("\n\n"):
        if cur and len(cur) + len(part) + 2 > limit:
            out.append(cur)
            cur = part
        else:
            cur = part if not cur else cur + "\n\n" + part
    out.append(cur)
    return out


def send(chat_id, text):
    for piece in chunks(text):
        requests.post(f"{API}/sendMessage",
                      json={"chat_id": chat_id, "text": piece}, timeout=20)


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
                      "/validate  فحص كل الاستراتيجيات (التنبيهات لا تصل إلا لمن اجتاز)\n"
                      "/gate on|off  بوابة الفحص\n"
                      "/zonestrength 5  أدنى قوة للمنطقة حتى تُعطي إشارة\n"
                      "/zonewidth 6  أقصى عرض للمنطقة بالنقاط\n"
                      "/cooldown 30  الفاصل بين التنبيهات المتشابهة (دقائق)\n"
                      "/win أو /loss  سجّل نتيجة صفقة Demo (واسم الزوج اختياري)\n"
                      "/stats  نسبتك الحقيقية ومجال الثقة\n"
                      "/payout 85  عائد المنصة (يتغير حسب الزوج)\n"
                      "/undo  حذف آخر صفقة\n"
                      "/sd EURUSD  مناطق العرض والطلب + الشموع + النفسية\n"
                      "/sdscan  الأزواج اللي فيها إشارة عرض/طلب\n"
                      "/psy EURUSD  تحليل الشموع والنفسية وهيكل السوق\n"
                      "/psyscan  الأزواج اللي فيها إشارة نفسية\n"
                      "/btall sd 1  اختبار كل الأزواج (sd/sdt/psy/sweep/exhaust/momentum)\n"
                      "/read EURUSD  قراءة السوق والشموع\n"
                      "/zones EURUSD  الدعم والمقاومة والأرقام القوية\n"
                      "/backtest EURUSD trend 1  اختبار الاستراتيجية\n"
                      "(trend = مع الترند، zones = بدون فلتر الترند)\n"
                      "الرقم الأخير = عدد الشموع: 1=5د، 2=10د، 3=15د\n\n"
                      "الأزواج: " + ", ".join(REAL) +
                      "\nOTC (اكتب مثل EURUSD_OTC): " + ", ".join(b + "_OTC" for b in OTC_BASES))
    elif cmd == "/signal" and arg in SYMBOLS:
        send(chat_id, current_signal(arg))
    elif cmd == "/sd" and arg in SYMBOLS:
        send(chat_id, sd_read(arg)[1])
    elif cmd == "/sdscan":
        send(chat_id, sd_scan())
    elif cmd == "/psy" and arg in SYMBOLS:
        send(chat_id, psy_read(arg)[1])
    elif cmd == "/psyscan":
        send(chat_id, psy_scan())
    elif cmd == "/btall":
        m = parts[1].lower() if len(parts) > 1 else "psy"
        e = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
        if m in PSY_MODES:
            send(chat_id, backtest_all(m, max(1, min(e, 6))))
        else:
            send(chat_id, "الأوضاع: " + ", ".join(PSY_MODES))
    elif cmd in ("/win", "/loss"):
        pair = parts[1].upper()[:14] if len(parts) > 1 else ""
        j = jget(chat_id)
        j["trades"].append({"ts": pd.Timestamp.now(tz="UTC").isoformat(),
                            "r": "W" if cmd == "/win" else "L", "pair": pair})
        save_journal()
        n = len(j["trades"])
        w = sum(1 for x in j["trades"] if x["r"] == "W")
        send(chat_id, ("✅ فوز" if cmd == "/win" else "❌ خسارة") +
             f" سُجّلت. صفقاتك: {n} | نسبتك: {w / n:.0%}\n(اكتب /stats للتفاصيل)")
    elif cmd == "/stats":
        send(chat_id, journal_stats(chat_id))
    elif cmd == "/undo":
        j = jget(chat_id)
        if j["trades"]:
            j["trades"].pop()
            save_journal()
            send(chat_id, f"↩️ حُذفت آخر صفقة. المتبقي: {len(j['trades'])}")
        else:
            send(chat_id, "الدفتر فاضي.")
    elif cmd == "/reset":
        if len(parts) > 1 and parts[1].lower() == "yes":
            jget(chat_id)["trades"] = []
            save_journal()
            send(chat_id, "🗑 تم مسح الدفتر.")
        else:
            send(chat_id, "لمسح كل صفقاتك اكتب: /reset yes")
    elif cmd == "/payout":
        try:
            v = float(parts[1])
        except Exception:
            v = None
        if v is None or not 30 <= v <= 100:
            send(chat_id, "اكتب عائد المنصة بالمئة، مثل: /payout 85 (أو 38 لو كان عائد الزوج 38%)")
        else:
            jget(chat_id)["payout"] = v / 100
            save_journal()
            send(chat_id, f"تم. العائد {v:.0f}% ← نقطة التعادل {1 / (1 + v / 100):.1%}")
    elif cmd == "/validate":
        if _validation["running"]:
            send(chat_id, "⏳ الفحص شغّال الحين، يأخذ بضع دقائق. أرسل /validate بعد شوي.")
        elif (len(parts) > 1 and parts[1].lower() == "run") or not _validation["results"]:
            send(chat_id, "⏳ بدأ الفحص (كل الاستراتيجيات × كل الأزواج). "
                          "أرسل لك النتيجة أول ما يخلص.")
            run_validation_async(chat_id)
        else:
            send(chat_id, validation_summary() + "\n\nلإعادة الفحص: /validate run")
    elif cmd == "/gate":
        a = parts[1].lower() if len(parts) > 1 else "status"
        if a in ("on", "off"):
            _settings["gate"] = a == "on"
            save_settings()
        send(chat_id, "البوابة: " + ("شغّالة ✅ (تنبيهات فقط من استراتيجية اجتازت الفحص)"
                                     if _settings.get("gate", True)
                                     else "مطفأة ⚠️ (تنبيهات trend بدون فحص)"))
    elif cmd == "/zonestrength":
        if len(parts) > 1 and parts[1].isdigit() and 3 <= int(parts[1]) <= 40:
            _settings["zone_min"] = int(parts[1])
            save_settings()
            send(chat_id, f"✅ الإشارات الحين فقط عند مناطق قوتها {parts[1]} فأكثر.\n"
                          "⚠️ هذا يغيّر الإشارات، فأعد الفحص: /validate run")
        else:
            send(chat_id, f"الحد الأدنى لقوة المنطقة حالياً: {_settings.get('zone_min', STRONG)}\n"
                          "القوة = عدد مرات ارتداد السعر من المنطقة (قمة/قاع الساعة = 1، "
                          "قمة/قاع اليوم = 2)، والرقم الرئيسي (00) = 5 والنصفي (50) = 3.\n"
                          "غيّره بـ /zonestrength 10 (من 3 إلى 40). الأعلى = مناطق أقوى وإشارات أقل.")
    elif cmd == "/zonewidth":
        if len(parts) > 1 and parts[1].isdigit() and 2 <= int(parts[1]) <= 20:
            _settings["zone_pips"] = int(parts[1])
            save_settings()
            _zcache.clear()
            send(chat_id, f"✅ أقصى عرض للمنطقة: {parts[1]} نقاط.\n"
                          "⚠️ هذا يغيّر الإشارات، فأعد الفحص: /validate run")
        else:
            send(chat_id, f"أقصى عرض للمنطقة حالياً: {_settings.get('zone_pips', 6)} نقاط.\n"
                          "غيّره بـ /zonewidth 4 (من 2 إلى 20). الأضيق = إشارات أقل وأدق دخولاً.")
    elif cmd == "/cooldown":
        if len(parts) > 1 and parts[1].isdigit() and 0 <= int(parts[1]) <= 240:
            _settings["cooldown"] = int(parts[1])
            save_settings()
            send(chat_id, f"✅ الفاصل بين التنبيهات: {parts[1]} دقيقة.\n"
                          "بعد تنبيه على زوج (أو على نفس العملة بنفس الاتجاه) "
                          "ما يجيك تنبيه ثاني عليه قبل ما تمر هذي المدة.")
        else:
            send(chat_id, f"الفاصل الحالي: {_settings['cooldown']} دقيقة.\n"
                          "غيّره بـ /cooldown 60 (من 0 إلى 240 دقيقة).")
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
    load_journal()
    load_settings()
    load_cool()
    threading.Thread(target=validation_loop, daemon=True).start()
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
