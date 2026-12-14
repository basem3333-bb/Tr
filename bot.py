"""
OTC M1 analysis bot (informational only, not a guarantee).
Install: pip install pandas numpy requests
Test link:    python otc_bot.py test
Test telegram: python otc_bot.py tgtest
Run live:     python otc_bot.py
Run backtest: python otc_bot.py backtest candles.csv
All pairs:    python otc_bot.py backtest-all ./candles_folder
"""
import os, sys, time, threading, json
import numpy as np
import pandas as pd
import requests

# ---------------- CONFIG ----------------
# كل الأزواج اللي تبي البوت يراقبها (الأسماء حسب OTCharts)
OTC_LIST = [
    "EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC", "AUDUSD_OTC", "USDCAD_OTC",
    "USDCHF_OTC", "NZDUSD_OTC", "EURGBP_OTC", "EURJPY_OTC", "GBPJPY_OTC",
    "AUDJPY_OTC", "CADJPY_OTC", "CHFJPY_OTC", "EURCAD_OTC", "EURCHF_OTC",
    "AUDCAD_OTC", "AUDCHF_OTC", "CADCHF_OTC", "NZDJPY_OTC", "GBPAUD_OTC",
]
FOREX_LIST = [s.replace("_OTC", "") for s in OTC_LIST]       # السوق الحقيقي (كتاب forex عند OTCharts)
MARKETS = os.getenv("MARKETS", "otc,forex").lower()          # otc / forex / otc,forex

def _build_symbols():
    out = []
    for o, f in zip(OTC_LIST, FOREX_LIST):                   # نخلطهم عشان لو قصّينا القائمة يبقى الاثنين
        if "otc" in MARKETS: out.append(o)
        if "forex" in MARKETS: out.append(f)
    return out

SYMBOLS = _build_symbols()
MAX_ALERTS_PER_MIN = 3   # أقوى 3 فرص فقط كل دقيقة
def env_first(*names, prefix=None):
    """أول متغير بيئة موجود من الأسماء، وإلا أول واحد يبدأ بالبادئة."""
    for n in names:
        if os.getenv(n): return os.getenv(n)
    if prefix:
        for k, v in os.environ.items():
            if k.startswith(prefix) and v: return v
    return ""

# يقبل أسماء المتغيرات اللي عندك في Railway: BOT_TOKEN / ALERT_CH... / OTCHARTS...
TG_TOKEN = env_first("TG_TOKEN", "BOT_TOKEN", "TELEGRAM_BOT_TOKEN")
TG_CHAT_ID = env_first("TG_CHAT_ID", "ALERT_CHAT_ID", "CHAT_ID", prefix="ALERT_CH")
OTC_API_KEY = env_first("OTC_API_KEY", "OTCHARTS_API_KEY", "OTCHARTS_KEY", prefix="OTCHARTS")
OTC_BASE_URL = env_first("OTC_BASE_URL", "OTCHARTS_BASE_URL", "OTCHARTS_URL")  # رابط الـ API من توثيق OTCharts
EXPIRY_MIN = int(os.getenv("EXPIRY_MIN", "3"))
PAYOUT = 0.85
ZONE_MODE = os.getenv("ZONE_MODE", "sd").lower()     # sd = عرض وطلب (قاعدة + اندفاع) | sr = دعم ومقاومة (قمم/قيعان بلمسات)
SD_IMPULSE = float(os.getenv("SD_IMPULSE", "1.2"))   # شمعة الاندفاع: جسمها >= هالمضاعف من متوسط حجم الشموع
MAX_TESTS = int(os.getenv("MAX_TESTS", "1"))         # أقصى عدد مرات رجع السعر للمنطقة قبل الإشارة (0 = طازجة فقط)
_SD = ZONE_MODE == "sd"
MAX_DIST_PIPS = float(os.getenv("MAX_DIST_PIPS", "1.0" if _SD else "0.2"))   # أقصى بعد بالنقاط بين إغلاق آخر شمعة (= فتح الشمعة الجديدة) وحافة المنطقة
MIN_TOUCHES = int(os.getenv("MIN_TOUCHES", "2"))     # أقل عدد لمسات للمنطقة (لمستين تكفي)
ANALYSIS_TF_MIN = 5   # فريم التحليل ثابت: M5 فقط (شمعة اللمس والدخول)
ALL_TF = {"5min": (300, 400), "15min": (900, 400), "1h": (3600, 300)}   # (tf بالثواني, عدد الشموع)
ZONE_TFS = ("5min",)   # المناطق من M5 فقط
ZONE_COOLDOWN_MIN = int(os.getenv("ZONE_COOLDOWN_MIN", "120"))  # نفس المنطقة ما تتنبّه مرتين خلال هالمدة
MAX_ZONE_WIDTH_PIPS = float(os.getenv("MAX_ZONE_WIDTH_PIPS", "6" if _SD else "1"))   # منطقة أعرض من كذا = مو دقيقة، تتجاهل
CONFIRM_BODY = float(os.getenv("CONFIRM_BODY", "0.5" if _SD else "0.6"))   # شمعة التأكيد القوية: جسمها >= هالنسبة من مداها
TOUCH_LOOKBACK = 3       # نتأكد إن المنطقة ما انكسرت خلال آخر كم شمعة
MAX_DATA_LAG_SEC = 20  # تجاهل الإشارة إذا البيانات متأخرة
OTC_VENUE = os.getenv("OTC_VENUE", "otc")   # otc = Pocket Option ، quotex ، iq ...
DATA_MODE = "rest" if OTC_BASE_URL else ("otcharts" if OTC_API_KEY else None)
if OTC_API_KEY and not os.getenv("OTCHARTS_API_KEY"):
    os.environ["OTCHARTS_API_KEY"] = OTC_API_KEY      # مكتبة otcharts تقرأ هذا الاسم
# وقت كتاب otc عند OTCharts = UTC+2 حسب توثيقهم (تقدر تغيّره بـ TIME_OFFSET_HOURS)
TIME_OFFSET_HOURS = float(os.getenv("TIME_OFFSET_HOURS", "2" if DATA_MODE == "otcharts" and OTC_VENUE == "otc" else "0"))


def dec(sym: str) -> int:
    return 3 if "JPY" in sym else 5


def pip_size(sym: str) -> float:
    return 0.01 if "JPY" in sym else 0.0001


# ------------- 1) DATA (عدّل هذا الجزء) -------------
def parse_candles(raw) -> pd.DataFrame:
    """يقبل أغلب أشكال الرد: قائمة قواميس، قائمة قوائم، أو مغلّف داخل data/candles/result."""
    if isinstance(raw, dict):
        for k in ("data", "candles", "result", "items", "history", "values"):
            if k in raw:
                raw = raw[k]; break
    if not raw:
        raise ValueError("رد فاضي من الـ API")
    if isinstance(raw[0], (list, tuple)):
        df = pd.DataFrame(raw).iloc[:, :5]
        df.columns = ["time", "open", "high", "low", "close"]
    else:
        df = pd.DataFrame(raw)
        df.columns = [str(c).lower() for c in df.columns]
        names = {"t": "time", "timestamp": "time", "datetime": "time", "date": "time", "ts": "time",
                 "o": "open", "h": "high", "l": "low", "c": "close",
                 "max": "high", "min": "low"}
        df = df.rename(columns=names)
    if pd.api.types.is_numeric_dtype(df["time"]):
        unit = "ms" if df["time"].iloc[-1] > 1e12 else "s"
        df["time"] = pd.to_datetime(df["time"], unit=unit, utc=True)
    else:
        df["time"] = pd.to_datetime(df["time"], utc=True)
    for c in ("open", "high", "low", "close"):
        df[c] = df[c].astype(float)
    return df[["time", "open", "high", "low", "close"]].sort_values("time").reset_index(drop=True)


def normalize_time(df, now=None, offset=None):
    """يصحح إزاحة المنطقة الزمنية: يدوي (TIME_OFFSET_HOURS) أو تلقائي إذا آخر شمعة بالمستقبل."""
    now = now or pd.Timestamp.now(tz="UTC")
    off = TIME_OFFSET_HOURS if offset is None else offset
    if off:
        df["time"] = df["time"] - pd.Timedelta(hours=off)
    ahead = (df["time"].iloc[-1] - now).total_seconds()
    if ahead > 120:                                   # شمعة بالمستقبل = وقت مزاح
        shift = round(ahead / 900) * 900              # الإزاحات مضاعفات ربع ساعة
        df["time"] = df["time"] - pd.Timedelta(seconds=shift)
        if not getattr(normalize_time, "warned", False):
            print(f"⚠️ وقت المزوّد متقدم {shift / 3600:.2f} ساعة، صححته تلقائياً "
                  f"(ثبّت TIME_OFFSET_HOURS={shift / 3600:g} لو تبي)")
            normalize_time.warned = True
    return df


def data_lag(df, now=None):
    """تأخر البيانات بالثواني. الشمعة الجارية تعطي قيمة بين -60 و0 (طبيعي)."""
    now = now or pd.Timestamp.now(tz="UTC")
    return (now - df["time"].iloc[-1]).total_seconds() - 60


def lag_ok(lag):
    return -65 <= lag <= MAX_DATA_LAG_SEC          # أقل من -65 = وقت غلط، أكثر من الحد = متأخر


def fetch_candles(symbol: str, count: int = 3200) -> pd.DataFrame:
    """
    عدّل الرابط والمعاملات والهيدر حسب توثيق OTCharts (3 أسطر مع تعليق <-- عدّل).
    الباقي (قراءة الرد) تلقائي. شغّل: python otc_bot.py test  للتأكد.
    """
    if not OTC_BASE_URL:
        raise RuntimeError("حط OTC_BASE_URL و OTC_API_KEY أول")
    r = requests.get(
        f"{OTC_BASE_URL}/candles",                                   # <-- عدّل
        params={"symbol": symbol, "tf": "M1", "limit": count},       # <-- عدّل
        headers={"Authorization": f"Bearer {OTC_API_KEY}"},          # <-- عدّل
        timeout=10,
    )
    r.raise_for_status()
    fetch_candles.last_raw = r.text
    return normalize_time(parse_candles(r.json()))


HTF = {r: ALL_TF[r] for r in ZONE_TFS}          # الفريمات اللي نجلبها من الـAPI (بس المستخدمة للمناطق)
M1_WARMUP = 400
MAX_PER_REQ = 450
CACHE = {}
_client = None


def sym_venue(sym):
    return OTC_VENUE if sym.endswith("_OTC") else "forex"


def sym_id(sym):
    if not sym.endswith("_OTC"):
        return sym                                   # forex: EURUSD
    base = sym[:-4]
    return base + ("-OTC" if OTC_VENUE == "iq" else "_otc")


def venue_offset(venue):
    return TIME_OFFSET_HOURS if venue == OTC_VENUE else 0.0   # forex وباقي الكتب UTC فعلي


def forex_closed(ts=None):
    """السوق الحقيقي مقفل تقريباً من الجمعة 22:00 UTC إلى الأحد 22:00 UTC."""
    ts = ts or pd.Timestamp.now(tz="UTC")
    wd, h = ts.weekday(), ts.hour
    return (wd == 4 and h >= 22) or wd == 5 or (wd == 6 and h < 22)


def otc_client():
    global _client
    if _client is None:
        from otcharts import Client
        _client = Client()
    return _client


def _row(b):
    g = (lambda k: b[k]) if isinstance(b, dict) else (lambda k: getattr(b, k))
    return [g("time"), g("open"), g("high"), g("low"), g("close")]


def fetch_bars(venue, sid, tf, count):
    """يجلب count شمعة بفريم tf (ثواني) ويقلّب الصفحات إذا لزم. مرتبة من الأقدم."""
    c = otc_client()
    rows, before = [], None
    while len(rows) < count:
        kw = {"tf": tf, "limit": min(MAX_PER_REQ, count - len(rows))}
        if before is not None:
            kw["before"] = before
        bars = list(c.candles(venue, sid, **kw))
        if not bars:
            break
        rows = [_row(b) for b in bars] + rows
        if rows[0][0] == before or len(bars) < kw["limit"]:
            break
        before = rows[0][0]
    if not rows:
        raise ValueError(f"ما رجعت شموع لـ {sid}")
    return parse_candles(rows).drop_duplicates("time", keep="last").reset_index(drop=True)


def get_bundle(sid_sym):
    """M1 تراكمي (طلب صغير كل دقيقة) + M5/M15/H1 جاهزة من الـAPI تتحدث عند بداية كل فترة."""
    sym = sid_sym
    venue, sid, off = sym_venue(sym), sym_id(sym), venue_offset(sym_venue(sym))
    now = time.time()
    c = CACHE.setdefault(sym, {})
    m1 = c.get("m1")
    if m1 is not None:
        new = normalize_time(fetch_bars(venue, sid, 60, 5), offset=off)
        if new.time.min() > m1.time.iloc[-1] + pd.Timedelta(minutes=1):
            m1 = None                                   # فاتتنا شموع، نعيد التحميل
        else:
            m1 = (pd.concat([m1, new]).drop_duplicates("time", keep="last")
                  .sort_values("time").tail(1500).reset_index(drop=True))
    if m1 is None:
        m1 = normalize_time(fetch_bars(venue, sid, 60, M1_WARMUP), offset=off)
    c["m1"] = m1
    htf = {}
    for rule, (tf, n) in HTF.items():
        ent = c.get(rule)
        if ent is None or int(now // tf) != int(ent[1] // tf):
            ent = (normalize_time(fetch_bars(venue, sid, tf, n), offset=off), now)
            c[rule] = ent
        d = ent[0]
        done = d[d.time + pd.Timedelta(seconds=tf) <= pd.Timestamp.now(tz="UTC")]
        htf[rule] = done.reset_index(drop=True)
    return m1, htf


def get_data(sym):
    if DATA_MODE == "rest":
        return fetch_candles(sym), None
    return get_bundle(sym)


def connection_test():
    sym = SYMBOLS[0]
    print("الزوج:", sym)
    try:
        df, htf = get_data(sym)
    except Exception as e:
        print("فشل الاتصال/القراءة:", e)
        raw = getattr(fetch_candles, "last_raw", None)
        if raw: print("الرد الخام (أول 400 حرف، بدون مفتاحك):\n", raw[:400])
        return
    lag = data_lag(df)
    print(f"✅ جلبت {len(df)} شمعة | آخر شمعة {df.time.iloc[-1]} | تأخر {lag:.0f}ث {'(سليم)' if lag_ok(lag) else '⚠️ غير سليم، راجع الوقت'}")
    print(df.tail(3).to_string(index=False))
    if htf: print("فريمات جاهزة:", {k: len(v) for k, v in htf.items()})


# ------------- 2) INDICATORS -------------
def atr(df, n=14):
    """متوسط حجم الشموع (high-low): مسطرة قياس للمنطقة والسوق الميت، مو مؤشر دخول."""
    return (df.high - df.low).rolling(n, min_periods=1).mean()


# ------------- 3) PATTERNS -------------
def resample(df, rule):
    d = df.set_index("time").resample(rule).agg(
        {"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
    return d.reset_index()

# ------------- 5b) ZONES (مناطق دعم/مقاومة من فريم التحليل، الاتجاه ما يهم) -------------
SKIP_ROUND_ZONES = os.getenv("SKIP_ROUND_ZONES", "1") == "1"      # تجاهل المناطق اللي رقمها ينتهي بصفرين
ROUND_MODE = os.getenv("ROUND_MODE", "edge")                       # edge = حافة المنطقة رقمها مدور | contain = المنطقة تحتوي رقم مدور


def is_round_zone(z, pip):
    """رقم ينتهي بصفرين: 108.500 (ين، 3 خانات) أو 1.08500 (5 خانات)."""
    unit = pip / 10
    lo, hi = round(z["lo"] / unit), round(z["hi"] / unit)
    if ROUND_MODE == "contain":
        return -(-lo // 100) * 100 <= hi
    return lo % 100 == 0 or hi % 100 == 0


def find_zones_sr(df, htf=None, pip=None):
    """(وضع sr) مناطق من قمم/قيعان M5 اللي السعر انعكس منها MIN_TOUCHES مرات أو أكثر."""
    zones = []
    maxw = MAX_ZONE_WIDTH_PIPS * pip if pip else None
    for rule in ZONE_TFS:
        d = (htf[rule] if htf and rule in htf else resample(df, rule)).tail(400).reset_index(drop=True)
        if len(d) < 30: continue
        tol = 0.5 * atr(d).iloc[-1]
        if maxw: tol = min(tol, maxw / 2)
        w = 3
        is_hi = d.high == d.high.rolling(2 * w + 1, center=True).max()
        is_lo = d.low == d.low.rolling(2 * w + 1, center=True).min()
        for kind, pts in (("S", sorted(d.low[is_lo])), ("R", sorted(d.high[is_hi]))):
            group = []
            for p in pts + [None]:
                if group and (p is None or p - group[-1] > tol or (maxw and p - group[0] > maxw)):
                    if len(group) >= MIN_TOUCHES:
                        zones.append(dict(kind=kind, lo=min(group), hi=max(group),
                                          touches=len(group), tf=rule, mode="sr"))
                    group = []
                if p is not None: group.append(p)
    return zones


def find_zones_sd(df, htf=None, pip=None):
    """
    (وضع sd) مناطق العرض والطلب على M5، من حركة السعر فقط:
      قاعدة = 1-3 شموع صغيرة متقاربة، بعدها شمعة اندفاع قوية تخرج منها وتقفل خارجها.
      اندفاع صاعد = منطقة طلب (CALL)، اندفاع هابط = منطقة عرض (PUT).
      المنطقة صالحة إذا ما انكسرت (إغلاق خلفها) ورجع لها السعر MAX_TESTS مرات أو أقل.
    متوسط حجم الشموع هنا مسطرة قياس فقط (مو مؤشر دخول).
    """
    if not pip:
        return []
    d = htf["5min"] if htf and "5min" in htf else resample(df, "5min")
    d = d[d.time < df.time.iloc[-1].floor("5min")].tail(400).reset_index(drop=True)   # نستثني شمعة الزناد
    if len(d) < 60:
        return []
    hi, lo, op, cl = (d[c].values for c in ("high", "low", "open", "close"))
    ruler = atr(d, 50).values
    max_w, n, zones = MAX_ZONE_WIDTH_PIPS * pip, len(d), []
    for k in range(25, n):                                   # k = شمعة الاندفاع
        r = ruler[k - 1]
        body = cl[k] - op[k]
        if r <= 0 or abs(body) < SD_IMPULSE * r:
            continue
        up = body > 0
        base = None
        for L in (3, 2, 1):                                  # أطول قاعدة صغيرة قبل الاندفاع
            a = k - L
            b_hi, b_lo = hi[a:k].max(), lo[a:k].min()
            if (hi[a:k] - lo[a:k]).max() <= r and (b_hi - b_lo) <= 1.6 * r:
                base = (b_lo, b_hi); break
        if not base:
            continue
        b_lo, b_hi = base
        if (up and cl[k] <= b_hi) or (not up and cl[k] >= b_lo) or (b_hi - b_lo) > max_w:
            continue                                         # لازم يقفل خارج القاعدة، والقاعدة ضيقة
        tests, inside, broken = 0, False, False
        for j in range(k + 1, n):
            if up:
                if cl[j] < b_lo: broken = True; break
                now_in = lo[j] <= b_hi
            else:
                if cl[j] > b_hi: broken = True; break
                now_in = hi[j] >= b_lo
            if now_in and not inside: tests += 1
            inside = now_in
        if broken or tests > MAX_TESTS:
            continue
        zones.append(dict(kind="S" if up else "R", lo=float(b_lo), hi=float(b_hi), tf="5min", mode="sd",
                          tests=tests, impulse=float(abs(body) / r), touches=tests, age=n - k))
    zones.sort(key=lambda z: z["age"])                       # الأحدث أولاً
    kept = []
    for z in zones:
        if not any(z["kind"] == y["kind"] and z["lo"] <= y["hi"] and z["hi"] >= y["lo"] for y in kept):
            kept.append(z)
    return kept


def find_zones(df, htf=None, pip=None):
    return find_zones_sd(df, htf, pip) if ZONE_MODE == "sd" else find_zones_sr(df, htf, pip)


def zdesc(z):
    if z.get("mode") == "sd":
        return "طازجة" if z["tests"] == 0 else f"اختُبرت {z['tests']} مرة"
    return f"{z['touches']} لمسات"


def zname(z):
    """اسم المنطقة حسب النوع: عرض/طلب أو مقاومة/دعم."""
    if z.get("mode") == "sd":
        return "منطقة عرض" if z["kind"] == "R" else "منطقة طلب"
    return "مقاومة" if z["kind"] == "R" else "دعم"


def zrank(z, dist):
    if z.get("mode") == "sd":
        return (-z["tests"], z["impulse"], -dist)
    return (z["touches"], 0.0, -dist)


FUNNEL = {}


def _f(k):
    FUNNEL[k] = FUNNEL.get(k, 0) + 1


def funnel_names():
    return ["لا توجد منطقة مؤهلة",
            "فيه منطقة لكن السعر ما لمسها",
            "لمس المنطقة لكن شمعة التأكيد ضعيفة",
            "لمس + شمعة قوية لكن اتجاهها عكس الارتداد",
            "الشمعة تمام لكن كسرت المنطقة",
            "كل شي تمام لكن الإغلاق بعيد عن الحافة",
            "✅ إشارة"]


def find_setup(df, zones, pip):
    """
    دعم ومقاومة + شمعة تأكيد. df = شموع فريم التحليل (M5) المقفلة. الدخول مع فتح الشمعة الجديدة.
    الشروط (كلها لازم):
      - المنطقة: عرض/طلب (sd) أو دعم/مقاومة بلمسات (sr)، وعرضها <= MAX_ZONE_WIDTH_PIPS.
      - آخر شمعة مقفلة لمست المنطقة وما كسرتها (ولا كسرتها إغلاقات آخر TOUCH_LOOKBACK شموع).
      - شمعة تأكيد قوية: جسمها >= CONFIRM_BODY من مداها، واتجاهها مع الارتداد
        (صاعدة عند الدعم CALL، هابطة عند المقاومة PUT).
      - إغلاقها (= سعر الدخول) على بعد <= MAX_DIST_PIPS من حافة المنطقة.
    يرجع (منطقة, اتجاه, بعد) أو None. وكل تحليل يتسجل في FUNNEL (سبب الرفض) لأمر /diag.
    """
    if not pip:
        return None
    last = df.iloc[-1]
    rng = last.high - last.low
    strong = rng > 0 and abs(last.close - last.open) / rng >= CONFIRM_BODY
    bull, bear = last.close > last.open, last.close < last.open
    max_dist = MAX_DIST_PIPS * pip + pip * 1e-6
    max_w = MAX_ZONE_WIDTH_PIPS * pip + pip * 1e-6
    recent = df.tail(TOUCH_LOOKBACK)
    best, stage = None, 0
    for z in zones:
        if (z["hi"] - z["lo"]) > max_w or (z.get("mode") != "sd" and z["touches"] < MIN_TOUCHES):
            continue
        st = 1
        if z["kind"] == "S":
            touched = last.low <= z["hi"]
            held = last.close >= z["lo"] and not (recent.close < z["lo"]).any()
            dist, side, aligned = max(last.close - z["hi"], 0.0), 1, bull
        else:
            touched = last.high >= z["lo"]
            held = last.close <= z["hi"] and not (recent.close > z["hi"]).any()
            dist, side, aligned = max(z["lo"] - last.close, 0.0), -1, bear
        if touched:
            st = 2
            if strong:
                st = 3
                if aligned:
                    st = 4
                    if held:
                        st = 5
                        if dist <= max_dist:
                            st = 6
                            if best is None or zrank(z, dist) > zrank(best[0], best[2]):
                                best = (z, side, dist)
        stage = max(stage, st)
    _f(funnel_names()[stage])
    return best


def at_boundary(df):
    """هل آخر شمعة M1 هي آخر دقيقة من شمعة فريم التحليل؟ (يعني الشمعة الجديدة تفتح الحين)"""
    return (df.time.iloc[-1] + pd.Timedelta(minutes=1)).minute % max(ANALYSIS_TF_MIN, 1) == 0


# ------------- 6) SIGNAL (دعم ومقاومة فقط) -------------
def analyze(df, pip=None, htf=None, only_round=False, zones_pre=None) -> dict:
    """
    شرط الإشارة: منطقة دعم/مقاومة ضيقة (لمستين+) لمستها آخر شمعة M5 مقفلة وما كسرتها،
    وهي شمعة تأكيد قوية باتجاه الارتداد، وإغلاقها قريب جداً من حافة المنطقة.
    نحلل مرة كل 5 دقايق عند إغلاق الشمعة، وندخل مع بداية الشمعة الجديدة. لا مؤشرات ولا أنماط ولا اتجاه.
    """
    out = dict(price=df.close.iloc[-1], direction="WAIT", strength=0, reasons=[],
               zone=None, zdist=None, zones=[], T=df.time.iloc[-1])
    tfm = ANALYSIS_TF_MIN
    if tfm > 1:
        if not at_boundary(df):
            return out                                   # ننتظر إغلاق شمعة فريم التحليل
        tf_df = resample(df, f"{tfm}min")
        if tf_df.time.iloc[-1] != df.time.iloc[-1] - pd.Timedelta(minutes=tfm - 1):
            return out                                   # الشمعة ناقصة (بيانات ناقصة)
    else:
        tf_df = df
    zones = zones_pre if zones_pre is not None else find_zones(df, htf, pip)
    out["all_zones"] = zones
    if SKIP_ROUND_ZONES and pip:
        zones = [z for z in zones if is_round_zone(z, pip) == only_round]
    out["zones"] = zones
    setup = find_setup(tf_df, zones, pip)
    if not setup:
        return out
    z, side, dist = setup
    reasons = [f"لمس {zname(z)}", zdesc(z),
               "شمعة تأكيد صاعدة قوية" if side == 1 else "شمعة تأكيد هابطة قوية"]
    if z.get("mode") == "sd":
        strength = 3 + (1 if z["tests"] == 0 else 0) + (1 if z["impulse"] >= 2 else 0)
    else:
        strength = z["touches"]
    out.update(direction="CALL" if side == 1 else "PUT",
               strength=strength,
               reasons=reasons, zone=z, zdist=dist)
    return out


# ------------- 7) TELEGRAM -------------
STATE = dict(alerts=True, last_scan=None, last_alert=None, sent=0)
API = f"https://api.telegram.org/bot{TG_TOKEN}"

def reply(chat_id, text):
    requests.post(f"{API}/sendMessage", data={"chat_id": chat_id, "text": text}, timeout=15)

def send(msg):
    if not TG_TOKEN or not TG_CHAT_ID:
        print(msg); return
    if not STATE["alerts"]:
        print("(التنبيهات متوقفة /alerts on)"); return
    reply(TG_CHAT_ID, msg)
    STATE["last_alert"] = pd.Timestamp.now(tz="UTC"); STATE["sent"] += 1

HELP = ("الأوامر:\n"
        "/analyze EURUSD : تحليل زوج الحين (المناطق القريبة، فيه فرصة أو لا)\n"
        "/analyze EURUSD otc : نفس الشي لزوج OTC\n"
        "/scan : فحص كل الأزواج وأقربها لفرصة\n"
        "/stats : نتائج التنبيهات الحقيقية (فوز/خسارة)\n"
        "/diag : ليش ما جت إشارات؟ (وين تنرفض التحليلات)\n"
        "/alerts on أو off : تشغيل/إيقاف التنبيهات\n"
        "/status : حالة البوت\n/pairs : الأزواج المراقبة\n/help : هذي القائمة")

def handle_command(chat_id, text):
    parts = text.strip().split()
    cmd = parts[0].split("@")[0].lower()
    if not TG_CHAT_ID:                       # أول مرة: بس نعطيه رقم المحادثة
        reply(chat_id, f"رقم محادثتك: {chat_id}\nحطه في TG_CHAT_ID وأعد تشغيل البوت.")
        return
    if str(chat_id) != str(TG_CHAT_ID):
        reply(chat_id, "هذا بوت خاص."); return
    if cmd in ("/start", "/help"):
        reply(chat_id, "✅ البوت شغال.\n" + HELP)
    elif cmd == "/alerts" and len(parts) > 1 and parts[1].lower() in ("on", "off"):
        STATE["alerts"] = parts[1].lower() == "on"
        reply(chat_id, "🔔 التنبيهات شغالة" if STATE["alerts"] else "🔕 التنبيهات متوقفة")
    elif cmd == "/status":
        ls, la = STATE["last_scan"], STATE["last_alert"]
        reply(chat_id, f"التنبيهات: {'شغالة' if STATE['alerts'] else 'متوقفة'}\n"
                       f"الأزواج: {len(SYMBOLS)}\n"
                       f"آخر فحص: {ls.strftime('%H:%M:%S') + ' UTC' if ls is not None else 'لسا'}\n"
                       f"آخر تنبيه: {la.strftime('%H:%M:%S') + ' UTC' if la is not None else 'ما صار'}\n"
                       f"تنبيهات مرسلة: {STATE['sent']}\n"
                       f"الحصة: {STATE.get('quota', 'لسا')}")
    elif cmd == "/pairs":
        reply(chat_id, "\n".join(s.replace("_OTC", " (OTC)") for s in SYMBOLS))
    elif cmd == "/analyze":
        sym = resolve_symbol(parts[1:])
        reply(chat_id, market_report(sym)[:3900] if sym else "اكتب الزوج: /analyze EURUSD  أو  /analyze EURUSD otc")
    elif cmd == "/scan":
        reply(chat_id, scan_report()[:3900])
    elif cmd == "/diag":
        reply(chat_id, diag_report())
    elif cmd == "/stats":
        reply(chat_id, stats_report()[:3900])
    elif "otc_bot.py" in text:
        reply(chat_id, "هذا أمر يُكتب في الطرفية (Terminal) مو هنا.")
    else:
        reply(chat_id, HELP)

def tg(method, **params):
    try:
        return requests.post(f"{API}/{method}", data=params, timeout=35).json()
    except Exception as e:
        return {"ok": False, "description": f"تعذر الاتصال بتلغرام: {e}"}


def tg_diagnose():
    """python otc_bot.py tgtest : يفحص ليش البوت ما يرد."""
    if not TG_TOKEN:
        print("❌ TG_TOKEN فاضي. حطه بنفس نافذة الطرفية اللي تشغّل منها البوت."); return
    me = tg("getMe")
    if not me.get("ok"):
        print("❌ التوكن غلط أو ما في اتصال:", me.get("description")); return
    print("✅ التوكن سليم، البوت: @" + me["result"]["username"])
    wh = (tg("getWebhookInfo").get("result") or {})
    if wh.get("url"):
        print("⚠️ فيه Webhook مفعّل (يمنع قراءة الأوامر):", wh["url"])
        print("   حذفته:", tg("deleteWebhook").get("description"))
    up = tg("getUpdates", timeout=0)
    if not up.get("ok"):
        print("❌ قراءة الرسائل فشلت:", up.get("description"))
        print("   غالباً نسخة ثانية شغالة بنفس التوكن (مثلاً النسخة القديمة). أوقفها وجرب."); 
    else:
        print(f"✅ قراءة الرسائل شغالة ({len(up['result'])} رسالة معلقة)")
    if not TG_CHAT_ID:
        print("⚠️ TG_CHAT_ID فاضي. شغّل البوت واكتب له /start وبيعطيك الرقم."); return
    r = tg("sendMessage", chat_id=TG_CHAT_ID, text="🧪 اختبار: لو وصلتك فالإرسال سليم")
    if r.get("ok"): print("✅ أرسلت رسالة اختبار، شيّك على تلغرام")
    else: print("❌ الإرسال فشل:", r.get("description"),
                "\n   (لو chat not found: افتح البوت واضغط Start أول، وتأكد من رقم TG_CHAT_ID)")


def poll_commands():
    offset = None
    while True:
        try:
            r = requests.get(f"{API}/getUpdates", params={"timeout": 25, "offset": offset},
                             timeout=35).json()
            if not r.get("ok"):
                print("تلغرام:", r.get("description")); time.sleep(5); continue
            for u in r.get("result", []):
                offset = u["update_id"] + 1
                m = u.get("message") or {}
                if m.get("text"):
                    print("استلمت:", m["text"])
                    handle_command(m["chat"]["id"], m["text"])
        except Exception as e:
            print("poll خطأ:", e); time.sleep(5)


TFN = {"5min": "M5", "15min": "M15", "1h": "H1"}


def _label(sym):
    return sym.replace("_OTC", "") + (" (OTC)" if sym.endswith("_OTC") else " (سوق حقيقي)")


def fmt(sym, s, lag):
    pip = pip_size(sym)
    z = s["zone"]
    call = s["direction"] == "CALL"
    d = "أعلى 🟢 (CALL)" if call else "أقل 🔴 (PUT)"
    dc = dec(sym)
    t_in = s["T"] + pd.Timedelta(minutes=1)              # فتح الشمعة الجديدة
    t_out = t_in + pd.Timedelta(minutes=EXPIRY_MIN)
    return (f"⏱ M{ANALYSIS_TF_MIN} | {_label(sym)} | السعر {s['price']:.{dc}f}\n\n"
            f"🔔 ادخل مع بداية شمعة M{ANALYSIS_TF_MIN} الجديدة ({t_in.strftime('%H:%M')} UTC)\n"
            f"توقع: السعر بعد {EXPIRY_MIN} دقائق {d} من سعر الدخول (ينتهي {t_out.strftime('%H:%M')} UTC)\n"
            f"المنطقة: {z['lo']:.{dc}f} – {z['hi']:.{dc}f} (عرض {(z['hi'] - z['lo']) / pip:.1f} نقطة) | {zname(z)} {TFN.get(z['tf'], z['tf'])} | {zdesc(z)}\n"
            f"✅ لمس {zname(z)} + شمعة تأكيد {'صاعدة' if call else 'هابطة'} قوية | بعد {s['zdist'] / pip:.1f} نقطة عن الحافة\n"
            + (f"🔄 السعر لحظة الإرسال: {s['live']:.{dc}f}\n" if s.get("live") else "") +
            f"تأخر البيانات: {max(lag, 0):.0f} ثانية\n"
            f"⚠️ غير مثبتة، قارن السعر بشارت المنصة قبل الدخول")


def resolve_symbol(args):
    """/analyze EURUSD  أو  /analyze EURUSD otc  أو  /analyze EURUSD_OTC"""
    if not args:
        return None
    name = args[0].upper().replace("/", "").replace("-", "_")
    is_otc = name.endswith("_OTC") or (len(args) > 1 and args[1].lower() == "otc")
    base = name[:-4] if name.endswith("_OTC") else name
    sym = base + "_OTC" if is_otc else base
    if sym not in SYMBOLS:                      # لو اكتب بدون otc والموجود OTC بس (أو العكس)
        alt = base if is_otc else base + "_OTC"
        if alt in SYMBOLS:
            sym = alt
    return sym


def cached_data(sym):
    """بيانات محفوظة من آخر فحص، بدون أي طلب للـAPI (ما تحرق الحصة)."""
    c = CACHE.get(sym)
    if not c or "m1" not in c:
        return None
    now = pd.Timestamp.now(tz="UTC")
    htf = {}
    for rule, (tf, n) in HTF.items():
        ent = c.get(rule)
        if ent is None:
            return None
        d = ent[0]
        htf[rule] = d[d.time + pd.Timedelta(seconds=tf) <= now].reset_index(drop=True)
    df = c["m1"]
    df = df[df.time < now.floor("min")].reset_index(drop=True)
    return (df, htf) if len(df) > 60 else None


def zones_around(df, htf, pip):
    """كل المناطق القوية مرتبة بالقرب من السعر: (بعد بالنقاط، فوق/تحت/داخل، المنطقة)."""
    px = df.close.iloc[-1]
    items = []
    for z in find_zones(df, htf, pip):
        if z["hi"] - z["lo"] > MAX_ZONE_WIDTH_PIPS * pip:
            continue
        if z["lo"] <= px <= z["hi"]:
            items.append((0.0, "داخل", z))
        elif z["lo"] > px:
            items.append(((z["lo"] - px) / pip, "فوق", z))
        else:
            items.append(((px - z["hi"]) / pip, "تحت", z))
    items.sort(key=lambda x: x[0])
    return px, items


def market_report(sym):
    name = _label(sym)
    cd = cached_data(sym)
    if cd is None:
        return (f"ما عندي بيانات محفوظة لـ{name} بعد.\n"
                "تأكد أنه ضمن /pairs وإنه نشط (الحصة تحدد عدد الأزواج)، وانتظر دقيقة أو دقيقتين.")
    df, htf = cd
    pip, dc = pip_size(sym), dec(sym)
    px, items = zones_around(df, htf, pip)
    age = (pd.Timestamp.now(tz="UTC") - df.time.iloc[-1]).total_seconds() - 60
    lines = [f"📊 {name} | السعر {px:.{dc}f} | عمر البيانات {max(age, 0):.0f}ث", ""]
    shown = {"داخل": [], "فوق": [], "تحت": []}
    for dist, where, z in items:
        if len(shown[where]) < 2:
            shown[where].append((dist, z))
    for dist, z in shown["داخل"]:
        lines.append(f"📍 داخل {zname(z)} {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {zdesc(z)})")
    for dist, z in shown["فوق"]:
        lines.append(f"🔴 {zname(z)} {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {zdesc(z)}) | {dist:.1f} نقطة فوقك")
    for dist, z in shown["تحت"]:
        lines.append(f"🟢 {zname(z)} {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {zdesc(z)}) | {dist:.1f} نقطة تحتك")
    if not items:
        lines.append("ما فيه مناطق قوية قريبة حالياً")
    s = analyze(df, pip, htf)
    lines.append("")
    if s["direction"] != "WAIT":
        lines.append(f"🎯 فرصة الحين: {'CALL 🟢' if s['direction'] == 'CALL' else 'PUT 🔴'} | {', '.join(s['reasons'])} | قوة {s['strength']}")
        if zone_seen(sym, s["zone"], time.time()):
            lines.append("(نبهتك على هذي المنطقة قبل، ما أكرر)")
    elif not at_boundary(df):
        wait = ANALYSIS_TF_MIN - (df.time.iloc[-1].minute + 1) % ANALYSIS_TF_MIN
        lines.append(f"⏳ أحلل عند إغلاق شمعة M{ANALYSIS_TF_MIN} (بعد {wait} دقيقة تقريباً)")
    elif items:
        lines.append(f"⏳ لا فرصة الحين: أقرب منطقة على بعد {items[0][0]:.1f} نقطة. أنتظر لمس المنطقة.")
    else:
        lines.append("⏳ لا فرصة الحين: ما في منطقة قريبة.")
    return "\n".join(lines)


def scan_report():
    rows = []
    for sym in SYMBOLS:
        cd = cached_data(sym)
        if cd is None:
            continue
        df, htf = cd
        pip = pip_size(sym)
        s = analyze(df, pip, htf)
        _, items = zones_around(df, htf, pip)
        rows.append((0 if s["direction"] != "WAIT" else 1, items[0][0] if items else 999, sym, s, items[0] if items else None))
    if not rows:
        return "ما فيه بيانات محفوظة بعد. انتظر الفحص الجاي."
    rows.sort(key=lambda r: (r[0], r[1]))
    lines = [f"🔎 فحصت {len(rows)} زوج الحين:"]
    for flag, _, sym, s, near in rows[:10]:
        if flag == 0:
            lines.append(f"🎯 {_label(sym)}: فرصة {s['direction']} (قوة {s['strength']})")
        elif near:
            lines.append(f"👀 {_label(sym)}: {near[0]:.1f} نقطة {near[1]} {zname(near[2])} {TFN[near[2]['tf']]} ({zdesc(near[2])})")
        else:
            lines.append(f"➖ {_label(sym)}: ما في منطقة قريبة")
    lines.append("\nللتفاصيل: /analyze EURUSD")
    return "\n".join(lines)


# ------------- 7b) تتبع النتائج -------------
RESULT_QUEUE = []
PENDING = []                        # صفقات بانتظار انتهاء مدتها
STATS = {"cat": {}, "pair": {}, "recent": []}
STATE_FILE = os.getenv("STATE_FILE", "bot_state.json")
_last_save = [0.0]


def drain(q):
    items = q[:]
    del q[:len(items)]
    return items


def trade_meta(sym, direction, s=None):
    """وسوم الصفقة للتقسيم في /stats: السوق، اللمسات، فريم المنطقة، الجلسة."""
    m = {"السوق": "OTC" if sym.endswith("_OTC") else "حقيقي"}
    if s and s.get("zone"):
        zz = s["zone"]
        if zz.get("mode") == "sd":
            m["الاختبارات"] = "طازجة" if zz["tests"] == 0 else f"اختُبرت {min(zz['tests'], 3)}"
            m["النوع"] = "طلب" if zz["kind"] == "S" else "عرض"
        else:
            m["لمسات"] = str(min(zz["touches"], 5)) + ("+" if zz["touches"] >= 5 else "")
        m["منطقة"] = s["zone"]["tf"]
    if s and s.get("T") is not None:
        h = s["T"].hour
        m["الجلسة"] = "آسيا" if h < 7 else "لندن" if h < 13 else "نيويورك" if h < 21 else "متأخر"
    return m


def register_trade(sym, direction, price, T, cat, notify=False, meta=None):
    if len(PENDING) < 5000:
        PENDING.append(dict(sym=sym, dir=direction, entry=float(price), T=T, cat=cat,
                            notify=notify, meta=meta or trade_meta(sym, direction)))


def _bump(d, key, res):
    e = d.setdefault(key, {"w": 0, "l": 0, "d": 0})
    e[res] += 1


def settle_for(sym, df):
    """يحسم الصفقات المعلقة لهذا الزوج لما تكتمل شمعة الانتهاء (نفس طريقة الباكتست)."""
    for t in PENDING[:]:
        if t["sym"] != sym:
            continue
        row = df[df.time == t["T"] + pd.Timedelta(minutes=EXPIRY_MIN)]
        if row.empty:
            if (df.time.iloc[-1] - t["T"]) > pd.Timedelta(minutes=15):
                PENDING.remove(t)                       # فاتتنا البيانات، نلغيها
            continue
        ex = float(row.close.iloc[0])
        res = "d" if ex == t["entry"] else ("w" if (ex > t["entry"]) == (t["dir"] == "CALL") else "l")
        _bump(STATS["cat"], t["cat"], res)
        _bump(STATS["pair"], sym, res)
        for k, v in t.get("meta", {}).items():
            _bump(STATS.setdefault("seg", {}), f"{t['cat']}|{k}|{v}", res)
        STATS["recent"] = (STATS["recent"] + [{"w": "✅", "l": "❌", "d": "➖"}[res]])[-30:]
        if t["notify"]:
            word = {"w": "✅ ربحت", "l": "❌ خسرت", "d": "➖ تعادل"}[res]
            RESULT_QUEUE.append(f"{word} | {_label(sym)} {t['dir']} | دخول {t['entry']:.{dec(sym)}f} ← خروج {ex:.{dec(sym)}f}")
        PENDING.remove(t)


def diag_report():
    total = sum(FUNNEL.values())
    lines = ["🔬 تشخيص الإشارات (من آخر تشغيل)",
             f"الوضع: {'عرض وطلب' if ZONE_MODE == 'sd' else 'دعم ومقاومة'} | عرض ≤{MAX_ZONE_WIDTH_PIPS:g} | بعد ≤{MAX_DIST_PIPS:g} | جسم ≥{CONFIRM_BODY:.0%} | "
             + (f"اندفاع ≥{SD_IMPULSE:g}× | اختبارات ≤{MAX_TESTS}" if ZONE_MODE == "sd" else f"لمسات ≥{MIN_TOUCHES}"),
             f"تحليلات M5 (زوج × شمعة): {total}"]
    if not total:
        lines.append("\nما صار ولا تحليل لسا. التحليل يجي عند إغلاق كل شمعة M5 (كل 5 دقايق على :00 :05 :10...).")
        return "\n".join(lines)
    lines.append("")
    for name in funnel_names():
        n = FUNNEL.get(name, 0)
        lines.append(f"{n:>5}  ({n / total:.1%})  {name}")
    lines.append(f"\nإشارات ملغاة بعد التحقق من السعر الحي: {STATE.get('cancelled', 0)}")
    lines.append("أكبر رقم = الشرط اللي يقتل أغلب الإشارات، وهو اللي تخففه أول.")
    return "\n".join(lines)


def stats_report():
    be = 1 / (1 + PAYOUT)
    lines = ["📈 نتائج حقيقية من التنبيهات", f"نقطة التعادل {be:.1%} (عائد {PAYOUT:.0%})", ""]
    tw = tl = 0
    for key, label in (("strict", "إشارات الدعم والمقاومة"), ("shadow", "ظل: مناطق مدورة (متجاهلة)")):
        e = STATS["cat"].get(key)
        if not e or e["w"] + e["l"] == 0:
            lines.append(f"{label}: لسا ما فيه صفقات منتهية")
            continue
        n = e["w"] + e["l"]
        wr = e["w"] / n
        note = "عينة صغيرة" if n < 100 else ("✅ فوق التعادل" if wr > be else "❌ تحت التعادل")
        lines.append(f"{label}: {n} صفقة | فوز {wr:.1%} | {note}")
        if key != "shadow":
            tw += e["w"]; tl += e["l"]
    if tw + tl:
        lines.append(f"\nالصافي (وحدات مخاطرة): {tw * PAYOUT - tl:+.1f} من {tw + tl} صفقة")
    st, sh = STATS["cat"].get("strict"), STATS["cat"].get("shadow")
    if st and sh and st["w"] + st["l"] and sh["w"] + sh["l"]:
        r1 = st["w"] / (st["w"] + st["l"]); r2 = sh["w"] / (sh["w"] + sh["l"])
        lines.append(f"\n⚖️ فلتر الأرقام المدورة: المقبولة {r1:.1%} مقابل المتجاهلة {r2:.1%}"
                     f" ({sh['w'] + sh['l']} صفقة ظل). الفرق ما يعني شي قبل 300+ لكل جهة.")
    seg = STATS.get("seg", {})
    if seg:
        be_ = 1 / (1 + PAYOUT)
        lines.append("\n🔎 تقسيم إشارات المنطقة:")
        for key in sorted(k for k in seg if k.startswith("strict|")):
            e = seg[key]; n = e["w"] + e["l"]
            if n == 0: continue
            _, dim, val = key.split("|", 2)
            wr = e["w"] / n
            tag = "🔸" if n < 50 else ("✅" if wr > be_ else "❌")
            lines.append(f"{tag} {dim}: {val} → {wr:.0%} ({n})")
        lines.append("🔸 = عينة صغيرة (أقل من 50)")
    if STATS["recent"]:
        lines.append("آخر النتائج: " + "".join(STATS["recent"][-15:]))
    lines.append("\nلا تعتمد على أي نسبة قبل 300+ صفقة لكل فئة.")
    return "\n".join(lines)


def save_state(force=False):
    if not force and time.time() - _last_save[0] < 60:
        return
    _last_save[0] = time.time()
    try:
        with open(STATE_FILE, "w") as f:
            json.dump({"stats": STATS}, f, ensure_ascii=False)
    except Exception as e:
        print("save خطأ:", e)


def load_state():
    try:
        with open(STATE_FILE) as f:
            d = json.load(f)
        STATS.update(d.get("stats", {}))
    except FileNotFoundError:
        pass
    except Exception as e:
        print("load خطأ:", e)


# ------------- 8) LIVE LOOP (كل الأزواج) -------------
def _why(e):
    """سبب مفهوم لفشل فتح كتاب."""
    n = type(e).__name__
    if "quota" in n.lower():
        return "الحصة خلصت"
    if "plan" in n.lower():
        return "الخطة ما تفتحه"
    return f"{n}: {e}"


def startup_checks():
    """يتأكد من الأزواج والكتب والحصة ويرجع ملاحظات. STATE['validated'] يصير True لما نتحقق فعلاً."""
    notes = []
    STATE["validated"] = False
    env_pairs = os.getenv("OTC_PAIRS")
    if env_pairs:
        SYMBOLS[:] = [s.strip() for s in env_pairs.split(",") if s.strip()]
    if DATA_MODE != "otcharts":
        STATE["validated"] = True
        return notes
    try:
        u = otc_client().usage()                              # مجاني ما يحسب من الحصة
        hours = max((float(u.resets) - time.time()) / 3600, 0)
        line = f"الحصة: {u.remaining} من {u.quota} (تتجدد بعد {hours:.1f} ساعة)"
        if u.remaining <= RESERVE:
            notes += [line, "الحصة خلصت: أوقفت الجلب، وبتحقق من الأزواج وأكمل لحالي بعد التجديد."]
            return notes
        per_hour = max(len(SYMBOLS), 1) * HOUR_COST
        notes.append(line + f" — تكفي حوالي {u.remaining / per_hour:.0f} ساعة بـ{len(SYMBOLS)} زوج")
    except Exception as e:
        notes.append(f"ما قدرت أقرأ الحصة: {e}")
    keep, bad, dead = [], [], set()
    venues = list(dict.fromkeys(sym_venue(s) for s in SYMBOLS))
    for venue in venues:
        try:
            ids = {str(i.symbol).lower() for i in otc_client().symbols(venue)}
        except Exception as e:
            notes.append(f"كتاب {venue} ما انفتح ({_why(e)}): تخطيته مؤقتاً")
            dead.add(venue)
            continue
        for s in SYMBOLS:
            if sym_venue(s) == venue:
                (keep if sym_id(s).lower() in ids else bad).append(s)
    if len(dead) < len(venues):                               # لو كلهم فشلوا يمكن مؤقت، نترك القائمة
        order = {s: i for i, s in enumerate(SYMBOLS)}
        SYMBOLS[:] = sorted(keep, key=lambda s: order[s])
    if bad:
        notes.append("تخطيت (مو موجودة بالمنصة): " + ", ".join(bad))
    STATE["validated"] = not dead
    return notes


def maybe_validate(act):
    """لو التحقق فشل (مثلاً الحصة كانت خالصة)، نعيده كل 10 دقايق لين ينجح."""
    if STATE.get("validated") or not act:
        return act
    if time.time() - STATE.get("last_validate", 0) < 600:
        return act
    STATE["last_validate"] = time.time()
    notes = startup_checks()
    if STATE.get("validated"):
        notify("✅ تحققت من الأزواج بعد تجديد الحصة.\n" + "\n".join(notes))
    return active_symbols()


HOUR_COST = 90              # تقدير أولي لطلبات الزوج بالساعة، والبوت يصححه بالقياس الفعلي
RESERVE = 300               # احتياطي ما نلمسه من الحصة
_quota = {"t": 0.0, "n": None, "used": None, "cost": HOUR_COST, "act": 0}


def active_symbols():
    """يوقف الفوركس وقت إغلاق السوق، ويقلّص القائمة لما تكفيه الحصة المتبقية لين تتجدد."""
    syms = [s for s in SYMBOLS if sym_venue(s) != "forex" or not forex_closed()]
    if DATA_MODE != "otcharts":
        return syms
    now = time.time()
    if _quota["n"] is None or now - _quota["t"] > 300:
        try:
            u = otc_client().usage()                      # هذا الطلب مجاني ما يحسب من الحصة
            dt = (now - _quota["t"]) / 3600 if _quota["n"] is not None else 0
            if _quota["used"] is not None and dt > 0.05 and _quota["act"] > 0 and u.used >= _quota["used"]:
                measured = (u.used - _quota["used"]) / (_quota["act"] * dt)      # الاستهلاك الفعلي لكل زوج بالساعة
                _quota["cost"] = min(max(0.5 * _quota["cost"] + 0.5 * measured * 1.15, 40), 400)
            _quota["used"], _quota["t"] = u.used, now
            hours = max((float(u.resets) - now) / 3600, 0.25)
            _quota["n"] = max(int((u.remaining - RESERVE) / (_quota["cost"] * hours)), 0)
            STATE["quota"] = (f"باقي {u.remaining} طلب، تتجدد بعد {hours:.1f} ساعة، "
                              f"تكلفة الزوج ~{_quota['cost']:.0f} طلب/ساعة")
            if u.remaining > RESERVE:
                scan_once.quota_told = False
        except Exception as e:
            print("usage خطأ:", e)
            _quota["t"] = now
    if _quota["n"] is not None and _quota["n"] < len(syms):
        syms = syms[:_quota["n"]]
    _quota["act"] = len(syms)
    return syms


SHADOW_SEEN = {}


def shadow_seen(sym, z, now):
    """صفقات الظل: نفس قاعدة عدم تكرار المنطقة (ZONE_COOLDOWN_MIN). ترجع True إذا مكررة، وإلا تسجلها."""
    pad = 0.5 * (z["hi"] - z["lo"])
    lst = [x for x in SHADOW_SEEN.get(sym, []) if now - x[3] < ZONE_COOLDOWN_MIN * 60]
    SHADOW_SEEN[sym] = lst
    for kind, lo, hi, ts in lst:
        if kind == z["kind"] and z["lo"] <= hi + pad and z["hi"] >= lo - pad:
            return True
    lst.append((z["kind"], z["lo"], z["hi"], now))
    return False


def scan_once(cur_min, done_minute, symbols=None):
    found, checked, errors = [], 0, 0
    for sym in (symbols if symbols is not None else SYMBOLS):
        if done_minute.get(sym) == cur_min:
            continue
        done_minute[sym] = cur_min               # محاولة وحدة لكل زوج بالدقيقة (نوفر الحصة)
        try:
            df, htf = get_data(sym)
            lag = data_lag(df)
            df = df[df.time < cur_min].reset_index(drop=True)   # المكتملة فقط
            checked += 1
            if not lag_ok(lag):
                print(f"{sym}: تخطي، توقيت/تأخر غير سليم ({lag:.0f}ث)")
                continue
            pip = pip_size(sym)
            s = analyze(df, pip, htf)
            settle_for(sym, df)
            if s["direction"] != "WAIT":
                found.append((s["strength"], sym, s, lag))
            elif SKIP_ROUND_ZONES and any(is_round_zone(z, pip) for z in s.get("all_zones", [])):
                sh = analyze(df, pip, htf, only_round=True, zones_pre=s["all_zones"])
                if sh["direction"] != "WAIT" and not shadow_seen(sym, sh["zone"], time.time()):
                    register_trade(sym, sh["direction"], sh["price"], sh["T"], "shadow", False,
                                   meta=trade_meta(sym, sh["direction"], sh))
        except Exception as e:
            errors += 1
            print(f"{sym} خطأ: {type(e).__name__}: {e}")
            if "quota" in (type(e).__name__ + str(e)).lower():
                _quota["n"], _quota["t"] = 0, time.time()      # نوقف الجلب لين تتجدد الحصة
                if not getattr(scan_once, "quota_told", False):
                    scan_once.quota_told = True
                    if TG_TOKEN and TG_CHAT_ID:
                        try: reply(TG_CHAT_ID, "⚠️ وصلت حد الطلبات في OTCharts. أوقفت الجلب لين تتجدد الحصة. قلّل الأزواج بـ OTC_PAIRS أو رقّ الخطة.")
                        except Exception: pass
                break
    return found, checked, errors


def notify(text):
    print(text)
    if TG_TOKEN and TG_CHAT_ID:
        try: reply(TG_CHAT_ID, text)
        except Exception as e: print("ما قدرت أرسل:", e)


COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "5"))   # ما يكرر تنبيه على نفس الزوج خلال هالمدة
LAST_ALERT = {}
ALERTED_ZONES = {}                                   # الزوج -> [(نوع، من، إلى، وقت)]


def zone_seen(sym, z, now):
    """هل نبّهنا قبل على نفس المنطقة (تداخل) خلال ZONE_COOLDOWN_MIN؟"""
    pad = 0.5 * (z["hi"] - z["lo"])
    for kind, lo, hi, ts in ALERTED_ZONES.get(sym, []):
        if now - ts < ZONE_COOLDOWN_MIN * 60 and kind == z["kind"] and z["lo"] <= hi + pad and z["hi"] >= lo - pad:
            return True
    return False


def pick_alerts(found, now=None):
    """أقوى الفرص بدون تكرار: كل زوج مرة وحدة بالفترة، وكل منطقة مرة وحدة."""
    now = now or time.time()
    fresh = [f for f in found
             if now - LAST_ALERT.get(f[1], 0) >= COOLDOWN_MIN * 60 and not zone_seen(f[1], f[2]["zone"], now)]
    chosen = sorted(fresh, key=lambda x: -x[0])[:MAX_ALERTS_PER_MIN]
    for f in chosen:
        z = f[2]["zone"]
        LAST_ALERT[f[1]] = now
        lst = [x for x in ALERTED_ZONES.get(f[1], []) if now - x[3] < ZONE_COOLDOWN_MIN * 60]
        lst.append((z["kind"], z["lo"], z["hi"], now))
        ALERTED_ZONES[f[1]] = lst
    return chosen


def live_price(sym):
    """آخر سعر حي (الشمعة الجارية) قبل الإرسال. None إذا مو متاح."""
    if DATA_MODE != "otcharts":
        return None
    return float(fetch_bars(sym_venue(sym), sym_id(sym), 60, 1).close.iloc[-1])


def still_valid(sym, s):
    """إلغاء الإشارة إذا السعر ابتعد عن حافة المنطقة أو كسرها قبل الدخول."""
    try:
        px = live_price(sym)
    except Exception as e:
        print(f"{sym}: ما قدرت أتحقق من السعر الحي ({type(e).__name__})")
        return True, ""
    if px is None:
        return True, ""
    pip, z = pip_size(sym), s["zone"]
    if s["direction"] == "CALL":
        broke, dist = px < z["lo"], max(px - z["hi"], 0.0)
    else:
        broke, dist = px > z["hi"], max(z["lo"] - px, 0.0)
    s["live"] = px
    if broke:
        return False, f"السعر كسر المنطقة ({px})"
    if dist > MAX_DIST_PIPS * pip + pip * 1e-6:
        return False, f"السعر ابتعد {dist / pip:.1f} نقطة عن الحافة"
    return True, ""


def run():
    done_minute = {}
    load_state()
    if TG_TOKEN:
        tg("deleteWebhook")      # الـ webhook يمنع قراءة الأوامر
        threading.Thread(target=poll_commands, daemon=True).start()
    if DATA_MODE is None:
        notify("⚠️ ما لقيت مفتاح OTCharts (OTCHARTS_API_KEY) ولا OTC_BASE_URL، ما أقدر أجلب الشموع.\n"
               "البوت يرد على الأوامر بس.")
        while True: time.sleep(60)
    notes = startup_checks()
    n_otc = sum(s.endswith("_OTC") for s in SYMBOLS)
    notify(f"✅ البوت اشتغل، يراقب {len(SYMBOLS)} زوج (OTC: {n_otc}، سوق حقيقي: {len(SYMBOLS) - n_otc}).\n/help للأوامر"
           + ("\n" + "\n".join(notes) if notes else ""))
    while True:
        sec = time.time() % 60
        if sec < 3:
            time.sleep(3 - sec)                  # نعطي المزوّد ثواني يقفل الشمعة
        cur_min = pd.Timestamp.now(tz="UTC").floor("min")
        STATE["last_scan"] = pd.Timestamp.now(tz="UTC")
        act = maybe_validate(active_symbols())
        prev = STATE.get("active_n")
        if prev is None or abs(len(act) - prev) >= 2 or (len(act) == 0) != (prev == 0):
            if prev is not None:
                notify(f"📊 صرت أراقب {len(act)} من {len(SYMBOLS)} زوج ({STATE.get('quota', 'حسب الحصة وإغلاق السوق')})")
            STATE["active_n"] = len(act)
        found, checked, errors = scan_once(cur_min, done_minute, act)
        kept = []
        for f in found:
            ok, why = still_valid(f[1], f[2])
            if ok:
                kept.append(f)
            else:
                print(f"{f[1]}: ألغيت الإشارة، {why}")
                STATE["cancelled"] = STATE.get("cancelled", 0) + 1
        found = kept
        for _, sym, s, lag in pick_alerts(found):
            send(fmt(sym, s, lag))
            register_trade(sym, s["direction"], s["price"], s["T"], "strict", True,
                           meta=trade_meta(sym, s["direction"], s))
        for m in drain(RESULT_QUEUE):
            if STATE["alerts"]:
                notify(m)
        save_state()
        print(f"Scan complete: checked={checked}, errors={errors}, signals={len(found)}")
        time.sleep(max(1, 60 - time.time() % 60 + 3))


# ------------- 9) BACKTEST -------------
WARMUP = 3100  # شموع التسخين (عشان مناطق M15 وH1)

def load_csv(path):
    df = pd.read_csv(path)
    df["time"] = pd.to_datetime(df["time"], utc=True)
    return df.sort_values("time").reset_index(drop=True)

def backtest_df(df, pip=None):
    wins = losses = 0
    for i in range(WARMUP, len(df) - EXPIRY_MIN):
        s = analyze(df.iloc[: i + 1], pip)
        if s["direction"] == "WAIT":
            continue
        entry, exit_ = df.close.iloc[i], df.close.iloc[i + EXPIRY_MIN]
        if exit_ == entry: continue
        ok = (exit_ > entry) == (s["direction"] == "CALL")
        wins += ok; losses += (not ok)
    n = wins + losses
    return dict(trades=n, wins=wins, winrate=(wins / n if n else 0.0),
                net=wins * PAYOUT - losses)

def backtest(path):
    r = backtest_df(load_csv(path), pip_size(os.path.basename(path)))
    be = 1 / (1 + PAYOUT)
    print(f"صفقات: {r['trades']} | فوز: {r['winrate']:.1%} | نقطة التعادل: {be:.1%}")
    print(f"صافي لكل 1 مخاطرة: {r['net']:.1f}")
    print("تحتاج 500+ صفقة على الأقل قبل أي استنتاج.")

def backtest_all(folder):
    """مجلد فيه ملف CSV لكل زوج، اسم الملف = اسم الزوج (مثال EURUSD_OTC.csv)."""
    be = 1 / (1 + PAYOUT)
    rows = []
    files = sorted(f for f in os.listdir(folder) if f.lower().endswith(".csv"))
    for k, f in enumerate(files, 1):
        sym = f[:-4]
        print(f"[{k}/{len(files)}] {sym} ...", flush=True)
        try:
            df = load_csv(os.path.join(folder, f))
            if len(df) < WARMUP + 100:
                rows.append((sym, 0, 0.0, 0.0, "شموع قليلة")); continue
            r = backtest_df(df, pip_size(sym))
            if r["trades"] < 500:
                verdict = "عينة صغيرة"
            elif r["winrate"] > be + 0.02:
                verdict = "مرشح (جرّبه تجريبي)"
            else:
                verdict = "غير رابح"
            rows.append((sym, r["trades"], r["winrate"], r["net"], verdict))
        except Exception as e:
            rows.append((sym, 0, 0.0, 0.0, f"خطأ: {e}"))
    rows.sort(key=lambda x: (x[1] >= 500, x[2]), reverse=True)
    print(f"\nنقطة التعادل: {be:.1%} (عائد {PAYOUT:.0%})")
    print(f"{'الزوج':<14}{'صفقات':>7}{'فوز':>8}{'صافي':>8}  الحكم")
    for sym, n, wr, net, v in rows:
        print(f"{sym:<14}{n:>7}{wr:>8.1%}{net:>8.1f}  {v}")
    pd.DataFrame(rows, columns=["symbol", "trades", "winrate", "net", "verdict"]).to_csv(
        "backtest_results.csv", index=False)
    print("\nحفظت النتائج في backtest_results.csv")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "backtest":
        backtest(sys.argv[2])
    elif len(sys.argv) >= 2 and sys.argv[1] == "tgtest":
        tg_diagnose()
    elif len(sys.argv) >= 2 and sys.argv[1] == "test":
        connection_test()
    elif len(sys.argv) >= 3 and sys.argv[1] == "backtest-all":
        backtest_all(sys.argv[2])
    else:
        run()
