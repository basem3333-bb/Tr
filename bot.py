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
EXPIRY_MIN = 3
PAYOUT = 0.85
ZONE_MAX_DIST_ATR = 1.0  # أقصى بعد للإغلاق عن حافة المنطقة (بوحدة ATR دقيقة)، أبعد من كذا = ممنوع
MAX_DIST_PIPS = float(os.getenv("MAX_DIST_PIPS", "0.5"))   # أقصى بعد بالنقاط بين إغلاق شمعة التأكيد وحافة المنطقة
MIN_TOUCHES = int(os.getenv("MIN_TOUCHES", "3"))     # أقل عدد لمسات للمنطقة (3 افتراضيًا)
ZONE_TFS = ("15min", "1h")                           # مناطق من الفريمات الكبيرة فقط
MIN_SCORE = int(os.getenv("MIN_SCORE", "1"))         # أقل التقاء إضافي: لمسات 3+، منطقة H1، ذيل رفض، تداخل فريمين
REQUIRE_PATTERN = os.getenv("REQUIRE_PATTERN", "1") == "1"   # لازم شكل شمعة انعكاسي + شمعة تأكيد
ZONE_COOLDOWN_MIN = int(os.getenv("ZONE_COOLDOWN_MIN", "120"))  # نفس المنطقة ما تتنبّه مرتين خلال هالمدة
MAX_ZONE_WIDTH_PIPS = 8  # منطقة أعرض من كذا = مو دقيقة، تتجاهل
TOUCH_LOOKBACK = 3       # اللمس لازم يكون خلال آخر كم شمعة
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


HTF = {"15min": (900, 400), "1h": (3600, 300)}  # (tf بالثواني, عدد الشموع)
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
def ema(s, n): return s.ewm(span=n, adjust=False).mean()

def atr(df, n=14):
    pc = df["close"].shift()
    tr = pd.concat([df.high - df.low, (df.high - pc).abs(), (df.low - pc).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / n, adjust=False).mean()


# ------------- 3) PATTERNS -------------
def rsi(close, n=14):
    d = close.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, 1e-12))


def stoch_k(df, n=14):
    lo, hi = df.low.rolling(n).min(), df.high.rolling(n).max()
    return 100 * (df.close - lo) / (hi - lo).replace(0, 1e-12)


def adx(df, n=14):
    up, dn = df.high.diff(), -df.low.diff()
    pdm = up.where((up > dn) & (up > 0), 0.0)
    mdm = dn.where((dn > up) & (dn > 0), 0.0)
    tr = pd.concat([df.high - df.low, (df.high - df.close.shift()).abs(),
                    (df.low - df.close.shift()).abs()], axis=1).max(axis=1)
    a = tr.ewm(alpha=1 / n, adjust=False).mean().replace(0, 1e-12)
    pdi = 100 * pdm.ewm(alpha=1 / n, adjust=False).mean() / a
    mdi = 100 * mdm.ewm(alpha=1 / n, adjust=False).mean() / a
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, 1e-12)
    return dx.ewm(alpha=1 / n, adjust=False).mean()


# ---- مؤشرات إضافية (كل مؤشر يعطي تصويت: +1 صاعد، -1 هابط، 0 محايد) ----
REV_INDS = ["RSI", "Stoch", "StochRSI", "CCI", "Williams%R", "DeMarker", "Bollinger", "Keltner"]   # ارتداد
TREND_INDS = ["MACD", "EMA9/21", "PSAR", "SuperTrend", "Ichimoku", "Aroon", "Vortex", "AO", "Momentum", "Alligator"]  # اتجاه


def _smma(s, n):
    return s.ewm(alpha=1 / n, adjust=False).mean()


def _psar_dir(df, af0=0.02, af_max=0.2):
    h, l = df.high.values, df.low.values
    bull, sar, ep, af = True, l[0], h[0], af0
    for i in range(1, len(h)):
        sar = sar + af * (ep - sar)
        if bull:
            sar = min(sar, l[i - 1], l[i - 2] if i > 1 else l[i - 1])
            if l[i] < sar:
                bull, sar, ep, af = False, ep, l[i], af0
            elif h[i] > ep:
                ep, af = h[i], min(af + af0, af_max)
        else:
            sar = max(sar, h[i - 1], h[i - 2] if i > 1 else h[i - 1])
            if h[i] > sar:
                bull, sar, ep, af = True, ep, h[i], af0
            elif l[i] < ep:
                ep, af = l[i], min(af + af0, af_max)
    return 1 if bull else -1


def _supertrend_dir(df, n=10, mult=3.0):
    a, h, l, c = atr(df, n).values, df.high.values, df.low.values, df.close.values
    hl2 = (h + l) / 2
    ub, lb = hl2 + mult * a, hl2 - mult * a
    fu, fl, d = ub.copy(), lb.copy(), 1
    for i in range(1, len(c)):
        fu[i] = ub[i] if (ub[i] < fu[i - 1] or c[i - 1] > fu[i - 1]) else fu[i - 1]
        fl[i] = lb[i] if (lb[i] > fl[i - 1] or c[i - 1] < fl[i - 1]) else fl[i - 1]
        if d == 1 and c[i] < fl[i]: d = -1
        elif d == -1 and c[i] > fu[i]: d = 1
    return d


def indicator_votes(df):
    """تصويت كل مؤشر على آخر شمعة. للتسجيل والتحليل فقط (مو شروط دخول)."""
    df = df.tail(400).reset_index(drop=True)
    c, h, l = df.close, df.high, df.low
    last = df.iloc[-1]
    v = {}

    def put(name, fn):
        try:
            x = fn()
            v[name] = int(x) if x == x else 0
        except Exception:
            v[name] = 0

    sgn = lambda x: 1 if x > 0 else -1 if x < 0 else 0
    put("RSI", lambda: 1 if rsi(c).iloc[-1] < 35 else -1 if rsi(c).iloc[-1] > 65 else 0)
    put("Stoch", lambda: 1 if stoch_k(df).iloc[-1] < 20 else -1 if stoch_k(df).iloc[-1] > 80 else 0)

    def stochrsi():
        r = rsi(c); x = (r - r.rolling(14).min()) / (r.rolling(14).max() - r.rolling(14).min()).replace(0, 1e-12)
        return 1 if x.iloc[-1] < 0.2 else -1 if x.iloc[-1] > 0.8 else 0
    put("StochRSI", stochrsi)

    def cci():
        tp = ((h + l + c) / 3).tail(20)
        x = (tp.iloc[-1] - tp.mean()) / (0.015 * (tp - tp.mean()).abs().mean() + 1e-12)
        return 1 if x < -100 else -1 if x > 100 else 0
    put("CCI", cci)

    def willr():
        hh, ll = h.tail(14).max(), l.tail(14).min()
        x = -100 * (hh - c.iloc[-1]) / (hh - ll + 1e-12)
        return 1 if x < -80 else -1 if x > -20 else 0
    put("Williams%R", willr)

    def dem():
        dmax, dmin = (h - h.shift()).clip(lower=0), (l.shift() - l).clip(lower=0)
        a, b = dmax.rolling(14).mean(), dmin.rolling(14).mean()
        x = (a / (a + b + 1e-12)).iloc[-1]
        return 1 if x < 0.3 else -1 if x > 0.7 else 0
    put("DeMarker", dem)

    def boll():
        ma, sd = c.rolling(20).mean().iloc[-1], c.rolling(20).std().iloc[-1]
        return 1 if last.low <= ma - 2 * sd else -1 if last.high >= ma + 2 * sd else 0
    put("Bollinger", boll)

    def kelt():
        m, a = ema(c, 20).iloc[-1], atr(df).iloc[-1]
        return 1 if last.low <= m - 2 * a else -1 if last.high >= m + 2 * a else 0
    put("Keltner", kelt)

    def macd():
        m = ema(c, 12) - ema(c, 26)
        return sgn((m - ema(m, 9)).iloc[-1])
    put("MACD", macd)
    put("EMA9/21", lambda: sgn(ema(c, 9).iloc[-1] - ema(c, 21).iloc[-1]))
    put("PSAR", lambda: _psar_dir(df.tail(300)))
    put("SuperTrend", lambda: _supertrend_dir(df.tail(300)))

    def ichi():
        if len(df) < 80: return 0
        hi = lambda n: h.rolling(n).max(); lo = lambda n: l.rolling(n).min()
        ten, kij = (hi(9) + lo(9)) / 2, (hi(26) + lo(26)) / 2
        a, b = ((ten + kij) / 2).shift(26).iloc[-1], ((hi(52) + lo(52)) / 2).shift(26).iloc[-1]
        return 1 if c.iloc[-1] > max(a, b) else -1 if c.iloc[-1] < min(a, b) else 0
    put("Ichimoku", ichi)

    def aroon():
        w = df.tail(15)
        osc = 100 * (int(np.argmax(w.high.values)) - int(np.argmin(w.low.values))) / 14
        return 1 if osc > 50 else -1 if osc < -50 else 0
    put("Aroon", aroon)

    def vortex():
        tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1).rolling(14).sum()
        vp = (h - l.shift()).abs().rolling(14).sum() / tr
        vm = (l - h.shift()).abs().rolling(14).sum() / tr
        return sgn(vp.iloc[-1] - vm.iloc[-1])
    put("Vortex", vortex)

    def ao():
        m = (h + l) / 2
        return sgn((m.rolling(5).mean() - m.rolling(34).mean()).iloc[-1])
    put("AO", ao)
    put("Momentum", lambda: sgn(c.iloc[-1] - c.iloc[-11]))

    def gator():
        m = (h + l) / 2
        jaw, teeth, lips = (_smma(m, 13).shift(8).iloc[-1], _smma(m, 8).shift(5).iloc[-1],
                            _smma(m, 5).shift(3).iloc[-1])
        return 1 if lips > teeth > jaw else -1 if lips < teeth < jaw else 0
    put("Alligator", gator)
    return v


def wilson(w, n, z=1.96):
    """مجال الثقة لنسبة الفوز (لا تحكم على نسبة بدون مجالها)."""
    if n == 0: return 0.0, 1.0
    p = w / n
    d = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / d
    half = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5) / d
    return mid - half, mid + half


def indicators(df):
    """قيم المؤشرات عند آخر شمعة (للتسجيل والتقسيم في /stats، مو شروط دخول)."""
    c = df.close
    ma, sd = c.rolling(20).mean(), c.rolling(20).std()
    last = df.iloc[-1]
    return dict(rsi=float(rsi(c).iloc[-1]), stoch=float(stoch_k(df).iloc[-1]),
                adx=float(adx(df).iloc[-1]),
                bb_lo=float(ma.iloc[-1] - 2 * sd.iloc[-1]), bb_hi=float(ma.iloc[-1] + 2 * sd.iloc[-1]),
                low=float(last.low), high=float(last.high), hour=int(last.time.hour),
                votes=indicator_votes(df))


def patterns(df) -> list:
    """يرجع قائمة (اسم, اتجاه) حيث +1 صاعد و -1 هابط، لآخر شمعة مكتملة."""
    if len(df) < 3: return []
    c, p, pp = df.iloc[-1], df.iloc[-2], df.iloc[-3]
    body = lambda x: abs(x.close - x.open)
    rng = lambda x: max(x.high - x.low, 1e-9)
    bull = lambda x: x.close > x.open
    out = []
    # ابتلاعية
    if bull(c) and not bull(p) and c.close >= p.open and c.open <= p.close and body(c) > body(p):
        out.append(("ابتلاعية صاعدة", 1))
    if not bull(c) and bull(p) and c.close <= p.open and c.open >= p.close and body(c) > body(p):
        out.append(("ابتلاعية هابطة", -1))
    # Pin bar
    up_w = c.high - max(c.open, c.close)
    lo_w = min(c.open, c.close) - c.low
    if lo_w > 2 * body(c) and lo_w > 0.6 * rng(c): out.append(("بن بار صاعد", 1))
    if up_w > 2 * body(c) and up_w > 0.6 * rng(c): out.append(("بن بار هابط", -1))
    # Doji (محايد)
    if body(c) < 0.1 * rng(c): out.append(("دوجي", 0))
    # نجمة الصباح / المساء
    if not bull(pp) and body(p) < 0.3 * body(pp) and bull(c) and c.close > (pp.open + pp.close) / 2:
        out.append(("نجمة الصباح", 1))
    if bull(pp) and body(p) < 0.3 * body(pp) and not bull(c) and c.close < (pp.open + pp.close) / 2:
        out.append(("نجمة المساء", -1))
    return out


# ------------- 4) TREND (multi-timeframe) -------------
def resample(df, rule):
    d = df.set_index("time").resample(rule).agg(
        {"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
    return d.reset_index()

def trend(df) -> int:
    if len(df) < 55: return 0
    f, s = ema(df.close, 20).iloc[-1], ema(df.close, 50).iloc[-1]
    return 1 if f > s else -1 if f < s else 0

ARROW = {1: "صاعد 📈", -1: "هابط 📉", 0: "عرضي ➖"}


# ------------- 5) MARKET STATE (قراءة حركة السوق) -------------
def efficiency_ratio(s, n=20):
    """0..1: قريب من 1 = حركة اتجاهية نظيفة، قريب من 0 = تذبذب وضوضاء."""
    net = abs(s.iloc[-1] - s.iloc[-n])
    path = s.diff().abs().tail(n - 1).sum()
    return net / path if path else 0

def market_state(df):
    a = atr(df)
    vol_ratio = a.iloc[-1] / a.tail(100).mean()          # نشاط الحركة الحالي مقابل المعتاد
    er = efficiency_ratio(df.close)
    slope = (ema(df.close, 20).iloc[-1] - ema(df.close, 20).iloc[-6]) / a.iloc[-1]
    if vol_ratio < 0.6:
        state = "ميت"            # حركة ضعيفة، لا فرص
    elif er > 0.35:
        state = "اتجاهي"
    else:
        state = "متذبذب"
    return dict(state=state, vol=vol_ratio, er=er, slope=slope)


# ------------- 5b) ZONES (مناطق قوية من M15 وH1، الاتجاه ما يهم) -------------
SKIP_ROUND_ZONES = os.getenv("SKIP_ROUND_ZONES", "1") == "1"      # تجاهل المناطق اللي رقمها ينتهي بصفرين
ROUND_MODE = os.getenv("ROUND_MODE", "edge")                       # edge = حافة المنطقة رقمها مدور | contain = المنطقة تحتوي رقم مدور


def is_round_zone(z, pip):
    """رقم ينتهي بصفرين: 108.500 (ين، 3 خانات) أو 1.08500 (5 خانات)."""
    unit = pip / 10
    lo, hi = round(z["lo"] / unit), round(z["hi"] / unit)
    if ROUND_MODE == "contain":
        return -(-lo // 100) * 100 <= hi
    return lo % 100 == 0 or hi % 100 == 0


def find_zones(df, htf=None, pip=None):
    """مناطق من قمم/قيعان الفريمات الكبيرة اللي السعر انعكس منها MIN_TOUCHES مرات أو أكثر."""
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
                                          touches=len(group), tf=rule))
                    group = []
                if p is not None: group.append(p)
    return zones


def find_setup(df, zones, a, pip=None):
    """
    CALL: لمس دعم + شمعة صاعدة مؤكدة (جسم قوي، تقفل فوق المنطقة).
    PUT : لمس مقاومة + شمعة هابطة مؤكدة (جسم قوي، تقفل تحت المنطقة).
    يرجع (منطقة, اتجاه, بعد) أو None.
    """
    max_dist = MAX_DIST_PIPS * pip if pip else ZONE_MAX_DIST_ATR * a
    recent = df.tail(TOUCH_LOOKBACK)
    last = df.iloc[-1]
    rng = max(last.high - last.low, 1e-9)
    strong_body = abs(last.close - last.open) >= 0.5 * rng
    if not strong_body:
        return None
    best = None
    for z in zones:
        if pip and (z["hi"] - z["lo"]) > MAX_ZONE_WIDTH_PIPS * pip:
            continue
        if z["kind"] == "S":
            touched = (recent.low <= z["hi"]).any()
            broken = (recent.close < z["lo"] - 0.25 * a).any()
            confirmed = last.close > last.open and last.close >= z["hi"]
            dist = last.close - z["hi"]
            side = 1
        else:
            touched = (recent.high >= z["lo"]).any()
            broken = (recent.close > z["hi"] + 0.25 * a).any()
            confirmed = last.close < last.open and last.close <= z["lo"]
            dist = z["lo"] - last.close
            side = -1
        if not touched or broken or not confirmed:
            continue
        if dist > max_dist:
            continue                       # بعيد عن المنطقة => ممنوع
        if best is None or (z["touches"], -dist) > (best[0]["touches"], -best[2]):
            best = (z, side, dist)
    return best


# ------------- 6) SIGNAL (منطقة قوية + شكل شمعة + شمعة تأكيد + التقاء فني) -------------
def analyze(df, pip=None, htf=None, only_round=False, zones_pre=None) -> dict:
    """
    شروط الإشارة (كلها لازم):
      1) منطقة قوية من M15/H1 (لمسات متعددة) والسعر عندها
      2) لمس المنطقة + شمعة تأكيد قوية تقفل خارجها
      3) شكل شمعة انعكاسي (ابتلاعية / بن بار / نجمة) على الشمعة أو اللي قبلها
      4) التقاء فني إضافي >= MIN_SCORE
    اتجاه السوق (صاعد/هابط) ما هو شرط.
    """
    ms = market_state(df)
    h5 = htf["5min"] if htf and "5min" in htf else resample(df, "5min")
    h1 = htf["1h"] if htf and "1h" in htf else resample(df, "1h")
    t1, t5, th1 = trend(df), trend(h5), trend(h1)
    a = atr(df).iloc[-1]
    out = dict(price=df.close.iloc[-1], direction="WAIT", strength=0, reasons=[],
               m1=t1, m5=t5, h1=th1, zone=None, zdist=None, shape=[], score=0,
               zones=[], T=df.time.iloc[-1], **ms)
    if ms["state"] == "ميت":
        return out
    zones = zones_pre if zones_pre is not None else find_zones(df, htf, pip)
    out["all_zones"] = zones
    if SKIP_ROUND_ZONES and pip:
        zones = [z for z in zones if is_round_zone(z, pip) == only_round]
    out["zones"] = zones
    setup = find_setup(df, zones, a, pip)
    if not setup:
        return out
    z, side, dist = setup

    now_p = patterns(df)
    prev_p = patterns(df.iloc[:-1]) if len(df) > 4 else []
    if sum(d for _, d in now_p) * side < 0:
        return out                                   # شكل شمعة معاكس
    shape = [n for n, d in now_p if d == side] + [n + " (قبلها)" for n, d in prev_p if d == side]
    if REQUIRE_PATTERN and not shape:
        return out

    score, reasons = 0, [("لمس دعم" if side == 1 else "لمس مقاومة"),
                         "شمعة تأكيد " + ("صاعدة" if side == 1 else "هابطة")] + shape
    if z["touches"] >= 3:
        score += 1; reasons.append(f"{z['touches']} لمسات")
    if z["tf"] == "1h":
        score += 1; reasons.append("منطقة H1")
    rej = False
    for _, c in df.tail(TOUCH_LOOKBACK).iterrows():
        rg = max(c.high - c.low, 1e-9)
        wick = (min(c.open, c.close) - c.low) if side == 1 else (c.high - max(c.open, c.close))
        rej = rej or wick >= 0.5 * rg
    if rej:
        score += 1; reasons.append("ذيل رفض")
    if any(x is not z and x["kind"] == z["kind"] and x["tf"] != z["tf"]
           and x["lo"] <= z["hi"] and x["hi"] >= z["lo"] for x in zones):
        score += 1; reasons.append("تداخل فريمين")
    if score < MIN_SCORE:
        return out
    out.update(direction="CALL" if side == 1 else "PUT", strength=3 + score, reasons=reasons,
               zone=z, zdist=dist, shape=shape, score=score)
    try:
        out["ind"] = indicators(df)
    except Exception:
        pass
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
        "/analyze EURUSD : تحليل زوج الحين (مناطق، اتجاه، فيه فرصة أو لا)\n"
        "/analyze EURUSD otc : نفس الشي لزوج OTC\n"
        "/scan : فحص كل الأزواج وأقربها لفرصة\n"
        "/watch EURUSD : صفقة + لون الشمعة بعد كل شمعة جديدة على الزوج\n"
        "/unwatch EURUSD : إيقافها | /watch لوحدها تعرض القائمة\n"
        "/stats : نتائج التنبيهات الحقيقية (فوز/خسارة)\n"
        "/ind : أداء كل مؤشر (مع/ضد الصفقة) على الإشارات\n"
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
    elif cmd == "/watch":
        if len(parts) == 1:
            reply(chat_id, "أراقب كل شمعة جديدة في: " + (", ".join(_label(s) for s in sorted(WATCH)) or "ما فيه")
                  + "\nأضف: /watch EURUSD  أو  /watch EURUSD otc")
        else:
            sym = resolve_symbol(parts[1:])
            if sym not in SYMBOLS:
                reply(chat_id, "هذا الزوج مو في /pairs")
            else:
                WATCH.add(sym); save_state(True)
                reply(chat_id, f"👀 بأرسل لك لون الشمعة وصفقة بعد كل شمعة جديدة على {_label(sym)}.\nللإيقاف: /unwatch")
    elif cmd == "/unwatch":
        sym = resolve_symbol(parts[1:])
        if sym is None:
            WATCH.clear(); reply(chat_id, "أوقفت كل المراقبات")
        else:
            WATCH.discard(sym); reply(chat_id, f"أوقفت {_label(sym)}")
        save_state(True)
    elif cmd == "/stats":
        reply(chat_id, stats_report()[:3900])
    elif cmd == "/ind":
        reply(chat_id, ind_report()[:3900])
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


TFN = {"15min": "M15", "1h": "H1"}


def _label(sym):
    return sym.replace("_OTC", "") + (" (OTC)" if sym.endswith("_OTC") else " (سوق حقيقي)")


def ind_line(s):
    i, side = s["ind"], 1 if s["direction"] == "CALL" else -1
    vt = i.get("votes", {})
    rv = sum(vt.get(n, 0) for n in REV_INDS) * side
    tv = sum(vt.get(n, 0) for n in TREND_INDS) * side
    return (f"📊 RSI {i['rsi']:.0f} | ستوكاستك {i['stoch']:.0f} | ADX {i['adx']:.0f}\n"
            f"🧮 إجماع ارتداد {rv:+d}/{len(REV_INDS)} | اتجاه {tv:+d}/{len(TREND_INDS)} (+ = مع الصفقة)\n")


def fmt(sym, s, lag):
    pip = pip_size(sym)
    z = s["zone"]
    call = s["direction"] == "CALL"
    d = "أعلى 🟢 (CALL)" if call else "أقل 🔴 (PUT)"
    dc = dec(sym)
    return (f"⏱ M1 | {_label(sym)} | السعر {s['price']:.{dc}f}\n"
            f"اتجاه H1: {ARROW[s['h1']]} | اتجاه M5: {ARROW[s['m5']]} (معلومات مساعدة وليست شرط دخول)\n\n"
            f"🔔 توقع: السعر بعد {EXPIRY_MIN} دقائق {d} من سعر الدخول\n"
            f"المنطقة: {z['lo']:.{dc}f} – {z['hi']:.{dc}f} (عرض {(z['hi'] - z['lo']) / pip:.1f} نقطة) | منطقة {TFN.get(z['tf'], z['tf'])} | {z['touches']} لمسات\n"
            f"✅ لمس {'الدعم' if call else 'المقاومة'} + شمعة تأكيد | بعد {s['zdist'] / pip:.1f} نقطة عن الحافة\n"
            f"📌 {', '.join(s['reasons'])} | قوة {s['strength']}\n"
            + (ind_line(s) if s.get("ind") else "") +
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
    ms = market_state(df)
    age = (pd.Timestamp.now(tz="UTC") - df.time.iloc[-1]).total_seconds() - 60
    lines = [f"📊 {name} | السعر {px:.{dc}f}",
             f"الاتجاه: H1 {ARROW[trend(htf['1h'])]} | M15 {ARROW[trend(htf['15min'])]} | M1 {ARROW[trend(df)]}",
             f"حالة السوق: {ms['state']} (نشاط {ms['vol']:.2f}x) | عمر البيانات {max(age, 0):.0f}ث", ""]
    ci = candle_info(df.iloc[-1])
    lines.insert(3, f"آخر شمعة: {ci['icon']} {ci['name']} (جسم {ci['body']:.0%}) | آخر 5: "
                    + "".join(candle_info(x)["icon"] for _, x in df.tail(5).iterrows()))
    shown = {"داخل": [], "فوق": [], "تحت": []}
    for dist, where, z in items:
        if len(shown[where]) < 2:
            shown[where].append((dist, z))
    for dist, z in shown["داخل"]:
        lines.append(f"📍 داخل منطقة {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {z['touches']} لمسات)")
    for dist, z in shown["فوق"]:
        lines.append(f"🔴 مقاومة {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {z['touches']} لمسات) | {dist:.1f} نقطة فوقك")
    for dist, z in shown["تحت"]:
        lines.append(f"🟢 دعم {z['lo']:.{dc}f}–{z['hi']:.{dc}f} ({TFN[z['tf']]}، {z['touches']} لمسات) | {dist:.1f} نقطة تحتك")
    if not items:
        lines.append("ما فيه مناطق قوية قريبة حالياً")
    s = analyze(df, pip, htf)
    lines.append("")
    if s["direction"] != "WAIT":
        lines.append(f"🎯 فرصة الحين: {'CALL 🟢' if s['direction'] == 'CALL' else 'PUT 🔴'} | {', '.join(s['reasons'])} | قوة {s['strength']}")
        if zone_seen(sym, s["zone"], time.time()):
            lines.append("(نبهتك على هذي المنطقة قبل، ما أكرر)")
    elif ms["state"] == "ميت":
        lines.append("⏸ لا فرصة: السوق ميت (حركة ضعيفة)")
    elif items:
        lines.append(f"⏳ لا فرصة الحين: أقرب منطقة على بعد {items[0][0]:.1f} نقطة. أنتظر لمس + شكل شمعة + تأكيد.")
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
            lines.append(f"👀 {_label(sym)}: {near[0]:.1f} نقطة {near[1]} منطقة {TFN[near[2]['tf']]} ({near[2]['touches']} لمسات)")
        else:
            lines.append(f"➖ {_label(sym)}: ما في منطقة قريبة")
    lines.append("\nللتفاصيل: /analyze EURUSD")
    return "\n".join(lines)


# ------------- 7b) كل شمعة: لونها + ميل السوق + تتبع النتائج -------------
WATCH = set()                       # أزواج تبي عليها صفقة بعد كل شمعة (/watch)
WATCH_QUEUE, RESULT_QUEUE = [], []
PENDING = []                        # صفقات بانتظار انتهاء مدتها
STATS = {"cat": {}, "pair": {}, "recent": []}
STATE_FILE = os.getenv("STATE_FILE", "bot_state.json")
_last_save = [0.0]


def drain(q):
    items = q[:]
    del q[:len(items)]
    return items


def candle_info(c):
    """لون الشمعة وقوتها: خضراء/حمراء/دوجي + نسبة الجسم والذيول."""
    rng = max(c.high - c.low, 1e-12)
    body = abs(c.close - c.open) / rng
    if body < 0.1 or c.close == c.open:
        icon, name, col = "⚪", "دوجي", 0
    elif c.close > c.open:
        icon, name, col = "🟢", "خضراء", 1
    else:
        icon, name, col = "🔴", "حمراء", -1
    return dict(icon=icon, name=name, col=col, body=body,
                up=(c.high - max(c.open, c.close)) / rng, lo=(min(c.open, c.close) - c.low) / rng)


def lean_signal(df, htf, pip, s):
    """
    صفقة لكل شمعة: لو فيه إشارة منطقة نستخدمها، وإلا نحسب ميل بالتصويت
    (اتجاه M1/M15/H1، زخم أو ارتداد حسب حالة السوق، القرب من منطقة).
    هذا ميل إحصائي مو ضمان، ونتيجته الحقيقية تطلع في /stats.
    """
    ms = market_state(df)
    if s["direction"] != "WAIT":
        return dict(direction=s["direction"], cat="strict", label="إشارة قوية عند منطقة",
                    score=s["strength"], votes=s["reasons"], state=ms["state"])
    if ms["state"] == "ميت":
        return dict(direction="WAIT", cat=None, label="لا صفقة: السوق ميت (حركة ضعيفة)",
                    score=0, votes=[], state=ms["state"])
    info = candle_info(df.iloc[-1])
    h15 = htf["15min"] if htf and "15min" in htf else resample(df, "15min")
    h1 = htf["1h"] if htf and "1h" in htf else resample(df, "1h")
    votes = [("اتجاه M1", trend(df)), ("اتجاه M15", trend(h15)), ("اتجاه H1", trend(h1))]
    if info["body"] >= 0.5:
        votes.append(("زخم الشمعة", info["col"]) if ms["state"] == "اتجاهي"
                     else ("ارتداد بعد شمعة قوية", -info["col"]))
    px = df.close.iloc[-1]
    near = 0
    for z in s.get("zones", []):
        if z["hi"] - z["lo"] > MAX_ZONE_WIDTH_PIPS * pip:
            continue
        if z["kind"] == "S" and z["lo"] <= px and px - z["hi"] <= 3 * pip: near += 1
        if z["kind"] == "R" and px <= z["hi"] and z["lo"] - px <= 3 * pip: near -= 1
    if near:
        votes.append(("قرب دعم", 1) if near > 0 else ("قرب مقاومة", -1))
    votes = [(n, v) for n, v in votes if v]
    score = sum(v for _, v in votes)
    txt = [f"{n} {'↑' if v > 0 else '↓'}" for n, v in votes]
    n = abs(score)
    if n == 0:
        return dict(direction="WAIT", cat=None, label="متعادل: لا أفضلية واضحة", score=0, votes=txt, state=ms["state"])
    cat = "قوي" if n >= 4 else "متوسط" if n >= 2 else "ضعيف"
    return dict(direction="CALL" if score > 0 else "PUT", cat=cat, label=f"ميل {cat} (تصويت {score:+d})",
                score=score, votes=txt, state=ms["state"])


def fmt_watch(sym, df, lean, s):
    c = df.iloc[-1]
    info = candle_info(c)
    dc = dec(sym)
    hist = "".join(candle_info(x)["icon"] for _, x in df.tail(5).iterrows())
    head = (f"🕯 {_label(sym)} | شمعة {df.time.iloc[-1].strftime('%H:%M')} UTC: {info['icon']} {info['name']} "
            f"(جسم {info['body']:.0%}، ذيل علوي {info['up']:.0%}، سفلي {info['lo']:.0%})\n"
            f"آخر 5 شموع: {hist} | السعر {c.close:.{dc}f}\n"
            f"السوق: {lean['state']} | H1 {ARROW[s['h1']]} M5 {ARROW[s['m5']]} M1 {ARROW[s['m1']]}\n")
    if lean["direction"] == "WAIT":
        return head + f"⏸ {lean['label']}"
    d = "أعلى 🟢 (CALL)" if lean["direction"] == "CALL" else "أقل 🔴 (PUT)"
    out = head + f"🎯 صفقة: السعر بعد {EXPIRY_MIN} دقائق {d} | {lean['label']}\n📌 {'، '.join(lean['votes'])}"
    if lean["cat"] != "strict":
        out += "\n⚠️ ميل إحصائي بدون منطقة، قريب من 50/50. شوف /stats"
    return out


def trade_meta(sym, direction, s=None):
    """وسوم الصفقة للتقسيم في /stats: السوق، القوة، اللمسات، المنطقة، مع/ضد H1."""
    m = {"السوق": "OTC" if sym.endswith("_OTC") else "حقيقي"}
    if s:
        h1 = s.get("h1", 0)
        m["H1"] = "مع H1" if (h1 > 0 and direction == "CALL") or (h1 < 0 and direction == "PUT") \
            else "ضد H1" if h1 else "H1 عرضي"
        if s.get("zone"):
            m["قوة"] = str(s["strength"])
            m["لمسات"] = str(min(s["zone"]["touches"], 5)) + ("+" if s["zone"]["touches"] >= 5 else "")
            m["منطقة"] = s["zone"]["tf"]
        ind = s.get("ind")
        if ind:
            side = 1 if direction == "CALL" else -1
            vt = ind.get("votes", {})
            for name, x in vt.items():
                m["مؤشر:" + name] = {1: "مع", -1: "ضد", 0: "محايد"}[x * side]
            rv = sum(vt.get(n, 0) for n in REV_INDS) * side
            tv = sum(vt.get(n, 0) for n in TREND_INDS) * side
            m["إجماع ارتداد"] = "مع 3+" if rv >= 3 else "ضد 3+" if rv <= -3 else "متعادل"
            m["إجماع اتجاه"] = "مع 4+" if tv >= 4 else "ضد 4+" if tv <= -4 else "متعادل"
            m["ADX"] = "عرضي <20" if ind["adx"] < 20 else "متوسط 20-30" if ind["adx"] < 30 else "قوي 30+"
            h = ind["hour"]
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


def track_and_watch(sym, df, htf, pip, s):
    settle_for(sym, df)
    lean = lean_signal(df, htf, pip, s)
    if lean["cat"] not in (None, "strict"):                      # إشارات المنطقة تتسجل لما تنرسل فعلاً
        register_trade(sym, lean["direction"], df.close.iloc[-1], df.time.iloc[-1], lean["cat"], sym in WATCH)
    if sym in WATCH:
        WATCH_QUEUE.append(fmt_watch(sym, df, lean, s))


def ind_report():
    """نسبة الفوز لكل مؤشر: لما يكون مع الصفقة مقابل ضدها (إشارات المنطقة فقط)."""
    be = 1 / (1 + PAYOUT)
    seg = STATS.get("seg", {})
    def cell(dim, lab):
        e = seg.get(f"strict|{dim}|{lab}")
        n = (e["w"] + e["l"]) if e else 0
        if n == 0:
            return "—"
        lo, hi = wilson(e["w"], n)
        mk = "🔸" if n < 50 else "✅" if lo > be else "❌" if hi < be else "➖"
        return f"{mk}{e['w'] / n:.0%}({n})"
    lines = ["🧪 أداء المؤشرات على إشارات المنطقة", f"نقطة التعادل {be:.1%}",
             "✅ فوق التعادل بثقة | ❌ تحته بثقة | ➖ غير حاسم | 🔸 عينة صغيرة", ""]
    lines.append("— ارتداد —")
    for n in REV_INDS:
        lines.append(f"{n}: مع {cell('مؤشر:' + n, 'مع')} · ضد {cell('مؤشر:' + n, 'ضد')}")
    lines.append("— اتجاه —")
    for n in TREND_INDS:
        lines.append(f"{n}: مع {cell('مؤشر:' + n, 'مع')} · ضد {cell('مؤشر:' + n, 'ضد')}")
    lines.append("— الإجماع —")
    lines.append(f"ارتداد: مع {cell('إجماع ارتداد', 'مع 3+')} · ضد {cell('إجماع ارتداد', 'ضد 3+')}")
    lines.append(f"اتجاه: مع {cell('إجماع اتجاه', 'مع 4+')} · ضد {cell('إجماع اتجاه', 'ضد 4+')}")
    lines.append("\n⚠️ 18 مؤشر = بعضها يطلع ✅ بالصدفة. اعتمد بس على اللي يثبت مرتين على فترتين مختلفتين.")
    return "\n".join(lines)


def stats_report():
    be = 1 / (1 + PAYOUT)
    lines = ["📈 نتائج حقيقية من التنبيهات", f"نقطة التعادل {be:.1%} (عائد {PAYOUT:.0%})", ""]
    tw = tl = 0
    for key, label in (("strict", "إشارات المنطقة"), ("قوي", "ميل قوي"), ("متوسط", "ميل متوسط"), ("ضعيف", "ميل ضعيف"), ("shadow", "ظل: مناطق مدورة (متجاهلة)")):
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
            if dim.startswith(("مؤشر:", "إجماع")):
                continue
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
            json.dump({"stats": STATS, "watch": sorted(WATCH)}, f, ensure_ascii=False)
    except Exception as e:
        print("save خطأ:", e)


def load_state():
    try:
        with open(STATE_FILE) as f:
            d = json.load(f)
        STATS.update(d.get("stats", {}))
        WATCH.update(d.get("watch", []))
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
            track_and_watch(sym, df, htf, pip, s)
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


def run():
    done_minute = {}
    load_state()
    for p in os.getenv("WATCH_PAIRS", "").split(","):
        if p.strip():
            WATCH.add(p.strip())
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
        for _, sym, s, lag in pick_alerts(found):
            send(fmt(sym, s, lag))
            register_trade(sym, s["direction"], s["price"], s["T"], "strict", True,
                           meta=trade_meta(sym, s["direction"], s))
        for m in drain(WATCH_QUEUE):
            notify(m)
        for m in drain(RESULT_QUEUE):
            if STATE["alerts"]:
                notify(m)
        save_state()
        print(f"Scan complete: checked={checked}, errors={errors}, signals={len(found)}")
        time.sleep(max(1, 60 - time.time() % 60 + 3))


# ------------- 9) BACKTEST -------------
WARMUP = 3100  # شموع التسخين (عشان H1 وEMA50)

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
