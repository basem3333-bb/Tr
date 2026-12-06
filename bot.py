import os
import json
import math
import numpy as np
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
# قائمة أزواج OTC التي أرسلها المستخدم من قائمة Pocket Option.
# وجود الزوج هنا لا يعني أن OTCharts يوفّر له بيانات؛ نعتمد فقط الأزواج
# التي تظهر فعلياً في كتالوج OTCharts للحساب.
OTC_BASES = [
    "AUDCAD", "AUDUSD", "BHDCNY", "CHFJPY", "EURRUB", "EURTRY",
    "EURUSD", "KESUSD", "NGNUSD", "OMRCNY", "SARCNY", "USDARS",
    "USDBDT", "USDCAD", "USDCHF", "USDCOP", "USDMXN", "USDMYR",
    "USDRUB", "ZARUSD", "CADCHF", "USDINR", "USDPKR", "AUDJPY",
    "CHFNOK", "EURJPY", "USDCLP", "TNDUSD", "YERUSD", "LBPUSD",
]
SYMBOLS = dict(REAL)
for _b in OTC_BASES:
    # لا نستخدم سعر الزوج العادي كبديل عن OTC.
    SYMBOLS[_b + "_OTC"] = "otc:" + _b.lower() + "_otc"

_cache = {}


def get_data(symbol, interval="5m", period="30d", ttl=120):
    if symbol.startswith("otc:"):
        return otc_get(symbol, interval)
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


# ---------- بيانات OTC الفعلية من OTCharts (مزوّد مستقل وغير رسمي) ----------
# يقرأ الأسعار فقط. لازم المتغير OTCHARTS_API_KEY في Railway. بدونه يبقى البديل التقريبي.
# الخطة المجانية (حسب صفحة المزوّد الحالية): كتاب واحد تختاره، خمس أدوات، 200 طلب في أول شهر.
OTC_DEFAULT_WATCH = ["AUDCAD", "AUDUSD", "CHFJPY", "EURUSD", "USDCAD",
                    "USDCHF", "AUDJPY", "EURJPY", "CADCHF", "USDMXN"]
_otc = {"client": None, "ok": None, "err": "", "m1": {}, "calls": [], "raw": "", "offset": None,
        "cat_t": 0.0, "open": [], "usage": None, "key_info": ""}
_FATAL = ("AuthError", "PlanError", "QuotaExceeded", "HouseBusy", "TooManyStreams")


def otc_enabled():
    return _otc["ok"] is True


_OTC_ENV_NAMES = {"OTCHARTS_API_KEY", "OTCHARTS_KEY", "OTCHARTS_APIKEY", "OTC_API_KEY", "OTCHARTS_TOKEN"}


def otc_env():
    """يبحث عن المفتاح بأسماء متقاربة (مسافات/حروف صغيرة). يرجع (القيمة، أسماء ظاهرة فيها OTC).
    الأسماء وأطوال القيم فقط، ولا تُعرض القيم أبداً."""
    found, seen = "", []
    for name, value in os.environ.items():
        if "OTC" in name.upper():
            seen.append(f"{name!r} (طول القيمة {len(value)})")
        if name.strip().upper() in _OTC_ENV_NAMES and value.strip() and not found:
            found = value
    return found, seen


def otc_init():
    raw, seen = otc_env()
    key = raw.strip().strip("'\"").strip()
    if not key:
        _otc.update(ok=False, err="ما فيه OTCHARTS_API_KEY" +
                    (" | المتغيرات اللي أشوفها فيها OTC: " + ", ".join(seen) if seen
                     else " | ما أشوف أي متغير اسمه فيه OTC، يعني Railway ما سلّمه لهذي الخدمة"))
        return False
    os.environ["OTCHARTS_API_KEY"] = key       # الاسم الصحيح + نظّفنا المسافات/علامات الاقتباس
    notes = []
    if key != raw:
        notes.append("كان فيه مسافة أو علامة اقتباس زائدة (نُظّفت)")
    if not key.startswith("otc_"):
        notes.append("القيمة ما تبدأ بـ otc_live_ (غالباً ليست المفتاح الكامل)")
    _otc["key_info"] = f"طول المفتاح {len(key)} حرف" + (" | " + " | ".join(notes) if notes else "")
    try:
        from otcharts import Client
        _otc["client"] = Client()
        _otc["ok"] = True
    except Exception as e:
        _otc.update(ok=False, err=f"{type(e).__name__}: {e}")
        return False
    for b in OTC_BASES:
        SYMBOLS[b + "_OTC"] = "otc:" + b + "_otc"
    return True


def _g(o, *names):
    for n in names:
        if isinstance(o, dict) and n in o:
            return o[n]
        if hasattr(o, n):
            return getattr(o, n)
    return None


def otc_err_text(e):
    n = type(e).__name__
    if n == "AuthError":
        return ("المفتاح مرفوض (AuthError). تأكد أن OTCHARTS_API_KEY في Railway هو المفتاح الكامل "
                "(otc_live_...) بدون مسافات أو علامات اقتباس، وأنه ما انلغى (إعادة ضبط كلمة المرور "
                "تلغي كل المفاتيح). المفتاح يظهر مرة وحدة فقط، فلو شكيت فيه أنشئ مفتاحاً جديداً.")
    if n == "PlanError":
        return ("خطتك ما تفتح هذا الزوج أو هذا الكتاب (PlanError). تأكد من اختيار Pocket Option "
                f"كالكتاب، وأن الزوج ضمن الأدوات العشر المسموحة في اشتراكك. ({e})")
    if n == "QuotaExceeded":
        return "خلصت طلبات خطتك (QuotaExceeded). تتجدد حسب خطتك، أو رقّ الخطة. اكتب /otcusage."
    if n == "HouseBusy":
        return "خدمة OTCharts مشغولة الحين (HouseBusy). جرّب بعد دقيقة."
    if isinstance(e, RuntimeError):
        return str(e)
    return f"{n}: {e}"


def otc_usage(force=False):
    """استهلاك الخطة. هذا الاستدعاء مجاني عند المزوّد (ما يُحسب من الطلبات)."""
    c = _otc.get("usage")
    if c and not force and time.time() - c[0] < 20:
        return c[1]
    u = _otc["client"].usage()
    _otc["usage"] = (time.time(), u)
    return u


def _otc_call(fn, *a, **k):
    now = time.time()
    _otc["calls"] = [t for t in _otc["calls"] if now - t < 7 * 86400]
    rem = None
    try:
        rem = _g(otc_usage(), "remaining")
    except Exception as e:
        if type(e).__name__ == "AuthError":
            raise
    if rem is not None:
        if rem <= 2:
            raise RuntimeError(f"باقي {rem} طلب فقط في خطتك. وقفنا عشان ما تنتهي. /otcusage")
    elif len(_otc["calls"]) >= int(_settings.get("otc_quota", 200)) - 5:
        raise RuntimeError("اقتربنا من حد الطلبات (تقدير محلي). /otcquota لتعديله")
    _otc["calls"].append(now)
    _otc["usage"] = None   # يُحدَّث عند الطلب التالي
    return fn(*a, **k)


def _otc_ts(v):
    if isinstance(v, (int, float, np.integer, np.floating)):
        return pd.to_datetime(float(v), unit="ms" if v > 1e11 else "s", utc=True)
    t = pd.Timestamp(v)
    return t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")


def otc_fetch_m1(sym, force=False):
    """شموع M1 لزوج OTC (طلب واحد، يُخزَّن 30 ثانية)، بفهرس UTC الحقيقي."""
    c = _otc["m1"].get(sym)
    now = time.time()
    if c and not force and now - c[0] < 30:
        return c[1].copy()
    pid = sym[4:]
    bars, last_err = None, None
    for lim in (1000, 300):
        try:
            bars = _otc_call(_otc["client"].candles, "otc", pid, tf=60, limit=lim)
            break
        except Exception as e:
            last_err = e
            if type(e).__name__ in _FATAL or isinstance(e, RuntimeError):
                raise RuntimeError(otc_err_text(e)) from e   # لا نعيد المحاولة ونحرق الطلبات
    if bars is None:
        raise RuntimeError("تعذّر جلب شموع OTC: " + otc_err_text(last_err))
    bars = list(bars)
    if bars:
        _otc["raw"] = repr(bars[-1])[:300]
    rows = []
    for b in bars:
        t, o, h, l, cl = (_g(b, "time", "t", "ts", "timestamp"), _g(b, "open", "o"),
                          _g(b, "high", "h"), _g(b, "low", "l"), _g(b, "close", "c"))
        if None in (t, o, h, l, cl):
            continue
        rows.append((_otc_ts(t), float(o), float(h), float(l), float(cl)))
    if not rows:
        raise RuntimeError("OTCharts رجّع شموع بدون حقول open/high/low/close (جرّب /otctest)")
    df = (pd.DataFrame(rows, columns=["ts", "Open", "High", "Low", "Close"])
          .drop_duplicates("ts").sort_values("ts"))
    diff = (df["ts"].iloc[-1] - pd.Timestamp.now(tz="UTC")).total_seconds() / 3600
    # ساعة Pocket Option متقدمة ساعتين عن UTC (يُكتشف تلقائياً، وإلا القيمة المضبوطة)
    if abs(diff - 2) <= 0.75:
        off = 2
    elif abs(diff) <= 0.75:
        off = 0
    else:
        off = int(_settings.get("otc_offset_h", 2))
    _otc["offset"] = off
    df["ts"] = df["ts"] - pd.Timedelta(hours=off)
    df = df.set_index("ts")
    df.index = pd.DatetimeIndex(df.index)
    _otc["m1"][sym] = (now, df)
    return df.copy()


def otc_get(sym, interval):
    m1 = otc_fetch_m1(sym)
    rule = {"5m": "5min", "1h": "1h", "1d": "1D"}.get(interval)
    if rule is None:
        return m1
    return m1.resample(rule).agg({"Open": "first", "High": "max", "Low": "min",
                                  "Close": "last"}).dropna()


def local_zones(name):
    """مناطق OTC من قمم/قيعان M5 في النافذة المتاحة فقط (بدون تاريخ أطول)."""
    m5 = get_data(SYMBOLS[name], "5m")
    if len(m5) < 40:
        return []
    pip = pip_of(name)
    groups, grp = [], []
    for x in sorted(pivots(m5, 3)):
        if grp and x - grp[0] > 3 * pip:
            groups.append(grp)
            grp = [x]
        else:
            grp.append(x)
    if grp:
        groups.append(grp)
    zones = []
    for g in groups:
        if len(g) < 2:
            continue
        half = min(max((max(g) - min(g)) / 2, pip), _settings.get("zone_pips", 6) / 2 * pip)
        c = sum(g) / len(g)
        zones.append({"low": c - half, "high": c + half, "strength": len(g),
                      "kind": "منطقة محلية (آخر شموع)"})
    return zones


def otc_watch():
    # نلتزم بالعشرة التي اختارها المستخدم؛ كتالوج المزوّد يستخدم للتحقق
    # من التوفر الفعلي ولا يوسّع قائمة المتابعة تلقائياً.
    mine = [x for x in _settings.get("otc_watch", []) if x in OTC_BASES]
    return mine if mine else OTC_DEFAULT_WATCH


def otc_refresh_catalog(force=False):
    """يقرأ الأدوات المفتوحة في خطتك (وعوائدها إن أعطتها الخطة)."""
    if not otc_enabled() or (not force and time.time() - _otc["cat_t"] < 6 * 3600):
        return 0
    cat = list(_otc_call(_otc["client"].symbols, "otc"))
    _otc["cat_t"] = time.time()
    got, openb = 0, []
    for it in cat:
        sym, pay = _g(it, "symbol"), _g(it, "payout")
        if not sym:
            continue
        base = re.sub(r"[^A-Z]", "", str(sym).upper())
        if base.endswith("OTC"):
            base = base[:-3]
        if base in OTC_BASES:
            openb.append(base)
        name = base + "_OTC"
        if pay is not None and name in SYMBOLS:
            v = float(pay)
            v = v / 100 if v > 1 else v
            if 0.3 <= v <= 1:
                _settings.setdefault("payouts", {})[name] = v
                got += 1
    _otc["open"] = openb
    if got:
        save_settings()
    return got


def otc_setup_text():
    return ("📡 بيانات OTC الفعلية غير مفعّلة: " + _otc["err"] + "\n"
            "1) أنشئ مفتاحاً في حسابك على otcharts.com (يظهر مرة وحدة. لا ترسله لي ولا تحطه في GitHub).\n"
            "2) في حسابك اختر Pocket Option كالكتاب (الخطة المجانية تفتح كتاباً واحداً).\n"
            "3) في Railway: افتح الخدمة Tr ← تبويب Variables ← New Variable، "
            "الاسم OTCHARTS_API_KEY والقيمة المفتاح الكاملة. (مو في Shared Variables، "
            "ولا يشتغل إلا بعد ما تضغط Deploy على التغيير.)\n"
            "4) تأكد أن requirements.txt فيه otcharts.\n"
            "لين تسوي هذا، أزواج OTC تستخدم الزوج الحقيقي كبديل تقريبي.")


def otc_scan():
    try:
        otc_refresh_catalog()
    except Exception as e:
        return "⚠️ " + otc_err_text(e)
    out, quiet = [], []
    for b in otc_watch():
        n = b + "_OTC"
        try:
            s, txt, _ = analyze(n)
            a = m1_analyze(n)
        except Exception as e:
            out.append(f"⚠️ {n}: {e}")
            if "باقي" in str(e) or "اقتربنا" in str(e) or "مرفوض" in str(e):
                break          # لا نكمل ونحرق طلبات على خطأ ثابت
            continue
        if s:
            out.append(txt)
        if a and a["tradable"]:
            out.append(m1_text(a))
        if not s and not (a and a["tradable"]):
            quiet.append(f"{n}: لا إشارة" + (f" (M1: {a['why']})" if a and a["why"] else ""))
    head = f"📡 فحص OTC الفعلي ({', '.join(otc_watch())})"
    return head + "\n\n" + "\n\n".join(out + (["\n".join(quiet)] if quiet else []))


def otc_usage_text():
    lines = [f"طلبات هذا البوت (تقدير محلي، آخر 7 أيام): {len(_otc['calls'])}"]
    try:
        u = otc_usage(force=True)
        lines.append(f"حسب OTCharts: استُخدم {_g(u, 'used')} من {_g(u, 'quota')} "
                     f"({_g(u, 'quota_per') or '-'}) | المتبقي {_g(u, 'remaining')}")
        rs = _g(u, "resets")
        if rs:
            lines.append("يتجدد/ينتهي: " + str(pd.to_datetime(float(rs), unit="s", utc=True))[:16] + " UTC")
        lines.append("قراءة الاستهلاك مجانية ولا تُحسب من طلباتك.")
    except Exception as e:
        lines.append("تعذّر قراءة الاستخدام: " + otc_err_text(e))
    return "\n".join(lines)


def otc_test_text(base):
    n = base + "_OTC"
    lines = [f"🔧 فحص OTCharts | {n}", "المفتاح: " + (_otc["key_info"] or "-")]
    try:   # فحص المفتاح أولاً بالاستدعاء المجاني
        u = otc_usage(force=True)
        lines.append(f"✅ المفتاح مقبول | المتبقي {_g(u, 'remaining')} من {_g(u, 'quota')}")
    except Exception as e:
        lines.append("❌ " + otc_err_text(e))
        return "\n".join(lines)
    df = otc_fetch_m1(SYMBOLS[n], force=True)
    ts = df.index[-1]
    age = (pd.Timestamp.now(tz="UTC") - ts).total_seconds()
    lines += [f"عدد شموع M1: {len(df)}",
              f"آخر شمعة (UTC بعد التصحيح): {ts.strftime('%H:%M')} | عمرها {age:.0f} ثانية",
              f"فرق الساعة المطبّق: {_otc['offset']} ساعة",
              f"آخر سعر OTC: {fmt(float(df['Close'].iloc[-1]), n)}",
              f"عيّنة خام: {_otc['raw']}"]
    try:
        ref = get_data(REAL[base], "1m", "1d", ttl=30)
        rp = float(ref["Close"].iloc[-1])
        diff = (float(df["Close"].iloc[-1]) - rp) / pip_of(n)
        lines.append(f"سعر الزوج الحقيقي: {fmt(rp, n)} (فرق OTC عنه: {diff:+.1f} نقطة)")
    except Exception:
        lines.append("تعذّرت مقارنة سعر الزوج الحقيقي.")
    if age > 600:
        lines.append("⚠️ آخر شمعة قديمة: الزوج قد يكون مغلقاً أو الساعة غير مضبوطة (/otcoffset).")
    return "\n".join(lines)


otc_init()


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
    if otc_enabled() and name.endswith("_OTC"):
        z = local_zones(name)
    else:
        z = find_zones(*htf_frames(name), pip=pip_of(name))
    _zcache[name] = (now, z)
    return z


def all_zones(name, price, asof=None):
    if otc_enabled() and name.endswith("_OTC"):
        return local_zones(name) + round_zones(price, name)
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
    edge = _settings.get("edge_pips", 1) * pip_of(name)
    for z in htf + round_zones(r["Close"], name):
        if z["strength"] < zmin:
            continue  # نتجاهل المناطق الأضعف من الحد المطلوب
        # الدخول عند الحافة: CALL قرب الحافة العلوية (يدخل السعر الدعم من فوق)،
        # وPUT قرب الحافة السفلية (يدخل السعر المقاومة من تحت)
        if (bull and r["Low"] <= z["high"] and r["Close"] >= z["low"]
                and ((abs(r["Close"] - z["high"]) <= edge + 1e-9) if edge > 0
                     else r["Close"] <= z["high"] + prox)):
            if not use_trend or trend == "up":
                return "CALL", z
        if (bear and r["High"] >= z["low"] and r["Close"] <= z["high"]
                and ((abs(r["Close"] - z["low"]) <= edge + 1e-9) if edge > 0
                     else r["Close"] >= z["low"] - prox)):
            if not use_trend or trend == "down":
                return "PUT", z
    return None, None


def zone_text(z, price, name):
    c = (z["low"] + z["high"]) / 2
    if z["low"] <= price <= z["high"]:
        near = min(price - z["low"], z["high"] - price) / pip_of(name)
        where = f"السعر داخل المنطقة ({near:.1f} نقطة من أقرب حافة)"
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
    if name.endswith("_OTC") and otc_enabled():
        return ("\n📡 بيانات OTC الفعلية من OTCharts (مزوّد مستقل غير رسمي، ودقتها غير مؤكدة): "
                "قارن السعر بشارت المنصة قبل الدخول. المناطق من آخر شموع متاحة + الأرقام 00/50.")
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
    nb, nk, ninfo = news_gate(name)
    if s:
        _diag_c["signals"] += 1
    if s and nb:
        _diag_c["news"] += 1
        return None, (f"{head}\n⛔ فيه إشارة فنية لكن لا صفقة بسبب خبر قوي:\n{ninfo}{tail}"), r, None
    if s and not nk:
        tail += f"\n{ninfo} (لا تدخل قبل ما تتأكد من الأخبار بنفسك)"
    if s:
        cancel, note = live_note(name, s, z)
        if cancel:
            _diag_c["live"] += 1
            return None, f"{head}\n{cancel}{tail}", r, None
        tail = note + tail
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
               else "النمط مو عند حافة منطقة دعم/مقاومة قوية")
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
    prefetch("1m", "1d", 45)
    prefetch("5m", "30d", 60)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    items = collect_signals(ttl=120)
    if not items:
        return "🔍 لا توجد إشارات الآن على أي زوج. الشروط الثلاثة (ترند + منطقة + شمعة) لم تتحقق معاً."
    return "\n\n".join(group_message(g) for g in cluster_signals(items))


def m5_report():
    """يفحص آخر شمعة M5 مغلقة للأزواج العادية وOTC المتاحة من OTCharts."""
    prefetch("1m", "1d", 45)
    prefetch("5m", "30d", 60)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    otc_names = [b + "_OTC" for b in otc_watch()] if otc_enabled() else []
    names = list(REAL) + otc_names
    rows, signals, errors, no_data = [], [], 0, 0
    for name in names:
        try:
            sig, txt, candle, zone = _analyze(name, ttl=45)
            if candle is None:
                no_data += 1
                continue
            if name.endswith("_OTC"):
                closed_at = candle["ts"] + pd.Timedelta(minutes=5)
                age = (pd.Timestamp.now(tz="UTC") - closed_at).total_seconds()
                if age < 0 or age > 600:
                    no_data += 1
                    rows.append(f"⚠️ {name}: شمعة OTC غير مكتملة أو بيانات قديمة")
                    continue
            if sig:
                signals.append({"name": name, "sig": sig, "txt": txt,
                                "r": candle, "z": zone})
            else:
                rows.append(f"⚪ {name}: انتظار — لا تتوفر شروط دخول مكتملة")
        except Exception as e:
            errors += 1
            rows.append(f"🔴 {name}: تعذّر الفحص ({type(e).__name__})")
    head = (
        "📊 تقرير التحليل الفني M5 — قراءة الشموع المغلقة\n"
        f"الأزواج العادية: {len(REAL)} | أزواج OTC: {len(otc_names)} | "
        f"بيانات مقروءة: {len(names)-no_data-errors} | بيانات ناقصة: {no_data} | أخطاء: {errors}\n"
        "⏱️ القراءة تتم بعد إغلاق شمعة الخمس دقائق\n"
        + ("📡 OTC: شموع M1 من OTCharts جُمعت إلى M5؛ لا تُستبدل بأسعار Yahoo.\n"
           if otc_names else "⚠️ OTC غير مفحوص: تحقق من ربط OTCharts ومفتاحه.\n")
        + "━━━━━━━━━━━━━━━━━━"
    )
    if not signals:
        return head + "\n🔍 لا توجد صفقة مستوفية للشروط الآن.\nالقرار: انتظار — لا يتم إجبار البوت على إعطاء صفقة."
    signals.sort(key=lambda x: (x["z"]["strength"], x["r"]["ts"]), reverse=True)
    best = signals[0]
    return (head + f"\n🎯 أفضل فرصة حالياً: {best['name']} — {best['sig']}\n"
            f"عدد الإشارات المستوفية: {len(signals)}\n\n{best['txt']}\n"
            "⚠️ هذه إشارة تحليلية وليست ضماناً للربح. تحقق من تطابق السعر "
            "والشمعة مع المنصة قبل الدخول.")


def m5_loop():
    """إرسال تقرير واحد بعد كل إغلاق M5 للمشتركين."""
    time.sleep(15)
    last_slot = None
    while True:
        now = time.time()
        next_slot = (int(now // 300) + 1) * 300 + ALERT_DELAY
        time.sleep(max(1, next_slot - now))
        slot = int(time.time() // 300)
        if slot == last_slot:
            continue
        last_slot = slot
        if not _subs:
            continue
        try:
            otc_m5_alert_pass()
        except Exception:
            pass
        if not _settings.get("m5_report", False):
            continue
        try:
            report = m5_report()
            for chat_id in list(_subs):
                try:
                    send(chat_id, report)
                except Exception:
                    pass
        except Exception:
            continue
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


def journal_stats(chat_id, kind=None):
    j = jget(chat_id)
    allt = j["trades"]
    title = "📒 دفتر صفقاتك (Demo)"
    if kind == "otc":
        t = [x for x in allt if "OTC" in x.get("pair", "")]
        title += " | OTC فقط"
    elif kind == "real":
        t = [x for x in allt if "OTC" not in x.get("pair", "")]
        title += " | الأزواج العادية فقط"
    else:
        t = allt
    n = len(t)
    if n == 0:
        return (f"{title}\nما فيه صفقات هنا. بعد كل صفقة Demo اكتب /win أو /loss "
                "مع الزوج وعائدها: /win AUDCHF_OTC 38")
    default = j.get("payout", PAYOUT)
    pays = [x.get("p", default) for x in t]
    w = sum(1 for x in t if x["r"] == "W")
    l = n - w
    be = sum(1 / (1 + p) for p in pays) / n
    profit = sum((p if x["r"] == "W" else -1) for x, p in zip(t, pays))
    lo, hi = wilson(w, n)
    if lo > be:
        verdict = "✅ فوق التعادل بثقة إحصائية"
    elif hi < be:
        verdict = "❌ تحت التعادل بثقة إحصائية"
    else:
        verdict = "⚪ غير حاسم: العينة صغيرة أو النتيجة قريبة من التعادل"
    target = min(0.95, be + 0.04)
    last = "".join("✅" if x["r"] == "W" else "❌" for x in t[-10:])
    return (f"{title}\n"
            f"صفقات: {n} | فوز: {w} | خسارة: {l}\n"
            f"نسبتك: {w / n:.1%} | التعادل (حسب عائد كل صفقة): {be:.1%}\n"
            f"مجال الثقة 95%: {lo:.1%} إلى {hi:.1%}\n"
            f"صافي بوحدات الرهان: {profit:+.1f}\n{verdict}\n"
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
    nb, nk, ninfo = news_gate(name)
    if nb:
        return None, head + f"\n\n⛔ فيه إشارة نفسية لكن لا صفقة بسبب خبر قوي:\n{ninfo}" + tail
    if not nk:
        tail += f"\n{ninfo} (لا تدخل قبل ما تتأكد من الأخبار بنفسك)"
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


_diag = {}
_diag_c = {"signals": 0, "news": 0, "live": 0}
_heartbeat = {"t": 0.0, "err": None}


def diag_text(chat_id):
    load_news()
    now = time.time()
    lines = ["🩺 تشخيص التنبيهات"]
    lines.append("مشترك: " + ("نعم ✅" if chat_id in _subs else "لا ⛔ (اكتب /alerts on)"))
    src = allowed_sources()
    gate = _settings.get("gate", True)
    lines.append("البوابة: " + ("مفعّلة" if gate else "مطفأة") +
                 f" | الاستراتيجيات المسموحة: {', '.join(sorted(src)) or 'لا شيء'}")
    good = _news.get("good", 0)
    nk = good and now - good < 6 * 3600
    lines.append("الأخبار: " + (f"محمّلة ({len(_news.get('events', []))} حدث)" if nk
                               else "⚠️ تعذّر تحميلها") +
                 (" | تُرسل التنبيهات حتى لو غير معروفة" if _settings.get("news_unknown_ok") else ""))
    hb = _heartbeat["t"]
    lines.append("حلقة التنبيه: " + (f"آخر نبضة قبل {now - hb:.0f} ثانية" if hb else "لم تبدأ بعد (انتظر حتى 5 دقائق)"))
    if _heartbeat["err"]:
        lines.append(f"❗ آخر خطأ: {_heartbeat['err']}")
    d = _diag
    if d.get("t"):
        lines.append(f"آخر فحص قبل {now - d['t']:.0f} ثانية:")
        if not d.get("src"):
            lines.append("• أُوقف بسبب بوابة الإثبات")
        else:
            lines.append(f"• إشارات ظهرت: {_diag_c['signals']} | أُلغيت بالأخبار: {_diag_c['news']} "
                         f"| أُلغيت لابتعاد السعر: {_diag_c['live']}")
            lines.append(f"• بعد فلتر الأخبار: {d.get('news_ok', '-')} | طازجة: {d.get('fresh', '-')} "
                         f"| بعد الفاصل: {d.get('after_cool', '-')} | أُرسلت: {d.get('sent', '-')}")
    why = None
    if chat_id not in _subs:
        why = "أنت غير مشترك: /alerts on"
    elif gate and not src:
        why = "بوابة الإثبات مفعّلة وما فيه استراتيجية مثبتة: /gate off لو تبي تنبيهات غير مثبتة"
    elif not nk and not _settings.get("news_unknown_ok"):
        why = "الأخبار غير محمّلة فالتنبيهات محجوبة احتياطاً: /newsunknown allow لو تبي تصلك مع تحذير"
    elif not hb:
        why = "الحلقة لم تكمل أول فحص بعد، انتظر"
    elif d.get("t") and d.get("src") and _diag_c["signals"] == 0:
        why = "ما ظهرت إشارة في آخر فحص (شروط الدخول صارمة، وهذا طبيعي)"
    elif d.get("t") and d.get("src") and d.get("sent") == 0:
        why = "كانت فيه إشارات لكن حُجبت (أخبار/سعر ابتعد/فاصل/قديمة)"
    if why:
        lines.append("\nالخلاصة: " + why)
    else:
        lines.append("\nالخلاصة: كل شي سليم، التنبيهات تصلك عند ظهور إشارة.")
    return "\n".join(lines)


def alert_status_text(chat_id):
    """يشرح بصراحة هل تصلك تنبيهات صفقات الآن، ولماذا."""
    src = allowed_sources()
    gate = _settings.get("gate", True)
    lines = ["التنبيهات: " + ("شغّالة ✅" if chat_id in _subs else "متوقفة ⏹ (اكتب /alerts on)")]
    if not gate:
        lines.append("⚠️ بوابة الإثبات مطفأة: تصلك إشارات استراتيجية trend (غير مثبتة)، "
                     "وكل إشارة تحمل تحذير. الحماية الباقية: حجب الأخبار القوية، فاصل بين التنبيهات "
                     "المتشابهة، دمج الأزواج المترابطة، وإلغاء الإشارة لو ابتعد السعر عن المنطقة. "
                     "/gate on لإرجاع بوابة الإثبات.")
    elif not src:
        lines.append("⚠️ ما راح تصلك تنبيهات صفقات حالياً: بوابة الإثبات مفعّلة وما فيه استراتيجية "
                     "اجتازت الفحص.\nلو تبي تنبيه عند كل إشارة (غير مثبتة، بنفس الحمايات): /gate off")
    else:
        lines.append("✅ تصلك إشارات من الاستراتيجيات المثبتة: " + ", ".join(sorted(src)))
    lines.append(f"الفاصل بين التنبيهات المتشابهة: {_settings.get('cooldown', 30)} دقيقة (/cooldown)")
    return "\n".join(lines)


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
    _diag.clear()
    _diag_c.update(signals=0, news=0, live=0)
    _diag["t"] = time.time()
    src = allowed_sources()
    _diag["src"] = sorted(src)
    if not src:
        return
    prefetch("1m", "1d", 45)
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
    _diag["raw"] = len(raw)
    raw = [it for it in raw if news_ok_strict(it["name"])]
    _diag["news_ok"] = len(raw)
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
    _diag["fresh"] = len(items)
    items = [it for it in items if not cooled(it, now)]
    _diag["after_cool"] = len(items)
    _groups = cluster_signals(items)
    _diag["sent"] = len(_groups)
    for g in _groups:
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
        _heartbeat["t"] = time.time()
        if _subs:
            try:
                alert_pass(seen)
                _heartbeat["err"] = None
            except Exception as e:
                _heartbeat["err"] = f"{type(e).__name__}: {e}"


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
        nb, nk, ninfo = news_gate(name)
        if nb:
            lines.append(f"\n⛔ فيه إشارة عرض/طلب لكن لا صفقة بسبب خبر قوي:\n{ninfo}")
            return None, "\n".join(lines) + tail, r, None
        if not nk:
            tail += f"\n{ninfo} (لا تدخل قبل ما تتأكد من الأخبار بنفسك)"
        cancel, note = live_note(name, d, z)
        if cancel:
            lines.append("\n" + cancel)
            return None, "\n".join(lines) + tail, r, None
        tail = note + tail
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


# ---------- استراتيجية M1: الاتجاه من H1 وM5، والدخول على M1 بعد تأكيد الشمعة ----------
# كل المعايير ثُبّتت مسبقاً (قبل أي اختبار) ولا تُعدَّل على نتائج الاختبار.
M1_COOL_MIN = 15      # فاصل بين إشارات نفس الزوج/العملة (دقائق)
M1_MIN_FWD = 300      # أقل عدد صفقات أمامية لاعتبار الاستراتيجية مثبتة
M1_Z = 2.576          # ثقة 99%
RANGE_THRESH = 0.5    # ميل EMA21 على M5 ÷ ATR: أقل من هذا = سوق عرضي
RSI_LO, RSI_HI = 35, 65
NEWS_URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
NEWS_BEFORE, NEWS_AFTER = 30, 15   # دقائق قبل/بعد الخبر
PAPER_FILE = os.path.join(DATA_DIR, "paper.json")
DIR_TXT = {1: "صاعد 📈", -1: "هابط 📉", 0: "غير واضح"}


def payout_of(name):
    return _settings.get("payouts", {}).get(name, PAYOUT)


def add_m1_indicators(df):
    df = add_indicators(df)
    c = df["Close"]
    df["e9"] = c.ewm(span=9, adjust=False).mean()
    df["e21"] = c.ewm(span=21, adjust=False).mean()
    d = c.diff()
    gain = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    df["rsi"] = 100 - 100 / (1 + gain / loss)
    macd = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    df["hist"] = macd - macd.ewm(span=9, adjust=False).mean()
    df["hist_prev"] = df["hist"].shift(1)
    return df


def prepare_m1(name, ttl=60, period="1d"):
    df = add_m1_indicators(get_data(SYMBOLS[name], "1m", period, ttl=ttl)).dropna().copy()
    df["ts"] = utc_index(df.index)
    return df.to_dict("records")


def tf_dir_series(df):
    c = df["Close"]
    e9 = c.ewm(span=9, adjust=False).mean()
    e21 = c.ewm(span=21, adjust=False).mean()
    up = (e9 > e21) & (c > e21)
    dn = (e9 < e21) & (c < e21)
    return up.astype(int) - dn.astype(int)


def range_series(df):
    c = df["Close"]
    e21 = c.ewm(span=21, adjust=False).mean()
    atr = (df["High"] - df["Low"]).rolling(14).mean()
    return ((e21 - e21.shift(6)).abs() / atr < RANGE_THRESH).fillna(True)


def ns_of(ts):
    return ts.as_unit("ns").value


def tf_arrays(series, delta):
    return (series.index + delta).as_unit("ns").asi8, series.to_numpy()


def tf_at(arrs, t_ns):
    comp, vals = arrs
    pos = int(np.searchsorted(comp, t_ns, side="right")) - 1
    return int(vals[pos]) if pos >= 0 else 0


def htf_arrays(name):
    sym = SYMBOLS[name]
    h1 = get_data(sym, "1h", "180d", ttl=600).copy()
    m5 = get_data(sym, "5m", "30d", ttl=300).copy()
    h1.index = utc_index(h1.index)
    m5.index = utc_index(m5.index)
    return (tf_arrays(tf_dir_series(h1), pd.Timedelta(hours=1)),
            tf_arrays(tf_dir_series(m5), pd.Timedelta(minutes=5)),
            tf_arrays(range_series(m5).astype(int), pd.Timedelta(minutes=5)))


def zone_hit(r, htf, name, up):
    """لمس حقيقي لمنطقة دعم/مقاومة ثم إغلاق رفض مؤكد؛ القرب أو الرقم النفسي وحده لا يكفي."""
    zmin = _settings.get("zone_min", STRONG)
    candidates = []
    for z in htf:
        if z.get("strength", 0) < zmin:
            continue
        # يجب أن يتقاطع مدى الشمعة فعلياً مع جسم المنطقة، لا مجرد الاقتراب منها.
        touched = r["Low"] <= z["high"] and r["High"] >= z["low"]
        if not touched:
            continue
        if up:
            # CALL: المنطقة أسفل السعر، والشمعة رفضت الهبوط وأغلقت فوق المنطقة.
            if z["high"] < r["Close"] and r["Close"] > z["high"] and r["Close"] > r["Open"]:
                candidates.append(z)
        else:
            # PUT: المنطقة أعلى السعر، والشمعة رفضت الصعود وأغلقت تحت المنطقة.
            if z["low"] > r["Close"] and r["Close"] < z["low"] and r["Close"] < r["Open"]:
                candidates.append(z)
    return max(candidates, key=lambda z: z.get("strength", 0)) if candidates else None


def m1_signal(r, htf, name, dirn):
    """شمعة M1 مؤكَّدة عند حافة منطقة، مع اتجاه H1+M5 وEMA9؛ بدون RSI أو MACD."""
    up = dirn == 1
    if not (pattern_up(r) if up else pattern_dn(r)):
        return None, None
    if (r["Close"] <= r["e9"]) if up else (r["Close"] >= r["e9"]):
        return None, None
    z = zone_hit(r, htf, name, up)
    if z is None:
        return None, None
    return ("CALL" if up else "PUT"), z


# ---------- الأخبار ----------
_news = {"ts": 0.0, "good": 0.0, "events": []}


def load_news(force=False):
    now = time.time()
    if not force and now - _news["ts"] < 1800:
        return
    _news["ts"] = now
    try:
        data = requests.get(NEWS_URL, timeout=10).json()
        evs = []
        for e in data:
            imp = e.get("impact")
            cur = str(e.get("country") or e.get("currency") or "").upper()
            if imp not in ("High", "Medium") or not cur:
                continue
            t = pd.Timestamp(e["date"])
            t = t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")
            evs.append({"t": t, "cur": cur, "imp": imp, "title": str(e.get("title", ""))})
        _news["events"] = evs
        _news["good"] = now
    except Exception:
        pass


def news_levels():
    return ("High",) if _settings.get("news_level", "High") == "High" else ("High", "Medium")


def news_check(name, now_ts):
    """يرجع (محجوب؟، معروف؟، نص)."""
    load_news()
    if time.time() - _news["good"] > 6 * 3600:
        return False, False, "⚠️ تعذّر تحميل جدول الأخبار"
    cur = {name[:3], name[3:6]}
    for e in _news["events"]:
        if e["cur"] in cur and e["imp"] in news_levels():
            mins = (e["t"] - now_ts).total_seconds() / 60
            if -NEWS_AFTER <= mins <= NEWS_BEFORE:
                when = f"بعد {mins:.0f} د" if mins >= 0 else f"قبل {-mins:.0f} د"
                return True, True, f"⛔ خبر {e['cur']} ({e['imp']}): {e['title']} {when}"
    return False, True, "✅ لا أخبار قريبة"


def live_check(name, sig, z):
    """هل السعر الحالي (آخر M1) ما زال عند المنطقة؟ يرجع (ok، السعر، البعد بالنقاط)."""
    try:
        df = get_data(SYMBOLS[name], "1m", "1d", ttl=45)
        p = float(df["Close"].iloc[-1])
    except Exception:
        return None, None, None
    pip = pip_of(name)
    d = 0.0 if z["low"] <= p <= z["high"] else min(abs(p - z["low"]), abs(p - z["high"])) / pip
    return d <= _settings.get("drift_pips", 2) + 1e-9, p, d


def live_note(name, sig, z):
    """يرجع (نص الإلغاء أو None، سطر يُضاف للإشارة)."""
    ok, p, d = live_check(name, sig, z)
    if ok is None:
        return None, "\n⚠️ تعذّر التحقق من السعر الحالي"
    if not ok:
        return (f"⛔ الإشارة ملغاة: السعر الآن {fmt(p, name)} ابتعد {d:.1f} نقطة عن المنطقة "
                f"(الحد {_settings.get('drift_pips', 2)} نقطة)"), ""
    where = "داخل المنطقة" if d == 0 else f"بعد {d:.1f} نقطة عن حافتها"
    return None, f"\n📍 السعر الآن {fmt(p, name)}: {where}"


def news_gate(name):
    """حالة الأخبار الآن للزوج: (محجوب؟، معروف؟، نص)."""
    return news_check(name, pd.Timestamp.now(tz="UTC"))


def news_ok_strict(name):
    """للتنبيهات التلقائية: لا خبر قوي، والأخبار معروفة (وإلا لا نرسل)."""
    nb, nk, _ = news_gate(name)
    return (nk or _settings.get("news_unknown_ok", False)) and not nb


def news_text():
    load_news(force=True)
    if time.time() - _news["good"] > 6 * 3600:
        return ("⚠️ تعذّر تحميل جدول الأخبار (المصدر مجاني وغير رسمي).\n"
                "ما دام تعذّر التحميل، البوت لا يعطي تنبيهات M1 احتياطاً.")
    now = pd.Timestamp.now(tz="UTC")
    lv = news_levels()
    up = sorted([e for e in _news["events"]
                 if e["imp"] in lv and now - pd.Timedelta(minutes=NEWS_AFTER) <= e["t"] <= now + pd.Timedelta(hours=24)],
                key=lambda e: e["t"])[:8]
    head = (f"📰 مستوى الحجب: {'عالي فقط' if lv == ('High',) else 'عالي ومتوسط'} "
            f"(قبل الخبر {NEWS_BEFORE} د، بعده {NEWS_AFTER} د)\n")
    if not up:
        return head + "لا أخبار في الـ24 ساعة القادمة."
    lines = []
    for e in up:
        m = (e["t"] - now).total_seconds() / 60
        lines.append(f"{e['cur']} | {e['imp']} | {e['title']} | " +
                     (f"بعد {m:.0f} د" if m >= 0 else f"قبل {-m:.0f} د"))
    return head + "\n".join(lines)


# ---------- التحليل الحالي ----------
def m1_analyze(name, ttl=60):
    recs = prepare_m1(name, ttl, "1d")
    now = pd.Timestamp.now(tz="UTC")
    r = next((x for x in reversed(recs) if x["ts"] + pd.Timedelta(minutes=1) <= now), None)
    if r is None:
        return None
    t_close = r["ts"] + pd.Timedelta(minutes=1)
    t_ns = ns_of(t_close)
    a1, a5, ar = htf_arrays(name)
    h1d, m5d, rg = tf_at(a1, t_ns), tf_at(a5, t_ns), tf_at(ar, t_ns)
    blocked, known, ninfo = news_check(name, now)
    out = {"name": name, "r": r, "h1": h1d, "m5": m5d, "rng": bool(rg), "news": ninfo,
           "news_blocked": blocked, "news_known": known, "sig": None, "z": None,
           "why": "", "t_close": t_close, "lag": (now - t_close).total_seconds()}
    # M1 مستقل: اتجاه الدخول يُستخرج من EMA9/EMA21 على M1 نفسه.
    # H1 وM5 يعرضان كسياق فقط ولا يمنع اختلافهما إشارة M1.
    m1_dir = 1 if (r["e9"] > r["e21"] and r["Close"] > r["e21"]) else (
        -1 if (r["e9"] < r["e21"] and r["Close"] < r["e21"]) else 0)
    if m1_dir == 0:
        out["why"] = "اتجاه M1 غير واضح (EMA9/EMA21)"
    else:
        sig, z = m1_signal(r, htf_zones(name), name, m1_dir)
        if sig:
            out["sig"], out["z"] = sig, z
        else:
            out["why"] = "لا توجد لمسة فعلية لمنطقة دعم/مقاومة مع شمعة رفض مغلقة؛ القرب والرقم النفسي وحدهما لا يكفيان"
    out["tradable"] = bool(out["sig"] and not blocked and known)
    return out


def m1_status_line():
    exp = _settings.get("m1_exp", 3)
    n, w, be, lo, hi = paper_stats(exp)
    if m1_validated():
        return (f"✅ اجتازت الاختبار الأمامي ({n} صفقة، ثقة 99%). "
                "هذا لا يضمن المستقبل.")
    return f"🧪 الاختبار الأمامي ({exp}د): {n}/{M1_MIN_FWD} صفقة. غير مثبتة، لا تعتمد عليها."


def m1_text(a):
    name, r = a["name"], a["r"]
    exp = _settings.get("m1_exp", 3)
    lines = [f"⏱ M1 مستقل | {name} | السعر {fmt(r['Close'], name)}",
             f"اتجاه H1: {DIR_TXT[a['h1']]} | اتجاه M5: {DIR_TXT[a['m5']]} (معلومات مساعدة وليست شرط دخول)",
             f"الأخبار: {a['news']}"]
    if a["tradable"]:
        word = "صاعدة 🟢" if a["sig"] == "CALL" else "هابطة 🔴"
        lines.append(f"\n🔔 توقع M1: الشمعة القادمة {word} ({a['sig']}) | الانتهاء {exp} دقائق")
        lines.append("المنطقة: " + zone_text(a["z"], r["Close"], name))
    elif a["sig"]:
        lines.append("\n⛔ فيه إشارة فنية لكن لا صفقة: " +
                     ("خبر قريب" if a["news_blocked"] else "الأخبار غير معروفة"))
    else:
        lines.append("\nلا صفقة: " + a["why"])
    lag = a["lag"]
    lines.append(f"تأخر البيانات: {lag:.0f} ثانية" +
                 (" ⚠️ كبير مقارنة بمدة الصفقة" if lag > 90 else ""))
    lines.append(m1_status_line())
    return "\n".join(lines) + stale_note(r) + otc_note(name)


# ---------- الاختبار الأمامي (Paper): سجل مستقل يُحسم تلقائياً ----------
_paper = []


def load_paper():
    try:
        with open(PAPER_FILE) as f:
            _paper.extend(json.load(f))
    except Exception:
        pass


def save_paper():
    try:
        with open(PAPER_FILE, "w") as f:
            json.dump(_paper, f)
    except Exception:
        pass


def item_keys(name, sig):
    return {("pair", name)} | {("exp",) + e for e in exposures(name, sig)}


def paper_busy(now):
    keys = set()
    for rec in _paper[-300:]:
        if (now - pd.Timestamp(rec["t"])).total_seconds() / 60 <= M1_COOL_MIN:
            keys |= item_keys(rec["pair"], rec["sig"])
    return keys


def paper_resolve():
    now = pd.Timestamp.now(tz="UTC")
    cache, changed = {}, False
    for rec in _paper:
        if all(v is not None for v in rec["res"].values()):
            continue
        t = pd.Timestamp(rec["t"])
        age = (now - t).total_seconds()
        if age < 5 * 60 + 90:
            continue
        if rec["pair"] not in cache:
            try:
                df = get_data(SYMBOLS[rec["pair"]], "1m", "1d", ttl=60)
                cache[rec["pair"]] = dict(zip(utc_index(df.index), df["Close"].tolist()))
            except Exception:
                cache[rec["pair"]] = {}
        for k in ("3", "5"):
            if rec["res"][k] is not None:
                continue
            c = cache[rec["pair"]].get(t + pd.Timedelta(minutes=int(k) - 1))
            if c is not None:
                rec["res"][k] = bool(c > rec["entry"] if rec["sig"] == "CALL" else c < rec["entry"])
                changed = True
            elif age > 86400:
                rec["res"][k] = "void"
                changed = True
    if changed:
        save_paper()


def paper_stats(exp):
    done = [r for r in _paper if r["res"].get(str(exp)) in (True, False)]
    n = len(done)
    if n == 0:
        return 0, 0, 1 / (1 + PAYOUT), 0.0, 1.0
    w = sum(1 for r in done if r["res"][str(exp)] is True)
    be = sum(1 / (1 + payout_of(r["pair"])) for r in done) / n
    lo, hi = wilson(w, n, M1_Z)
    return n, w, be, lo, hi


def m1_validated():
    n, w, be, lo, hi = paper_stats(_settings.get("m1_exp", 3))
    return n >= M1_MIN_FWD and lo > be


def paper_text():
    lines = ["🧪 الاختبار الأمامي (Paper): كل إشارة M1 تُسجَّل وتُحسم تلقائياً بعد انتهائها، "
             "بدون أي تعديل لاحق. هذا هو الاختبار المستقل."]
    for exp in (3, 5):
        n, w, be, lo, hi = paper_stats(exp)
        if n == 0:
            lines.append(f"\n{exp} دقائق: لا صفقات محسومة بعد.")
            continue
        verdict = ("✅ فوق التعادل بثقة 99%" if lo > be and n >= M1_MIN_FWD
                   else "⚪ لا يكفي للحكم" if n < M1_MIN_FWD or not hi < be
                   else "❌ تحت التعادل بثقة 99%")
        lines.append(f"\n{exp} دقائق: {n} صفقة | فوز {w} | نسبة {w / n:.1%}\n"
                     f"التعادل (حسب عائد كل زوج): {be:.1%}\n"
                     f"مجال الثقة 99%: {lo:.1%} إلى {hi:.1%}\n{verdict}")
    pend = sum(1 for r in _paper if any(v is None for v in r["res"].values()))
    lines.append(f"\nمعلّقة بانتظار الحسم: {pend} | المطلوب للحكم: {M1_MIN_FWD}+ صفقة محسومة")
    return "\n".join(lines)


def m1_pass():
    prefetch("1m", "1d", 45)
    prefetch("5m", "30d", 300)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    load_news()
    now = pd.Timestamp.now(tz="UTC")
    items = []
    for n in REAL:
        try:
            a = m1_analyze(n, ttl=45)
        except Exception:
            continue
        if a and a["tradable"] and a["lag"] <= 150:
            items.append({"name": n, "sig": a["sig"], "z": a["z"], "a": a})
    busy = paper_busy(now)
    items = [it for it in items if not (item_keys(it["name"], it["sig"]) & busy)]
    for g in cluster_signals(items):
        best = max(g, key=lambda it: it["z"]["strength"])
        a = best["a"]
        _paper.append({"pair": best["name"], "sig": best["sig"],
                       "t": a["t_close"].isoformat(), "entry": float(a["r"]["Close"]),
                       "res": {"3": None, "5": None}})
        if a["lag"] <= 90:
            # Send technical signals while the forward test is collecting results.
            # Mark them as experimental until statistical validation is achieved.
            label = ("🚨 تنبيه M1 معتمد بالاختبار\\n" if m1_validated()
                     else "🧪 تنبيه M1 تجريبي — الاستراتيجية غير مثبتة بعد\\n")
            for cid in list(_subs):
                try:
                    send(cid, label + m1_text(a))
                except Exception:
                    pass

    if items:
        save_paper()
    paper_resolve()


# ---------- تنبيهات OTC التلقائية على M1 (بيانات OTCharts فقط، دون بديل Yahoo) ----------
_otc_alert_last = {}  # pair -> epoch time; فاصل خاص بتنبيهات OTC
_otc_alert_seen = set()  # pair + وقت إغلاق الشمعة لمنع التكرار


def otc_m1_alert_pass():
    if not _subs or not otc_enabled():
        return
    try:
        otc_refresh_catalog()
    except Exception:
        # إذا تعذّر جلب الكتالوج، نستعمل قائمة المتابعة المضبوطة فقط؛
        # كل زوج سيُقرأ عبر otc: endpoint ولن يُستبدل بسعر Yahoo.
        pass
    items = []
    for base in otc_watch():
        name = base + "_OTC"
        try:
            a = m1_analyze(name, ttl=25)
        except Exception:
            continue
        if not a or not a.get("tradable") or a.get("lag", 9999) > 90:
            continue
        candle_key = (name, a["t_close"].isoformat())
        if candle_key in _otc_alert_seen:
            continue
        cooldown = int(_settings.get("cooldown", M1_COOL_MIN))
        last = _otc_alert_last.get(name, 0)
        if time.time() - last < cooldown * 60:
            continue
        items.append({"name": name, "sig": a["sig"], "z": a["z"], "a": a,
                      "candle_key": candle_key})
    if not items:
        return
    for group in cluster_signals(items):
        best = max(group, key=lambda it: it["z"]["strength"])
        a = best["a"]
        # Mark all grouped signals to prevent duplicate alerts on this closed candle.
        for it in group:
            _otc_alert_seen.add(it["candle_key"])
            _otc_alert_last[it["name"]] = time.time()
        label = "📡 تنبيه OTC M1 تجريبي — بيانات OTCharts | غير مضمون\n"
        extra = ""
        if len(group) > 1:
            extra = "\n⚠️ إشارات OTC مترابطة: " + ", ".join(
                f"{it['name']} {it['sig']}" for it in group if it is not best
            ) + " (قد تكون رهانات متشابهة)"
        for cid in list(_subs):
            try:
                send(cid, label + m1_text(a) + extra)
            except Exception:
                pass
    if len(_otc_alert_seen) > 1000:
        _otc_alert_seen.clear()


# ---------- تنبيهات OTC التلقائية على M5 (OTCharts فقط) ----------
_otc_m5_seen = set()
_otc_m5_last = {}


def otc_m5_alert_pass():
    """يفحص شمعة OTC M5 المغلقة فقط؛ يجمع شموع M1 الأصلية إلى M5."""
    if not _subs or not otc_enabled():
        return
    if "trend" not in allowed_sources():
        return
    items = []
    now = pd.Timestamp.now(tz="UTC")
    for base in otc_watch():
        name = base + "_OTC"
        try:
            sig, txt, candle, zone = _analyze(name, ttl=25)
            if candle is None or not sig or zone is None:
                continue
            closed_at = candle["ts"] + pd.Timedelta(minutes=5)
            age = (now - closed_at).total_seconds()
            if age < 0 or age > 90:
                continue
            key = (name, closed_at.isoformat())
            if key in _otc_m5_seen:
                continue
            cooldown = int(_settings.get("cooldown", 30))
            if time.time() - _otc_m5_last.get(name, 0) < cooldown * 60:
                continue
            items.append({"name": name, "sig": sig, "txt": txt, "r": candle,
                          "z": zone, "key": key})
        except Exception:
            continue
    if not items:
        return
    for group in cluster_signals(items):
        best = max(group, key=lambda it: it["z"].get("strength", 0))
        for it in group:
            _otc_m5_seen.add(it["key"])
            _otc_m5_last[it["name"]] = time.time()
        label = ("📡 تنبيه OTC M5 — بيانات OTCharts | تجريبي وغير مضمون\n"
                 "مدة الصفقة المقترحة: 5 دقائق\n")
        extra = ""
        if len(group) > 1:
            extra = "\n⚠️ أزواج مترابطة: " + ", ".join(
                f"{it['name']} {it['sig']}" for it in group if it is not best)
        for cid in list(_subs):
            try:
                send(cid, label + best["txt"] + extra)
            except Exception:
                pass
    if len(_otc_m5_seen) > 1000:
        _otc_m5_seen.clear()


def m1_loop():
    time.sleep(45)
    while True:
        now = time.time()
        time.sleep(max(1, (int(now // 60) + 1) * 60 + 20 - now))
        try:
            m1_pass()  # الأزواج العادية
        except Exception:
            pass
        try:
            otc_m1_alert_pass()  # OTC فعلي من OTCharts فقط
        except Exception:
            pass
        except Exception:
            pass


# ---------- اختبار تاريخي أولي على M1 (آخر 7 أيام فقط، الأزواج العادية) ----------
def m1_backtest_collect():
    signals, used = [], 0
    for name in REAL:
        try:
            recs = prepare_m1(name, ttl=300, period="7d")
            if len(recs) < 200:
                continue
            a1, a5, ar = htf_arrays(name)
            h1, d1 = htf_frames(name)
        except Exception:
            continue
        used += 1
        pip = pip_of(name)
        zc = {}
        closes = [x["Close"] for x in recs]
        for i in range(len(recs) - 5):
            r = recs[i]
            t_ns = ns_of(r["ts"] + pd.Timedelta(minutes=1))
            if tf_at(ar, t_ns):
                continue
            h1d, m5d = tf_at(a1, t_ns), tf_at(a5, t_ns)
            if h1d == 0 or h1d != m5d:
                continue
            if not (pattern_up(r) if h1d == 1 else pattern_dn(r)):
                continue
            day = r["ts"].normalize()
            if day not in zc:
                zc[day] = find_zones(h1, d1, asof=day, pip=pip)
            sig, z = m1_signal(r, zc[day], name, h1d)
            if not sig:
                continue

            def win(k, i=i, sig=sig):
                up = closes[i + k] > closes[i]
                return up if sig == "CALL" else not up
            signals.append({"ts": r["ts"], "name": name, "sig": sig, "z": z,
                            "w3": win(3), "w5": win(5)})
    return signals, used


def m1_dedupe(signals):
    busy, out = {}, []
    for s in sorted(signals, key=lambda x: x["ts"]):
        keys = item_keys(s["name"], s["sig"])
        if any(busy.get(k) is not None and busy[k] > s["ts"] for k in keys):
            continue
        for k in keys:
            busy[k] = s["ts"] + pd.Timedelta(minutes=M1_COOL_MIN)
        out.append(s)
    return out


def m1_backtest_text(signals, used, exp):
    sg = m1_dedupe(signals)
    key = "w3" if exp == 3 else "w5"
    n = len(sg)
    head = f"📊 اختبار تاريخي أولي M1 | انتهاء {exp} دقائق | {used} زوج عادي | آخر 7 أيام\n"
    if n == 0:
        return head + "لا توجد صفقات تحقق الشروط في هذي الفترة."
    w = sum(1 for x in sg if x[key])
    be = sum(1 / (1 + payout_of(x["name"])) for x in sg) / n
    lo, hi = wilson(w, n, M1_Z)
    where = ("فوق التعادل" if lo > be else "تحت التعادل" if hi < be else "غير حاسمة")
    return (head + f"صفقات (بعد فاصل {M1_COOL_MIN}د ودمج المترابطة): {n} | فوز {w}\n"
            f"نسبة النجاح: {w / n:.1%} | التعادل (حسب عائد كل زوج): {be:.1%}\n"
            f"مجال الثقة 99%: {lo:.1%} إلى {hi:.1%}\n"
            f"النتيجة الأولية: {where}")


_m1test = {"running": False}


def run_m1_test(chat_id):
    _m1test["running"] = True
    try:
        prefetch("1m", "7d", 300)
        prefetch("5m", "30d", 300)
        prefetch("1h", "180d", 600)
        prefetch("1d", "2y", 3600)
        signals, used = m1_backtest_collect()
        txt = "\n\n".join(m1_backtest_text(signals, used, e) for e in (3, 5))
        txt += ("\n\n⚠️ ملاحظات:\n"
                "• 7 أيام فقط (حد بيانات Yahoo لـ M1)، والعينة صغيرة.\n"
                "• بدون فلتر الأخبار (لا يوجد سجل أخبار تاريخي مجاني).\n"
                "• المعايير ثُبّتت قبل الاختبار، ولا تُعدَّل عليه.\n"
                "• هذا ليس اختباراً مستقلاً: الحكم الحقيقي من /paper.\n"
                "• OTC ما له بيانات تاريخية. اختبره من دفترك: /stats otc")
        send(chat_id, txt)
    except Exception as e:
        send(chat_id, f"خطأ في الاختبار: {e}")
    finally:
        _m1test["running"] = False


# ---------- التقاء المؤشرات (Confluence): درجة لكل إشارة، ثم قياس أداء كل فئة ----------
# "قوية" ما تُعلن بالكلام، تُقاس. كل إشارة لها درجة من 12 (فئات A/B/C)، والبوت يختبر ويسجّل
# نسبة نجاح كل فئة. لو الدرجة الأعلى ما تعطي نسبة أعلى فعلاً، فالدرجة بلا قيمة.
CONF_MAX = 12
CONF_THR = {"A": 9, "B": 7, "C": 5}
CONF_FILE = os.path.join(DATA_DIR, "conf.json")
_conf_log = []
_conf_test = {"running": False}


def conf_grade(score):
    for g in ("A", "B", "C"):
        if score >= CONF_THR[g]:
            return g
    return "-"


def prepare_conf(name, ttl=60):
    df = add_m1_indicators(get_data(SYMBOLS[name], "5m", "30d", ttl=ttl)).dropna().copy()
    df["ts"] = utc_index(df.index)
    return df.to_dict("records")


def conf_zone(r, htf, name, up):
    """أقوى منطقة لمستها الشمعة (السعر داخلها أو بحدود 3 نقاط من حافتها القريبة)."""
    pip = pip_of(name)
    prox = AT_ZONE_PIPS * pip
    zmin = _settings.get("conf_zmin", 3)
    cand = []
    for z in htf + round_zones(r["Close"], name):
        if z["strength"] < zmin:
            continue
        if up and r["Low"] <= z["high"] and r["Close"] >= z["low"] and r["Close"] <= z["high"] + prox:
            cand.append(z)
        if (not up) and r["High"] >= z["low"] and r["Close"] <= z["high"] and r["Close"] >= z["low"] - prox:
            cand.append(z)
    return max(cand, key=lambda z: z["strength"]) if cand else None


def conf_eval(r, htf, name, h1d, ranging):
    """شرط الأساس: منطقة + شمعة رفض. ثم تُحسب الدرجة من تقاطع المؤشرات.
    يرجع (الدرجة، الاتجاه، المنطقة، تفاصيل) لأفضل اتجاه، أو None."""
    pip = pip_of(name)
    best = None
    for up in (True, False):
        if not (pattern_up(r) if up else pattern_dn(r)):
            continue
        z = conf_zone(r, htf, name, up)
        if z is None:
            continue
        d = 1 if up else -1
        rng = r["rng"]
        near = z["high"] if up else z["low"]
        wick = r["lw"] if up else r["uw"]
        parts = {
            "قوة المنطقة": 2 if z["strength"] >= 10 else 1 if z["strength"] >= 5 else 0,
            "الدخول عند الحافة": 1 if abs(r["Close"] - near) <= pip + 1e-9 else 0,
            "فتيل رفض قوي": 1 if rng > 0 and wick >= 0.6 * rng else 0,
            "ابتلاع": 1 if (r["bull_eng"] if up else r["bear_eng"]) else 0,
            "اتجاه M5": 1 if trend_of(r) == ("up" if up else "down") else 0,
            "اتجاه H1": 1 if h1d == d else 0,
            "EMA9/21": 1 if ((r["e9"] > r["e21"]) if up else (r["e9"] < r["e21"])) else 0,
            "RSI": 1 if ((30 <= r["rsi"] <= 55) if up else (45 <= r["rsi"] <= 70)) else 0,
            "MACD": 1 if ((r["hist"] > r["hist_prev"]) if up else (r["hist"] < r["hist_prev"])) else 0,
            "ليس عرضياً": 0 if ranging else 1,
            "جلسة سيولة": 1 if 7 <= r["ts"].hour < 21 else 0,
        }
        score = sum(parts.values())
        if best is None or score > best[0]:
            best = (score, "CALL" if up else "PUT", z, parts)
    return best


def conf_analyze(name, ttl=60):
    recs = prepare_conf(name, ttl)
    r = last_closed(recs)
    t_close = r["ts"] + pd.Timedelta(minutes=5)
    a1, _, ar = htf_arrays(name)
    t_ns = ns_of(t_close)
    h1d, rg = tf_at(a1, t_ns), bool(tf_at(ar, t_ns))
    ev = conf_eval(r, htf_zones(name), name, h1d, rg)
    out = {"name": name, "r": r, "t_close": t_close, "h1": h1d, "rng": rg, "sig": None,
           "score": 0, "grade": "-", "z": None, "parts": {},
           "lag": (pd.Timestamp.now(tz="UTC") - t_close).total_seconds()}
    if ev:
        out.update(score=ev[0], sig=ev[1], z=ev[2], parts=ev[3], grade=conf_grade(ev[0]))
    return out


def conf_min():
    return int(_settings.get("conf_min", 7))


def conf_stats(thr, k=1):
    done = [x for x in _conf_log if x["res"].get(str(k)) in (True, False) and x["score"] >= thr]
    n = len(done)
    if n == 0:
        return 0, 0, 1 / (1 + PAYOUT), 0.0, 1.0
    w = sum(1 for x in done if x["res"][str(k)] is True)
    be = sum(1 / (1 + payout_of(x["pair"])) for x in done) / n
    lo, hi = wilson(w, n, M1_Z)
    return n, w, be, lo, hi


def conf_validated(thr, k=1):
    n, w, be, lo, hi = conf_stats(thr, k)
    return n >= M1_MIN_FWD and lo > be


def conf_proof_line(grade):
    thr = CONF_THR.get(grade, 5)
    n, w, be, lo, hi = conf_stats(thr)
    if conf_validated(thr):
        return f"✅ الفئة ≥{thr} اجتازت الاختبار الأمامي ({n} صفقة، ثقة 99%). لا يضمن المستقبل."
    extra = f" | نسبة {w / n:.1%} (التعادل {be:.1%})" if n else ""
    return f"🧪 الاختبار الأمامي للفئة ≥{thr}: {n}/{M1_MIN_FWD} صفقة{extra}. غير مثبتة."


def conf_text(it):
    n, r = it["name"], it["r"]
    ok = [k for k, v in it["parts"].items() if v]
    no = [k for k, v in it["parts"].items() if not v]
    word = "صاعدة 🟢" if it["sig"] == "CALL" else "هابطة 🔴"
    lines = [f"🎯 {n} | الفئة {it['grade']} | درجة {it['score']}/{CONF_MAX}",
             f"التوقع: الشمعة القادمة {word} ({it['sig']}) | 5 دقائق",
             "المنطقة: " + zone_text(it["z"], r["Close"], n),
             "✅ " + "، ".join(ok)]
    if no:
        lines.append("❌ " + "، ".join(no))
    lines.append(f"تأخر الإشارة: {it['lag']:.0f} ثانية")
    lines.append(conf_proof_line(it["grade"]))
    return "\n".join(lines)


def conf_final(it):
    """يطبّق حجب الأخبار وفحص السعر الحالي. يرجع (النص أو None، السبب)."""
    n = it["name"]
    if not it["sig"]:
        return None, "لا إشارة (ما فيه لمسة منطقة مع شمعة رفض)"
    if it["score"] < 5:
        return None, f"إشارة ضعيفة (درجة {it['score']} أقل من 5)"
    nb, nk, ninfo = news_gate(n)
    if nb:
        return None, "⛔ " + ninfo
    cancel, note = live_note(n, it["sig"], it["z"])
    if cancel:
        return None, cancel
    txt = conf_text(it) + note
    if not nk:
        txt += f"\n{ninfo} (لا تدخل قبل ما تتأكد من الأخبار بنفسك)"
    return txt + otc_note(n), ""


# ---------- اختبار تاريخي: أداء كل فئة على آلاف الصفقات (M5، آخر 30 يوم) ----------
def conf_collect(expiry=1):
    sigs, used = [], 0
    for name in REAL:
        try:
            recs = prepare_conf(name, ttl=300)
            a1, _, ar = htf_arrays(name)
            h1, d1 = htf_frames(name)
        except Exception:
            continue
        used += 1
        pip = pip_of(name)
        zc = {}
        closes = [x["Close"] for x in recs]
        for i in range(len(recs) - expiry):
            r = recs[i]
            if not (pattern_up(r) or pattern_dn(r)):
                continue
            t_ns = ns_of(r["ts"] + pd.Timedelta(minutes=5))
            day = r["ts"].normalize()
            if day not in zc:
                zc[day] = find_zones(h1, d1, asof=day, pip=pip)
            ev = conf_eval(r, zc[day], name, tf_at(a1, t_ns), bool(tf_at(ar, t_ns)))
            if not ev or ev[0] < CONF_THR["C"]:
                continue
            up = closes[i + expiry] > closes[i]
            sigs.append({"ts": r["ts"], "name": name, "sig": ev[1], "score": ev[0],
                         "win": up if ev[1] == "CALL" else not up})
    return sigs, used


def conf_backtest_text(sigs, used, expiry):
    head = (f"📊 اختبار التقاء المؤشرات | M5 | {used} زوج | مدة {expiry * 5} د | آخر 30 يوم\n"
            f"(فاصل {M1_COOL_MIN} د ودمج المترابطة، وبدون فلتر أخبار)\n")
    lines, rates = [], {}
    for g in ("A", "B", "C"):
        thr = CONF_THR[g]
        sub = m1_dedupe([x for x in sigs if x["score"] >= thr])
        n = len(sub)
        if n == 0:
            lines.append(f"≥{thr} ({g}): لا صفقات")
            continue
        w = sum(1 for x in sub if x["win"])
        be = sum(1 / (1 + payout_of(x["name"])) for x in sub) / n
        lo, hi = wilson(w, n, M1_Z)
        where = "فوق التعادل" if lo > be else "تحت التعادل" if hi < be else "غير حاسم"
        rates[g] = w / n
        lines.append(f"≥{thr} ({g}): {n} صفقة | {w / n:.1%} | مجال 99%: {lo:.1%}–{hi:.1%} | "
                     f"التعادل {be:.1%} → {where}")
    cmp_ = ""
    if "A" in rates and "C" in rates:
        cmp_ = (f"\nالفرق بين الفئة A وC: {(rates['A'] - rates['C']) * 100:+.1f} نقطة مئوية. "
                "لو قريب من الصفر فالدرجة ما تضيف شيء.")
    return head + "\n".join(lines) + cmp_


def run_conf_test(chat_id, expiry):
    _conf_test["running"] = True
    try:
        prefetch("5m", "30d", 300)
        prefetch("1h", "180d", 600)
        prefetch("1d", "2y", 3600)
        sigs, used = conf_collect(expiry)
        send(chat_id, conf_backtest_text(sigs, used, expiry) +
             "\n\n⚠️ ملاحظات:\n• 30 يوم فقط، وجربنا 3 فئات: احتمال نتيجة رابحة بالصدفة وارد.\n"
             "• المعايير ثُبّتت قبل الاختبار، ولا تُعدَّل عليه.\n"
             "• الحكم الحقيقي من الاختبار الأمامي: /confstats")
    except Exception as e:
        send(chat_id, f"خطأ في الاختبار: {e}")
    finally:
        _conf_test["running"] = False


# ---------- الاختبار الأمامي + التنبيه ----------
def load_conf():
    try:
        with open(CONF_FILE) as f:
            _conf_log.extend(json.load(f))
    except Exception:
        pass


def save_conf():
    try:
        with open(CONF_FILE, "w") as f:
            json.dump(_conf_log, f)
    except Exception:
        pass


def conf_busy(now):
    keys = set()
    for rec in _conf_log[-400:]:
        if (now - pd.Timestamp(rec["t"])).total_seconds() / 60 <= M1_COOL_MIN:
            keys |= item_keys(rec["pair"], rec["sig"])
    return keys


def conf_resolve():
    now = pd.Timestamp.now(tz="UTC")
    cache, changed = {}, False
    for rec in _conf_log:
        if all(v is not None for v in rec["res"].values()):
            continue
        t = pd.Timestamp(rec["t"])
        age = (now - t).total_seconds()
        if age < 15 * 60 + 120:
            continue
        if rec["pair"] not in cache:
            try:
                df = get_data(SYMBOLS[rec["pair"]], "5m", "30d", ttl=60)
                cache[rec["pair"]] = dict(zip(utc_index(df.index), df["Close"].tolist()))
            except Exception:
                cache[rec["pair"]] = {}
        for k in ("1", "2", "3"):
            if rec["res"][k] is not None:
                continue
            c = cache[rec["pair"]].get(t + pd.Timedelta(minutes=5 * (int(k) - 1)))
            if c is not None:
                rec["res"][k] = bool(c > rec["entry"] if rec["sig"] == "CALL" else c < rec["entry"])
                changed = True
            elif age > 86400:
                rec["res"][k] = "void"
                changed = True
    if changed:
        save_conf()


def conf_pass():
    prefetch("1m", "1d", 45)
    prefetch("5m", "30d", 60)
    prefetch("1h", "180d", 600)
    prefetch("1d", "2y", 3600)
    now = pd.Timestamp.now(tz="UTC")
    items = []
    for n in REAL:
        try:
            it = conf_analyze(n, ttl=60)
        except Exception:
            continue
        if it["sig"] and it["score"] >= CONF_THR["C"] and it["lag"] <= 240 and news_ok_strict(n):
            items.append(it)
    busy = conf_busy(now)
    items = [it for it in items if not (item_keys(it["name"], it["sig"]) & busy)]
    for g in cluster_signals(items):
        best = max(g, key=lambda it: (it["score"], it["z"]["strength"]))
        _conf_log.append({"pair": best["name"], "sig": best["sig"], "score": best["score"],
                          "t": best["t_close"].isoformat(), "entry": float(best["r"]["Close"]),
                          "res": {"1": None, "2": None, "3": None}})
        if _settings.get("conf_alerts") and best["score"] >= conf_min():
            txt, why = conf_final(best)
            if txt:
                extra = ""
                if len(g) > 1:
                    extra = ("\n⚠️ إشارات مترابطة على: " +
                             ", ".join(f"{x['name']} {x['sig']}" for x in g if x is not best) +
                             " (صفقة وحدة فقط)")
                for cid in list(_subs):
                    try:
                        send(cid, "🚨 تنبيه التقاء\n" + txt + extra)
                    except Exception:
                        pass
    if items:
        save_conf()
    conf_resolve()


def conf_loop():
    time.sleep(60)
    while True:
        now = time.time()
        time.sleep(max(1, (int(now // 300) + 1) * 300 + 50 - now))
        try:
            conf_pass()
        except Exception:
            pass


def conf_stats_text():
    lines = ["🧪 الاختبار الأمامي لالتقاء المؤشرات (يُسجَّل تلقائياً كل 5 دقائق، بدون أي تعديل لاحق)"]
    for k, lab in ((1, "5 د"), (2, "10 د"), (3, "15 د")):
        lines.append(f"\nمدة {lab}:")
        for g in ("A", "B", "C"):
            thr = CONF_THR[g]
            n, w, be, lo, hi = conf_stats(thr, k)
            if n == 0:
                lines.append(f"≥{thr} ({g}): لا صفقات محسومة بعد")
                continue
            where = ("✅ فوق التعادل" if lo > be and n >= M1_MIN_FWD
                     else "⚪ لا يكفي للحكم" if n < M1_MIN_FWD or not hi < be
                     else "❌ تحت التعادل")
            lines.append(f"≥{thr} ({g}): {n} | {w / n:.1%} | تعادل {be:.1%} | "
                         f"99%: {lo:.1%}–{hi:.1%} → {where}")
    pend = sum(1 for x in _conf_log if any(v is None for v in x["res"].values()))
    lines.append(f"\nمعلّقة: {pend} | المطلوب للحكم: {M1_MIN_FWD}+ صفقة محسومة لكل فئة")
    return "\n".join(lines)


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


KNOWN_CMDS = {
    "/start", "/signal", "/scan", "/read", "/zones", "/backtest", "/btall", "/psy", "/psyscan",
    "/sd", "/sdscan", "/m1", "/m1scan", "/m1test", "/m5scan", "/paper", "/news", "/newsunknown",
    "/expiry", "/payouts", "/payout", "/win", "/loss", "/stats", "/undo", "/reset", "/alerts",
    "/gate", "/report", "/cooldown", "/zonewidth", "/zonestrength", "/entryedge", "/drift",
    "/diag", "/validate", "/conf", "/confscan", "/score", "/confstats", "/confmin", "/confalerts", "/otc", "/otcpairs", "/otcusage", "/otctest", "/otcoffset", "/otcquota", "/status", "/tfstatus",
}


def handle(chat_id, text):
    parts = text.strip().split()
    if not parts:
        return
    cmd = parts[0].lower().split("@")[0]   # يقبل /signal@اسم_البوت
    if not cmd.startswith("/") and ("/" + cmd) in KNOWN_CMDS:
        cmd = "/" + cmd                     # يقبل الأمر بدون شرطة (otc بدل /otc)
    arg = parts[1].upper() if len(parts) > 1 else "EURUSD"
    mode = parts[2].lower() if len(parts) > 2 else "trend"
    expiry = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 1
    expiry = max(1, min(expiry, 6))
    if cmd in ("/status", "/tfstatus"):
        otc_state = "مفعّل عبر OTCharts" if otc_enabled() else "غير متاح حالياً؛ لا تُستخدم أسعار Yahoo بديلاً عن OTC"
        send(chat_id,
             "📡 حالة الأطر الزمنية\n"
             "• M1: تحليل مستقل؛ اتجاهه من EMA9/EMA21 على M1، مع شروط الشمعة والمؤشرات والمنطقة.\n"
             "• M5: تنبيه مستقل بعد إغلاق شمعة M5 عبر استراتيجية trend وبوابة الإثبات الحالية.\n"
             "• OTC M1: " + otc_state + "\n"
             "• OTC M5: " + ("تنبيه مستقل بعد إغلاق شمعة M5 من OTCharts فقط." if otc_enabled()
                              else "غير متاح حتى يعمل ربط OTCharts.") + "\n"
             "• 3S: غير مفعّل؛ مصدر البيانات الحالي لا يثبت توفير شموع/تيكات حقيقية كل 3 ثوانٍ، ولن نصطنعها من M1.\n"
             "• مدة M1: " + str(_settings.get("m1_exp", 3)) + " دقائق | مدة M5: 5 دقائق\n"
             "تنبيه: هذه إشارات تحليلية وليست ضماناً للربح.")
    elif cmd == "/start":
        send(chat_id, "الأوامر:\n"
                      "/signal EURUSD  توقع الشمعة القادمة\n"
                      "/scan  يعرض الأزواج اللي فيها إشارة فقط\n"
                      "/alerts on  تنبيه تلقائي عند إشارة (off للإيقاف)\n"
                       "/m5scan  تحليل جميع الأزواج الآن على M5 واختيار أفضل فرصة\n"
                       "/report on  تقرير M5 دوري كل 5 دقائق (افتراضياً مطفأ)\n"
                      "/validate  فحص كل الاستراتيجيات (التنبيهات لا تصل إلا لمن اجتاز)\n"
                      "/gate on|off  بوابة الفحص\n"
                      "/entryedge 1  أقصى بُعد لإغلاق الشمعة عن حافة المنطقة (نقاط)\n"
                      "/drift 2  أقصى ابتعاد للسعر الحالي عن المنطقة وقت الإرسال (نقاط)\n"
                      "/diag  تشخيص: ليش ما وصلتني تنبيهات؟\n"
                      "/status  حالة M1 وM5 و3S ومصدر OTC\n"
                      "/conf EURUSD  تحليل الشمعة الجديدة: درجة التقاء من 12\n"
                      "/confscan  أقوى الإشارات الآن (مرتبة بالدرجة)\n"
                      "/score  اختبار أداء كل فئة (A/B/C) على آلاف الصفقات\n"
                      "/confstats  الاختبار الأمامي المستقل لكل فئة\n"
                      "/confmin 7  /confalerts on  حد الدرجة والتنبيه التلقائي\n"
                      "/otc  فحص أزواج OTC بأسعار المنصة الفعلية (OTCharts)\n"
                      "/otcpairs  أزواج OTC المتابعة (حتى 10 أزواج حسب اشتراكك)\n"
                      "/otcusage  /otctest  استهلاك الطلبات وفحص الربط\n"
                      "/zonestrength 5  أدنى قوة للمنطقة حتى تُعطي إشارة\n"
                      "/zonewidth 6  أقصى عرض للمنطقة بالنقاط\n"
                      "/cooldown 30  الفاصل بين التنبيهات المتشابهة (دقائق)\n\n"
                      "— استراتيجية M1 (H1+M5 اتجاه، دخول M1) —\n"
                      "/m1 EURUSD  تحليل M1 الآن مع الأخبار\n"
                      "/m1scan  الأزواج اللي فيها إشارة M1\n"
                      "/m1test  اختبار تاريخي أولي (7 أيام)\n"
                      "/paper  الاختبار الأمامي المستقل\n"
                      "/news  الأخبار القريبة (/news medium لحجب أوسع). الحجب يشمل كل الاستراتيجيات\n"
                      "/expiry 3  مدة الانتهاء (3 أو 5 دقائق)\n"
                      "/payout AUDCHF_OTC 38  عائد الزوج الفعلي\n"
                      "/stats otc  أو /stats real  دفترك لكل نوع\n\n"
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
                      "\n⚠️ نسخ OTC الاسمية لا تمثل أسعار المنصة؛ لا تستخدم لإشارات دخول حقيقية." )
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
    elif cmd == "/m1":
        n = parts[1].upper() if len(parts) > 1 else "EURUSD"
        if n in SYMBOLS:
            a = m1_analyze(n)
            send(chat_id, m1_text(a) if a else "ما وصلت بيانات M1 بعد.")
        else:
            send(chat_id, "زوج غير معروف. اكتب /start")
    elif cmd == "/m1scan":
        # فحص جميع الأزواج العادية المدرجة وإظهار حالة كل زوج.
        prefetch("1m", "1d", 45)
        prefetch("5m", "30d", 300)
        prefetch("1h", "180d", 600)
        rows = []
        signal_details = []
        scanned, no_data, errors = 0, 0, 0
        for n in REAL:
            try:
                a = m1_analyze(n, ttl=45)
                if a is None:
                    no_data += 1
                    rows.append(f"⚪ {n}: لا توجد شمعة M1 مكتملة/بيانات كافية")
                    continue
                scanned += 1
                if a["tradable"]:
                    rows.append(f"🟢 {n}: إشارة {a['sig']} مستوفية للشروط")
                    signal_details.append(m1_text(a))
                elif a["sig"]:
                    rows.append(f"🟠 {n}: إشارة {a['sig']} محجوبة بسبب الأخبار")
                    signal_details.append(m1_text(a))
                else:
                    rows.append(f"⚪ {n}: لا دخول — {a['why']}")
            except Exception as e:
                errors += 1
                rows.append(f"🔴 {n}: تعذّر الفحص ({type(e).__name__})")

        header = (
            "🔎 تقرير فحص استراتيجية M1 — جميع الأزواج العادية\n"
            f"الأزواج المدرجة: {len(REAL)} | تم تحليلها: {scanned} | "
            f"بيانات غير كافية: {no_data} | أخطاء: {errors}\n"
            "⚠️ OTC غير مشمول: لا تتوفر بيانات Pocket Option OTC الحقيقية.\n"
            "━━━━━━━━━━━━━━━━━━"
        )
        report = header + "\n" + "\n".join(rows)
        if signal_details:
            report += "\n\n📌 تفاصيل الإشارات:\n" + "\n\n".join(signal_details)
        if len(report) <= 3900:
            send(chat_id, report)
        else:
            send(chat_id, header + "\n" + "\n".join(rows))
            for detail in signal_details:
                send(chat_id, detail)
    elif cmd == "/m1test":
        if _m1test["running"]:
            send(chat_id, "⏳ الاختبار شغّال الحين.")
        else:
            send(chat_id, "⏳ بدأ الاختبار التاريخي الأولي على M1 (قد ياخذ دقيقتين). "
                          "أرسل لك النتيجة أول ما يخلص.")
            threading.Thread(target=run_m1_test, args=(chat_id,), daemon=True).start()
    elif cmd == "/paper":
        send(chat_id, paper_text())
    elif cmd == "/news":
        if len(parts) > 1 and parts[1].lower() in ("high", "medium"):
            _settings["news_level"] = "High" if parts[1].lower() == "high" else "Medium"
            save_settings()
        send(chat_id, news_text())
    elif cmd == "/expiry":
        if len(parts) > 1 and parts[1] in ("3", "5"):
            _settings["m1_exp"] = int(parts[1])
            save_settings()
            send(chat_id, f"✅ مدة انتهاء M1: {parts[1]} دقائق (للعرض وللحكم على الاختبار الأمامي).")
        else:
            send(chat_id, f"المدة الحالية: {_settings.get('m1_exp', 3)} دقائق. غيّرها بـ /expiry 3 أو /expiry 5")
    elif cmd == "/payouts":
        pp = _settings.get("payouts", {})
        send(chat_id, ("عوائد الأزواج المسجّلة:\n" + "\n".join(f"{k}: {v:.0%}" for k, v in sorted(pp.items()))
                       if pp else f"ما سجّلت عوائد خاصة. الافتراضي {PAYOUT:.0%}.") +
             "\nسجّل عائد زوج بـ: /payout AUDCHF_OTC 38")
    elif cmd == "/payout" and len(parts) == 3 and parts[1].upper() in SYMBOLS:
        try:
            v = float(parts[2])
        except Exception:
            v = None
        if v is None or not 30 <= v <= 100:
            send(chat_id, "اكتب العائد بالمئة من 30 إلى 100، مثل: /payout AUDCHF_OTC 38")
        else:
            _settings.setdefault("payouts", {})[parts[1].upper()] = v / 100
            save_settings()
            send(chat_id, f"تم. {parts[1].upper()}: عائد {v:.0f}% ← التعادل {1 / (1 + v / 100):.1%}")
    elif cmd in ("/win", "/loss"):
        pair = parts[1].upper()[:14] if len(parts) > 1 else ""
        j = jget(chat_id)
        trade = {"ts": pd.Timestamp.now(tz="UTC").isoformat(),
                 "r": "W" if cmd == "/win" else "L", "pair": pair}
        if len(parts) > 2:
            try:
                pv = float(parts[2])
                if 30 <= pv <= 100:
                    trade["p"] = pv / 100   # عائد هذي الصفقة الفعلي
            except Exception:
                pass
        j["trades"].append(trade)
        save_journal()
        n = len(j["trades"])
        w = sum(1 for x in j["trades"] if x["r"] == "W")
        send(chat_id, ("✅ فوز" if cmd == "/win" else "❌ خسارة") +
             f" سُجّلت. صفقاتك: {n} | نسبتك: {w / n:.0%}\n(اكتب /stats للتفاصيل)")
    elif cmd == "/stats":
        send(chat_id, journal_stats(chat_id, parts[1].lower() if len(parts) > 1 else None))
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
                                     else "مطفأة ⚠️ (تنبيهات trend بدون فحص إثبات)") +
             "\n\n" + alert_status_text(chat_id))
    elif cmd == "/conf":
        n = parts[1].upper() if len(parts) > 1 else "EURUSD"
        if n in SYMBOLS:
            it = conf_analyze(n)
            txt, why = conf_final(it)
            send(chat_id, txt if txt else
                 f"🎯 {n}: لا صفقة.\n{why}\nالسعر {fmt(it['r']['Close'], n)} | H1: {DIR_TXT[it['h1']]}"
                 + otc_note(n))
        else:
            send(chat_id, "زوج غير معروف. اكتب /start")
    elif cmd == "/confscan":
        prefetch("1m", "1d", 45)
        prefetch("5m", "30d", 60)
        prefetch("1h", "180d", 600)
        prefetch("1d", "2y", 3600)
        found, weak = [], 0
        for n in REAL:
            try:
                it = conf_analyze(n, ttl=60)
            except Exception:
                continue
            if it["sig"] and it["score"] >= conf_min():
                txt, why = conf_final(it)
                if txt:
                    found.append((it["score"], it["z"]["strength"], txt))
            elif it["sig"]:
                weak += 1
        found.sort(key=lambda x: (-x[0], -x[1]))
        send(chat_id, ("\n\n".join(x[2] for x in found[:6]) if found else
                       f"🔍 لا إشارات بدرجة ≥{conf_min()} الآن. (إشارات أضعف: {weak})\n"
                       "غيّر الحد بـ /confmin 5") )
    elif cmd == "/score":
        e = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 1
        e = max(1, min(e, 3))
        if _conf_test["running"]:
            send(chat_id, "⏳ الاختبار شغّال الحين.")
        else:
            send(chat_id, "⏳ بدأ اختبار التقاء المؤشرات على كل الأزواج (قد ياخذ 2 إلى 5 دقائق).")
            threading.Thread(target=run_conf_test, args=(chat_id, e), daemon=True).start()
    elif cmd == "/confstats":
        send(chat_id, conf_stats_text())
    elif cmd == "/confmin":
        if len(parts) > 1 and parts[1].isdigit() and 5 <= int(parts[1]) <= CONF_MAX:
            _settings["conf_min"] = int(parts[1])
            save_settings()
        send(chat_id, f"أقل درجة تُعرض/تُنبَّه: {conf_min()} من {CONF_MAX} (الفئات: A≥9، B≥7، C≥5).\n"
                      "الأقل = صفقات أكثر وأضعف، والأعلى = أقل وأقوى (حسب ما يثبته الاختبار). "
                      "غيّره بـ /confmin 9")
    elif cmd == "/confalerts":
        a = parts[1].lower() if len(parts) > 1 else "status"
        if a in ("on", "off"):
            _settings["conf_alerts"] = a == "on"
            save_settings()
        on = _settings.get("conf_alerts", False)
        send(chat_id, "تنبيهات الالتقاء: " + ("شغّالة ✅" if on else "متوقفة ⏹") +
             f" (درجة ≥{conf_min()})\nتصل لمشتركي /alerts، بعد حجب الأخبار وفحص السعر الحالي وفاصل "
             f"{M1_COOL_MIN} د. كل رسالة تحمل حالة الاختبار الأمامي لفئتها." +
             ("\n⚠️ لا توجد فئة مثبتة بعد، فهي إشارات تجريبية." if on and not any(
                 conf_validated(t) for t in CONF_THR.values()) else ""))
    elif cmd == "/otc":
        send(chat_id, otc_scan() if otc_enabled() else otc_setup_text())
    elif cmd == "/otcpairs":
        names = [x.upper().replace("_OTC", "") for x in parts[1:]]
        if names and all(x in OTC_BASES for x in names) and len(names) <= 10:
            _settings["otc_watch"] = names
            save_settings()
        elif names:
            send(chat_id, "أسماء غير معروفة أو أكثر من 10 أزواج (حسب حد اشتراكك).")
        send(chat_id, "أزواج OTC للفحص: " + ", ".join(otc_watch()) +
             "\nيمكن تغييرها بـ /otcpairs متبوعاً بما يصل إلى 10 أزواج مدعومة في حساب OTCharts.")
    elif cmd == "/otcusage":
        send(chat_id, otc_usage_text() if otc_enabled() else otc_setup_text())
    elif cmd == "/otctest":
        b = (parts[1].upper().replace("_OTC", "") if len(parts) > 1 else otc_watch()[0])
        if not otc_enabled():
            send(chat_id, otc_setup_text())
        elif b not in OTC_BASES:
            send(chat_id, "زوج غير معروف.")
        else:
            try:
                send(chat_id, otc_test_text(b))
            except Exception as e:
                send(chat_id, f"فشل الفحص: {e}")
    elif cmd == "/otcoffset":
        if len(parts) > 1 and parts[1] in ("0", "1", "2", "3"):
            _settings["otc_offset_h"] = int(parts[1])
            save_settings()
            _otc["m1"].clear()
        send(chat_id, f"فرق ساعة OTC الاحتياطي: {_settings.get('otc_offset_h', 2)} ساعة "
                      "(يُكتشف تلقائياً عادةً). غيّره بـ /otcoffset 0 أو 2")
    elif cmd == "/otcquota":
        if len(parts) > 1 and parts[1].isdigit() and 100 <= int(parts[1]) <= 100000:
            _settings["otc_quota"] = int(parts[1])
            save_settings()
        send(chat_id, f"الحد المحلي الاحتياطي: {_settings.get('otc_quota', 200)} طلب. "
                      "البوت يعتمد أصلاً على عدّاد OTCharts الحقيقي (/otcusage) ويوقف قبل ما ينتهي رصيدك. "
                      "الخطة المجانية الحالية: 200 طلب في أول شهر.")
    elif cmd == "/diag":
        send(chat_id, diag_text(chat_id))
    elif cmd == "/newsunknown":
        a = parts[1].lower() if len(parts) > 1 else ""
        if a in ("allow", "block"):
            _settings["news_unknown_ok"] = a == "allow"
            save_settings()
        send(chat_id, "لو تعذّر تحميل الأخبار: " +
             ("تُرسل التنبيهات مع تحذير ⚠️" if _settings.get("news_unknown_ok", False)
              else "تُحجب التنبيهات احتياطاً ⛔ (الافتراضي)") +
             "\nغيّرها بـ /newsunknown allow أو /newsunknown block")
    elif cmd == "/drift":
        if len(parts) > 1 and parts[1].isdigit() and 0 <= int(parts[1]) <= 10:
            _settings["drift_pips"] = int(parts[1])
            save_settings()
            send(chat_id, f"✅ تُلغى الإشارة إذا ابتعد السعر الحالي أكثر من {parts[1]} نقطة عن المنطقة "
                          "وقت الإرسال." + (" (0 = لازم يكون داخل المنطقة تماماً)" if parts[1] == "0" else ""))
        else:
            send(chat_id, f"الحد الحالي لابتعاد السعر عن المنطقة وقت الإرسال: {_settings.get('drift_pips', 2)} نقطة.\n"
                          "غيّره بـ /drift 1 (من 0 إلى 10). الأصغر = إلغاء أكثر للإشارات المتأخرة.")
    elif cmd == "/entryedge":
        if len(parts) > 1 and parts[1].isdigit() and 0 <= int(parts[1]) <= 10:
            _settings["edge_pips"] = int(parts[1])
            save_settings()
            send(chat_id, ("✅ الدخول الحين فقط لما يقفل السعر على بعد "
                           f"{parts[1]} نقطة أو أقل من حافة المنطقة (العلوية لـ CALL والسفلية لـ PUT)."
                           if int(parts[1]) > 0 else
                           "✅ أُلغي شرط الحافة: يكفي أن يقفل السعر داخل المنطقة أو قريب منها.") +
                 "\n⚠️ هذا يغيّر الإشارات، فأعد الفحص: /validate run")
        else:
            send(chat_id, f"بُعد الدخول عن الحافة حالياً: {_settings.get('edge_pips', 1)} نقطة.\n"
                          "غيّره بـ /entryedge 1 (من 0 إلى 10، و0 = بدون شرط الحافة). "
                          "الأصغر = دخول أدق وإشارات أقل.")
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
            send(chat_id, "✅ التنبيهات شغّالة: تحليل M1 كل دقيقة؛ عند تحقق شروط الاتجاه والشمعة والمنطقة والزخم يرسل CALL/PUT. "
                          "أثناء الاختبار تظهر الإشارات بوسم تجريبي غير مثبت، وبعد اجتياز الاختبار يظهر وسم معتمد. "
                          "تنبيهات M5 الأخرى تبقى وفق إعداداتها، والتقرير الدوري منفصل: /report on.\\n"
                          f"رقم محادثتك: {chat_id}\n"
                          "(لتبقى التنبيهات بعد إعادة النشر، أضف هذا الرقم في Railway "
                          "كمتغير ALERT_CHAT_ID)")
            send(chat_id, alert_status_text(chat_id))
        elif a == "off":
            _subs.discard(chat_id)
            save_subs()
            send(chat_id, "⏹ تم إيقاف التنبيهات.")
        else:
            send(chat_id, alert_status_text(chat_id))
    elif cmd == "/m5scan":
        send(chat_id, m5_report())
    elif cmd == "/report":
        a = parts[1].lower() if len(parts) > 1 else "status"
        if a in ("on", "off"):
            _settings["m5_report"] = a == "on"
            save_settings()
        send(chat_id, "📋 تقرير M5 الدوري (كل 5 دقائق لمشتركي /alerts): " +
             ("شغّال ✅ (يرسل حتى لو ما فيه صفقة)" if _settings.get("m5_report", False)
              else "متوقف ⏹ (الافتراضي، عشان ما تتكرر الرسائل)") +
             "\nللفحص اليدوي وقت ما تبي: /m5scan")
    elif cmd == "/scan":
        send(chat_id, scan_all())
    elif cmd == "/read" and arg in SYMBOLS:
        send(chat_id, read_market(arg))
    elif cmd == "/zones" and arg in SYMBOLS:
        send(chat_id, zones_report(arg))
    elif cmd == "/backtest" and arg in SYMBOLS and mode in MODES:
        if arg.endswith("_OTC"):
            send(chat_id, "اختبار OTC التاريخي غير متاح: الخطة المجانية تقرأ النافذة الحية فقط، "
                          "والأرشيف يحتاج خطة مدفوعة. نتائجك الفعلية على Demo: /stats otc")
        else:
            send(chat_id, backtest(arg, mode, expiry))
    else:
        send(chat_id, "أمر غير معروف. اكتب /start")


def main():
    load_subs()
    load_journal()
    load_settings()
    load_cool()
    load_paper()
    load_conf()
    threading.Thread(target=conf_loop, daemon=True).start()   # التقاء المؤشرات: تسجيل أمامي + تنبيه
    threading.Thread(target=m1_loop, daemon=True).start()   # تسجيل الاختبار الأمامي (Paper)
    threading.Thread(target=validation_loop, daemon=True).start()
    threading.Thread(target=alert_loop, daemon=True).start()  # تنبيهات محمية: بوابة + فاصل + أخبار
    threading.Thread(target=m5_loop, daemon=True).start()     # تقرير M5 الدوري (اختياري: /report on)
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
