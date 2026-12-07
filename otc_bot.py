"""
OTC M1 analysis bot (informational only, not a guarantee).
Install: pip install pandas numpy requests
Run live:     python otc_bot.py
Run backtest: python otc_bot.py backtest candles.csv
"""
import os, sys, time
import numpy as np
import pandas as pd
import requests

# ---------------- CONFIG ----------------
# كل الأزواج اللي تبي البوت يراقبها (الأسماء حسب OTCharts)
SYMBOLS = [
    "EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC", "AUDUSD_OTC", "USDCAD_OTC",
    "USDCHF_OTC", "NZDUSD_OTC", "EURGBP_OTC", "EURJPY_OTC", "GBPJPY_OTC",
    "AUDJPY_OTC", "CADJPY_OTC", "CHFJPY_OTC", "EURCAD_OTC", "EURCHF_OTC",
    "AUDCAD_OTC", "AUDCHF_OTC", "CADCHF_OTC", "NZDJPY_OTC", "GBPAUD_OTC",
]
MAX_ALERTS_PER_MIN = 3   # أقوى 3 فرص فقط كل دقيقة
OTC_API_KEY = os.getenv("OTC_API_KEY", "")
OTC_BASE_URL = os.getenv("OTC_BASE_URL", "")      # من توثيق OTCharts
TG_TOKEN = os.getenv("TG_TOKEN", "")
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "")
EXPIRY_MIN = 3
PAYOUT = 0.85
MIN_SCORE = 2          # أقل قوة إشارة للتنبيه
MAX_DATA_LAG_SEC = 20  # تجاهل الإشارة إذا البيانات متأخرة


# ------------- 1) DATA (عدّل هذا الجزء) -------------
def fetch_candles(symbol: str, count: int = 3200) -> pd.DataFrame:
    """
    ارجع DataFrame بالأعمدة: time (UTC), open, high, low, close
    مرتب من الأقدم للأحدث. عدّل الرابط والمعاملات حسب توثيق OTCharts.
    """
    r = requests.get(
        f"{OTC_BASE_URL}/candles",                      # <-- عدّل
        params={"symbol": symbol, "tf": "M1", "limit": count},  # <-- عدّل
        headers={"Authorization": f"Bearer {OTC_API_KEY}"},     # <-- عدّل
        timeout=10,
    )
    r.raise_for_status()
    data = r.json()                                     # <-- عدّل حسب شكل الرد
    df = pd.DataFrame(data)
    df["time"] = pd.to_datetime(df["time"], utc=True)
    return df[["time", "open", "high", "low", "close"]].sort_values("time").reset_index(drop=True)


# ------------- 2) INDICATORS -------------
def ema(s, n): return s.ewm(span=n, adjust=False).mean()

def rsi(s, n=14):
    d = s.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn.replace(0, np.nan))

def atr(df, n=14):
    pc = df["close"].shift()
    tr = pd.concat([df.high - df.low, (df.high - pc).abs(), (df.low - pc).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / n, adjust=False).mean()


# ------------- 3) PATTERNS -------------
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


# ------------- 6) SIGNAL (الاستراتيجية) -------------
def analyze(df) -> dict:
    """
    df = شموع M1 مكتملة فقط.
    - اتجاهي : ندخل مع الاتجاه بعد ارتداد (pullback) إلى EMA20 + شمعة تأكيد
    - متذبذب : ندخل عكس التطرف (RSI) + شمعة انعكاس
    - ميت    : لا دخول
    """
    close = df.close
    ms = market_state(df)
    t1, t5, th1 = trend(df), trend(resample(df, "5min")), trend(resample(df, "1h"))
    pats = patterns(df)
    pat_dir = sum(d for _, d in pats)
    r = rsi(close).iloc[-1]
    e20 = ema(close, 20).iloc[-1]
    a = atr(df).iloc[-1]
    px = close.iloc[-1]
    reasons, score, direction = [], 0, "WAIT"

    if ms["state"] == "اتجاهي":
        side = 1 if ms["slope"] > 0 else -1
        near_ema = abs(df.low.iloc[-1] - e20) < 0.8 * a if side == 1 else abs(df.high.iloc[-1] - e20) < 0.8 * a
        if near_ema and pat_dir == side:
            score = 2 + (t5 == side) + (th1 == side)
            direction = "CALL" if side == 1 else "PUT"
            reasons += ["اتجاه نظيف", "ارتداد من EMA20"] + [n for n, d in pats if d == side]
    elif ms["state"] == "متذبذب":
        if r < 30 and pat_dir > 0:
            score, direction = 3, "CALL"
            reasons += [f"RSI {r:.0f}", "انعكاس"] + [n for n, d in pats if d > 0]
        elif r > 70 and pat_dir < 0:
            score, direction = 3, "PUT"
            reasons += [f"RSI {r:.0f}", "انعكاس"] + [n for n, d in pats if d < 0]

    return dict(price=px, direction=direction, strength=score, reasons=reasons,
                m1=t1, m5=t5, h1=th1, **ms)


# ------------- 7) TELEGRAM -------------
def send(msg):
    if not TG_TOKEN:
        print(msg); return
    requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                  data={"chat_id": TG_CHAT_ID, "text": msg}, timeout=10)

def fmt(sym, s, lag):
    d = {"CALL": "صاعدة 🟢 (CALL)", "PUT": "هابطة 🔴 (PUT)", "WAIT": "انتظار"}[s["direction"]]
    return (f"📡 {sym} | السعر {s['price']:.5f}\n"
            f"H1: {ARROW[s['h1']]} | M5: {ARROW[s['m5']]} | M1: {ARROW[s['m1']]}\n"
            f"حالة السوق: {s['state']} | نشاط {s['vol']:.2f}x | نظافة الاتجاه {s['er']:.2f}\n"
            f"فرصة: {d} | قوة {s['strength']} | انتهاء {EXPIRY_MIN}د\n"
            f"أسباب: {', '.join(s['reasons']) or '-'}\n"
            f"تأخر البيانات: {lag:.0f}ث\n"
            f"⚠️ غير مضمون، قارن السعر بشارت المنصة قبل الدخول")


# ------------- 8) LIVE LOOP (كل الأزواج) -------------
def run():
    last_bar = {}
    while True:
        found = []
        for sym in SYMBOLS:
            try:
                df = fetch_candles(sym)
                lag = (pd.Timestamp.now(tz="UTC") - df.time.iloc[-1]).total_seconds() - 60
                df = df.iloc[:-1]          # المكتملة فقط
                bar = df.time.iloc[-1]
                if last_bar.get(sym) == bar:
                    continue
                last_bar[sym] = bar
                if lag > MAX_DATA_LAG_SEC:
                    print(f"{sym}: تخطي، تأخر {lag:.0f}ث")
                    continue
                s = analyze(df)
                if s["direction"] != "WAIT" and s["strength"] >= MIN_SCORE:
                    found.append((s["strength"], sym, s, lag))
            except Exception as e:
                print(f"{sym} خطأ:", e)
        # أقوى الفرص أول
        for _, sym, s, lag in sorted(found, key=lambda x: -x[0])[:MAX_ALERTS_PER_MIN]:
            send(fmt(sym, s, lag))
        time.sleep(5)


# ------------- 9) BACKTEST -------------
def backtest(path):
    df = pd.read_csv(path, parse_dates=["time"])
    df["time"] = pd.to_datetime(df["time"], utc=True)
    wins = losses = 0
    for i in range(3100, len(df) - EXPIRY_MIN, 1):
        s = analyze(df.iloc[: i + 1])
        if s["direction"] == "WAIT" or s["strength"] < MIN_SCORE:
            continue
        entry, exit_ = df.close.iloc[i], df.close.iloc[i + EXPIRY_MIN]
        if exit_ == entry: continue
        ok = (exit_ > entry) == (s["direction"] == "CALL")
        wins += ok; losses += (not ok)
    n = wins + losses
    if not n:
        print("ما فيه صفقات"); return
    wr = wins / n
    be = 1 / (1 + PAYOUT)
    print(f"صفقات: {n} | فوز: {wr:.1%} | نقطة التعادل: {be:.1%}")
    print(f"صافي لكل 1 مخاطرة: {wins * PAYOUT - losses:.1f}")
    print("تحتاج 500+ صفقة على الأقل قبل أي استنتاج.")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "backtest":
        backtest(sys.argv[2])
    else:
        run()
