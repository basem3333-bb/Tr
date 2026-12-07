"""
OTC M1 analysis bot (informational only, not a guarantee).
Install: pip install pandas numpy requests
Test link:    python otc_bot.py test
Run live:     python otc_bot.py
Run backtest: python otc_bot.py backtest candles.csv
All pairs:    python otc_bot.py backtest-all ./candles_folder
"""
import os, sys, time, threading, datetime
import numpy as np
import pandas as pd
import requests

# ---------------- CONFIG ----------------
# كل الأزواج اللي تبي البوت يراقبها (الأسماء حسب OTCharts)
SYMBOLS = [
    "EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC", "AUDUSD_OTC", "USDCAD_OTC",
    "USDCHF_OTC", "NZDUSD_OTC", "EURGBP_OTC", "EURJPY_OTC", "GBPJPY_OTC",
]
MAX_ALERTS_PER_MIN = 3
OTC_API_KEY = os.getenv("OTCHARTS_API_KEY", "")
TG_TOKEN = os.getenv("BOT_TOKEN", "")
TG_CHAT_ID = os.getenv("ALERT_CHAT_ID", "")
OTC_BASE_URL = "https://otcharts.com"
EXPIRY_MIN = 3
PAYOUT = 0.85
ZONE_MAX_DIST_ATR = 1.0  # أقصى بعد للإغلاق عن حافة المنطقة (بوحدة ATR دقيقة)، أبعد من كذا = ممنوع
MAX_DIST_PIPS = 1.5      # أقصى بعد بالنقاط عن حافة المنطقة (يفوق ATR إذا عُرف حجم النقطة)
TOUCH_LOOKBACK = 3       # اللمس لازم يكون خلال آخر كم شمعة
MAX_DATA_LAG_SEC = 20  # تجاهل الإشارة إذا البيانات متأخرة
TELEGRAM_POLL_TIMEOUT = 20
BOT_STARTED_AT = time.time()
LAST_SCAN_AT = None
LAST_SCAN_OK = False
LAST_SCAN_ERRORS = 0
LAST_SCAN_PAIRS = 0
TELEGRAM_OFFSET = 0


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


def fetch_candles(symbol: str, count: int = 3200) -> pd.DataFrame:
    """جلب شموع OTC من واجهة OTCharts."""
    if not OTC_API_KEY:
        raise RuntimeError("متغير OTCHARTS_API_KEY غير موجود في Railway")
    api_symbol = symbol.replace("_OTC", "_otc")
    r = requests.get(
        f"{OTC_BASE_URL}/v1/candles",
        params={"venue": "otc", "symbol": api_symbol, "tf": 60, "limit": min(count, 5000)},
        headers={"Authorization": f"Bearer {OTC_API_KEY}"},
        timeout=15,
    )
    if r.status_code == 403:
        raise RuntimeError("OTCharts رفض الوصول: تحقق أن الخطة تفتح كتاب Pocket Option OTC")
    if r.status_code == 429:
        raise RuntimeError("تم بلوغ حد طلبات OTCharts")
    r.raise_for_status()
    payload = r.json()
    fetch_candles.last_open = payload.get("open", True)
    candles = payload.get("candles")
    if not candles:
        raise ValueError(f"لا توجد شموع راجعة للزوج {api_symbol}")
    df = parse_candles(candles)
    if len(df) < 60:
        raise ValueError(f"شموع غير كافية للزوج {api_symbol}: {len(df)}")
    return df


def connection_test():
    sym = SYMBOLS[0]
    print("الزوج:", sym)
    try:
        df = fetch_candles(sym)
    except Exception as e:
        print("فشل الاتصال/القراءة:", e)
        raw = getattr(fetch_candles, "last_raw", None)
        if raw: print("الرد الخام (أول 400 حرف، بدون مفتاحك):\n", raw[:400])
        return
    lag = (pd.Timestamp.now(tz="UTC") - df.time.iloc[-1]).total_seconds() - 60
    print(f"حالة الزوج حسب OTCharts: {'مفتوح' if getattr(fetch_candles, 'last_open', True) else 'مغلق'}")
    print(f"✅ جلبت {len(df)} شمعة | آخر شمعة {df.time.iloc[-1]} | تأخر {lag:.0f}ث")
    print(df.tail(3).to_string(index=False))
    if len(df) < WARMUP: print(f"⚠️ أقل من {WARMUP} شمعة، H1 وEMA50 ما بتشتغل زين")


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


# ------------- 5b) ZONES (مناطق فريمات M5/M15) -------------
def find_zones(df):
    zones = []
    for rule in ("5min", "15min"):
        d = resample(df, rule).tail(400).reset_index(drop=True)
        if len(d) < 30: continue
        tol = 0.5 * atr(d).iloc[-1]
        w = 3
        is_hi = d.high == d.high.rolling(2 * w + 1, center=True).max()
        is_lo = d.low == d.low.rolling(2 * w + 1, center=True).min()
        for kind, pts in (("S", sorted(d.low[is_lo])), ("R", sorted(d.high[is_hi]))):
            group = []
            for p in pts + [None]:
                if group and (p is None or p - group[-1] > tol):
                    if len(group) >= 2:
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


# ------------- 6) SIGNAL (لمس منطقة + شمعة تأكيد فقط) -------------
def analyze(df, pip=None) -> dict:
    """
    الإشارة تنطلق فقط من: لمس المنطقة + شمعة تأكيد. المؤشرات (RSI، H1)
    للمعلومة وترتيب القوة فقط، ما تقدر تطلق إشارة بنفسها.
    """
    ms = market_state(df)
    t1, t5, th1 = trend(df), trend(resample(df, "5min")), trend(resample(df, "1h"))
    a = atr(df).iloc[-1]
    out = dict(price=df.close.iloc[-1], direction="WAIT", strength=0, reasons=[],
               m1=t1, m5=t5, h1=th1, zone=None, zdist=None, **ms)
    if ms["state"] == "ميت":
        return out

    setup = find_setup(df, find_zones(df), a, pip)
    if not setup:
        return out
    z, side, dist = setup
    pats = patterns(df)
    if sum(d for _, d in pats) * side < 0:
        return out                         # نمط شموع معاكس للدخول

    r = rsi(df.close).iloc[-1]
    reasons = [("لمس دعم" if side == 1 else "لمس مقاومة") + f" {z['tf']}",
               "شمعة تأكيد صاعدة" if side == 1 else "شمعة تأكيد هابطة"]
    strength = 2
    if z["touches"] >= 3: strength += 1; reasons.append(f"{z['touches']} لمسات")
    if (side == 1 and r < 35) or (side == -1 and r > 65): strength += 1; reasons.append(f"RSI {r:.0f}")
    if th1 == side: strength += 1; reasons.append("H1 معه")
    reasons += [n for n, d in pats if d == side]
    out.update(direction="CALL" if side == 1 else "PUT", strength=strength,
               reasons=reasons, zone=z, zdist=dist)
    return out


# ------------- 7) TELEGRAM -------------
def send(msg, chat_id=None):
    """إرسال رسالة والتحقق من استجابة Telegram."""
    target = str(chat_id or TG_CHAT_ID).strip()
    if not TG_TOKEN:
        print("تعذر الإرسال: BOT_TOKEN غير مضبوط")
        return False
    if not target:
        print("تعذر الإرسال: ALERT_CHAT_ID غير مضبوط ولم يحدد chat_id")
        return False
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data={"chat_id": target, "text": msg}, timeout=15)
        response.raise_for_status()
        result = response.json()
        if not result.get("ok"):
            print("Telegram sendMessage رفض الطلب:", result)
            return False
        return True
    except Exception as exc:
        print("خطأ إرسال Telegram:", exc)
        return False


def telegram_poll_loop():
    """استقبال /start و/status و/help باستمرار في الخلفية."""
    global TELEGRAM_OFFSET
    if not TG_TOKEN:
        print("Telegram commands disabled: BOT_TOKEN missing", flush=True)
        return
    print("Telegram command listener started", flush=True)
    while True:
        try:
            response = requests.get(
                f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates",
                params={"offset": TELEGRAM_OFFSET, "timeout": TELEGRAM_POLL_TIMEOUT,
                       "allowed_updates": '["message"]'}, timeout=TELEGRAM_POLL_TIMEOUT + 10)
            response.raise_for_status()
            payload = response.json()
            if not payload.get("ok"):
                print("Telegram getUpdates error:", payload, flush=True)
                time.sleep(3)
                continue
            for update in payload.get("result", []):
                TELEGRAM_OFFSET = max(TELEGRAM_OFFSET, update.get("update_id", 0) + 1)
                message = update.get("message") or {}
                chat = message.get("chat") or {}
                chat_id = chat.get("id")
                text_in = (message.get("text") or "").strip().lower()
                if not chat_id or not text_in.startswith("/"):
                    continue
                command = text_in.split()[0].split("@")[0]
                if command in ("/start", "/help"):
                    reply = ("🤖 بوت OTC يعمل لاستقبال الأوامر.\n"
                             "الأوامر المتاحة:\n/start - بدء البوت\n"
                             "/status - حالة البوت والبيانات\n/help - المساعدة\n\n"
                             "التنبيهات معلوماتية وتجريبية وليست ضماناً للربح.")
                elif command == "/status":
                    scan = (datetime.datetime.fromtimestamp(LAST_SCAN_AT, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                            if LAST_SCAN_AT else "لم تكتمل دورة فحص بعد")
                    state = "يعمل" if LAST_SCAN_OK else "لم تكتمل دورة فحص ناجحة بعد"
                    reply = (f"📡 حالة بوت OTC: {state}\n"
                             f"آخر فحص: {scan}\nالأزواج التي فُحصت: {LAST_SCAN_PAIRS}\n"
                             f"أخطاء آخر فحص: {LAST_SCAN_ERRORS}\n"
                             f"مدة التشغيل: {(time.time()-BOT_STARTED_AT)/60:.0f} دقيقة")
                else:
                    reply = "الأمر غير معروف. أرسل /start أو /status أو /help"
                send(reply, chat_id=chat_id)
        except Exception as exc:
            print("Telegram polling error:", exc, flush=True)
            time.sleep(3)

def fmt(sym, s, lag):
    pip = pip_size(sym)
    z = s["zone"]
    d = {"CALL": "صاعدة 🟢 (CALL)", "PUT": "هابطة 🔴 (PUT)"}[s["direction"]]
    tf = "فريمات كبيرة (M15)" if z["tf"] == "15min" else "M5"
    return (f"⏱ M1 | {sym.replace('_OTC', '')} | السعر {s['price']:.5f}\n"
            f"اتجاه H1: {ARROW[s['h1']]} | اتجاه M5: {ARROW[s['m5']]} (معلومات مساعدة وليست شرط دخول)\n\n"
            f"🔔 توقع M1: الشمعة القادمة {d} | الانتهاء {EXPIRY_MIN} دقائق\n"
            f"المنطقة: {z['lo']:.5f} – {z['hi']:.5f} (عرض {(z['hi'] - z['lo']) / pip:.1f} نقطة) | منطقة {tf} | {z['touches']} لمسات\n"
            f"✅ لمس {'الدعم' if s['direction'] == 'CALL' else 'المقاومة'} + شمعة تأكيد | بعد {s['zdist'] / pip:.1f} نقطة عن الحافة\n"
            f"تأخر البيانات: {lag:.0f} ثانية\n"
            f"⚠️ غير مثبتة، قارن السعر بشارت المنصة قبل الدخول")


# ------------- 8) LIVE LOOP (كل الأزواج) -------------
def run():
    global LAST_SCAN_AT, LAST_SCAN_OK, LAST_SCAN_ERRORS, LAST_SCAN_PAIRS
    last_bar = {}
    threading.Thread(target=telegram_poll_loop, daemon=True, name="telegram-poll").start()
    print("OTC scanner started", flush=True)
    while True:
        cycle_start = time.monotonic()
        found = []
        cycle_errors = 0
        checked_pairs = 0
        for sym in SYMBOLS:
            try:
                df = fetch_candles(sym)
                checked_pairs += 1
                if getattr(fetch_candles, "last_open", True) is False:
                    print(f"{sym}: السوق مغلق حسب OTCharts؛ تم منع الإشارة")
                    continue
                lag = (pd.Timestamp.now(tz="UTC") - df.time.iloc[-1]).total_seconds() - 60
                if lag > MAX_DATA_LAG_SEC:
                    print(f"{sym}: بيانات قديمة ({lag:.0f}ث)، تم منع الإشارة")
                    continue
                df = df.iloc[:-1]
                if len(df) < WARMUP:
                    print(f"{sym}: شموع غير كافية بعد استبعاد الشمعة الحالية")
                    continue
                bar = df.time.iloc[-1]
                if last_bar.get(sym) == bar:
                    continue
                last_bar[sym] = bar
                s = analyze(df, pip_size(sym))
                if s["direction"] != "WAIT":
                    found.append((s["strength"], sym, s, lag))
            except Exception as e:
                cycle_errors += 1
                print(f"{sym} خطأ:", e, flush=True)
        LAST_SCAN_AT = time.time()
        LAST_SCAN_ERRORS = cycle_errors
        LAST_SCAN_PAIRS = checked_pairs
        LAST_SCAN_OK = checked_pairs > 0 and cycle_errors < len(SYMBOLS)
        print(f"Scan complete: checked={checked_pairs}, errors={cycle_errors}, signals={len(found)}", flush=True)
        for _, sym, s, lag in sorted(found, key=lambda x: -x[0])[:MAX_ALERTS_PER_MIN]:
            send(fmt(sym, s, lag))
        elapsed = time.monotonic() - cycle_start
        time.sleep(max(1, 60 - elapsed))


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
    elif len(sys.argv) >= 2 and sys.argv[1] == "test":
        connection_test()
    elif len(sys.argv) >= 3 and sys.argv[1] == "backtest-all":
        backtest_all(sys.argv[2])
    else:
        run()
