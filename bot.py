import os
import time
import requests
import pandas as pd
import yfinance as yf

TOKEN = os.environ["BOT_TOKEN"]
API = f"https://api.telegram.org/bot{TOKEN}"
PAYOUT = 0.85  # عدّلها حسب ربح الصفقة في المنصة
BREAKEVEN = 1 / (1 + PAYOUT)

SYMBOLS = {
    "EURUSD": "EURUSD=X",
    "GBPUSD": "GBPUSD=X",
    "USDJPY": "USDJPY=X",
    "AUDUSD": "AUDUSD=X",
    "USDCAD": "USDCAD=X",
}


def get_data(symbol, interval="5m", period="30d"):
    df = yf.download(symbol, interval=interval, period=period,
                     progress=False, auto_adjust=True)
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    return df.dropna()


def add_indicators(df):
    c = df["Close"]
    d = c.diff()
    gain = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    df["rsi"] = 100 - 100 / (1 + gain / loss)
    ma = c.rolling(20).mean()
    sd = c.rolling(20).std()
    df["upper"] = ma + 2 * sd
    df["lower"] = ma - 2 * sd
    return df


def signal_of(rsi, close, upper, lower):
    if rsi < 30 and close <= lower:
        return "CALL"  # صعود
    if rsi > 70 and close >= upper:
        return "PUT"  # هبوط
    return None


def current_signal(name):
    df = add_indicators(get_data(SYMBOLS[name])).dropna()
    r = df.iloc[-2]  # آخر شمعة مكتملة
    sig = signal_of(r["rsi"], r["Close"], r["upper"], r["lower"])
    txt = f"{name} | RSI {r['rsi']:.1f} | السعر {r['Close']:.5f}"
    if sig:
        return f"🔔 {sig}\n{txt}\nمدة الصفقة المقترحة: 5 دقائق"
    return f"⏸ لا توجد إشارة\n{txt}"


def backtest(name, expiry=1):
    df = add_indicators(get_data(SYMBOLS[name])).dropna().reset_index(drop=True)
    closes = df["Close"].tolist()
    wins = losses = 0
    for i in range(len(df) - expiry):
        r = df.iloc[i]
        sig = signal_of(r["rsi"], r["Close"], r["upper"], r["lower"])
        if not sig:
            continue
        up = closes[i + expiry] > closes[i]
        if (sig == "CALL" and up) or (sig == "PUT" and not up):
            wins += 1
        else:
            losses += 1
    n = wins + losses
    if n == 0:
        return f"{name}: لا توجد صفقات كافية للاختبار"
    rate = wins / n
    profit = wins * PAYOUT - losses
    verdict = "✅ فوق نقطة التعادل" if rate > BREAKEVEN else "❌ تحت نقطة التعادل (خسارة)"
    return (f"📊 اختبار {name} (آخر 30 يوم، شمعة 5د)\n"
            f"صفقات: {n} | فوز: {wins} | خسارة: {losses}\n"
            f"نسبة النجاح: {rate:.1%} (التعادل {BREAKEVEN:.1%})\n"
            f"صافي بوحدات الرهان: {profit:+.1f}\n{verdict}\n"
            "تنبيه: النتائج السابقة لا تضمن المستقبل.")


def send(chat_id, text):
    requests.post(f"{API}/sendMessage",
                  json={"chat_id": chat_id, "text": text}, timeout=20)


def handle(chat_id, text):
    parts = text.strip().split()
    cmd = parts[0].lower()
    arg = parts[1].upper() if len(parts) > 1 else "EURUSD"
    if cmd == "/start":
        send(chat_id, "الأوامر:\n/signal EURUSD\n/scan\n/backtest EURUSD\n"
                      "الأزواج: " + ", ".join(SYMBOLS))
    elif cmd == "/signal" and arg in SYMBOLS:
        send(chat_id, current_signal(arg))
    elif cmd == "/scan":
        send(chat_id, "\n\n".join(current_signal(n) for n in SYMBOLS))
    elif cmd == "/backtest" and arg in SYMBOLS:
        send(chat_id, backtest(arg))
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
