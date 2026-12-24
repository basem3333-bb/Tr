"""إشارات حية من OTCharts (لا ينفذ صفقات). ضع signal_bot.py في نفس المجلد.
   python live_otcharts.py otc EURUSD_otc"""
import sys, time
from otcharts import Client
from signal_bot import Bot, TF

venue = sys.argv[1] if len(sys.argv) > 1 else "otc"          # otc = Pocket Option
symbol = sys.argv[2] if len(sys.argv) > 2 else "EURUSD_otc"

import os, threading, urllib.parse, urllib.request
import builtins, signal_bot

TOKEN, CHAT = os.environ["TELEGRAM_BOT_TOKEN"], os.environ["TELEGRAM_CHAT_ID"]

def send(text):
    try:
        data = urllib.parse.urlencode({"chat_id": CHAT, "text": text}).encode()
        urllib.request.urlopen(f"https://api.telegram.org/bot{TOKEN}/sendMessage", data, timeout=10)
    except Exception as e:
        builtins.print("تعذر الإرسال إلى تلجرام:", type(e).__name__)

def say(*args, **kw):                       # يطبع الإشارة والنتيجة ويرسلها
    builtins.print(*args, **kw)
    text = f"{symbol}\n" + " ".join(map(str, args))
    threading.Thread(target=send, args=(text,), daemon=True).start()

signal_bot.print = say
send(f"البوت اشتغل: {symbol}")

bot, cur = Bot(), None
print("متصل، أجمع أول 50 شمعة (نحو 8 دقائق)...", flush=True)
for tick in Client().stream(venue, symbol):                   # المفتاح من OTCHARTS_API_KEY
    price = float(tick.price)
    start = int(time.time() // TF * TF)
    if cur and start != cur[0]:
        bot.candle(*cur)
        print(f"{time.strftime('%H:%M:%S')}  شمعة {bot.n}  إغلاق {cur[4]}", flush=True); cur = None
    if cur is None:
        cur = [start, price, price, price, price]
    else:
        cur[2] = max(cur[2], price); cur[3] = min(cur[3], price); cur[4] = price
