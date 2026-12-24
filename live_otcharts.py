"""إشارات حية من OTCharts (لا ينفذ صفقات). ضع signal_bot.py في نفس المجلد.
   python live_otcharts.py otc EURUSD_otc"""
import sys, time
from otcharts import Client
from signal_bot import Bot, TF

venue = sys.argv[1] if len(sys.argv) > 1 else "otc"          # otc = Pocket Option
symbol = sys.argv[2] if len(sys.argv) > 2 else "EURUSD_otc"

bot, cur = Bot(), None
print("متصل، أجمع أول 50 شمعة (نحو 8 دقائق)...", flush=True)
for tick in Client().stream(venue, symbol):                   # المفتاح من OTCHARTS_API_KEY
    price = float(tick.price)
    start = int(time.time() // TF * TF)
    if cur and start != cur[0]:
        bot.candle(*cur); cur = None
    if cur is None:
        cur = [start, price, price, price, price]
    else:
        cur[2] = max(cur[2], price); cur[3] = min(cur[3], price); cur[4] = price
