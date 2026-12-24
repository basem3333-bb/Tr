"""بوت إشارات فقط (لا ينفذ صفقات). يقرأ ملف أسعار سطوره: الوقت_بالثواني,السعر
التشغيل:  python signal_bot.py ticks.csv          (فحص ملف)
          python signal_bot.py ticks.csv --live   (متابعة الملف أثناء تحديثه)"""
import sys, time, csv
from collections import deque

TF, EXPIRY, MIN_TOUCH, ZONE_ATR, MAX_WAIT, BODY, ADX_MIN = 10, 30, 3, 0.3, 30, 0.70, 25

def rma(old, new, n): return new if old is None else old + (new - old) / n

class Bot:
    def __init__(self):
        self.n = 0; self.prev = None; self.win = deque(maxlen=7); self.piv = deque(maxlen=40)
        self.e9 = self.e21 = self.atr = self.pdm = self.mdm = self.adx = None
        self.setup = None; self.trade = None; self.stats = {"CALL": [0, 0], "PUT": [0, 0]}

    def candle(self, t, o, h, l, c):
        self.n += 1; p = self.prev; self.prev = (o, h, l, c)
        self.e9 = rma(self.e9, c, 5); self.e21 = rma(self.e21, c, 11)  # EMA 9 و 21
        self.settle(t, o, c)
        if p is None: return
        ph, pl, pc = p[1], p[2], p[3]
        up, down = h - ph, pl - l
        self.atr = rma(self.atr, max(h - l, abs(h - pc), abs(l - pc)), 14)
        self.pdm = rma(self.pdm, up if up > down and up > 0 else 0, 14)
        self.mdm = rma(self.mdm, down if down > up and down > 0 else 0, 14)
        total = self.pdm + self.mdm
        self.adx = rma(self.adx, 100 * abs(self.pdm - self.mdm) / total if total else 0, 14)

        self.win.append((h, l))
        if len(self.win) == 7:
            mh, ml = self.win[3]
            if mh == max(x[0] for x in self.win): self.piv.append(mh)
            if ml == min(x[1] for x in self.win): self.piv.append(ml)
        if self.n < 50: return

        tol = self.atr * ZONE_ATR
        strong = h > l and abs(c - o) / (h - l) >= BODY and self.adx >= ADX_MIN
        if self.setup:
            d, lv, start, touched = self.setup
            if (c - lv) * d < -tol or self.n - start > MAX_WAIT:
                self.setup = None
            else:
                touched = touched or (l <= lv + tol if d == 1 else h >= lv - tol)
                self.setup = (d, lv, start, touched)
                ok = (c > o and c > ph) if d == 1 else (c < o and c < pl)
                if touched and strong and ok and (c - lv) * d > tol and (self.e9 - self.e21) * d > 0:
                    self.setup = None
                    if not self.trade:
                        self.trade = {"dir": d, "t": t, "entry": None}
                        print(f"{time.strftime('%H:%M:%S', time.localtime(t + TF))}  إشارة {'CALL' if d == 1 else 'PUT'}  المنطقة {lv:.5f}", flush=True)
                    return
        if not self.setup:
            for x in self.piv:
                near = [y for y in self.piv if abs(y - x) <= tol]
                if len(near) < MIN_TOUCH: continue
                lv = sum(near) / len(near)
                if c > lv + tol and pc <= lv + tol: self.setup = (1, lv, self.n, False); break
                if c < lv - tol and pc >= lv - tol: self.setup = (-1, lv, self.n, False); break

    def settle(self, t, o, c):
        tr = self.trade
        if not tr: return
        if tr["entry"] is None: tr["entry"] = o
        if t < tr["t"] + EXPIRY: return
        name = "CALL" if tr["dir"] == 1 else "PUT"
        diff = (c - tr["entry"]) * tr["dir"]
        res = "ربح" if diff > 0 else "خسارة" if diff < 0 else "تعادل"
        if diff: self.stats[name][0 if diff > 0 else 1] += 1
        with open("results.csv", "a", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerow([int(tr["t"]), name, tr["entry"], c, res])
        print(f"   النتيجة: {res}   (ربح، خسارة) {self.stats}", flush=True)
        self.trade = None

def ticks(path, live):
    with open(path) as f:
        buf = ""
        while True:
            line = f.readline()
            buf += line
            if not line:
                if not live: line, buf = buf, ""
                if live: time.sleep(0.2); continue
                if not line: return
            elif not buf.endswith("\n"): continue
            else: line, buf = buf, ""
            try:
                t, price = line.split(",")[:2]
                yield float(t), float(price)
            except ValueError:
                pass

def run(path, live=False):
    bot, cur = Bot(), None
    for t, price in ticks(path, live):
        start = int(t // TF * TF)
        if cur and start != cur[0]:
            bot.candle(*cur); cur = None
        if cur is None: cur = [start, price, price, price, price]
        else: cur[2] = max(cur[2], price); cur[3] = min(cur[3], price); cur[4] = price
    print("الملخص:", bot.stats)

if __name__ == "__main__":
    if len(sys.argv) < 2: sys.exit(__doc__)
    run(sys.argv[1], "--live" in sys.argv)
