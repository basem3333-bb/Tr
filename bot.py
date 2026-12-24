//@version=6
indicator("مناطق 3 لمسات - ارتداد وإعادة اختبار", overlay=true)

pivLen   = input.int(3, "قوة القمة/القاع", minval=1)
minTouch = input.int(3, "أقل عدد لمسات", minval=2)
zoneATR  = input.float(0.3, "عرض المنطقة × ATR")
maxWait  = input.int(30, "أقصى انتظار لإعادة الاختبار (شموع)")
bodyMin  = input.float(70, "أقل جسم لشمعة التأكيد %")
adxMin   = input.float(25, "أقل ADX")
expSec   = input.int(30, "الانتهاء بالثواني")

useBounce = input.bool(false, "إشارات الارتداد أيضًا")

expBars = int(math.max(1, math.round(expSec / timeframe.in_seconds())))
atr  = ta.atr(14)
tol  = atr * zoneATR
e9   = ta.ema(close, 9)
e21  = ta.ema(close, 21)
[diP, diM, adx] = ta.dmi(14, 14)

// تأكيد انتهاء التصحيح: شمعة قوية تغلق خارج مدى السابقة
rng     = high - low
strong  = rng > 0 and math.abs(close - open) / rng * 100 >= bodyMin
confUp  = strong and close > open and close > high[1] and e9 > e21 and adx >= adxMin
confDn  = strong and close < open and close < low[1] and e9 < e21 and adx >= adxMin

var piv = array.new<float>()
ph = ta.pivothigh(high, pivLen, pivLen)
pl = ta.pivotlow(low, pivLen, pivLen)
if not na(ph)
    piv.push(ph)
if not na(pl)
    piv.push(pl)
while piv.size() > 40
    piv.shift()

float brkUp = na
float brkDn = na
bool bncUp = false
bool bncDn = false
float nearRes = na
float nearSup = na

if barstate.isconfirmed and piv.size() >= minTouch
    for p in piv
        n = 0
        s = 0.0
        for q in piv
            if math.abs(q - p) <= tol
                n += 1
                s += q
        if n >= minTouch
            lv = s / n
            up = lv + tol
            dn = lv - tol
            if lv > close and (na(nearRes) or lv < nearRes)
                nearRes := lv
            if lv < close and (na(nearSup) or lv > nearSup)
                nearSup := lv
            if close > up and close[1] <= up
                brkUp := lv
            if close < dn and close[1] >= dn
                brkDn := lv
            if low <= up and close > up and close[1] > up
                bncUp := true
            if high >= dn and close < dn and close[1] < dn
                bncDn := true

var float rLv = na
var int rDir = 0
var int rBar = 0
var bool touched = false
int dir = 0
int kind = 0 // 0 ارتداد ، 1 إعادة اختبار

if barstate.isconfirmed
    if rDir != 0
        failed = rDir == 1 ? close < rLv - tol : close > rLv + tol
        if failed or bar_index - rBar > maxWait
            rDir := 0
        else
            if (rDir == 1 and low <= rLv + tol) or (rDir == -1 and high >= rLv - tol)
                touched := true
            if touched and rDir == 1 and confUp and close > rLv + tol
                dir := 1
                kind := 1
                rDir := 0
            else if touched and rDir == -1 and confDn and close < rLv - tol
                dir := -1
                kind := 1
                rDir := 0
    if rDir == 0 and dir == 0
        if not na(brkUp)
            rDir := 1
            rLv := brkUp
            rBar := bar_index
            touched := false
        else if not na(brkDn)
            rDir := -1
            rLv := brkDn
            rBar := bar_index
            touched := false
        else if useBounce and bncUp and confUp
            dir := 1
        else if useBounce and bncDn and confDn
            dir := -1

// صفقة واحدة في كل مرة
var int pDir = 0
var int pKind = 0
var int pBar = 0
var wins = array.new<int>(4, 0)
var loss = array.new<int>(4, 0)

if barstate.isconfirmed and pDir != 0 and bar_index == pBar + expBars
    entry = open[expBars - 1]
    i = pKind * 2 + (pDir == 1 ? 0 : 1)
    if (close - entry) * pDir > 0
        wins.set(i, wins.get(i) + 1)
    else if close != entry
        loss.set(i, loss.get(i) + 1)
    pDir := 0

bool newSig = false
if dir != 0 and pDir == 0
    pDir := dir
    pKind := kind
    pBar := bar_index
    newSig := true

plotshape(newSig and dir == 1 and kind == 0, "ارتداد CALL", shape.triangleup, location.belowbar, color.green, text="ارتداد")
plotshape(newSig and dir == -1 and kind == 0, "ارتداد PUT", shape.triangledown, location.abovebar, color.red, text="ارتداد")
plotshape(newSig and dir == 1 and kind == 1, "إعادة اختبار CALL", shape.labelup, location.belowbar, color.green, text="R", textcolor=color.white)
plotshape(newSig and dir == -1 and kind == 1, "إعادة اختبار PUT", shape.labeldown, location.abovebar, color.red, text="R", textcolor=color.white)
plot(rDir != 0 ? rLv : na, "منطقة تنتظر الاختبار", color.purple, 2, plot.style_linebr)

plot(nearRes, "أقرب مقاومة", color.red, 1, plot.style_circles)
plot(nearSup, "أقرب دعم", color.green, 1, plot.style_circles)

var table t = table.new(position.top_right, 4, 5, bgcolor=color.white, border_width=1, border_color=color.gray)

row(r, a, w, l) =>
    table.cell(t, 0, r, a)
    table.cell(t, 1, r, str.tostring(w))
    table.cell(t, 2, r, str.tostring(l))
    table.cell(t, 3, r, w + l > 0 ? str.tostring(100.0 * w / (w + l), "#.0") + "%" : "-")

if barstate.islast
    table.cell(t, 0, 0, "النوع")
    table.cell(t, 1, 0, "ربح")
    table.cell(t, 2, 0, "خسارة")
    table.cell(t, 3, 0, "النسبة")
    row(1, "ارتداد CALL", wins.get(0), loss.get(0))
    row(2, "ارتداد PUT", wins.get(1), loss.get(1))
    row(3, "اختبار CALL", wins.get(2), loss.get(2))
    row(4, "اختبار PUT", wins.get(3), loss.get(3))
