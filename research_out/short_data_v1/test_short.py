"""A1 checks — synthetic paths with known answers, then the real frame (sanity of RS2 / AS2 against the long side)."""
import os, sys, numpy as np
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import trail_v2_short, S_                                              # noqa: E402

def run(o, h, l, c, atr=0.02):
    n = len(o); o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    r, xb = trail_v2_short(o, h, l, c, np.full(n, atr), np.array([0], np.int64), np.full(n, n, np.int64), S_)
    return float(r[0]), int(xb[0])

e = 100 * (1 - S_)
# (a) steady 10 % decline over the 60-bar horizon → time stop at the close: r = 1 − 90·(1+S)/e
p = np.linspace(100, 90, 70); r, x = run(p, p * 1.001, p * 0.999, p)
exp = 1 - p[60] * (1 + S_) / (p[1] * (1 - S_)); assert abs(r - exp) < 1e-9 and x == 60, (r, exp, x); print("a steady decline ok", round(r, 4), x)
# (b) gap up 20 % at the open of bar 2 → hard stop through the gap, exit at that open
o = [100, 100, 120] + [120] * 60; c = o[:]; h = [x * 1.001 for x in o]; l = [x * 0.999 for x in o]
r, x = run(o, h, l, c); assert abs(r - (1 - 120 * (1 + S_) / e)) < 1e-9 and x == 2, (r, x); print("b gap through hard stop ok", round(r, 4), x)
# (c) intraday high touches +15 % on bar 1 → stopped at the hard stop price
o = [100, 100] + [100] * 61; h = [100, 116] + [100] * 61; l = [99] * 63; c = [100] * 63
r, x = run(o, h, l, c); assert abs(r - (1 - e * 1.15 * (1 + S_) / e)) < 1e-9 and x == 1, (r, x); print("c intraday hard stop ok", round(r, 4), x)
# (d) falls 40 %, then rallies: trail = 15 % (12×ATR 1 % clipped to 15 %) above the trough → covered at trough × 1.15
down = list(np.linspace(100, 60, 20)); up = list(np.linspace(60, 90, 20)); path = [100] + down + up + [90] * 30
o = path; c = path; h = [x * 1.002 for x in path]; l = [x * 0.998 for x in path]
r, x = run(o, h, l, c, atr=0.01)
trough = min(l[1:x]); ts = trough * 1.15; e = o[1] * (1 - S_)
exp = 1 - (o[x] if o[x] >= ts else ts) * (1 + S_) / e          # opens above the stop → covered at the open
assert abs(r - exp) < 1e-3, (r, exp); print("d trailing stop ok", round(r, 4), x, "trough", round(trough, 2))
print("synthetic: all 4 pass")
