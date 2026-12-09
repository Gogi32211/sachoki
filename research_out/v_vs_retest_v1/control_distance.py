"""V_VS_RETEST_V1 control (added before reporting): is the HL1-height effect just distance? Driftless random-walk (gambler's ruin)
baseline from the HL1 confirmation close: P0(fail) = (T − close_c) / (T − low_L). Actual vs baseline by HL1-height tercile."""
import os, sys
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import run as R
bk = R.Book21(first="2004-01-02", last="2026-10-28")
tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
oL, oH, oC, oB, oR = R.events(bk.h, bk.l, starts, ends)
atrL = bk.atrp[oL] * bk.c[oL]; zone = bk.l[oL] + atrL; tgt = np.maximum(bk.h[oB], bk.l[oL] + 4 * atrL)
res, when = R.outcomes(bk.h, bk.l, bk.ends_of, oL, oC, tgt, zone)
m0 = L5[oC] & (res != 4) & (res != 0)                              # resolved, not pre-broken
hh = (bk.l[oH] - bk.l[oL]) / atrL
p0 = np.clip((tgt - bk.c[oC]) / (tgt - bk.l[oL]), 0, 1)
cuts = [0.5518, 1.3032]                                            # the tercile cuts of the main run
t3 = np.digitize(hh, cuts)
print("n", int(m0.sum()))
for t in (0, 1, 2):
    s = m0 & (t3 == t)
    act = float(np.mean(res[s] == 3)); base = float(np.mean(p0[s]))
    print(f"HL1 height T{t + 1}: n {int(s.sum())}  actual FAIL {act * 100:.1f} %  random-walk baseline {base * 100:.1f} %  ratio {act / base:.2f}"
          f"  | close→low {np.median((bk.c[oC][s] - bk.l[oL][s]) / atrL[s]):.2f} ATR, close→target {np.median((tgt[s] - bk.c[oC][s]) / atrL[s]):.2f} ATR")
