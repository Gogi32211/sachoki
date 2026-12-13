"""QM_BREAKOUT_V1 — POST-HOC, descriptive (after the sealed run, 2026-12-14). The sealed descriptive line "the same decision bars with the
Book exit" used only bars whose NEXT day traded above the level, i.e. it is conditioned on next-day strength while the Book entry is the
next OPEN -> biased upward (+3.1 / +2.1 %). Clean version here: EVERY setup bar t (no breakout condition), Book21 entry at the next open,
Book exit; M = market excess %, A2 = excess vs date x price band x ATR quintile. Same feature code as features.py.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/qm_breakout_v1/posthoc_setup_book.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, day_bound  # noqa: E402
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n; M2 = bk.market_excess(); A2 = bk.A2; R2 = bk.R2
o, h, l, c = bk.o, bk.h, bk.l, bk.c; av = B.avg_vol_20d.to_numpy(float); D = bk.D.astype(str); tk = bk.tk
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); ends = bk.ends_of
S_ = pd.Series; roll = lambda x, w, fn: getattr(S_(x).rolling(w, min_periods=w), fn)().to_numpy(); lag = lambda x, k: np.r_[np.full(k, np.nan), x[:-k]]
SE = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[SE.row[SE.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[SE.bad_row[(SE.cls == "BADPRINT") & (SE.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, sof)]) > 0
with np.errstate(invalid="ignore", divide="ignore"):
    uni = ((idx - sof) >= 130) & (c >= 8) & (c * av >= 10e6) & ~badw & ~bk.bad_window & (idx + 1 < ends)
    ret = lambda k: c / lag(c, k) - 1; mom = np.fmax(np.fmax(ret(21), ret(63)), ret(126)); leader = mom >= 0.30
    rng_ = h / l - 1; adr = roll(rng_, 20, "mean"); s10, s20, s50 = roll(c, 10, "mean"), roll(c, 20, "mean"), roll(c, 50, "mean"); hh40 = roll(h, 40, "max")
    pos = S_(h).rolling(40, min_periods=40).apply(lambda x: 39 - int(np.argmax(x)), raw=True).to_numpy()
    tight = roll(rng_, 5, "mean") <= 0.75 * adr; hlow = roll(l, 5, "min") > lag(roll(l, 5, "min"), 5)
    near = (np.abs(c / s10 - 1) <= adr) & (s20 >= s50) & (c >= hh40 * 0.75)
    base1 = (pos >= 10) & (pos <= 40) & tight & hlow & near & (c >= s20) & (s10 >= s20)
    base2 = (pos >= 5) & (pos <= 40) & tight & hlow & near & (c >= s20 * 0.98) & (s10 >= s20 * 0.99)
    level = roll(h, 5, "max"); brk1 = np.r_[h[1:] > level[:-1], False]
okb = bk.ok & np.isfinite(M2) & np.isfinite(A2) & uni
yr = S_(D).str[:4].astype(int).to_numpy(); ERAS = {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}


def st(mask):
    m = mask & okb
    if m.sum() < 50: return {"n": int(m.sum())}
    yy = S_(M2[m]).groupby(yr[m]).mean()
    r = {"n": int(m.sum()), "days": int(len(np.unique(D[m]))), "tickers": int(len(np.unique(tk[m]))), "M_%": round(float(M2[m].mean()), 3),
         "M_CI95": [round(day_bound(M2[m], D[m], 0.025), 3), round(day_bound(M2[m], D[m], 0.025, side=-1), 3)], "A2_%": round(float(A2[m].mean()), 3),
         "A2_CI95": [round(day_bound(A2[m], D[m], 0.025), 3), round(day_bound(A2[m], D[m], 0.025, side=-1), 3)],
         "raw_%": round(float(R2[m].mean()), 3), "median_M_%": round(float(np.median(M2[m])), 3), "win_%": round(100 * float((R2[m] > 0).mean()), 1),
         "years_M_pos": f"{int((yy > 0).sum())}/{len(yy)}"}
    for e, (a, b_) in ERAS.items():
        mm = m & (yr >= a) & (yr <= b_); r[e] = {"n": int(mm.sum()), "M": round(float(M2[mm].mean()), 3) if mm.any() else None, "A2": round(float(A2[mm].mean()), 3) if mm.any() else None}
    return r


sc5, sc4 = leader & (adr >= 0.05), leader & (adr >= 0.04)
OUT = {"H1 setup, every bar": st(sc5 & base1), "H2 setup, every bar": st(sc4 & base2),
       "leaders ADR>=4 % WITHOUT the pause": st(sc4 & ~base2), "all universe rows ($10M)": st(np.ones(n, bool)),
       "H1 setup, next day ABOVE the level (the biased sealed line)": st(sc5 & base1 & brk1), "H1 setup, next day NOT above the level": st(sc5 & base1 & ~brk1),
       "H2 setup, next day ABOVE the level": st(sc4 & base2 & brk1), "H2 setup, next day NOT above the level": st(sc4 & base2 & ~brk1)}
json.dump(OUT, open(f"{H}/posthoc_setup_book.json", "w"), indent=1, ensure_ascii=False)
for k, v in OUT.items(): print(k, v)
