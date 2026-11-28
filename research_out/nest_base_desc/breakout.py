"""NEST_BREAKOUT_DESC — descriptive, not sealed. User 2026-11-28 "ki, shevamowmot gardghvevis dghe": the DAY price leaves
the contraction, inside the NEST context. Fixed before outcomes:
  BO(t)  = close[t] > max high t−25..t−1 AND close[t−1] <= max high t−26..t−2 (first close above the prior 25-day high)
  context is read on t−1 (before the breakout): NEST(t−1) = IMP ∧ BASE ∧ CONTR ∧ LOW on t−1; NEST5 = NEST on any of t−5..t−1
  arms: every BO (control) · BO ∧ NEST(t−1) · BO ∧ NEST5 · BO ∧ CONTR(t−1) only · BO ∧ IMP∧BASE∧LOW(t−1) ∧ ¬CONTR (wide base)
        · BO ∧ BASE∧CONTR∧LOW(t−1) ∧ ¬IMP · BO ∧ NEST5 split by price band, SPY regime (> EMA200) and breakout volume (>= 1.5 × avg20)
(original NEST_BASE_DESC docstring follows)
NEST_BASE_DESC — descriptive, not sealed. User 2026-11-28 (AMD: the accumulation really began Nov 2025 after the Oct impulse,
then from February the range narrowed inside the big base): "ki, daiwye am 4 pirobit". Four conditions fixed before outcomes:
  IMP     impulse before the base: max high t−99..t >= 1.4 × min low t−249..t−100
  BASE    big base: 100-day range (max high / min low t−99..t − 1) in 25 %..60 %
  CONTR   contraction: 25-day range <= 0.5 × the 100-day range AND <= 25 %
  LOW     position: close in the lower half of the 100-day range
  NEST = all four. Reported: each alone, NEST, NEST minus each condition (leave-one-out), NEST with the UPPER half, and the
  first day of NEST (not NEST on any of the 10 bars before). AMD 2025-26 dates printed as the anchor check.
Liquid-500 point-in-time; M20 / M60 = h20 / h60 − same-day L500 mean (entry next open); day-mean with 95 % day bootstrap;
windows 2004-12 / 2013-21 / 2022-26; years positive; median; top-10 tickers removed; A2 (ATR-matched); price bands."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2003-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]; idx = np.arange(n)
def hz(k):
    j = idx + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm_(y):
    k = L500 & np.isfinite(y); return y - pd.Series(y[k]).groupby(D[k]).mean().reindex(D).to_numpy()
M20, M60 = dm_(H20), dm_(H60)
G = lambda s: pd.Series(s).groupby(tk)
roll = lambda s, w, f, sh=0: G(s).transform(lambda x: getattr(x.shift(sh).rolling(w, min_periods=w), f)()).to_numpy()
hi100, lo100 = roll(h, 100, "max"), roll(l, 100, "min")
hi25, lo25 = roll(h, 25, "max"), roll(l, 25, "min")
lopre = roll(l, 150, "min", sh=100)                      # min low t−249..t−100
R100 = hi100 / lo100 - 1; R25 = hi25 / lo25 - 1
IMP = hi100 >= 1.4 * lopre
BASE = (R100 >= 0.25) & (R100 <= 0.60)
CONTR = (R25 <= 0.5 * R100) & (R25 <= 0.25)
POS = (c - lo100) / (hi100 - lo100)
LOW = POS <= 0.5; HIGH = POS > 0.5
NEST = IMP & BASE & CONTR & LOW

def lag(a, k=1):
    j = idx - k; okk = (j >= 0); okk[okk] &= tk[j[okk]] == tk[okk]; return okk & a[np.where(okk, j, 0)]
hi25p = roll(h, 25, "max", sh=1)                                    # max high t−25..t−1
BO = (c > hi25p) & ~lag(c > hi25p)
N1 = lag(NEST); N5 = np.zeros(n, bool)
for k in range(1, 6): N5 |= lag(NEST, k)
C1, IBL1, BCL1, I1 = lag(CONTR), lag(IMP & BASE & LOW), lag(BASE & CONTR & LOW), lag(IMP)
import duckdb, studio.paths as P
sys.path.insert(0, f"{ROOT}/backend")
from spy_regime import spy_up_flags
f = spy_up_flags(); UP = pd.Series(D).map(f).fillna(False).to_numpy(bool)
VOLX = Bf.volume.to_numpy(float) >= 1.5 * Bf.avg_vol_20d.to_numpy(float)
log("L500 shares: BO", round(float(BO[L500].mean()), 4), "BO∧NEST1", round(float((BO & N1)[L500].mean()), 5), "BO∧NEST5", round(float((BO & N5)[L500].mean()), 5))
a = np.flatnonzero((Bf.sym.to_numpy() == "AMD") & (D >= "2026-02-01") & (D <= "2026-05-15"))
print("AMD breakouts 2026-02..05:", [(d, bool(n1), bool(n5)) for d, n1, n5 in zip(D[a[BO[a]]], N1[a[BO[a]]], N5[a[BO[a]]])])
yr = D.astype("U4").astype(int)
WIN = {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}
def stats(m):
    out = {}
    for w, (lo_, hi_) in WIN.items():
        r = np.flatnonzero(m & L500 & np.isfinite(M20) & (yr >= lo_) & (yr <= hi_))
        if len(r) < 40: out[w] = {"n": int(len(r))}; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        r6 = r[np.isfinite(M60[r])]; d6 = pd.Series(M60[r6]).groupby(D[r6]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        top = pd.Series(M20[r], index=tk[r]).groupby(level=0).sum().sort_values(ascending=False)
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "dm": round(float(d.mean()), 2),
                  "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "med": round(float(np.median(M20[r])), 2), "t10": round(float(M20[r][~np.isin(tk[r], top.index[:10])].mean()), 2),
                  "m60": round(float(d6.mean()), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2), "yrs": f"{int((yy > 0).sum())}/{len(yy)}"}
    return out
arms = {"all L500": np.ones(n, bool), "every BO (25-d high)": BO, "BO ∧ NEST(t−1)": BO & N1, "BO ∧ NEST5": BO & N5,
        "BO ∧ CONTR(t−1) only": BO & C1 & ~N5, "BO ∧ wide base (IMP∧BASE∧LOW, ¬CONTR)": BO & IBL1 & ~C1,
        "BO ∧ BASE∧CONTR∧LOW ∧ ¬IMP": BO & BCL1 & ~I1,
        "BO ∧ NEST5 · <21": BO & N5 & (c < 21), "BO ∧ NEST5 · 21-89": BO & N5 & (c >= 21) & (c < 89), "BO ∧ NEST5 · >=89": BO & N5 & (c >= 89),
        "BO ∧ NEST5 · SPY up": BO & N5 & UP, "BO ∧ NEST5 · SPY down": BO & N5 & ~UP,
        "BO ∧ NEST5 · vol >= 1.5x": BO & N5 & VOLX, "BO ∧ NEST5 · vol < 1.5x": BO & N5 & ~VOLX,
        "every BO · SPY up": BO & UP, "every BO · vol >= 1.5x": BO & VOLX}
res = {k: stats(m) for k, m in arms.items()}
json.dump(res, open(f"{H}/BO_RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    for w in WIN:
        x = s[w]
        if "dm" in x: print(f"{k:40s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:4d} | M20 {x['dm']:+.2f} {x['ci']} med {x['med']:+.2f} t10 {x['t10']:+.2f} | M60 {x['m60']:+.2f} A2 {x['A2']:+.2f} yrs {x['yrs']}")
        else: print(f"{k:40s} {w} n={x['n']}")
log("end")
