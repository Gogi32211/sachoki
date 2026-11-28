"""NEST_BASE_DESC — descriptive, not sealed. User 2026-11-28 (AMD: the accumulation really began Nov 2025 after the Oct impulse,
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
prev = np.zeros(n, bool)
for k in range(1, 11):
    j = idx - k; okk = (j >= 0); okk[okk] &= tk[j[okk]] == tk[okk]; prev |= okk & NEST[np.where(okk, j, 0)]
FIRST = NEST & ~prev
log("L500 shares:", {k: round(float(v[L500].mean()), 4) for k, v in (("IMP", IMP), ("BASE", BASE), ("CONTR", CONTR), ("LOW", LOW), ("NEST", NEST), ("FIRST", FIRST))})
a = np.flatnonzero((Bf.sym.to_numpy() == "AMD") & (D >= "2025-10-01") & (D <= "2026-04-30"))
print("AMD 2025-10..2026-04 NEST days:", [d[5:] for d in D[a[NEST[a]]]], "| FIRST:", list(D[a[FIRST[a]]]))
print("AMD conditions on 2026-03-16 / 03-31:", {d: {k: bool(v[a[D[a] == d][0]]) for k, v in (("IMP", IMP), ("BASE", BASE), ("CONTR", CONTR), ("LOW", LOW))} for d in ("2026-03-16", "2026-03-31") if (D[a] == d).any()})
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
        bands = {bn: round(float(M20[r][(c[r] >= b0) & (c[r] < b1)].mean()), 2) if ((c[r] >= b0) & (c[r] < b1)).sum() >= 30 else None
                 for bn, b0, b1 in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "dm": round(float(d.mean()), 2),
                  "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "med": round(float(np.median(M20[r])), 2), "t10": round(float(M20[r][~np.isin(tk[r], top.index[:10])].mean()), 2),
                  "m60": round(float(d6.mean()), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2), "yrs": f"{int((yy > 0).sum())}/{len(yy)}", "bands": bands}
    return out
arms = {"all L500": np.ones(n, bool), "IMP": IMP, "BASE": BASE, "CONTR": CONTR, "LOW": LOW,
        "NEST (all 4)": NEST, "NEST first day": FIRST,
        "NEST − IMP": BASE & CONTR & LOW, "NEST − BASE": IMP & CONTR & LOW, "NEST − CONTR": IMP & BASE & LOW, "NEST − LOW": IMP & BASE & CONTR,
        "NEST with UPPER half": IMP & BASE & CONTR & HIGH, "IMP∧BASE∧LOW ∧ ¬CONTR": IMP & BASE & LOW & ~CONTR, "BASE∧CONTR∧LOW ∧ ¬IMP": BASE & CONTR & LOW & ~IMP}
res = {k: stats(m) for k, m in arms.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    for w in WIN:
        x = s[w]
        if "dm" in x: print(f"{k:26s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:4d} | M20 {x['dm']:+.2f} {x['ci']} med {x['med']:+.2f} t10 {x['t10']:+.2f} | M60 {x['m60']:+.2f} A2 {x['A2']:+.2f} yrs {x['yrs']} | {x['bands']}")
        else: print(f"{k:26s} {w} n={x['n']}")
log("end")
