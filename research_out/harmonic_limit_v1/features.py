"""HARMONIC_LIMIT_V1 — features: bullish XABC skeletons and their limit-order plans (NO outcomes, no bar after the order bar is read).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/harmonic_limit_v1/features.py

Per chain on the Book21 1D frame:
  pivots   fractal k=3: low p if l[p] < min l[p-3..p-1] and l[p] <= min l[p+1..p+3]; high mirrored; CONFIRMED at bar p+3.
  zigzag   confirmed pivots kept alternating (two lows in a row → keep the lower; two highs → keep the higher).
  XABC     the last four alternating confirmed pivots low X, high A, low B, high C (X < A, B > X, C < A); plan made at the bar where C
           is confirmed (t0 = c+3); the order is live from t0+1.
  ratios   b = (A−B)/(A−X), c = (C−B)/(A−B)
  pattern  (first match in this order; point tolerance ±0.03; BC extension (C−D)/(C−B) within the range ±5 %)
     Gartley   b 0.618±.03, c 0.382-0.886, D = A − 0.786·XA, BC ext 1.27-1.618
     Butterfly b 0.786±.03, c 0.382-0.886, D = A − 1.27·XA,  BC ext 1.618-2.618
     Bat       b 0.382-0.50, c 0.382-0.886, D = A − 0.886·XA, BC ext 1.618-2.618
     Crab      b 0.382-0.618, c 0.382-0.886, D = A − 1.618·XA, BC ext 2.24-3.618
  control  same skeleton, b and c inside 0.30-0.90, NO pattern matches; it gets a pattern type drawn (seed 20261124) with the
           harmonic type frequencies and that type's D depth / stop / targets (the ratios are the only difference).
  plan     stop: Gartley/Bat X − 0.1·ATR, Butterfly/Crab D − 0.5·ATR (ATR14 at t0); targets T1 = D + 0.382·(A−D), T2 = D + 0.618·(A−D)
  skip     if any low in c+1..t0 already <= D (the zone was reached before the order could exist), D <= 0, or D <= stop.
Output data/plans.parquet (ticker, row_t0, d_t0, kind, harmonic, X, A, B, C, D, stop, T1, T2, b, c)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)

# kind ids: 0 Gartley 1 Butterfly 2 Bat 3 Crab ; DEPTH per kind ; BC ext ranges
DEPTH = np.array([0.786, 1.27, 0.886, 1.618]); EXT_LO = np.array([1.27, 1.618, 1.618, 2.24]); EXT_HI = np.array([1.618, 2.618, 2.618, 3.618])


@numba.njit(cache=True)
def match(b, c, xa, A, C, B):
    if c < 0.382 or c > 0.886:
        return -1
    for k in range(4):
        if k == 0:
            okb = abs(b - 0.618) <= 0.03
        elif k == 1:
            okb = abs(b - 0.786) <= 0.03
        elif k == 2:
            okb = b >= 0.382 and b <= 0.50
        else:
            okb = b >= 0.382 and b <= 0.618
        if not okb:
            continue
        D = A - DEPTH[k] * xa; ext = (C - D) / (C - B)
        if ext >= EXT_LO[k] * 0.95 and ext <= EXT_HI[k] * 1.05:
            return k
    return -1


@numba.njit(cache=True)
def kernel(h, l, starts, ends):
    n = len(h); cap = n // 20
    o_t0 = np.empty(cap, np.int64); o_x = np.empty(cap, np.int64); o_a = np.empty(cap, np.int64); o_b = np.empty(cap, np.int64)
    o_c = np.empty(cap, np.int64); o_k = np.empty(cap, np.int8); ne = 0
    for s in range(len(starts)):
        a0, b0 = starts[s], ends[s]
        pv = np.empty(b0 - a0, np.int64); pt = np.empty(b0 - a0, np.int8); m = 0     # zigzag: index, type (0 low, 1 high)
        for t in range(a0 + 6, b0):
            p = t - 3; isl = True; ish = True
            for j in range(p - 3, p):
                if l[j] <= l[p]:
                    isl = False
                if h[j] >= h[p]:
                    ish = False
            for j in range(p + 1, p + 4):
                if l[j] < l[p]:
                    isl = False
                if h[j] > h[p]:
                    ish = False
            new_high = False
            for typ in (0, 1):
                if (typ == 0 and not isl) or (typ == 1 and not ish):
                    continue
                if m > 0 and pt[m - 1] == typ:
                    q = pv[m - 1]
                    if (typ == 0 and l[p] < l[q]) or (typ == 1 and h[p] > h[q]):
                        pv[m - 1] = p
                        if typ == 1:
                            new_high = True
                else:
                    pv[m] = p; pt[m] = typ; m += 1
                    if typ == 1:
                        new_high = True
            if new_high and m >= 4 and pt[m - 1] == 1:
                X = pv[m - 4]; A = pv[m - 3]; B = pv[m - 2]; C = pv[m - 1]
                if pt[m - 4] == 0 and C == p and ne < cap:
                    o_t0[ne] = t; o_x[ne] = X; o_a[ne] = A; o_b[ne] = B; o_c[ne] = C; o_k[ne] = 0; ne += 1
    return o_t0[:ne], o_x[:ne], o_a[:ne], o_b[:ne], o_c[:ne]


bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
h = bk.h.astype(np.float64); l = bk.l.astype(np.float64); atr = (bk.atrp * bk.c).astype(np.float64)
T0, X, A, B, C = kernel(h, l, starts, ends)
Xp, Ap, Bp, Cp = l[X], h[A], l[B], h[C]
xa = Ap - Xp; ok = (xa > 0) & (Bp > Xp) & (Cp < Ap) & (Cp > Bp) & np.isfinite(atr[T0]) & (atr[T0] > 0)
T0, X, A, B, C, Xp, Ap, Bp, Cp, xa = (v[ok] for v in (T0, X, A, B, C, Xp, Ap, Bp, Cp, xa))
b = (Ap - Bp) / xa; c = (Cp - Bp) / (Ap - Bp)
kind = np.array([match(b[i], c[i], xa[i], Ap[i], Cp[i], Bp[i]) for i in range(len(b))], np.int8)
harm = kind >= 0
ctrl = ~harm & (b >= 0.30) & (b <= 0.90) & (c >= 0.30) & (c <= 0.90)
freq = np.bincount(kind[harm], minlength=4) / max(harm.sum(), 1)
rng = np.random.default_rng(20261124); kind = kind.copy(); kind[ctrl] = rng.choice(4, size=int(ctrl.sum()), p=freq)
keep = harm | ctrl
T0, X, A, B, C, Xp, Ap, Bp, Cp, xa, b, c, kind, harm = (v[keep] for v in (T0, X, A, B, C, Xp, Ap, Bp, Cp, xa, b, c, kind, harm))
D = Ap - DEPTH[kind] * xa; at = atr[T0]
stop = np.where(np.isin(kind, [0, 2]), Xp - 0.1 * at, D - 0.5 * at)
T1 = D + 0.382 * (Ap - D); T2 = D + 0.618 * (Ap - D)
reached = np.array([l[C[i] + 1:T0[i] + 1].min() <= D[i] for i in range(len(D))])
good = ~reached & (D > 0) & (D > stop)
P = pd.DataFrame({"ticker": tk[T0], "row_t0": T0, "d_t0": bk.D[T0], "kind": np.array(["Gartley", "Butterfly", "Bat", "Crab"])[kind], "harmonic": harm,
                  "X": Xp, "A": Ap, "B": Bp, "C": Cp, "D": D, "stop": stop, "T1": T1, "T2": T2, "b": b, "c": c})[good]
P.to_parquet(f"{H}/data/plans.parquet", index=False)
log("XABC skeletons", int(keep.sum()), "kept plans", len(P), "harmonic by kind", P[P.harmonic].kind.value_counts().to_dict(),
    "control by kind", P[~P.harmonic].kind.value_counts().to_dict(), "type freq", np.round(freq, 3).tolist())
log("plans by window (d_t0)", {w: int(((P.d_t0 >= a) & (P.d_t0 <= z)).sum()) for w, (a, z) in
     {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLD": ("2022-01-03", "2026-10-28")}.items()})
log("done")
