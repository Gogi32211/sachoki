"""REVERSAL_ANATOMY_V1 — features only. NO outcome is read here (no R2 / M2 / A2, no forward bar, no label).
Plan approved by the user 2026-12-14 ("ki"): bottom → up reversals; are our signals enough, and what is missing.
Every value at decision bar t uses bars <= t. Book21 stitched frame 2004-01-02 … 2026-10-28, liquid-500 (point in time).

EVAL rows   = Book21 ok rows that are in the day's top-500 by close x avg_vol_20d, with >= 60 bars of history in the series and no
              close-to-close step > 35 % into any of the bars t-19 … t (basis seams / bad prints inside the zone window).
ANCHOR ("bottom zone") = an EVAL row where the lowest close of t-19 … t was set on t, t-1 or t-2.  j = bars since that close (0/1/2),
              zl = that lowest close, dist = (close[t] - zl) / ATR14[t].
PLACEBO     = every other EVAL row (same axes, same bins).

Six pre-path axes, all on bars t-7 … t-1 (ax3 also reads the reference low of t-10 … t-8; the decision bar itself is NOT used — it is
the candle stratum). "green" = close > open; a doji (close = open) counts as not green everywhere:
  ax1 supply fades      supply bar = red (c < o) and volume > previous volume and low < previous low;
                       count in t-3 … t-1  <  count in t-7 … t-4
  ax2 demand appears    >= 1 bar in t-7 … t-1 with L34 (v4:l34), L43 (v4:l43) or T9 (sig_t9)
  ax3 thrust shortens   m0 = min low t-10 … t-8, m1 = min low t-7 … t-4, m2 = min low t-3 … t-1;
                       (m0 - m1) >= 0.5 x ATR14[t-1]  and  (m1 - m2) <= 0.5 x (m0 - m1)
  ax4 range narrows     mean true range t-3 … t-1  <=  0.8 x mean true range t-7 … t-4
  ax5 closes lift       mean CLV t-3 … t-1  >=  mean CLV t-7 … t-4 + 0.10,  CLV = (c - l) / (h - l), 0.5 when h = l
  ax6 RSI divergence    lowest close of t-3 … t-1 is below the lowest close of t-7 … t-4, and RSI14 on that bar is higher
N = ax1 + … + ax6;  N5 = N without ax2 (ax2 was already seen on returns in FLOOR_REPEAT_RS_V1 the same day).

Bottom types (descriptive split): V = close[t-5] - zl >= 4 ATR;  BASE = not V and min close(t-19 … t-5) - zl <= 1 ATR;  GRIND = the rest.
Model inputs: G0 = price geometry of t (location, candle, volatility, volume, momentum), G1 = lake context (RS, SPY regime, EMA position),
SIG = every lake atom with 20-year coverage (FURIE rows excluded: 5,866 phase atoms of one fitted quantity, family closed NULL), each as
"on t" and "any of t-7 … t-1", kept when it fires on 0.5 % … 99.5 % of the MINE-period anchors (a column true on more than half of all anchors is stored\nas its complement, named "NOT …").
→ data/anchors.parquet, data/placebo.parquet, data/sig_X.npz + data/sig_cols.json, data/bars_cls.npz, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/reversal_anatomy_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import scipy.sparse as sp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
os.makedirs(f"{H}/data", exist_ok=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
MINE_HI = "2012-12-31"
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
o, h, l, c = bk.o, bk.h, bk.l, bk.c; v = B.volume.to_numpy(float); atr = B.atr_14.to_numpy(float); rsi = bk.rsi
tk = bk.tk; D = bk.D.astype(str); av20 = B.avg_vol_20d.to_numpy(float)
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); pos_in = idx - sof
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
cum = lambda x: np.r_[0.0, np.cumsum(np.asarray(x, np.float64))]            # cum[i] = sum of x[:i]
wsum = lambda C, rows, a, b: C[rows - a + 1] - C[rows - b]                    # sum over bars t-b … t-a  (a <= b), rows = t

# ── universe ────────────────────────────────────────────────────────────────────────────────────────────────────────────────
dv = c * av20
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
pc = np.r_[np.nan, c[:-1]]; pc[pos_in == 0] = np.nan
with np.errstate(invalid="ignore", divide="ignore"):
    step = np.abs(c / pc - 1) > 0.35
Cstep = cum(np.where(np.isfinite(pc), step, False))
E = np.flatnonzero(L500 & (pos_in >= 60)); E = E[wsum(Cstep, E, 0, 19) == 0]            # steps INTO bars t-19 … t (20 steps, exact: integer counts)
log("frame rows", n, "| liquid-500 ok rows", int(L500.sum()), "| EVAL rows", len(E))

# ── location ────────────────────────────────────────────────────────────────────────────────────────────────────────────────
zl20 = roll(c, 20, "min"); zl = zl20[E]
j = np.where(c[E] <= zl, 0, np.where(c[E - 1] <= zl, 1, np.where(c[E - 2] <= zl, 2, -1))).astype(np.int8)
anchor = j >= 0
nl20 = np.zeros(n, bool); m = pos_in >= 19; nl20[m] = c[m] <= zl20[m]
nl10 = wsum(cum(nl20), E, 0, 9).astype(np.int8)
dist = ((c[E] - zl) / atr[E]).astype(np.float32)
mc15 = roll(c, 15, "min")                                                       # min close of 15 bars ending at the index
floor_gap = ((mc15[E - 5] - zl) / atr[E]).astype(np.float32)                    # min close(t-19 … t-5) - zl, in ATR
drop5 = ((c[E - 5] - zl) / atr[E]).astype(np.float32)
typ = np.where(drop5 >= 4, 0, np.where(floor_gap <= 1.0, 1, 2)).astype(np.int8)  # 0 V · 1 BASE · 2 GRIND
hc20 = roll(c, 20, "max"); decl = ((hc20[E] - c[E]) / atr[E]).astype(np.float32)
lo60, hi60 = roll(l, 60, "min"), roll(h, 60, "max")
with np.errstate(invalid="ignore", divide="ignore"):
    pos60 = ((c[E] - lo60[E]) / (hi60[E] - lo60[E])).astype(np.float32)
del zl20, mc15, hc20, lo60, hi60; gc.collect()

# ── bar descriptors (whole frame, then read at E - k) ───────────────────────────────────────────────────────────────────────
pv = np.r_[np.nan, v[:-1]]; pl = np.r_[np.nan, l[:-1]]; ph = np.r_[np.nan, h[:-1]]
for a_ in (pv, pl, ph): a_[pos_in == 0] = np.nan
red = c < o; green = c > o
with np.errstate(invalid="ignore"):
    vup = v > pv; lowlow = l < pl; newhigh = h > ph
    tr = np.fmax(h, pc) - np.fmin(l, pc)
    rng = h - l; clv = np.where(rng > 0, (c - l) / np.where(rng > 0, rng, 1), 0.5)
    lwick = np.where(rng > 0, (np.minimum(o, c) - l) / np.where(rng > 0, rng, 1), 0.0)
sup = red & vup & lowlow
Csup = cum(sup); trn = np.nan_to_num(tr)
s3 = lambda x: x[E - 1] + x[E - 2] + x[E - 3]; s4 = lambda x: x[E - 4] + x[E - 5] + x[E - 6] + x[E - 7]   # direct sums: a frame-long float cumsum loses
#                                                precision behind series with split-adjusted prices of 1e14 … 1e17 (pre-seal review, finding 1)
pvE, pcE = pv[E].copy(), pc[E].copy(); del pv, pl, ph, pc, rng, Cstep, step, dv; gc.collect()

# lake marks
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT, ltk, code
b2l = np.full(n, -1, np.int64)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap: continue
    a, b_ = rngmap[t]; p_ = a + np.searchsorted(ld[a:b_], D[s:e])
    okp = p_ < b_; okp[okp] = ld[p_[okp]] == D[s:e][okp]; b2l[s:e] = np.where(okp, p_, -1)
del ld; gc.collect()
log("EVAL rows matched to the lake %", round(100 * float((b2l[E] >= 0).mean()), 2), "| t-7 matched %", round(100 * float((b2l[E - 7] >= 0).mean()), 2))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); cov = meta["coverage"]


def lake_bool(nm):
    bm = np.zeros(NL + 1, bool); k_ = names.index(nm); bm[np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]])] = True
    return bm                                                                    # index NL (= b2l -1 mapped) stays False


def to_frame(bm):
    return bm[np.where(b2l >= 0, b2l, NL)]


l34f, l43f, t9f = (to_frame(lake_bool(x)) for x in ("v4:l34", "v4:l43", "sig_t9"))
dem = l34f | l43f

# ── the six axes ────────────────────────────────────────────────────────────────────────────────────────────────────────────
a1 = wsum(Csup, E, 1, 3) < wsum(Csup, E, 4, 7)
a2 = wsum(cum(dem | t9f), E, 1, 7) >= 1
rm3, rm4 = roll(l, 3, "min"), roll(l, 4, "min")
m0, m1, m2 = rm3[E - 8], rm4[E - 4], rm3[E - 1]
with np.errstate(invalid="ignore"):
    a3 = ((m0 - m1) >= 0.5 * atr[E - 1]) & ((m1 - m2) <= 0.5 * (m0 - m1))
    a4 = (s3(trn) / 3.0) <= 0.8 * (s4(trn) / 4.0)
    a5 = (s3(clv) / 3.0) >= (s4(clv) / 4.0) + 0.10
c2 = c[E - 1].copy(); r2 = rsi[E - 1].copy()
for k in (2, 3):
    better = c[E - k] < c2; c2 = np.where(better, c[E - k], c2); r2 = np.where(better, rsi[E - k], r2)
c1 = c[E - 4].copy(); r1 = rsi[E - 4].copy()
for k in (5, 6, 7):
    better = c[E - k] < c1; c1 = np.where(better, c[E - k], c1); r1 = np.where(better, rsi[E - k], r1)
with np.errstate(invalid="ignore"):
    a6 = (c2 < c1) & (r2 > r1)
AX = np.c_[a1, a2, a3, a4, a5, a6].astype(np.int8); N = AX.sum(1).astype(np.int8); N5 = (N - AX[:, 1]).astype(np.int8)
del rm3, rm4, Csup, trn; gc.collect()

# ── geometry of bar t (G0) ──────────────────────────────────────────────────────────────────────────────────────────────────
with np.errstate(invalid="ignore", divide="ignore"):
    G0 = pd.DataFrame({
        "g_j": j, "g_dist": dist, "g_green": green[E].astype(np.int8), "g_clv": clv[E].astype(np.float32),
        "g_body": ((c[E] - o[E]) / np.where(tr[E] > 0, tr[E], np.nan)).astype(np.float32), "g_tr_atr": (tr[E] / atr[E]).astype(np.float32),
        "g_gap": ((o[E] - pcE) / atr[E]).astype(np.float32), "g_chg1": ((c[E] - pcE) / atr[E]).astype(np.float32),
        "g_lwick": lwick[E].astype(np.float32), "g_vr": (v[E] / av20[E]).astype(np.float32), "g_vchg": (v[E] / pvE).astype(np.float32),
        "g_atrp": bk.atrp[E].astype(np.float32), "g_logp": np.log(c[E]).astype(np.float32), "g_nl10": nl10, "g_decl": decl, "g_pos60": pos60,
        "g_rsi": rsi[E].astype(np.float32), "g_mom5": (c[E] / c[E - 5] - 1).astype(np.float32), "g_mom20": (c[E] / c[E - 20] - 1).astype(np.float32),
        "g_mom60": (c[E] / c[E - 60] - 1).astype(np.float32), "g_drop5": drop5, "g_floor_gap": floor_gap})
dense = {k_: np.asarray(np.load(f"{LA}/dense/{k_}.npy", mmap_mode="r")) for k_ in ("C:rs", "C:spy", "P:e20", "P:e50", "P:e200")}
lr = b2l[E]
G1 = pd.DataFrame({"x_" + k_.replace(":", "_"): np.where(lr >= 0, a_[np.maximum(lr, 0)], -1).astype(np.int8) for k_, a_ in dense.items()})
cls = np.where(green[E], np.where(vup[E], np.where(newhigh[E], 0, 1), np.where(newhigh[E], 2, 3)),
               np.where(vup[E], np.where(lowlow[E], 4, 5), np.where(lowlow[E], 6, 7))).astype(np.int8)
# 0 green·vol↑·new high  1 green·vol↑·no new high (= L34 / L43 class)  2 green·vol↓·new high  3 green·vol↓·no new high
# 4 red·vol↑·new low  5 red·vol↑·no new low  6 red·vol↓·new low  7 red·vol↓·no new low

T = pd.DataFrame({"row": E.astype(np.int32), "sym": B.sym.to_numpy()[E].astype(str), "d": D[E], "j": j, "dist": dist, "nl10": nl10, "typ": typ, "cls": cls,
                  "l34": l34f[E], "l43": l43f[E], "t9": t9f[E], "t5": to_frame(lake_bool("sig_t5"))[E],
                  **{f"ax{i + 1}": AX[:, i].astype(bool) for i in range(6)}, "N": N, "N5": N5})
T = pd.concat([T, G0, G1], axis=1)
A = T[anchor].reset_index(drop=True); P = T[~anchor][["row", "sym", "d", "dist", "nl10", "cls", "g_green", "ax1", "ax2", "ax3", "ax4", "ax5", "ax6", "N", "N5"]].reset_index(drop=True)
A.to_parquet(f"{H}/data/anchors.parquet", index=False); P.to_parquet(f"{H}/data/placebo.parquet", index=False)
log("anchors", len(A), "| placebo rows", len(P))

# bar classes of every frame row, for the event-time atlas (descriptors, not outcomes)
with np.errstate(invalid="ignore"):
    wide = tr >= 1.5 * atr
np.savez_compressed(f"{H}/data/bars_cls.npz", n=n, **{k_: np.packbits(a_) for k_, a_ in (
    ("dem", dem), ("t9", t9f), ("sup", sup), ("qred", red & ~vup), ("green", green), ("nl20", nl20), ("wide", np.nan_to_num(wide).astype(bool)), ("lwick", lwick >= 0.5))})
del G0, G1, T, P, tr, clv, lwick, sup, wide, dem; gc.collect()

# ── SIG: every 20-year lake atom, on t and in t-7 … t-1 ─────────────────────────────────────────────────────────────────────
Ar = A.row.to_numpy(np.int64); nA = len(Ar); mine = (A.d.to_numpy() <= MINE_HI); n_mine = int(mine.sum())
lag = np.stack([np.where(b2l[Ar - k] >= 0, b2l[Ar - k], NL) for k in range(8)])  # [k, anchor] → lake row (NL = absent)
use = [x for x in names if cov.get(x, {}).get("hist") and "〰 FURIE" not in x]
cols, ri, ci = [], [], []
bm = np.zeros(NL + 1, bool)
for q, nm in enumerate(use):
    k_ = names.index(nm); rr = np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]]); bm[rr] = True
    on_t = bm[lag[0]]; win = bm[lag[1]]
    for k in range(2, 8): win |= bm[lag[k]]
    bm[rr] = False
    for tag, f in (("t", on_t), ("w", win)):
        s_ = float(f[mine].mean()) if n_mine else 0.0
        if 0.005 <= s_ <= 0.995:
            neg = float(f.mean()) > 0.5                                           # store the rarer side: same split for a tree, far fewer non-zeros
            r_ = np.flatnonzero(~f if neg else f); ri.append(r_.astype(np.int32)); ci.append(np.full(len(r_), len(cols), np.int32)); cols.append(("NOT " if neg else "") + f"{nm}@{tag}")
    if q % 400 == 0: log("atoms", q, "/", len(use), "| kept columns", len(cols))
X = sp.csr_matrix((np.ones(sum(map(len, ri)), np.float32), (np.concatenate(ri), np.concatenate(ci))), shape=(nA, len(cols)))
sp.save_npz(f"{H}/data/sig_X.npz", X); json.dump(cols, open(f"{H}/data/sig_cols.json", "w"), ensure_ascii=False)
log("SIG matrix", X.shape, "nnz", X.nnz)

# ── census (no outcomes) ────────────────────────────────────────────────────────────────────────────────────────────────────
yr = A.d.str[:4].astype(int); per = np.where(yr <= 2012, "2004-12", np.where(yr <= 2021, "2013-21", "2022-26"))
cen = lambda s: {k_: int(v_) for k_, v_ in s.value_counts().sort_index().items()}
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "eval_rows": int(len(E)), "anchors": int(nA), "placebo_rows": int((~anchor).sum()),
     "anchor_share_%": round(100 * nA / len(E), 2), "anchors_by_period": cen(pd.Series(per)), "anchor_days": int(A.d.nunique()), "anchor_tickers": int(pd.Series(tk[Ar]).nunique()),
     "lake_match_%": round(100 * float((b2l[E] >= 0).mean()), 2),
     "j": cen(A.j), "typ(0 V,1 BASE,2 GRIND)": cen(A.typ), "cls": cen(A.cls), "green_%": round(100 * float(A.g_green.mean()), 1),
     "axis_true_%": {f"ax{i + 1}": {"anchors": round(100 * float(A[f'ax{i + 1}'].mean()), 1), "placebo": round(100 * float(AX[~anchor, i].mean()), 1)} for i in range(6)},
     "N_anchors": cen(A.N), "N_anchors_by_period": {p_: cen(A.N[per == p_]) for p_ in ("2004-12", "2013-21", "2022-26")}, "N_placebo": cen(pd.Series(N[~anchor])),
     "N5_anchors": cen(A.N5), "sig_columns": len(cols), "sig_atoms_considered": len(use),
     "marks_on_t_%": {k_: round(100 * float(A[k_].mean()), 2) for k_ in ("l34", "l43", "t9", "t5")}}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps(M, indent=1, ensure_ascii=False)); log("done")
