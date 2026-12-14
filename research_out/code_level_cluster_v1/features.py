"""CODE_LEVEL_CLUSTER_V1 — features only (no outcome, no bar after t). Plan approved by the user 2026-12-14 ("ki").
The user's picture (NFLX 2024-11 / 2025-04 / 2025-06, AMD 2026-02): T9 / T5 bars appear several times at about ONE price inside a few
bars; that cluster defines a line after which price leaves up or down; a later T9 slightly higher than the previous one = rising trend.
Book21 stitched frame 2004-01-02 … 2026-10-28; EVAL rows = liquid-500 ok rows, >= 60 bars of history, no close step > 35 % into t-19 … t.
Code sets (lake marks sig_*, priority-resolved one-hot, so a bar carries one code):  CORE = T9, T5 ;  ALL = CORE + Z10, T10, T12, Z5, Z9, Z11.
For a set S, f[t] = the bar's code is in S.   CLUSTER at t:  f[t], and >= 3 S-bars among t-9 … t (t included), and the closes of ALL S-bars of the
window lie within 1.0 x ATR14[t] of each other.   m = mean close of the window's S-bars (the cluster's price).
EVENT = CLUSTER at t and no CLUSTER of the same set on t-5 … t-1 (the first bar of an episode).
SLOPE (events) = sign of (close[t] - close of the nearest earlier S-bar in t-9 … t-1) / ATR14[t] with a 0.1 band: +1 rising, -1 falling, 0 flat.
ev_allonly = ALL-event with no CORE cluster on t-5 … t.     ctrl = EVAL row with no ALL cluster on t-5 … t (the ordinary rows).
codectl = a CORE code bar (T9 / T5) with no CORE cluster on t-5 … t (an ordinary code bar: isolates the cluster from the code bar itself).
rng10 bucket = (highest high - lowest low of t-9 … t) / ATR14[t] in 5 fixed buckets (<1.5, <2.5, <3.5, <5, >=5) — the cell's range term (a cluster is a tight-range row by construction).
Pre-seal review 2026-12-14: the outcome barriers are placed around close[t] for EVERY row (the cluster price m is only a definition) — a barrier around m would hand a cluster row a mechanical offset d = (close[t]-m)/ATR.
→ data/rows.parquet (one row per EVAL row), data/meta.json.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/code_level_cluster_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"
CORE = ["sig_t9", "sig_t5"]; ALLC = CORE + ["sig_z10", "sig_t10", "sig_t12", "sig_z5", "sig_z9", "sig_z11"]
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
o, h, l, c = bk.o, bk.h, bk.l, bk.c; tk = bk.tk; D = bk.D.astype(str); atr = B.atr_14.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float)
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); pos_in = idx - sof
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
log("frame rows", n, "| matched to the lake %", round(100 * float((b2l[bk.ok] >= 0).mean()), 2))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
assert all(x in names for x in ALLC), [x for x in ALLC if x not in names]


def mark(nm):
    bm = np.zeros(NL + 1, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return bm[np.where(b2l >= 0, b2l, NL)]


M = {x: mark(x) for x in ALLC}
fcore = M[CORE[0]] | M[CORE[1]]; fall = fcore.copy()
for x in ALLC[2:]: fall |= M[x]
del M; gc.collect()
catr = atr.astype(np.float32); cf = c.astype(np.float32)


def shifted(x, k, fill):
    y = np.full(n, fill, x.dtype); y[k:] = x[:n - k]; return y


def clusters(f):
    """CLUSTER flag, mean close of the window's S-bars, EVENT flag, SLOPE of the event bar."""
    cnt = np.zeros(n, np.int8); cmax = np.full(n, -np.inf, np.float32); cmin = np.full(n, np.inf, np.float32); csum = np.zeros(n, np.float64)
    for k in range(10):
        fk = shifted(f, k, False) & (pos_in >= k); ck = shifted(cf, k, 0.0)
        cnt += fk; csum += np.where(fk, ck, 0.0); cmax = np.where(fk, np.maximum(cmax, ck), cmax); cmin = np.where(fk, np.minimum(cmin, ck), cmin)
    cond = f & (cnt >= 3) & ((cmax - cmin) <= catr)
    with np.errstate(invalid="ignore", divide="ignore"):
        m = np.where(cnt > 0, csum / np.maximum(cnt, 1), np.nan).astype(np.float32)
    recent = np.zeros(n, bool)
    for k in range(1, 6): recent |= shifted(cond, k, False) & (pos_in >= k)
    ev = cond & ~recent
    found = np.zeros(n, bool); prev = np.full(n, np.nan, np.float32)
    for k in range(1, 10):
        fk = shifted(f, k, False) & (pos_in >= k) & ~found; ck = shifted(cf, k, 0.0); prev[fk] = ck[fk]; found |= fk
    with np.errstate(invalid="ignore", divide="ignore"):
        d_ = (cf - prev) / catr
    slope = np.where(~found, 0, np.where(d_ > 0.1, 1, np.where(d_ < -0.1, -1, 0))).astype(np.int8)
    return cond, m, ev, slope


cc, mc, evc, slc = clusters(fcore); log("core clusters", int(cc.sum()), "events", int(evc.sum()))
ca, ma, eva, sla = clusters(fall); log("all clusters", int(ca.sum()), "events", int(eva.sum()))
rc5 = np.zeros(n, bool); ra5 = np.zeros(n, bool)
for k in range(0, 6):
    rc5 |= shifted(cc, k, False) & (pos_in >= k); ra5 |= shifted(ca, k, False) & (pos_in >= k)
# eligibility
dv = c * av20
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
pc = np.r_[np.nan, c[:-1]]; pc[pos_in == 0] = np.nan
with np.errstate(invalid="ignore", divide="ignore"):
    step = (np.abs(c / pc - 1) > 0.35).astype(np.int64)
Cs = np.r_[0, np.cumsum(step)]
E = np.flatnonzero(L500 & (pos_in >= 60)); E = E[(Cs[E + 1] - Cs[E - 19]) == 0]
log("EVAL rows", len(E))
hi10 = pd.Series(h).rolling(10, min_periods=10).max().to_numpy(); lo10 = pd.Series(l).rolling(10, min_periods=10).min().to_numpy()
with np.errstate(invalid="ignore", divide="ignore"):
    rg = (hi10 - lo10) / atr
rb = np.where(np.isfinite(rg[E]), np.searchsorted([1.5, 2.5, 3.5, 5.0], rg[E]), 2).astype(np.int8)
lo20 = pd.Series(l).rolling(20, min_periods=20).min().to_numpy(); hi20 = pd.Series(h).rolling(20, min_periods=20).max().to_numpy()
with np.errstate(invalid="ignore", divide="ignore"):
    pos20 = (c - lo20) / (hi20 - lo20)
pb = np.where(np.isfinite(pos20[E]), np.searchsorted([0.2, 0.4, 0.6, 0.8], pos20[E]), 2).astype(np.int8)
R = pd.DataFrame({"row": E.astype(np.int32), "sym": B.sym.to_numpy()[E].astype(str), "d": D[E],
                  "ev_core": evc[E], "ev_all": eva[E], "codectl": fcore[E] & ~rc5[E], "rbk": rb, "ev_allonly": eva[E] & ~rc5[E], "ctrl": ~ra5[E],
                  "m_core": mc[E], "m_all": ma[E], "sl_core": slc[E], "sl_all": sla[E], "green": (c[E] > o[E]).astype(np.int8), "pbk": pb})
R.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = R.d.str[:4].astype(int); per = np.where(yr <= 2012, "2004-12", np.where(yr <= 2021, "2013-21", "2022-26"))
cn = lambda s: {p_: int((s & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")}
Mt = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "eval_rows": int(len(E)), "lake_match_%": round(100 * float((b2l[E] >= 0).mean()), 2),
      "ev_core": cn(R.ev_core), "ev_all": cn(R.ev_all), "ev_allonly": cn(R.ev_allonly), "ctrl": cn(R.ctrl),
      "ev_core_slope": {str(k): int(v) for k, v in R[R.ev_core].sl_core.value_counts().sort_index().items()},
      "ev_core_days": int(R[R.ev_core].d.nunique()), "ev_core_tickers": int(pd.Series(tk[E][R.ev_core.to_numpy()]).nunique()),
      "ev_allonly_tickers": int(pd.Series(tk[E][R.ev_allonly.to_numpy()]).nunique()),
      "share_of_rows_%": {k_: round(100 * float(R[k_].mean()), 2) for k_ in ("ev_core", "ev_all", "ev_allonly", "ctrl", "codectl")},
      "rng10_bucket_%": {k_: {str(b_): round(100 * float((R[R[k_]].rbk == b_).mean()), 1) for b_ in range(5)} for k_ in ("ev_core", "ev_allonly", "ctrl", "codectl")},
      "codectl": cn(R.codectl)}
json.dump(Mt, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(Mt, indent=1)); log("done")
