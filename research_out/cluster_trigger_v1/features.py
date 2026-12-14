"""CLUSTER_TRIGGER_V1 — features only (no outcome). Plan approved by the user 2026-12-14 ("ki"): after a T9 / T5 cluster, the FIRST T4 means a break upward, the first Z4 a break downward.
Same Book21 frame, EVAL rows, codes, CLUSTER / EVENT definitions as research_out/code_level_cluster_v1/features.py (copied code, CORE = T9,T5; ALL = CORE + Z10,T10,T12,Z5,Z9,Z11).
Rows of this study = EVAL rows whose bar t1 carries T4 or Z4 (one-hot code; side +1 = T4, -1 = Z4).
TRIGGER at t1 (known at the close of t1): a CLUSTER EVENT of the set at some t0 in t1-10 … t1-1 (the most recent one), and no T4 / Z4 bar between t0 and t1 (exclusive).
ordc = T4 / Z4 bar with NO cluster (ALL set) on t1-10 … t1-1 (ordinary code bars).  Cell columns green / pbk / rbk as in the parent study.
→ data/rows.parquet, data/meta.json.   usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/cluster_trigger_v1/features.py"""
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



t4 = mark("sig_t4"); z4 = mark("sig_z4"); code34 = t4 | z4
cc, mc, evc, slc = clusters(fcore); eva = clusters(fall)[2]; ca = clusters(fall)[0]
log("core events", int(evc.sum()), "all events", int(eva.sum()), "T4 bars", int(t4.sum()), "Z4 bars", int(z4.sum()))


def trigger(ev):
    found = np.zeros(n, bool); blocked = np.zeros(n, bool)
    for k in range(1, 11):
        evk = shifted(ev, k, False) & (pos_in >= k); ck = shifted(code34, k, False) & (pos_in >= k)
        found |= evk & ~blocked & ~found
        blocked |= ck
    return code34 & found


trc = trigger(evc); tra = trigger(eva)
anyc = np.zeros(n, bool)
for k in range(1, 11): anyc |= shifted(ca, k, False) & (pos_in >= k)
dv = c * av20
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
pc = np.r_[np.nan, c[:-1]]; pc[pos_in == 0] = np.nan
with np.errstate(invalid="ignore", divide="ignore"):
    step = (np.abs(c / pc - 1) > 0.35).astype(np.int64)
Cs = np.r_[0, np.cumsum(step)]
E = np.flatnonzero(L500 & (pos_in >= 60) & code34); E = E[(Cs[E + 1] - Cs[E - 19]) == 0]
log("EVAL code rows", len(E))
hi10 = pd.Series(h).rolling(10, min_periods=10).max().to_numpy(); lo10 = pd.Series(l).rolling(10, min_periods=10).min().to_numpy()
lo20 = pd.Series(l).rolling(20, min_periods=20).min().to_numpy(); hi20 = pd.Series(h).rolling(20, min_periods=20).max().to_numpy()
with np.errstate(invalid="ignore", divide="ignore"):
    rg = (hi10 - lo10) / atr; pos20 = (c - lo20) / (hi20 - lo20)
rb = np.where(np.isfinite(rg[E]), np.searchsorted([1.5, 2.5, 3.5, 5.0], rg[E]), 2).astype(np.int8)
pb = np.where(np.isfinite(pos20[E]), np.searchsorted([0.2, 0.4, 0.6, 0.8], pos20[E]), 2).astype(np.int8)
R = pd.DataFrame({"row": E.astype(np.int32), "sym": B.sym.to_numpy()[E].astype(str), "d": D[E], "side": np.where(t4[E], 1, -1).astype(np.int8),
                  "trig_core": trc[E], "trig_all": tra[E], "ordc": ~anyc[E], "green": (c[E] > o[E]).astype(np.int8), "pbk": pb, "rbk": rb})
R.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = R.d.str[:4].astype(int); per = np.where(yr <= 2012, "2004-12", np.where(yr <= 2021, "2013-21", "2022-26"))
cn = lambda s_: {p_: int((s_ & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")}
up = R.side == 1; dn = R.side == -1
Mt = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "code_rows": int(len(R)), "T4_rows": int(up.sum()), "Z4_rows": int(dn.sum()),
      "core_trigger_T4": cn(R.trig_core & up), "core_trigger_Z4": cn(R.trig_core & dn), "all_trigger_T4": cn(R.trig_all & up), "all_trigger_Z4": cn(R.trig_all & dn),
      "ordinary_T4": cn(R.ordc & up), "ordinary_Z4": cn(R.ordc & dn), "core_trigger_tickers": int(pd.Series(tk[E][R.trig_core.to_numpy()]).nunique()), "core_trigger_days": int(R.d[R.trig_core].nunique()),
      "green_share_%": {"T4": round(100 * float(R.green[up].mean()), 1), "Z4": round(100 * float(R.green[dn].mean()), 1)}}
json.dump(Mt, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(Mt, indent=1)); log("done")
