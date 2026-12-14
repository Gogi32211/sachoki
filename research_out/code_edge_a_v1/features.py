"""CODE_EDGE_A_V1 — features only (no outcome). The user's "ki" (2026-12-14) on the proposal: a sealed test of the three candidates Z4, Z2, T3 on top of EDGE + row score A >= 20.
Base set B = liquid-500 EVAL rows (>= 60 bars, no close step > 35 % into t-19 … t) with row score A[t] >= 20 AND an EDGE fire: any lake EDGE:* (hist, dates <= 2021-06-30) or any EDGEP:* (prod codes, dates >= 2021-07-01; the first half of 2021 H2 had no EDGE rows in the hist era).
Code flags (one-hot lake codes): z4, z2, t3.   Cell terms: pos20 bucket, 10-bar range/ATR bucket.   → data/rows.parquet, data/meta.json.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/code_edge_a_v1/features.py"""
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



def mark(nm):
    bm = np.zeros(NL + 1, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return bm[np.where(b2l >= 0, b2l, NL)]



z4 = mark("sig_z4"); z2 = mark("sig_z2"); t3 = mark("sig_t3")
edge = np.zeros(n, bool); edgep = np.zeros(n, bool)
for x in names:
    if x.startswith("EDGE:"): edge |= mark(x)
    elif x.startswith("EDGEP:"): edgep |= mark(x)
S = pd.concat([pd.read_parquet(f"{ROOT}/data/hist/row_score_hist.parquet", columns=["sym", "d", "A"]), pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A"])]).drop_duplicates(["sym", "d"], keep="last")
A = S.set_index(["sym", "d"]).A.reindex(pd.MultiIndex.from_arrays([B.sym.to_numpy().astype(str), D])).to_numpy(float); del S
dv = c * av20
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
pc = np.r_[np.nan, c[:-1]]; pc[pos_in == 0] = np.nan
with np.errstate(invalid="ignore", divide="ignore"):
    step = (np.abs(c / pc - 1) > 0.35).astype(np.int64)
Cs = np.r_[0, np.cumsum(step)]
inB = (A >= 20) & (((D <= "2021-06-30") & edge) | ((D >= "2021-07-01") & edgep))
E = np.flatnonzero(L500 & (pos_in >= 60) & inB); E = E[(Cs[E + 1] - Cs[E - 19]) == 0]
log("base rows", len(E))
hi10 = pd.Series(h).rolling(10, min_periods=10).max().to_numpy(); lo10 = pd.Series(l).rolling(10, min_periods=10).min().to_numpy()
lo20 = pd.Series(l).rolling(20, min_periods=20).min().to_numpy(); hi20 = pd.Series(h).rolling(20, min_periods=20).max().to_numpy()
with np.errstate(invalid="ignore", divide="ignore"):
    rg = (hi10 - lo10) / atr; pos20 = (c - lo20) / (hi20 - lo20)
rb = np.where(np.isfinite(rg[E]), np.searchsorted([1.5, 2.5, 3.5, 5.0], rg[E]), 2).astype(np.int8)
pb = np.where(np.isfinite(pos20[E]), np.searchsorted([0.2, 0.4, 0.6, 0.8], pos20[E]), 2).astype(np.int8)
R = pd.DataFrame({"row": E.astype(np.int32), "sym": B.sym.to_numpy()[E].astype(str), "d": D[E], "z4": z4[E], "z2": z2[E], "t3": t3[E], "pbk": pb, "rbk": rb})
R.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = R.d.str[:4].astype(int); D_ = R.d.to_numpy(); per = np.where(yr <= 2012, "2004-12", np.where(D_ <= "2021-06-30", "2013-21H1", "2021H2-26"))
cn = lambda s_: {p_: int((s_ & (per == p_)).sum()) for p_ in ("2004-12", "2013-21H1", "2021H2-26")}
Mt = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "base_rows": cn(pd.Series(True, index=R.index)), "z4": cn(R.z4), "z2": cn(R.z2), "t3": cn(R.t3),
      "tickers": int(pd.Series(tk[E]).nunique()), "days": int(R.d.nunique()), "z4_tickers": int(pd.Series(tk[E][R.z4.to_numpy()]).nunique()), "z2_tickers": int(pd.Series(tk[E][R.z2.to_numpy()]).nunique()), "t3_tickers": int(pd.Series(tk[E][R.t3.to_numpy()]).nunique())}
json.dump(Mt, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(Mt, indent=1)); log("done")
