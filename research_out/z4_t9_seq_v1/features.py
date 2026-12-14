"""Z4_T9_SEQ_V1 — features only (no outcome). The user ("okki", 2026-12-14): Z4 and then T9 — study the sequence.
BASE EVENT Z4B at t0: a Z4 bar (lake sig_z4) with an EDGE fire (EDGE:* to 2021-06-30, EDGEP:* from 2021-07-01) and row score A >= 20.
SEQ at t1 (a T9 bar, lake sig_t9): a Z4B at some t0 in t1-3 … t1-1 (the most recent) and no other T9 bar between t0 and t1 (exclusive) — the FIRST T9 after the Z4B. Known at the close of t1.
ordT9 = T9 bar with NO Z4B on t1-3 … t1-1.   z4b rows = the Z4B bars themselves.
Rows (liquid-500, >= 60 bars, no close step > 35 % into t-19 … t): every SEQ bar, every ordT9 bar, every Z4B bar.
→ data/rows.parquet, data/meta.json.   usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/z4_t9_seq_v1/features.py"""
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



def shifted(x, k, fill):
    y = np.full(n, fill, x.dtype); y[k:] = x[:n - k]; return y


z4 = mark("sig_z4"); t9 = mark("sig_t9")
edge = np.zeros(n, bool); edgep = np.zeros(n, bool)
for x in names:
    if x.startswith("EDGE:"): edge |= mark(x)
    elif x.startswith("EDGEP:"): edgep |= mark(x)
S = pd.concat([pd.read_parquet(f"{ROOT}/data/hist/row_score_hist.parquet", columns=["sym", "d", "A"]), pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A"])]).drop_duplicates(["sym", "d"], keep="last")
A = S.set_index(["sym", "d"]).A.reindex(pd.MultiIndex.from_arrays([B.sym.to_numpy().astype(str), D])).to_numpy(float); del S
inB = (A >= 20) & (((D <= "2021-06-30") & edge) | ((D >= "2021-07-01") & edgep))
z4b = z4 & inB
found = np.zeros(n, bool); blocked = np.zeros(n, bool); anyz = np.zeros(n, bool)
for k in range(1, 4):
    zk = shifted(z4b, k, False) & (pos_in >= k); tk_ = shifted(t9, k, False) & (pos_in >= k)
    found |= zk & ~blocked & ~found; anyz |= zk; blocked |= tk_
seq = t9 & found; ordt9 = t9 & ~anyz
dv = c * av20
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
pc = np.r_[np.nan, c[:-1]]; pc[pos_in == 0] = np.nan
with np.errstate(invalid="ignore", divide="ignore"):
    step = (np.abs(c / pc - 1) > 0.35).astype(np.int64)
Cs = np.r_[0, np.cumsum(step)]
E = np.flatnonzero(L500 & (pos_in >= 60) & (seq | ordt9 | z4b)); E = E[(Cs[E + 1] - Cs[E - 19]) == 0]
log("rows", len(E))
hi10 = pd.Series(h).rolling(10, min_periods=10).max().to_numpy(); lo10 = pd.Series(l).rolling(10, min_periods=10).min().to_numpy()
lo20 = pd.Series(l).rolling(20, min_periods=20).min().to_numpy(); hi20 = pd.Series(h).rolling(20, min_periods=20).max().to_numpy()
with np.errstate(invalid="ignore", divide="ignore"):
    rg = (hi10 - lo10) / atr; pos20 = (c - lo20) / (hi20 - lo20)
rb = np.where(np.isfinite(rg[E]), np.searchsorted([1.5, 2.5, 3.5, 5.0], rg[E]), 2).astype(np.int8)
pb = np.where(np.isfinite(pos20[E]), np.searchsorted([0.2, 0.4, 0.6, 0.8], pos20[E]), 2).astype(np.int8)
R = pd.DataFrame({"row": E.astype(np.int32), "sym": B.sym.to_numpy()[E].astype(str), "d": D[E], "seq": seq[E], "ordt9": ordt9[E], "z4b": z4b[E], "pbk": pb, "rbk": rb, "green": (c[E] > o[E]).astype(np.int8)})
R.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = R.d.str[:4].astype(int); D_ = R.d.to_numpy(); per = np.where(yr <= 2012, "2004-12", np.where(D_ <= "2021-06-30", "2013-21H1", "2021H2-26"))
cn = lambda s_: {p_: int((s_ & (per == p_)).sum()) for p_ in ("2004-12", "2013-21H1", "2021H2-26")}
Mt = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "seq": cn(R.seq), "ordT9": cn(R.ordt9), "z4b": cn(R.z4b), "seq_tickers": int(pd.Series(tk[E][R.seq.to_numpy()]).nunique()), "seq_days": int(R.d[R.seq].nunique()),
      "z4b_all_frame": int(z4b.sum()), "z4b_with_T9_in_3_%": round(100 * float(seq.sum() / max(z4b.sum(), 1)), 1)}
json.dump(Mt, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(Mt, indent=1)); log("done")
