"""FLOOR_REPEAT_RS_V1 — features only. NO outcome is read (no R2 / M2 / A2 / forward return).
Plan approved by the user 2026-12-14 ("ki, daiwye"): the user's picture from PLTR 2026-07-31 / ENVA 2026-05-29, written as rules.
Decision bar t (Book21 stitched frame, ok rows); every input is known at the close of t:
  GREEN   close > open
  FLOOR   at least 2 of the last 10 bars (t included) have a low <= lo20 + 0.5 x ATR14(t), lo20 = lowest low of the last 20 bars (t included),
          and (close - lo20) / (hi20 - lo20) <= 0.5 (the lower half of the 20-bar range); >= 30 bars of history
  REP     at least 2 of the last 10 bars (t included) carry L34 (v4:l34), T9 (sig_t9) or L43 (v4:l43)   [REP_LT = L34 / T9 only, descriptive]
  RS      the lake's C:rs = 1 (sector-relative strength intact) for >= 21 consecutive bars up to t
→ data/flags.parquet (one row per ok row), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/floor_repeat_rs_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
o, h, l, c = bk.o, bk.h, bk.l, bk.c; tk = bk.tk; D = bk.D.astype(str); sym = B.sym.astype(str).to_numpy(); atr = B.atr_14.to_numpy(float)
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT
b2l = np.full(n, -1, np.int64)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap: continue
    a, b_ = rngmap[t]; pos = a + np.searchsorted(ld[a:b_], D[s:e])
    okp = pos < b_; okp[okp] = ld[pos[okp]] == D[s:e][okp]; b2l[s:e] = np.where(okp, pos, -1)
log("frame rows", n, "matched to the lake %", round(100 * float((b2l[bk.ok] >= 0).mean()), 2))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")


def mark(nm):
    bm = np.zeros(NL, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return np.where(b2l >= 0, bm[np.maximum(b2l, 0)], False)


l34, t9, l43 = mark("v4:l34"), mark("sig_t9"), mark("v4:l43")
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
rs = np.where(b2l >= 0, np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))[np.maximum(b2l, 0)] == 1, False)
brk = (~rs) | np.r_[True, tk[1:] != tk[:-1]]
cs = np.cumsum(rs.astype(np.int64)); reset = np.maximum.accumulate(np.where(brk, cs - rs.astype(np.int64), 0)); rs_age = (cs - reset) * rs
lo20, hi20 = roll(l, 20, "min"), roll(h, 20, "max"); thr = lo20 + 0.5 * atr; touches = np.zeros(n, np.int16)
for k in range(10):
    touches += ((np.r_[np.full(k, np.nan), l[:n - k]] if k else l) <= thr)
with np.errstate(invalid="ignore", divide="ignore"):
    pos20 = (c - lo20) / (hi20 - lo20)
hist = (idx - sof) >= 30                                                  # 20-bar and 10-bar windows stay inside the series
green = c > o
floor = hist & (touches >= 2) & (pos20 <= 0.5)
rep = hist & (roll((l34 | t9 | l43).astype(float), 10, "sum") >= 2)
rep_lt = hist & (roll((l34 | t9).astype(float), 10, "sum") >= 2)
rs21 = rs_age >= 21
m = bk.ok
F = pd.DataFrame({"row": idx[m].astype(np.int32), "sym": sym[m], "d": D[m], "green": green[m], "floor": floor[m], "rep": rep[m], "rep_lt": rep_lt[m],
                  "rs21": rs21[m], "rs_age": np.minimum(rs_age[m], 32000).astype(np.int16), "touches": touches[m].astype(np.int8), "pos20": pos20[m].astype(np.float32)})
F.to_parquet(f"{H}/data/flags.parquet", index=False)
full = F.green & F.floor & F.rep & F.rs21; yr = F.d.str[:4].astype(int)
ex = {}
for s_, d_ in (("PLTR", "2026-07-31"), ("ENVA", "2026-05-29"), ("ENVA", "2026-03-31"), ("ENVA", "2025-11-28")):
    r = F[(F.sym == s_) & (F.d == d_)]
    ex[f"{s_} {d_}"] = {k: bool(r[k].iloc[0]) for k in ("green", "floor", "rep", "rep_lt", "rs21")} if len(r) else "not an ok row"
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "ok_rows": int(len(F)), "lake_match_%": round(100 * float((b2l[bk.ok] >= 0).mean()), 2),
     "pass_%": {k: round(100 * float(F[k].mean()), 1) for k in ("green", "floor", "rep", "rep_lt", "rs21")},
     "FULL": {"n": int(full.sum()), "2004-12": int((full & (yr <= 2012)).sum()), "2013-21": int((full & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((full & (yr >= 2022)).sum()),
              "tickers": int(pd.Series(tk[m][full.to_numpy()]).nunique()), "days": int(F.d[full].nunique())},
     "control_pool_green_rs21_not_full": int((F.green & F.rs21 & ~full).sum()), "user_examples": ex}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1)
print(json.dumps(M, indent=1)); log("done")
