"""T9_BREAK_V1 — features only. NO outcome is read (no R2 / M2 / A2 / forward return).
Plan approved by the user 2026-12-24 ("ki, daluqe da gaushvi").
Pattern: m = p-1 is not green (close <= open, the app's p1Bear), p is green (close > open). ARM pattern: p carries the app's T9 (lake sig_t9);
CONTROL pattern: p is any other green bar after a non-green bar. top / bot = highest high / lowest low of m and p.
UP event on t = p+k, k = 1..3: the first close > top, with no close < bot on p+1..t. DN event: the first close < bot, with no close > top before.
A bar that completes an ARM and a CONTROL pattern is ARM only. If several patterns of one kind complete on the same t, the most recent (smallest k) is used.
FLOOR is read on p (FLOOR_REPEAT_RS_V1 rule), RS (C:rs = 1 for >= 21 bars) on t. Universe on t: Book21 ok and close x avg_vol_20d >= 1e7.
→ data/flags.parquet (one row per universe row), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/t9_break_v1/features.py"""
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
uni = bk.ok & (c * B.avg_vol_20d.to_numpy(float) >= 1e7)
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
del ld
log("frame rows", n, "universe", int(uni.sum()), "matched to the lake %", round(100 * float((b2l[uni] >= 0).mean()), 2))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")


def mark(nm):
    bm = np.zeros(NL, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return np.where(b2l >= 0, bm[np.maximum(b2l, 0)], False)


t9, l34 = mark("sig_t9"), mark("v4:l34")
rs = np.where(b2l >= 0, np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))[np.maximum(b2l, 0)] == 1, False)
brk = (~rs) | np.r_[True, tk[1:] != tk[:-1]]
cs = np.cumsum(rs.astype(np.int64)); reset = np.maximum.accumulate(np.where(brk, cs - rs.astype(np.int64), 0)); rs21 = ((cs - reset) * rs) >= 21


def lag(x, k, fill):
    y = np.full(n, fill, dtype=np.result_type(x, type(fill)) if x.dtype != bool else bool); y[k:] = x[:n - k]; y[idx - sof < k] = fill; return y


roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
lo20, hi20 = roll(l, 20, "min"), roll(h, 20, "max"); thr = lo20 + 0.5 * atr; touches = np.zeros(n, np.int16)
for k in range(10): touches += ((np.r_[np.full(k, np.nan), l[:n - k]] if k else l) <= thr)
with np.errstate(invalid="ignore", divide="ignore"): pos20 = (c - lo20) / (hi20 - lo20)
floor = ((idx - sof) >= 30) & (touches >= 2) & (pos20 <= 0.5)
# pattern on p
nongreen = c <= o; green = c > o; po, pc = lag(o, 1, np.nan), lag(c, 1, np.nan)
ctx = lag(nongreen, 1, False) & green; candle = ctx & (o >= pc) & (c <= po); P = {"arm": t9 & ctx, "ctl": ctx & ~t9}
top = np.maximum(h, lag(h, 1, np.nan)); bot = np.minimum(l, lag(l, 1, np.nan))
cl = {j: lag(c, j, np.nan) for j in (0, 1, 2)}
ev = {}
for nm, pat in P.items():
    kup = np.zeros(n, np.int8); kdn = np.zeros(n, np.int8)
    for k in (3, 2, 1):                                                    # the smallest k is written last
        pk = lag(pat, k, False); T, L_ = lag(top, k, np.nan), lag(bot, k, np.nan)
        quiet = pk.copy()
        for j in range(1, k): quiet &= (cl[j] <= T) & (cl[j] >= L_)        # bars p+1..t-1 closed inside
        kup[quiet & (c > T)] = k; kdn[quiet & (c < L_)] = k
    ev[nm] = (kup, kdn)
ev["ctl"][0][ev["arm"][0] > 0] = 0; ev["ctl"][1][ev["arm"][1] > 0] = 0


def at_p(x, kk, fill):
    out = np.full(n, fill, dtype=x.dtype if x.dtype == bool else float)
    for k in (1, 2, 3):
        w = np.flatnonzero(kk == k); out[w] = x[w - k]
    return out


F = {"row": idx.astype(np.int32), "sym": sym, "d": D, "rs21": rs21}
for nm in ("arm", "ctl"):
    u, dn = ev[nm]; F[f"{nm}_up"] = u; F[f"{nm}_dn"] = dn
    F[f"{nm}_floor"] = at_p(floor, u, False); F[f"{nm}_l34"] = at_p(l34, u, False)
    F[f"{nm}_bot"] = at_p(bot, u, np.nan); F[f"{nm}_top"] = at_p(top, u, np.nan)
F = pd.DataFrame({k: v[uni] for k, v in F.items()}); F.to_parquet(f"{H}/data/flags.parquet", index=False)
# outcome-free counts, including how many arm rows have a usable control cell (same date x band x ATR quintile)
dcode = pd.factorize(D, sort=True)[0]; cell = (dcode.astype(np.int64) * 15 + np.searchsorted(bk.qs, bk.atrp) * 3 + bk.band)[uni]
au, cu = F.arm_up.to_numpy() > 0, F.ctl_up.to_numpy() > 0; a3, c3 = au & F.rs21.to_numpy() & F.arm_floor.to_numpy(), cu & F.rs21.to_numpy() & F.ctl_floor.to_numpy()
yr = F.d.str[:4].astype(int).to_numpy(); tku = tk[uni]


def cov(a, b_):
    cn = pd.Series(1, index=cell[b_]).groupby(level=0).size().reindex(cell[a]).fillna(0).to_numpy()
    return {f">={q}": round(100 * float((cn >= q).mean()), 1) for q in (1, 2, 3)}


def cnt(m): return {"n": int(m.sum()), "2004-12": int((m & (yr <= 2012)).sum()), "2013-21": int((m & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((m & (yr >= 2022)).sum()),
                    "tickers": int(len(np.unique(tku[m]))), "days": int(F.d[m].nunique())}


M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "universe_rows": int(uni.sum()), "ok_rows": int(bk.ok.sum()), "lake_match_%": round(100 * float((b2l[uni] >= 0).mean()), 2),
     "t9_rows_lake": int((t9 & uni).sum()), "t9_without_context_rule": int((t9 & ~ctx & uni).sum()), "candle_rule_not_t9": int((candle & ~t9 & uni).sum()),
     "arm_up": cnt(au), "ctl_up": cnt(cu), "arm_dn": cnt(F.arm_dn.to_numpy() > 0), "arm3": cnt(a3), "ctl3": cnt(c3),
     "H2_cell_coverage_%": cov(au, cu), "H3_cell_coverage_%": cov(a3, c3), "k_share_arm": F.arm_up[au].value_counts(normalize=True).round(3).to_dict(),
     "k_share_ctl": F.ctl_up[cu].value_counts(normalize=True).round(3).to_dict()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, default=str); print(json.dumps(M, indent=1, default=str)); log("done")
