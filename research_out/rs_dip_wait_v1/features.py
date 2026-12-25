"""RS_DIP_WAIT_V1 — causal flags on the Book21 frame. Reads NO outcome. RS = lake C:rs (sector-relative strength intact); lake join as in t9_break_v1.
usage (repo root): taskpolicy -l2 nice -n 10 backend/.venv/bin/python research_out/rs_dip_wait_v1/features.py"""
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
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; tk = bk.tk; D = bk.D.astype(str); idx = np.arange(n)
liq10 = bk.liq & (c * bk.B.avg_vol_20d.to_numpy(float) >= 1e7) & (D >= "2004-01-02"); uni = bk.ok & liq10
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas(); ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rng = {cats[code[a]]: (int(a), int(b)) for a, b in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); del LT
b2l = np.full(n, -1, np.int64)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    if tk[s] not in rng: continue
    a, b = rng[tk[s]]; pos = a + np.searchsorted(ld[a:b], D[s:e]); k = pos < b; k[k] = ld[pos[k]] == D[s:e][k]; b2l[s:e] = np.where(k, pos, -1)
log("lake match in the universe %", round(100 * float((b2l[uni] >= 0).mean()), 2))
rs = np.where(b2l >= 0, np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))[np.maximum(b2l, 0)] == 1, False)
brk = (~rs) | np.r_[True, tk[1:] != tk[:-1]]; cs = np.cumsum(rs.astype(np.int64)); run = (cs - np.maximum.accumulate(np.where(brk, cs - rs, 0))) * rs
g = pd.Series(c).groupby(tk, sort=False); ema = g.ewm(span=200, adjust=False, min_periods=201).mean().to_numpy(); low = g.rolling(20).min().to_numpy()
L = lambda x, k: pd.Series(x).groupby(tk, sort=False).shift(k).to_numpy()
fl = L(low, 2); above = c > ema; state = above & (L(c, 1) < fl) & (c < fl); first = state & ~(np.nan_to_num(L(state.astype(float), 1), nan=0) > 0)
# H2: bars from the decision day to the first dip day with RS still intact, 1..20, else 0
dec = uni & above & (run == 21); f = np.where(first & rs, idx, 10**9); nx = np.r_[np.minimum.accumulate(f[::-1])[::-1], 10**9]
w = nx[idx + 1] - idx; wait = np.where(dec & (w <= 20) & (idx + w + 1 < bk.ends_of), w, 0).astype(np.int8)
keep = np.flatnonzero(liq10); q = np.full(n, -1, np.int8); u = np.flatnonzero(uni)
q[u] = np.minimum((pd.Series(bk.atrp[u]).groupby(D[u]).rank(pct=True).to_numpy() * 5).astype(int), 4)
F = pd.DataFrame({"row": keep, "sym": bk.B.sym.astype(str).to_numpy()[keep], "d": D[keep], "uni": uni[keep], "basket": ((run >= 21) & above & ~bk.bad_window)[keep], "rs21": (run >= 21)[keep],
                  "above": above[keep], "state": state[keep], "first": first[keep], "dec": dec[keep], "wait": wait[keep], "q": q[keep]})
F.to_parquet(f"{H}/data/flags.parquet", index=False); U = F[F.uni]; arm = U[U["first"] & U.rs21]; ctl = U[U.rs21 & U.above & ~U.state]
cn = ctl.groupby(["d", "q"]).size(); cov = (cn.reindex(pd.MultiIndex.from_frame(arm[["d", "q"]])).fillna(0).to_numpy() >= 5).mean(); de = U[U.dec]; bs = F[F.basket].groupby("d").size()
print(json.dumps({"rows": len(F), "universe": len(U), "H1_arm": len(arm), "H1_days": arm.d.nunique(), "H1_control_coverage": round(float(cov), 4), "H2_decisions": len(de), "H2_days": de.d.nunique(),
                  "H2_bought_after_dip_%": round(100 * float((de.wait > 0).mean()), 1), "H2_median_wait": float(de.wait[de.wait > 0].median()), "basket_min_median": [int(bs.min()), float(bs.median())], "basket_days": len(bs)}, indent=1)); log("done")
