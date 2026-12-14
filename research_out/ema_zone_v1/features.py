"""EMA_ZONE_V1 — features only. NO outcome is read. Plan approved by the user 2026-12-14 ("daluqe da gaushvi"): the user's MU 2025-07..09 picture as an EMA arrangement.
Decision bar t (Book21 stitched frame, ok rows); every input is known at the close of t. EMAs on the daily close, adjust=False, from the chain's first bar; >= 200 bars of history.
  CTX    EMA50 > EMA200 AND close > EMA200
  ZONE   (EMA50 − EMA200) >= 1.5 x ATR14  ·  EMA20 > EMA50  ·  |EMA9 − EMA20| <= 0.7 x ATR14  ·  EMA50 <= close <= EMA20
         (thresholds read off MU 2025-07-21..30 / 08-20..27: gaps 2.2-2.7 ATR, 0.4-1.7 ATR, EMA9 −0.6..+0.4 ATR from EMA20, close between EMA50 and EMA20)
  ZFIRST ZONE[t] AND NOT ZONE[t-1] (first day in the zone)
  EDGE   any lake Edge fire on bar t: EDGE:* (hist setups, d <= 2021-06-30) or EDGEP:* (prod codes, d >= 2021-07-01); 🟡 watch and 🧱OB setups left out
  CLEAN  no close-to-close step > 35 % (or a non-positive close) in t-23 .. t
→ data/flags.parquet (row, sym, d, ctx, zone, zfirst, edge, clean), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/ema_zone_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def emas(c, atr, starts, ends):
    n = len(c); R = np.zeros((n, 3), np.bool_)        # ctx, zone, clean
    for s, e in zip(starts, ends):
        a9 = c[s]; a20 = c[s]; a50 = c[s]; a200 = c[s]
        for i in range(s, e):
            if i > s:
                a9 += 2 / 10 * (c[i] - a9); a20 += 2 / 21 * (c[i] - a20); a50 += 2 / 51 * (c[i] - a50); a200 += 2 / 201 * (c[i] - a200)
            if i < s + 200: continue
            cl = True
            for q in range(i - 23, i + 1):
                if q > s and (c[q - 1] <= 0 or abs(c[q] / c[q - 1] - 1) > 0.35): cl = False
            R[i, 2] = cl
            R[i, 0] = a50 > a200 and c[i] > a200
            A = atr[i]
            if A > 0 and A == A:
                R[i, 1] = (a50 - a200) >= 1.5 * A and a20 > a50 and abs(a9 - a20) <= 0.7 * A and a50 <= c[i] <= a20
    return R


bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n; tk = bk.tk; D = bk.D.astype(str); sym = B.sym.astype(str).to_numpy()
st = np.asarray(bk.starts, np.int64); en = np.r_[st[1:], n].astype(np.int64)
R = emas(bk.c.astype(float), B.atr_14.to_numpy(float), st, en); ctx, zone, clean = R[:, 0], R[:, 1], R[:, 2]
prevz = np.r_[False, zone[:-1]]; prevz[st] = False; zfirst = zone & ~prevz
# Edge marks from the lake (mapping copied from research_out/code_edge_a_v1/features.py, reviewed)
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
s_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; e_ = np.r_[s_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b)) for a, b in zip(s_, e_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT, ltk, code
b2l = np.full(n, -1, np.int64)
for s, e in zip(st, en):
    t = tk[s]
    if t not in rngmap: continue
    a, b = rngmap[t]; p_ = a + np.searchsorted(ld[a:b], D[s:e]); okp = p_ < b; okp[okp] = ld[p_[okp]] == D[s:e][okp]; b2l[s:e] = np.where(okp, p_, -1)
LA = f"{paths.LAKE}/atoms"; meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); eh = np.zeros(NL + 1, bool); ep = np.zeros(NL + 1, bool)
for j, x in enumerate(names):
    if not x.startswith(("EDGE:", "EDGEP:")) or "🟡" in x or "🧱OB" in x: continue
    (eh if x.startswith("EDGE:") else ep)[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
li = np.where(b2l >= 0, b2l, NL); edge = np.where(D <= "2021-06-30", eh[li], ep[li])
ok = bk.ok; idx = np.flatnonzero(ok)
F = pd.DataFrame({"row": idx.astype(np.int32), "sym": sym[idx], "d": D[idx], "ctx": ctx[idx], "zone": zone[idx], "zfirst": zfirst[idx], "edge": edge[idx], "clean": clean[idx]})
F.to_parquet(f"{H}/data/flags.parquet", index=False)
yr = F.d.str[:4].astype(int); per = lambda m: {"2004-12": int((m & (yr <= 2012)).sum()), "2013-21": int((m & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((m & (yr >= 2022)).sum())}
zf = F.zfirst & F.clean
mu = F[(F.sym == "MU") & (F.d >= "2025-07-01") & (F.d <= "2025-09-30") & F.zone][["d", "zfirst", "edge"]]
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "ok_rows": int(len(F)), "lake_match_%": round(100 * float((b2l[ok] >= 0).mean()), 2),
     "share_%": {k: round(100 * float(F[k].mean()), 2) for k in ("ctx", "zone", "zfirst", "edge", "clean")},
     "H1_arm_zfirst": per(zf), "H1_arm_tickers": int(F.sym[zf].nunique()), "H1_arm_days": int(F.d[zf].nunique()),
     "H1_control_ctx_not_zone": per(F.ctx & F.clean & ~F.zone), "H2_arm_zfirst_edge": per(zf & F.edge), "H2_control_zone_not_edge": per(F.zone & F.clean & ~F.edge),
     "MU_2025_Q3_zone_days": mu.astype(str).values.tolist()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M, indent=1)); log("done")
