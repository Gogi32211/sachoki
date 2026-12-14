"""EMA200_RETEST_V1 — features only. NO outcome is read. Plan approved by the user 2026-12-15 ("ki, daluqe da gaushvi").
Decision bar t (Book21 stitched frame, ok rows); every input is known at the close of t. EMAs on the daily close, adjust=False, from the chain's first bar; V2 / UP only from bar 250 of a chain (EMA200 seed weight < 10 %).
  CTX     EMA50 > EMA200 AND close > EMA200
  V2      (EMA50 − EMA200) >= 1.0 x ATR14 · EMA20 > EMA200 · low <= EMA200 + 0.5 x ATR14 · close >= EMA200 − 1.0 x ATR14   (read off OKLO 2025-03/04 prices)
  V2F     V2[t] AND no V2 day in t-10 .. t-1 (a fresh touch; pre-seal review: a one-bar gap re-fired the old 'first day')
  UP      EMA200[t] / EMA200[t-20] − 1 >= +1 %  (EMA200 rising; OKLO spring 2025 +2..+5 %, winter <= 0)
  E50UP   EMA50[t] / EMA50[t-20] − 1 > 0   (descriptive)
  RS21    from research_out/floor_repeat_rs_v1/data/flags.parquet (descriptive)
  CLEAN   no close-to-close step > 35 % (or a non-positive close) in t-23 .. t
→ data/flags.parquet (row, sym, d, ctx, v2, v2f, up, e50up, rs21, clean), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/ema200_retest_v1/features.py"""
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
def emas(c, low, atr, starts, ends):
    n = len(c); R = np.zeros((n, 5), np.bool_)        # ctx, v2, clean, up, e50up
    E2 = np.zeros(n); E5 = np.zeros(n)
    for s, e in zip(starts, ends):
        a9 = c[s]; a20 = c[s]; a50 = c[s]; a200 = c[s]
        for i in range(s, e):
            if i > s:
                a9 += 2 / 10 * (c[i] - a9); a20 += 2 / 21 * (c[i] - a20); a50 += 2 / 51 * (c[i] - a50); a200 += 2 / 201 * (c[i] - a200)
            E2[i] = a200; E5[i] = a50
            if i < s + 250: continue
            cl = True
            for q in range(i - 23, i + 1):
                if q > s and (c[q - 1] <= 0 or abs(c[q] / c[q - 1] - 1) > 0.35): cl = False
            R[i, 2] = cl
            R[i, 0] = a50 > a200 and c[i] > a200
            A = atr[i]
            if A > 0 and A == A:
                R[i, 1] = (a50 - a200) >= 1.0 * A and a20 > a200 and low[i] <= a200 + 0.5 * A and c[i] >= a200 - 1.0 * A
            R[i, 3] = E2[i - 20] > 0 and a200 / E2[i - 20] - 1 >= 0.01
            R[i, 4] = E5[i - 20] > 0 and a50 / E5[i - 20] - 1 > 0
    return R


bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n; tk = bk.tk; D = bk.D.astype(str); sym = B.sym.astype(str).to_numpy()
st = np.asarray(bk.starts, np.int64); en = np.r_[st[1:], n].astype(np.int64)
R = emas(bk.c.astype(float), bk.l.astype(float), B.atr_14.to_numpy(float), st, en); ctx, zone, clean, up, e50up = R[:, 0], R[:, 1], R[:, 2], R[:, 3], R[:, 4]
zc = np.r_[0, np.cumsum(zone.astype(np.int64))]; idx_ = np.arange(n); sofs = np.repeat(st, en - st); lo10 = np.maximum(idx_ - 10, sofs)
zfirst = zone & ((zc[idx_] - zc[lo10]) == 0)                                                   # no V2 day in t-10 .. t-1 of the same chain
FR = pd.read_parquet(f"{RO}/floor_repeat_rs_v1/data/flags.parquet", columns=["row", "rs21"]); rs21 = np.zeros(n, bool); rs21[FR.row.to_numpy()] = FR.rs21.to_numpy()
ok = bk.ok; idx = np.flatnonzero(ok)
F = pd.DataFrame({"row": idx.astype(np.int32), "sym": sym[idx], "d": D[idx], "ctx": ctx[idx], "v2": zone[idx], "v2f": zfirst[idx], "up": up[idx], "e50up": e50up[idx], "rs21": rs21[idx], "clean": clean[idx]})
F.to_parquet(f"{H}/data/flags.parquet", index=False)
yr = F.d.str[:4].astype(int); per = lambda m: {"2004-12": int((m & (yr <= 2012)).sum()), "2013-21": int((m & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((m & (yr >= 2022)).sum())}
zf = F.v2f & F.clean
ex = F[F.sym.isin(["OKLO", "CVX", "MU", "AMD"]) & zf & (F.d >= "2024-01-01")][["sym", "d", "up", "e50up", "rs21"]]
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "ok_rows": int(len(F)), "share_%": {k: round(100 * float(F[k].mean()), 2) for k in ("ctx", "v2", "v2f", "up", "clean")},
     "H1_arm_v2f_up": per(zf & F.up), "H1_arm_tickers": int(F.sym[zf & F.up].nunique()), "H1_control_ctx_not_v2": per(F.ctx & F.clean & ~F.v2),
     "H2_control_v2f_not_up": per(zf & ~F.up), "up_share_of_v2f_%": round(100 * float(F.up[zf].mean()), 1), "examples_2024_26": ex.astype(str).values.tolist()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M, indent=1)); log("done")
