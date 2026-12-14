"""PB_RS_V1 — features only. NO outcome is read (no R2 / M2 / A2 / forward return).
Plan approved by the user 2026-12-14 ("ki, daiwye") after the MU 2025-07..09 picture: does an uptrend PULLBACK-RECLAIM add anything on stocks whose relative strength
has been held for >= 21 days, over the same RS-held uptrend stocks on the same day without it?
Decision bar t (Book21 stitched frame, ok rows); every input is known at the close of t. Definitions copied without a change from PB_EXHAUST_RECLAIM_V1 (seal a7718a59442f93ce):
  CTX       EMA50[t] > EMA200[t] AND close[t] > EMA200[t] (EMAs on daily close, adjust=False, from the chain's first bar; >= 200 bars of history)
  PULLBACK  peak = highest high over t-15 .. t-1 at bar p; 5 <= t - p <= 15; (peak - lowest low over p .. t-1) / peak >= 8 %; every close over p .. t-1 > EMA200 of that bar
  COMP      mean true range over t-3 .. t-1 < 0.70 x median true range over t-23 .. t-4
  RECLAIM   close[t] > max(open[t-1], close[t-1]) AND (close[t] > high[t-1] OR close[t] > max(bodyTop[t-1], bodyTop[t-2]))
  PB        CTX + PULLBACK + COMP + RECLAIM (= the PB_EXHAUST H1 trigger); first reclaim only: a trigger within 10 bars after an earlier counted one of the same chain is dropped
  PB0       CTX + PULLBACK + RECLAIM without COMP (= PB_EXHAUST H0; descriptive), same de-duplication
  RS21      from research_out/floor_repeat_rs_v1/data/flags.parquet: the lake's C:rs = 1 (sector-relative strength intact) for >= 21 consecutive bars up to t (RS_AGE_V1 cut)
  CLEAN     no close-to-close step > 35 % in t-23 .. t (split / basis seams would fake an 8 % pullback)
→ data/flags.parquet (one row per ok row: row, sym, d, ctx, pb, pb0, rs21, clean), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/pb_rs_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def features(o, h, l, c, starts, ends):
    n = len(c); R = np.zeros((n, 4), np.bool_)          # ctx, PB0 (no exhaustion), PB (compression), clean
    tr = np.zeros(n); e50 = np.zeros(n); e200 = np.zeros(n)
    for s, e in zip(starts, ends):
        a = c[s]; b = c[s]
        for i in range(s, e):
            if i > s:
                a += 2 / 51 * (c[i] - a); b += 2 / 201 * (c[i] - b)
                tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            else:
                tr[i] = h[i] - l[i]
            e50[i] = a; e200[i] = b
        for t in range(s + 200, e):
            cl = True
            for q in range(t - 23, t + 1):
                if q > s and (c[q - 1] <= 0 or abs(c[q] / c[q - 1] - 1) > 0.35): cl = False   # a zero / negative print is never clean
            R[t, 3] = cl
            ctx = e50[t] > e200[t] and c[t] > e200[t]
            R[t, 0] = ctx
            if not ctx or t - 23 < s: continue
            p = t - 15; pk = h[p]
            for q in range(t - 15, t):
                if h[q] >= pk: pk = h[q]; p = q
            if t - p < 5 or t - p > 15: continue
            lo = l[p]; okc = True
            for q in range(p, t):
                lo = min(lo, l[q])
                if c[q] <= e200[q]: okc = False
            if not okc or pk <= 0 or (pk - lo) / pk < 0.08: continue
            trig = c[t] > max(o[t - 1], c[t - 1]) and (c[t] > h[t - 1] or c[t] > max(max(o[t - 1], c[t - 1]), max(o[t - 2], c[t - 2])))
            if not trig: continue
            comp = (tr[t - 3] + tr[t - 2] + tr[t - 1]) / 3 < 0.70 * np.median(tr[t - 23:t - 3])
            R[t, 1] = True; R[t, 2] = comp
    return R


def dedup(m, tk):
    m = m.copy(); idx = np.flatnonzero(m); last_t = None; last_i = -10 ** 9
    for i in idx:
        if tk[i] == last_t and i - last_i <= 10: m[i] = False
        else: last_t, last_i = tk[i], i
    return m


bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk; D = bk.D.astype(str); sym = bk.B.sym.astype(str).to_numpy()
st = np.asarray(bk.starts, np.int64); en = np.r_[st[1:], n].astype(np.int64)
assert (tk[st[1:]] != tk[st[1:] - 1]).all()
R = features(bk.o.astype(float), bk.h.astype(float), bk.l.astype(float), bk.c.astype(float), st, en); ok = bk.ok
pb = dedup(R[:, 2] & ok, tk); pb0 = dedup(R[:, 1] & ok, tk)
FR = pd.read_parquet(f"{RO}/floor_repeat_rs_v1/data/flags.parquet", columns=["row", "rs21"]); rs21 = np.zeros(n, bool); rs21[FR.row.to_numpy()] = FR.rs21.to_numpy()
idx = np.flatnonzero(ok)
F = pd.DataFrame({"row": idx.astype(np.int32), "sym": sym[idx], "d": D[idx], "ctx": R[idx, 0], "pb": pb[idx], "pb0": pb0[idx], "rs21": rs21[idx], "clean": R[idx, 3]})
F.to_parquet(f"{H}/data/flags.parquet", index=False)
yr = F.d.str[:4].astype(int); per = lambda m: {"2004-12": int((m & (yr <= 2012)).sum()), "2013-21": int((m & (yr >= 2013) & (yr <= 2021)).sum()), "2022-26": int((m & (yr >= 2022)).sum())}
arm = F.pb & F.rs21 & F.clean; ctl = F.ctx & F.rs21 & F.clean & ~F.pb
ex = {}
for s_, d_ in (("MU", "2025-08-01"), ("MU", "2025-08-12"), ("MU", "2025-08-22"), ("MU", "2025-09-02")):
    r = F[(F.sym == s_) & (F.d == d_)]; ex[f"{s_} {d_}"] = {k: bool(r[k].iloc[0]) for k in ("ctx", "pb", "pb0", "rs21")} if len(r) else "not an ok row"
mu = F[(F.sym == "MU") & (F.d >= "2025-07-01") & (F.d <= "2025-09-30") & (F.pb | F.pb0)]
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "ok_rows": int(len(F)), "share_%": {k: round(100 * float(F[k].mean()), 2) for k in ("ctx", "pb", "pb0", "rs21", "clean")},
     "ARM_pb_rs21": per(arm), "ARM_tickers": int(F.sym[arm].nunique()), "ARM_days": int(F.d[arm].nunique()), "CONTROL_ctx_rs21_not_pb": per(ctl),
     "pb_any_rs": per(F.pb & F.clean), "rs21_share_of_pb_%": round(100 * float(F.rs21[F.pb].mean()), 1),
     "MU_2025_examples": ex, "MU_2025_Q3_triggers": mu[["d", "pb", "pb0", "rs21"]].astype(str).values.tolist()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M, indent=1)); log("done")
