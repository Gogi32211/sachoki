"""CCI_COIL_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/cci_coil_v1/features.py

CCI(20) per chain of the Book21 rename-stitched 1D frame, causal (known at the close of t):
  TP = (high + low + close)/3, SMA20(TP), MD = mean |TP − SMA20| over the same 20 bars, CCI = (TP − SMA20)/(0.015·MD); MD == 0 → NaN.
Thresholds = the RSI_COIL_RETEST_V1 ones moved to CCI by equal percentile (600 random tickers, 0.9 M bars, before the seal,
no outcomes): RSI 35 → CCI −135, RSI 50 → 0, RSI 55 → +55, RSI 70 → +170.

CCI coil kernel (the RSI kernel with line 0): for every bar t with CCI[t] > 0 and CCI[t−1] <= 0 (a reclaim of 0), W = t−N .. t−1:
  coil(t)     = all CCI in W within [lo, hi]
  pushpull(t) = some bar p in W with CCI >= push, and a LATER bar q in W with CCI < 0
  kind: signal = coil AND pushpull · plain = coil AND NOT pushpull · nocoil_pp = NOT coil AND pushpull · other
Variants: main (−135, +170, 20, +55) · push50 · push60 · lo125 · lo150 · hi150 · hi200 · n15 · n30 (plateau, descriptive).

RSI confirmation (H2): for each RSI_COIL_RETEST_V1 'main' event (rsi_coil_retest_v1/data/events.parquet, all kinds kept),
  cci_conf = a CCI 'main' signal bar u with t−3 <= u <= t on the same chain; variants conf01 (t−1..t) and conf05 (t−5..t) descriptive."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
VARIANTS = {"main": (-135.0, 170.0, 20, 55.0), "push50": (-135.0, 170.0, 20, 50.0), "push60": (-135.0, 170.0, 20, 60.0),
            "lo125": (-125.0, 170.0, 20, 55.0), "lo150": (-150.0, 170.0, 20, 55.0), "hi150": (-135.0, 150.0, 20, 55.0),
            "hi200": (-135.0, 200.0, 20, 55.0), "n15": (-135.0, 170.0, 15, 55.0), "n30": (-135.0, 170.0, 30, 55.0)}


@numba.njit(cache=True)
def cci_chain(h, l, c, starts, ends, N):
    n = len(c); out = np.full(n, np.nan); tp = (h + l + c) / 3.0
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        for t in range(a + N - 1, b):
            sm = 0.0; bad = False
            for j in range(t - N + 1, t + 1):
                if np.isnan(tp[j]):
                    bad = True; break
                sm += tp[j]
            if bad:
                continue
            sm /= N; md = 0.0
            for j in range(t - N + 1, t + 1):
                md += abs(tp[j] - sm)
            md /= N
            if md > 0:
                out[t] = (tp[t] - sm) / (0.015 * md)
    return out


@numba.njit(cache=True)
def kernel(x, starts, ends, lo, hi, N, push):
    n = len(x); cap = n // 4
    e_row = np.empty(cap, np.int64); e_kind = np.empty(cap, np.int8); ne = 0
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        for t in range(a + N + 1, b):
            v0 = x[t]; v1 = x[t - 1]
            if np.isnan(v0) or np.isnan(v1) or not (v0 > 0.0 and v1 <= 0.0):
                continue
            inb = True; bad = False; seen_push = False; pp = False
            for j in range(t - N, t):
                v = x[j]
                if np.isnan(v):
                    bad = True; break
                if v < lo or v > hi:
                    inb = False
                if v >= push:
                    seen_push = True
                elif seen_push and v < 0.0:
                    pp = True
            if bad:
                continue
            e_row[ne] = t; e_kind[ne] = (1 if pp else 2) if inb else (3 if pp else 0); ne += 1
    return e_row[:ne], e_kind[:ne]


bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
cci = cci_chain(bk.h.astype(np.float64), bk.l.astype(np.float64), bk.c.astype(np.float64), starts, ends, 20)
log("frame", n, "cci non-null", round(float(np.isfinite(cci).mean()), 4))
# plain-python spot check of CCI on 3 random chains (last 30 bars)
rng = np.random.default_rng(7)
for s in rng.choice(len(starts), 3, replace=False):
    a, b = starts[s], ends[s]
    if b - a < 60:
        continue
    tp = pd.Series((bk.h[a:b] + bk.l[a:b] + bk.c[a:b]) / 3.0)
    sma = tp.rolling(20).mean(); md = tp.rolling(20).apply(lambda w: np.abs(w - w.mean()).mean(), raw=True)
    ref = ((tp - sma) / (0.015 * md)).to_numpy()
    assert np.allclose(ref[-30:], cci[b - 30:b], rtol=1e-6, equal_nan=True), tk[a]
    log("spot", tk[a], "CCI matches pandas")
KIND = np.array(["other", "signal", "plain", "nocoil_pp"])
out = []; sig_rows = None
for v, (lo, hi, N, push) in VARIANTS.items():
    er, ek = kernel(cci, starts, ends, lo, hi, N, push)
    out.append(pd.DataFrame({"ticker": tk[er], "d": bk.D[er], "kind": KIND[ek], "variant": v, "ok": bk.ok[er], "sym": bk.B["sym"].to_numpy()[er]}))
    if v == "main":
        sig_rows = er[ek == 1]
    o = out[-1][out[-1].ok]
    log(v, o.groupby("kind").size().to_dict())
pd.concat(out, ignore_index=True).to_parquet(f"{H}/data/cci_events.parquet", index=False)

# RSI events × CCI confirmation (event counts only)
R = pd.read_parquet(f"{RO}/rsi_coil_retest_v1/data/events.parquet"); R = R[R.variant == "main"].reset_index(drop=True)
R["row"] = bk.rows_of("ticker", R.ticker.to_numpy(), R.d.to_numpy()); R = R[R.row >= 0].reset_index(drop=True)
issig = np.zeros(n, bool); issig[sig_rows] = True
cs = np.r_[0, np.cumsum(issig)]  # cs[i] = # CCI signals in rows < i
r = R.row.to_numpy(); st = np.repeat(starts, ends - starts)[r]
for nm, k in (("cci_conf", 3), ("conf01", 1), ("conf05", 5)):
    lo_ = np.maximum(r - k, st); R[nm] = (cs[r + 1] - cs[lo_]) > 0
R["cci_t"] = cci[r]
R.drop(columns="row").to_parquet(f"{H}/data/rsi_conf.parquet", index=False)
log("rsi main events", R.groupby("kind").size().to_dict())
log("done")
