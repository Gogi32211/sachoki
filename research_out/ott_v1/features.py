"""OTT_V1 — causal Optimized Trend Tracker per chain ticker, a line-by-line port of the user's Pine v4 script
(study "Optimized Trend Tracker") with the user's chart settings: src = close, OTT Period 7, OTT Percent 1.4, MA type WWMA.
NO outcomes read. Writes one parquet per bar frame (the stitched Book21 frame for H1/H2, the analytics-lake frame for H3).

Pine semantics reproduced exactly:
  WWMA := (1/7)·src + (1 − 1/7)·nz(WWMA[1])        (starts from 0 on the first bar of the chain → warm-up rule bar_no >= 60)
  fark = MAvg·1.4 %; longStop / shortStop ratchet against their previous value; dir starts at 1
  OTT  = MAvg > MT ? MT·(200 + 1.4)/200 : MT·(200 − 1.4)/200
  buy_support  = crossover(MAvg, OTT[2])    sell_support = crossunder(MAvg, OTT[2])
  buy_turn     = crossover(OTT[2], OTT[3])  (the "OTT Color Change" BUY)
crossover(a, b) = a > b and a[1] <= b[1]. Everything uses bars <= t of the same chain only.
usage: backend/.venv/bin/python research_out/ott_v1/features.py"""
import os, time
import numpy as np, pandas as pd
from numba import njit

H = os.path.dirname(os.path.abspath(__file__))
FRAMES = {"stitched": "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet",
          "lake": "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"}
LENGTH, PERCENT = 7, 1.4


@njit(cache=False)
def ott_chain(c, starts, ends, length, percent):
    n = len(c); mav = np.full(n, np.nan); ott = np.full(n, np.nan)
    a = 1.0 / length
    for s in range(len(starts)):
        i0, i1 = starts[s], ends[s]
        w = 0.0; ls_prev = np.nan; ss_prev = np.nan; d = 1
        for i in range(i0, i1):
            x = c[i]
            if not (x == x):                     # NaN close: Pine would carry nz(); keep previous state, emit NaN
                continue
            w = a * x + (1 - a) * w
            fark = w * percent * 0.01
            ls = w - fark; lsp = ls if not (ls_prev == ls_prev) else ls_prev
            if w > lsp:
                ls = max(ls, lsp)
            ss = w + fark; ssp = ss if not (ss_prev == ss_prev) else ss_prev
            if w < ssp:
                ss = min(ss, ssp)
            if d == -1 and w > ssp:
                d = 1
            elif d == 1 and w < lsp:
                d = -1
            mt = ls if d == 1 else ss
            mav[i] = w
            ott[i] = mt * (200 + percent) / 200 if w > mt else mt * (200 - percent) / 200
            ls_prev = ls; ss_prev = ss
    return mav, ott


def build(name, path):
    t0 = time.time()
    B = pd.read_parquet(path, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"], kind="stable").reset_index(drop=True)
    tk = B.ticker.to_numpy(); n = len(B)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    mav, ott = ott_chain(B.close.to_numpy(np.float64), starts.astype(np.int64), ends.astype(np.int64), LENGTH, PERCENT)
    pos = np.arange(n) - np.repeat(starts, ends - starts)

    def lag(x, k):
        o = np.full(n, np.nan); o[k:] = x[:-k]; o[pos < k] = np.nan; return o
    o2, o3, o4, m1 = lag(ott, 2), lag(ott, 3), lag(ott, 4), lag(mav, 1)
    with np.errstate(invalid="ignore"):
        buy_s = (mav > o2) & (m1 <= o3)
        sell_s = (mav < o2) & (m1 >= o3)
        buy_t = (o2 > o3) & (o3 <= o4)
    out = pd.DataFrame({"ticker": tk, "d": B.d.astype(str), "bar_no": pos.astype(np.int32), "mavg": mav.astype(np.float32),
                        "ott2": o2.astype(np.float32), "buy_support": buy_s, "sell_support": sell_s, "buy_turn": buy_t})
    out.to_parquet(f"{H}/data/ott_{name}.parquet", index=False)
    print(name, "rows", n, "chains", len(starts), "buy_support", int(buy_s.sum()), "sell_support", int(sell_s.sum()),
          "buy_turn", int(buy_t.sum()), f"[{time.time() - t0:.0f}s]", flush=True)
    return B, out


def spot_check(B, out):
    """plain-python re-implementation on 3 random chains must match the numba port (WWMA and OTT[2], last 50 bars)."""
    rng = np.random.default_rng(7)
    for t in rng.choice(out.ticker.unique(), 3, replace=False):
        c = B.close[B.ticker == t].to_numpy(float); w = 0.0; lsp = ssp = None; d = 1; W, O = [], []
        for x in c:
            w = x / LENGTH + (1 - 1 / LENGTH) * w; f = w * PERCENT / 100
            ls = w - f; p = ls if lsp is None else lsp; ls = max(ls, p) if w > p else ls
            ss = w + f; q = ss if ssp is None else ssp; ss = min(ss, q) if w < q else ss
            d = 1 if (d == -1 and w > q) else (-1 if (d == 1 and w < p) else d)
            mt = ls if d == 1 else ss; O.append(mt * (200 + PERCENT) / 200 if w > mt else mt * (200 - PERCENT) / 200)
            W.append(w); lsp, ssp = ls, ss
        m = out[out.ticker == t]; W = np.array(W); O = np.array(O)
        if len(c) < 60:
            continue
        assert np.allclose(m.mavg.to_numpy(float)[-50:], W[-50:], rtol=1e-5), t
        assert np.allclose(m.ott2.to_numpy(float)[-50:], O[-52:-2], rtol=1e-5), t
        print("spot", t, "WWMA + OTT[2] match", flush=True)


if __name__ == "__main__":
    for name, path in FRAMES.items():
        B, out = build(name, path)
        spot_check(B, out)
        del B, out
