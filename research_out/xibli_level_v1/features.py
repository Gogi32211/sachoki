"""XIBLI_LEVEL_V1 — does the 🔵 HOLD bar's low become a later support / resistance more than an ordinary base-day low? NO outcomes read.
Levels: ../xibli_v1/data/events.parquet kind hold (HOLD bars, Pine 261111_GAP_ACC v2) and kind base (ordinary live-base days = control).
For a level bar h: L = low[h]. Revisit = the first bar t in h+10 .. h+250 (same chain) that touches the band [L × 0.99, L × 1.01] on a FRESH
approach (bar t−1 did not touch the band):
  side 'sup' (support test)    close[t−1] > L and low[t] <= L × 1.01
  side 'res' (resistance test) close[t−1] < L and high[t] >= L × 0.99
The revisit uses bars <= t only. Output data/revisits.parquet: ticker, d (revisit bar), d_level, kind, side, gap (t − h), L, atr (ATR14 at t−1).
The outcome (did the level hold) is computed only in test.py."""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
G0, G1, BW = 10, 250, 0.01

if __name__ == "__main__":
    t0 = time.time()
    E = pd.read_parquet(f"{H}/../xibli_v1/data/events.parquet", columns=["ticker", "d", "kind"]); E = E[E.kind.isin(["hold", "base"])]
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    key = pd.MultiIndex.from_frame(B[["ticker", "d"]]); r = key.get_indexer(pd.MultiIndex.from_frame(E[["ticker", "d"]])); k = r >= 0
    r, kind = r[k], E.kind.to_numpy()[k]
    h, l, c, atr = (B[x].to_numpy(float) for x in ("high", "low", "close", "atr_14")); tk = B.ticker.to_numpy(); d = B.d.to_numpy(); n = len(c)
    out = []
    for j in range(len(r)):
        i = r[j]; L = l[i]; lo, hi = L * (1 - BW), L * (1 + BW)
        end = min(i + G1, n - 1)
        if tk[end] != tk[i]:
            end = i + np.searchsorted(tk[i:end + 1] != tk[i], True) - 1
        for t in range(i + G0, end + 1):
            if l[t - 1] <= hi and h[t - 1] >= lo:          # previous bar already in the band → not a fresh approach
                continue
            if c[t - 1] > L and l[t] <= hi:
                out.append((tk[t], d[t], d[i], kind[j], "sup", t - i, L, atr[t - 1])); break
            if c[t - 1] < L and h[t] >= lo:
                out.append((tk[t], d[t], d[i], kind[j], "res", t - i, L, atr[t - 1])); break
        if j % 500000 == 0:
            print(j, len(r), len(out), f"[{time.time()-t0:.0f}s]", flush=True)
    R = pd.DataFrame(out, columns=["ticker", "d", "d_level", "kind", "side", "gap", "L", "atr"])
    R.to_parquet(f"{H}/data/revisits.parquet", index=False)
    print("revisits", R.groupby(["kind", "side"]).size().to_dict(), "gap median", R.groupby("kind").gap.median().to_dict(),
          "atr% median", (R.atr / R.L * 100).groupby(R.kind).median().round(2).to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
