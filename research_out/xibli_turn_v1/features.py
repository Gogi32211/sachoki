"""XIBLI_TURN_V1 — the 🔵 HOLD bar only sets a LEVEL; the entry is a later turn above it. NO outcomes read.
Input: ../xibli_v1/data/events.parquet (kind hold = HOLD bars of Pine 261111_GAP_ACC v2; kind base = ordinary live-base days, the
control levels). For each level bar h (same chain, stitched 1D frame):
  L    = low[h]
  turn = the first bar t in h+1 .. h+20 with close[t] > high[t-1], provided every low in h+1..t >= L × 0.99 (the level held);
         none → no event. Causal: t uses bars <= t only; the entry is the next open (Book21).
Output data/turn.parquet: ticker, d (turn bar), d_level, kind (hold / base), wait (t − h), risk_pct (close[t] / (L × 0.97) − 1, %)."""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
WAIT, BRK = 20, 0.01

if __name__ == "__main__":
    t0 = time.time()
    E = pd.read_parquet(f"{H}/../xibli_v1/data/events.parquet", columns=["ticker", "d", "kind"])
    E = E[E.kind.isin(["hold", "base"])]
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    key = pd.MultiIndex.from_frame(B[["ticker", "d"]])
    r = key.get_indexer(pd.MultiIndex.from_frame(E[["ticker", "d"]])); k = r >= 0
    r, kind = r[k], E.kind.to_numpy()[k]
    h, l, c = (B[x].to_numpy(float) for x in ("high", "low", "close")); tk = B.ticker.to_numpy(); d = B.d.to_numpy(); n = len(c)
    print("levels", pd.Series(kind).value_counts().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
    out = []
    for j in range(len(r)):
        i = r[j]; L = l[i]; floor = L * (1 - BRK)
        for t in range(i + 1, min(i + WAIT, n - 1) + 1):
            if tk[t] != tk[i] or l[t] < floor:
                break
            if c[t] > h[t - 1]:
                out.append((tk[t], d[t], d[i], kind[j], t - i, round((c[t] / (L * 0.97) - 1) * 100, 2)))
                break
        if j % 500000 == 0:
            print(j, len(r), len(out), f"[{time.time()-t0:.0f}s]", flush=True)
    T = pd.DataFrame(out, columns=["ticker", "d", "d_level", "kind", "wait", "risk_pct"])
    T.to_parquet(f"{H}/data/turn.parquet", index=False)
    print("turns", T.kind.value_counts().to_dict(), "unique turn bars", T.drop_duplicates(["ticker", "d", "kind"]).kind.value_counts().to_dict(),
          "wait median", T.groupby("kind").wait.median().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
