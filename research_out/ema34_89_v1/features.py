"""EMA34_89_V1 — causal EMA34 / EMA89 / EMA200 of close per chain ticker on the WHOLE stitched 1D series (pandas ewm,
adjust=False, = TradingView ta.ema recursion after warm-up). NO outcomes read. bar_no = position in the chain (warm-up rule)."""
import time
import numpy as np, pandas as pd
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time()
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
g = B.groupby("ticker", sort=False).close
out = pd.DataFrame({"ticker": B.ticker, "d": B.d.astype(str), "bar_no": B.groupby("ticker", sort=False).cumcount().astype(np.int32)})
for s in (34, 89, 200):
    out[f"e{s}"] = g.transform(lambda x: x.ewm(span=s, adjust=False).mean()).astype(np.float32)
    print("ema", s, f"[{time.time()-t0:.0f}s]", flush=True)
# spot check vs a plain loop on 3 tickers
for tk in out.ticker.drop_duplicates().sample(3, random_state=7):
    c = B.close[B.ticker == tk].to_numpy(float); e = c[0]; a = 2 / 90
    for x in c[1:]:
        e = a * x + (1 - a) * e
    assert abs(e - out.e89[out.ticker == tk].iloc[-1]) / e < 1e-5, tk
out.to_parquet("/Users/sachoki/Desktop/sachoki-desktop/research_out/ema34_89_v1/data/ema.parquet", index=False)
print("rows", len(out), "check ok", f"[{time.time()-t0:.0f}s]", flush=True)
