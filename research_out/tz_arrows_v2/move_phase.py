"""Descriptive: are T2G arrows at the START or the END of a move? T2G bars 2013-26, arrow ↑ / ↓ / none (live rules)."""
import sys, numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
import tz_arrows
from analytics import paths
from analytics.engine import Store
CODE = sys.argv[1] if len(sys.argv) > 1 else "T2G"
tz_arrows.RULES = {"codes": {CODE: tz_arrows.RULES["codes"][CODE]}}
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); yr = st.year[day]
A = tz_arrows.compute(st, paths, "2013-01-01")
ev = A.row.to_numpy(np.int64); arrow = A.arrow.to_numpy()
B = pd.read_parquet(paths.BARS, columns=["open", "close"]); o = B.open.to_numpy(float); c = B.close.to_numpy(float); del B
@njit(cache=False)
def feats(ev, o, c, tid):
    n = len(ev); out = np.full((n, 6), np.nan)
    for k in range(n):
        i = ev[k]
        if i < 60 or tid[i - 60] != tid[i] or i + 20 >= len(c) or tid[i + 20] != tid[i] or o[i + 1] <= 0: continue
        lo = c[i - 60:i + 1].min(); hi = c[i - 60:i + 1].max()
        out[k, 0] = (c[i] / c[i - 20] - 1) * 100                        # rise over the 20 bars before
        out[k, 1] = (c[i] - lo) / (hi - lo) * 100 if hi > lo else np.nan  # place in the 60-bar range (0 low · 100 high)
        mx = -1.0; at = 0
        for j in range(1, 21):
            if c[i + j] > mx: mx = c[i + j]; at = j
        out[k, 2] = (mx / o[i + 1] - 1) * 100                           # best gain inside the next 20 bars
        out[k, 3] = at                                                  # day of that peak (1-20)
        out[k, 4] = (c[i + 20] / o[i + 1] - 1) * 100                    # 20-day result
        mn = c[i + 1:i + 21].min(); out[k, 5] = (mn / o[i + 1] - 1) * 100  # worst dip inside the next 20 bars
    return out
F = feats(ev, o, c, tid); ok = np.isfinite(F).all(1)
df = pd.DataFrame(F[ok], columns=["pre20", "pos60", "best20", "peak_day", "r20", "worst20"])
df["arrow"] = np.where(arrow[ok] == "", "none", arrow[ok]); df["era"] = np.where(yr[ev[ok]] <= 2021, "2013-21", "2022-26")
df["top_soon"] = (df.peak_day <= 3) & (df.r20 < 0)                         # move ended right away
df["run_on"] = (df.peak_day >= 15) & (df.best20 >= 5)                       # still rising at the end of the window
df["near_high"] = df.pos60 >= 80
g = df.groupby(["era", "arrow"]).agg(n=("r20", "size"), pre20_med=("pre20", "median"), pos60_med=("pos60", "median"),
      near_high=("near_high", "mean"), top_soon=("top_soon", "mean"), run_on=("run_on", "mean"),
      r20_med=("r20", "median"), r20_mean=("r20", "mean"), win=("r20", lambda s: (s > 0).mean()), best_med=("best20", "median"), worst_med=("worst20", "median"))
for k in ("near_high", "top_soon", "run_on", "win"): g[k] = (g[k] * 100).round(1)
print(CODE); print(g.round(2).to_string())
# arrow bars by where they sit: pos60 buckets, 20-day median result, arrow vs none
df["zone"] = pd.cut(df.pos60, [-1, 33, 66, 80, 101], labels=["low 0-33", "mid 33-66", "upper 66-80", "top 80-100"])
z = df.groupby(["arrow", "zone"], observed=True).agg(n=("r20", "size"), r20_med=("r20", "median"), r20_mean=("r20", "mean"), top_soon=("top_soon", "mean"), run_on=("run_on", "mean"))
z["share"] = (z.n / z.groupby(level=0).n.transform("sum") * 100).round(1); z[["top_soon", "run_on"]] = (z[["top_soon", "run_on"]] * 100).round(1)
print(z.round(2).to_string())
