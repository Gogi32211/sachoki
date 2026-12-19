"""POST-HOC descriptive (user 2026-12-19): TZZT with close(t) <= close(t-3), every exact 4-code sequence ranked by win rate
(Book-exit R2 > 0 from the next open), even tiny n. Not a test. Also the same-day x vs other T (H1 unit) for reference."""
import sys, os, time
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd
from tzzt_frame import build
X = build(); bk, n, D, TZ, M, tk = X["bk"], X["n"], X["D"], X["TZ"], X["M"], X["tk"]
R2 = bk.R2; fin = np.isfinite(R2)
ev = np.flatnonzero(M["noreclaim"] & fin); ct = np.flatnonzero(M["otherT"] & fin)
E = pd.DataFrame({"d": D[ev], "tk": tk[ev], "seq": [f"{a} {b} {c} {d}" for a, b, c, d in zip(TZ[ev - 3], TZ[ev - 2], TZ[ev - 1], TZ[ev])], "r": R2[ev]})
E.to_parquet(f"{H}/data/posthoc_noreclaim_events.parquet", index=False)
w = lambda d: np.where(d <= "2012-12-31", "04-12", np.where(d <= "2021-12-31", "13-21", "22-26"))
E["win"] = w(E.d.to_numpy()); E["up"] = E.r > 0
base = pd.DataFrame({"win": w(D[ct]), "up": R2[ct] > 0}).groupby("win").up.mean() * 100
print("base win% other T (liquid-500):", base.round(1).to_dict(), "| TZZT no-reclaim:", (E.groupby("win").up.mean() * 100).round(1).to_dict())
g = E.groupby("seq").agg(n=("up", "size"), win=("up", "mean"), mean=("r", "mean"), med=("r", "median"), tickers=("tk", "nunique"), days=("d", "nunique"))
for k in ("04-12", "13-21", "22-26"):
    s = E[E.win == k].groupby("seq").up.agg(["size", "mean"]); g[f"n_{k}"] = s["size"]; g[f"w_{k}"] = s["mean"] * 100
g["win"] *= 100
z = 1.96; p = g.win / 100; nn = g.n
g["wilson_lo"] = 100 * (p + z * z / (2 * nn) - z * np.sqrt(p * (1 - p) / nn + z * z / (4 * nn * nn))) / (1 + z * z / nn)
g = g.fillna({c: 0 for c in g.columns if c.startswith("n_")})
g.round(1).to_csv(f"{H}/POSTHOC_WINRATE_noreclaim.csv")
print("sequences:", len(g), "with n>=10:", int((g.n >= 10).sum()), "n>=30:", int((g.n >= 30).sum()))
cols = ["n", "tickers", "win", "wilson_lo", "mean", "med", "n_04-12", "w_04-12", "n_13-21", "w_13-21", "n_22-26", "w_22-26"]
with pd.option_context("display.width", 250, "display.max_rows", 200):
    for lo, hi in ((10, 29), (30, 99), (100, 10 ** 9)):
        t = g[(g.n >= lo) & (g.n <= hi)].sort_values("win", ascending=False)
        print(f"\n== n {lo}-{hi}: {len(t)} seqs, top 15 by win%"); print(t[cols].head(15).round(1).to_string())
