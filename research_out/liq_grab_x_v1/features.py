"""LIQ_GRAB_X_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_x_v1/features.py

Input: research_out/liq_grab_v1/data/events.parquet — sealed LIQ_GRAB_V1 key grabs (kind == 'grab', key) at bar g.
  S       = min low over g-27..g-3 (recomputed on the Book21 frame, same as LIQ_GRAB_V1)
  vratio  = volume[g] / avg_vol_20d[g-1]   (the prior day's 20-day mean, so bar g does not set its own norm)
  1H (2004-2021 only; /Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb, RTH bins ×7, UTC date = ET date):
     scale f = daily close[g] / close of the day's last 1H bar (basis seam guard; |f − 1| > 5 % → excluded as a basis mismatch)
     pierce bar = first 1H bar of day g with low·f < S;  fast = that bar's close·f > S;  first_hour = pierce bar is the 09:30 bin
     no 1H rows / no pierce found → h1_ok False (excluded from H2, coverage reported)
Output data/events.parquet (ticker, sym, d, vratio, h1_ok, fast, first_hour, n1h, f)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); tk = bk.tk
E = pd.read_parquet(f"{RO}/liq_grab_v1/data/events.parquet"); E = E[(E.kind == "grab") & E.key].reset_index(drop=True)
g = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); assert (g >= 0).all()
S = np.array([bk.l[i - 27:i - 2].min() for i in g])
vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float)
E["S"] = S; E["vratio"] = vol[g] / np.where(av[g - 1] > 0, av[g - 1], np.nan); E["close"] = bk.c[g]
assert (bk.l[g] < S).all() and (bk.c[g] > S).all()
log("key grabs", len(E), "vratio quantiles", E.vratio.quantile([.1, .25, .5, .75, .9]).round(2).to_dict())
Q = E[E.d <= "2021-12-31"][["sym", "ticker", "d"]].drop_duplicates()
con = duckdb.connect(); con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb' AS h (READ_ONLY)")
con.register("q", Q)
B = con.execute("""SELECT q.sym, q.ticker, q.d, b.date, b.low, b.close FROM q JOIN h.bars b
                   ON b.ticker = q.sym AND CAST(b.date AS DATE) = CAST(q.d AS DATE) ORDER BY q.sym, q.d, b.date""").fetchdf()
log("1H rows", len(B), "ticker-days", B.groupby(["sym", "d"]).ngroups, "of", len(Q))
Em = E.set_index(["sym", "d"])
out = {}
for (sym, d), grp in B.groupby(["sym", "d"], sort=False):
    if (sym, d) not in Em.index:
        continue
    r = Em.loc[(sym, d)]; r = r.iloc[0] if isinstance(r, pd.DataFrame) else r
    f = r["close"] / grp.close.iloc[-1]
    if not np.isfinite(f) or abs(f - 1) > 0.05:
        out[(sym, d)] = (False, False, False, len(grp), f); continue
    lo = grp.low.to_numpy() * f; cl = grp.close.to_numpy() * f
    pi = np.flatnonzero(lo < r["S"])
    if len(pi) == 0:
        out[(sym, d)] = (False, False, False, len(grp), f); continue
    p = pi[0]; out[(sym, d)] = (True, bool(cl[p] > r["S"]), bool(p == 0), len(grp), f)
k = list(zip(E.sym, E.d))
E["h1_ok"] = [out.get(x, (False,))[0] for x in k]; E["fast"] = [out.get(x, (0, False))[1] for x in k]
E["first_hour"] = [out.get(x, (0, 0, False))[2] for x in k]; E["n1h"] = [out.get(x, (0, 0, 0, 0))[3] for x in k]
E["f"] = [out.get(x, (0, 0, 0, 0, np.nan))[4] for x in k]
E[["ticker", "sym", "d", "ok", "vratio", "h1_ok", "fast", "first_hour", "n1h", "f"]].to_parquet(f"{H}/data/events.parquet", index=False)
e21 = E[(E.d <= "2021-12-31") & E.ok]
log("eligible 2004-21", len(e21), "h1 coverage", round(e21.h1_ok.mean() * 100, 1), "% · fast share (of covered)",
    round(e21[e21.h1_ok].fast.mean() * 100, 1), "% · first-hour pierce", round(e21[e21.h1_ok].first_hour.mean() * 100, 1), "%")
log("vratio >= 2 share", round((e21.vratio >= 2).mean() * 100, 1), "% · basis-mismatch", int(((e21.f - 1).abs() > 0.05).sum()))
log("done")
