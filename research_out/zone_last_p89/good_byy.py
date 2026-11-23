"""'Good BYY' composite (user 2026-11-23 "Ultra-shi 'kargi BYY' filtri daamate"), DESCRIPTIVE check on 2004-26 eligible BYY:
GOOD = BYY AND (price_lt_20 OR psar_bear) AND (ad_fresh OR sig_p3 OR wt_lps) AND NOT (🏛 phase E OR 🏛 BC on the bar)
       AND NOT (sig_buy/buy_here OR um_2809 OR d_absorb_bull). Assembled from byy_best.py (same data) → in-sample, not a validation."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
import numpy as np, pandas as pd, duckdb
B = pd.read_parquet(f"{H}/data/byy_events.parquet"); B["ev"] = np.arange(len(B))
FL = ["price_lt_20", "psar_bear", "ad_fresh", "sig_p3", "wt_lps", "sig_buy", "buy_here", "um_2809", "d_absorb_bull"]
con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
K = B[["sym", "d", "ev"]].copy(); K["sym"] = K.sym.astype(str); con.register("K", K)
sel = ", ".join(f'coalesce(b."{f}",0) "{f}"' for f in FL)
q = lambda db, cond: f"""SELECT K.ev, {sel} FROM K JOIN {db}.bars b ON b.ticker = K.sym AND b.date = CAST(K.d AS DATE)
                          WHERE {cond} QUALIFY row_number() OVER (PARTITION BY K.ev ORDER BY b.universe) = 1"""
X = pd.concat([con.execute(q("h", "b.universe='hist' AND b.date <= '2021-12-31'")).df(), con.execute(q("p", "b.universe <> 'index' AND b.date >= '2022-01-01'")).df()]).drop_duplicates("ev").set_index("ev")
B = B.join(X, on="ev"); cov = B.price_lt_20.notna()
f = lambda c: B[c].fillna(0) > 0
tr_bad = (B.tr_phase == "E") | B.tr_ev.str.split().apply(lambda s: "BC" in s)
B["GOOD"] = cov & (f("price_lt_20") | f("psar_bear")) & (f("ad_fresh") | f("sig_p3") | f("wt_lps")) & ~tr_bad & ~(f("sig_buy") | f("buy_here") | f("um_2809") | f("d_absorb_bull"))
B["win"] = np.where(B.d <= "2012-12-31", "2004-12", np.where(B.d <= "2021-12-31", "2013-21", "2022-26"))
B["yr"] = B.d.str[:4]; B["res"] = B.M - B.groupby(["yr", "band"]).M.transform("mean")
C = B[cov]
t = C.groupby(["win", "GOOD"]).agg(n=("M", "size"), M=("M", "mean"), M_med=("M", "median"), R60=("R60", "mean"), R60_med=("R60", "median"),
                                   hit=("R60", lambda s: (s > 0).mean() * 100), up=("exit_side", lambda s: (s == 1).mean() * 100), res=("res", "mean")).round(2)
print(t.to_string())
yr = C.groupby(["yr", "GOOD"]).res.mean().unstack(); d = (yr[True] - yr[False]).dropna()
print("\nyearly Δ (GOOD − other BYY, year×band residual):", d.round(2).to_dict()); print("years +", int((d > 0).sum()), "/", len(d))
B[B.GOOD & (B.d >= "2026-06-01")][["sym", "d", "R60", "M"]].tail(8).to_csv(sys.stdout, index=False)
print("GOOD share of BYY", round(C.GOOD.mean() * 100, 1), "%; per year", round(C.GOOD.sum() / C.yr.nunique()), "fires; tickers", C[C.GOOD].tk.nunique())
