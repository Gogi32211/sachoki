"""SPEC_V15 source check: 1m-derived O/M/C vs the app's 15m DB on 2022-26 cohort rows of 300 random tickers."""
import duckdb, numpy as np, pandas as pd, json
B = "/Users/sachoki/Documents/ChatGPT/Goga/hourly_daily_common_link"
coh = pd.read_parquet(f"{B}/test2.parquet", columns=["ticker", "ts"])
v = pd.read_parquet("v15_daily.parquet"); v = v[v.ts >= "2022-01-01"]
T = list(np.random.default_rng(11).choice(sorted(coh.ticker.unique()), 300, replace=False)); q = ",".join("'" + t + "'" for t in T)
c = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_15m.duckdb", read_only=True)
a = c.execute(f"""WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars WHERE volume > 0 AND ticker IN ({q}) AND date >= '2022-01-01'),
  g AS (SELECT ticker, d, min(t) tf, max(t) tl, count(*) n, sum(v) sv, arg_min(v, t) vf, arg_max(v, t) vl FROM b GROUP BY 1, 2 HAVING count(*) >= 3),
  mm AS (SELECT b.ticker, b.d, max(b.v) mx FROM b JOIN g USING (ticker, d) WHERE b.t > g.tf AND b.t < g.tl GROUP BY 1, 2)
  SELECT g.ticker, g.d::TIMESTAMP ts, vf / nullif((sv - vf - vl) / (n - 2), 0) o_app, vl / nullif((sv - vf - vl) / (n - 2), 0) c_app,
         mx / nullif((sv - vf - vl) / (n - 2), 0) m_app FROM g LEFT JOIN mm USING (ticker, d)""").fetchdf()
x = coh[coh.ticker.isin(T)].merge(a, on=["ticker", "ts"], how="left").merge(v, on=["ticker", "ts"], how="left")
both = x.o_app.notna() & x.o.notna()
res = {"rows": len(x), "app_available": float(x.o_app.notna().mean()), "m1_available": float(x.o.notna().mean()), "both": int(both.sum())}
for k in "omc":
    d = (np.round(x.loc[both, k] * 10) / 10 - np.round(x.loc[both, k + "_app"] * 10) / 10).abs()
    res[f"{k}_within_0.1"] = float((d <= 0.1 + 1e-9).mean()); res[f"{k}_spearman"] = float(x.loc[both, [k, k + "_app"]].corr("spearman").iloc[0, 1])
print(json.dumps(res, indent=1)); json.dump(res, open("v15_source_check.json", "w"), indent=1)
