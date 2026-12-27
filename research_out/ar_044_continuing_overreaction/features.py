"""AR_044_CONTINUING_OVERREACTION — features (NO outcomes). Byun, Lim & Yun (2016) continuing-overreaction measure CO.
Calendar months of a stitched chain: r_m = last close of m / last close of m-1 − 1 (consecutive months only);
$vol_m = Σ close·volume over the bars of m; SV_m = $vol_m · sign(r_m) (0 when r = 0).
For a day d of month M the formation window is the 12 months M-13 .. M-2 (the paper's one-month gap: month M-1 is skipped),
all 12 required, $vol > 0, any |ln(1+r)| > 1.1 in the window = split seam / bad print → skipped:
  CO = Σ_{j=1..12} (13 − j) · SV_{M-1-j} / mean($vol over the 12 months)        (newest month weight 12, oldest 1)
  MOM = Σ ln(1+r) over the same 12 months.
Day's LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 500 names): day quintiles of MOM (the paper's Table 6A
double sort), then CO deciles WITHIN each quintile, ties by sym.
H1_CO_UP = top decile → booster; H2_CO_DOWN = bottom decile → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
N = 12
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.execute(f"""create temp table b as select ticker, sym, cast(d as date) d, close, volume,
  (close >= 8 and close * avg_vol_20d >= 3e6) as liq, year(cast(d as date)) * 12 + month(cast(d as date)) - 1 as ym
  from '{STITCHED}' where d <= '{a.until}' and close > 0""")
m = con.execute("""select ticker, ym, arg_max(close, (d, sym)) as c,
  cast(sum(cast(round(close * coalesce(volume, 0)) as hugeint)) as double) as dv from b group by 1, 2 order by 1, 2""").df()
g = m.groupby("ticker", sort=False)
m["lr"] = np.where(g.ym.shift(1) == m.ym - 1, np.log(m.c / g.c.shift(1)), np.nan)
bad_m = m.lr.isna() | (m.lr.abs() > 1.1) | ~(m.dv > 0)
bad = np.concatenate([[0], np.cumsum(bad_m.to_numpy())])
code = pd.factorize(m.ticker)[0]; ym = m.ym.to_numpy()
i = np.arange(N - 1, len(m)); j = i - N + 1
i = i[(code[i] == code[j]) & (ym[i] - ym[j] == N - 1) & (bad[i + 1] - bad[j] == 0)]
ix = i[:, None] + np.arange(-N + 1, 1)                       # columns oldest .. newest
DV = m.dv.to_numpy()[ix]; LR = m.lr.to_numpy()[ix]
co = (DV * np.sign(LR) * np.arange(1, N + 1)).sum(1) / DV.mean(1)
f = pd.DataFrame({"ticker": m.ticker.to_numpy()[i], "ym": ym[i] + 2, "co": np.round(co, 8), "mom": np.round(LR.sum(1), 8)})
con.register("f", f)
con.execute("""create temp table q as select b.sym, b.d, f.co, f.mom, count(*) over (partition by b.d) nd,
  ntile(5) over (partition by b.d order by f.mom, b.sym, b.ticker) as qm from b join f using (ticker, ym) where b.liq""")
con.execute(f"""copy (with z as (select *, ntile(10) over (partition by d, qm order by co, sym, mom) as dec from q where nd >= 500)
  select distinct sym, cast(d as varchar) as d, case when dec = 10 then 'H1_CO_UP' else 'H2_CO_DOWN' end as arm
  from z where dec in (1, 10) order by 2, 1, 3) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), min(d), max(d) from '{a.out}' group by 1 order by 1").fetchall())
print("corr co~mom", con.execute("select corr(co, mom) from q where nd >= 500").fetchall(),
      "dup sym-days", con.execute("select count(*) - count(distinct (sym, d)) from q").fetchall())
