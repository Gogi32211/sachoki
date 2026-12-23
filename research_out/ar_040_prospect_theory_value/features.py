"""AR_040_PROSPECT_THEORY_VALUE — features (NO outcomes). Barberis, Mukherjee & Wang (2016) prospect-theory value TK.
Monthly return of a stitched chain = last close of calendar month m / last close of month m-1 (consecutive months only) − 1;
market = equal-weighted mean of the month's returns over chains liquid on their last bar of month m-1 (close ≥ 8,
close × avg_vol_20d ≥ 3 M, ≥ 200 names). Excess x = r − market. For a day d of month M only the 36 COMPLETED months
M-36 .. M-1 are used (all 36 required; any |ln(1+r)| > 1.1 in the window = split seam / bad print → skipped).
Sort the 36 x's ascending (m losses, n gains), equal probability 1/36:
  TK = Σ_losses v(x_i)·[w-(i/36) − w-((i-1)/36)] + Σ_gains v(x_i)·[w+((36-i+1)/36) − w+((36-i)/36)], i = 1..36 ascending
  v(x) = x^0.88 (gain), −2.25·(−x)^0.88 (loss); w±(p) = p^g / (p^g + (1−p)^g)^(1/g), g+ = 0.61, g- = 0.69.
Day's LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 500 names).
SEALED SORT (MODE = r36): day quintiles of the 36-month log return R36, then TK deciles WITHIN each quintile, ties by sym.
H1_TK_HIGH = top decile (attractive history → over-priced) → veto; H2_TK_LOW = bottom decile → booster.
The other --mode values were used only for the pre-seal counts-only overlap check.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, numpy as np, pandas as pd
MODE = "r36"
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
ap.add_argument("--mode", default=MODE)
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
N = 36
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.execute(f"""create temp table b as select ticker, sym, cast(d as date) d, close,
  (close >= 8 and close * avg_vol_20d >= 3e6) as liq, year(cast(d as date)) * 12 + month(cast(d as date)) - 1 as ym
  from '{STITCHED}' where d <= '{a.until}' and close > 0""")
m = con.execute("""select ticker, ym, arg_max(close, (d, sym)) as c, arg_max(coalesce(liq, false), (d, sym)) as liq
  from b group by 1, 2 order by 1, 2""").df()
g = m.groupby("ticker", sort=False)
cons = g.ym.shift(1) == m.ym - 1
m["r"] = np.where(cons, m.c / g.c.shift(1) - 1, np.nan)
m["liq1"] = (g.liq.shift(1) == True) & cons
ok = m.r.notna() & (np.log1p(m.r).abs() <= 1.1)
mk = m[ok & m.liq1].sort_values(["ym", "ticker"]).groupby("ym").r.agg(["mean", "size"])
m["x"] = np.round(np.where(ok, m.r - m.ym.map(mk["mean"].where(mk["size"] >= 200)), np.nan), 10)
m["lr"] = np.where(ok, np.log1p(m.r), np.nan)
bad = np.concatenate([[0], np.cumsum(m.x.isna().to_numpy())])
code = pd.factorize(m.ticker)[0]; ym = m.ym.to_numpy()
i = np.arange(N - 1, len(m)); j = i - N + 1
i = i[(code[i] == code[j]) & (ym[i] - ym[j] == N - 1) & (bad[i + 1] - bad[j] == 0)]
ix = i[:, None] + np.arange(-N + 1, 1)
X = np.sort(m.x.to_numpy()[ix], axis=1); LR = m.lr.to_numpy()[ix]
w = lambda p, q: p ** q / (p ** q + (1 - p) ** q) ** (1 / q)
k = np.arange(1, N + 1)
wl = w(k / N, 0.69) - w((k - 1) / N, 0.69); wg = w((N - k + 1) / N, 0.61) - w((N - k) / N, 0.61)
ax = np.abs(X) ** 0.88
tk = np.where(X < 0, -2.25 * ax * wl, ax * wg).sum(1)
f = pd.DataFrame({"ticker": m.ticker.to_numpy()[i], "ym": ym[i] + 1, "tk": np.round(tk, 10),
                  "r36": np.round(LR.sum(1), 10), "sd": np.round(X.std(1), 10)})
con.register("f", f)
con.execute("""create temp table q as select b.sym, b.d, f.tk, f.r36, f.sd, count(*) over (partition by b.d) nd,
  ntile(5) over (partition by b.d order by f.r36, b.sym, b.ticker) as qr from b join f using (ticker, ym) where b.liq""")
con.execute("""create temp table q2 as select *, ntile(5) over (partition by d, qr order by sd, sym, tk) as qs from q where nd >= 500""")
part = {"raw": "d", "r36": "d, qr", "r36sd": "d, qr, qs"}[a.mode]
con.execute(f"""copy (with z as (select *, ntile(10) over (partition by {part} order by tk, sym, r36) as dec from q2)
  select distinct sym, cast(d as varchar) as d, case when dec = 10 then 'H1_TK_HIGH' else 'H2_TK_LOW' end as arm
  from z where dec in (1, 10) order by 2, 1, 3) to '{a.out}' (format parquet)""")
print(a.mode, "events", con.execute(f"select arm, count(*), count(distinct d), min(d), max(d) from '{a.out}' group by 1 order by 1").fetchall())
print("corr tk~r36, sd", con.execute("select corr(tk, r36), corr(tk, sd) from q2").fetchall())
