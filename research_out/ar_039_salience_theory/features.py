"""AR_039_SALIENCE_THEORY — features (NO outcomes). Cosemans & Frehen (2021) salience-theory value ST, daily formation.
Per stitched chain on the close of day d, over the last 21 bars (d included; span ≤ 45 calendar days):
  r_s  = close_s / close_{s-1} − 1
  rm_s = equal-weighted mean r of the day's names that were liquid on their PREVIOUS bar (close ≥ 8, close × avg_vol_20d ≥ 3 M)
  salience  sal_s = |r_s − rm_s| / (|r_s| + |rm_s| + θ), θ = 0.1
  rank k_s = 1 for the most salient day .. 21 (ties: earlier day first); weight ω_s = δ^k_s / mean_s'(δ^k_s'), δ = 0.7
  ST = cov(ω, r) = mean(ω r) − mean(r)     (salience-weighted minus equal-weighted past return)
A window holding any |ln(1+r)| > 0.69 (split seam / bad print) or a missing market return is skipped.
Day's LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 500 names). TRIPLE SORT, to separate the salience
distortion from the return level and from the lottery payoff it is built on (pre-seal, counts only: raw ST top decile held 66 %
of AR_002 MAX_TOP, 45 % after an R21-only sort): day quintiles of the 21-day log return R21, within them quintiles of
MAX21 = max r of the 21 bars, then ST deciles WITHIN each of the 25 cells, ties by sym:
  H1_ST_TOP = top decile (salient upsides → over-priced) → veto; H2_ST_BOTTOM = bottom decile (salient downsides → under-priced) → booster.
Backward windows only.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
ap.add_argument("--diag", default=None)
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
N, THETA, DELTA = 21, 0.1, 0.7
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
b = con.execute(f"""
select ticker, sym, cast(d as date) as d, close / lag(close) over w - 1 as r,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq,
       coalesce(lag(close >= 8 and close * avg_vol_20d >= 3e6) over w, false) as liq1
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d) order by ticker, d, sym""").df()
r = b.r.to_numpy(float)
with np.errstate(all="ignore"): ok = np.isfinite(r) & (r > -1) & (np.abs(np.log1p(np.where(r > -1, r, 0))) <= 0.69)
day, dcode = np.unique(b.d.to_numpy(), return_inverse=True)
u = ok & b.liq1.fillna(False).to_numpy(bool)
s = np.bincount(dcode[u], r[u], len(day)); c = np.bincount(dcode[u], minlength=len(day))
rm = np.round(np.where(c >= 200, s / np.maximum(c, 1), np.nan), 12)[dcode]
ok &= np.isfinite(rm)
with np.errstate(all="ignore"): sal = np.round(np.abs(r - rm) / (np.abs(r) + np.abs(rm) + THETA), 12)
code = pd.factorize(b.ticker)[0]; dn = b.d.to_numpy().astype("datetime64[D]").astype(int)
cs = np.concatenate([[0], np.cumsum(~ok)])
i = np.arange(N - 1, len(b)); j = i - N + 1
good = (code[i] == code[j]) & (cs[i + 1] - cs[j] == 0) & (dn[i] - dn[j] <= 45) & b.liq.fillna(False).to_numpy(bool)[i]
i = i[good]; w = DELTA ** np.arange(1, N + 1); w = w / w.mean()
st = np.empty(len(i)); mx = np.empty(len(i)); r21 = np.empty(len(i))
off = np.arange(-N + 1, 1)
for k in range(0, len(i), 500_000):
    ix = i[k:k + 500_000, None] + off; R = r[ix]
    o = np.argsort(-sal[ix], axis=1, kind="stable")
    st[k:k + 500_000] = (np.take_along_axis(R, o, 1) * w).mean(1) - R.mean(1)
    mx[k:k + 500_000] = R.max(1); r21[k:k + 500_000] = np.log1p(R).sum(1)
x = pd.DataFrame({"sym": b.sym.to_numpy()[i], "d": b.d.to_numpy()[i], "st": np.round(st, 12), "mx": np.round(mx, 12), "r21": np.round(r21, 12)})
con.register("x", x)
con.execute("""create temp table rk as
with q as (select *, count(*) over (partition by d) as nd, ntile(5) over (partition by d order by r21, sym) as qr from x where d >= '2003-11-01'),
m as (select *, ntile(5) over (partition by d, qr order by mx, sym) as qm from q where nd >= 500)
select *, ntile(10) over (partition by d, qr, qm order by st, sym) as dec from m""")
con.execute(f"""copy (
  select distinct sym, cast(cast(d as date) as varchar) as d, case when dec = 10 then 'H1_ST_TOP' else 'H2_ST_BOTTOM' end as arm
  from rk where dec in (1, 10) order by 2, 1, 3) to '{a.out}' (format parquet)""")
if a.diag: con.execute(f"copy (select sym, cast(cast(d as date) as varchar) d, st, mx, r21, dec from rk) to '{a.diag}' (format parquet)")
print("events", con.execute(f"select arm, count(*), count(distinct d), min(d), max(d) from '{a.out}' group by 1").fetchall())
