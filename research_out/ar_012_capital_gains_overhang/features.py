"""AR_012_CAPITAL_GAINS_OVERHANG — features (no returns after day d are read).
Grinblatt-Han (2005) capital-gains overhang: disposition investors sell winners early and hold losers, so a stock whose
price is far above its investors' (volume-weighted) cost basis trades below value and drifts up; far below → drifts down.
The test is momentum-NEUTRAL: CGO is ranked inside the same-day quintile of 12-1 month return.

Per ticker chain (bars ordered by d), lr_t = ln(close_t/close_{t-1}); |lr| > 0.69 = seam / bad print → the cost-basis
recursion RESETS at that bar (RP = close, age = 0).
  Turnover proxy (no share count before 2010): V_t = clip(C · volume_t / mean(volume, t-250..t-1), 0, 0.5),
     C = 0.008 (fixed constant ≈ 200 % annual turnover for an average-volume day; set before any outcome).
  Reference price (Grinblatt-Han recursion): RP_t = (1 − V_t) · RP_{t-1} + V_t · close_t.
  CGO_t = 1 − RP_{t-1} / close_t                     (RP lagged one bar, as the paper lags it one week)
  m12_t = sum of clean lr over bars t-250..t-21      (12-1 month momentum, ≥ 220 clean returns)
Eligible on d: liquid (close ≥ 8, close × avg_vol_20d ≥ 3 M), ≥ 300 bars since the last reset, 250 prior volumes.
Same-day cross-section (≥ 200 names): q_m = ntile(5) by (m12, sym); inside each (d, q_m) cell dec = ntile(10) by (CGO, sym).
  H1_CGO_HIGH = dec 10 → booster · H2_CGO_LOW = dec 1 → veto
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, numpy as np, pandas as pd
from numba import njit

ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
C, WARM = 0.008, 300

con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
B = con.execute(f"""
select ticker, sym, d, close, volume, avg_vol_20d,
       ln(close / lag(close) over w) as lr,
       avg(volume) over (partition by ticker order by d rows between 250 preceding and 1 preceding) as vbar,
       count(volume) over (partition by ticker order by d rows between 250 preceding and 1 preceding) as nv
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)
order by ticker, d""").df()

tid = pd.factorize(B["ticker"])[0].astype(np.int64)
close = B["close"].to_numpy(np.float64)
vol = B["volume"].fillna(0).to_numpy(np.float64)
vbar = B["vbar"].fillna(0).to_numpy(np.float64)
lr = B["lr"].to_numpy(np.float64)


@njit(cache=False)
def overhang(tid, close, vol, vbar, lr, C):
    n = len(close)
    cgo = np.full(n, np.nan); age = np.zeros(n, np.int64)
    rp = 0.0; ag = 0
    for i in range(n):
        new = i == 0 or tid[i] != tid[i - 1]
        seam = (not new) and (np.isnan(lr[i]) or abs(lr[i]) > 0.69)
        if new or seam:
            rp = close[i]; ag = 0
            age[i] = 0
            continue
        cgo[i] = 1.0 - rp / close[i]          # RP_{t-1}: before today's update
        v = C * vol[i] / vbar[i] if vbar[i] > 0 else 0.0
        if v > 0.5: v = 0.5
        if v < 0.0: v = 0.0
        rp = (1.0 - v) * rp + v * close[i]
        ag += 1
        age[i] = ag
    return cgo, age


cgo, age = overhang(tid, close, vol, vbar, lr, C)
B["cgo"] = cgo; B["age"] = age
B["lrc"] = np.where(np.abs(lr) <= 0.69, lr, np.nan)
B = B[["ticker", "sym", "d", "close", "avg_vol_20d", "nv", "lrc", "cgo", "age"]]
con.register("B", B)
con.execute("""
create temp table f as
select sym, d, cgo, age, nv, (close >= 8 and close * avg_vol_20d >= 3e6) as liq,
       sum(lrc) over w as m12, count(lrc) over w as nm
from B
window w as (partition by ticker order by d rows between 250 preceding and 21 preceding)""")
con.execute(f"""
copy (
  with z as (select sym, d, cgo, m12 from f
             where liq and age >= {WARM} and nv >= 250 and nm >= 220 and cgo is not null and m12 is not null),
       q as (select *, ntile(5) over (partition by d order by m12, sym) as qm,
                    count(*) over (partition by d) as nd from z),
       r as (select *, ntile(10) over (partition by d, qm order by cgo, sym) as dec from q where nd >= 200)
  select sym, cast(d as varchar) as d,
         case when dec = 10 then 'H1_CGO_HIGH' else 'H2_CGO_LOW' end as arm
  from r where dec in (1, 10)
  order by d, sym
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1 order by 1").fetchall())
