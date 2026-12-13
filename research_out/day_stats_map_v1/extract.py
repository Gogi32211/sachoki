"""DAY_STATS_MAP_V1 — extraction (user-approved 2026-12-13 "ki, daiwye"; inspired by the Futures Trader 71 "market stats report").
One pass over the 1m archive (/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/{A ≤2021, B ≥2022, C delisted}/<series>/<year>.parquet,
UTC ms, all sessions, split-adjusted) for every series that is on a liquid-500 day (Book21 PIT top 500 of ok rows by close × avg_vol_20d)
in that year. Per (series, ET day): premarket 04:00-09:30, post 16:00-20:00, RTH 09:30-16:00 open/high/low/close, IB (09:30-10:30),
OR15 / OR30, high/low by noon, minute of the day high / low, prior RTH day high/low/close and prior post-market range (lag inside the
year batch), and the FIRST minute (RTH) each level is touched: premarket high/low, overnight high/low (= max/min of prior post + today's
premarket), prior-day high/low/close, IB high/low (after 10:30), OR30 high/low (after 10:00). No outcome of any trade is computed here.
→ data/days_<year>.parquet
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/day_stats_map_v1/extract.py [year ...]"""
import os, sys, time, glob
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
os.makedirs(f"{H}/data", exist_ok=True)
YEARS = [int(y) for y in sys.argv[1:]] or list(range(2004, 2027))

bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
dv = bk.c * B.avg_vol_20d.to_numpy(float)
D = bk.D.astype(str)
rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
L5 = bk.ok & (rk <= 500)
ser = B.series.astype(str).to_numpy(); sym = B.sym.astype(str).to_numpy()
L = pd.DataFrame({"series": ser[L5], "sym": sym[L5], "d": D[L5]}); L["year"] = L.d.str[:4].astype(int)
log("liquid-500 rows", len(L), "series", L.series.nunique())

SQL = """
WITH b AS (
  SELECT regexp_extract(filename, '/([^/]+)/[0-9]{4}\\.parquet$', 1) AS key, t, o, h, l, c, v,
         timezone('America/New_York', to_timestamp(t / 1000)) AS ts
  FROM read_parquet(?, filename = true)
), m AS (SELECT key, CAST(ts AS DATE) d, hour(ts) * 60 + minute(ts) mi, t, o, h, l, c, v FROM b),
day AS (
  SELECT key, d,
    max(h) FILTER (WHERE mi >= 240 AND mi < 570) pm_h, min(l) FILTER (WHERE mi >= 240 AND mi < 570) pm_l, sum(v) FILTER (WHERE mi >= 240 AND mi < 570) pm_v,
    count(*) FILTER (WHERE mi >= 240 AND mi < 570) pm_n,
    max(h) FILTER (WHERE mi >= 960 AND mi < 1200) po_h, min(l) FILTER (WHERE mi >= 960 AND mi < 1200) po_l,
    arg_min(o, t) FILTER (WHERE mi >= 570 AND mi < 960) op, arg_max(c, t) FILTER (WHERE mi >= 570 AND mi < 960) cl,
    max(h) FILTER (WHERE mi >= 570 AND mi < 960) hi, min(l) FILTER (WHERE mi >= 570 AND mi < 960) lo, sum(v) FILTER (WHERE mi >= 570 AND mi < 960) rv,
    count(*) FILTER (WHERE mi >= 570 AND mi < 960) n_rth,
    max(h) FILTER (WHERE mi >= 570 AND mi < 630) ib_h, min(l) FILTER (WHERE mi >= 570 AND mi < 630) ib_l,
    max(h) FILTER (WHERE mi >= 570 AND mi < 585) or15_h, min(l) FILTER (WHERE mi >= 570 AND mi < 585) or15_l,
    max(h) FILTER (WHERE mi >= 570 AND mi < 600) or30_h, min(l) FILTER (WHERE mi >= 570 AND mi < 600) or30_l,
    max(h) FILTER (WHERE mi >= 570 AND mi < 720) noon_h, min(l) FILTER (WHERE mi >= 570 AND mi < 720) noon_l,
    arg_max(c, t) FILTER (WHERE mi >= 570 AND mi < 630) c1030, arg_max(c, t) FILTER (WHERE mi >= 570 AND mi < 720) c1200,
    arg_max(mi, h) FILTER (WHERE mi >= 570 AND mi < 960) m_hi, arg_min(mi, l) FILTER (WHERE mi >= 570 AND mi < 960) m_lo,
    max(h) FILTER (WHERE mi >= 630 AND mi < 960) p_hi, min(l) FILTER (WHERE mi >= 630 AND mi < 960) p_lo,
    max(h) FILTER (WHERE mi >= 600 AND mi < 960) q_hi, min(l) FILTER (WHERE mi >= 600 AND mi < 960) q_lo
  FROM m GROUP BY 1, 2
), dd AS (
  SELECT *, lag(hi) OVER w pdh, lag(lo) OVER w pdl, lag(cl) OVER w pdc, lag(po_h) OVER w ppo_h, lag(po_l) OVER w ppo_l, lag(d) OVER w pd
  FROM day WHERE n_rth > 0 WINDOW w AS (PARTITION BY key ORDER BY d)
), lv AS (
  SELECT *, greatest(coalesce(pm_h, -1e18), coalesce(ppo_h, -1e18)) on_h, least(coalesce(pm_l, 1e18), coalesce(ppo_l, 1e18)) on_l FROM dd
), tt AS (
  SELECT m.key, m.d,
    min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND h >= lv.pm_h) t_pmh, min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND l <= lv.pm_l) t_pml,
    min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND h >= lv.on_h) t_onh, min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND l <= lv.on_l) t_onl,
    min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND h >= lv.pdh) t_pdh, min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND l <= lv.pdl) t_pdl,
    min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND h >= lv.pdc) t_pdc_up, min(mi) FILTER (WHERE mi >= 570 AND mi < 960 AND l <= lv.pdc) t_pdc_dn,
    min(mi) FILTER (WHERE mi >= 630 AND mi < 960 AND h > lv.ib_h) t_ibh, min(mi) FILTER (WHERE mi >= 630 AND mi < 960 AND l < lv.ib_l) t_ibl,
    min(mi) FILTER (WHERE mi >= 600 AND mi < 960 AND h > lv.or30_h) t_orh, min(mi) FILTER (WHERE mi >= 600 AND mi < 960 AND l < lv.or30_l) t_orl
  FROM m JOIN lv ON m.key = lv.key AND m.d = lv.d GROUP BY 1, 2
)
SELECT lv.*, tt.* EXCLUDE (key, d) FROM lv JOIN tt ON lv.key = tt.key AND lv.d = tt.d
"""

con = duckdb.connect(); con.execute("SET TimeZone='UTC'"); con.execute("SET threads=6"); con.execute("SET memory_limit='6GB'")
for yr in YEARS:
    out = f"{H}/data/days_{yr}.parquet"
    if os.path.exists(out):
        log(yr, "exists — skipped"); continue
    Y = L[L.year == yr]
    want = sorted(set(Y.series) | set(Y.sym))
    files = []
    for k in want:
        for store in (("A",) if yr <= 2021 else ("B", "C")):
            p = f"{M1}/{store}/{k}/{yr}.parquet"
            if os.path.exists(p):
                files.append(p); break
    if not files:
        log(yr, "no files"); continue
    keys = {os.path.basename(os.path.dirname(p)) for p in files}
    cov = float(Y.series.isin(keys).mean() if len(Y) else 0)
    df = con.execute(SQL, [files]).df()
    df["d"] = df.d.astype(str)
    df.to_parquet(out, index=False)
    log(yr, "files", len(files), "series coverage of liquid-500 rows %", round(100 * cov, 1), "days", len(df))
L.to_parquet(f"{H}/data/liquid500.parquet", index=False)
log("done")
