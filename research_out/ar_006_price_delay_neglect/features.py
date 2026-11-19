"""AR_006_PRICE_DELAY_NEGLECT — features (NO outcomes are read). Hou & Moskowitz (2005) price-delay D1 on the close of d.
Per ticker chain daily log return lr = ln(close_t/close_t−1); |lr| > 0.69 (split seam / bad print) set NULL.
Market m_t = same-day equal-weight mean simple return over the LIQUID cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M,
valid return; ≥ 200 names that day, else NULL); lm = ln(1+m). "Weekly" returns = rolling 5-trading-day sums ending at a
bar (all 5 valid). On day t the 52 non-overlapping blocks end at t, t−5, …, t−255. Regress the stock's 52 block returns on
an intercept + the market block return of the same block (restricted) and + the market block returns lagged 1..4 blocks
(unrestricted). D1 = 1 − R²_restricted / R²_unrestricted (share of explained variance that needs LAGGED market news).
Only names liquid on d with all 52 blocks valid; daily deciles within that cross-section (≥ 200 names, ties by sym).
H1_DELAY_TOP = decile 10 → booster (neglect premium); H2_DELAY_BOTTOM = decile 1 → veto (fast, well-known names).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d, close / lag(close) over w - 1 as r0
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table b2 as
select ticker, sym, d,
       case when r0 > -1 and abs(ln(1 + r0)) <= 0.69 then r0 end as r,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq
from b""")
mk = con.execute("""select d, avg(r) as m from b2 where liq and r is not null group by d having count(*) >= 200""").df()
days = con.execute("select distinct d from b2 order by d").df()["d"]
B = con.execute("select ticker, sym, d, r, liq from b2").df()
T = len(days); di = pd.Series(np.arange(T), index=pd.to_datetime(days.values))
tk = pd.Index(sorted(B["ticker"].unique())); N = len(tk)
ti = di.reindex(pd.to_datetime(B["d"].values)).values; ci = tk.get_indexer(B["ticker"])
LR = np.full((T, N), np.nan, dtype=np.float32); LR[ti, ci] = np.log1p(B["r"].astype(float).values)
LIQ = np.zeros((T, N), dtype=bool); LIQ[ti, ci] = B["liq"].fillna(False).values.astype(bool)
SYM = {}  # (t, col) -> sym, filled lazily for liquid rows only
M = np.full(T, np.nan); M[di.reindex(pd.to_datetime(mk["d"].values)).values] = np.log1p(mk["m"].values)

def roll5(x):  # trailing 5-bar sum, NaN unless all 5 valid
    v = np.where(np.isnan(x), 0.0, x).astype(np.float64); n = (~np.isnan(x)).astype(np.int32)
    cv = np.cumsum(v, axis=0); cn = np.cumsum(n, axis=0)
    out = np.full(x.shape, np.nan)
    out[4:] = cv[4:] - np.concatenate([np.zeros((1,) + x.shape[1:]), cv[:-5]])
    cnt = np.full(x.shape, 0); cnt[4:] = cn[4:] - np.concatenate([np.zeros((1,) + x.shape[1:], dtype=np.int64), cn[:-5]])
    out[cnt < 5] = np.nan; return out

R5 = roll5(LR); M5 = roll5(M)
del LR
symmap = B.assign(t=ti, c=ci)[["t", "c", "sym", "liq"]]
symmap = symmap[symmap["liq"].fillna(False)]
symlook = pd.Series(symmap["sym"].values, index=symmap["t"].values * N + symmap["c"].values)
rows = []
for t in range(4 + 5 * 51 + 20, T):
    idx = t - 5 * np.arange(51, -1, -1)
    X = np.column_stack([np.ones(52)] + [M5[idx - 5 * j] for j in range(5)])
    if np.isnan(X).any(): continue
    cols = np.where(LIQ[t])[0]
    if len(cols) < 200: continue
    Y = R5[np.ix_(idx, cols)]
    ok = ~np.isnan(Y).any(axis=0)
    if ok.sum() < 200: continue
    Y = Y[:, ok]; cols = cols[ok]
    Q, _ = np.linalg.qr(X)
    P = Q.T @ Y  # 6 × n
    sst = ((Y - Y.mean(axis=0)) ** 2).sum(axis=0)
    r2r = P[1] ** 2 / sst; r2u = (P[1:] ** 2).sum(axis=0) / sst
    with np.errstate(divide="ignore", invalid="ignore"):
        D = 1 - r2r / r2u
    good = np.isfinite(D) & (sst > 0)
    if good.sum() < 200: continue
    rows.append(pd.DataFrame({"sym": symlook.loc[t * N + cols[good]].values, "d": days.iloc[t], "dly": D[good]}))
F = pd.concat(rows, ignore_index=True)
con.register("F", F)
con.execute(f"""
copy (
  with r as (select sym, d, ntile(10) over (partition by d order by dly, sym) as dec, count(*) over (partition by d) as nd from F)
  select sym, cast(cast(d as date) as varchar) as d, case when dec = 10 then 'H1_DELAY_TOP' else 'H2_DELAY_BOTTOM' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d), count(distinct d) from '{a.out}' group by 1").fetchall())
