"""AR_047_LEFT_TAIL_MOMENTUM — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I074 (Atilgan, Bali, Demirtas & Gunaydin 2020: investors underestimate how persistent a stock's left tail is).
VaR1(d) = 1st percentile (linear interpolation) of the last 250 daily close-to-close returns ending at d; all 250 needed.
sigma(d) = standard deviation of the same 250 returns.
Every day, among Book21-eligible chains (close >= 8, close x avg_vol_20d >= 3 M) with a full window:
  sigma decile of the day, then VaR1 decile inside the sigma decile (ties broken by sym, ticker).
H1_LEFT_TAIL (-1): the most negative VaR1 decile inside its sigma decile = a heavier left tail than equally volatile stocks.
  The raw decile is NOT used: 69 % of it lies in the top sigma decile (= idiosyncratic volatility, I005 rejected).
The percentile sits between the 3rd and 4th worst day, so one or two bad prints cannot create an event.
State arm, every eligible day; dates end 2021-12-31 (the vault years are not needed). All inputs dated <= d.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, multiprocessing as mp, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2021-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
W = 250
con = duckdb.connect(); con.execute("set memory_limit='3GB'; set threads=4")
con.execute(f"""create temp table b as select row_number() over (order by ticker, d) - 1 rid, * from (
  select ticker, sym, cast(d as date) d, close, coalesce(close * avg_vol_20d >= 3e6 and close >= 8, false) ok
  from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0)""")
B = con.execute("""select cast(dense_rank() over (order by ticker) as integer) t, close, ok from b order by rid""").fetchnumpy()
C = np.asarray(B["close"], float); OK = np.asarray(B["ok"], bool); t = np.asarray(B["t"]); del B   # numbers only, no strings
cut = np.flatnonzero(t[1:] != t[:-1]) + 1
SEG = list(zip(np.r_[0, cut], np.r_[cut, len(t)]))
def work(segs):
    out = []
    for s, e in segs:
        if e - s <= W: continue
        r = C[s + 1:e] / C[s:e - 1] - 1                         # r[j] belongs to bar s+1+j
        j = np.flatnonzero(OK[s + 1:e]); j = j[j >= W - 1]
        if not len(j): continue
        win = np.lib.stride_tricks.sliding_window_view(r, W)    # win[i] = r[i .. i+W-1], ends at r index i+W-1
        for q in np.array_split(j, len(j) // 2000 + 1):
            x = win[q - W + 1]
            p = np.partition(x, (2, 3), axis=1)                 # 0.01 * 249 = 2.49 -> between 3rd and 4th worst
            out.append(np.c_[s + 1 + q, p[:, 2] * 0.51 + p[:, 3] * 0.49, x.std(axis=1, ddof=1)])
    return np.concatenate(out) if out else np.empty((0, 3))
with mp.get_context("fork").Pool(4) as pool:
    R = np.concatenate(pool.map(work, [SEG[i::4] for i in range(4)]))
F = pd.DataFrame({"rid": R[:, 0].astype("int64"), "v": R[:, 1], "s": R[:, 2]}); del R
con.register("F0", F)
con.execute("create temp table f as select b.ticker, b.sym, b.d, F0.v, F0.s from F0 join b using (rid) where F0.s > 0")
con.execute("""create temp table q as select *, ntile(10) over (partition by d order by s, sym, ticker) sd from f""")
con.execute("""create temp table g as select *, ntile(10) over (partition by d, sd order by v, sym, ticker) vd from q""")
con.execute(f"""copy (select distinct sym, cast(cast(d as date) as varchar) d, 'H1_LEFT_TAIL' arm from g where vd = 1 order by 2, 1)
  to '{a.out}' (format parquet)""")
print("events", con.execute(f"select count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}'").fetchall())
print("mean VaR1, sigma arm / rest", con.execute("select vd = 1, avg(v), avg(s) from g group by 1 order by 1").fetchall())
print("sigma check: median sigma per sigma decile, arm vs rest", con.execute("select sd, round(median(s) filter (vd = 1), 4), round(median(s) filter (vd > 1), 4) from g group by 1 order by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' group by 1 order by 1").fetchall())
