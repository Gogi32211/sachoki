"""EARN_E123_V1 stage 1 check (no outcomes): bars_hist_2026.parquet vs bars_hist.parquet on <= 2021, and the 2021/2022 seam.
STOP rule (SPEC): <= 2021 OHLC equal on >= 99.5 % of the old rows, else the frame is not used."""
import json, duckdb
H = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"; OUT = "/Users/sachoki/Desktop/sachoki-desktop/research_out/earn_e123_v1/STAGE1_CHECK.json"
con = duckdb.connect(); con.execute("SET memory_limit='8GB'")
q = lambda s: con.execute(s).fetchall()
old, new = f"'{H}/bars_hist.parquet'", f"'{H}/bars_hist_2026.parquet'"
r = {}
r["old_rows"], = q(f"select count(*) from {old}")[0]
r["new_rows_le2021"], = q(f"select count(*) from {new} where d <= '2021-12-31'")[0]
r["new_rows_total"], r["new_tickers"], r["new_sessions"], r["new_last"] = q(f"select count(*), count(distinct ticker), count(distinct d), max(d) from {new}")[0]
r["old_rows_matched_key"], r["old_rows_equal_ohlc"], r["old_rows_equal_ohlc_and_atr"] = q(f"""
  select count(n.ticker), sum(case when o.open=n.open and o.high=n.high and o.low=n.low and o.close=n.close then 1 else 0 end),
         sum(case when o.open=n.open and o.high=n.high and o.low=n.low and o.close=n.close and abs(o.atr_14-n.atr_14) < 1e-9 * greatest(1, o.atr_14) then 1 else 0 end)
  from {old} o left join {new} n on o.ticker = n.ticker and o.d = n.d""")[0]
r["share_equal_ohlc"] = round(r["old_rows_equal_ohlc"] / r["old_rows"], 5)
r["share_equal_ohlc_atr"] = round(r["old_rows_equal_ohlc_and_atr"] / r["old_rows"], 5)
# seam: close-to-close |return| > 40 % on the first 2022 session vs a normal session, among series alive on both sides
seam = q(f"""with x as (select ticker, d, close, lag(close) over (partition by ticker order by d) pc, lag(d) over (partition by ticker order by d) pd from {new})
  select d, count(*), avg(case when abs(close/pc-1) > 0.4 then 1.0 else 0 end) from x
  where d in ('2021-12-30','2021-12-31','2022-01-03','2022-01-04','2019-01-02','2020-01-02','2021-01-04') and pc is not null group by d order by d""")
r["seam_share_abs_ret_gt40pct"] = {d: {"n": n, "share": round(s, 5)} for d, n, s in seam}
r["rows_by_year"] = {y: n for y, n in q(f"select substr(d,1,4) y, count(*) from {new} group by y order by y")}
r["pass"] = bool(r["share_equal_ohlc"] >= 0.995)
json.dump(r, open(OUT, "w"), indent=1); print(json.dumps(r, indent=1))
