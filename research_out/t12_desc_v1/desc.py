"""T12_DESC_V1 — descriptive (no outcome, no ledger): where T12 appears by RSI-14 zone and which 3-3 pivot it is, 2004-2026,
vs the other bottom-type T codes (T3, T5, T11) and all bars. Stitched 1D (tz7_codes_v1 convention), liquid bars."""
import os, json, duckdb
H = os.path.dirname(os.path.abspath(__file__))
c = duckdb.connect(); c.execute("SET memory_limit='6GB'")
c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, date, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, close, avg_vol_20d av, rsi_14 rsi, swing_type_3 sw, l_sig, bar_line5 l5"
c.execute(f"""CREATE TEMP TABLE b AS SELECT *,
    CASE WHEN rsi<20 THEN '0 <20' WHEN rsi<30 THEN '1 20-30' WHEN rsi<40 THEN '2 30-40' WHEN rsi<50 THEN '3 40-50'
         WHEN rsi<60 THEN '4 50-60' WHEN rsi<70 THEN '5 60-70' WHEN rsi<80 THEN '6 70-80' ELSE '7 80+' END z,
    CASE WHEN date<'2013-01-01' THEN 'E1 2004-12' WHEN date<'2022-01-01' THEN 'E2 2013-21' ELSE 'E3 2022-26' END era
  FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2004-01-01' AND date<='2021-12-31' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
        UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1)
  WHERE rsi IS NOT NULL AND code IS NOT NULL AND close>=8 AND close*av>=3e6""")
out = {}
out["counts"] = c.execute("SELECT code, count(*) n FROM b WHERE code IN ('T12','T11','T5','T3','T10') GROUP BY 1 ORDER BY 2 DESC").fetchall()
out["total_bars"] = c.execute("SELECT count(*) FROM b").fetchone()[0]
out["zone_share_all"] = c.execute("SELECT z, round(100.0*count(*)/sum(count(*)) OVER (),2) FROM b GROUP BY 1 ORDER BY 1").fetchall()
for cd in ("T12", "T11", "T5", "T3"):
    out[f"{cd}_by_zone"] = c.execute(f"""WITH zt AS (SELECT z, count(*) nz, avg((sw='LL')::INT) ll0, avg((sw='HL')::INT) hl0 FROM b GROUP BY 1)
      SELECT b.z, count(*) n, round(100.0*count(*)/sum(count(*)) OVER (),2) pct_of_code, round(count(*)/any_value(nz)/(SELECT count(*) FROM b WHERE code='{cd}')*(SELECT count(*) FROM b),2) lift,
             round(100*avg((sw='LL')::INT),1) ll, round(100*any_value(ll0),1) ll_base, round(100*avg((sw='HL')::INT),1) hl, round(100*any_value(hl0),1) hl_base,
             round(100*avg((sw IN ('HH','LH'))::INT),1) high_piv
      FROM b JOIN zt USING (z) WHERE code='{cd}' GROUP BY 1 ORDER BY 1""").fetchall()
out["T12_by_era_zone_pct"] = c.execute("""SELECT era, z, round(100.0*count(*)/sum(count(*)) OVER (PARTITION BY era),1) FROM b WHERE code='T12' GROUP BY 1,2 ORDER BY 1,2""").fetchall()
out["T12_L"] = c.execute("""SELECT coalesce(nullif(l_sig,''),'none') l, count(*) n, round(100*avg((sw='LL')::INT),1) ll, round(100*avg((sw='HL')::INT),1) hl FROM b WHERE code='T12' GROUP BY 1 ORDER BY 2 DESC LIMIT 8""").fetchall()
out["T12_l5"] = c.execute("""SELECT coalesce(l5,'none') l5, count(*) n, round(100*avg((sw='LL')::INT),1) ll FROM b WHERE code='T12' GROUP BY 1 ORDER BY 2 DESC LIMIT 10""").fetchall()
out["T12_prev_code"] = c.execute("""SELECT pc, count(*) n FROM (SELECT code, lag(code) OVER (PARTITION BY ticker ORDER BY date) pc FROM b) WHERE code='T12' GROUP BY 1 ORDER BY 2 DESC LIMIT 10""").fetchall()
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in out.items(): print(k, v)
