"""TZ_RSI_ZONES_V1 — descriptive (no outcome, no ledger): where Z10/Z11/T10/T11 appear by RSI-14 zone, 2004-2026.
Stitched 1D: hist DB ≤2021 + production DB ≥2022 (tz7_codes_v1 convention). Pivot label = DB swing_type_3 (hindsight, description only)."""
import os, json, duckdb
H = os.path.dirname(os.path.abspath(__file__))
c = duckdb.connect(); c.execute("SET memory_limit='6GB'")
c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, date, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, close, avg_vol_20d av, rsi_14 rsi, swing_type_3 sw"
c.execute(f"""CREATE TEMP TABLE b AS
  SELECT *, CASE WHEN rsi<20 THEN '0 <20' WHEN rsi<30 THEN '1 20-30' WHEN rsi<40 THEN '2 30-40' WHEN rsi<50 THEN '3 40-50'
              WHEN rsi<60 THEN '4 50-60' WHEN rsi<70 THEN '5 60-70' WHEN rsi<80 THEN '6 70-80' ELSE '7 80+' END z,
    CASE WHEN date<'2013-01-01' THEN 'E1 2004-12' WHEN date<'2022-01-01' THEN 'E2 2013-21' ELSE 'E3 2022-26' END era,
    (close>=8 AND close*av>=3e6) liq
  FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2004-01-01' AND date<='2021-12-31'
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
        UNION ALL
        SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1)
  WHERE rsi IS NOT NULL AND code IS NOT NULL""")
print(c.execute("SELECT count(*), min(date), max(date), count(DISTINCT ticker) FROM b").fetchall())
print("swing values", c.execute("SELECT sw, count(*) FROM b GROUP BY 1 ORDER BY 2 DESC").fetchall())
out = {}
for scope, w in (("liquid", "liq"), ("all", "TRUE")):
    rows = c.execute(f"""
      WITH zt AS (SELECT era, z, count(*) nz FROM b WHERE {w} GROUP BY ALL),
           et AS (SELECT era, count(*) ne FROM b WHERE {w} GROUP BY ALL),
           k AS (SELECT era, z, code, count(*) n,
                   avg((sw='LL')::INT) ll, avg((sw='HL')::INT) hl, avg((sw='HH')::INT) hh, avg((sw='LH')::INT) lh
                 FROM b WHERE {w} AND code IN ('Z10','Z11','T10','T11') GROUP BY ALL),
           base AS (SELECT era, z, avg((sw='LL')::INT) ll0, avg((sw='HL')::INT) hl0, avg((sw='HH')::INT) hh0, avg((sw='LH')::INT) lh0 FROM b WHERE {w} GROUP BY ALL)
      SELECT k.era, k.z, k.code, k.n, nz, ne, ll, hl, hh, lh, ll0, hl0, hh0, lh0
      FROM k JOIN zt USING (era, z) JOIN et USING (era) JOIN base USING (era, z) ORDER BY 1, 3, 2""").fetchall()
    zall = c.execute(f"SELECT era, z, count(*) FROM b WHERE {w} GROUP BY ALL ORDER BY 1,2").fetchall()
    out[scope] = {"cells": [dict(zip("era z code n nz ne ll hl hh lh ll0 hl0 hh0 lh0".split(), r)) for r in rows],
                  "zone_bars": [list(r) for r in zall]}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str); print("written")
