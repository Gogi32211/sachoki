"""L34RED_Z1011_DESC_V1 — descriptive (no outcome claim, no ledger; user 2026-10-30 "Z10/Z11, T10/T11/T12 tanxvedra yvitel L34-tan
xshiria? seizleba reversali iyos"). Red L34 = l_sig L34 & close < open (the amber Superchart chip). Stitched 1D 2004-26, liquid bars.
Pivot = DB swing_type_3 (hindsight, known 3 bars later)."""
import os, json, duckdb
H = os.path.dirname(os.path.abspath(__file__))
c = duckdb.connect(); c.execute("SET memory_limit='6GB'")
c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, date, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open, close, avg_vol_20d av, rsi_14 rsi, l_sig, swing_type_3 sw"
c.execute(f"""CREATE TEMP TABLE b AS SELECT *,
    lead(code,1) OVER w c1, lead(code,2) OVER w c2,
    lead(sw,1) OVER w s1, lead(sw,2) OVER w s2, lead(sw,3) OVER w s3, lead(sw,4) OVER w s4, lead(sw,5) OVER w s5,
    lead(sw,6) OVER w s6, lead(sw,7) OVER w s7,
    CASE WHEN date<'2013-01-01' THEN '2004-12' WHEN date<'2022-01-01' THEN '2013-21' ELSE '2022-26' END era,
    (l_sig='L34' AND close<open) redl34
  FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2004-01-01' AND date<='2021-12-31' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
        UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1)
  WINDOW w AS (PARTITION BY ticker ORDER BY date)""")
c.execute("DELETE FROM b WHERE NOT (close>=8 AND close*av>=3e6) OR code IS NULL")
# first pivot within the next 5 bars (from the event bar's next bar), also "same bar" pivot
c.execute("""CREATE TEMP TABLE e AS SELECT *, coalesce(nullif(s1,''), nullif(s2,''), nullif(s3,''), nullif(s4,''), nullif(s5,''), 'none') nxt FROM b""")
out = {}
out["counts"] = c.execute("""SELECT count(*) bars, sum(redl34::INT) redl34, round(100.0*avg(redl34::INT),2) pct_red_l34,
      sum((l_sig='L34')::INT) l34_all FROM e""").fetchone()
out["redl34_code_mix"] = c.execute("""SELECT code, count(*) n, round(100.0*count(*)/sum(count(*)) OVER (),1) pct FROM e WHERE redl34 GROUP BY 1 ORDER BY 2 DESC""").fetchall()
out["z1011_share_with_redl34"] = c.execute("""SELECT code, count(*) n, round(100.0*avg(redl34::INT),1) pct_of_code_bars FROM e WHERE code IN ('Z10','Z11') GROUP BY 1""").fetchall()
def piv(where):
    return c.execute(f"""SELECT count(*) n,
        round(100*avg((sw='LL')::INT),1) same_LL, round(100*avg((sw='HL')::INT),1) same_HL,
        round(100*avg((nxt='LL')::INT),1) next_LL, round(100*avg((nxt='HL')::INT),1) next_HL,
        round(100*avg((nxt='HH')::INT),1) next_HH, round(100*avg((nxt='LH')::INT),1) next_LH, round(100*avg((nxt='none')::INT),1) next_none
        FROM e WHERE {where}""").fetchone()
cols = ["n", "same_bar_LL", "same_bar_HL", "next5_LL", "next5_HL", "next5_HH", "next5_LH", "next5_none"]
groups = {
    "all bars": "TRUE",
    "all red L34": "redl34",
    "Z10 (any)": "code='Z10'", "Z11 (any)": "code='Z11'",
    "Z10 + red L34": "code='Z10' AND redl34", "Z11 + red L34": "code='Z11' AND redl34",
    "red L34 (not Z10/Z11)": "redl34 AND code NOT IN ('Z10','Z11')",
    "red L34 -> next bar T10": "redl34 AND c1='T10'", "red L34 -> next bar T11": "redl34 AND c1='T11'", "red L34 -> next bar T12": "redl34 AND c1='T12'",
    "red L34 -> next bar any T": "redl34 AND c1 LIKE 'T%'",
    "Z10/Z11+red L34 -> next T10/T11/T12": "code IN ('Z10','Z11') AND redl34 AND c1 IN ('T10','T11','T12')",
}
out["pivots"] = {}
for g, w in groups.items():
    out["pivots"][g] = {"all": dict(zip(cols, piv(w))), **{e_: dict(zip(cols, piv(f"({w}) AND era='{e_}'"))) for e_ in ("2004-12", "2013-21", "2022-26")}}
out["redl34_next_code"] = c.execute("""SELECT c1, count(*) n, round(100.0*count(*)/sum(count(*)) OVER (),1) pct FROM e WHERE redl34 AND c1 IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 12""").fetchall()
out["rsi_zone_redl34_z1011"] = c.execute("""SELECT CASE WHEN rsi<30 THEN '<30' WHEN rsi<45 THEN '30-45' WHEN rsi<60 THEN '45-60' ELSE '60+' END z, count(*) n,
        round(100*avg((sw IN ('LL','HL') OR nxt IN ('LL','HL'))::INT),1) low_turn_pct
    FROM e WHERE code IN ('Z10','Z11') AND redl34 GROUP BY 1 ORDER BY 1""").fetchall()
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print("counts", out["counts"]); print("red L34 code mix", out["redl34_code_mix"][:8]); print("Z10/Z11 with red L34", out["z1011_share_with_redl34"])
print("next code after red L34", out["redl34_next_code"])
for g, v in out["pivots"].items():
    a = v["all"]; print(f"{g:40s} n {a['n']:>9}  same LL {a['same_bar_LL']:5} HL {a['same_bar_HL']:5} | next5 LL {a['next5_LL']:5} HL {a['next5_HL']:5} HH {a['next5_HH']:5} LH {a['next5_LH']:5} none {a['next5_none']:5}")
print("eras Z11+redL34:", {e_: (v["n"], v["same_bar_LL"], v["next5_LL"], v["next5_HL"]) for e_, v in out["pivots"]["Z11 + red L34"].items()})
print("eras Z10+redL34:", {e_: (v["n"], v["same_bar_LL"], v["next5_LL"], v["next5_HL"]) for e_, v in out["pivots"]["Z10 + red L34"].items()})
print("rsi", out["rsi_zone_redl34_z1011"])
