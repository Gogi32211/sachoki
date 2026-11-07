"""SEQ_DSR14_HIST_V1 — events WITHOUT outcomes. Reads only the 20-year engine marks (z_sig, t_sig, l_sig) and the frozen
rule file (data/seq_rules_v2.frozen.json = backend/seq_rules_v2.json of 2026-07-06; mined 2021-23, tiered on 2024-26).
Token per bar exactly as backend/seq_analytics.build_token for bars without ULTRA: Z code if any, else '-'+T code, else '-'
(ULTRA '*' tokens only replace '-', and no tested rule contains '*' or a bare '-' position), then + L code.
A depth-N rule fires on bar t when tokens t-N+1..t of the same ticker (consecutive rows) equal the rule. Entry is next open (Book21).
Groups: DSR14 = the 14 OOS_VERIFIED rules with dsr >= 0.6; CTRL = rules with tier != OOS_VERIFIED (mined on 2021-23 but failed 2024-26) built only of Z/T(+L) tokens,
CTRL bars exclude any bar that also fires a DSR14 rule.  usage: python features.py [--until YYYY-MM-DD]"""
import argparse, json, os, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--until", default="2020-12-31"); ap.add_argument("--out", default=None)
a = ap.parse_args()
H = os.path.dirname(os.path.abspath(__file__)); OUT = a.out or f"{H}/data/events.parquet"
R = json.load(open(f"{H}/data/seq_rules_v2.frozen.json"))["rules"]
rules = pd.DataFrame([{"seq": k, "depth": v["depth"], "tier": v.get("tier"), "dsr": v.get("dsr")} for k, v in R.items()])
rules["grp"] = None
rules.loc[(rules.tier == "OOS_VERIFIED") & (rules.dsr.fillna(0) >= 0.6), "grp"] = "DSR14"
rules.loc[rules.tier != "OOS_VERIFIED", "grp"] = "CTRL"
rules = rules[rules.grp.notna()]; assert (rules.grp == "DSR14").sum() == 14, (rules.grp == "DSR14").sum()
TOK = r"(?:Z\d+G?|-T\d+G?)(?:L\d+)?"   # same vocabulary as DSR14: no ULTRA '*' tokens, no bare '-' positions
rules = rules[rules.seq.str.fullmatch(rf"{TOK}(?: {TOK})*")]; assert (rules.grp == "DSR14").sum() == 14
print("rules", rules.groupby(["grp", "depth"]).size().to_dict())
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
c = duckdb.connect(); c.execute("set memory_limit='6GB'; set threads=4")
c.execute(f"attach '{HDB}' as h (read_only)")
c.execute(f"""create temp table t as
  select ticker, date,
         coalesce(nullif(z_sig, ''), case when coalesce(t_sig, '') <> '' then '-' || t_sig end, '-') || coalesce(l_sig, '') as tok
  from h.bars where universe <> 'index' and date >= '2003-11-01' and date <= '{a.until}'
  qualify row_number() over (partition by ticker, date order by ticker) = 1""")
c.execute("""create temp table s as
  select ticker, date,
         lag(tok, 1) over w || ' ' || tok as s2,
         lag(tok, 2) over w || ' ' || lag(tok, 1) over w || ' ' || tok as s3,
         lag(tok, 3) over w || ' ' || lag(tok, 2) over w || ' ' || lag(tok, 1) over w || ' ' || tok as s4
  from t window w as (partition by ticker order by date)""")
c.register("r", rules[["seq", "depth", "grp"]])
c.execute(f"""create temp table m as
  select s.ticker as sym, cast(s.date as varchar) as d, r.seq, r.grp from s join r
    on (r.depth = 2 and s.s2 = r.seq) or (r.depth = 3 and s.s3 = r.seq) or (r.depth = 4 and s.s4 = r.seq)
  where s.date >= '2004-01-02'""")
c.execute(f"""copy (
  select sym, d, grp, string_agg(seq, ' | ' order by seq) as seqs, count(*) as n_rules from m
  where grp = 'DSR14' or (sym, d) not in (select sym, d from m where grp = 'DSR14')
  group by sym, d, grp order by d, sym, grp) to '{OUT}' (format parquet)""")
print(c.execute(f"select grp, count(*), count(distinct d), count(distinct sym) from '{OUT}' group by 1").fetchall())
