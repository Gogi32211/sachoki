"""INSIDER_OPP_V1 — features only (no outcome). Plan approved 2026-12-15 ("ki, daluqe da gaushvi").
Cohen-Malloy-Pomorski (2012) split of insiders. Source: sec/form345/form345_ps.parquet (Form 4 open-market P / S lines, 2006-01..2026-03).
Insider = reporting-owner CIK that is an Officer or Director. Trade years per insider use ALL their open-market P/S lines (any issuer).
Class for calendar year Y (known on Jan 1 of Y): insider traded in each of Y-1, Y-2, Y-3 →
   ROUTINE if some calendar month has a trade in all three years, else OPPORTUNISTIC; otherwise UNCLASSIFIED.
Event = Form 4 (not /A) filing with officer/director buy (code P, acquired, value >= $10k) or sell (code S, value >= $10k),
   stamped on the filing date t (Book21 enters next open), joined by the raw issuer trading symbol on t.
Rows = liquid-500 EVAL rows (research_out/up_combo_mine_v1/data/rows.parquet). Flags per row: opp_buy, any_buy, rout_buy, opp_sell, any_sell, rout_sell.
r60 = close(t)/close(t-60) − 1 in the Book21 chain.  → data/rows.parquet, data/meta.json"""
import os, sys, json, re
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
F = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/sec/form345/form345_ps.parquet",
                    columns=["ACCESSION_NUMBER", "ISSUERCIK", "TRANS_DATE", "TRANS_CODE", "TRANS_ACQUIRED_DISP_CD", "DOCUMENT_TYPE", "ISSUERTRADINGSYMBOL", "RPTOWNERCIK", "RPTOWNER_RELATIONSHIP", "filing_date", "value"])
F = F[F.DOCUMENT_TYPE.eq("4") & F.RPTOWNER_RELATIONSHIP.fillna("").str.contains("Director|Officer", case=False) & (F.value > 0)].copy()
F["td"] = pd.to_datetime(F.TRANS_DATE, format="%d-%b-%Y", errors="coerce"); F["fd"] = pd.to_datetime(F.filing_date, errors="coerce")
F = F.dropna(subset=["td", "fd"]); F = F[(F.td <= F.fd) & (F.td >= F.fd - pd.Timedelta(days=400))]          # drop garbled trade dates
buy = F.TRANS_CODE.eq("P") & F.TRANS_ACQUIRED_DISP_CD.eq("A"); sell = F.TRANS_CODE.eq("S")
F = F[buy | sell].drop_duplicates(["ACCESSION_NUMBER", "RPTOWNERCIK", "TRANS_DATE", "TRANS_CODE", "value"]).copy(); F["side"] = np.where(F.TRANS_CODE.eq("P"), "B", "S")   # review: exact duplicate lines dropped
# trade months per insider: a (year, month) counts for class Y only if its first line was FILED before Jan 1 of Y (review: no late-filing leak)
T = F.assign(y=F.td.dt.year, m=F.td.dt.month).groupby(["RPTOWNERCIK", "y", "m"]).fd.min().rename("mfd").reset_index()
TM = {}
for (o, y), g in T.groupby(["RPTOWNERCIK", "y"]):
    TM[(o, y)] = list(zip(g.m, g.mfd))
def months(o, y, Y):
    cut = pd.Timestamp(f"{Y}-01-01"); return {m for m, f in TM.get((o, y), []) if f < cut}
def klass(o, Y):
    ms = [months(o, Y - k, Y) for k in (1, 2, 3)]
    if not all(ms): return "U"
    return "R" if (ms[0] & ms[1] & ms[2]) else "O"
F["Y"] = F.fd.dt.year
pairs = F[["RPTOWNERCIK", "Y"]].drop_duplicates(); pairs["cls"] = [klass(o, y) for o, y in zip(pairs.RPTOWNERCIK, pairs.Y)]
F = F.merge(pairs, on=["RPTOWNERCIK", "Y"])
# per filing (accession) → one event: side, class, value
G = F.groupby(["ACCESSION_NUMBER", "side"]).agg(sym=("ISSUERTRADINGSYMBOL", "first"), icik=("ISSUERCIK", "first"), fd=("fd", "first"), cls=("cls", "first"), value=("value", "sum")).reset_index()
G = G[G.value >= 10_000].copy()
# review: symbol cleaning — exchange prefixes, .OB/.PK suffixes, first of several symbols, class separators to the frame's dot style
s_ = G.sym.fillna("").str.upper().str.strip().str.replace(r"^(NYSE|NASDAQ|AMEX|NYSEMKT|NYSE MKT|OTC\w*)\s*:\s*", "", regex=True)
s_ = s_.str.split(r"[;,/ ]| AND ").str[0].str.replace(r"\.(OB|PK)$", "", regex=True).str.replace("-", ".", regex=False)
G["sym"] = s_.str.replace(r"[^A-Z0-9.]", "", regex=True)
G = G[G.sym != ""]
# review: wrong-company guard — per (symbol, year) keep only the issuer CIK with the most filings
G["yr"] = G.fd.dt.year; mc = G.groupby(["sym", "yr", "icik"]).size().rename("k").reset_index().sort_values("k").drop_duplicates(["sym", "yr"], keep="last")
G = G.merge(mc[["sym", "yr", "icik"]], on=["sym", "yr", "icik"], how="inner")
bk = Book21(first="2004-01-02", last="2026-12-31"); D = bk.D.astype(str); tk = np.asarray(bk.tk).astype(str)
G["d"] = G.fd.dt.strftime("%Y-%m-%d"); G["row"] = bk.rows_of("sym", G.sym.to_numpy(), G.d.to_numpy())
match = {str(y): round(float((g.row >= 0).mean()), 3) for y, g in G.groupby(G.fd.dt.year)}
G = G[G.row >= 0]
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]).sort_values("row").reset_index(drop=True)
pos = pd.Series(np.arange(len(R)), index=R.row.to_numpy())
c = pd.Series(bk.c); r60 = (c / c.groupby(tk, sort=False).shift(60) - 1).to_numpy()
O = R.copy(); O["r60"] = r60[O.row.to_numpy()]
for nm, m in (("any_buy", G.side.eq("B")), ("opp_buy", G.side.eq("B") & G.cls.eq("O")), ("rout_buy", G.side.eq("B") & G.cls.eq("R")),
              ("any_sell", G.side.eq("S")), ("opp_sell", G.side.eq("S") & G.cls.eq("O")), ("rout_sell", G.side.eq("S") & G.cls.eq("R"))):
    rr = G.row[m].to_numpy(); p = pos.reindex(rr).dropna().astype(int).to_numpy(); f = np.zeros(len(O), bool); f[p] = True; O[nm] = f
O.to_parquet(f"{H}/data/rows.parquet", index=False)
liq = O[O.d >= "2009-01-01"]
M = {"filings_events": len(G), "sym_match_by_year": match, "liquid_rows": len(O), "liquid_rows_2009+": len(liq),
     **{k: int(liq[k].sum()) for k in ("any_buy", "opp_buy", "rout_buy", "any_sell", "opp_sell", "rout_sell")},
     "opp_share_of_buys": round(float(liq.opp_buy.sum() / max(liq.any_buy.sum(), 1)), 4), "opp_share_of_sells": round(float(liq.opp_sell.sum() / max(liq.any_sell.sum(), 1)), 4),
     "class_counts_insider_years": pairs.cls.value_counts().to_dict(), "data_end_filing": str(F.fd.max().date()), "dup": int(O.duplicated(["sym", "d"]).sum()),
     "opp_buy_by_year": liq[liq.opp_buy].d.str[:4].value_counts().sort_index().to_dict()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M, indent=1))
