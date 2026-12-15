"""CROWD_13F_V1 — features only (no outcome is read). Plan approved 2026-12-15 ("ki, daluqe da gaushvi").
Inputs: SEC 13F panel (source_data/sec/form13f/panel/holdings_q.parquet: per report period x CUSIP → distinct filer CIKs holding common shares, non-amendment 13F-HR)
and the OpenFIGI CUSIP → CURRENT US ticker map (panel/cusip_map.parquet).
Breadth  sf = holders / all 13F-HR filers that period (removes the Q4 filer-count jump). Holder COUNTS only — share counts carry unit errors (NVDA/MU 2026Q2).
Join: current ticker → Book21 chain (the chain whose LAST raw sym equals the ticker) → the chain's row on event day t.
Event day t = first trading day strictly after period end + 45 days (the filing deadline: everything is public by then).
Per (chain, period), with the chain's own consecutive quarterly history (a missing quarter breaks it):
  H1 crowd   sf >= max(sf of the previous 8 quarters) AND sf >= 1.2 x sf 4 quarters earlier (needs 8 prior quarters)
  H2 dsf     sf − sf of the previous quarter (top quintile is formed in test.py, within the event day among measured liquid-500 rows)
Universe: liquid-500 EVAL rows (research_out/up_combo_mine_v1/data/rows.parquet) on t.  → data/events.parquet, data/meta.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
P = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f/panel"
G = pd.read_parquet(f"{P}/holdings_q.parquet", columns=["per", "CUSIP", "holders", "filers"]); G = G[(G.per >= "2013-06-30") & (G.holders >= 10)]   # structured 13F data sets start with 2013Q2 reports (≥3,400 filers); earlier periods = a few dozen late filers
MP0 = pd.read_parquet(f"{P}/cusip_map.parquet"); FUNDS = set(MP0[MP0.sectype.fillna("").str.contains("ETP|Fund|Unit", case=False)].ticker.dropna())   # review: fund chains out
MP = MP0[MP0.ticker.notna() & (MP0.sectype.fillna("").str.contains("Common|REIT|ADR|Ordinary", case=False))]
CC = pd.read_parquet(f"{P}/cusip_cik.parquet")                         # PIT: CUSIP → issuer CIK by name vote (map_cusip_pit.py)
CS = pd.read_parquet(f"{P}/cik_sym_q.parquet")                         # issuer CIK → symbols on its Form 3/4/5 filings per quarter
bk = Book21(first="2004-01-02", last="2026-12-31"); D = bk.D.astype(str); sym = bk.B.sym.to_numpy().astype(str); tk = np.asarray(bk.tk).astype(str)
days = np.sort(np.unique(D))
# event day t: first trading day strictly after per + 45 d (the latest legal 13F filing date)
kd = (G.per + pd.Timedelta(days=45)).dt.strftime("%Y-%m-%d").to_numpy()
G["t"] = days[np.minimum(np.searchsorted(days, kd, side="right"), len(days) - 1)]
G = G[G.t > (G.per + pd.Timedelta(days=45)).dt.strftime("%Y-%m-%d")].copy()
# (a) point-in-time symbol: the CIK's most used symbol on filings in the 4 quarters ending before the quarter of t
G = G.merge(CC[["CUSIP", "cik", "votes"]], on="CUSIP", how="left")
# review fix 1: identity first — per (issuer CIK, period) only the CUSIP with the most name votes (then most holders) may carry the PIT match
top = G[G.cik.notna()].sort_values(["votes", "holders"]).drop_duplicates(["cik", "per"], keep="last").index
G.loc[G.cik.notna() & ~G.index.isin(top), "cik"] = np.nan
tq = (pd.to_datetime(G.t).dt.to_period("Q") - 1).dt.end_time.dt.normalize()   # review fix 5: symbol from filings of the quarters BEFORE t
qs = np.sort(CS.q.unique()); G["tq"] = tq.to_numpy()
win = []
for q_ in np.sort(G.tq.dropna().unique()):
    w = CS[(CS.q <= q_) & (CS.q > q_ - pd.Timedelta(days=366))].groupby(["cik", "sym"]).n.sum().reset_index().sort_values("n")
    w = w.drop_duplicates("cik", keep="last"); w["tq"] = q_; win.append(w[["cik", "tq", "sym"]])
G = G.merge(pd.concat(win), on=["cik", "tq"], how="left")
r_pit = np.full(len(G), -1); mk = G.sym.notna().to_numpy()
r_pit[mk] = bk.rows_of("sym", G.sym[mk].to_numpy(), G.t[mk].to_numpy())
# (b) fallback: OpenFIGI current ticker → the Book21 chain whose last raw symbol is that ticker
last_sym = pd.Series(sym).groupby(tk).last()
t2c = pd.Series(last_sym.index.to_numpy(), index=last_sym.to_numpy()); t2c = t2c[~t2c.index.duplicated(keep=False)]   # ambiguous tickers dropped
G = G.merge(MP[["CUSIP", "ticker"]], on="CUSIP", how="left"); G["chain_f"] = G.ticker.map(t2c)
r_fig = np.full(len(G), -1); mf = G.chain_f.notna().to_numpy()
r_fig[mf] = bk.rows_of("ticker", G.chain_f[mf].to_numpy(), G.t[mf].to_numpy())
both = (r_pit >= 0) & (r_fig >= 0)
clash = both & (tk[np.maximum(r_pit, 0)] != tk[np.maximum(r_fig, 0)]); r_pit[clash] = -1   # review fix 1: OpenFIGI knows this CUSIP as another chain → no PIT match
MAPQ = {"pit_rows": int((r_pit >= 0).sum()), "figi_rows": int((r_fig >= 0).sum()), "both": int(both.sum()),
        "both_agree_chain": round(1 - float(clash.sum()) / max(int(both.sum()), 1), 4), "pit_rejected_by_figi_clash": int(clash.sum())}
G["row"] = np.where(r_pit >= 0, r_pit, r_fig); G["src"] = np.where(r_pit >= 0, "pit", np.where(r_fig >= 0, "figi", ""))
G = G[G.row >= 0].copy(); G["chain"] = tk[G.row.to_numpy()]
G = G[~pd.Series(sym[G.row.to_numpy()]).isin(FUNDS).to_numpy()]          # review fix 9: ETF / fund chains out
G = G.sort_values("holders").drop_duplicates(["chain", "per"], keep="last")   # one CUSIP per chain-period (the most held)
G["sf"] = G.holders / G.filers
pers = np.sort(G.per.unique()); pi = {p: i for i, p in enumerate(pers)}; G["pi"] = G.per.map(pi)
G = G.sort_values(["chain", "pi"]).reset_index(drop=True); g = G.groupby("chain", sort=False)
consec = (g.pi.diff() == 1) & (g.CUSIP.shift(1) == G.CUSIP)          # review fix 2: a CUSIP switch breaks the run (no dsf, run reset)
run = consec.groupby((~consec).cumsum()).cumsum()                     # number of consecutive prior quarters available
prevmax8 = g.sf.transform(lambda s: s.shift(1).rolling(8, min_periods=8).max())
sf4 = g.sf.shift(4); G["H1"] = (run >= 8) & (G.sf >= prevmax8) & (G.sf >= 1.2 * sf4)
G["dsf"] = np.where(run >= 1, G.sf - g.sf.shift(1), np.nan)
G = G[G.per >= "2013-06-30"]
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"]); liq = np.zeros(bk.n, bool); liq[R.row.to_numpy()] = True
G = G[(G.row >= 0)]; G = G[liq[G.row.to_numpy()]]
G["run"] = run
E = G[["chain", "per", "t", "row", "CUSIP", "holders", "filers", "sf", "run", "H1", "dsf", "src"]].rename(columns={"chain": "sym"}).rename(columns={"t": "d"})
E["sym"] = sym[E.row.to_numpy()]; E["per"] = E.per.dt.strftime("%Y-%m-%d")
E.to_parquet(f"{H}/data/events.parquet", index=False)
# coverage: share of liquid-500 rows on each event day that got a 13F measurement
cov = {}
for t_ in sorted(E.d.unique()):
    n_liq = int(liq[D == t_].sum()); cov[t_] = round(len(E[E.d == t_]) / max(n_liq, 1), 3)
M = {"events": len(E), "event_days": int(E.d.nunique()), "tickers": int(E.sym.nunique()), "H1_events": int(E.H1.sum()), "H1_by_year": E[E.H1].d.str[:4].value_counts().sort_index().to_dict(),
     "dsf_known": int(E.dsf.notna().sum()), "coverage_of_liquid500_by_event_day": cov, "coverage_min": min(cov.values()), "cusips_figi": int(len(MP)), "cusips_pit": int(len(CC)), "map_quality": MAPQ, "src_share": E.src.value_counts(normalize=True).round(3).to_dict(), "dup_sym_d": int(E.duplicated(["sym", "d"]).sum())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps({k: v for k, v in M.items() if k != "coverage_of_liquid500_by_event_day"}, indent=1)); print("coverage", cov)
