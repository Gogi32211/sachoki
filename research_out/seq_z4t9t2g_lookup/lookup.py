"""Descriptive lookup (user 2026-11-03, Exact Sequence builder): Z4·L46·PS-R2L·RSI40-50 → T9·L34·PS-R2X → T2G·RSI40-60.
Outcome = Book21 (entry next open, 15 % stop, ATR×12 trail, 60 bars): R2 = trade return, A2 = R2 − same day × price band ×
ATR-quintile opportunity set. Split by index (at the time from 2021; current membership for older years = survivor label) and year.
Controls: T2G alone; Z4→T9→T2G (no L / line5 / RSI)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

c = duckdb.connect(f"{ROOT}/data/studio_1d_20y.duckdb", read_only=True)
q = """with b as (select ticker,date,universe,t_sig,z_sig,l_sig,bar_line5,rsi_14,close,fwd_10d from bars where universe<>'index'
     qualify row_number() over (partition by ticker,date order by universe)=1),
w as (select *, lag(z_sig,2) over p z2, lag(l_sig,2) over p l2, lag(bar_line5,2) over p f2, lag(rsi_14,2) over p r2,
              lag(t_sig,1) over p t1, lag(l_sig,1) over p l1, lag(bar_line5,1) over p f1 from b window p as (partition by ticker order by date))
select ticker, date, universe, close, fwd_10d,
  (z2='Z4' and t1='T9' and t_sig='T2G' and l2='L46' and l1='L34' and f2='PS-R2L' and f1='PS-R2X' and r2 between 40 and 50 and rsi_14 between 40 and 60) full_,
  (z2='Z4' and t1='T9' and t_sig='T2G') tz3
from w where t_sig='T2G'"""
E = c.execute(q).df()
mem = {}
for u in ("sp500", "nasdaq", "russell2k"):
    for t in c.execute(f"select distinct ticker from bars where universe='{u}'").fetchall():
        mem.setdefault(t[0], set()).add(u)
bk = Book21(first="2004-01-02", last="2026-10-28")
r = bk.rows_of("sym", E.ticker.to_numpy(), E.date.astype(str).to_numpy())
E["row"] = r; E = E[r >= 0].copy()
E["A2"] = bk.A2[E.row]; E["R2"] = bk.R2[E.row]; E["ok"] = bk.ok[E.row] & np.isfinite(E.A2)
E = E[E.ok].copy(); E["year"] = E.date.astype(str).str[:4]
E["band"] = np.array(["$8-21", "$21-89", ">=$89"])[bk.band[E.row]]


def st(g):
    if len(g) == 0:
        return {"n": 0}
    return {"n": int(len(g)), "win_book": round(float((g.R2 > 0).mean() * 100), 1), "mean_R2": round(float(g.R2.mean()), 2),
            "median_R2": round(float(g.R2.median()), 2), "A2_vs_control": round(float(g.A2.mean()), 2),
            "win_raw10d": round(float((g.fwd_10d > 0).mean() * 100), 1), "days": int(g.date.nunique())}


F = E[E.full_]; T = E[E.tz3]; A = E
out = {"full": st(F), "Z4_T9_T2G_only": st(T), "T2G_alone": st(A)}
for name, g in (("full", F), ("Z4_T9_T2G_only", T), ("T2G_alone", A)):
    out[f"{name}_by_era"] = {e: st(g[(g.year >= lo) & (g.year <= hi)]) for e, lo, hi in (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))}
out["full_by_year"] = {y: st(g) for y, g in F.groupby("year")}
out["full_by_index_at_time_2021plus"] = {u: st(F[(F.universe == u)]) for u in ("sp500", "nasdaq", "russell2k")}
out["full_by_index_current_membership_all_years"] = {u: st(F[F.ticker.map(lambda t: u in mem.get(t, set()))]) for u in ("sp500", "nasdaq", "russell2k")}
out["full_not_in_any_current_index"] = st(F[F.ticker.map(lambda t: not mem.get(t))])
out["T2G_by_index_current_membership"] = {u: st(A[A.ticker.map(lambda t: u in mem.get(t, set()))]) for u in ("sp500", "nasdaq", "russell2k")}
out["full_by_band"] = {b: st(g) for b, g in F.groupby("band")}
out["full_events"] = F.sort_values("date")[["ticker", "date", "universe", "close", "R2", "A2"]].assign(date=lambda d: d.date.astype(str)).round(2).to_dict("records")
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in out.items():
    if k != "full_events":
        print(k, json.dumps(v, default=str))
