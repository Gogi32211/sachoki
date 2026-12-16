"""EGROW_SPY_V1 features — NO outcomes. Month-end decision table.
Universe: liquid-500 EVAL rows (up_combo_mine_v1 rows: row, sym, d) on the LAST EVAL session of each month.
Signals per row from earn_stage0_v1/data/earn_sue.parquet (sue_primary & finite sue), joined by Book21 `series` and known from the
reaction session (first session that trades on the release): the latest event with reaction_session ≤ month-end and ≤ 120 days old.
  sue      : latest standardized unexpected earnings (EPS vs same quarter a year earlier / sd of 8 quarters)
  g        : latest YoY EPS change d = eps − eps_comp, scaled by the month-end close (growth yield)
  accel    : last 3 events (each ≤ 120 days after the previous) all d > 0 and the latest d ≥ both earlier ones
  react    : reaction-session return of the latest event (close vs previous close, same chain) — known at month-end
-> data/rows.parquet (month, row, sym, series, d, sue, g, accel, react, ev_age), data/meta.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
bk = Book21(first="2004-01-02", last="2026-12-31"); D = bk.D.astype(str); tk = np.asarray(bk.tk).astype(str)
ser = np.asarray(bk.B["series"]).astype(str); c = bk.c
E = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); E["d"] = E.d.astype(str)
ud = pd.Series(pd.to_datetime(np.unique(E.d))); me = set(ud.groupby(ud.dt.to_period("M")).max().dt.strftime("%Y-%m-%d"))   # last EVAL session of each month (Russell-recon days are not EVAL rows)
E = E[E.d.isin(me)].reset_index(drop=True); E["series"] = ser[E.row.to_numpy()]
assert (D[E.row.to_numpy()] == E.d.to_numpy()).all()
S = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_sue.parquet", columns=["series", "reaction_session", "eps", "eps_comp", "d", "sue", "sue_primary", "filed"])
S = S[S.sue_primary & np.isfinite(S.sue) & S.reaction_session.notna()].copy(); S["rs"] = pd.to_datetime(S.reaction_session.astype(str))
S = S.sort_values(["series", "rs"]).rename(columns={"d": "dg"})
# reaction return (same chain, consecutive frame rows)
rr = bk.rows_of("series", S.series.to_numpy(), S.rs.dt.strftime("%Y-%m-%d").to_numpy())
okr = (rr > 0) & (tk[np.maximum(rr - 1, 0)] == tk[np.maximum(rr, 0)])
S["react"] = np.where(okr, c[np.maximum(rr, 0)] / c[np.maximum(rr - 1, 0)] - 1, np.nan)
g = S.groupby("series", sort=False)
S["dg1"] = g.dg.shift(1); S["dg2"] = g.dg.shift(2); S["rs1"] = g.rs.shift(1); S["rs2"] = g.rs.shift(2)
S["chain_ok"] = ((S.rs - S.rs1).dt.days <= 120) & ((S.rs1 - S.rs2).dt.days <= 120)
S["accel"] = S.chain_ok & (S.dg > 0) & (S.dg1 > 0) & (S.dg2 > 0) & (S.dg >= S.dg1) & (S.dg >= S.dg2)
E["dt"] = pd.to_datetime(E.d)
M = pd.merge_asof(E.sort_values("dt"), S[["series", "rs", "sue", "dg", "accel", "react", "filed"]].sort_values("rs"),
                  left_on="dt", right_on="rs", by="series", direction="backward", tolerance=pd.Timedelta(days=120))
M["ev_age"] = (M.dt - M.rs).dt.days
M["g"] = M.dg / c[M.row.to_numpy()]
M["month"] = M.d.str[:7]
M["filed_le_me"] = pd.to_datetime(M.filed.astype(str), errors="coerce") <= M.dt   # review S1: XBRL value filed by the decision date
M = M[["month", "row", "sym", "series", "d", "sue", "g", "accel", "react", "ev_age", "filed_le_me"]].sort_values(["d", "row"]).reset_index(drop=True)
M["accel"] = M.accel.fillna(False).astype(bool)
M.to_parquet(f"{H}/data/rows.parquet", index=False)
cov = M.groupby(M.d.str[:4]).agg(n=("row", "size"), sue=("sue", lambda x: round(float(x.notna().mean()), 3)), accel=("accel", "mean"))
meta = {"rows": len(M), "months": int(M.month.nunique()), "d_min": M.d.min(), "d_max": M.d.max(), "dup": int(M.duplicated(["d", "row"]).sum()),
        "coverage_by_year": {k: {"n": int(v.n), "sue_cov": float(v.sue), "accel_share": round(float(v.accel), 3)} for k, v in cov.iterrows()}}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(meta)[:1500])
