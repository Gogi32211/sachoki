"""EDGE_OP_V1 — features only (no outcome, nothing after bar t). Plan approved by the user 2026-12-14 ("ki, daiwye"): among Edge fires of the same setup on the same day, do
companies with a high OPERATING PROFITABILITY (OperatingIncomeLoss / Assets of the last filed 10-K) do better than those with a low one?
Fires   = research_out/edge_booster_v1/data/fires.parquet (liquid-500 Edge fires; setups and pairs as sealed there), used from 2010-01-04.
OP      = OperatingIncomeLoss / Assets from /Volumes/QUANT_RESEARCH/source_data/sec/fund_annual.parquet (SEC XBRL companyfacts, one row per filed 10-K / 10-K/A, values as
          reported in that filing). KNOWN from the first session AFTER the filing date (strictly filed < d), carried forward at most 400 calendar days.
CIK     = series → CIK from research_out/earn_stage0_v1/data/earn_timing.parquet; a series with several CIKs takes the CIK of its event nearest in time to the bar.
Tercile = position of the stock's OP in the day's cross-section of ALL liquid-500 EVAL rows that have an OP (rank pct <= 1/3 → 0, >= 2/3 → 2, else 1); −1 = no OP.
          terc_sec = the same inside (day, sector) groups of >= 9 names — sector from data/sector_map.json, which is TODAY's map (descriptive only, not point in time).
→ data/op.parquet (fire = index into edge_booster_v1/data/fires.parquet, sym, d, opv, fil_age, terc, terc_sec), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/edge_op_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
FIRST, MAX_AGE = "2010-01-04", 400
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["sym", "d"]); R["pos"] = np.arange(len(R), dtype=np.int64); R = R[R.d >= FIRST].copy()
L = pd.read_parquet(paths.BARS, columns=["sym", "series", "d"], filters=[("d", ">=", "2009-12-01")]); assert not L.duplicated(["sym", "d"]).any(), "duplicate (sym, d) in the lake"
R = R.merge(L, on=["sym", "d"], how="left"); assert R.series.notna().all(), "liquid rows without a lake series"; del L
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["series", "cik", "rel_date"]).dropna(subset=["series", "cik"])
ET["ed"] = pd.to_datetime(ET.rel_date.astype(str).str[:10], errors="coerce"); ET["cik"] = ET.cik.astype(np.int64)
one = ET.groupby("series").cik.nunique(); multi = set(one.index[one > 1]); s2c = ET.drop_duplicates("series").set_index("series").cik
R["dt"] = pd.to_datetime(R.d); R["cik"] = R.series.map(s2c).astype("float64")
mm = R.series.isin(multi).to_numpy()
if mm.any():                                                                                            # several CIKs on one series: the CIK of the event nearest in time
    a = R.loc[mm, ["pos", "series", "dt"]].sort_values("dt"); b = ET[ET.series.isin(multi) & ET.ed.notna()][["series", "ed", "cik"]].sort_values("ed")
    j = pd.merge_asof(a, b, left_on="dt", right_on="ed", by="series", direction="nearest"); R = R.set_index("pos"); R.loc[j.pos.to_numpy(), "cik"] = j.cik.to_numpy(float); R = R.reset_index()
FU = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/sec/fund_annual.parquet", columns=["cik", "accn", "filed", "fy_end", "Assets", "OperatingIncomeLoss"])
FU["opv"] = (FU.OperatingIncomeLoss / FU.Assets).replace([np.inf, -np.inf], np.nan); FU = FU[FU.opv.notna()].copy(); FU["fd"] = pd.to_datetime(FU.filed)
FU = FU.sort_values(["cik", "fd", "fy_end", "accn"]).drop_duplicates(["cik", "fd"], keep="last")           # two filings on one day: the later fiscal period / accession
X = R[R.cik.notna()].copy(); X["cik"] = X.cik.astype(np.int64)
X = pd.merge_asof(X.sort_values("dt"), FU[["cik", "fd", "opv"]].sort_values("fd"), left_on="dt", right_on="fd", by="cik", direction="backward", allow_exact_matches=False)
X["fil_age"] = (X.dt - X.fd).dt.days; X = X[X.opv.notna() & (X.fil_age <= MAX_AGE)].copy(); assert (X.fd < X.dt).all()
X["rk"] = X.groupby("d").opv.rank(pct=True); X["terc"] = np.where(X.rk <= 1 / 3, 0, np.where(X.rk >= 2 / 3, 2, 1)).astype(np.int8)
SM = json.load(open(f"{ROOT}/data/sector_map.json")); X["sector"] = X.sym.map(SM).fillna(""); g = X[X.sector != ""].groupby(["d", "sector"]).opv
X["terc_sec"] = -1; ok = (X.sector != "").to_numpy(); n_g = g.transform("size"); rk2 = g.rank(pct=True); big = (n_g >= 9).to_numpy()
ts = np.where(rk2 <= 1 / 3, 0, np.where(rk2 >= 2 / 3, 2, 1)); idx_ok = np.flatnonzero(ok); X.iloc[idx_ok[big], X.columns.get_loc("terc_sec")] = ts[big]
F = pd.read_parquet(f"{RO}/edge_booster_v1/data/fires.parquet"); F["fire"] = np.arange(len(F), dtype=np.int64); F = F[F.d >= FIRST]
O = F[["fire", "pos", "sym", "d"]].merge(X[["pos", "opv", "fil_age", "terc", "terc_sec"]], on="pos", how="left")
O["terc"] = O.terc.fillna(-1).astype(np.int8); O["terc_sec"] = O.terc_sec.fillna(-1).astype(np.int8); O.drop(columns="pos").to_parquet(f"{H}/data/op.parquet", index=False)
y = O.d.str[:4]; cov = (O.terc >= 0)
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "liquid_rows_2010+": int(len(R)), "liquid_rows_with_cik_%": round(100 * float(R.cik.notna().mean()), 1), "liquid_rows_with_OP_%": round(100 * len(X) / len(R), 1),
     "series_with_several_ciks": len(multi), "fires_2010+": int(len(O)), "fires_with_OP_%": round(100 * float(cov.mean()), 1), "fires_with_OP_%_by_year": (cov.groupby(y).mean() * 100).round(0).astype(int).to_dict(),
     "fires_by_tercile": {str(k): int(v) for k, v in O.terc.value_counts().sort_index().items()}, "fires_by_sector_tercile": {str(k): int(v) for k, v in O.terc_sec.value_counts().sort_index().items()},
     "tercile_cut_values_median_over_days": {"lower": round(float(X[X.terc == 0].groupby("d").opv.max().median()), 4), "upper": round(float(X[X.terc == 2].groupby("d").opv.min().median()), 4)},
     "filing_age_days_median": float(O.fil_age.median()), "tickers_with_OP": int(O[cov].sym.nunique())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(M, indent=1, ensure_ascii=False)); log("done")
