"""TZZT_RECLAIM_V1 — data contract BEFORE sealing (no outcome read). usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/tzzt_reclaim_v1/contract.py > research_out/tzzt_reclaim_v1/contract.out 2>&1"""
import json, time
import numpy as np, pandas as pd
from tzzt_frame import H, build
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
X = build(); bk, n, D, tk, idx, TZ, M, F, ri = X["bk"], X["n"], X["D"], X["tk"], X["idx"], X["TZ"], X["M"], X["F"], X["ri"]
C = {"status": "FAIL", "rows": int(len(F)), "dup_sym_d": int(F.duplicated(["sym", "d"]).sum())}
y = F.d.str[:4]; C["match_rate_by_year"] = {k: round(float(v), 4) for k, v in (pd.Series(ri >= 0)).groupby(y.to_numpy()).mean().items()}
L = X["L500"]; cov = pd.Series(TZ[L] != "").groupby(D[L].astype("U4")).mean()
C["L500_tz_coverage_by_year"] = {k: round(float(v), 4) for k, v in cov.items()}
log("match", C["match_rate_by_year"]); log("L500 tz cov", C["L500_tz_coverage_by_year"])
isT, isZ = X["isT"], X["isZ"]; grn = bk.c > bk.o; red = bk.c < bk.o; z7 = TZ == "Z7"
C["candle"] = {"T_green": round(float(grn[isT].mean()), 4), "Z_red_excl_Z7": round(float(red[isZ & ~z7].mean()), 4)}
days = np.unique(D); di = np.searchsorted(days, D); gap3 = np.r_[np.zeros(3, int), di[3:] - di[:-3]]
C["arm_span_sessions_t-3_to_t"] = {int(k): int(v) for k, v in pd.Series(gap3[M["arm"]]).value_counts().sort_index().head(8).items()}
C["c_t_gt_c_t3_check"] = bool((bk.c[M["arm"]] > X["c3"][M["arm"]]).all())
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-12-18")}
cnt = {}
for w, (lo, hi) in W.items():
    iw = bk.in_window(idx, lo, hi)
    for nm, mk in M.items():
        mm = mk & iw
        cnt[f"{w}|{nm}"] = {"n": int(mm.sum()), "days": int(len(np.unique(D[mm]))), "tickers": int(len(np.unique(tk[mm])))}
    # H1 cells day × band × ATR quintile: arm rows whose cell has ≥ 1 otherT row
    el = np.flatnonzero(M["arm"] & iw); ec = np.flatnonzero(M["otherT"] & iw)
    ka = pd.DataFrame({"d": D[el], "b": bk.band[el], "q": bk.aq(el)}); kc = pd.DataFrame({"d": D[ec], "b": bk.band[ec], "q": bk.aq(ec)}).drop_duplicates()
    cnt[f"{w}|arm_rows_with_H1_cell"] = int(len(ka.merge(kc, on=["d", "b", "q"])))
    mo = pd.Series(D[M["noreclaim"] & iw]).str[:7].unique(); cnt[f"{w}|arm_rows_with_H2_month"] = int(pd.Series(D[el]).str[:7].isin(mo).sum())
for k, v in cnt.items():
    log(k, v)
C["counts"] = cnt
C["arm_T_codes_VERIFY"] = pd.Series(TZ[M["arm"] & bk.in_window(idx, *W["VERIFY"])]).value_counts().head(10).to_dict()
C["arm_share_of_tzzt"] = round(float(M["arm"].sum() / max((M["arm"] | M["noreclaim"]).sum(), 1)), 3)
log("candle", C["candle"], "span", C["arm_span_sessions_t-3_to_t"], "reclaim share", C["arm_share_of_tzzt"], "codes", C["arm_T_codes_VERIFY"])
ok_ = (C["dup_sym_d"] == 0 and min(v for k, v in C["L500_tz_coverage_by_year"].items() if "2004" <= k <= "2021") >= 0.6
       and C["candle"]["T_green"] >= 0.99 and C["c_t_gt_c_t3_check"]
       and all(cnt[f"{w}|arm"]["days"] >= 200 and cnt[f"{w}|arm"]["tickers"] >= 100 for w in ("MINE", "VERIFY")))
C["status"] = "PASS" if ok_ else "FAIL"
json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False, default=str); log("CONTRACT", C["status"])
