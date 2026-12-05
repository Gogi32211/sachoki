"""Z_GREEN_A_V1 — data contract BEFORE sealing. Reads no outcome (Book21 is built for its eligibility mask / prices; R2/M2/A2 never read).
usage (repo root): taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/z_green_a_v1/contract.py > research_out/z_green_a_v1/contract.out 2>&1"""
import os, sys, json, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{RO}/protocol_v2", f"{ROOT}/backend"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
C = {"status": "FAIL"}
META = json.load(open(f"{H}/data/features_meta.json"))
assert hashlib.sha256(open(f"{H}/data/feat.parquet", "rb").read()).hexdigest()[:16] == META["feat_sha16"], "feat.parquet changed"
F = pd.read_parquet(f"{H}/data/feat.parquet")
C["features"] = {"rows": int(len(F)), "dup_sym_d": int(F.duplicated(["sym", "d"]).sum()), "feat_sha16": META["feat_sha16"],
                 "A_first": F.d[F.A.notna()].min(), "A_last": F.d[F.A.notna()].max()}
log("features", C["features"]); assert C["features"]["dup_sym_d"] == 0

# 1. join to the Book21 frame by raw symbol + date
bk = Book21(first="2004-01-02", last="2026-10-28")
n = len(bk.tk); D = bk.D.astype(str); tk = bk.tk
ri = bk.rows_of("sym", F.sym.to_numpy(), F.d.to_numpy())
F["ri"] = ri; y = F.d.str[:4]
C["match_rate_by_year"] = {k: round(float(v), 4) for k, v in (F.ri >= 0).groupby(y).mean().items()}
C["match_rate_A_rows_by_year"] = {k: round(float(v), 4) for k, v in (F.ri[F.A.notna()] >= 0).groupby(y[F.A.notna()]).mean().items()}
log("match all", C["match_rate_by_year"]); log("match A rows", C["match_rate_A_rows_by_year"])
G = F[F.ri >= 0]
A = np.full(n, np.nan, np.float32); A[G.ri] = G.A
Ad = np.full(n, np.nan, np.float32); Ad[G.ri] = G.A_dec
NS = np.full(n, np.nan, np.float32); NS[G.ri] = G.n_scored
TZ = np.full(n, "", object); TZ[G.ri] = G.tz.to_numpy()

# 2. universe: liquid-500 among Book21-eligible rows, by close × avg_vol_20d (point-in-time)
ok = bk.ok.copy(); dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
E = pd.DataFrame({"d": D[ok], "dv": dv[ok]}, index=np.flatnonzero(ok))
L500 = np.zeros(n, bool); L500[E.index[E.groupby("d").dv.rank(ascending=False, method="first").to_numpy() <= 500]] = True
r18 = D >= "2018-01-02"
cov = pd.DataFrame({"y": D[L500 & r18].astype("U4"), "A": np.isfinite(A[L500 & r18]), "tz": TZ[L500 & r18] != ""})
C["L500_coverage_by_year"] = {k: {"A": round(float(g.A.mean()), 4), "tz": round(float(g.tz.mean()), 4)} for k, g in cov.groupby("y")}
log("L500 coverage", C["L500_coverage_by_year"])

# 3. code ↔ candle consistency on the frame (T = green, Z = red per the atlas)
isT = np.char.startswith(TZ.astype(str), "T"); isZ = np.char.startswith(TZ.astype(str), "Z")
grn = bk.c > bk.o; red = bk.c < bk.o; m = r18 & (isT | isZ)
z7 = TZ == "Z7"                                                                        # Z7 = the doji code (close = open) by definition
C["candle_consistency"] = {"T_green": round(float(grn[m & isT].mean()), 4), "Z_red_excl_Z7": round(float(red[m & isZ & ~z7].mean()), 4),
                           "Z7_doji": round(float((bk.c == bk.o)[m & z7].mean()), 4), "Z_green_n": int((grn & m & isZ).sum()),
                           "T_doji": round(float((bk.c == bk.o)[m & isT].mean()), 4)}
log("candle", C["candle_consistency"])

# 4. previous bar = previous frame row of the same chain; adjacency (calendar gap) and warm-up
same = np.r_[False, tk[1:] == tk[:-1]]
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; age = np.arange(n) - np.repeat(starts, np.diff(np.r_[starts, n]))
pA = np.r_[np.nan, A[:-1]]; pA[~same] = np.nan; pTZ = np.r_[np.array([""], object), TZ[:-1]]; pTZ[~same] = ""
pZ = np.char.startswith(pTZ.astype(str), "Z")
days = np.unique(D); di = np.searchsorted(days, D); gap = np.r_[0, di[1:] - di[:-1]]
warm = (age >= 120) & (NS >= 20)
hiZ = same & pZ & (pA >= 20)
arm = L500 & warm & hiZ & isT & (A > 10)
c1 = L500 & warm & hiZ & ~isT & (TZ != "")
c2 = L500 & warm & same & isT & (A > 10) & np.isfinite(pA) & (pTZ != "") & ~(pZ & (pA >= 20))
tlo = L500 & warm & hiZ & isT & (A <= 10)
C["adjacency"] = {"arm_prev_gap_sessions": {int(k): int(v) for k, v in pd.Series(gap[arm & r18]).value_counts().sort_index().items()}}
C["warmup"] = {"rule": "chain age ≥ 120 bars and ≥ 20 scored rows of the symbol before t", "arm_dropped_by_warmup": int((L500 & hiZ & isT & (A > 10) & ~warm & r18).sum())}
log("adjacency", C["adjacency"], "warmup", C["warmup"])
C["hiZ_followed_by_T_L500"] = round(float(isT[L500 & warm & hiZ & r18].mean()), 4)
C["T_after_hiZ_with_A_gt10"] = round(float((A > 10)[L500 & warm & hiZ & isT & r18].mean()), 4)

# 5. counts per window (no outcome)
W = {"DESC_2018_21": ("2018-01-02", "2021-12-31"), "DECIDE_2022_26": ("2022-01-03", "2026-10-28")}
idx = np.arange(n); cnt = {}
for w, (lo, hi) in W.items():
    iw = bk.in_window(idx, lo, hi)
    for nm, mk in (("arm", arm), ("c1_hiZ_not_green", c1), ("c2_green_A10_prev_not_hiZ", c2), ("T_A_le10_after_hiZ", tlo)):
        mm = mk & iw
        cnt[f"{w}|{nm}"] = {"n": int(mm.sum()), "days": int(len(np.unique(D[mm]))), "tickers": int(len(np.unique(tk[mm]))),
                            "per_day": round(float(mm.sum() / max(len(np.unique(D[mm])), 1)), 1)}
    both1 = len(np.intersect1d(np.unique(D[arm & iw]), np.unique(D[c1 & iw])))
    ka = pd.DataFrame({"d": D[arm & iw], "a": Ad[arm & iw]}); kc = pd.DataFrame({"d": D[c2 & iw], "a": Ad[c2 & iw]}).drop_duplicates()
    hit = ka.merge(kc.assign(h=1), on=["d", "a"], how="left").h.fillna(0)
    cnt[f"{w}|overlap"] = {"days_with_arm_and_c1": both1, "arm_cells_day_Adec": int(len(ka.drop_duplicates())),
                           "cells_with_c2": int(len(ka.drop_duplicates().merge(kc, on=["d", "a"]))), "arm_rows_with_c2_cell": int(hit.sum())}
C["counts"] = cnt
for k, v in cnt.items():
    log(k, v)
C["prev_Z_codes_of_arm_DECIDE"] = {k: int(v) for k, v in pd.Series(pTZ[arm & bk.in_window(idx, *W["DECIDE_2022_26"])]).value_counts().items()}
log("arm prev Z codes", C["prev_Z_codes_of_arm_DECIDE"])

# 6. verdict
ok_ = (C["match_rate_A_rows_by_year"].get("2023", 0) >= 0.95 and min(v["A"] for k, v in C["L500_coverage_by_year"].items() if k >= "2022") >= 0.8
       and C["candle_consistency"]["T_green"] >= 0.99 and C["candle_consistency"]["Z_red_excl_Z7"] >= 0.99 and C["candle_consistency"]["Z7_doji"] >= 0.99
       and cnt["DECIDE_2022_26|arm"]["days"] >= 200 and cnt["DECIDE_2022_26|arm"]["tickers"] >= 100)
C["status"] = "PASS" if ok_ else "FAIL"
json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("CONTRACT", C["status"])
