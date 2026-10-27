"""PHYS_VOL7_LADDERS_V1 — 15 ladders on 20 years, Protocol v2 (spec.json). Needs features.parquet (build_features.py).
usage: backend/.venv/bin/python research_out/phys_vol7_ladders_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd
from scipy.stats import spearmanr
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 15; NB, MB = 5000, 20; AC, AG = 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K), 0.05 / (FZ["GLOBAL_LEDGER_K"] + K)

Bk = Book2(seed=20261202, first="2004-01-02", last="2020-12-31")
F = pd.read_parquet(f"{H}/features.parquet")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
F["i"] = pos.reindex(pd.MultiIndex.from_arrays([F.ticker, F.d])).to_numpy(); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]]; ix = F.i.to_numpy(); F["x"] = Bk.A2[ix]; F = F[np.isfinite(F.x)].reset_index(drop=True); ix = F.i.to_numpy()
he = Bk.horizon_end[ix]; D = Bk.D[ix]
F["win"] = np.where((D >= W["MINE"][0]) & (he <= W["MINE"][1]), "M", np.where((D >= W["VERIFY"][0]) & (he <= W["VERIFY"][1]), "V", ""))
F = F[F.win != ""].reset_index(drop=True); F["d"] = Bk.D[F.i.to_numpy()]; F["y"] = F.d.str[:4]; F["tk"] = Bk.tk[F.i.to_numpy()]
log("bars in purged windows", F.win.value_counts().to_dict())
mid = F.mr.between(2, 4)
L = {"V1_mr_top": (F.mr == 6, mid, -1), "V2_mr_bottom": (F.mr == 0, mid, -1), "V3_sigma": (F.sg == 6, F.sg == 0, 0),
     "V4_consensus": ((F.sg - F.mr) >= 2, (F.mr - F.sg) >= 2, 0),
     "P1_R": (F.r == 2, F.r == 0, 0), "P2_C": (F.c == 2, F.c == 0, 0), "P3_H": (F.h == 2, F.h == 0, 0), "P4_M": (F.m == 2, F.m == 0, 0),
     "P5_E": (F.e == 2, F.e == 0, 0), "P6_E_release": (F.estar & (F.e >= 0), ~F.estar & (F.e >= 0), 0),
     "P7_K": (F.k == 2, F.k == -2, 0), "P8_S": (F.s == 2, F.s == -2, 0), "P9_regime": (F.reg == 1, F.reg == 0, 0),
     "P10_AD": (F.ad, ~F.ad, 0), "P11_gap": (F.gap == 3, F.gap == 0, 0)}
RUNGS = {"V1_mr_top": ("mr", range(0, 7)), "V3_sigma": ("sg", range(0, 7)), "P1_R": ("r", range(3)), "P2_C": ("c", range(3)), "P3_H": ("h", range(3)),
         "P4_M": ("m", range(3)), "P5_E": ("e", range(3)), "P7_K": ("k", range(-2, 3)), "P8_S": ("s", (-2, -1, 1, 2)), "P11_gap": ("gap", range(4))}
days = np.unique(F.d[F.win == "V"]); BW = None
rng = np.random.default_rng(20261202)
BW = np.zeros((NB, len(days)))
for b in range(NB):
    i = 0
    while i < len(days):
        s0 = rng.integers(len(days)); Lb = rng.geometric(1 / MB); kk = min(Lb, len(days) - i); np.add.at(BW[b], (s0 + np.arange(kk)) % len(days), 1.0); i += kk
log("block weights ready")
R = {"seal": SEAL, "alphas": {"claimed": 0.05 / K, "unclaimed_each_side": 0.05 / (2 * K), "confirmatory": AC, "global": AG}, "ladders": {}, "rungs": {}}
V = (F.win == "V").to_numpy(); Mw = (F.win == "M").to_numpy(); di = np.searchsorted(days, F.d.to_numpy()); xv = F.x.to_numpy()
for nm, (hi, lo, claim) in L.items():
    hi = hi.to_numpy() if hasattr(hi, "to_numpy") else hi; lo = lo.to_numpy() if hasattr(lo, "to_numpy") else lo
    hv, lv = hi & V, lo & V
    S1 = np.bincount(di[hv], xv[hv], len(days)); N1 = np.bincount(di[hv], None, len(days)).astype(float)
    S0 = np.bincount(di[lv], xv[lv], len(days)); N0 = np.bincount(di[lv], None, len(days)).astype(float)
    est = S1.sum() / N1.sum() - S0.sum() / N0.sum()
    with np.errstate(invalid="ignore", divide="ignore"):
        bb = (BW @ S1) / (BW @ N1) - (BW @ S0) / (BW @ N0)
    sg = claim if claim != 0 else (1 if est >= 0 else -1); a = 0.05 / K if claim != 0 else 0.05 / (2 * K)
    q = lambda al: float(np.nanpercentile(bb, 100 * al if sg > 0 else 100 * (1 - al)))
    mine = float(xv[hi & Mw].mean() - xv[lo & Mw].mean())
    yh = pd.Series(xv[hi]).groupby(F.y.to_numpy()[hi]).mean(); yl = pd.Series(xv[lo]).groupby(F.y.to_numpy()[lo]).mean(); yy = (yh - yl).dropna()
    vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = (sg * vy).clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    days_hi = int(np.unique(di[hv]).size); days_lo = int(np.unique(di[lv]).size); tick_hi = int(F.tk.to_numpy()[hv].astype(str).size and pd.unique(F.tk.to_numpy()[hv]).size)
    rec = {"claim": claim, "direction_tested": sg, "verify": round(float(est), 3), "mine": round(mine, 3), "block_bound_corr": round(q(a), 3), "block_bound_95": round(q(0.05), 3),
           "clears_confirmatory": bool(sg * q(AC if claim else AC / 2) > 0), "years_sign_2004_2020": f"{int((sg * yy > 0).sum())}/{len(yy)}",
           "worst_year_signed": round(float((sg * yy).min()), 3), "max_verify_year_share": round(share, 3), "n_hi_V": int(hv.sum()), "n_lo_V": int(lv.sum()),
           "days_hi_V": days_hi, "days_lo_V": days_lo, "tickers_hi_V": tick_hi, "share_hi": round(float(hi.mean()), 4), "years": yy.round(2).to_dict()}
    ok = (sg * est >= 0.5 and sg * rec["block_bound_corr"] > 0 and sg * mine > 0 and int((sg * yy > 0).sum()) >= 12 and min(days_hi, days_lo) >= 200
          and tick_hi >= 100 and share <= 0.25 and (claim == 0 or sg == claim))
    rec["verdict"] = "SUPPORTED" if ok else ("WEAK" if (sg * est >= 0.25 and sg * rec["block_bound_95"] > 0 and (claim == 0 or est * claim > 0)) else "NULL")
    R["ladders"][nm] = rec; log(nm, {k: v for k, v in rec.items() if k != "years"})
for nm, (col, rungs) in RUNGS.items():
    out = {}
    for w in ("M", "V"):
        g = F[F.win == w].groupby(col).x.agg(["mean", "size"]); g = g[g.index.isin(list(rungs))]
        out[w] = {int(k): [round(float(v["mean"]), 3), int(v["size"])] for k, v in g.iterrows()}
        out[f"{w}_spearman"] = round(float(spearmanr(g.index, g["mean"]).statistic), 3) if len(g) > 2 else None
    R["rungs"][nm] = out
dq = (F.vmed20 < 1000) | (F.vratio > 100); m6 = (F.mr == 6) & V
R["V1_data_quality"] = {"m6_verify_flagged_share": round(float(dq[m6].mean()), 4), "m6_clean_verify": round(float(F.x[m6 & ~dq].mean()), 3),
                        "m6_flagged_verify": round(float(F.x[m6 & dq].mean()), 3) if (m6 & dq).sum() else None, "mid_verify": round(float(F.x[mid & V].mean()), 3)}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("rungs", R["rungs"]); log("V1 data quality", R["V1_data_quality"]); log("done", {k: v["verdict"] for k, v in R["ladders"].items()})
