"""BREAK_HOLD_V1 — calibration of the 🧩 Struct "fake chance" chip (DISPLAY ONLY; user 2026-12-11: "🧩 Struct რიგში").
A break = ▭ box exit (FAKE_BREAK_V1 exits_real, app box_causal) or a swing-level break (PIVOT_LTF_V1: close beyond the last
3-3 pivot high / low). fake = a close back across the level within 5 sessions (box: back inside [floor, ceil]; swing: back
across P). The chip shows P(fake):
  day t   (break day, after the close):  kind × dir × dist quintile × late-push quintile
  day t+1 (after 10:30):                 … × next-morning first-hour tercile
late push = Σ sign·z of vol_last_hour(+) vol_first_hour(−) last_hour(+) first_hour(−) t_extreme(+) max_beyond(−),
z with FROZEN per kind×dir mean / sd (not within cell, so the live code can reproduce it).
Fit 2004-21; 2022-26 = out-of-sample calibration check (reliability by decile, Brier vs base / dist-only). Small cells are
shrunk to their parent (m = 50). Writes break_hold_model.json + calib.json here (copied to backend/data by hand after review).
RUN 1 (2026-12-11): OOS the late-push quintile added ≈ 0 over distance (day ≈ dist skill in all 4 groups; within-distance
late gradient ±5 pp 2004-12 → ±1-2 pp 2022-26, vol_last_hour +0.39 sd shift). So the LIVE chip uses p_dist (day t) and
p_dist_morning = dist × morning tercile (t+1); p_day / p_morning stay in the file for the record only.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/break_hold_v1/calib.py"""
import json, os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
FE = {"vol_last_hour": 1, "vol_first_hour": -1, "last_hour": 1, "first_hour": -1, "t_extreme": 1, "max_beyond": -1}
FIT_HI, OOS_LO, M = "2021-12-31", "2022-01-03", 50.0

# ── swing breaks: label from Book21 closes (rows = Book21 rows, see pivot_ltf_v1/events.py)
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-10-28"); c = np.asarray(bk.c, float); E_ = bk.ends_of; n = bk.n
S = pd.read_parquet(f"{RO}/pivot_ltf_v1/data/events.parquet")
r = S.row.to_numpy(np.int64); upv = S.up.to_numpy(bool); P = S.P.to_numpy(float)
assert (bk.D[r] == S.d.to_numpy()).all(), "swing rows do not align with Book21"
k = np.full(len(S), 99); ok5 = np.zeros(len(S), bool)
for i in range(len(S)):
    t = r[i]; ok5[i] = t + 5 < E_[t]
    for j in range(1, 6):
        if t + j >= E_[t]: break
        if (c[t + j] <= P[i]) if upv[i] else (c[t + j] >= P[i]): k[i] = j; break
S["fake"] = (k <= 5).astype(float); S["matured"] = ok5 | (k <= 5); S["kind"] = "sw"
log("swing events", len(S), "| matured", int(S.matured.sum()))
# ── box exits: label k from exits_real (computed on the ticker's own bars, k ≤ 5 = back inside the box)
X = pd.read_parquet(f"{RO}/fake_break_v1/data/exits_real.parquet"); X["key"] = X.sym.astype(str) + "|" + X.d
F = pd.read_parquet(f"{RO}/fake_break_ltf_v2/data/features.parquet")
B = X.merge(F, on="key", how="inner"); B["fake"] = (B.k <= 5).astype(float); B["matured"] = True; B["kind"] = "box"
log("box exits with 15m", len(B), "of", len(X))
cols = ["kind", "up", "d", "sym", "dist", "fake", "matured", "nbins", "basis", "NEXT_first_hour"] + list(FE)
A = pd.concat([S[cols], B[cols]], ignore_index=True)
A = A[(A.nbins >= 20) & (np.abs(np.log(A.basis)) < 0.02) & A.matured & A[list(FE)].notna().all(axis=1) & np.isfinite(A.dist)].reset_index(drop=True)
log("universe", A.groupby(["kind", "up"]).size().to_dict())

model = {"version": "BREAK_HOLD_V1", "fit": f"2004-01-02..{FIT_HI}", "features": FE, "shrink_m": M, "groups": {}}
out = {}
for (kind, up), G in A.groupby(["kind", "up"]):
    gk = f"{kind}_{'up' if up else 'down'}"
    fit = G[G.d <= FIT_HI].copy(); oos = G[G.d >= OOS_LO].copy()
    mu = {f: float(fit[f].mean()) for f in FE}; sd = {f: float(fit[f].std()) for f in FE}
    late = lambda Z: sum(sg * (Z[f] - mu[f]) / sd[f] for f, sg in FE.items())
    fit["late"] = late(fit); oos["late"] = late(oos)
    dq = np.quantile(fit.dist, [.2, .4, .6, .8]).tolist(); lq = np.quantile(fit.late, [.2, .4, .6, .8]).tolist()
    mq = np.nanquantile(fit.NEXT_first_hour, [1 / 3, 2 / 3]).tolist()
    for Z in (fit, oos):
        Z["dq"] = np.digitize(Z.dist, dq); Z["lq"] = np.digitize(Z.late, lq)
        Z["mt"] = np.where(Z.NEXT_first_hour.notna(), np.digitize(Z.NEXT_first_hour.fillna(0), mq), -1)
    base = float(fit.fake.mean())
    t_d = fit.groupby("dq").fake.agg(["sum", "size"])
    p_d = {int(a): float((s + M * base) / (m_ + M)) for a, (s, m_) in t_d.iterrows()}
    t_dl = fit.groupby(["dq", "lq"]).fake.agg(["sum", "size"])
    p_dl = {f"{a}{b}": float((s + M * p_d[int(a)]) / (m_ + M)) for (a, b), (s, m_) in t_dl.iterrows()}
    t_dlm = fit[fit.mt >= 0].groupby(["dq", "lq", "mt"]).fake.agg(["sum", "size"])
    p_dlm = {f"{a}{b}{cc}": float((s + M * p_dl[f"{a}{b}"]) / (m_ + M)) for (a, b, cc), (s, m_) in t_dlm.iterrows()}
    t_dm = fit[fit.mt >= 0].groupby(["dq", "mt"]).fake.agg(["sum", "size"])
    p_dm = {f"{a}{cc}": float((s + M * p_d[int(a)]) / (m_ + M)) for (a, cc), (s, m_) in t_dm.iterrows()}
    model["groups"][gk] = {"mu": mu, "sd": sd, "dist_cuts": dq, "late_cuts": lq, "morning_cuts": mq, "base": base,
                           "p_dist": p_d, "p_dist_morning": p_dm, "p_day": p_dl, "p_morning": p_dlm, "min_cell_dm": int(t_dm["size"].min()),
                           "n_fit": int(len(fit)), "min_cell_day": int(t_dl["size"].min()), "min_cell_morning": int(t_dlm["size"].min())}

    def pred(Z, lvl):
        if lvl == "base": return np.full(len(Z), base)
        if lvl == "dist": return Z.dq.map(p_d).to_numpy(float)
        if lvl == "dm": return np.array([p_dm.get(f"{a}{cc}", p_d[a]) if cc >= 0 else np.nan for a, cc in zip(Z.dq, Z.mt)])
        if lvl == "day": return np.array([p_dl.get(f"{a}{b}", p_d[a]) for a, b in zip(Z.dq, Z.lq)])
        return np.array([p_dlm.get(f"{a}{b}{cc}", p_dl.get(f"{a}{b}", p_d[a])) if cc >= 0 else np.nan for a, b, cc in zip(Z.dq, Z.lq, Z.mt)])
    res = {"n_fit": int(len(fit)), "n_oos": int(len(oos)), "base_fit": round(base * 100, 1), "base_oos": round(float(oos.fake.mean()) * 100, 1)}
    for lvl in ("base", "dist", "day", "dm", "morning"):
        p = pred(oos, lvl); y = oos.fake.to_numpy(float); m = np.isfinite(p)
        br = float(np.mean((p[m] - y[m]) ** 2)); brb = float(np.mean((base - y[m]) ** 2))
        bins = pd.qcut(pd.Series(p[m]).rank(method="first"), 10, labels=False) if m.sum() >= 100 and lvl != "base" else None
        rel = None
        if bins is not None:
            R = pd.DataFrame({"p": p[m], "y": y[m], "b": bins.to_numpy()}).groupby("b").agg(p=("p", "mean"), y=("y", "mean"), n=("y", "size"))
            rel = {"pred": (R.p * 100).round(1).tolist(), "actual": (R.y * 100).round(1).tolist(), "max_abs_err_pp": round(float((R.p - R.y).abs().max() * 100), 1),
                   "spread_actual_pp": round(float((R.y.iloc[-1] - R.y.iloc[0]) * 100), 1)}
        yr = {}
        for yy in sorted(set(oos.d.str[:4])):
            mm = m & (oos.d.str[:4] == yy).to_numpy()
            if mm.sum() > 50: yr[yy] = round((1 - np.mean((p[mm] - y[mm]) ** 2) / np.mean((base - y[mm]) ** 2)) * 100, 2)
        res[lvl] = {"n": int(m.sum()), "brier": round(br, 4), "skill_vs_base_pct": round((1 - br / brb) * 100, 2), "skill_by_year_pct": yr, "reliability": rel}
    out[gk] = res; log(gk, json.dumps(res, ensure_ascii=False))
json.dump(model, open(f"{H}/break_hold_model.json", "w"), indent=1)
json.dump(out, open(f"{H}/calib.json", "w"), indent=1, ensure_ascii=False)
log("done")
