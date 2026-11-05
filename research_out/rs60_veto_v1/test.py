"""RS60_VETO_V1 — the sealed historical test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/rs60_veto_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from analytics.n44_why import default_signals
from book2 import verdict_v2, block_bound, day_bound

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = 0.05
st = Store.get(); days = np.asarray(st.days); D = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
A = np.asarray(st.Akind["book60"], np.float64); M = np.asarray(st.Mkind["book60"]); ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)
rs = np.asarray(st.dense_arr("C:rs")); r60 = np.asarray(st.dense_arr("P:ret60")); r20 = np.asarray(st.dense_arr("P:ret20"))
band = np.asarray(st.dense_arr("C:band")); spy = np.asarray(st.dense_arr("C:spy"))
SIG = default_signals(); log("setups", len(SIG))
rows_all = np.unique(np.concatenate([st.atom_rows(s) for s in SIG])); rows_all = rows_all[ok[rows_all] & (r60[rows_all] >= 0) & (rs[rows_all] >= 0)]


def win(rows, lo_s, hi_s):
    lo, hi = np.searchsorted(days, lo_s), np.searchsorted(days, hi_s, side="right")
    return rows[(day[rows] >= lo) & (day[rows] < hi) & (M[rows] < hi)]


def xs(rows, rsv=1, arm_q=(4,), base_q=(0, 1, 2, 3)):
    """x per arm fire = A − mean A of the same day's base fires (same rs value)."""
    r = rows[rs[rows] == rsv]; arm = r[np.isin(r60[r], arm_q)]; base = r[np.isin(r60[r], base_q)]
    n = np.bincount(day[base], minlength=D); s = np.bincount(day[base], A[base], D); bm = np.where(n > 0, s / np.maximum(n, 1), np.nan)
    x = A[arm] - bm[day[arm]]; k = np.isfinite(x)
    return x[k], arm[k]


def summ(x, arm):
    if len(x) == 0:
        return {"n": 0}
    d = days[day[arm]]
    return {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "days": int(len(np.unique(d))),
            "tickers": int(len(np.unique(tid[arm]))), "block_bound": round(block_bound(x, d, ALPHA, -1), 3), "day_bound": round(day_bound(x, d, ALPHA, -1), 3)}


res = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "setups": SIG}
rM, rV = win(rows_all, *W["MINE"]), win(rows_all, *W["VERIFY"])
xM, aM = xs(rM); xV, aV = xs(rV)
res["MINE"], res["VERIFY"] = summ(xM, aM), summ(xV, aV); log("MINE", res["MINE"]); log("VERIFY", res["VERIFY"])
stop = not (xM.mean() <= -0.25); res["first_test"] = {"MINE_mean": round(float(xM.mean()), 3), "STOP": bool(stop)}
x = np.r_[xM, xV]; arm = np.r_[aM, aV]; d = days[day[arm]]
v = verdict_v2(x, d, tid[arm], ALPHA, mine_sign=float(xM.mean()), side=-1)
if v["verdict"] == "SUPPORTED" and not (xV.mean() < 0):
    v["verdict"] = "WEAK" if (x.mean() <= -0.3 and v["day_bound"] < 0) else "NULL"
res["pooled"] = v; res["verdict"] = "STOP" if stop else v["verdict"]; log("verdict", res["verdict"], v)
# ── descriptive ──
rP = np.r_[rM, rV]; desc = {}
desc["yearly"] = pd.Series(x).groupby(d.astype("U4")).mean().round(3).to_dict()
xb, ab = xs(rP, rsv=0); desc["rs_broken_mirror"] = summ(xb, ab)
r1 = rP[rs[rP] == 1]; n_ = np.bincount(day[r1], minlength=D); s_ = np.bincount(day[r1], A[r1], D); dm = np.where(n_ > 0, s_ / np.maximum(n_, 1), np.nan)
desc["ladder_rs_intact_vs_day_mean"] = {f"q{q + 1}": round(float(np.nanmean(A[r1[r60[r1] == q]] - dm[day[r1[r60[r1] == q]]])), 3) for q in range(5)}
desc["ladder_rs_broken_vs_day_mean"] = {}
r0 = rP[rs[rP] == 0]; n0 = np.bincount(day[r0], minlength=D); s0 = np.bincount(day[r0], A[r0], D); dm0 = np.where(n0 > 0, s0 / np.maximum(n0, 1), np.nan)
desc["ladder_rs_broken_vs_day_mean"] = {f"q{q + 1}": round(float(np.nanmean(A[r0[r60[r0] == q]] - dm0[day[r0[r60[r0] == q]]])), 3) for q in range(5)}
per = {}
for S in SIG:
    rr = np.intersect1d(st.atom_rows(S), rP); xx, aa = xs(rr)
    if len(xx) >= 100:
        per[S] = {"n": int(len(xx)), "mean": round(float(xx.mean()), 3), "days": int(len(np.unique(day[aa])))}
desc["per_setup"] = per
desc["bands"] = {b: summ(x[band[arm] == i], arm[band[arm] == i]) for i, b in enumerate(["<$21", "$21-89", ">=$89"])}
desc["spy"] = {str(k): round(float(x[spy[arm] == k].mean()), 3) for k in range(4) if (spy[arm] == k).sum() >= 100}
desc["arm_share_of_rs_intact"] = round(float(len(arm) / max((rs[rP] == 1).sum(), 1)), 3)
desc["arm_with_ret20_q5_share"] = round(float((r20[arm] == 4).mean()), 3)
desc["arm_without_ret20_q5"] = summ(x[r20[arm] != 4], arm[r20[arm] != 4])
# x0.5 sizing lift over ALL fires (any rs), per day
w = np.where((rs[rP] == 1) & (r60[rP] == 4), 0.5, 1.0); dd_ = day[rP]
nn = np.bincount(dd_, minlength=D); sa = np.bincount(dd_, A[rP], D); sw = np.bincount(dd_, w, D); swa = np.bincount(dd_, w * A[rP], D)
lift = np.where(nn > 0, swa / np.maximum(sw, 1e-9) - sa / np.maximum(nn, 1), np.nan); vd = np.isfinite(lift)
desc["x05_lift_per_day"] = {"mean": round(float(lift[vd].mean()), 3), "block_lower": round(block_bound(lift[vd], days[vd], ALPHA, +1), 3),
                            "yearly": pd.Series(lift[vd]).groupby(days[vd].astype("U4")).mean().round(3).to_dict()}
# HOLDOUT 2022-26 on prod codes
ep = [n for n in st.meta["names"] if n.startswith("EDGEP:")]
rH = np.unique(np.concatenate([st.atom_rows(n) for n in ep])); rH = rH[ok[rH] & (r60[rH] >= 0) & (rs[rH] >= 0)]
rH = win(rH, "2022-01-03", str(days[-1])); xh, ah = xs(rH)
desc["HOLDOUT_2022_26_prod"] = {**summ(xh, ah), "yearly": pd.Series(xh).groupby(days[day[ah]].astype("U4")).mean().round(3).to_dict()}
res["descriptive"] = desc
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done")
