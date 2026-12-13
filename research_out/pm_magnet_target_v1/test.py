"""PM_MAGNET_TARGET_V1 — the sealed test. usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/pm_magnet_target_v1/test.py <seal16>"""
import os, sys, json, hashlib, time, glob
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; S_ = 0.0015
X = pd.concat([pd.read_parquet(p, columns=["key", "d", "t_onh", "t_onl", "cl"]) for p in sorted(glob.glob(f"{RO}/day_stats_map_v1/data/days_*.parquet"))], ignore_index=True)
X["d"] = X.d.astype(str)
OUT = {"seal": SEAL}

# ---------- A ----------
A = pd.read_parquet(f"{H}/data/a_days.parquet").merge(X, on=["key", "d"], how="left")
up = (A.on_h - A.op).to_numpy(); dn = (A.op - A.on_l).to_numpy(); atr = A.A.to_numpy()
ok = (up >= 0.05 * atr) & (dn >= 0.05 * atr) & (up != dn)
A = A[ok].reset_index(drop=True); up, dn = up[ok], dn[ok]
long_ = up < dn
near = np.where(long_, up, dn); far = np.where(long_, dn, up)
t_tp = np.where(long_, A.t_onh.astype("float").to_numpy(), A.t_onl.astype("float").to_numpy())
t_sl = np.where(long_, A.t_onl.astype("float").to_numpy(), A.t_onh.astype("float").to_numpy())
tp_hit = np.isfinite(t_tp); sl_hit = np.isfinite(t_sl)
win = tp_hit & (~sl_hit | (t_tp < t_sl)); loss = sl_hit & (~tp_hit | (t_sl <= t_tp)); neither = ~win & ~loss
sgn = np.where(long_, 1.0, -1.0)
gross = np.where(win, near / far, np.where(loss, -1.0, sgn * (A.cl.to_numpy() - A.op.to_numpy()) / far))
cost05 = 2 * 0.0005 * A.op.to_numpy() / far; cost15 = 2 * 0.0015 * A.op.to_numpy() / far
R05 = gross - cost05; R15 = gross - cost15
A["R"] = R05; A["yr"] = A.d.str[:4].astype(int)
A["win"] = np.select([(A.d >= W["MINE"][0]) & (A.d <= W["MINE"][1]), (A.d >= W["VERIFY"][0]) & (A.d <= W["VERIFY"][1]), (A.d >= W["PROD"][0]) & (A.d <= W["PROD"][1])], ["MINE", "VERIFY", "PROD"], "")
geo = far / (near + far)
res = {"n": int(len(A)), "long_share_%": round(100 * float(long_.mean()), 1)}
for w in ("MINE", "VERIFY", "PROD"):
    m = (A.win == w).to_numpy()
    resolved = m & ~neither
    res[w] = {"n": int(m.sum()), "E_R_cost05": round(float(R05[m].mean()), 4), "E_R_cost15": round(float(R15[m].mean()), 4), "E_R_gross": round(float(gross[m].mean()), 4),
              "median_R": round(float(np.median(R05[m])), 3), "P_near_first_given_resolved_%": round(100 * float(win[resolved].mean()), 1),
              "geometry_gamblers_ruin_%": round(100 * float(geo[resolved].mean()), 1), "neither_%": round(100 * float(neither[m].mean()), 1),
              "long_E_R": round(float(R05[m & long_].mean()), 4), "short_E_R": round(float(R05[m & ~long_].mean()), 4)}
res["first_test_MINE"] = res["MINE"]["E_R_cost05"]; res["STOP"] = bool(not (res["first_test_MINE"] >= 0.03))
dec = A.win.isin(["MINE", "VERIFY"]).to_numpy()
res["verdict"] = {"verdict": "NULL (first-test STOP)"} if res["STOP"] else verdict_v3(R05[dec], R05[dec], A.d.to_numpy()[dec], A.series.to_numpy()[dec], ALPHA, side=1, bar=0.05)
ratio = pd.cut(near / far, [0, 0.25, 0.5, 0.75, 1.0])
res["by_near_far_ratio_2004_21"] = {str(k): {"n": int(len(g)), "E_R": round(float(R05[g.index][dec[g.index]].mean()), 4),
                                             "P_win_resolved_%": round(100 * float(win[g.index][dec[g.index] & ~neither[g.index]].mean()), 1),
                                             "geometry_%": round(100 * float(geo[g.index][dec[g.index] & ~neither[g.index]].mean()), 1)} for k, g in pd.Series(np.arange(len(A))).groupby(ratio, observed=True)}
OUT["HA"] = res; log("HA", {k: res[k] for k in ("first_test_MINE", "STOP")}, res["verdict"].get("verdict"))

# ---------- B ----------
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D.astype(str)
Bs = pd.read_parquet(f"{H}/data/b_signals.parquet")
r1 = Bs.row1.to_numpy(); ser = bk.B.series.astype(str).to_numpy()[r1]; sym = bk.B.sym.astype(str).to_numpy()[r1]
Xi = X.set_index(["key", "d"]).t_onh
t1 = Xi.reindex(pd.MultiIndex.from_arrays([ser, D[r1]])).to_numpy(dtype=float)
t2 = Xi.reindex(pd.MultiIndex.from_arrays([sym, D[r1]])).to_numpy(dtype=float)
touch = np.isfinite(np.where(np.isfinite(t1), t1, t2))
b = Bs.row_b.to_numpy(); RB = bk.R2[b]
part = (Bs.on_h_B.to_numpy() > Bs.o1.to_numpy()) & touch
leg = (Bs.on_h_B.to_numpy() / (Bs.o1.to_numpy() * (1 + S_)) - 1 - S_) * 100
res_b = np.where(part, 0.5 * leg + 0.5 * RB, RB); dlt = res_b - RB
okb = np.isfinite(RB)
wb = {k: bk.in_window(b, *v) for k, v in W.items()}
Bs["win"] = np.select([wb["MINE"], wb["VERIFY"], wb["PROD"]], ["MINE", "VERIFY", "PROD"], "")


def fw(mask):
    fam = Bs.family.to_numpy()[mask]; cnt = pd.Series(fam).map(pd.Series(fam).value_counts()).to_numpy(float); w = 1.0 / cnt; return w / w.mean()


rb_ = {"n": int(okb.sum()), "partial_share_%": round(100 * float(part[okb].mean()), 1)}
for w in ("MINE", "VERIFY", "PROD"):
    m = okb & (Bs.win == w).to_numpy()
    rb_[w] = round(float((dlt[m] * fw(m)).mean()), 3) if m.any() else None
    rb_[w + "_unweighted"] = round(float(dlt[m].mean()), 3) if m.any() else None
rb_["first_test_MINE"] = rb_["MINE"]; rb_["STOP"] = bool(not (rb_["MINE"] >= 0.10))
decb = okb & Bs.win.isin(["MINE", "VERIFY"]).to_numpy()
if not rb_["STOP"]:
    ww = fw(decb); rb_["verdict"] = verdict_v3(dlt[decb] * ww, dlt[decb] * ww, D[b][decb], Bs.ticker.to_numpy()[decb], ALPHA, side=1)
else:
    rb_["verdict"] = {"verdict": "NULL (first-test STOP)"}
rb_["partial_leg_mean_%"] = round(float(leg[decb & part].mean()), 3); rb_["book_leg_mean_on_partial_signals_%"] = round(float(RB[decb & part].mean()), 3)
OUT["HB"] = rb_; log("HB", {k: rb_[k] for k in ("MINE", "VERIFY", "PROD", "STOP")}, rb_["verdict"].get("verdict"))
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)[:5000]); log("done")
