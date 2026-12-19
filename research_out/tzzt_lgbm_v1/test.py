"""TZZT_LGBM_V1 — sealed test. usage (repo root):
    taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/tzzt_lgbm_v1/test.py <seal16> > research_out/tzzt_lgbm_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path[:0] = [f"{RO}/tzzt_reclaim_v1"]
import numpy as np, pandas as pd, scipy.sparse as sp, lightgbm as lgb
from sklearn.metrics import roc_auc_score
from tzzt_frame import build
from book2 import verdict_v3
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; SEED = SPEC["seed"]
for k, v in SPEC["data"]["sha16"].items():
    assert hashlib.sha256(open(f"{H}/data/{k}", "rb").read()).hexdigest()[:16] == v, f"{k} changed"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
r3 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 3)
X = build(); bk, n, D, tk, isT, M = X["bk"], X["n"], X["D"], X["tk"], X["isT"], X["M"]
R2 = bk.R2; fin = np.isfinite(R2)
ev = pd.read_parquet(f"{H}/data/events.parquet").row.to_numpy(np.int64)
assert np.array_equal(ev, np.flatnonzero(M["arm"] | M["noreclaim"])), "event rows differ from the frame"
days_u, di = np.unique(D, return_inverse=True); aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
cell = di.astype(np.int64) * 100 + bk.band.astype(np.int64) * 10 + aq
ctrl = X["U"] & fin & isT & ~(M["arm"] | M["noreclaim"])
cm = pd.Series(R2[ctrl]).groupby(cell[ctrl]).mean()
x = R2[ev] - pd.Series(cell[ev]).map(cm).to_numpy(float); r = R2[ev]; d = D[ev]; t_ = tk[ev]; y = (x > 0).astype(int)
WIN = {w: bk.in_window(ev, *SPEC["windows"][w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
ok = np.isfinite(x)
CX = np.load(f"{H}/data/code_X.npy").astype(np.float32); SX = sp.load_npz(f"{H}/data/sig_X.npz").tocsr(); cols = json.load(open(f"{H}/data/sig_cols.json"))
ccols = ["c_t3", "c_t2", "c_t1", "c_t0", "reclaim", "band", "atr_q"]
import re
keep = np.array([not re.search(r"(EDGE|x_edge|uf_edge|sig_best|best_sig|uf_comp)", c_, re.I) for c_ in cols])
assert (~keep).sum() == 91, (~keep).sum()
SX = SX[:, np.flatnonzero(keep)]; cols = [c_ for c_, k_ in zip(cols, keep) if k_]
XA = sp.hstack([sp.csr_matrix(CX), SX]).tocsr(); names = ccols + cols
tr = WIN["MINE"] & ok
log("events", len(ev), "train MINE", int(tr.sum()), "VERIFY", int((WIN["VERIFY"] & ok).sum()), "HOLDOUT", int((WIN["HOLDOUT"] & ok).sum()), "features", XA.shape[1])
P = dict(SPEC["model"]["params"])


def fit_score(Xm, cat):
    m = lgb.LGBMClassifier(**P, random_state=SEED, n_jobs=4, verbose=-1)
    m.fit(Xm[tr], y[tr], categorical_feature=cat)
    return m, m.predict_proba(Xm)[:, 1]


model, s = fit_score(XA, [0, 1, 2, 3])
_, s_code = fit_score(sp.csr_matrix(CX), [0, 1, 2, 3])
_, s_sig = fit_score(SX, "auto")
log("models fitted")


def pick(w, sc):
    m = WIN[w] & ok
    df = pd.DataFrame({"d": d[m], "s": sc[m], "i": np.flatnonzero(m)})
    cnt = df.groupby("d").s.transform("size"); df = df[cnt >= 5]
    df["pr"] = df.groupby("d").s.rank(pct=True); df["q"] = np.ceil(df.pr * 5).clip(1, 5).astype(int)
    return df


def V(idx, val):
    return verdict_v3(r[idx], val[idx], d[idx], t_[idx], ALPHA, side=+1)


KEEP = ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "mkt_median", "block_bound", "day_bound", "years_sign", "max_year_share", "works_in", "against_in", "verdict")
OUT = {"name": SPEC["name"], "seal": SEAL, "H1": {}, "H2": {}, "descriptive": {}}
for w in ("VERIFY", "HOLDOUT"):
    df = pick(w, s); top = df[df.pr > 0.8]
    z = np.full(len(ev), np.nan)
    rest = df[df.pr <= 0.8].groupby("d").i.apply(lambda ii: np.nanmean(x[ii.to_numpy()]))
    z[top.i.to_numpy()] = x[top.i.to_numpy()] - top.d.map(rest).to_numpy(float)
    ti = top.i.to_numpy()
    OUT["H1"][w] = {k: V(ti, x).get(k) for k in KEEP}; OUT["H2"][w] = {k: V(ti[np.isfinite(z[ti])], z).get(k) for k in KEEP}
    log("H1", w, OUT["H1"][w]); log("H2", w, OUT["H2"][w])
ft = OUT["H1"]["VERIFY"]["mkt_mean"]; OUT["first_test"] = {"H1_VERIFY_TOP_mean": ft, "threshold": FT, "stop": bool(ft is None or ft < FT)}


def decide(h):
    v = OUT[h]["VERIFY"]; ys = v.get("years_sign") or "0/0"; a = int(ys.split("/")[0])
    vv = v.get("verdict") or "NULL"
    if vv.startswith("SUPPORTED") and a < 6:
        vv = "WEAK (years < 6/9)" if (v.get("day_bound") or 0) > 0 else "NULL"
    return vv


if OUT["first_test"]["stop"]:
    OUT["verdict"] = {"H1": "NULL (STOPPED by the first test)", "H2": "not tested (STOP) — descriptive only", "k_pass": 0}
else:
    v1, v2 = decide("H1"), decide("H2"); OUT["verdict"] = {"H1": v1, "H2": v2, "k_pass": int(v1.startswith("SUPPORTED")) + int(v2.startswith("SUPPORTED"))}
log("first test", OUT["first_test"], "VERDICT", OUT["verdict"])
DS = OUT["descriptive"]
for nm, sc in (("ALL", s), ("CODE_only", s_code), ("SIG_only", s_sig)):
    DS[nm] = {}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        m = WIN[w] & ok
        auc = roc_auc_score(y[m], sc[m]) if m.sum() > 100 else None
        if w == "MINE":
            DS[nm][w] = {"auc_in_sample": r3(auc)}; continue
        df = pick(w, sc)
        lad = {int(q): {"n": int(len(g)), "x": r3(np.nanmean(x[g.i.to_numpy()])), "win_raw": r3(np.mean(r[g.i.to_numpy()] > 0) * 100)} for q, g in df.groupby("q")}
        DS[nm][w] = {"auc": r3(auc), "ladder_x_by_day_quintile": lad, "Q5_minus_Q1": r3(lad[5]["x"] - lad[1]["x"])}
    log(nm, json.dumps(DS[nm], ensure_ascii=False))
gain = model.booster_.feature_importance("gain"); o = np.argsort(-gain)[:25]
DS["top_features"] = [{"feature": names[i], "gain_%": round(100 * float(gain[i]) / gain.sum(), 2)} for i in o]
log("top features", json.dumps(DS["top_features"], ensure_ascii=False))
df = pick("VERIFY", s); top = df[df.pr > 0.8].i.to_numpy()
DS["VERIFY_TOP_years"] = {k: r3(v) for k, v in pd.Series(x[top]).groupby(d[top].astype("U4")).mean().items()}
DS["VERIFY_TOP_bands"] = {nm: r3(np.nanmean(x[top[bk.band[ev[top]] == b]])) for b, nm in enumerate(("<21", "21-89", ">=89"))}
atrp = bk.atrp
cell_atr = pd.Series(atrp[ctrl]).groupby(cell[ctrl]).mean()
DS["vol_beta_check"] = {"TOP_atr%": r3(np.nanmean(atrp[ev[top]]) * 100), "cell_control_atr%": r3(np.nanmean(pd.Series(cell[ev[top]]).map(cell_atr).to_numpy(float)) * 100)}
dec = np.full(n, -1, np.int64); okr = np.flatnonzero(ctrl | np.isin(np.arange(n), ev))
dec[okr] = pd.Series(atrp[okr]).groupby(D[okr]).rank(pct=True).mul(10).clip(upper=9.999).astype(int).to_numpy()
cell10 = di.astype(np.int64) * 100 + dec
cm10 = pd.Series(R2[ctrl]).groupby(cell10[ctrl]).mean()
x10 = R2[ev] - pd.Series(cell10[ev]).map(cm10).to_numpy(float)
DS["vol_beta_check"]["TOP_x_atr_decile_matched"] = r3(np.nanmean(x10[top])); DS["vol_beta_check"]["TOP_x_cell"] = r3(np.nanmean(x[top]))
log("vol beta", DS["vol_beta_check"])
pr_ = [f for f in DS["top_features"] if any(k_ in f["feature"] for k_ in ("ANAT", "TURN", "TOP·58", "⟲"))]
DS["pivot_run_in_top25"] = pr_; log("pivot-run atoms in top-25", pr_)
log("years", DS["VERIFY_TOP_years"], "bands", DS["VERIFY_TOP_bands"])
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done")
