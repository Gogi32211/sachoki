"""BOX_LOWER_V1 — the sealed test. usage: backend/.venv/bin/python research_out/box_lower_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from book2 import verdict_v2                                                        # noqa: E402
from stats2 import fmb, dummies, power                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 3
for f, key in (("events.parquet", "events.parquet sha256[:16] "), ("rows.npz", "rows.npz sha256[:16] ")):
    want = SPEC["data"]["events"].split(key)[1][:16]; assert hashlib.sha256(open(f"{H}/data/{f}", "rb").read()).hexdigest()[:16] == want, f
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
WIN = SPEC["windows"]; wday = np.full(ND, -1, np.int8)
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WN = {0: "MINE", 1: "VERIFY", 2: "HOLDOUT"}; BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
spy = np.asarray(st.dense_arr("C:spy")); band = np.asarray(st.dense_arr("C:band"))
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
E = pd.read_parquet(f"{H}/data/events.parquet"); r = E.row.to_numpy()
E["A"] = A[r]; E["ok"] = ok[r] & (wday[day[r]] >= 0); E["W"] = [WN.get(int(x), "OUT") for x in wday[day[r]]]
E["tid"] = tid[r]; E["m"] = E.d.str[:7]; E["yr"] = E.d.str[:4].astype(int); E["spy"] = spy[r]; E["band"] = band[r]
E = E[E.ok].reset_index(drop=True)
log("events", E.groupby(["L", "kind", "W"]).size().to_dict())


def wins(x, g):
    return {w: {"n": int((g.W == w).sum()), "mean": round(float(x[g.W == w].mean()), 3) if (g.W == w).any() else None,
                "median": round(float(x[g.W == w].median()), 3) if (g.W == w).any() else None} for w in ("MINE", "VERIFY", "HOLDOUT")}


def judge(x, g, name):
    mv = g.W.isin(["MINE", "VERIFY"]); v = verdict_v2(x[mv].to_numpy(), g.d[mv].to_numpy(), g.tid[mv].to_numpy(), ALPHA); ws = wins(x, g)
    allpos = all((ws[w]["mean"] or -1) > 0 for w in ws)
    lab = "FORWARD_CANDIDATE" if (v["verdict"] == "SUPPORTED" and allpos) else ("WEAK" if v["verdict"] in ("SUPPORTED", "WEAK") else "NULL")
    tops = g[mv].assign(x=x[mv]).groupby("tid").x.sum().sort_values(ascending=False).head(20).index
    ex = x[mv & ~g.tid.isin(tops)]
    yy = x.groupby(g.yr).mean()
    out = {"windows": ws, "verdict_v2": v, "label": lab, "top20_removed_mean": round(float(ex.mean()), 3),
           "years": {int(k): {"x": round(float(val), 3), "bear": int(k) in BEAR} for k, val in yy.items()},
           "regime": {RN[k]: round(float(x[g.spy == k].mean()), 3) if (g.spy == k).any() else None for k in RN},
           "bands": {b: wins(x[g.band == i], g[g.band == i]) for i, b in enumerate(("<21", "21-89", ">=89"))}}
    log(name, {w: ws[w]["mean"] for w in ws}, {k: v[k] for k in ("mean", "block_bound", "day_bound", "years_sign", "unique_days", "tickers", "max_year_share")}, "top20-out", out["top20_removed_mean"], "→", lab)
    log("   years", {k: d["x"] for k, d in out["years"].items()}); log("   regime", out["regime"]); log("   bands", {b: {w: d[w]["mean"] for w in d} for b, d in out["bands"].items()})
    return out


RES = {"seal": SEAL}
G = E[E.L == 40]; LW = G[G.kind == "LOWER"]; CT = G[G.kind == "CONTROL"]
cm = CT.groupby("m").A.mean(); X1 = (LW.A - LW.m.map(cm)).dropna(); g1 = LW.loc[X1.index]
RES["raw"] = {"LOWER": wins(LW.A, LW), "CONTROL": wins(CT.A, CT), "CONTROL_tight<15": wins(CT.A[CT.rng < 0.15], CT[CT.rng < 0.15]), "CONTROL_trend>35": wins(CT.A[CT.rng > 0.35], CT[CT.rng > 0.35])}
log("raw", {k: {w: v[w]["mean"] for w in v} for k, v in RES["raw"].items()})
log("raw medians", {k: {w: v[w]["median"] for w in v} for k, v in RES["raw"].items()})
mine1 = X1[g1.W == "MINE"].mean(); STOP = mine1 < 0.25
log("FIRST TEST H1 MINE", round(float(mine1), 3), "STOP" if STOP else "pass")
RES["first_test"] = {"H1_MINE": round(float(mine1), 3), "STOP": bool(STOP)}
RES["H1"] = judge(X1, g1, "H1 LOWER - CONTROL")
# H3
x3 = LW.A[~LW.edge5]; RES["H3"] = judge(x3, LW[~LW.edge5], "H3 LOWER without Edge")
RES["H3_with_edge"] = wins(LW.A[LW.edge5], LW[LW.edge5])
RES["named_overlap"] = {k: {"share": round(float(LW[k + "5"].mean()), 3), "A": wins(LW.A[LW[k + "5"]], LW[LW[k + "5"]])} for k in ("coil", "zone", "hb15")}
log("with Edge", {w: RES["H3_with_edge"][w]["mean"] for w in RES["H3_with_edge"]}, "named", {k: (v["share"], {w: v["A"][w]["mean"] for w in v["A"]}) for k, v in RES["named_overlap"].items()})
# dynamics
q = pd.qcut(LW.dlo, 3, labels=["near low", "mid", "upper"]); RES["dlo"] = {str(k): wins(LW.A[q == k], LW[q == k]) for k in q.cat.categories}
ab = pd.cut(LW.box_age, [0, 10, 40, 10**6], labels=["1-10", "11-40", ">40"]); RES["box_age"] = {str(k): wins(LW.A[ab == k], LW[ab == k]) for k in ab.cat.categories}
log("dlo", {k: {w: v[w]["mean"] for w in v} for k, v in RES["dlo"].items()}); log("box_age", {k: {w: v[w]["mean"] for w in v} for k, v in RES["box_age"].items()})
RES["plateau"] = {}
for L in (30, 50):
    Gl = E[E.L == L]; lw = Gl[Gl.kind == "LOWER"]; ct = Gl[Gl.kind == "CONTROL"]; xx = (lw.A - lw.m.map(ct.groupby("m").A.mean())).dropna()
    RES["plateau"][L] = {"X1": wins(xx, lw.loc[xx.index]), "raw": wins(lw.A, lw)}
log("plateau", {L: {k: {w: v[k][w]["mean"] for w in v[k]} for k in v} for L, v in RES["plateau"].items()})
# H2 Fama-MacBeth
Z = np.load(f"{H}/data/rows.npz"); ctx = Z["ctx"]; lev = Z["lower_ev"]
m = ctx & ok & (wday[day] >= 0); idx = np.flatnonzero(m); log("FMB rows", len(idx))
C = np.hstack([dummies(np.asarray(st.dense_arr(nm))[idx]) for nm in ("P:ret60", "P:rsi", "P:dd60", "C:band", "C:atrq")])
Wd = {WN[k]: (int(np.flatnonzero(wday == k)[0]), int(np.flatnonzero(wday == k)[-1])) for k in WN}
Wd["MV"] = (Wd["MINE"][0], Wd["VERIFY"][1])
f, B_, Dd = fmb(A[idx], day[idx], lev[idx].astype(np.float32), C, np.ones(len(idx), bool), min_rows=50, lag=60, day_labels=days, windows=Wd)
mv = f.get("MV", {}); lab = "FORWARD_CANDIDATE" if (mv.get("b", -9) >= 0.5 and mv.get("nw_t", 0) >= 2.13 and all(f.get(w, {}).get("b", -1) > 0 for w in ("MINE", "VERIFY", "HOLDOUT"))) \
    else ("WEAK" if (mv.get("b", -9) >= 0.3 and mv.get("nw_t", 0) >= 1.64) else "NULL")
RES["H2"] = {"fmb": f, "label": lab}; log("H2 FMB", {k: f[k] for k in ("all", "MV", "MINE", "VERIFY", "HOLDOUT") if k in f}, "years+", f.get("years_pos"), "→", lab)
# power
xm = X1[g1.W == "MINE"].groupby(g1.d[g1.W == "MINE"]).mean()
RES["power"] = power(xm.to_numpy(), 750, alpha=ALPHA, bar_mean=0.0, true_effects=(0.3, 0.5, 1.0), halves=False, lag=20)
log("power (750 fwd event-days)", RES["power"]["MDE"], RES["power"]["MDE_by_days"])
for hk in ("H1", "H3"):
    if STOP:
        RES[hk]["label_final"] = "NULL (first-test STOP)"
    else:
        RES[hk]["label_final"] = RES[hk]["label"]
RES["H2"]["label_final"] = "NULL (first-test STOP)" if STOP else RES["H2"]["label"]
json.dump(RES, open(f"{H}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done", {k: RES[k]["label_final"] for k in ("H1", "H2", "H3")})
