"""ZRT_BOX_V1 — the sealed test. usage: backend/.venv/bin/python research_out/zrt_box_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from book2 import verdict_v2                                                        # noqa: E402
from stats2 import fmb, dummies, power                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2; F = SPEC["data"]["features"]
for L in (40, 30, 50):
    key = f"pos{L}.npy sha256[:16] " if L == 40 else f"pos{L}.npy "
    want = F.split(key)[1][:16]; assert hashlib.sha256(open(f"{H}/data/pos{L}.npy", "rb").read()).hexdigest()[:16] == want, L
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
WIN = SPEC["windows"]; wday = np.full(ND, -1, np.int8)
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WN = {0: "MINE", 1: "VERIFY", 2: "HOLDOUT"}; BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
POS = {L: np.load(f"{H}/data/pos{L}.npy") for L in (40, 30, 50)}
spy = np.asarray(st.dense_arr("C:spy")); band = np.asarray(st.dense_arr("C:band"))


def frame(hist_nm, prod_nm):
    rh = np.asarray(st.atom_rows(hist_nm)); rh = rh[ok[rh] & np.isin(wday[day[rh]], (0, 1))]
    r = rh
    if prod_nm:
        rp = np.asarray(st.atom_rows(prod_nm)); rp = rp[ok[rp] & (wday[day[rp]] == 2)]; r = np.r_[rh, rp]
    D = pd.DataFrame({"row": r, "A": A[r], "W": [WN[int(x)] for x in wday[day[r]]], "d": days[day[r]], "tid": tid[r],
                      "spy": spy[r], "band": band[r], **{f"p{L}": POS[L][r] for L in POS}})
    D["m"] = D.d.str[:7]; D["yr"] = D.d.str[:4].astype(int); return D


def wins(x, g):
    return {w: {"n": int((g.W == w).sum()), "mean": round(float(x[g.W == w].mean()), 3) if (g.W == w).any() else None,
                "median": round(float(x[g.W == w].median()), 3) if (g.W == w).any() else None} for w in ("MINE", "VERIFY", "HOLDOUT")}


def contrast(G, arm, base):
    cm = G[base].groupby("m").A.mean(); x = (G[arm].A - G[arm].m.map(cm)).dropna(); return x, G.loc[x.index]


RES = {"seal": SEAL}
G = frame("EDGE:Zone-Retest", "EDGEP:ZRT"); log("ZR rows", G.groupby("W").size().to_dict(), "boxL", G[G.p40 == 0].groupby("W").size().to_dict())
X, g = contrast(G, G.p40 == 0, G.p40 == -1); ws = wins(X, g)
STOP = (ws["MINE"]["mean"] or -9) < 0.25
mv = g.W.isin(["MINE", "VERIFY"]); v = verdict_v2(X[mv].to_numpy(), g.d[mv].to_numpy(), g.tid[mv].to_numpy(), ALPHA)
allpos = all((ws[w]["mean"] or -1) > 0 for w in ws)
lab1 = "FORWARD_CANDIDATE" if (v["verdict"] == "SUPPORTED" and allpos) else ("WEAK" if v["verdict"] in ("SUPPORTED", "WEAK") else "NULL")
tops = g[mv].assign(x=X[mv]).groupby("tid").x.sum().sort_values(ascending=False).head(20).index
RES["H1"] = {"windows": ws, "verdict_v2": v, "label": lab1, "label_final": "NULL (first-test STOP)" if STOP else lab1,
             "top20_removed": round(float(X[mv & ~g.tid.isin(tops)].mean()), 3),
             "years": {int(k): round(float(val), 3) for k, val in X.groupby(g.yr).mean().items()},
             "regime": {RN[k]: round(float(X[g.spy == k].mean()), 3) if (g.spy == k).any() else None for k in RN},
             "bands": {b: wins(*(lambda m: (X[m], g[m]))(g.band == i)) for i, b in enumerate(("<21", "21-89", ">=89"))}}
log("FIRST TEST MINE", ws["MINE"]["mean"], "STOP" if STOP else "pass")
log("H1", {w: ws[w]["mean"] for w in ws}, {k: v[k] for k in ("mean", "block_bound", "day_bound", "years_sign", "unique_days", "tickers", "max_year_share")}, "top20-out", RES["H1"]["top20_removed"], "→", RES["H1"]["label_final"])
log("   medians", {w: ws[w]["median"] for w in ws}); log("   years", RES["H1"]["years"]); log("   regime", RES["H1"]["regime"])
log("   bands", {b: {w: d[w]["mean"] for w in d} for b, d in RES["H1"]["bands"].items()})
RES["raw"] = {k: wins(G.A[m], G[m]) for k, m in (("ZR all", np.ones(len(G), bool)), ("boxL", G.p40 == 0), ("boxM", G.p40 == 1), ("boxU", G.p40 == 2), ("nobox", G.p40 == -1))}
log("raw", {k: {w: d[w]["mean"] for w in d} for k, d in RES["raw"].items()})
log("raw medians", {k: {w: d[w]["median"] for w in d} for k, d in RES["raw"].items()})
RES["MU"] = {k: wins(*contrast(G, G.p40 == c, G.p40 == -1)) for k, c in (("boxM", 1), ("boxU", 2))}
RES["plateau"] = {L: wins(*contrast(G, G[f"p{L}"] == 0, G[f"p{L}"] == -1)) for L in (30, 50)}
log("box M/U vs nobox", {k: {w: d[w]["mean"] for w in d} for k, d in RES["MU"].items()}); log("plateau", {L: {w: d[w]["mean"] for w in d} for L, d in RES["plateau"].items()})
RES["variants"] = {}
for nm in ("EDGE:Zone-Retest-E", "EDGE:ZRT🟢L46"):
    V = frame(nm, None); RES["variants"][nm] = wins(*contrast(V, V.p40 == 0, V.p40 == -1)) if (V.p40 == 0).any() else None
log("variants", {k: ({w: d[w]["mean"] for w in d} if d else None) for k, d in RES["variants"].items()})
# H2 FMB on ZR rows
r = G.row.to_numpy(); C = np.hstack([dummies(np.asarray(st.dense_arr(nm))[r]) for nm in ("P:dd60", "P:ret60", "P:rsi", "C:band", "C:atrq")])
Wd = {WN[k]: (int(np.flatnonzero(wday == k)[0]), int(np.flatnonzero(wday == k)[-1])) for k in WN}; Wd["MV"] = (Wd["MINE"][0], Wd["VERIFY"][1])
f, _, _ = fmb(G.A.to_numpy(float), day[r], (G.p40 == 0).to_numpy(np.float32), C, np.ones(len(G), bool), min_rows=50, lag=60, day_labels=days, windows=Wd)
mvf = f.get("MV", {})
lab2 = "FORWARD_CANDIDATE" if (mvf.get("b", -9) >= 0.5 and mvf.get("nw_t", 0) >= 1.96 and all(f.get(w, {}).get("b", -1) > 0 for w in ("MINE", "VERIFY", "HOLDOUT"))) \
    else ("WEAK" if (mvf.get("b", -9) >= 0.3 and mvf.get("nw_t", 0) >= 1.64) else "NULL")
RES["H2"] = {"fmb": f, "label": lab2, "label_final": "NULL (first-test STOP)" if STOP else lab2}
log("H2 FMB", {k: f[k] for k in ("all", "MV", "MINE", "VERIFY", "HOLDOUT") if k in f}, "years+", f.get("years_pos"), "→", RES["H2"]["label_final"])
xm = X[g.W == "MINE"].groupby(g.d[g.W == "MINE"]).mean()
RES["power"] = power(xm.to_numpy(), 750, alpha=ALPHA, bar_mean=0.0, true_effects=(0.5, 1.0), halves=False, lag=20)
log("MDE 750 fwd event-days", RES["power"]["MDE"])
json.dump(RES, open(f"{H}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done", RES["H1"]["label_final"], RES["H2"]["label_final"])
