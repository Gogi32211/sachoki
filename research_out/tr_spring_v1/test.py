"""TR_SPRING_V1 — the sealed test. usage: backend/.venv/bin/python research_out/tr_spring_v1/test.py <seal16>"""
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
assert hashlib.sha256(open(f"{H}/data/events.parquet", "rb").read()).hexdigest()[:16] == SPEC["data"]["events"].split("sha256[:16] ")[1][:16]
assert open(f"{H}/data/tr_range_sha.txt").read().strip() == "193d837e72992e86"
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
WIN = SPEC["windows"]; wday = np.full(ND, -1, np.int8)
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT_descriptive")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WN = {0: "MINE", 1: "VERIFY", 2: "HOLDOUT"}; BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
spy = np.asarray(st.dense_arr("C:spy")); band = np.asarray(st.dense_arr("C:band"))
E = pd.read_parquet(f"{H}/data/events.parquet"); r = E.row.to_numpy()
E["A"] = A[r]; E["ok"] = ok[r] & (wday[day[r]] >= 0); E["W"] = [WN.get(int(x), "OUT") for x in wday[day[r]]]
E["tid"] = tid[r]; E["m"] = E.d.str[:7]; E["yr"] = E.d.str[:4].astype(int); E["spy"] = spy[r]; E["band"] = band[r]
E = E[E.ok].reset_index(drop=True); SP = E[E.ev.str.contains("SPRING")].copy()
log("springs in windows", SP.groupby(["dir", "W"]).size().to_dict())


def wins(x, g):
    return {w: {"n": int((g.W == w).sum()), "mean": round(float(x[g.W == w].mean()), 3) if (g.W == w).any() else None,
                "median": round(float(x[g.W == w].median()), 3) if (g.W == w).any() else None} for w in ("MINE", "VERIFY", "HOLDOUT")}


def judge(x, g, name, extra_ok=True):
    mv = g.W.isin(["MINE", "VERIFY"]); v = verdict_v2(x[mv].to_numpy(), g.d[mv].to_numpy(), g.tid[mv].to_numpy(), ALPHA); ws = wins(x, g)
    both = (ws["MINE"]["mean"] or -1) > 0 and (ws["VERIFY"]["mean"] or -1) > 0
    lab = "SUPPORTED" if (v["verdict"] == "SUPPORTED" and both and extra_ok) else ("WEAK" if v["verdict"] in ("SUPPORTED", "WEAK") and both else "NULL")
    tops = g[mv].assign(x=x[mv]).groupby("tid").x.sum().sort_values(ascending=False).head(20).index
    out = {"windows": ws, "verdict_v2": v, "label": lab, "top20_removed": round(float(x[mv & ~g.tid.isin(tops)].mean()), 3),
           "years": {int(k): round(float(val), 3) for k, val in x.groupby(g.yr).mean().items()},
           "regime": {RN[k]: round(float(x[g.spy == k].mean()), 3) if (g.spy == k).any() else None for k in RN},
           "bands": {b: wins(x[g.band == i], g[g.band == i]) for i, b in enumerate(("<21", "21-89", ">=89"))}}
    log(name, {w: (ws[w]["mean"], ws[w]["median"]) for w in ws}, {k: v[k] for k in ("mean", "block_bound", "day_bound", "years_sign", "unique_days", "tickers", "max_year_share")}, "top20-out", out["top20_removed"], "→", lab)
    log("   years", out["years"]); log("   regime", out["regime"]); log("   bands", {b: {w: d[w]["mean"] for w in d} for b, d in out["bands"].items()})
    return out


RES = {"seal": SEAL}
first = SP.A[SP.W == "MINE"].mean(); STOP = first < 0.25
RES["first_test"] = {"MINE_all_springs": round(float(first), 3), "STOP": bool(STOP)}; log("FIRST TEST all springs MINE", round(float(first), 3), "STOP" if STOP else "pass")
RES["raw"] = {k: wins(SP.A[SP.dir == k], SP[SP.dir == k]) for k in ("UP", "DOWN", "FLAT")}
log("raw by context", {k: {w: (d[w]["mean"], d[w]["median"]) for w in d} for k, d in RES["raw"].items()})
# H1 + FMB
U = SP[SP.dir == "UP"]
rng = np.random.default_rng(SPEC["seed"]); spu = np.zeros(N, bool); spu[U.row.to_numpy()] = True
m = ok & (wday[day] >= 0) & (spu | (rng.random(N) < 0.15)); idx = np.flatnonzero(m); log("FMB rows", len(idx))
C = np.hstack([dummies(np.asarray(st.dense_arr(nm))[idx]) for nm in ("P:dd60", "P:ret60", "P:rsi", "C:band", "C:atrq")])
Wd = {WN[k]: (int(np.flatnonzero(wday == k)[0]), int(np.flatnonzero(wday == k)[-1])) for k in WN}; Wd["MV"] = (Wd["MINE"][0], Wd["VERIFY"][1])
f, _, _ = fmb(A[idx], day[idx], spu[idx].astype(np.float32), C, np.ones(len(idx), bool), min_rows=50, lag=60, day_labels=days, windows=Wd)
fok = f.get("MV", {}).get("b", -9) > 0 and f.get("MV", {}).get("nw_t", 0) >= 1.96
log("H1 FMB", {k: f[k] for k in ("all", "MV", "MINE", "VERIFY", "HOLDOUT") if k in f}, "years+", f.get("years_pos"), "ok" if fok else "fail")
RES["H1"] = judge(U.A, U, "H1 SPRING ↑", fok); RES["H1"]["fmb"] = f
# H2
D_ = SP[SP.dir == "DOWN"]; cm = D_.groupby("m").A.mean(); X2 = (U.A - U.m.map(cm)).dropna()
RES["H2"] = judge(X2, U.loc[X2.index], "H2 SPRING ↑ − ↓")
# H3: springs vs Zone-Retest fires that are not spring bars
zr = []
for nm, ws_ in (("EDGE:Zone-Retest", (0, 1)), ("EDGEP:ZRT", (2,))):
    rr = np.asarray(st.atom_rows(nm)); zr.append(rr[ok[rr] & np.isin(wday[day[rr]], ws_)])
zr = np.setdiff1d(np.concatenate(zr), SP.row.to_numpy())
Z = pd.DataFrame({"A": A[zr], "m": days[day[zr]].astype("U7")})
X3 = (SP.A - SP.m.map(Z.groupby("m").A.mean())).dropna()
RES["H3"] = judge(X3, SP.loc[X3.index], "H3 SPRING − Zone-Retest"); RES["H3"]["zr_raw"] = {"n": int(len(Z)), "mean": round(float(Z.A.mean()), 3)}
for hk in ("H1", "H2"):
    RES[hk]["label_final"] = "NULL (first-test STOP)" if STOP else RES[hk]["label"]
RES["H3"]["label_final"] = RES["H3"]["label"]
# descriptive
def dsc(name, m_):
    RES.setdefault("descriptive", {})[name] = wins(SP.A[m_], SP[m_])
for nm, m_ in (("first spring", SP.spring_n == 1), ("repeat spring", SP.spring_n > 1), ("FLOOR (touch) spring", SP.touch_floor), ("plain-low spring", ~SP.touch_floor),
               ("IMPULSE range", SP.kind == "IMPULSE"), ("DRIFT range", SP.kind == "DRIFT"), ("age 1-20", SP.age <= 20), ("age 21-60", (SP.age > 20) & (SP.age <= 60)), ("age >60", SP.age > 60)):
    dsc(nm, m_.to_numpy(bool))
q = pd.qcut(SP.depth_atr, 3, labels=["shallow", "mid", "deep"])
for k in q.cat.categories:
    dsc("depth " + k, (q == k).to_numpy())
for nm, key in (("ATTACK↑", "ATTACK↑"), ("ATTACK↓", "ATTACK↓"), ("SOS", "SOS"), ("SOW", "SOW")):
    m_ = E.ev.str.contains(key, regex=False); RES["descriptive"][nm] = wins(E.A[m_], E[m_])
w2 = set(np.asarray(st.atom_rows("v4:w2_spring")).tolist()); RES["w2_overlap"] = round(float(SP.row.isin(w2).mean()), 4)
log("descriptive", {k: {w: d[w]["mean"] for w in d} for k, d in RES["descriptive"].items()}); log("W2 overlap", RES["w2_overlap"])
xm = U.A[U.W == "MINE"].groupby(U.d[U.W == "MINE"]).mean(); RES["power"] = power(xm.to_numpy(), 750, alpha=ALPHA, bar_mean=0.0, true_effects=(0.3, 0.5), halves=False, lag=20)
log("MDE 750", RES["power"]["MDE"])
json.dump(RES, open(f"{H}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done", {k: RES[k]["label_final"] for k in ("H1", "H2", "H3")})
