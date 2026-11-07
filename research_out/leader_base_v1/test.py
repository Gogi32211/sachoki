"""LEADER_BASE_V1 — the sealed test. usage: backend/.venv/bin/python research_out/leader_base_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from book2 import verdict_v2, block_bound                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 3
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{H}/data/feat.parquet") == SPEC["data"]["features"].split("sha256[:16] ")[1][:16]
assert sha(f"{H}/../regime_all_v1/data/regime_labels.parquet") == "68b5e510baaa532a"
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
F = pd.read_parquet(f"{H}/data/feat.parquet"); assert len(F) == N
rs, e2, hb, ro, rt, sl = (F[k].to_numpy() for k in ("rs", "e200ok", "hibase", "rsiok", "r60top", "seclag")); del F
STATE = (rs == 1) & (e2 == 1) & (hb == 1) & (ro == 1) & (rt == 0)
same1 = np.r_[False, tid[1:] == tid[:-1]]
prev = np.r_[False, STATE[:-1]] & same1
D = days[day]; YR = np.array([int(x[:4]) for x in days], np.int16)[day]
wday = np.full(ND, -1, np.int8); WIN = SPEC["windows"]
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT_descriptive")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WD = wday[day]; W = {"MINE": WD == 0, "VERIFY": WD == 1, "HOLDOUT": WD == 2}; MV = W["MINE"] | W["VERIFY"]
BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(N, bool); lt, li = -1, -10**9
    for r in rows:
        if tid[r] != lt or r - li > gap:
            keep[r] = True; lt, li = tid[r], r
    return keep


def first_of(S):
    p = np.r_[False, S[:-1]] & same1
    return S & same1 & ~p


EV = cooldown(first_of(STATE) & ok)
log("STATE rows", int(STATE.sum()), "events", int(EV.sum()), "MINE events", int((EV & W["MINE"]).sum()))
RSNB = ok & (rs == 1) & ~STATE
cm = pd.Series(A[RSNB]).groupby(day[RSNB]).mean()
CA = np.full(N, np.nan); e = np.flatnonzero(EV); CA[e] = A[e] - cm.reindex(day[e]).to_numpy()


def stats(m, x):
    mm = m & np.isfinite(x); v = x[mm]
    if not len(v):
        return {"n": 0}
    s = pd.Series(v).groupby(day[mm]).mean()
    return {"n": int(len(v)), "mean": round(float(v.mean()), 3), "median": round(float(np.median(v)), 3), "days": int(len(s)), "day_mean": round(float(s.mean()), 3),
            "tickers": int(len(np.unique(tid[mm])))}


win3 = lambda m, x: {w: stats(m & W[w], x) for w in ("MINE", "VERIFY", "HOLDOUT")}
R = {"seal": SEAL, "state_share": round(float(STATE.mean()), 4), "events": int(EV.sum())}


def hyp(name, x, thr, wthr):
    rec = win3(EV, x); mm = EV & MV & np.isfinite(x)
    v = verdict_v2(x[mm], D[mm], tid[mm], ALPHA, mine_sign=np.sign(rec["MINE"].get("mean") or 0), side=+1)
    yp, yn = (int(z) for z in v["years_sign"].split("/"))
    sup = (v["mean"] >= thr and v["block_bound"] > 0 and yp >= 12 and v["max_year_share"] <= 0.25 and v["unique_days"] >= 200
           and v["tickers"] >= 100 and (rec["MINE"].get("mean") or 0) > 0 and (rec["VERIFY"].get("mean") or 0) > 0)
    weak = v["mean"] >= wthr and v["day_bound"] > 0
    rec["MINE+VERIFY"] = v; rec["by_year"] = {int(y): {**stats(EV & (YR == y), x), "bear": int(y) in BEAR} for y in range(2004, 2027)}
    rec["verdict_raw"] = "SUPPORTED" if sup else ("WEAK" if weak else "NULL")
    return rec


R["H1"] = hyp("H1", A, 0.5, 0.3)
R["H2"] = hyp("H2", CA, 0.3, 0.2)
stop12 = (R["H1"]["MINE"].get("mean") or 0) < 0.25
for h in ("H1", "H2"):
    R[h]["first_test_STOP"] = bool(stop12); R[h]["verdict"] = "STOP" if stop12 else R[h]["verdict_raw"]
    log(h, {w: R[h][w] for w in ("MINE", "VERIFY", "HOLDOUT")}, R[h]["MINE+VERIFY"], "→", R[h]["verdict"])

# H3: lagging vs not-lagging sector, difference of CA
LAG = EV & (sl == 1); NOL = EV & (sl == 0)
def diff(m1, m2):
    a, b = CA[m1 & np.isfinite(CA)], CA[m2 & np.isfinite(CA)]
    return (float(a.mean()) - float(b.mean())) if len(a) and len(b) else None
H3 = {w: {"lag": stats(LAG & W[w], CA), "nolag": stats(NOL & W[w], CA), "diff": diff(LAG & W[w], NOL & W[w])} for w in ("MINE", "VERIFY", "HOLDOUT")}
pooled = diff(LAG & MV, NOL & MV)
# block bootstrap of the difference over calendar days (mean block 20)
m1 = LAG & MV & np.isfinite(CA); m2 = NOL & MV & np.isfinite(CA)
ud = np.unique(np.r_[day[m1], day[m2]]); pos = {d_: i for i, d_ in enumerate(ud)}; nU = len(ud)
s1 = np.bincount([pos[d_] for d_ in day[m1]], CA[m1], nU); n1 = np.bincount([pos[d_] for d_ in day[m1]], minlength=nU).astype(float)
s2 = np.bincount([pos[d_] for d_ in day[m2]], CA[m2], nU); n2 = np.bincount([pos[d_] for d_ in day[m2]], minlength=nU).astype(float)
rng = np.random.default_rng(20261124); out = []
for b in range(3000):
    ix = np.empty(nU, np.int64); i = 0
    while i < nU:
        stt = rng.integers(nU); L = rng.geometric(1 / 20); k = min(L, nU - i); ix[i:i + k] = (stt + np.arange(k)) % nU; i += k
    out.append(s1[ix].sum() / max(n1[ix].sum(), 1) - s2[ix].sum() / max(n2[ix].sum(), 1))
bb = float(np.percentile(out, 100 * ALPHA))
yrs = {}
for y in range(2004, 2022):
    a_, b_ = LAG & MV & (YR == y), NOL & MV & (YR == y)
    if (a_ & np.isfinite(CA)).sum() >= 10 and (b_ & np.isfinite(CA)).sum() >= 10:
        yrs[y] = round(diff(a_, b_), 3)
ypos = sum(v > 0 for v in yrs.values())
stop3 = (H3["MINE"]["diff"] or 0) < 0.15
sup3 = (pooled or 0) >= 0.3 and bb > 0 and (H3["MINE"]["diff"] or 0) > 0 and (H3["VERIFY"]["diff"] or 0) > 0 and ypos >= 12
R["H3"] = {**H3, "pooled_diff": round(pooled, 3) if pooled is not None else None, "block_bound": round(bb, 3), "years": yrs, "years_pos": f"{ypos}/{len(yrs)}",
           "first_test_STOP": bool(stop3), "verdict": "STOP" if stop3 else ("SUPPORTED" if sup3 else "NULL")}
log("H3", R["H3"]["pooled_diff"], bb, R["H3"]["years_pos"], {w: H3[w]["diff"] for w in H3}, "→", R["H3"]["verdict"])

# descriptive
DS = {}
DS["STATE_any_bar"] = win3(ok & STATE, A)
DS["EVENT"] = win3(EV, A)
ev_r = np.flatnonzero(EV); DS["DEVELOPMENT"] = {}
for k in (1, 3, 5):
    j = np.minimum(ev_r + k, N - 1); good = (tid[j] == tid[ev_r]) & ok[j]
    held = np.ones(len(ev_r), bool)
    for q in range(1, k + 1):
        jq = np.minimum(ev_r + q, N - 1); held &= STATE[jq] & (tid[jq] == tid[ev_r])
    mh = np.zeros(N, bool); mh[j[good & held]] = True; ml = np.zeros(N, bool); ml[j[good & ~held]] = True
    DS["DEVELOPMENT"][f"t+{k}"] = {"still": win3(mh, A), "lost": win3(ml, A)}
parts = {"rs": rs == 1, "e200": e2 == 1, "hibase": hb == 1, "rsi40_60": ro == 1, "not_r60top": rt == 0}
DS["RS_only_events"] = win3(cooldown(first_of(parts["rs"]) & ok), A)
DS["context_without_RS_events"] = win3(cooldown(first_of(parts["e200"] & parts["hibase"] & parts["rsi40_60"] & parts["not_r60top"]) & ok), A)
DS["leave_one_out"] = {}
for drop in parts:
    S2 = np.ones(N, bool)
    for k_, v_ in parts.items():
        if k_ != drop:
            S2 &= v_
    DS["leave_one_out"][f"without_{drop}"] = win3(cooldown(first_of(S2) & ok), A)
spy = np.asarray(st.dense_arr("C:spy")); band = np.asarray(st.dense_arr("C:band"))
SN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
DS["by_spy"] = {SN[k]: win3(EV & (spy == k), A) for k in SN}
DS["bands"] = {b: win3(EV & (band == k), A) for k, b in enumerate(("<21", "21-89", ">=89"))}
L = pd.read_parquet(f"{H}/../regime_all_v1/data/regime_labels.parquet").set_index("d").regime
lab = pd.Series(days).map(L).fillna("").to_numpy()[day]
DS["regimes"] = {g: win3(EV & (lab == g), A) for g in ("ANALOG", "STRESS", "BROAD")}
DS["H2_by_regime"] = {g: win3(EV & (lab == g), CA) for g in ("ANALOG", "STRESS", "BROAD")}
for k_, v_ in DS.items():
    log("desc", k_, json.dumps(v_, ensure_ascii=False)[:900])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1", "H2", "H3"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1", "H2", "H3")}, "k_pass", R["k_pass"])
