"""RS_AGE_V1 — the sealed test. usage: backend/.venv/bin/python research_out/rs_age_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from scipy.stats import spearmanr
from analytics.engine import Store
from book2 import verdict_v2                                                        # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 3
assert hashlib.sha256(open(f"{H}/../regime_all_v1/data/regime_labels.parquet", "rb").read()).hexdigest()[:16] == "68b5e510baaa532a"
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
N = st.N; days = st.days; ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
rs = np.asarray(st.dense_arr("C:rs")); q60 = np.asarray(st.dense_arr("P:ret60")).astype(np.int64)
spy = np.asarray(st.dense_arr("C:spy")); band = np.asarray(st.dense_arr("C:band"))
# AGE = consecutive rs==1 bars on the same chain
on = rs == 1; cstart = np.r_[True, tid[1:] != tid[:-1]]
start = on & (cstart | ~np.r_[False, on[:-1]])
idx = np.arange(N); last_start = np.maximum.accumulate(np.where(start, idx, 0))
AGE = np.where(on, idx - last_start + 1, 0)
log("AGE built; rs-intact share", round(float(on.mean()), 3), "max age", int(AGE.max()))
BK = np.digitize(AGE, [1, 6, 21, 61, 121, 251]) - 1          # -1 for AGE 0, 0..5 buckets
BN = ["1-5", "6-20", "21-60", "61-120", "121-250", ">250"]
D = days[day]; YR = np.array([int(x[:4]) for x in days], np.int16)[day]
wday = np.full(ND, -1, np.int8); WIN = SPEC["windows"]
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT_descriptive")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WD = wday[day]; W = {"MINE": WD == 0, "VERIFY": WD == 1, "HOLDOUT": WD == 2}; MV = W["MINE"] | W["VERIFY"]
BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
U = ok & on & (q60 >= 0)                                   # RS-intact eligible rows with a ret60 bin
key = day * 5 + q60
cm = pd.Series(A[U]).groupby(key[U]).mean()
X = np.full(N, np.nan); X[U] = A[U] - cm.reindex(key[U]).to_numpy()
YNG = U & (AGE >= 1) & (AGE <= 20); OLD = U & (AGE >= 21)
cm2 = pd.Series(A[YNG]).groupby(key[YNG]).mean()
X2 = np.full(N, np.nan); X2[OLD] = A[OLD] - cm2.reindex(key[OLD]).to_numpy()
log("rows U", int(U.sum()), "old", int(OLD.sum()))


def stats(m, x):
    mm = m & np.isfinite(x); v = x[mm]
    if not len(v):
        return {"n": 0}
    s = pd.Series(v).groupby(day[mm]).mean()
    return {"n": int(len(v)), "mean": round(float(v.mean()), 3), "median": round(float(np.median(v)), 3), "days": int(len(s)),
            "day_mean": round(float(s.mean()), 3), "tickers": int(len(np.unique(tid[mm])))}


win3 = lambda m, x: {w: stats(m & W[w], x) for w in ("MINE", "VERIFY", "HOLDOUT")}
R = {"seal": SEAL}
R["buckets_X"] = {BN[b]: win3(U & (BK == b), X) for b in range(6)}
R["buckets_A"] = {BN[b]: win3(ok & on & (BK == b), A) for b in range(6)}
for b in BN:
    log("bucket", b, {w: R["buckets_X"][b][w].get("mean") for w in ("MINE", "VERIFY", "HOLDOUT")}, "| A", {w: R["buckets_A"][b][w].get("mean") for w in ("MINE", "VERIFY", "HOLDOUT")})


def mdiff(m1, m2, x):
    a, b = x[m1 & np.isfinite(x)], x[m2 & np.isfinite(x)]
    return float(a.mean() - b.mean()) if len(a) and len(b) else None


def block_diff(m1, m2, x, alpha, reps=2000):
    m1 = m1 & np.isfinite(x); m2 = m2 & np.isfinite(x)
    ud, inv = np.unique(np.r_[day[m1], day[m2]], return_inverse=True); nU = len(ud); n1 = int(m1.sum())
    i1, i2 = inv[:n1], inv[n1:]
    s1 = np.bincount(i1, x[m1], nU); c1 = np.bincount(i1, minlength=nU).astype(float)
    s2 = np.bincount(i2, x[m2], nU); c2 = np.bincount(i2, minlength=nU).astype(float)
    rng = np.random.default_rng(20261124); out = np.empty(reps)
    for r in range(reps):
        ix = np.empty(nU, np.int64); i = 0
        while i < nU:
            s0 = rng.integers(nU); L = rng.geometric(1 / 20); k = min(L, nU - i); ix[i:i + k] = (s0 + np.arange(k)) % nU; i += k
        out[r] = s1[ix].sum() / max(c1[ix].sum(), 1) - s2[ix].sum() / max(c2[ix].sum(), 1)
    return float(np.percentile(out, 100 * alpha))


first = mdiff(U & W["MINE"] & (AGE >= 21), U & W["MINE"] & (AGE >= 1) & (AGE <= 5), X)
stop12 = first is None or first < 0.15
R["first_test"] = {"MINE_X21plus_minus_X1to5": round(first, 3) if first is not None else None, "STOP_H1_H2": bool(stop12)}
log("first test", R["first_test"])


def daily_ic(m):
    mm = m & np.isfinite(X); df = pd.DataFrame({"d": day[mm], "b": BK[mm], "x": X[mm]})
    ics = df.groupby("d").apply(lambda g: spearmanr(g.b, g.x).correlation if g.b.nunique() > 1 and len(g) >= 20 else np.nan).dropna()
    return {"mean_ic": round(float(ics.mean()), 4), "days": int(len(ics)), "t": round(float(ics.mean() / (ics.std() / np.sqrt(len(ics)))), 2)}


H1 = {w: daily_ic(U & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
sp = mdiff(U & MV & (AGE >= 121), U & MV & (AGE >= 1) & (AGE <= 5), X)
bb = block_diff(U & MV & (AGE >= 121), U & MV & (AGE >= 1) & (AGE <= 5), X, ALPHA)
H1.update({"spread_121plus_minus_1to5": round(sp, 3), "block_bound": round(bb, 3),
           "spread_by_window": {w: round(mdiff(U & W[w] & (AGE >= 121), U & W[w] & (AGE >= 1) & (AGE <= 5), X) or np.nan, 3) for w in ("MINE", "VERIFY", "HOLDOUT")}})
sup1 = H1["MINE"]["mean_ic"] > 0 and H1["VERIFY"]["mean_ic"] > 0 and sp >= 0.3 and bb > 0
H1["verdict"] = "STOP" if stop12 else ("SUPPORTED" if sup1 else "NULL")
R["H1"] = H1; log("H1", H1)

h2 = win3(OLD, X2); mm = OLD & MV & np.isfinite(X2)
v2 = verdict_v2(X2[mm], D[mm], tid[mm], ALPHA, mine_sign=np.sign(h2["MINE"].get("mean") or 0), side=+1)
yp = int(v2["years_sign"].split("/")[0])
sup2 = (v2["mean"] >= 0.3 and v2["block_bound"] > 0 and (h2["MINE"].get("mean") or 0) > 0 and (h2["VERIFY"].get("mean") or 0) > 0 and yp >= 12
        and v2["max_year_share"] <= 0.25 and v2["unique_days"] >= 200 and v2["tickers"] >= 100)
h2["MINE+VERIFY"] = v2; h2["verdict"] = "STOP" if stop12 else ("SUPPORTED" if sup2 else ("WEAK" if v2["mean"] >= 0.2 and v2["day_bound"] > 0 else "NULL"))
R["H2"] = h2; log("H2", {w: h2[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, v2, "→", h2["verdict"])

EV = ok & (AGE == 20)
h3 = win3(EV, A); mm = EV & MV
v3 = verdict_v2(A[mm], D[mm], tid[mm], ALPHA, mine_sign=np.sign(h3["MINE"].get("mean") or 0), side=+1)
stop3 = (h3["MINE"].get("mean") or 0) < 0.25
h3["MINE+VERIFY"] = v3; h3["verdict"] = "STOP" if stop3 else v3["verdict"]
h3["by_year"] = {int(y): stats(EV & (YR == y), A).get("day_mean") for y in range(2004, 2027)}
R["H3"] = h3; log("H3", {w: h3[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, v3, "→", h3["verdict"])

DS = {}
yrs = {}
for y in range(2004, 2027):
    d_ = mdiff(U & (YR == y) & (AGE >= 21), U & (YR == y) & (AGE >= 1) & (AGE <= 5), X)
    yrs[y] = {"spread_21plus_minus_1to5": round(d_, 3) if d_ is not None else None, "bear": y in BEAR}
DS["by_year_spread"] = yrs
lostp = np.r_[False, on[:-1]] & ~on & (rs == 0) & np.r_[False, tid[1:] == tid[:-1]]
prev_age = np.r_[0, AGE[:-1]]
DS["after_RS_lost"] = {k: win3(ok & lostp & m, A) for k, m in (("run 1-20", (prev_age >= 1) & (prev_age <= 20)), ("run 21-120", (prev_age >= 21) & (prev_age <= 120)), ("run >120", prev_age > 120))}
SN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
DS["spread_by_spy"] = {SN[k]: {w: (round(mdiff(U & W[w] & (spy == k) & (AGE >= 21), U & W[w] & (spy == k) & (AGE >= 1) & (AGE <= 5), X) or np.nan, 3)) for w in ("MINE", "VERIFY", "HOLDOUT")} for k in SN}
L = pd.read_parquet(f"{H}/../regime_all_v1/data/regime_labels.parquet").set_index("d").regime
lab = pd.Series(days).map(L).fillna("").to_numpy()[day]
DS["spread_by_regime"] = {g: {w: (round(mdiff(U & W[w] & (lab == g) & (AGE >= 21), U & W[w] & (lab == g) & (AGE >= 1) & (AGE <= 5), X) or np.nan, 3)) for w in ("MINE", "VERIFY", "HOLDOUT")} for g in ("ANALOG", "STRESS", "BROAD")}
DS["spread_by_band"] = {b: {w: (round(mdiff(U & W[w] & (band == k) & (AGE >= 21), U & W[w] & (band == k) & (AGE >= 1) & (AGE <= 5), X) or np.nan, 3)) for w in ("MINE", "VERIFY", "HOLDOUT")} for k, b in enumerate(("<21", "21-89", ">=89"))}
DS["all_eligible"] = win3(ok, A); DS["rs_intact_all"] = win3(ok & on, A); DS["rs_broken_all"] = win3(ok & (rs == 0), A)
for k_, v_ in DS.items():
    log("desc", k_, json.dumps(v_, ensure_ascii=False)[:700])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1", "H2", "H3"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1", "H2", "H3")}, "k_pass", R["k_pass"])
