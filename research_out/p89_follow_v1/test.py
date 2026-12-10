"""P89_FOLLOW_V1 — sealed test of the rule 'trade an arm only while its trailing result is positive'. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/p89_follow_v1/test.py <seal16> > research_out/p89_follow_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
LD = f"{RO}/p89_ladder_v1"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{LD}/data/p89_events.parquet") == "ebeb63595db0ac7c" and sha(f"{LD}/data/flags.npz") == "0d121f8985958e90", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
FT = SPEC["first_test_threshold"]; BAR = 0.19; ALPHA = SPEC["tests"]["alpha"]; MINEV = 20
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float)
idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
j20 = idx + 20; g = j20 < bk.ends_of
h20 = np.full(n, np.nan); h20[g] = (c[j20[g]] / ent[g] - 1) * 100; h20[~bk.ok] = np.nan
FL = np.load(f"{LD}/data/flags.npz"); L500 = FL["L500"]; EL = bk.ok & L500
def dmean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M20 = h20 - dmean(h20, EL & np.isfinite(h20))
R60 = np.where(bk.ok, bk.R2, np.nan); M60 = R60 - dmean(R60, EL & np.isfinite(R60))

X = pd.read_parquet(f"{LD}/data/p89_events.parquet"); r = X.row.to_numpy(np.int64)
assert (tk[r] == X.tk.to_numpy()).all() and (D[r] == X.d.to_numpy()).all()
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
SEAM = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
Mv = M20[r]; OK = X.L500.to_numpy(bool) & X.ok.to_numpy(bool) & np.isfinite(Mv) & ~SEAM
X = X[OK].reset_index(drop=True); r = r[OK]; Mv = Mv[OK]; M60v = M60[r]
WM = {w: bk.in_window(r, *WIN[w]) for w in WIN}
days = np.unique(D); DI = np.searchsorted(days, X.d.to_numpy())
MAT = np.searchsorted(days, D[np.minimum(r + 20, n - 1)])          # day index of the h20 exit close (same series: h20 finite)
YM = X.d.str[:4].astype(int).to_numpy() * 12 + X.d.str[5:7].astype(int).to_numpy() - 1; MI = YM - YM.min()
m0 = pd.Period(f"{YM.min() // 12}-{YM.min() % 12 + 1:02d}", freq="M")
NM = int(MI.max()) + 1
M_D0 = np.array([np.searchsorted(days, str((m0 + k).start_time.date())) for k in range(NM + 1)])   # first trading-day index ≥ d0
log("events (liquid, guarded)", len(X), "| months", NM, "from", str(m0))

# ── arms (P89_LADDER_V1 definitions) ──
LS = json.load(open(f"{LD}/spec.json")); CO = LS["co_signals"]
mine_days = pd.read_parquet(f"{LD}/data/p89_events.parquet", columns=["d", "breadth", "L500", "ok", "row"])
# the P89_LADDER breadth cut (p90 of MINE days among liquid events, no outcome) — recomputed identically
mm = mine_days[mine_days.L500 & mine_days.ok]; mm = mm[bk.in_window(mm.row.to_numpy(np.int64), *LS["windows"]["MINE"])]
BQ90 = float(np.nanpercentile(mm.drop_duplicates("d").breadth, 90))
col = lambda k: X[k].to_numpy(bool)
ARMS = {"H_L": col("ladder")}
for k in CO: ARMS[k] = col(f"{k}_w3")
ARMS["P3_SAME"] = col("p3_same"); ARMS["BREADTH"] = X.breadth.to_numpy() >= BQ90; ARMS["COUNT"] = X.count3.to_numpy() >= 7
assert len(ARMS) == SPEC["arms"]["n_arms"]
log("breadth p90 (MINE days)", round(BQ90, 4), "| arm sizes", {a: int(v.sum()) for a, v in ARMS.items()})

def states(arm, y, L):
    """S[m] = 1 ON / 0 OFF / −1 none for months 0 … NM−1 (trailing mean of y over arm events dated in [d0 − L m, d0), matured < d0)."""
    e = np.flatnonzero(arm & np.isfinite(y)); S = np.full(NM, -1, np.int8); T = np.full(NM, np.nan)
    di, ma, yy = DI[e], MAT[e], y[e]
    for m in range(NM):
        lo = M_D0[max(m - L, 0)] if m - L >= 0 else -1
        if m - L < 0: continue                                             # not enough history
        sel = (di >= lo) & (ma < M_D0[m])
        if sel.sum() >= MINEV:
            T[m] = yy[sel].mean(); S[m] = 1 if T[m] > 0 else 0
    return S, T

def delta(SA, y, wmask, arms=None):
    """equal-weight mean over arms of mean(y | ON) − mean(y | OFF) on the events in wmask; per-arm table."""
    per = {}
    for a, arm in ARMS.items():
        if arms is not None and a not in arms: continue
        st = SA[a][MI]; m_ = arm & wmask & np.isfinite(y)
        on, off = m_ & (st == 1), m_ & (st == 0)
        if on.any() and off.any():
            per[a] = (float(y[on].mean() - y[off].mean()), int(on.sum()), int(off.sum()), int((m_ & (st == -1)).sum()),
                      float(y[on].mean()), float(y[m_ & (st >= 0)].mean()))
    return (float(np.mean([v[0] for v in per.values()])) if per else np.nan), per

def boot(SA, y, wmask, block=True, B=5000):
    """5 % one-sided bound of Δ: stationary bootstrap over days (mean block 20) or iid days; all arms resampled together."""
    ud = np.unique(DI[wmask]); nd = len(ud); pos = {d: i for i, d in enumerate(ud)}
    A = list(ARMS); So, Co, Sf, Cf = (np.zeros((nd, len(A))) for _ in range(4))
    for j, a in enumerate(A):
        st = SA[a][MI]; m_ = ARMS[a] & wmask & np.isfinite(y)
        for flag, S_, C_ in ((1, So, Co), (0, Sf, Cf)):
            e = np.flatnonzero(m_ & (st == flag)); ii = np.searchsorted(ud, DI[e])
            np.add.at(S_[:, j], ii, y[e]); np.add.at(C_[:, j], ii, 1)
    out = np.empty(B)
    for b0 in range(0, B, 500):
        bb = min(500, B - b0); W = np.zeros((bb, nd), np.float32)
        for k in range(bb):
            if block:
                st0 = rng.integers(nd, size=nd); new = rng.random(nd) < 1 / 20; new[0] = True
                grp = np.cumsum(new) - 1; first = np.flatnonzero(new)
                ii = (st0[first][grp] + (np.arange(nd) - first[grp])) % nd
            else:
                ii = rng.integers(nd, size=nd)
            W[k] = np.bincount(ii, minlength=nd)
        so, co, sf, cf = W @ So, W @ Co, W @ Sf, W @ Cf
        with np.errstate(invalid="ignore", divide="ignore"):
            dd = so / co - sf / cf
        out[b0:b0 + bb] = np.nanmean(dd, axis=1)
    return float(np.nanpercentile(out, 100 * ALPHA))

res = {"seal": SEAL, "breadth_p90": BQ90, "main": {}, "descriptive": {}}
SA = {L: {a: states(v, Mv, L)[0] for a, v in ARMS.items()} for L in (6, 12, 24)}
log("ON share of decided months (L=12)", {a: round(float((s == 1).sum() / max((s >= 0).sum(), 1)), 2) for a, s in SA[12].items()})
main = {}
for w in WIN:
    d_, per = delta(SA[12], Mv, WM[w]); yrs = {}
    for y_ in sorted(set(X.d.str[:4][WM[w]])):
        yrs[y_] = round(delta(SA[12], Mv, WM[w] & (X.d.str[:4].to_numpy() == y_))[0], 3)
    main[w] = {"delta": round(d_, 3), "arms_pos": f"{sum(v[0] > 0 for v in per.values())}/{len(per)}",
               "per_arm": {a: {"on_minus_off": round(v[0], 3), "n_on": v[1], "n_off": v[2], "n_none": v[3], "on_mean": round(v[4], 3), "always_mean": round(v[5], 3)} for a, v in per.items()},
               "trader_on_mean": round(float(np.mean([v[4] for v in per.values()])), 3), "trader_always_mean": round(float(np.mean([v[5] for v in per.values()])), 3),
               "yearly": yrs}
    log(f"{w:7s} Δ {main[w]['delta']:+.3f} | arms + {main[w]['arms_pos']} | ON {main[w]['trader_on_mean']:+.3f} vs always {main[w]['trader_always_mean']:+.3f} | years {yrs}")
stop = main["MINE"]["delta"] < FT
for w in ("MINE", "VERIFY"):
    main[w]["block_bound"] = round(boot(SA[12], Mv, WM[w], True), 3); main[w]["day_bound"] = round(boot(SA[12], Mv, WM[w], False), 3)
    log(w, "block bound", main[w]["block_bound"], "day bound", main[w]["day_bound"])
v = main["VERIFY"]; npos = int(v["arms_pos"].split("/")[0])
if stop: verdict = "STOP (first test)"
elif v["delta"] >= BAR and v["block_bound"] > 0 and npos >= 12: verdict = "SUPPORTED"
elif v["delta"] >= BAR / 2 and v["day_bound"] > 0: verdict = "WEAK"
else: verdict = "NULL"
main["first_test_STOP"] = bool(stop); main["VERDICT"] = verdict; res["main"] = main
log("VERDICT", verdict)

# ── placebo: circular shift of the monthly state series (same offset for all arms) ──
pl = {"MINE": [], "VERIFY": []}
for _ in range(1000):
    k = int(rng.integers(12, NM - 12)); SS = {a: np.roll(s, k) for a, s in SA[12].items()}
    for w in pl: pl[w].append(delta(SS, Mv, WM[w])[0])
res["descriptive"]["placebo (circular shift, 1000)"] = {w: {"p95": round(float(np.nanpercentile(pl[w], 95)), 3), "mean": round(float(np.nanmean(pl[w])), 3),
    "observed_pct": round(float((np.array(pl[w]) < main[w]["delta"]).mean() * 100), 1)} for w in pl}
log("placebo", res["descriptive"]["placebo (circular shift, 1000)"])
DS = res["descriptive"]
for L in (6, 24):
    DS[f"L={L}"] = {w: {"delta": round(delta(SA[L], Mv, WM[w])[0], 3), "arms_pos": "{}/{}".format(*(lambda p: (sum(x[0] > 0 for x in p.values()), len(p)))(delta(SA[L], Mv, WM[w])[1]))} for w in WIN}
    log(f"L={L}", DS[f"L={L}"])
DS["Book60 M (h20-decided states)"] = {w: round(delta(SA[12], M60v, WM[w])[0], 3) for w in WIN}
log("Book60", DS["Book60 M (h20-decided states)"])
ALLARM = np.ones(len(X), bool); Sall = states(ALLARM, Mv, 12)[0]
ga = {}
for w in WIN:
    st = Sall[MI]; m_ = WM[w]
    on, off = m_ & (st == 1), m_ & (st == 0)
    ga[w] = {"on_minus_off": round(float(Mv[on].mean() - Mv[off].mean()), 3) if on.any() and off.any() else None, "n_on": int(on.sum()), "n_off": int(off.sum())}
DS["ALL liquid P89 under the rule"] = ga; log("ALL P89", ga)

# PC version (P89_LADDER cells, arm vs the rest of P89, window base means) — descriptive
mc = WM["MINE"]
cuts = {k: np.nanpercentile(X[k].to_numpy()[mc], [33.33, 66.67]) for k in ("atrp", "pos60", "d89", "body")}
CELL = X.band.to_numpy(np.int64); fin = np.ones(len(X), bool)
for k in cuts:
    x = X[k].to_numpy(float); fin &= np.isfinite(x); CELL = CELL * 3 + np.digitize(np.nan_to_num(x), cuts[k])
CELL = np.where(fin, CELL, -1); NS = int(CELL.max()) + 1
def pc_of(arm):
    out = np.full(len(X), np.nan); base = ~arm
    for w in WIN:
        mb = base & WM[w] & (CELL >= 0); s = np.bincount(CELL[mb], Mv[mb], NS); k = np.bincount(CELL[mb], None, NS)
        mean = np.where(k >= 20, s / np.maximum(k, 1), np.nan); a = arm & WM[w] & (CELL >= 0); out[a] = Mv[a] - mean[CELL[a]]
    return out
PCS = {a: pc_of(v) for a, v in ARMS.items()}
SP = {a: states(ARMS[a], PCS[a], 12)[0] for a in ARMS}
dpc = {}
for w in WIN:
    per = {}
    for a in ARMS:
        st = SP[a][MI]; y = PCS[a]; m_ = ARMS[a] & WM[w] & np.isfinite(y)
        on, off = m_ & (st == 1), m_ & (st == 0)
        if on.any() and off.any(): per[a] = float(y[on].mean() - y[off].mean())
    dpc[w] = {"delta": round(float(np.mean(list(per.values()))), 3), "arms_pos": f"{sum(x > 0 for x in per.values())}/{len(per)}"}
DS["PC version (trailing PC → PC)"] = dpc; log("PC version", dpc)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
