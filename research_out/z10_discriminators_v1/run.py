"""Z10_DISCRIMINATORS_V1 — DESCRIPTIVE mining (user 2026-12-01: "shen tviton yvela signali … z10 tan ertad … rame uketesi kanonzomiereba"). Same engine as X200_DISCRIMINATORS_V1, events = Z10 bars (zone_pcross tz == Z10).
X200_DISCRIMINATORS_V1 — DESCRIPTIVE mining (user 2026-12-01, DIS chart: "how to tell a good EMA200 cross / P89 from a bad one,
which app signals say up and which say down"). Events (full eligible universe, ≥ 220 bars history):
  X200 = first close above EMA200 (c > e200, c[-1] ≤ e200[-1]);  P89 = open < EMA89 < close.
For every lake atom with 2004+ history (hist=True marks, EDGE:*, dense P:/C: values) and two windows (on t; any of t-5..t):
delta = mean h20 market-excess of events WITH the atom − WITHOUT, per era 2004-12 / 2013-21 / 2022-26. Kept: n_with ≥ 150 per era.
REPLICATED = same sign in all 3 eras and |delta| ≥ 0.5 in each. Multiplicity: the same count on outcomes shuffled within era (×3).
Entry open t+1, exit close t+20; descriptive — candidates only, a sealed study decides."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close"]); o = Bx.open.to_numpy(float); c = Bx.close.to_numpy(float)
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)}); del Bx
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.astype(str) == "Z10"]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]
Z10 = np.zeros(N, bool); Z10[key.merge(zz[["sym", "d"]], on=["sym", "d"]).i.to_numpy()] = True; del key, zz
@njit(cache=False)
def ema(c, tid, span):
    n = len(c); out = np.full(n, np.nan); a = 2.0 / (span + 1); cnt = 0; e = 0.0
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: cnt = 0
        e = c[i] if cnt == 0 else a * c[i] + (1 - a) * e; cnt += 1
        if cnt >= 220: out[i] = e
    return out
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
e89, e200 = ema(c, tid, 89), ema(c, tid, 200)
samep = np.r_[False, tid[1:] == tid[:-1]]
X200 = samep & (c > e200) & (np.r_[np.nan, c[:-1]] <= np.r_[np.nan, e200[:-1]])
P89 = (o < e89) & (c > e89)
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
ok = U; nn = np.bincount(day[ok], minlength=nd); ss = np.bincount(day[ok], r20[ok], minlength=nd)
EX = r20 - np.divide(ss, nn, out=np.full(nd, np.nan), where=nn > 0)[day]
ERA = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2)).astype(np.int8)
cov = st.meta["coverage"]
marks = [n for n in st.idx if (cov.get(n, {}).get("hist") or n.startswith("EDGE:")) and not n.startswith(("P:", "C:"))]
print("atoms with 2004+ history", len(marks), flush=True)
buf = np.zeros(N, bool)
rng = np.random.default_rng(20261201)
def run(evname, EV):
    ev = np.flatnonzero(EV & U); x = EX[ev]; er = ERA[ev]
    shuf = []
    for s in range(3):
        xs = x.copy()
        for e in range(3):
            m = er == e; xs[m] = rng.permutation(xs[m])
        shuf.append(xs)
    base = {e: (int((er == e).sum()), float(x[er == e].mean())) for e in range(3)}
    print(evname, "events", len(ev), "era n/mean", base, flush=True)
    out = []
    def score(name, win, has):
        rec = {"atom": name, "win": win}; good = True
        for e in range(3):
            m = er == e; a = has & m; b = ~has & m
            if a.sum() < 150 or b.sum() < 150: good = False; break
            rec[f"n{e}"] = int(a.sum()); rec[f"d{e}"] = round(float(x[a].mean() - x[b].mean()), 3); rec[f"w{e}"] = round(float(x[a].mean()), 3)
        if not good: return None
        rec["sh"] = []
        for xs in shuf:
            rec["sh"].append([float(xs[has & (er == e)].mean() - xs[~has & (er == e)].mean()) for e in range(3)])
        return rec
    for nm in marks:
        rows = st.atom_rows(nm)
        buf[rows] = True; has0 = buf[ev].copy()
        hasw = has0.copy()
        for k in range(1, 6):
            idx = ev - k; okk = (idx >= 0); idx2 = np.where(okk, idx, 0)
            hasw |= okk & buf[idx2] & (tid[idx2] == tid[ev])
        buf[rows] = False
        for win, has in (("t", has0), ("t-5..t", hasw)):
            r = score(nm, win, has)
            if r: out.append(r)
    for dn in st.meta["dense"]:
        if dn == "C:junk": continue
        arr = np.asarray(st.dense_arr(dn))[ev]
        for val in np.unique(arr):
            if val < 0: continue
            r = score(f"{dn}={int(val)}", "t", arr == val)
            if r: out.append(r)
    def rep(r, d):  # replicated rule on deltas d (list of 3)
        return (all(v >= 0.5 for v in d)) or (all(v <= -0.5 for v in d))
    nrep = sum(rep(r, [r["d0"], r["d1"], r["d2"]]) for r in out)
    nsh = [sum(rep(r, r["sh"][s]) for r in out) for s in range(3)]
    print(evname, "tested", len(out), "REPLICATED", nrep, "| shuffled", nsh, flush=True)
    for r in out: r["rep"] = rep(r, [r["d0"], r["d1"], r["d2"]]); r["min_abs"] = round(min(abs(r["d0"]), abs(r["d1"]), abs(r["d2"])), 3); del r["sh"]
    return {"events": len(ev), "base": base, "tested": len(out), "replicated": nrep, "shuffled_replicated": nsh, "atoms": out}
res = {"name": "Z10_DISCRIMINATORS_V1", "status": "DESCRIPTIVE mining"}
for evname, EV in (("Z10", Z10),):
    R = run(evname, EV); res[evname] = R
    reps = sorted([r for r in R["atoms"] if r["rep"]], key=lambda r: -r["min_abs"])
    for sign, lab in ((1, "UP (boosters)"), (-1, "DOWN (vetoes)")):
        print(f"\n== {evname} {lab}")
        for r in [r for r in reps if np.sign(r["d0"]) == sign][:25]:
            print(f"  {r['atom'][:52]:52} {r['win']:7} n {r['n0']:6}/{r['n1']:6}/{r['n2']:6} | Δ {r['d0']:+.2f} {r['d1']:+.2f} {r['d2']:+.2f} | with {r['w0']:+.2f} {r['w1']:+.2f} {r['w2']:+.2f}")
json.dump(res, open(f"{H}/RESULT.json", "w"), ensure_ascii=False); print("wrote")
