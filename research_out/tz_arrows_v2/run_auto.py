"""TZ_ARROWS_V2 AUTO (2026-12-02, fixed before Z4): Fourier (〰 FURIE) atoms excluded; |t| threshold = the smallest of 2.5 / 3.0 / 3.5 / 4.0
whose 2004-12 shuffled count ≤ 5 % of the real count (real ≥ 5); none → the code gets no arrows.
TZ_ARROWS_V2 T25 (2026-12-02): selection = |day-clustered t| ≥ 2.5 on 2004-12 — calibrated on the 2004-12 SHUFFLE (Z6: 33 real vs 1 shuffled, BH-FDR selected 0). Rest unchanged.
TZ_ARROWS_V2 STRICT (2026-12-02, after Z10 showed fixed-threshold selection ≈ chance). Changes fixed BEFORE running Z6:
 step 2 selection = day-clustered t on 2004-12 (with-group per-day means), Benjamini-Hochberg FDR q 0.05 over all candidates,
 plus n_with ≥ 300, share 0.5-50 %, |Δ0| ≥ 0.20; step 3 family Jaccard ≥ 0.6. Everything else as below.
TZ_ARROWS_V2 — one code at a time, done carefully (user 2026-12-02: "v2 … sachkaoba rom ar gamogivides … pirvel rigshi mxolod Z10").
All rules fixed BEFORE looking at 2013-26:
 1 Outcome: h20 market-excess (entry open t+1). MATCHED residual = EX − mean EX of the same code's bars in the same era × ATR quintile
   (C:atrq) × price band (C:band) → every Δ below is ATR- and price-band-matched inside the code.
 2 Atoms: every lake atom with 2004+ history (+ dense P: values; C:atrq / C:band themselves excluded), windows t and t-5..t.
   Δ = mean resid(with) − mean resid(without). SELECT on 2004-12 only: |Δ0| ≥ 0.30, n_with ≥ 300, share 0.5-50 %.
 3 Families: selected atoms ordered by |Δ0|; an atom joins an earlier family if its 2004-12 co-occurrence Jaccard with the family
   lead ≥ 0.8 (same event bars), else it starts a new family. A family is present on a bar if any member is.
 4 Score = #up families present − #down families present. ARROWS (fixed a priori): ↑ score ≥ +2, ↓ score ≤ −2, else none.
 5 Test on 2013-21 and 2022-26 (never used above): ↑ − none and ↓ − none on the matched residual — mean, median, win %, n, days,
   per-year table; liquid-500 separately. Raw (unmatched) numbers shown beside.
 6 Chance: steps 2-5 repeated on residuals shuffled within era × ATR q × band.
usage: run_auto.py Z10 [--thr 2.5 = user-forced threshold → RESULT_<code>_forced.json, exploratory]"""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
CODE = sys.argv[1]; ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close", "avg_vol_20d"]); o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d"))
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)}); del Bx
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.astype(str) == CODE]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]
EVM = np.zeros(N, bool); EVM[key.merge(zz[["sym", "d"]], on=["sym", "d"]).i.to_numpy()] = True; del key, zz
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); LIQ = U & (rk <= 500)
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
ev = np.flatnonzero(EVM & U & (atrq >= 0) & (band >= 0)); E = len(ev)
er = np.where(yr[ev] <= 2012, 0, np.where(yr[ev] <= 2021, 1, 2)); x = EX[ev]; raw = r20[ev]
cell = er * 100 + band[ev] * 10 + atrq[ev]
cm = pd.Series(x).groupby(cell).transform("mean").to_numpy(); res_ = x - cm          # matched residual
rng = np.random.default_rng(20261202); res_s = res_.copy()
for cc in np.unique(cell):
    m = np.flatnonzero(cell == cc); res_s[m] = rng.permutation(res_s[m])
liq = LIQ[ev]; yrs = yr[ev]; dd = day[ev]
print(f"{CODE}: {E} bars · era n", [int((er == e).sum()) for e in range(3)], flush=True)
prevs = []
for k in range(1, 6):
    i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
cov = st.meta["coverage"]
marks = [n for n in st.idx if (cov.get(n, {}).get("hist") or n.startswith("EDGE:")) and not n.startswith(("P:", "C:")) and st.nrows[st.idx[n]] >= 300]
buf = np.zeros(N, bool)
def delta(h, r):
    return [float(r[h & (er == e)].mean() - r[~h & (er == e)].mean()) if (h & (er == e)).sum() and (~h & (er == e)).sum() else np.nan for e in range(3)]
from math import erf, sqrt
cand = {"real": [], "shuf": []}; MEM = {}
d0i = dd[er == 0]; days0, inv0 = np.unique(d0i, return_inverse=True)
def tstat(h, r):
    m = er == 0; w = h & m; wo = ~h & m
    if w.sum() < 300: return None
    rw = r[w]; dw = inv0[np.flatnonzero(w[m])]
    cnt = np.bincount(dw, minlength=len(days0)); sm = np.bincount(dw, rw, minlength=len(days0)); k = cnt > 0
    dm = sm[k] / cnt[k]; sew = dm.std(ddof=1) / np.sqrt(k.sum())
    rwo = r[wo]; dwo = inv0[np.flatnonzero(wo[m])]
    cnt2 = np.bincount(dwo, minlength=len(days0)); sm2 = np.bincount(dwo, rwo, minlength=len(days0)); k2 = cnt2 > 0
    dm2 = sm2[k2] / cnt2[k2]; sewo = dm2.std(ddof=1) / np.sqrt(k2.sum())
    d = float(rw.mean() - rwo.mean()); t = d / np.sqrt(sew ** 2 + sewo ** 2)
    return d, t
TESTS = {"real": [], "shuf": []}
def consider(name, win, h):
    n0 = int((h & (er == 0)).sum()); sh0 = n0 / max(int((er == 0).sum()), 1)
    if n0 < 300 or not (0.005 <= sh0 <= 0.5) or "FURIE" in name: return
    NTESTS[0] += 1
    for tag, r in (("real", res_), ("shuf", res_s)):
        dt = tstat(h, r)
        if dt and abs(dt[0]) >= 0.20:
            p = 1 - erf(abs(dt[1]) / sqrt(2))                       # two-sided normal p
            TESTS[tag].append((name, win, dt[0], dt[1], p))
NTESTS = [0]
for nm in marks:
    rows = st.atom_rows(nm); buf[rows] = True; h0 = buf[ev].copy(); hw = h0.copy()
    for i3, okk in prevs: hw |= okk & buf[i3]
    buf[rows] = False
    consider(nm, "t", h0); consider(nm, "t-5..t", hw)
for dn in st.meta["dense"]:
    if dn in ("C:junk", "C:atrq", "C:band"): continue
    arr = np.asarray(st.dense_arr(dn))[ev]
    for v in np.unique(arr):
        if v >= 0: consider(f"{dn}={int(v)}", "t", arr == v)
def families(sel):
    fam = []
    for name, win, d0 in sorted(sel, key=lambda t: -abs(t[2])):
        h = MEM[(name, win)] & (er == 0); placed = False
        for f in fam:
            lead = f["lead_h"]; inter = (h & lead).sum(); uni = (h | lead).sum()
            if uni and inter / uni >= 0.6:
                f["members"].append(f"{name} [{win}]"); f["h"] |= MEM[(name, win)]; placed = True; break
        if not placed:
            fam.append({"lead": f"{name} [{win}]", "d0": round(d0, 3), "sign": 1 if d0 > 0 else -1, "members": [f"{name} [{win}]"],
                        "lead_h": h, "h": MEM[(name, win)].copy()})
    return fam
def evaluate(fam, r, tag):
    score = np.zeros(E, int)
    for f in fam: score += f["sign"] * f["h"]
    arrow = np.where(score >= 2, "up", np.where(score <= -2, "dn", "none"))
    out = {"n_families": len(fam), "up_fams": sum(f["sign"] > 0 for f in fam), "dn_fams": sum(f["sign"] < 0 for f in fam), "eras": {}}
    for e in range(3):
        base = (er == e) & (arrow == "none"); row = {"share": {a: round(float(((er == e) & (arrow == a)).mean() / max((er == e).mean(), 1e-9)), 3) for a in ("up", "none", "dn")}}
        for a in ("up", "dn"):
            m = (er == e) & (arrow == a)
            if m.sum() < 50: row[a] = None; continue
            row[a] = {"n": int(m.sum()), "days": int(len(np.unique(dd[m]))), "d_mean": round(float(r[m].mean() - r[base].mean()), 3),
                      "d_median": round(float(np.median(r[m]) - np.median(r[base])), 3),
                      "win": round(float((raw[m] > 0).mean() * 100), 1), "win_none": round(float((raw[base] > 0).mean() * 100), 1),
                      "raw_vs_mkt": round(float(x[m].mean()), 3), "raw_vs_mkt_none": round(float(x[base].mean()), 3)}
            if tag == "real":
                lm = m & liq; lb = base & liq
                row[a]["liquid_d_mean"] = round(float(r[lm].mean() - r[lb].mean()), 3) if lm.sum() >= 50 and lb.sum() >= 50 else None
                row[a]["liquid_n"] = int(lm.sum())
        out["eras"][e] = row
    lv = {}
    for e in range(3):
        lv[e] = {}
        for sc in range(-4, 5):
            m = (er == e) & (np.clip(score, -4, 4) == sc)
            if m.sum() >= 100: lv[e][sc] = [int(m.sum()), round(float(r[m].mean()), 3)]
    out["score_levels"] = lv
    if tag == "real":
        yt = {}
        for a in ("up", "dn"):
            yy = {}
            for y in range(2004, 2027):
                m = (yrs == y) & (arrow == a); b = (yrs == y) & (arrow == "none")
                if m.sum() >= 30: yy[y] = round(float(r[m].mean() - r[b].mean()), 2)
            yt[a] = yy
        out["years"] = yt
    return out
def bh(lst, m, q=0.05):
    ps = sorted(lst, key=lambda t: t[4]); keep = []
    for i, t in enumerate(ps, 1):
        if t[4] <= q * i / m: keep = ps[:i]
    return keep
M = NTESTS[0]
THR = None
for thr in (2.5, 3.0, 3.5, 4.0):
    nr = sum(abs(t[3]) >= thr for t in TESTS["real"]); ns = sum(abs(t[3]) >= thr for t in TESTS["shuf"])
    print(f"  |t|≥{thr}: real {nr} · shuffled {ns}", flush=True)
    if THR is None and nr >= 5 and ns <= 0.05 * nr: THR = thr
FORCED = None
if "--thr" in sys.argv:                      # user override (2026-12-02 Z5: "mainc gamikete isrebi … chartze me tviton davatvaliereb") — EXPLORATORY
    FORCED = float(sys.argv[sys.argv.index("--thr") + 1]); print(f"threshold rule gave {THR}; FORCED to {FORCED} by user (exploratory)", flush=True); THR = FORCED
print("threshold:", THR, flush=True)
for tag in ("real", "shuf"):
    cand[tag] = [(n, w, d) for n, w, d, t, p in TESTS[tag] if THR is not None and abs(t) >= THR]
print(f"tests {M} · selected real {len(cand['real'])} · shuffled {len(cand['shuf'])}", flush=True)
need = set((n, w) for tag in cand for n, w, d in cand[tag])
for nm, win in need:
    if nm.startswith(("P:", "C:")):
        a_, v_ = nm.split("="); MEM[(nm, win)] = np.asarray(st.dense_arr(a_))[ev] == int(v_); continue
    rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev].copy()
    if win != "t":
        for i3, okk in prevs: h |= okk & buf[i3]
    buf[rows] = False; MEM[(nm, win)] = h
fr = families(cand["real"]); fs = families(cand["shuf"])
R = {"code": CODE, "threshold": THR, "selected_atoms": len(cand["real"]), "selected_atoms_shuffled": len(cand["shuf"]),
     "families": [{k: v for k, v in f.items() if k not in ("lead_h", "h")} for f in fr],
     "real": evaluate(fr, res_, "real"), "shuffled": evaluate(fs, res_s, "shuf")}
R["forced"] = FORCED
json.dump(R, open(f"{H}/RESULT_{CODE}_" + ("forced" if FORCED else "auto") + ".json", "w"), indent=1, ensure_ascii=False, default=str)
print(f"selected atoms (2004-12): {R['selected_atoms']} real vs {R['selected_atoms_shuffled']} shuffled · families {len(fr)} (↑ {R['real']['up_fams']} / ↓ {R['real']['dn_fams']}) vs shuffled {len(fs)}")
for tag in ("real", "shuffled"):
    print(f"\n== {tag}")
    for e, lab in ((0, "2004-12 (selection)"), (1, "2013-21 TEST"), (2, "2022-26 TEST")):
        row = R[tag]["eras"][e]; s = row["share"]
        def f(a):
            v = row[a]
            if not v: return "n<50"
            lq = f" · liquid {v['liquid_d_mean']:+.2f}(n{v['liquid_n']})" if v.get("liquid_d_mean") is not None else ""
            return f"Δ {v['d_mean']:+.2f} med {v['d_median']:+.2f} win {v['win']:.0f}% vs {v['win_none']:.0f}% n{v['n']} d{v['days']}{lq}"
        print(f"  {lab:20} share ↑{s['up']*100:4.1f}% ↓{s['dn']*100:4.1f}% | ↑ {f('up')} | ↓ {f('dn')}")
print("\nscore levels (n, mean matched resid) by era:", R["real"]["score_levels"])
print("\nper-year Δ (↑ − none):", R["real"]["years"]["up"])
print("per-year Δ (↓ − none):", R["real"]["years"]["dn"])
print("\nfamilies (lead · Δ 2004-12 · size):")
for fm in R["families"]:
    print(f"  {'↑' if fm['sign'] > 0 else '↓'} {fm['lead'][:60]:60} {fm['d0']:+.2f}  ({len(fm['members'])})")
