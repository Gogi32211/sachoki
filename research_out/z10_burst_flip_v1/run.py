"""Z10_BURST_FLIP_V1 — DESCRIPTIVE interaction mining (user 2026-12-02: "moculobis afetqeba sxva signalebtan ertad … mere piriqit
kargi xdeba?"). Z10 bars; burst B = T|💥15m|O≥3 lime on t (opening 15m volume ≥ 3× — alone Δ −0.53/−0.33/−0.75). For every lake atom
A (2004+ history, on t or t-5..t) and dense value: Δ_A = mean h20 market-excess of Z10&A&B − Z10&A&¬B, per era 2004-12 / 2013-21 /
2022-26 (n ≥ 150 in both cells per era). FLIP = Δ_A ≥ +0.3 in all three eras (burst turns good inside A). Chance: 3 within-era shuffles."""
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
Z = np.zeros(N, bool); Z[key.merge(zz[["sym", "d"]], on=["sym", "d"]).i.to_numpy()] = True; del key, zz
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
ev = np.flatnonzero(Z & U); x = EX[ev]; er = np.where(yr[ev] <= 2012, 0, np.where(yr[ev] <= 2021, 1, 2))
Bm = np.zeros(N, bool); Bm[st.atom_rows("T|💥15m|O≥3 lime")] = True; B = Bm[ev]
print("Z10", len(ev), "burst share by era", [round(float(B[er == e].mean()), 3) for e in range(3)],
      "burst Δ by era", [round(float(x[(er == e) & B].mean() - x[(er == e) & ~B].mean()), 2) for e in range(3)], flush=True)
rng = np.random.default_rng(20261202); SH = []
for s in range(3):
    xs = x.copy()
    for e in range(3):
        m = er == e; xs[m] = rng.permutation(xs[m])
    SH.append(xs)
cov = st.meta["coverage"]
marks = [n for n in st.idx if (cov.get(n, {}).get("hist") or n.startswith("EDGE:")) and not n.startswith(("P:", "C:")) and n != "T|💥15m|O≥3 lime"]
buf = np.zeros(N, bool); out = []
def score(name, win, A):
    rec = {"atom": name, "win": win}
    for e in range(3):
        m = er == e; a = A & B & m; b = A & ~B & m
        if a.sum() < 150 or b.sum() < 150: return None
        rec[f"n{e}"] = int(a.sum()); rec[f"d{e}"] = round(float(x[a].mean() - x[b].mean()), 3); rec[f"wB{e}"] = round(float(x[a].mean()), 3)
    rec["sh"] = [[float(xs[A & B & (er == e)].mean() - xs[A & ~B & (er == e)].mean()) for e in range(3)] for xs in SH]
    return rec
for nm in marks:
    rows = st.atom_rows(nm); buf[rows] = True; h0 = buf[ev].copy(); hw = h0.copy()
    for k in range(1, 6):
        i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); hw |= ok & buf[i3] & (tid[i3] == tid[ev])
    buf[rows] = False
    for win, A in (("t", h0), ("t-5..t", hw)):
        r = score(nm, win, A)
        if r: out.append(r)
for dn in st.meta["dense"]:
    if dn == "C:junk": continue
    arr = np.asarray(st.dense_arr(dn))[ev]
    for v in np.unique(arr):
        if v < 0: continue
        r = score(f"{dn}={int(v)}", "t", arr == v)
        if r: out.append(r)
flip = lambda d: all(v >= 0.3 for v in d)
nf = sum(flip([r["d0"], r["d1"], r["d2"]]) for r in out); nsh = [sum(flip(r["sh"][s]) for r in out) for s in range(3)]
print("tested", len(out), "FLIP (burst Δ ≥ +0.3 all eras)", nf, "| shuffled", nsh, flush=True)
for r in out: r["flip"] = flip([r["d0"], r["d1"], r["d2"]]); del r["sh"]
top = sorted([r for r in out if r["flip"]], key=lambda r: -min(r["d0"], r["d1"], r["d2"]))
for r in top[:30]:
    print(f"  {r['atom'][:48]:48} {r['win']:7} Δ_burst {r['d0']:+.2f} {r['d1']:+.2f} {r['d2']:+.2f} | burst cell {r['wB0']:+.2f} {r['wB1']:+.2f} {r['wB2']:+.2f} | n {r['n0']}/{r['n1']}/{r['n2']}")
json.dump({"name": "Z10_BURST_FLIP_V1", "tested": len(out), "flip": nf, "shuffled": nsh, "atoms": out}, open(f"{H}/RESULT.json", "w"), ensure_ascii=False)
print("wrote")
