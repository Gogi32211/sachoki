"""TZ_MINE_ALL_V1 — every TZ code × every app signal (+ pairs), selection on 2004-12, test on 2013-21 and 2022-26 (user 2026-12-02:
"safuzvliani gaakete, yvela xazis signali sheamowme … ramodenime signalis tanxvedra aRmoCndeba mniSvnelovani").
Events: each TZ code (zone_pcross daily tz) on eligible lake bars with a matured h20 market-excess (entry open t+1).
SINGLES: every lake atom with 2004+ history (marks, EDGE:*, v4:*, T|row|token, dense P:/C: values) on t and on t-5..t.
  Δ = mean(code & atom) − mean(code & ¬atom) per era.  SELECT on 2004-12: share 0.5-50 %, n ≥ 300 both cells, |Δ0| ≥ 0.30.
  PASS (out of sample): same sign as Δ0 in 2013-21 AND 2022-26, |Δ| ≥ 0.20 in both, n ≥ 150.
PAIRS: per code the 30 strongest selected singles (by |Δ0|); every pair A∧B. SELECT: n ≥ 300 in 2004-12, |Δ0| ≥ 0.30 and better than
  each single on its own side by ≥ 0.20 (synergy). PASS: same sign + |Δ| ≥ 0.20 in both test eras (n ≥ 100) and still better than
  the better single in both test eras.
CHANCE: the whole pipeline repeated on outcomes shuffled within code × era (1 shuffle) → expected false passes per code."""
import os, sys, json, time
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "close"]); o = Bx.open.to_numpy(float); c = Bx.close.to_numpy(float)
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)}); del Bx
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.notna()]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]; zz["tz"] = zz.tz.astype(str)
j = key.merge(zz, on=["sym", "d"]); TZ = np.full(N, "", object); TZ[j.i.to_numpy()] = j.tz.to_numpy(); del key, zz, j
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
codes = [k for k, v in pd.Series(TZ[U & (TZ != "")]).value_counts().items() if v >= 3000]
cmap = {k: i for i, k in enumerate(codes)}; K = len(codes)
ev = np.flatnonzero(U & np.isin(TZ, codes)).astype(np.int64)
cid = np.array([cmap[t] for t in TZ[ev]], np.int64); er = np.where(yr[ev] <= 2012, 0, np.where(yr[ev] <= 2021, 1, 2)).astype(np.int64)
g = cid * 3 + er; G = K * 3; x = EX[ev]
rng = np.random.default_rng(20261202); xs = x.copy()
for gg in range(G):
    m = np.flatnonzero(g == gg); xs[m] = rng.permutation(xs[m])
cntT = np.bincount(g, minlength=G).astype(float); sumT = np.bincount(g, x, minlength=G); sumTs = np.bincount(g, xs, minlength=G)
log("codes", K, "events", len(ev))
prevs = []
for k in range(1, 6):
    i2 = ev - k; ok = (i2 >= 0); i3 = np.where(ok, i2, 0); prevs.append((i3.astype(np.int64), ok & (tid[i3] == tid[ev])))
cov = st.meta["coverage"]
marks = [n for n in st.idx if (cov.get(n, {}).get("hist") or n.startswith("EDGE:")) and not n.startswith(("P:", "C:")) and st.nrows[st.idx[n]] >= 300]
buf = np.zeros(N, bool)
def deltas(has, xx, sT):
    wc = np.bincount(g[has], minlength=G).astype(float); ws = np.bincount(g[has], xx[has], minlength=G)
    oc = cntT - wc; os_ = sT - ws
    with np.errstate(divide="ignore", invalid="ignore"):
        d = ws / wc - os_ / oc
    return d.reshape(K, 3), wc.reshape(K, 3), oc.reshape(K, 3)
def select_pass(d, wc, oc):
    sh0 = wc[:, 0] / (wc[:, 0] + oc[:, 0])
    sel = (sh0 >= 0.005) & (sh0 <= 0.5) & (wc[:, 0] >= 300) & (oc[:, 0] >= 300) & (np.abs(d[:, 0]) >= 0.30)
    s = np.sign(d[:, 0])
    pas = sel & (np.sign(d[:, 1]) == s) & (np.sign(d[:, 2]) == s) & (np.abs(d[:, 1]) >= 0.2) & (np.abs(d[:, 2]) >= 0.2) & (wc[:, 1] >= 150) & (wc[:, 2] >= 150)
    return sel, pas
SEL = {k: [] for k in codes}; nsel = np.zeros(K, int); npass = np.zeros(K, int); npass_s = np.zeros(K, int)
def handle(name, win, has):
    d, wc, oc = deltas(has, x, sumT); sel, pas = select_pass(d, wc, oc)
    ds, wcs, ocs = deltas(has, xs, sumTs); sels, pass_s = select_pass(ds, wcs, ocs)
    npass_s[:] += pass_s
    for ci in np.flatnonzero(sel):
        nsel[ci] += 1; npass[ci] += pas[ci]
        SEL[codes[ci]].append({"atom": name, "win": win, "d": [round(float(v), 3) for v in d[ci]], "n": [int(v) for v in wc[ci]], "pass": bool(pas[ci])})
for ii, nm in enumerate(marks):
    rows = st.atom_rows(nm); buf[rows] = True; h0 = buf[ev]
    hw = h0.copy()
    for i3, okk in prevs: hw |= okk & buf[i3]
    buf[rows] = False
    handle(nm, "t", h0); handle(nm, "t-5..t", hw)
    if ii % 500 == 0: log("atoms", ii, "/", len(marks))
for dn in st.meta["dense"]:
    if dn == "C:junk": continue
    arr = np.asarray(st.dense_arr(dn))[ev]
    for v in np.unique(arr):
        if v >= 0: handle(f"{dn}={int(v)}", "t", arr == v)
log("singles done")
# ---- pairs ----
PAIRS = {}; ppass = np.zeros(K, int); psel = np.zeros(K, int); ppass_s = np.zeros(K, int)
def has_of(name, win, idx):
    if name.startswith(("P:", "C:")):
        a, v = name.split("="); return np.asarray(st.dense_arr(a))[ev[idx]] == int(v)
    rows = st.atom_rows(name); buf[rows] = True; h = buf[ev[idx]]
    if win != "t":
        h = h.copy()
        for i3, okk in prevs: h |= okk[idx] & buf[i3[idx]]
    buf[rows] = False; return h
for ci, code in enumerate(codes):
    idx = np.flatnonzero(cid == ci); xe, xse, ee = x[idx], xs[idx], er[idx]
    top = sorted(SEL[code], key=lambda r: -abs(r["d"][0]))[:30]
    if len(top) < 2: continue
    M = [has_of(r["atom"], r["win"], idx) for r in top]
    out = []
    def dl(h, xx):
        return [float(xx[h & (ee == e)].mean() - xx[~h & (ee == e)].mean()) if (h & (ee == e)).sum() and (~h & (ee == e)).sum() else np.nan for e in range(3)]
    for a in range(len(top)):
        for b in range(a + 1, len(top)):
            h = M[a] & M[b]; n = [int((h & (ee == e)).sum()) for e in range(3)]
            if n[0] < 300: continue
            for xx, tag in ((xe, "real"), (xse, "shuf")):
                d = dl(h, xx)
                da = dl(M[a], xx); db = dl(M[b], xx)
                s = np.sign(d[0])
                best = lambda e: (max(da[e], db[e]) if s > 0 else min(da[e], db[e]))
                if not (abs(d[0]) >= 0.30 and s * (d[0] - best(0)) >= 0.20): continue
                pas = all(np.sign(d[e]) == s and abs(d[e]) >= 0.2 and n[e] >= 100 and s * (d[e] - best(e)) > 0 for e in (1, 2))
                if tag == "real":
                    psel[ci] += 1; ppass[ci] += pas
                    if pas: out.append({"a": f"{top[a]['atom']} [{top[a]['win']}]", "b": f"{top[b]['atom']} [{top[b]['win']}]", "d": [round(v, 3) for v in d], "n": n,
                                        "best_single": [round(best(e), 3) for e in range(3)]})
                else:
                    ppass_s[ci] += pas
    PAIRS[code] = sorted(out, key=lambda r: -min(abs(v) for v in r["d"][1:]))
    log("pairs", code, "sel", psel[ci], "pass", ppass[ci], "shuffled pass", ppass_s[ci])
summary = []
for ci, code in enumerate(codes):
    summary.append({"code": code, "events": int(cntT[ci * 3:(ci + 1) * 3].sum()), "singles_selected": int(nsel[ci]), "singles_pass": int(npass[ci]),
                    "singles_pass_shuffled": int(npass_s[ci]), "pairs_selected": int(psel[ci]), "pairs_pass": int(ppass[ci]), "pairs_pass_shuffled": int(ppass_s[ci])})
json.dump({"name": "TZ_MINE_ALL_V1", "summary": summary, "singles": {k: [r for r in v if r["pass"]] for k, v in SEL.items()}, "pairs": PAIRS},
          open(f"{H}/RESULT.json", "w"), ensure_ascii=False)
print("\ncode   events  | singles sel / PASS / shuffled-pass | pairs sel / PASS / shuffled-pass")
for s in sorted(summary, key=lambda s: -(s["singles_pass"] - s["singles_pass_shuffled"])):
    print(f"{s['code']:5} {s['events']:8d} | {s['singles_selected']:5d} / {s['singles_pass']:4d} / {s['singles_pass_shuffled']:4d} | {s['pairs_selected']:5d} / {s['pairs_pass']:4d} / {s['pairs_pass_shuffled']:4d}")
log("wrote")
