"""BOX_LOWER_V1 — features only (NO outcomes are read). Lake frame (row i == bars_1d.parquet row i == lake atom row i).
Writes data/rows.npz (per lake row, L = 40: ctx, lower-third flags) and data/events.parquet (LOWER and CONTROL entry events for
L = 30 / 40 / 50 with the Edge-overlap flags). usage: backend/.venv/bin/python research_out/box_lower_v1/features.py"""
import os, sys, time, re
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
B = pd.read_parquet(paths.BARS, columns=["ticker", "d", "high", "low", "close"]); assert len(B) == st.N
gid = np.asarray(st.tid).astype(np.int64); assert (pd.factorize(B.ticker)[0] == gid).all()
h, l, c = (B[k].to_numpy(np.float64) for k in ("high", "low", "close")); D = B.d.to_numpy(); TK = B.ticker.to_numpy(); del B


@njit(cache=True)
def feats(h, l, c, gid, L):
    n = len(c); a = 2.0 / 51.0; e50 = np.full(n, np.nan); cnt = np.zeros(n, np.int64); e = 0.0; k = 0
    for i in range(n):
        if i == 0 or gid[i] != gid[i - 1]:
            e = c[i]; k = 0
        else:
            e = a * c[i] + (1 - a) * e
        k += 1; cnt[i] = k
        if k > 100:
            e50[i] = e
    ctx = np.zeros(n, np.bool_); rng = np.full(n, np.nan); low3 = np.zeros(n, np.bool_); dlo = np.full(n, np.nan)
    for t in range(n):
        if cnt[t] < 100 + L or not (e50[t] == e50[t]) or not (e50[t - L] == e50[t - L]):
            continue
        s = t - L + 1; H_ = -1e18; L_ = 1e18; above = 0
        for j in range(s, t + 1):
            if h[j] > H_: H_ = h[j]
            if l[j] < L_: L_ = l[j]
            if c[j] > e50[j]: above += 1
        if not (above >= 0.9 * L and e50[t] > e50[t - L]) or L_ <= 0:
            continue
        ctx[t] = True; rng[t] = H_ / L_ - 1; low3[t] = c[t] <= L_ + (H_ - L_) / 3.0; dlo[t] = c[t] / L_ - 1
    return ctx, rng, low3, dlo


@njit(cache=True)
def events(ctx, rng, low3, gid, cool):
    n = len(ctx); typ = np.zeros(n, np.int8); lastA = -10**9; lastC = -10**9; age = np.zeros(n, np.int32); run = 0
    for t in range(n):
        wide = ctx[t] and rng[t] >= 0.15 and rng[t] <= 0.35
        if t > 0 and gid[t] != gid[t - 1]:
            lastA = -10**9; lastC = -10**9; run = 0
        run = run + 1 if wide else 0; age[t] = run
        if t == 0 or gid[t] != gid[t - 1] or not (ctx[t] and low3[t]):
            continue
        prev = ctx[t - 1] and low3[t - 1]
        if prev:
            continue
        if wide and t - lastA > cool:
            typ[t] = 1; lastA = t
        elif (not wide) and t - lastC > cool:
            typ[t] = 2; lastC = t
    return typ, age


# Edge overlap: any hist EDGE:* (2004-21) or prod EDGEP:* (2022-) fire on the chain in t-5..t
names = st.meta["names"]; EDG = np.zeros(st.N, np.bool_); NAMED = {}
for nm in names:
    if nm.startswith(("EDGE:", "EDGEP:")):
        r = np.asarray(st.atom_rows(nm)); EDG[r] = True
for key, pat in (("coil", r"Coil"), ("zone", r"Zone-Retest|ZRT"), ("hb15", r"HighBase")):
    m = np.zeros(st.N, np.bool_)
    for nm in names:
        if nm.startswith(("EDGE:", "EDGEP:")) and re.search(pat, nm):
            m[np.asarray(st.atom_rows(nm))] = True
    NAMED[key] = m


def recent(m, k=5):
    out = m.copy()
    for j in range(1, k + 1):
        sh = np.zeros_like(m); sh[j:] = m[:-j] & (gid[j:] == gid[:-j]); out |= sh
    return out


E5 = recent(EDG); N5 = {k: recent(v) for k, v in NAMED.items()}
out = []
for L in (40, 30, 50):
    ctx, rng, low3, dlo = feats(h, l, c, gid, L)
    typ, age = events(ctx, rng, low3, gid, 20)
    if L == 40:
        np.savez_compressed(f"{H}/data/rows.npz", ctx=ctx, low3=low3, lower_ev=(typ == 1), wide=ctx & (rng >= 0.15) & (rng <= 0.35))
    for kind, code in (("LOWER", 1), ("CONTROL", 2)):
        r = np.flatnonzero(typ == code)
        out.append(pd.DataFrame({"row": r, "L": L, "kind": kind, "ticker": TK[r], "d": D[r], "rng": rng[r], "dlo": dlo[r], "box_age": age[r],
                                 "edge5": E5[r], **{f"{k}5": v[r] for k, v in N5.items()}}))
    log("L", L, "ctx share", round(float(ctx.mean()), 4), "LOWER", int((typ == 1).sum()), "CONTROL", int((typ == 2).sum()))
Ev = pd.concat(out, ignore_index=True); Ev.to_parquet(f"{H}/data/events.parquet", index=False)
for (L, k), g in Ev.groupby(["L", "kind"]):
    print(L, k, "n", len(g), "edge5", round(float(g.edge5.mean()), 3), "coil", round(float(g.coil5.mean()), 3), "zone", round(float(g.zone5.mean()), 3),
          "hb15", round(float(g.hb155.mean()), 3) if "hb155" in g else None, "rng<0.15", round(float((g.rng < 0.15).mean()), 3), "rng>0.35", round(float((g.rng > 0.35).mean()), 3))
log("done")
