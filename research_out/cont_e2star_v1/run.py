"""CONT_E2STAR_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100; NSHUF = 500
rng = np.random.default_rng(20261022)


@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_



a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av, coalesce(phys_e,'') pe FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
liq = (c * B.av.to_numpy(float) >= 3e6) & (c >= 8)
ok = (D >= MINE[0]) & (D <= VER[1]) & liq & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c >= 21, np.where(c <= 89, "21-89", "89+"), "8-21"); win = np.where(D <= MINE[1], "MINE", "VERIFY")
A = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v"])
A["date"] = A.date.astype(str).str[:10]
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
A["bi"] = pos.reindex(pd.MultiIndex.from_arrays([A.ticker.to_numpy(), A.date.to_numpy()])).to_numpy()
A = A[A.bi.notna()]; v = np.full(n, "", dtype=object); v[A.bi.astype(np.int64).to_numpy()] = A.v.fillna("").to_numpy()
cont = v == "cont"; e2s = B.pe.to_numpy() == "E2★"
CE, CO, EO = cont & e2s, cont & ~e2s, e2s & ~cont
log("census (eligible): CE", int((CE & ok).sum()), "CONT_ONLY", int((CO & ok).sum()), "E2S_ONLY", int((EO & ok).sum()))


def score(idx):
    return np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100


ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
cr = score(ctrl); m = np.isfinite(cr); ctrl, cr = ctrl[m], cr[m]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda idx: np.searchsorted(qs, atrp[idx])
cmean = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": cr}).groupby(["w", "d", "b", "q"]).r.mean()
log("control", len(ctrl))


def frame(idx, cell):
    r = score(idx)
    F = pd.DataFrame({"i": idx, "cell": cell, "d": D[idx], "band": band[idx], "w": win[idx], "ret": r})
    F["adj"] = F.ret - cmean.reindex(pd.MultiIndex.from_arrays([F.w, F.d, F.band, aq(idx)])).to_numpy()
    F["yr"] = F.d.str[:4]
    return F[F.adj.notna()]


F = pd.concat([frame(np.flatnonzero(m_ & ok), nm) for m_, nm in ((CE, "CE"), (CO, "CONT_ONLY"), (EO, "E2S_ONLY"))], ignore_index=True)
log("scored", len(F))


def boot_mean(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, x); nx = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


def boot_diff(G, ca, cb, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    ma = (G.cell == ca).to_numpy(); mb = (G.cell == cb).to_numpy()
    sa = np.bincount(ix, x * ma, len(days)); na = np.bincount(ix, ma.astype(float), len(days))
    sb = np.bincount(ix, x * mb, len(days)); nbb = np.bincount(ix, mb.astype(float), len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    return np.percentile(sa[I].sum(1) / na[I].sum(1) - sb[I].sum(1) / nbb[I].sum(1), [Q, 100 - Q])


def placebo(G, ca, cb, real):
    G = G[G.cell.isin([ca, cb])]; x = G.adj.to_numpy(); na = int((G.cell == ca).sum())
    out = []
    for _ in range(NSHUF):
        p = rng.permutation(len(x)); out.append(x[p[:na]].mean() - x[p[na:]].mean())
    return float((np.abs(np.array(out)) >= abs(real)).mean())


res = {}
print("\n===== TEST A · absolute: mean(adj | 🔺+E2★) vs matched control, long book exit, pp =====")
for cell in ("CE", "E2S_ONLY", "CONT_ONLY"):
    for bd in ("21-89", "8-21", "89+"):
        line = f"{cell:9s} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            G = F[(F.cell == cell) & (F.band == bd) & (F.w == w_)]
            if len(G) < 100: line += f" | {w_} thin ({len(G)})"; continue
            lo, hi = boot_mean(G.adj.to_numpy(), G.d.to_numpy())
            yrs = {y: G[G.yr == y].adj.mean() for y in sorted(G.yr.unique()) if (G.yr == y).sum() >= 30}
            line += (f" | {w_} N {len(G):6d} raw {G.ret.mean():+.2f} |ret| {G.ret.abs().mean():.2f} adj {G.adj.mean():+.2f} [{lo:+.2f},{hi:+.2f}] "
                     f"{' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}")
            if cell == "CE" and bd == "21-89": res[("A", w_)] = dict(d=G.adj.mean(), lo=lo, hi=hi, yrs=yrs)
        print(line)

print("\n===== TEST B · incremental: 🔺+E2★ − 🔺 without E2★ (and descriptive E2★ without 🔺 − 🔺 without E2★) =====")
for ca in ("CE", "E2S_ONLY"):
    for bd in ("21-89", "8-21", "89+"):
        line = f"{ca:9s} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            G = F[(F.band == bd) & (F.w == w_) & F.cell.isin([ca, "CONT_ONLY"])]
            na_ = int((G.cell == ca).sum())
            if na_ < 100: line += f" | {w_} thin ({na_})"; continue
            dl = G.adj[G.cell == ca].mean() - G.adj[G.cell == "CONT_ONLY"].mean()
            lo, hi = boot_diff(G, ca, "CONT_ONLY"); p = placebo(G, ca, "CONT_ONLY", dl)
            yrs = {y: G[(G.yr == y) & (G.cell == ca)].adj.mean() - G[(G.yr == y) & (G.cell == "CONT_ONLY")].adj.mean()
                   for y in sorted(G.yr.unique()) if ((G.yr == y) & (G.cell == ca)).sum() >= 30}
            line += f" | {w_} N {na_:5d} Δ {dl:+.2f} [{lo:+.2f},{hi:+.2f}] placebo p {p:.3f} {' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}"
            if ca == "CE" and bd == "21-89": res[("B", w_)] = dict(d=dl, lo=lo, hi=hi, p=p, yrs=yrs)
        print(line)

print("\n===== VERDICT ($21-89, k=2) =====")
m_, v_ = res[("A", "MINE")], res[("A", "VERIFY")]; sg = np.sign(v_["d"])
yv = sum(np.sign(v_["yrs"].get(y, 0)) == sg for y in ("2024", "2025", "2026"))
okA = (v_["lo"] > 0 or v_["hi"] < 0) and np.sign(m_["d"]) == sg and yv >= 2
print(f"A  MINE {m_['d']:+.2f} · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] · yrs same sign {yv}/3 → "
      f"{('PASS — ' + ('positive edge' if sg > 0 else 'NEGATIVE (veto candidate)')) if okA else 'NULL'}")
m_, v_ = res[("B", "MINE")], res[("B", "VERIFY")]; sg = np.sign(v_["d"])
yv = sum(np.sign(v_["yrs"].get(y, 0)) == sg for y in ("2024", "2025", "2026"))
okB = (v_["lo"] > 0 or v_["hi"] < 0) and v_["p"] < 0.05 and m_["p"] < 0.05 and np.sign(m_["d"]) == sg and yv >= 2
print(f"B  MINE {m_['d']:+.2f} (p {m_['p']:.3f}) · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] p {v_['p']:.3f} · yrs same sign {yv}/3 → "
      f"{('PASS — E2★ ' + ('adds' if sg > 0 else 'subtracts')) if okB else 'NULL'}")
log("done")
