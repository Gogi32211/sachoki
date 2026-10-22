"""CONT_E2STAR_T46_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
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
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av, coalesce(phys_e,'') pe, coalesce(t_sig,'') t FROM bars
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
cont = v == "cont"; e2s = B.pe.to_numpy() == "E2★"; T = B.t.to_numpy()
CELLS = {"CE_T4": cont & e2s & (T == "T4"), "CE_T6": cont & e2s & (T == "T6"),
         "C_T4_noE": cont & ~e2s & (T == "T4"), "C_T6_noE": cont & ~e2s & (T == "T6")}
log("census (eligible):", {k: int((m_ & ok).sum()) for k, m_ in CELLS.items()})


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


F = pd.concat([frame(np.flatnonzero(m_ & ok), nm) for nm, m_ in CELLS.items()], ignore_index=True)


def boot_mean(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); sx = np.bincount(ix, x); nx = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


res = {}
print("\n===== absolute: mean(adj) vs matched control, long book exit, pp =====")
for cell in CELLS:
    for bd in ("21-89", "8-21", "89+"):
        line = f"{cell:9s} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            G = F[(F.cell == cell) & (F.band == bd) & (F.w == w_)]
            if len(G) < 100: line += f" | {w_} THIN (n {len(G)}, raw {G.ret.mean():+.2f} adj {G.adj.mean():+.2f})"; continue
            lo, hi = boot_mean(G.adj.to_numpy(), G.d.to_numpy())
            yrs = {y: G[G.yr == y].adj.mean() for y in sorted(G.yr.unique()) if (G.yr == y).sum() >= 20}
            line += (f" | {w_} N {len(G):6d} raw {G.ret.mean():+.2f} adj {G.adj.mean():+.2f} [{lo:+.2f},{hi:+.2f}] "
                     f"{' '.join(f'{y[2:]}:{v_:+.2f}' for y, v_ in yrs.items())}")
            if cell.startswith("CE_") and bd == "21-89": res[(cell, w_)] = dict(d=G.adj.mean(), lo=lo, hi=hi, yrs=yrs)
        print(line)

print("\n===== descriptive: does E2★ add to the T?  CE_Tx − C_Tx_noE (adj) =====")
for t_ in ("T4", "T6"):
    for bd in ("21-89", "8-21", "89+"):
        line = f"{t_} ${bd:6s}"
        for w_ in ("MINE", "VERIFY"):
            a_ = F[(F.cell == f"CE_{t_}") & (F.band == bd) & (F.w == w_)]; b_ = F[(F.cell == f"C_{t_}_noE") & (F.band == bd) & (F.w == w_)]
            line += f" | {w_} n {len(a_)}/{len(b_)} Δ {a_.adj.mean() - b_.adj.mean():+.2f}" if len(a_) >= 30 else f" | {w_} n {len(a_)} thin"
        print(line)

print("\n===== VERDICT ($21-89, k=2) =====")
for cell in ("CE_T4", "CE_T6"):
    if (cell, "MINE") not in res or (cell, "VERIFY") not in res:
        print(f"{cell}: THIN — no verdict"); continue
    m_, v_ = res[(cell, "MINE")], res[(cell, "VERIFY")]; sg = np.sign(v_["d"])
    yv = sum(np.sign(v_["yrs"].get(y, 0)) == sg for y in ("2024", "2025", "2026"))
    ok_ = (v_["lo"] > 0 or v_["hi"] < 0) and np.sign(m_["d"]) == sg and yv >= 2
    print(f"{cell}: MINE {m_['d']:+.2f} · VERIFY {v_['d']:+.2f} [{v_['lo']:+.2f},{v_['hi']:+.2f}] · yrs same sign {yv}/3 → "
          f"{('PASS (' + ('positive' if sg > 0 else 'negative') + ') — forward-test candidate only') if ok_ else 'NULL'}")
log("done")
