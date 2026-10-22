"""TC_CONVERGENCE_V1 — part 2, sealed outcome test (k=4). VERIFY read once.
usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
OUT = "/Users/sachoki/MASSIVE_DATA/TC_CONVERGENCE_V1"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015
K = 4; Q = 0.05 / K / 2 * 100
MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")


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


S = pd.read_parquet(f"{OUT}/spine_tc.parquet")
log("spine", len(S))
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); btk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(btk[1:] != btk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([B.ticker.to_numpy(), B.d.to_numpy()]))
S["bi"] = pos.reindex(pd.MultiIndex.from_arrays([S.ticker.to_numpy(), S.date.to_numpy()])).to_numpy()
S = S[S.bi.notna()].reset_index(drop=True); S["bi"] = S.bi.astype(np.int64)
log("mapped to bars", len(S))

tk = S.ticker.to_numpy(); bid = np.cumsum(np.r_[True, tk[1:] != tk[:-1]]) - 1


def lagor(x, k):
    y = x.copy()
    for j in range(1, k + 1):
        sh = np.zeros_like(x); sh[j:] = x[:-j]; ok = np.r_[np.zeros(j, bool), bid[j:] == bid[:-j]]; y |= sh & ok
    return y


bullD = lagor(S["TC:any↑"].to_numpy(bool), 2); bearD = lagor(S["TC:any↓"].to_numpy(bool), 2)
bullW = S["TCW:any↑"].to_numpy(bool); bearW = S["TCW:any↓"].to_numpy(bool)
D = S.date.to_numpy(); bi = S.bi.to_numpy(); cl = S.close.to_numpy(float)
ok_bar = np.isfinite(atrp[bi]) & (bi + 2 < ends_of[bi]) & (cl >= 8)
# fires with per-ticker 5-bar cooldown
E = S.E_any.to_numpy(bool) & ok_bar
fire = np.zeros(len(S), bool); last = -10; lastb = -1
for i in np.flatnonzero(E):
    if bid[i] != lastb or i - last > 5:
        fire[i] = True; last = i; lastb = bid[i]
inwin = (D >= MINE[0]) & (D <= VER[1])
fi = np.flatnonzero(fire & inwin)
log("edge fires (cooldown 5)", len(fi))


def band_of(x):
    return np.where(x >= 21, np.where(x <= 89, "21-89", "89+"), "8-21")


def frame(idx):
    F = pd.DataFrame({"d": D[idx], "band": band_of(cl[idx]), "atrp": atrp[bi[idx]],
                      "ret": [trail_ret(o, h, l, c, atrp, int(bi[i]), int(ends_of[bi[i]])) * 100 for i in idx]})
    F["yr"] = F.d.str[:4]; F["win"] = np.where(F.d <= MINE[1], "MINE", "VERIFY"); return F


rng = np.random.default_rng(20261022)
blk_s = np.r_[0, np.flatnonzero(np.diff(bid)) + 1]; blk_e = np.r_[blk_s[1:], len(S)]
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(blk_s, blk_e)])
ctrl = ctrl[ok_bar[ctrl] & inwin[ctrl]]
C = frame(ctrl); C = C[C.ret.notna()]
qs = np.quantile(C.atrp, [0.2, 0.4, 0.6, 0.8]); C["aq"] = np.searchsorted(qs, C.atrp)
cmean = C.groupby(["win", "d", "band", "aq"]).ret.mean()
log("control", len(C))
F = frame(fi); F["aq"] = np.searchsorted(qs, F.atrp)
F["bullD"] = bullD[fi]; F["bearD"] = bearD[fi]; F["bullW"] = bullW[fi]; F["bearW"] = bearW[fi]
cref = cmean.reindex(pd.MultiIndex.from_frame(F[["win", "d", "band", "aq"]])).to_numpy()
F["adj"] = F.ret - cref
F = F[F.adj.notna()].reset_index(drop=True)
F.to_parquet(f"{OUT}/fires_scored.parquet", index=False)
log("fires scored", len(F))


def grp(G, tf):
    bu, be = G[f"bull{tf}"].to_numpy(), G[f"bear{tf}"].to_numpy()
    return {"CONV": bu & ~be, "DIV": be & ~bu, "NONE": ~bu & ~be, "MIXED": bu & be}


def boot(G, mx, mn, nb=2000):
    days, ix = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy()
    sx = np.bincount(ix, weights=x * mx, minlength=len(days)); nx = np.bincount(ix, weights=mx.astype(float), minlength=len(days))
    sn = np.bincount(ix, weights=x * mn, minlength=len(days)); nn = np.bincount(ix, weights=mn.astype(float), minlength=len(days))
    I = rng.integers(0, len(days), (nb, len(days)))
    bs = sx[I].sum(1) / nx[I].sum(1) - sn[I].sum(1) / nn[I].sum(1)
    return np.percentile(bs, [Q, 100 - Q])


print("\n===== TC_CONVERGENCE_V1 · Δ = mean(adj | X) − mean(adj | NONE), long book exit, pp; adj = ret − matched control =====")
verdict = {}
for band in ("21-89", "8-21", "89+"):
    for tf in ("D", "W"):
        Gb = F[F.band == band]
        g_all = grp(Gb, tf)
        share = " ".join(f"{k} {m.mean()*100:.0f}%" for k, m in g_all.items())
        print(f"\n-- ${band} · {'DAILY t-2..t' if tf == 'D' else 'WEEKLY last completed week'} · fires {len(Gb):,} · {share}")
        for X in ("CONV", "DIV", "MIXED"):
            line = f"   {X+'_'+tf:8s}"
            for win in ("MINE", "VERIFY"):
                G = Gb[Gb.win == win]; g = grp(G, tf); mx, mn = g[X], g["NONE"]
                if mx.sum() < 300 or mn.sum() < 300:
                    line += f" | {win} THIN ({mx.sum()}/{mn.sum()})"; continue
                dlt = G.adj[mx].mean() - G.adj[mn].mean(); lo, hi = boot(G, mx, mn)
                yrs = {}
                for y in sorted(G.yr.unique()):
                    gy = G[G.yr == y]; gg = grp(gy, tf)
                    if gg[X].sum() >= 50 and gg["NONE"].sum() >= 50:
                        yrs[y] = gy.adj[gg[X]].mean() - gy.adj[gg["NONE"]].mean()
                ys = " ".join(f"{y[2:]}:{v:+.2f}" for y, v in yrs.items())
                line += (f" | {win} N {int(mx.sum()):5d} vs {int(mn.sum()):5d} raw {G.ret[mx].mean():+.2f}/{G.ret[mn].mean():+.2f}"
                         f" Δ {dlt:+.2f} [{lo:+.2f},{hi:+.2f}] {ys}")
                if win == "VERIFY" and band == "21-89" and X in ("CONV", "DIV"):
                    verdict[f"{X}_{tf}"] = dict(d=dlt, lo=lo, hi=hi, yrsV=yrs, n=(int(mx.sum()), int(mn.sum())))
            print(line)
# overall years (both windows) for the 6-year sign rule
print("\n===== VERDICT ($21-89, k=4, α 0.05/4 two-sided) =====")
for cell, v in verdict.items():
    X, tf = cell.split("_"); G = F[F.band == "21-89"]; ally = {}
    for y in sorted(G.yr.unique()):
        gy = G[G.yr == y]; gg = grp(gy, tf)
        if gg[X].sum() >= 50 and gg["NONE"].sum() >= 50:
            ally[y] = gy.adj[gg[X]].mean() - gy.adj[gg["NONE"]].mean()
    sgn = np.sign(v["d"]); ci = v["lo"] > 0 or v["hi"] < 0
    vy = all(np.sign(v["yrsV"].get(y, 0)) == sgn for y in ("2024", "2025", "2026"))
    oy = sum(np.sign(x) == sgn for x in ally.values())
    ok = ci and vy and oy >= 4
    print(f"{cell:7s} Δ {v['d']:+.2f} [{v['lo']:+.2f},{v['hi']:+.2f}] N {v['n']} · CI excl 0 {ci} · VERIFY yrs same sign {vy} · "
          f"overall {oy}/{len(ally)} → {'PASS' if ok else 'NULL'}")
log("done")
