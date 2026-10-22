"""STOP_ATR_V1 — sealed (k=3). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 3; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(20261022)


@njit(cache=True)
def sim(o, h, l, c, atrp, b, jend, m):
    """initial stop = clip(m x ATR%, 15 %, 45 %) (m = 0 → BOOK −15 %); trail clip(12 x ATR%, 15 %, 60 %); 60 bars."""
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan, np.nan
    a = atrp[b]
    if not (a == a): return np.nan, np.nan
    sf = 0.15 if m <= 0 else min(max(m * a, 0.15), 0.45)
    tr = min(max(a * 12.0, 0.15), 0.60); pk = e; hd = e * (1 - sf); end = min(b + 61, jend)
    for q in range(b + 1, end):
        ts = pk * (1 - tr)
        stop_lvl = max(hd, ts) if q > b + 1 else hd
        if q > b + 1 and o[q] <= stop_lvl:
            return o[q] / e - 1 - S_, sf
        if l[q] <= stop_lvl:
            return (stop_lvl / e - 1 - S_ if stop_lvl > hd else -sf - S_), sf
        pk = max(pk, h[q])
    return c[end - 1] / e - 1 - S_, sf


S = pd.read_parquet("/Users/sachoki/MASSIVE_DATA/TC_CONVERGENCE_V1/spine_tc.parquet", columns=["ticker", "date", "E_any"])
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars
    WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); btk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(btk[1:] != btk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([btk, B.d.to_numpy()]))
S["bi"] = pos.reindex(pd.MultiIndex.from_arrays([S.ticker.to_numpy(), S.date.to_numpy()])).to_numpy()
S = S[S.bi.notna()].reset_index(drop=True); S["bi"] = S.bi.astype(np.int64)
tk = S.ticker.to_numpy(); bid = np.cumsum(np.r_[True, tk[1:] != tk[:-1]]) - 1
bi = S.bi.to_numpy(); D = S.date.to_numpy()
okb = np.isfinite(atrp[bi]) & (bi + 2 < ends_of[bi]) & (c[bi] >= 8) & (D >= MINE[0]) & (D <= VER[1])
E = S.E_any.to_numpy(bool) & okb
fire = np.zeros(len(S), bool); last = -10; lastb = -1
for i in np.flatnonzero(E):
    if bid[i] != lastb or i - last > 5:
        fire[i] = True; last = i; lastb = bid[i]
fi = np.flatnonzero(fire); fb = bi[fi]
ap = atrp[fb]
log("book fires", len(fi), "· ATR>=6%", int((ap >= 0.06).sum()))
VARS = {"BOOK": 0.0, "S2": 2.0, "S3": 3.0, "S4": 4.0}
F = pd.DataFrame({"d": D[fi], "atrp": ap, "price": c[fb]})
for k_, m_ in VARS.items():
    rr = [sim(o, h, l, c, atrp, int(b), int(ends_of[b]), m_) for b in fb]
    F[k_] = [x[0] * 100 for x in rr]; F[k_ + "_sf"] = [x[1] * 100 for x in rr]
    F[k_ + "_R"] = F[k_] / F[k_ + "_sf"]
    F[k_ + "_stopped"] = F[k_] <= -F[k_ + "_sf"] - 0.14  # stop fill = −sf − 15bp (descriptive flag; threshold fixed 2026-10-22)
F["yr"] = F.d.str[:4]; F["w"] = np.where(F.d <= MINE[1], "MINE", "VERIFY")
F = F.dropna(subset=list(VARS)).reset_index(drop=True)
log("scored", len(F))


def pci(G, col, base="BOOK", nb=2000):
    x = (G[col] - G[base]).to_numpy(); days, ix = np.unique(G.d.to_numpy(), return_inverse=True)
    sx = np.bincount(ix, x); nx = np.bincount(ix); I = rng.integers(0, len(days), (nb, len(days)))
    return x.mean(), *np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


def desc(x):
    x = np.asarray(x, float); return f"mean {x.mean():+6.2f} med {np.median(x):+6.2f} win {100*(x>0).mean():4.1f}% p5 {np.percentile(x,5):+6.1f} p95 {np.percentile(x,95):+6.1f}"


HV = F[F.atrp >= 0.06]
print("\n===== levels, ATR >= 6% (same position size) =====")
for w_ in ("MINE", "VERIFY"):
    G = HV[HV.w == w_]
    print(f"-- {w_} n {len(G)}")
    for k_ in VARS:
        print(f"   {k_:5s} stop med {G[k_ + '_sf'].median():4.1f}% · stopped {100*G[k_ + '_stopped'].mean():4.1f}% · {desc(G[k_])} · R mean {G[k_ + '_R'].mean():+.3f}")
print("\n===== paired Δ vs BOOK, ATR >= 6% =====")
res = {}
for k_ in ("S2", "S3", "S4"):
    line = f"{k_:4s}"
    for w_ in ("MINE", "VERIFY"):
        G = HV[HV.w == w_]; d_, lo, hi = pci(G, k_); dR, loR, hiR = pci(G, k_ + "_R", "BOOK_R")
        line += f" | {w_} Δ {d_:+.2f} [{lo:+.2f},{hi:+.2f}]  ΔR {dR:+.3f} [{loR:+.3f},{hiR:+.3f}]"
        res[(k_, w_)] = (d_, lo, hi)
    yrs = {y: (g[k_].mean(), g["BOOK"].mean()) for y, g in HV.groupby("yr") if len(g) >= 100}
    res[(k_, "yrs")] = yrs
    line += " | yrs (var/book) " + " ".join(f"{y[2:]}:{v_:+.1f}/{b_:+.1f}" for y, (v_, b_) in yrs.items())
    print(line)
print("\n===== descriptive (VERIFY, Δ vs BOOK, same size / R) =====")
V = HV[HV.w == "VERIFY"]
for lab, msk in (("ATR 6-8%", V.atrp < 0.08), ("ATR 8-12%", (V.atrp >= 0.08) & (V.atrp < 0.12)), ("ATR 12%+", V.atrp >= 0.12),
                 ("$8-21", V.price < 21), ("$21-89", (V.price >= 21) & (V.price < 89)), ("$89+", V.price >= 89)):
    G = V[msk.to_numpy()]
    print(f"{lab:10s} n {len(G):5d} BOOK {G.BOOK.mean():+6.2f} · " + " · ".join(f"{k_} {(G[k_]-G.BOOK).mean():+.2f}/{(G[k_ + '_R']-G.BOOK_R).mean():+.3f}R" for k_ in ("S2", "S3", "S4")))
print("\n===== VERDICT (ATR >= 6%, k=3, α 0.05/3) =====")
for k_ in ("S2", "S3", "S4"):
    dm, _, _ = res[(k_, "MINE")]; dv, lo, hi = res[(k_, "VERIFY")]; yrs = res[(k_, "yrs")]
    wv = min(v_ for v_, b_ in yrs.values()); wb = min(b_ for v_, b_ in yrs.values())
    ok_ = dv > 0 and lo > 0 and dm > 0 and wv >= wb
    print(f"{k_:4s} MINE {dm:+.2f} · VERIFY {dv:+.2f} [{lo:+.2f},{hi:+.2f}] · worst year {wv:+.2f} vs book {wb:+.2f} → {'PASS' if ok_ else 'NULL'}")
log("done")
