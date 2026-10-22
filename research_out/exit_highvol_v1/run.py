"""EXIT_HIGHVOL_V1 — sealed (k=3). VERIFY read once. usage: python run.py <seal16>"""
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
def sim(o, h, l, c, atrp, b, jend, cap, tgt_mult, tgt_fix):
    """returns position return; cap = trail ceiling; half sold at target if tgt_mult>0 (x ATR%) or tgt_fix>0."""
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    a = atrp[b]
    if not (a == a): return np.nan
    tr = min(max(a * 12.0, 0.15), cap); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    tgt = 0.0
    if tgt_mult > 0: tgt = e * (1 + tgt_mult * a)
    if tgt_fix > 0: tgt = e * (1 + tgt_fix)
    half = 0.0; took = False
    for q in range(b + 1, end):
        ts = pk * (1 - tr)
        stop_lvl = max(hd, ts) if q > b + 1 else hd
        # gap open below the active stop
        if q > b + 1 and o[q] <= stop_lvl:
            r = o[q] / e - 1 - S_
            return (half + 0.5 * r) if took else r
        if l[q] <= stop_lvl:
            r = stop_lvl / e - 1 - S_ if stop_lvl > hd else -0.15 - S_
            return (half + 0.5 * r) if took else r
        if tgt > 0 and not took and h[q] >= tgt:
            px = o[q] if o[q] >= tgt else tgt
            half = 0.5 * (px / e - 1 - S_); took = True
        pk = max(pk, h[q])
    r = c[end - 1] / e - 1 - S_
    return (half + 0.5 * r) if took else r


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
VARS = {"BOOK": (0.60, 0.0, 0.0), "A_CAP35": (0.35, 0.0, 0.0), "B_HALF_10ATR": (0.60, 10.0, 0.0), "C_HALF_50": (0.60, 0.0, 0.50)}
F = pd.DataFrame({"d": D[fi], "atrp": ap, "price": c[fb]})
for k_, (cap, tm, tf) in VARS.items():
    F[k_] = [sim(o, h, l, c, atrp, int(b), int(ends_of[b]), cap, tm, tf) * 100 for b in fb]
F["yr"] = F.d.str[:4]; F["w"] = np.where(F.d <= MINE[1], "MINE", "VERIFY")
F["hit10"] = [(h[b + 1:min(b + 61, ends_of[b])].max() >= o[b + 1] * (1 + 10 * atrp[b])) for b in fb]
F["hit50"] = [(h[b + 1:min(b + 61, ends_of[b])].max() >= o[b + 1] * 1.5) for b in fb]
F = F.dropna(subset=list(VARS)).reset_index(drop=True)
log("scored", len(F))


def pci(G, col, nb=2000):
    x = (G[col] - G["BOOK"]).to_numpy(); days, ix = np.unique(G.d.to_numpy(), return_inverse=True)
    sx = np.bincount(ix, x); nx = np.bincount(ix); I = rng.integers(0, len(days), (nb, len(days)))
    return x.mean(), *np.percentile(sx[I].sum(1) / nx[I].sum(1), [Q, 100 - Q])


def desc(x):
    x = np.asarray(x, float); return f"mean {x.mean():+6.2f} med {np.median(x):+6.2f} win {100*(x>0).mean():4.1f}% p5 {np.percentile(x,5):+6.1f} p95 {np.percentile(x,95):+6.1f}"


HV = F[F.atrp >= 0.06]
print("\n===== levels, ATR >= 6% =====")
for w_ in ("MINE", "VERIFY"):
    G = HV[HV.w == w_]
    print(f"-- {w_} n {len(G)} · reach +10×ATR {100*G.hit10.mean():.0f}% · reach +50% {100*G.hit50.mean():.0f}%")
    for k_ in VARS: print(f"   {k_:13s} {desc(G[k_])}")
print("\n===== paired Δ vs BOOK (pp), ATR >= 6% =====")
res = {}
for k_ in ("A_CAP35", "B_HALF_10ATR", "C_HALF_50"):
    line = f"{k_:13s}"
    for w_ in ("MINE", "VERIFY"):
        G = HV[HV.w == w_]; d_, lo, hi = pci(G, k_)
        line += f" | {w_} Δ {d_:+.2f} [{lo:+.2f},{hi:+.2f}]"
        res[(k_, w_)] = (d_, lo, hi)
    yrs = {y: (g[k_].mean(), g["BOOK"].mean(), len(g)) for y, g in HV.groupby("yr") if len(g) >= 100}
    line += " | years (variant/book): " + " ".join(f"{y[2:]}:{v_:+.1f}/{b_:+.1f}" for y, (v_, b_, n_) in yrs.items())
    res[(k_, "yrs")] = yrs
    print(line)
print("\n===== descriptive: by ATR band and price band (VERIFY, Δ vs BOOK) =====")
V = HV[HV.w == "VERIFY"]
for lab, m in (("ATR 6-8%", (V.atrp < 0.08)), ("ATR 8-12%", (V.atrp >= 0.08) & (V.atrp < 0.12)), ("ATR 12%+", V.atrp >= 0.12),
               ("$8-21", V.price < 21), ("$21-89", (V.price >= 21) & (V.price < 89)), ("$89+", V.price >= 89)):
    G = V[m.to_numpy()]
    print(f"{lab:10s} n {len(G):5d} BOOK mean {G.BOOK.mean():+6.2f} · " + " · ".join(f"{k_} {(G[k_]-G.BOOK).mean():+.2f}" for k_ in ("A_CAP35", "B_HALF_10ATR", "C_HALF_50")))
LV = F[(F.atrp < 0.06) & (F.w == "VERIFY")]
print(f"sanity ATR<6% VERIFY n {len(LV)} · " + " · ".join(f"{k_} {(LV[k_]-LV.BOOK).mean():+.2f}" for k_ in ("A_CAP35", "B_HALF_10ATR", "C_HALF_50")))
print("\n===== VERDICT (ATR >= 6%, k=3, α 0.05/3) =====")
for k_ in ("A_CAP35", "B_HALF_10ATR", "C_HALF_50"):
    dm, _, _ = res[(k_, "MINE")]; dv, lo, hi = res[(k_, "VERIFY")]; yrs = res[(k_, "yrs")]
    wv = min(v_ for v_, b_, n_ in yrs.values()); wb = min(b_ for v_, b_, n_ in yrs.values())
    ok_ = dv > 0 and lo > 0 and dm > 0 and wv >= wb
    print(f"{k_:13s} MINE {dm:+.2f} · VERIFY {dv:+.2f} [{lo:+.2f},{hi:+.2f}] · worst year variant {wv:+.2f} vs book {wb:+.2f} → {'PASS' if ok_ else 'NULL'}")
log("done")
