"""ZRT_RUN_V1 — sealed spec; VERIFY read once."""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015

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

@njit(cache=True)
def turn_label(c, l, atr, t, jend):
    tgt = c[t] + 2 * atr[t]; stp = l[t] - atr[t]; end = min(t + 21, jend)
    for q in range(t + 1, end):
        if l[q] < stp: return 0
        if c[q] >= tgt: return 1
    return 0

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr FROM bars
    WHERE universe<>'index' AND close*volume >= 3000000
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c, v, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "v", "atr")); atrp = atr / c
g = B.groupby("ticker", sort=False)
ref = g["l"].transform(lambda s: s.rolling(25, min_periods=15).min().shift(3)).to_numpy()
touch = (l <= ref * 1.03) & (l >= ref * 0.90)
B["_t"] = touch.astype(float); prior = g["_t"].transform(lambda s: s.shift(1).rolling(15, min_periods=1).sum()).fillna(0).to_numpy()
zrt = touch & (c >= ref) & (c > o) & np.isfinite(ref) & (prior >= 1)
same1 = np.zeros(n, bool); same1[1:] = tk[1:] == tk[:-1]; same2 = np.zeros(n, bool); same2[2:] = tk[2:] == tk[:-2]
z1 = np.zeros(n, bool); z1[1:] = zrt[:-1]; z1 &= same1; z2 = np.zeros(n, bool); z2[2:] = zrt[:-2]; z2 &= same2
z3 = np.zeros(n, bool); z3[3:] = zrt[:-3]; s3 = np.zeros(n, bool); s3[3:] = tk[3:] == tk[:-3]; z3 &= s3
single = zrt & ~z1; run2 = zrt & z1 & ~z2; run3 = zrt & z1 & z2 & ~z3; run4 = zrt & z1 & z2 & z3
log("bars (dv≥3M)", n, "ZRT", int(zrt.sum()), "| single", int(single.sum()), "run2", int(run2.sum()), "run3", int(run3.sum()), "run4+", int(run4.sum()))
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); evmap = pd.Series(E.ev_n.to_numpy(), index=(E.ticker + "|" + E.date).to_numpy()); del E
idx = np.flatnonzero(zrt & (c >= 8) & np.isfinite(atrp) & (D >= "2021-10-01") & (D <= "2026-07-20") & (np.arange(n) + 2 < ends_of))
F = pd.DataFrame({"ticker": tk[idx], "d": D[idx], "close": c[idx], "atrp": atrp[idx], "clv": (c[idx] - l[idx]) / atr[idx],
                  "cell": np.select([run4[idx], run3[idx], run2[idx], single[idx]], ["4+", "3", "2", "1"], "x"),
                  "vol_dry": np.where(run3[idx] | run4[idx], v[idx] < v[np.maximum(idx - 2, 0)], False),
                  "ret": [trail_ret(o, h, l, c, atrp, i, ends_of[i]) * 100 for i in idx],
                  "turn": [turn_label(c, l, atr, i, ends_of[i]) for i in idx]})
F["ev"] = [evmap.get(f"{t}|{d}", np.nan) for t, d in zip(F.ticker, F.d)]
F = F[F.ret.notna()]; F["band"] = np.where(F.close >= 21, np.where(F.close <= 89, "21-89", "89+"), "8-21")
F["yr"] = F.d.str[:4]; F["aq"] = pd.qcut(F.atrp, 5, labels=False); F["cq"] = pd.qcut(F.clv, 4, labels=False, duplicates="drop"); F.to_parquet(f"{H}/fires.parquet", index=False)
MINE = F.d <= "2023-12-31"; VER = ~MINE
K = 4; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(21)
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
def contrast(G, cell, col, strata):
    S = G[G.cell == cell]; C = G[G.cell == "1"]; cm = C.groupby(strata)[col].mean()
    cref = cm.reindex(pd.MultiIndex.from_frame(S[strata])).to_numpy(); ok = np.isfinite(cref)
    return S[col].to_numpy()[ok] - cref[ok], S.d.to_numpy()[ok], S[col].to_numpy()[ok], cref[ok], S.yr.to_numpy()[ok]
for band in ("21-89", "8-21"):
    for lab, M in (("MINE", MINE), ("VERIFY", VER)):
        G = F[M & (F.band == band)]
        print(f"\n== {band} {lab}: ZRT fires {len(G)} | single {int((G.cell=='1').sum())} raw {G[G.cell=='1'].ret.mean():+.2f} med {G[G.cell=='1'].ret.median():+.2f} win {100*(G[G.cell=='1'].ret>0).mean():.1f}% P(turn) {G[G.cell=='1'].turn.mean():.3f}")
        for cell in ("2", "3", "4+"):
            dx, dd, sr, cr, yv = contrast(G, cell, "ret", ["d", "band", "aq"])
            if len(dx) < 30: print(f"  run{cell}: thin ({len(dx)})"); continue
            pt_, lo, hi = boot_mean(dx, dd); yrs = {y: f"{dx[yv == y].mean():+.2f}[{int((yv==y).sum())}]" for y in sorted(set(yv))}
            tx, td, ts_, tc, _ = contrast(G, cell, "turn", ["d", "band", "aq", "cq"]); tp, tlo, thi = boot_mean(tx, td) if len(tx) >= 30 else (np.nan, np.nan, np.nan)
            print(f"  run{cell:2s} N {len(dx):5d} | ret raw {sr.mean():+.2f} med {np.median(sr):+.2f} win {100*(sr>0).mean():.1f}% | Δ vs single {pt_:+.2f} [{lo:+.2f}, {hi:+.2f}] years {yrs} | P(turn) {ts_.mean():.3f} vs {tc.mean():.3f} candle-matched Δ {tp:+.3f} [{tlo:+.3f}, {thi:+.3f}]")
        G3 = G[G.cell.isin(["3", "4+"])]
        for nm, m in (("vol drying", G3.vol_dry), ("vol rising", ~G3.vol_dry)):
            s = G3[m]; print(f"    run3+ {nm:11s} N {len(s):5d} ret {s.ret.mean():+.2f} med {s.ret.median():+.2f} P(turn) {s.turn.mean():.3f}") if len(s) else None
        for nm, m in (("⚖️≤3", G.ev <= 3), ("⚖️≥4", G.ev >= 4)):
            s1 = G[m & (G.cell == "1")]; s3 = G[m & G.cell.isin(["3", "4+"])]
            print(f"    {nm}: single N {len(s1)} ret {s1.ret.mean():+.2f} P(turn) {s1.turn.mean():.3f} | run3+ N {len(s3)} ret {s3.ret.mean() if len(s3) else np.nan:+.2f} P(turn) {s3.turn.mean() if len(s3) else np.nan:.3f}")
log("done")
