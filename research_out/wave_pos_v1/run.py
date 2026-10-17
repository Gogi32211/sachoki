"""WAVE_POS_V1 — sealed spec; VERIFY read once."""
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
def zigzag(h, l, c, atr, s, e, ptype, pprice, pbar, pconf):
    if e - s < 30: return
    hi = h[s]; hib = s; lo = l[s]; lob = s; d = 0
    for t in range(s + 1, e):
        a_hi = atr[hib]; a_lo = atr[lob]
        if d >= 0:
            if h[t] > hi: hi = h[t]; hib = t
            if d == 0 and l[t] < lo: lo = l[t]; lob = t
            if a_hi == a_hi and hi - l[t] >= 3.0 * a_hi and (d == 1 or hib > lob):
                ptype[t] = 1; pprice[t] = hi; pbar[t] = hib; pconf[t] = t
                d = -1; lo = l[t]; lob = t
                continue
        if d <= 0:
            if l[t] < lo: lo = l[t]; lob = t
            if d == 0 and h[t] > hi: hi = h[t]; hib = t
            if a_lo == a_lo and h[t] - lo >= 3.0 * a_lo and (d == -1 or lob > hib):
                ptype[t] = -1; pprice[t] = lo; pbar[t] = lob; pconf[t] = t
                d = 1; hi = h[t]; hib = t

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ptype = np.zeros(n, np.int8); pprice = np.full(n, np.nan); pbar = np.full(n, -1, np.int64); pconf = np.full(n, -1, np.int64)
for s, e in zip(starts, ends): zigzag(h, l, c, atr, s, e, ptype, pprice, pbar, pconf)
low60 = pd.Series(l).rolling(60, min_periods=60).min().to_numpy(); ok60 = np.zeros(n, bool); ok60[59:] = tk[59:] == tk[:-59]
P = np.flatnonzero(ptype != 0); ptk = tk[P]; pt = ptype[P]; pp = pprice[P]; pb = pbar[P]
order = np.zeros(len(P), np.int32); deep = np.zeros(len(P), bool)
for i in range(len(P)):
    if pt[i] != -1: continue
    # walk back: pairs (H_{i-1}, L_{i-2}) ... need L_i > L_{i-2} and H_{i-1} > H_{i-3}
    k = 0; j = i
    while j - 2 >= 0 and ptk[j - 2] == ptk[i] and pt[j - 1] == 1 and pt[j - 2] == -1 and pp[j] > pp[j - 2] and (j - 3 >= 0 and ptk[j - 3] == ptk[i] and pt[j - 3] == 1 and pp[j - 1] > pp[j - 3]):
        k += 1; j -= 2
    order[i] = k
    if k > 0:
        L0 = pb[j]  # the trough that started the sequence
        deep[i] = ok60[L0] and l[L0] <= low60[L0]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
rows = []
for i in range(len(P)):
    if pt[i] != -1 or order[i] == 0: continue
    t = P[i]
    if t + 2 >= ends_of[t] or not (c[t] >= 8) or not np.isfinite(atrp[t]): continue
    if D[t] < "2021-10-01" or D[t] > "2026-07-20": continue
    rows.append({"ticker": tk[t], "d": D[t], "n": int(order[i]), "deep": bool(deep[i]), "close": c[t], "atrp": atrp[t], "swing_bars": int(t - pb[i]),
                 "ret": trail_ret(o, h, l, c, atrp, t, ends_of[t]) * 100})
F = pd.DataFrame(rows); F = F[F.ret.notna()]; F["band"] = np.where(F.close >= 21, np.where(F.close <= 89, "21-89", "89+"), "8-21")
F["yr"] = F.d.str[:4]; F["aq"] = pd.qcut(F.atrp, 5, labels=False); F["cell"] = np.where(F.n >= 3, "3+", F.n.astype(str)); F.to_parquet(f"{H}/pullbacks.parquet", index=False)
MINE = F.d <= "2023-12-31"; VER = ~MINE
log("HL pullbacks", len(F), "| n dist %:", (F.cell.value_counts(normalize=True).sort_index() * 100).round(1).to_dict(), "| deep share %.1f%%" % (100 * F.deep.mean()))
K = 6; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(5)
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
def contrast(G, cell):
    S = G[G.cell == cell]; cm = G.groupby(["d", "band", "aq"]).ret.mean()
    cref = cm.reindex(pd.MultiIndex.from_frame(S[["d", "band", "aq"]])).to_numpy(); ok = np.isfinite(cref)
    return S.ret.to_numpy()[ok] - cref[ok], S.d.to_numpy()[ok], S.ret.to_numpy()[ok], S.yr.to_numpy()[ok]
for band in ("21-89", "8-21"):
    for lab, M in (("MINE", MINE), ("VERIFY", VER)):
        G = F[M & (F.band == band)]
        print(f"\n== {band} {lab}: HL pullbacks {len(G)} | pooled mean {G.ret.mean():+.2f} med {G.ret.median():+.2f} win {100*(G.ret>0).mean():.1f}%")
        for cell in ("1", "2", "3+"):
            dx, dd, sr, yv = contrast(G, cell)
            if len(dx) < 30: print(f"  n={cell}: thin"); continue
            pt_, lo, hi = boot_mean(dx, dd); yrs = {y: f"{dx[yv == y].mean():+.2f}" for y in sorted(set(yv))}
            print(f"  n={cell:2s} N {len(dx):6d} | raw {sr.mean():+.2f} med {np.median(sr):+.2f} win {100*(sr>0).mean():.1f}% | Δ vs pooled {pt_:+.2f} [{lo:+.2f}, {hi:+.2f}] | years {yrs}")
        # n=1 − n>=3 direct contrast (stratified): difference of stratified deltas
        d1, dd1, _, y1 = contrast(G, "1"); d3, dd3, _, y3 = contrast(G, "3+")
        if len(d1) >= 30 and len(d3) >= 30:
            x = np.r_[d1, -d3]; dd = np.r_[dd1, dd3]; pt_, lo, hi = boot_mean(x, dd)   # mean of pooled signed deltas ≈ (Δ1 − Δ3)/2 scaled; report Δ1−Δ3 directly
            m1 = d1.mean(); m3 = d3.mean()
            days = np.unique(np.r_[dd1, dd3]); bs = []
            for _ in range(1000):
                sd = set(rng.choice(days, len(days)))  # day bootstrap (resample days with replacement, weight by multiplicity)
                cnt = pd.Series(rng.choice(days, len(days))).value_counts()
                w1 = pd.Series(dd1).map(cnt).fillna(0).to_numpy(); w3 = pd.Series(dd3).map(cnt).fillna(0).to_numpy()
                bs.append((d1 * w1).sum() / max(w1.sum(), 1) - (d3 * w3).sum() / max(w3.sum(), 1))
            lo, hi = np.percentile(bs, [Q, 100 - Q])
            print(f"  LADDER n=1 − n>=3: {m1 - m3:+.2f} [{lo:+.2f}, {hi:+.2f}] | monotone 1>2>3+: {d1.mean() > contrast(G, '2')[0].mean() > d3.mean()}")
        # deep-trough axis
        for dp in (True, False):
            Gd = G[G.deep == dp]
            line = f"  deep={int(dp)} (N {len(Gd)}): " + " | ".join(f"n={cl} raw {Gd[Gd.cell==cl].ret.mean():+.2f} med {Gd[Gd.cell==cl].ret.median():+.2f} [{(Gd.cell==cl).sum()}]" for cl in ("1", "2", "3+"))
            print(line)
log("done")
