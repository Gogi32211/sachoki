"""ELLIOTT_MECH_V1 — sealed spec; VERIFY read once."""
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
    """ATR-threshold zigzag on bars s..e-1. Pivot confirmed when price moves >= 3*ATR(extreme bar) against the extreme.
    Writes pivot type (1 high / -1 low), price, extreme bar, confirmation bar into the arrays at the confirmation bar."""
    if e - s < 30: return
    # start: direction unknown → seed with first bar as both candidates
    hi = h[s]; hib = s; lo = l[s]; lob = s; d = 0
    for t in range(s + 1, e):
        a_hi = atr[hib]; a_lo = atr[lob]
        if d >= 0:  # running up (or unknown): extreme = hi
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
log("bars", n, "pivots", int((ptype != 0).sum()), "highs", int((ptype == 1).sum()), "lows", int((ptype == -1).sum()))

# Elliott count at each pivot confirmation bar, from the previous pivots of the same ticker
P = np.flatnonzero(ptype != 0); ptk = tk[P]; pt = ptype[P]; pp = pprice[P]
sig = np.zeros(n, np.int8)   # 1 = LONG_53, 2 = TOP_5
def impulse(v):  # v = 6 prices L0,H1,L2,H3,L4,H5 (types already alternate)
    L0, H1, L2, H3, L4, H5 = v
    return (L2 > L0) and (H3 > H1) and (L4 > H1) and (H5 > H3) and (H1 > L0) and (H3 > L2) and (H5 > L4)
for i in range(len(P)):
    t = P[i]
    if pt[i] == 1 and i >= 5 and ptk[i - 5] == ptk[i] and pt[i - 5] == -1:
        if impulse(pp[i - 5:i + 1]): sig[t] = 2
    if pt[i] == -1 and i >= 8 and ptk[i - 8] == ptk[i] and pt[i - 8] == -1:
        v = pp[i - 8:i + 1]
        if impulse(v[:6]):
            H5, La, Hb, Lc = v[5], v[6], v[7], v[8]; L0 = v[0]
            if La < H5 and Hb < H5 and Hb > La and Lc < La and Lc > L0: sig[t] = 1
ends_of = np.repeat(ends, ends - starts)
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); evmap = pd.Series(E.ev_n.to_numpy(), index=(E.ticker + "|" + E.date).to_numpy()); del E
rows = []
for t in P:
    if t + 2 >= ends_of[t] or not (c[t] >= 8) or not np.isfinite(atrp[t]): continue
    d_ = B.d.iat[t]
    if d_ < "2021-10-01" or d_ > "2026-07-20": continue
    rows.append({"ticker": tk[t], "d": d_, "ptype": int(ptype[t]), "sig": int(sig[t]), "close": c[t], "atrp": atrp[t],
                 "ret": trail_ret(o, h, l, c, atrp, t, ends_of[t]) * 100, "ev": evmap.get(f"{tk[t]}|{d_}", np.nan),
                 "swing_bars": int(t - pbar[t])})
F = pd.DataFrame(rows); F = F[F.ret.notna()]; F["band"] = np.where(F.close >= 21, np.where(F.close <= 89, "21-89", "89+"), "8-21")
F["yr"] = F.d.str[:4]; F["aq"] = pd.qcut(F.atrp, 5, labels=False); F.to_parquet(f"{H}/pivots.parquet", index=False)
MINE = F.d <= "2023-12-31"; VER = ~MINE
log("pivot rows", len(F), "| LONG_53", int((F.sig == 1).sum()), "TOP_5", int((F.sig == 2).sum()),
    "| share of lows %.2f%% / highs %.2f%%" % (100 * (F.sig == 1).sum() / (F.ptype == -1).sum(), 100 * (F.sig == 2).sum() / (F.ptype == 1).sum()))
K = 4; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(7)
def matched(G, sigv, ptv):
    """stratified contrast: per (d, band, aq) stratum signal mean - control mean, weighted by signal count. Returns per-signal-row deltas + days."""
    S = G[(G.sig == sigv) & (G.ptype == ptv)]; C = G[(G.sig == 0) & (G.ptype == ptv)]
    cm = C.groupby(["d", "band", "aq"]).ret.mean()
    key = pd.MultiIndex.from_frame(S[["d", "band", "aq"]]); cref = cm.reindex(key).to_numpy()
    ok = np.isfinite(cref); return (S.ret.to_numpy()[ok] - cref[ok]), S.d.to_numpy()[ok], S.ret.to_numpy()[ok], cref[ok], S.yr.to_numpy()[ok], int((~ok).sum())
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
for name, sv, pv in (("LONG_53", 1, -1), ("TOP_5", 2, 1)):
    for band in ("21-89", "8-21"):
        for lab, M in (("MINE", MINE), ("VERIFY", VER)):
            G = F[M & (F.band == band)]
            dx, dd, sr, cr, yr, dropped = matched(G, sv, pv)
            if len(dx) < 30: print(f"{name} {band} {lab}: n {len(dx)} thin"); continue
            pt, lo, hi = boot_mean(dx, dd)
            yrs = {y: f"{dx[yr == y].mean():+.2f}[{int((yr == y).sum())}]" for y in sorted(set(yr))}
            print(f"{name:8s} {band:6s} {lab:6s} n {len(dx):6d} (dropped {dropped}) | signal {sr.mean():+.2f} control {cr.mean():+.2f} | Δ {pt:+.2f} [{lo:+.2f}, {hi:+.2f}] | win sig {100*(sr>0).mean():.1f}% ctl {100*(cr>0).mean():.1f}% | years {yrs}")
    # ⚖️ strata (VERIFY, both bands pooled, reported per band too)
    G = F[VER]; ev = G.ev.to_numpy(float); eb = np.select([ev <= 1, ev <= 3], ["0-1", "2-3"], "4+"); eb = np.where(np.isfinite(ev), eb, "na")
    for b_ in ("0-1", "2-3", "4+"):
        Gb = G[(eb == b_) & G.band.isin(["21-89", "8-21"])]
        dx, dd, sr, cr, yr, dropped = matched(Gb, sv, pv)
        if len(dx) < 30: print(f"  {name} ⚖️{b_}: n {len(dx)} thin"); continue
        pt, lo, hi = boot_mean(dx, dd)
        print(f"  {name} ⚖️{b_:4s} VERIFY n {len(dx):5d} | signal {sr.mean():+.2f} control {cr.mean():+.2f} | Δ {pt:+.2f} [{lo:+.2f}, {hi:+.2f}]")
# population context: all low pivots vs all high pivots (unmatched, VERIFY) — the pullback law
V = F[VER]
print("\ncontext VERIFY: low-pivot entries mean %+.2f (n %d) | high-pivot entries %+.2f (n %d) | median swing bars low %d high %d" % (
    V[V.ptype == -1].ret.mean(), (V.ptype == -1).sum(), V[V.ptype == 1].ret.mean(), (V.ptype == 1).sum(),
    V[V.ptype == -1].swing_bars.median(), V[V.ptype == 1].swing_bars.median()))
log("done")
