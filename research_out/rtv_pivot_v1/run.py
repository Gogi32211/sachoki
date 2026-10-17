"""RTV_PIVOT_V1 — sealed spec; VERIFY read once."""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); sys.path.insert(0, f"{R}/research_out/elliott_mech_v1")
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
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
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr,
      coalesce(CAST(rtv AS INT),0) rtv, coalesce(CAST(pb_pp_rtv AS INT),0) ppr, coalesce(CAST(is_pivot_low_3 AS INT),0) pl3
    FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
rtv = B.rtv.to_numpy() == 1; ppr = B.ppr.to_numpy() == 1; pl3 = B.pl3.to_numpy() == 1
ptype = np.zeros(n, np.int8); pprice = np.full(n, np.nan); pbar = np.full(n, -1, np.int64); pconf = np.full(n, -1, np.int64)
for s, e in zip(starts, ends): zigzag(h, l, c, atr, s, e, ptype, pprice, pbar, pconf)
# ZigZag low whose extreme bar is t (label, known at confirmation); confirmation-at-t flag (PIT)
zz_low_at = np.zeros(n, bool); zz_low_at[pbar[ptype == -1]] = True
conf_low = ptype == -1
same = np.ones(n, bool); same[starts] = False
conf_recent = conf_low.copy()
for k in (1, 2, 3):
    sh = np.zeros(n, bool); sh[k:] = conf_low[:-k]
    # simpler: require same ticker across the shift
    ok = np.zeros(n, bool); ok[k:] = tk[k:] == tk[:-k]
    conf_recent |= sh & ok
prev10 = pd.Series(l).shift(1).rolling(10).min().to_numpy(); ok10 = np.zeros(n, bool); ok10[10:] = tk[10:] == tk[:-10]
newlow = (l <= prev10) & ok10
clv = (c - l) / atr
ends_of = np.repeat(ends, ends - starts)
D = B.d.to_numpy(); inwin = (D >= "2021-10-01") & (D <= "2026-07-20") & (c >= 8) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
yr = pd.Series(D).str[:4].to_numpy()
log("bars", n, "rtv", int(rtv.sum()), "ppr", int(ppr.sum()), "zigzag lows", int(conf_low.sum()), "| rtv∧conf≤3", int((rtv & conf_recent).sum()), "rtv∧newlow", int((rtv & newlow).sum()))

# ---------- descriptive: P(bottom) ----------
m = inwin & (c >= 21)
q = np.full(n, -1); q[m] = pd.qcut(clv[m], 4, labels=False, duplicates="drop")
Dd = pd.DataFrame({"rtv": rtv[m], "nl": newlow[m], "q": q[m], "yr": yr[m], "pl3": pl3[m], "zz": zz_low_at[m]})
for lab, col in (("Williams 3-3 pivot low", "pl3"), ("ZigZag 3ATR low", "zz")):
    g = Dd.groupby(["nl", "q", "yr"]); base = g[col].mean(); rt = Dd[Dd.rtv].groupby(["nl", "q", "yr"])[col].agg(["mean", "size"])
    j = rt.join(base.rename("base")); w = j["size"]; ratio = (j["mean"] * w).sum() / (j["base"] * w).sum()
    print(f"DESC {lab}: raw P(bottom) rtv {Dd[Dd.rtv][col].mean():.3f} vs all {Dd[col].mean():.3f} (ratio {Dd[Dd.rtv][col].mean()/Dd[col].mean():.2f}) | candle-stratified ratio {ratio:.3f} | n rtv {int(w.sum())}")
    for nl in (False, True):
        jj = j.xs(nl, level="nl"); w = jj["size"]
        for qq in sorted(set(jj.index.get_level_values("q"))):
            s = jj.xs(qq, level="q"); ws = s["size"]
            print(f"   newlow={int(nl)} clv-q{qq}: rtv {(s['mean']*ws).sum()/ws.sum():.3f} base {(s['base']*ws).sum()/ws.sum():.3f} n {int(ws.sum())}")

# ---------- cells ----------
idx = np.flatnonzero(inwin & (rtv | ppr))
rows = pd.DataFrame({"i": idx, "ticker": tk[idx], "d": D[idx], "yr": yr[idx], "close": c[idx], "atrp": atrp[idx], "rtv": rtv[idx], "ppr": ppr[idx],
                     "A": (rtv & conf_recent)[idx], "B": (rtv & newlow)[idx], "C": ppr[idx]})
rows["ret"] = [trail_ret(o, h, l, c, atrp, i, ends_of[i]) * 100 for i in idx]
rows = rows[rows.ret.notna()]; rows["band"] = np.where(rows.close >= 21, np.where(rows.close <= 89, "21-89", "89+"), "8-21")
rows["aq"] = pd.qcut(rows.atrp, 5, labels=False); rows.to_parquet(f"{H}/fires.parquet", index=False)
MINE = rows.d <= "2023-12-31"; VER = ~MINE
K = 6; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(11)
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
def matched(G, cell):
    S = G[G[cell]]; C = G[G.rtv & ~G[cell]]
    cm = C.groupby(["d", "band", "aq"]).ret.mean(); key = pd.MultiIndex.from_frame(S[["d", "band", "aq"]]); cref = cm.reindex(key).to_numpy()
    ok = np.isfinite(cref); return S.ret.to_numpy()[ok] - cref[ok], S.d.to_numpy()[ok], S.ret.to_numpy()[ok], cref[ok], S.yr.to_numpy()[ok], int((~ok).sum())
nr = rows[rows.rtv]
print(f"\nshares of rtv bars: A {100*nr.A.mean():.1f}%  B {100*nr.B.mean():.1f}%  C(ppr∧rtv) {100*(nr.C).mean():.1f}% | ppr bars carrying rtv {100*rows[rows.C].rtv.mean():.1f}%")
for cell in ("A", "B", "C"):
    for band in ("21-89", "8-21"):
        for lab, M in (("MINE", MINE), ("VERIFY", VER)):
            G = rows[M & (rows.band == band)]; dx, dd, sr, cr, yv, dropped = matched(G, cell)
            if len(dx) < 30: print(f"{cell} {band} {lab}: n {len(dx)} thin"); continue
            pt, lo, hi = boot_mean(dx, dd); yrs = {y: f"{dx[yv == y].mean():+.2f}[{int((yv == y).sum())}]" for y in sorted(set(yv))}
            print(f"{cell} {band:6s} {lab:6s} n {len(dx):6d} (dropped {dropped}) | signal {sr.mean():+.2f} med {np.median(sr):+.2f} control {cr.mean():+.2f} | Δ {pt:+.2f} [{lo:+.2f}, {hi:+.2f}] | win {100*(sr>0).mean():.1f}% vs {100*(cr>0).mean():.1f}% | years {yrs}")
V = rows[VER & rows.rtv]
print("\ncontext VERIFY rtv raw: mean %+.2f med %+.2f win %.1f%% n %d | by band: %s" % (V.ret.mean(), V.ret.median(), 100 * (V.ret > 0).mean(), len(V),
      V.groupby("band").ret.agg(["mean", "median", "size"]).round(2).to_dict("index")))
log("done")
