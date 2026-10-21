"""VBB_RETEST_V1 — sealed spec; VERIFY read once. Python port of pine/261021_VBB_RETEST.pine (v9 defaults)."""
import os, sys, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MAXZ = 20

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
def short_ret(o, h, l, c, atr, atrp, b, jend, stop_level):
    """short at open[b+1]-15bp; stop = stop_level (zone top + 0.5 ATR); trail 12*ATR% from the running low; 60 bars."""
    e = o[b + 1] * (1 - S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); lo = e; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if h[q] >= stop_level: return 1 - stop_level / e - S_
        lo = min(lo, l[q]); ts = lo * (1 + tr)
        if h[q] >= ts: return 1 - ts / e - S_
    return 1 - c[end - 1] / e - S_

@njit(cache=True)
def events(o, h, l, c, v, s, e, ev_type, ev_top, ev_bot, ev_isb):
    """Pine v9 port. ev_type: 1 BO_RETEST, 2 HOLD, 3 BD_RETEST, 4 REJECT (one event per bar max: first zone that fires)."""
    n = e - s
    if n < 45: return
    ztop = np.zeros(MAXZ); zbot = np.zeros(MAXZ); zborn = np.zeros(MAXZ, np.int64); zside = np.zeros(MAXZ, np.int64)
    zflip = np.zeros(MAXZ, np.int64); zheld = np.zeros(MAXZ, np.bool_); zrej = np.zeros(MAXZ, np.bool_)
    zaway = np.zeros(MAXZ, np.int64); zdead = np.ones(MAXZ, np.bool_); zisb = np.zeros(MAXZ, np.bool_); nz = 0
    for t in range(s + 20, e):
        # volume buckets (population std over the last 20 incl. t)
        w = v[t - 19:t + 1]; mid = w.mean(); sd = w.std()
        isVB = v[t] >= 2 * mid + sd; isB = (v[t] >= mid + sd) and not isVB
        hi20 = w.max(); isPeak = v[t] >= hi20
        # walk zones (events first, with the state BEFORE this bar)
        fired = 0
        for i in range(MAXZ):
            if zdead[i] or zborn[i] == t: continue
            age = t - zborn[i]
            if age > 90:
                zdead[i] = True; continue
            top = ztop[i]; bot = zbot[i]; sb = zside[i]
            newside = 1 if c[t] > top else (-1 if c[t] < bot else sb)
            tolUp = top * 1.005; tolDn = bot * 0.995
            touched = (sb == 1 and l[t] <= tolUp) or (sb == -1 and h[t] >= tolDn)
            if not touched:
                zaway[i] += 1
                if zaway[i] >= 2:
                    zheld[i] = False; zrej[i] = False
            else:
                zaway[i] = 0
            hold = sb == 1 and l[t] <= tolUp and c[t] >= top
            if hold and not zheld[i]:
                zheld[i] = True
                if fired == 0:
                    fired = 1 if zflip[i] == 1 else 2
                    ev_type[t] = fired; ev_top[t] = top; ev_bot[t] = bot; ev_isb[t] = zisb[i]
            rej = sb == -1 and h[t] >= tolDn and c[t] <= bot
            if rej and not zrej[i]:
                zrej[i] = True
                if fired == 0:
                    fired = 3 if zflip[i] == -1 else 4
                    ev_type[t] = fired; ev_top[t] = top; ev_bot[t] = bot; ev_isb[t] = zisb[i]
            if sb != 0 and newside != 0 and newside != sb:
                zheld[i] = False; zrej[i] = False; zflip[i] = newside
            zside[i] = newside
        # new zone on a peak bucket bar
        if (isVB or isB) and isPeak and t > s + 20:
            # supersede zones born within 5 bars
            for i in range(MAXZ):
                if not zdead[i] and t - zborn[i] <= 5 and t > zborn[i]:
                    zdead[i] = True
            # slot: a dead slot, else the oldest
            slot = -1; oldest = t + 1
            for i in range(MAXZ):
                if zdead[i]:
                    slot = i; break
            if slot < 0:
                for i in range(MAXZ):
                    if zborn[i] < oldest: oldest = zborn[i]; slot = i
            ztop[slot] = max(o[t], c[t]); zbot[slot] = min(o[t], c[t]); zborn[slot] = t; zside[slot] = 0; zflip[slot] = 0
            zheld[slot] = False; zrej[slot] = False; zaway[slot] = 0; zdead[slot] = False; zisb[slot] = isB

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
o, h, l, c, v, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "v", "atr")); atrp = atr / c
ev_type = np.zeros(n, np.int8); ev_top = np.full(n, np.nan); ev_bot = np.full(n, np.nan); ev_isb = np.zeros(n, np.bool_)
for s, e in zip(starts, ends): events(o, h, l, c, v, s, e, ev_type, ev_top, ev_bot, ev_isb)
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
NAMES = {1: "BO_RETEST", 2: "HOLD", 3: "BD_RETEST", 4: "REJECT"}
log("bars", n, "events:", {NAMES[k]: int((ev_type == k).sum()) for k in NAMES}, "| share of bars %.2f%%" % (100 * (ev_type > 0).mean()))
inwin = (D >= "2021-10-01") & (D <= "2026-07-20") & (c >= 8) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
idx = np.flatnonzero((ev_type > 0) & inwin)
c20 = np.full(n, np.nan); ok20 = np.zeros(n, bool); ok20[:-20] = tk[:-20] == tk[20:]; c20[:-20] = c[20:]
F = pd.DataFrame({"ticker": tk[idx], "d": D[idx], "ev": [NAMES[k] for k in ev_type[idx]], "isB": ev_isb[idx], "close": c[idx], "atrp": atrp[idx],
                  "ret": [trail_ret(o, h, l, c, atrp, i, ends_of[i]) * 100 for i in idx],
                  "fwd20": np.where(ok20[idx], (c20[idx] / c[idx] - 1) * 100, np.nan),
                  "sret": [short_ret(o, h, l, c, atr, atrp, i, ends_of[i], ev_top[i] + 0.5 * atr[i]) * 100 if ev_type[i] == 3 else np.nan for i in idx]})
# random-phase control
rng = np.random.default_rng(77); ph = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ph = ph[inwin[ph]]
C = pd.DataFrame({"d": D[ph], "close": c[ph], "atrp": atrp[ph], "ret": [trail_ret(o, h, l, c, atrp, i, ends_of[i]) * 100 for i in ph],
                  "fwd20": np.where(ok20[ph], (c20[ph] / c[ph] - 1) * 100, np.nan)})
for X in (F, C):
    X["band"] = np.where(X.close >= 21, np.where(X.close <= 89, "21-89", "89+"), "8-21"); X["yr"] = X.d.str[:4]
qs = np.quantile(np.r_[F.atrp, C.atrp], [0.2, 0.4, 0.6, 0.8])
for X in (F, C): X["aq"] = np.searchsorted(qs, X.atrp)
F = F[F.ret.notna()]; C = C[C.ret.notna()]; F.to_parquet(f"{H}/events.parquet", index=False)
MINE = F.d <= "2023-12-31"; VER = ~MINE; CM = C.d <= "2023-12-31"
K = 8; Q = 0.05 / K / 2 * 100
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
def contrast(S, Cc, col):
    cm = Cc.groupby(["d", "band", "aq"])[col].mean(); cref = cm.reindex(pd.MultiIndex.from_frame(S[["d", "band", "aq"]])).to_numpy()
    ok = np.isfinite(cref) & np.isfinite(S[col].to_numpy()); return S[col].to_numpy()[ok] - cref[ok], S.d.to_numpy()[ok], S[col].to_numpy()[ok], cref[ok], S.yr.to_numpy()[ok]
for band in ("21-89", "8-21", "89+"):
    for lab, M, MC in (("MINE", MINE, CM), ("VERIFY", VER, ~CM)):
        G = F[M & (F.band == band)]; Cc = C[MC & (C.band == band)]
        print(f"\n== {band} {lab}: events {len(G)} | control {len(Cc)} raw {Cc.ret.mean():+.2f} med {Cc.ret.median():+.2f} fwd20 {Cc.fwd20.mean():+.2f}")
        for ev in ("BO_RETEST", "HOLD", "BD_RETEST", "REJECT"):
            S = G[G.ev == ev]
            if len(S) < 30: print(f"  {ev}: thin ({len(S)})"); continue
            dx, dd, sr, cr, yv = contrast(S, Cc, "ret"); pt_, lo, hi = boot_mean(dx, dd); yrs = {y: f"{dx[yv == y].mean():+.2f}[{int((yv==y).sum())}]" for y in sorted(set(yv))}
            fx, fd, fs, fc, _ = contrast(S, Cc, "fwd20"); fp, flo, fhi = boot_mean(fx, fd) if len(fx) >= 30 else (np.nan, np.nan, np.nan)
            extra = f" | short-sim mean {S.sret.mean():+.2f} med {S.sret.median():+.2f} win {100*(S.sret>0).mean():.0f}%" if ev == "BD_RETEST" else ""
            print(f"  {ev:9s} N {len(S):6d} (B-zones {100*S.isB.mean():.0f}%) | long raw {sr.mean():+.2f} med {np.median(sr):+.2f} win {100*(sr>0).mean():.1f}% | Δ vs ctl {pt_:+.2f} [{lo:+.2f}, {hi:+.2f}] yrs {yrs} | fwd20 {fs.mean():+.2f} Δ {fp:+.2f} [{flo:+.2f}, {fhi:+.2f}]{extra}")
        for a_, b_ in (("BO_RETEST", "HOLD"), ("BD_RETEST", "REJECT")):
            Sa = G[G.ev == a_]; Sb = G[G.ev == b_]
            if len(Sa) >= 30 and len(Sb) >= 30:
                dx, dd, _, _, _ = contrast(Sa, Sb, "ret"); pt_, lo, hi = boot_mean(dx, dd); print(f"    {a_} − {b_} (matched): {pt_:+.2f} [{lo:+.2f}, {hi:+.2f}] n {len(dx)}")
log("done")
