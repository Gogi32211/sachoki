"""HHZ_MULTI_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/hhz_multi_v1/features.py

Same per-zone rules as HHZ_RETEST_V1 / pine 261112_HHZ_RETEST v2 'keep every unbroken HH' mode, Book21 frame, per chain, causal:
  pivot high (3-bar) usable at p+3; HH = pivot above the chain's previous pivot high.
  zone = [HH − 0.5·ATR14(conf), HH]; EVERY unbroken zone is kept (a newer HH does not replace an older one).
  A new HH whose high lies inside an unbroken zone (bot .. top + 0.5·ATR of that zone) does not make a new zone.
  At most 25 zones per chain (the oldest dropped). An unbroken zone dies 500 bars after its confirmation.
  visit / breakout (k) / failed breakout / departure / retest held / retest failed: as in HHZ_RETEST_V1 (20-bar window, 0.25·ATR).
At the event bar i, after ALL zones were updated with bar i:
  n_above   = unbroken zones (all have top >= close[i])
  dist_atr  = (nearest unbroken top − close[i]) / ATR14(i)   (NaN when none)
  clear3    = no unbroken zone with top <= close[i] + 3·ATR14(i)
Output data/events.parquet (ticker, d, kind, k, n_above, dist_atr, clear3, nbreak_bar = zones broken on that bar)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
MAXZ = 25; AGE = 500
BRK, HELD, RFAIL, FBRK = 0, 1, 2, 3


@numba.njit(cache=True)
def kernel(h, l, c, atr, starts, ends):
    n = len(h); cap = n // 3
    e_row = np.empty(cap, np.int64); e_kind = np.empty(cap, np.int8); e_k = np.empty(cap, np.int32)
    e_nab = np.empty(cap, np.int32); e_dist = np.empty(cap, np.float64); e_nbb = np.empty(cap, np.int32)
    ne = 0
    top = np.empty(MAXZ); bot = np.empty(MAXZ); za = np.empty(MAXZ); conf = np.empty(MAXZ, np.int64)
    vis = np.empty(MAXZ, np.int32); below = np.empty(MAXZ, np.int32); st = np.empty(MAXZ, np.int8); brk = np.empty(MAXZ, np.int64)
    kk = np.empty(MAXZ, np.int32); alive = np.empty(MAXZ, np.bool_)
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        nz = 0; last_ph = np.nan
        for i in range(a, b):
            e0 = ne; nb = 0
            for z in range(nz):
                alive[z] = True
                if st[z] == 1:
                    if h[i] >= bot[z] and below[z] >= 3:
                        vis[z] += 1
                    if h[i] < bot[z]:
                        below[z] += 1
                    else:
                        below[z] = 0
                    if c[i] > top[z]:
                        kk[z] = vis[z]; brk[z] = i; st[z] = 2; nb += 1
                        e_row[ne] = i; e_kind[ne] = BRK; e_k[ne] = kk[z]; ne += 1
                    elif i - conf[z] >= AGE:
                        alive[z] = False
                else:
                    if i - brk[z] > 20:
                        alive[z] = False
                    elif st[z] == 2:
                        if c[i] <= top[z]:
                            e_row[ne] = i; e_kind[ne] = FBRK; e_k[ne] = kk[z]; ne += 1; alive[z] = False
                        elif l[i] > top[z] + 0.25 * za[z]:
                            st[z] = 3
                    else:
                        if l[i] <= top[z] + 0.25 * za[z]:
                            e_row[ne] = i; e_kind[ne] = HELD if c[i] > top[z] else RFAIL; e_k[ne] = kk[z]; ne += 1; alive[z] = False
            m = 0
            for z in range(nz):
                if alive[z]:
                    top[m] = top[z]; bot[m] = bot[z]; za[m] = za[z]; conf[m] = conf[z]; vis[m] = vis[z]; below[m] = below[z]
                    st[m] = st[z]; brk[m] = brk[z]; kk[m] = kk[z]; m += 1
            nz = m
            # context of this bar's events, after all zones moved
            nab = 0; near = np.inf
            for z in range(nz):
                if st[z] == 1:
                    nab += 1
                    if top[z] < near:
                        near = top[z]
            dist = (near - c[i]) / atr[i] if (nab > 0 and atr[i] > 0) else np.nan
            for e in range(e0, ne):
                e_nab[e] = nab; e_dist[e] = dist; e_nbb[e] = nb
            # pivot confirmed at i
            p = i - 3
            if p - 3 >= a:
                hp = h[p]; ok = True
                for j in range(p - 3, p):
                    if h[j] >= hp:
                        ok = False
                for j in range(p + 1, p + 4):
                    if h[j] > hp:
                        ok = False
                if ok:
                    is_hh = (not np.isnan(last_ph)) and hp > last_ph
                    last_ph = hp
                    if is_hh and np.isfinite(atr[i]) and atr[i] > 0:
                        make = True
                        for z in range(nz):
                            if st[z] == 1 and hp >= bot[z] and hp <= top[z] + 0.5 * za[z]:
                                make = False
                        if make:
                            if nz >= MAXZ:
                                for z in range(1, nz):
                                    top[z - 1] = top[z]; bot[z - 1] = bot[z]; za[z - 1] = za[z]; conf[z - 1] = conf[z]; vis[z - 1] = vis[z]
                                    below[z - 1] = below[z]; st[z - 1] = st[z]; brk[z - 1] = brk[z]; kk[z - 1] = kk[z]
                                nz -= 1
                            top[nz] = hp; za[nz] = atr[i]; bot[nz] = hp - 0.5 * atr[i]; conf[nz] = i; vis[nz] = 1; st[nz] = 1
                            brk[nz] = -1; kk[nz] = 0; bl = 0
                            for j in range(i, p, -1):
                                if h[j] < bot[nz]:
                                    bl += 1
                                else:
                                    break
                            below[nz] = bl; nz += 1
    return e_row[:ne], e_kind[:ne], e_k[:ne], e_nab[:ne], e_dist[:ne], e_nbb[:ne]


bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
atr = (bk.atrp * bk.c).astype(np.float64)
log("frame", n)
er, ek, k, nab, dist, nbb = kernel(bk.h.astype(np.float64), bk.l.astype(np.float64), bk.c.astype(np.float64), atr, starts, ends)
KIND = np.array(["break", "retest_held", "retest_failed", "failed_break"])
E = pd.DataFrame({"ticker": tk[er], "d": bk.D[er], "kind": KIND[ek], "k": k, "n_above": nab, "dist_atr": dist, "nbreak_bar": nbb, "ok": bk.ok[er]})
E["clear3"] = ~(E.dist_atr <= 3.0)
E.to_parquet(f"{H}/data/events.parquet", index=False)
log("events", E.groupby("kind").size().to_dict())
o = E[E.ok]
print(o.assign(kb=o.k.clip(upper=5)).groupby(["kind", "kb"]).size().unstack().to_string(), flush=True)
r = o[o.kind == "retest_held"]
log("retest_held eligible", len(r), "clear3", int(r.clear3.sum()), "overhead<=3ATR", int((~r.clear3).sum()), "nothing above at all", int((r.n_above == 0).sum()))
log("done")
