"""HHZ_RETEST_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/hhz_retest_v1/features.py

On the Book21 rename-stitched 1D frame, per chain, causal:
  pivot high p (3-bar): h[p] > max h[p-3..p-1] and h[p] >= max h[p+1..p+3]; usable only from the confirmation bar i = p+3.
  HH = a pivot high above the previous pivot high of the chain.
  zone (set at confirmation bar i): top = h[p], bot = top − 0.5·ATR14(i)  (ATR fixed for the zone's life).
  visit: the pivot itself is visit 1; a new visit starts on a bar with h >= bot after >= 3 consecutive bars with h < bot.
  breakout: first close > top; k = number of the visit in which it happens.
  zone dies before a breakout: close < top − 3·ATR, or 120 bars after confirmation. A newer HH replaces a zone not yet broken.
  after a breakout (window 20 bars after the breakout bar):
     close <= top before price has departed  → failed breakout (no retest)
     departure = a bar with low > top + 0.25·ATR
     after departure, first bar with low <= top + 0.25·ATR: close > top → RETEST HELD (the buy event), else retest failed
  while a broken zone waits for its retest, newer HH pivots do not replace it.
Output data/events.parquet (ticker, d, kind ∈ break / retest_held / retest_failed / failed_break, k, zone)
       data/zones.parquet  (ticker, d_conf, visits, end ∈ break / drop / age / replaced / series_end, k)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)

# event kinds / zone ends
BRK, HELD, RFAIL, FBRK = 0, 1, 2, 3
E_BREAK, E_DROP, E_AGE, E_REPL, E_END = 0, 1, 2, 3, 4


@numba.njit(cache=True)
def kernel(h, l, c, atr, starts, ends):
    n = len(h)
    ev_row = np.empty(n // 4, np.int64); ev_kind = np.empty(n // 4, np.int8); ev_k = np.empty(n // 4, np.int32); ev_z = np.empty(n // 4, np.int64)
    z_row = np.empty(n // 4, np.int64); z_vis = np.empty(n // 4, np.int32); z_end = np.empty(n // 4, np.int8)
    ne = 0; nz = 0
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        state = 0; top = 0.0; bot = 0.0; za = 0.0; conf = -1; visits = 0; below = 0; brk = -1; k = 0; zid = -1
        last_ph = np.nan
        for i in range(a, b):
            # ---- 1) the current zone against bar i (zone was set at a confirmation bar <= i-1)
            if state == 1:
                if h[i] >= bot and below >= 3:
                    visits += 1
                if h[i] < bot:
                    below += 1
                else:
                    below = 0
                if c[i] > top:
                    k = visits; brk = i; state = 2
                    ev_row[ne] = i; ev_kind[ne] = BRK; ev_k[ne] = k; ev_z[ne] = zid; ne += 1
                    z_vis[zid] = visits; z_end[zid] = E_BREAK
                elif c[i] < top - 3.0 * za:
                    state = 0; z_vis[zid] = visits; z_end[zid] = E_DROP
                elif i - conf >= 120:
                    state = 0; z_vis[zid] = visits; z_end[zid] = E_AGE
            elif state == 2 or state == 3:
                if i - brk > 20:
                    state = 0
                elif state == 2:
                    if c[i] <= top:
                        ev_row[ne] = i; ev_kind[ne] = FBRK; ev_k[ne] = k; ev_z[ne] = zid; ne += 1; state = 0
                    elif l[i] > top + 0.25 * za:
                        state = 3
                else:
                    if l[i] <= top + 0.25 * za:
                        ev_row[ne] = i; ev_kind[ne] = HELD if c[i] > top else RFAIL; ev_k[ne] = k; ev_z[ne] = zid; ne += 1; state = 0
            # ---- 2) pivot confirmed at i (p = i-3) → maybe a new HH zone from bar i+1
            p = i - 3
            if p - 3 >= a:
                hp = h[p]
                ok = True
                for j in range(p - 3, p):
                    if h[j] >= hp:
                        ok = False
                for j in range(p + 1, p + 4):
                    if h[j] > hp:
                        ok = False
                if ok:
                    is_hh = (not np.isnan(last_ph)) and hp > last_ph
                    last_ph = hp
                    if is_hh and state != 2 and state != 3 and np.isfinite(atr[i]) and atr[i] > 0:
                        if state == 1:
                            z_vis[zid] = visits; z_end[zid] = E_REPL
                        zid = nz; nz += 1; z_row[zid] = i; z_vis[zid] = 1; z_end[zid] = E_END
                        state = 1; top = hp; za = atr[i]; bot = top - 0.5 * za; conf = i; visits = 1
                        below = 0
                        for j in range(i, p, -1):
                            if h[j] < bot:
                                below += 1
                            else:
                                break
        if state == 1:
            z_vis[zid] = visits; z_end[zid] = E_END
    return ev_row[:ne], ev_kind[:ne], ev_k[:ne], ev_z[:ne], z_row[:nz], z_vis[:nz], z_end[:nz]


bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
assert (bk.D[1:][tk[1:] == tk[:-1]] > bk.D[:-1][tk[1:] == tk[:-1]]).all(), "frame not sorted by (chain, date)"
atr = (bk.atrp * bk.c).astype(np.float64)
log("frame", n, "chains", len(starts))
er, ek, kk, ez, zr, zv, ze = kernel(bk.h.astype(np.float64), bk.l.astype(np.float64), bk.c.astype(np.float64), atr, starts, ends)
KIND = np.array(["break", "retest_held", "retest_failed", "failed_break"]); ZEND = np.array(["break", "drop", "age", "replaced", "series_end"])
E = pd.DataFrame({"ticker": tk[er], "d": bk.D[er], "kind": KIND[ek], "k": kk, "zone": ez, "ok": bk.ok[er]})
Z = pd.DataFrame({"ticker": tk[zr], "d_conf": bk.D[zr], "visits": zv, "end": ZEND[ze]})
Z["k"] = np.where(Z.end == "break", Z.visits, 0)
E.to_parquet(f"{H}/data/events.parquet", index=False); Z.to_parquet(f"{H}/data/zones.parquet", index=False)
log("zones", len(Z), Z.end.value_counts().to_dict())
log("events", E.groupby("kind").size().to_dict())
ok = E[E.ok]
log("eligible events by kind × k (1..5+):")
print(ok.assign(kb=ok.k.clip(upper=5)).groupby(["kind", "kb"]).size().unstack().to_string(), flush=True)
log("done")
