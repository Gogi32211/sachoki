"""SPIKE_ZONE2_V1 detector — the 🔁 Spike-Zones tab's 2-episode zone (×2 / episodes ≥ 2 / span ≥ 20, user's MCK case 2026-05-06 +
2026-06-18), made strictly causal: at bar t only bars ≤ t are used; the trade enters next open (Book21).

  spike    = volume ≥ VOL_X × avg_vol_20d and high > low
  episode  = spikes ≤ GAP bars apart (a spike more than GAP bars after the previous spike starts a NEW episode)
  evaluated at the FIRST spike bar t of every new episode (primary; ANYBAR variant = first qualifying spike bar of the episode):
    prior    = spike bars s with t − LOOKBACK ≤ s ≤ t − MIN_SPAN (always an earlier episode)
    overlap  = max(low_s, low_t) ≤ min(high_s, high_t)
    partner  = the overlapping prior spike with the biggest volume multiple
    band     = [mean(low_s, low_t), mean(high_s, high_t)]  (= the tab's median of two bars), width = hi/lo − 1 ≤ MAX_WIDTH
    ZONE2    = a partner exists and width ≤ MAX_WIDTH                      (H1)
    FLOOR    = ZONE2 and close_t < open_t and close_t ≤ band high          (H2, the MCK type: selling into the same floor)
    OTHER    = prior spikes exist in the window but none overlaps          (H3 control: a repeat spike at a DIFFERENT level)
  descriptive fields: n_prior_eps (distinct earlier episodes overlapping), pos of close vs band (−1 below / 0 inside / 1 above),
  multiple at t and of the partner, width."""
import numpy as np
from numba import njit

VOL_X, GAP, MIN_SPAN, LOOKBACK, MAX_WIDTH = 2.0, 5, 20, 180, 0.30


@njit(cache=True)
def _detect(o, h, l, c, v, av, vol_x, anybar, z2, oth, flo, nep, pos, mt, mp, wd):
    n = len(c)
    sp_idx = np.empty(n, np.int64); sp_ep = np.empty(n, np.int64); ns = 0
    last = -10**9; ep = -1; ep_done = False
    for t in range(n):
        if not (av[t] > 0 and v[t] >= vol_x * av[t] and h[t] > l[t]):
            continue
        first = t - last > GAP
        if first:
            ep += 1; ep_done = False
        last = t
        if (first or (anybar and not ep_done)):
            best = -1; bm = -1.0; anyprior = False; neps = 0; lastep = -1
            for j in range(ns - 1, -1, -1):
                s = sp_idx[j]
                if s < t - LOOKBACK:
                    break
                if s > t - MIN_SPAN:
                    continue
                anyprior = True
                if max(l[s], l[t]) <= min(h[s], h[t]):
                    if sp_ep[j] != lastep:
                        neps += 1; lastep = sp_ep[j]
                    m = v[s] / av[s]
                    if m > bm:
                        bm = m; best = s
            if best >= 0:
                blo = 0.5 * (l[best] + l[t]); bhi = 0.5 * (h[best] + h[t]); w = bhi / blo - 1.0
                if w <= MAX_WIDTH:
                    z2[t] = True; ep_done = True
                    flo[t] = c[t] < o[t] and c[t] <= bhi
                    nep[t] = neps; mt[t] = v[t] / av[t]; mp[t] = bm; wd[t] = w
                    pos[t] = -1 if c[t] < blo else (1 if c[t] > bhi else 0)
                elif first:
                    pass
            elif anyprior and first:
                oth[t] = True
        sp_idx[ns] = t; sp_ep[ns] = ep; ns += 1


def run(o, h, l, c, v, av, vol_x=VOL_X, anybar=False):
    n = len(c)
    out = dict(z2=np.zeros(n, np.bool_), oth=np.zeros(n, np.bool_), floor=np.zeros(n, np.bool_), nep=np.zeros(n, np.int64),
               pos=np.zeros(n, np.int64), mult=np.full(n, np.nan), pmult=np.full(n, np.nan), width=np.full(n, np.nan))
    _detect(*(np.asarray(x, float) for x in (o, h, l, c, v, av)), float(vol_x), bool(anybar),
            out["z2"], out["oth"], out["floor"], out["nep"], out["pos"], out["mult"], out["pmult"], out["width"])
    return out
