"""MDRY_RALLY_V1 detector (frozen at seal). Causal: every input is at bar <= t; entry is the next open (Book21).
rally_t  : close_t / min(close[t-19..t]) - 1 >= RALLY and close_t >= NEAR * max(high[t-19..t])
rv5_t    : mean(volume[t-4..t]) / mean(volume[t-24..t-5])
DRY  = rally & rv5 <= DRY_X ; WET = rally & rv5 > WET_X
event    : first bar of an episode — the same condition did not fire on any of the previous GAP bars of the series."""
import numpy as np
from numba import njit

RALLY, NEAR, DRY_X, WET_X, GAP = 0.15, 0.97, 0.60, 1.00, 20


@njit(cache=False)
def run(h, c, v, rally=RALLY, near=NEAR, dry_x=DRY_X, wet_x=WET_X, gap=GAP):
    n = len(c); dry = np.zeros(n, np.bool_); wet = np.zeros(n, np.bool_); rv5 = np.full(n, np.nan); isr = np.zeros(n, np.bool_)
    for t in range(24, n):
        lo = c[t - 19]; hi = h[t - 19]
        for j in range(t - 18, t + 1):
            if c[j] < lo: lo = c[j]
            if h[j] > hi: hi = h[j]
        a = 0.0; b = 0.0
        for j in range(t - 4, t + 1): a += v[j]
        for j in range(t - 24, t - 4): b += v[j]
        if b > 0: rv5[t] = (a / 5.0) / (b / 20.0)
        isr[t] = lo > 0 and c[t] / lo - 1.0 >= rally and c[t] >= near * hi
        if isr[t] and rv5[t] == rv5[t]:
            dry[t] = rv5[t] <= dry_x; wet[t] = rv5[t] > wet_x
    # episode thinning: first bar after >= gap bars without the same condition
    de = np.zeros(n, np.bool_); we = np.zeros(n, np.bool_); ld = -10**9; lw = -10**9
    for t in range(n):
        if dry[t]:
            if t - ld > gap: de[t] = True
            ld = t
        if wet[t]:
            if t - lw > gap: we[t] = True
            lw = t
    return de, we, rv5, isr
