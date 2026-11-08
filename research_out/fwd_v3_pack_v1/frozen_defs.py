"""FWD_V3_PACK_V1 — frozen definitions (copied at the seal; the read uses ONLY these, never the live app code).
box_pos40   : backend/box_range.py definition on lake chains (from research_out/zrt_box_v1/features.py): -1 none · 0 lower ⅓ · 1 mid · 2 upper
box_lower   : BOX_LOWER_V1 LOWER events (research_out/box_lower_v1/features.py, L = 40, first close in the lower third, cooldown 20)
tr          : frozen_tr_range.compute (copy of backend/tr_range.py at the seal) — SPRING with tr_dir == 'UP'"""
import numpy as np
from numba import njit


@njit(cache=True)
def box_pos40(h, l, c, gid):
    L = 40; n = len(c); a = 2.0 / 51.0; e50 = np.full(n, np.nan); cnt = np.zeros(n, np.int64); e = 0.0; k = 0
    for i in range(n):
        if i == 0 or gid[i] != gid[i - 1]:
            e = c[i]; k = 0
        else:
            e = a * c[i] + (1 - a) * e
        k += 1; cnt[i] = k
        if k > 100:
            e50[i] = e
    out = np.full(n, -1, np.int8)
    for t in range(n):
        if cnt[t] < 100 + L or not (e50[t] == e50[t]) or not (e50[t - L] == e50[t - L]):
            continue
        s = t - L + 1; H_ = -1e18; L_ = 1e18; above = 0
        for j in range(s, t + 1):
            if h[j] > H_: H_ = h[j]
            if l[j] < L_: L_ = l[j]
            if c[j] > e50[j]: above += 1
        if L_ <= 0 or not (above >= 0.9 * L and e50[t] > e50[t - L]):
            continue
        rg = H_ / L_ - 1
        if rg < 0.15 or rg > 0.35:
            continue
        f = (c[t] - L_) / (H_ - L_)
        out[t] = 0 if f <= 1.0 / 3.0 else (2 if f >= 2.0 / 3.0 else 1)
    return out


@njit(cache=True)
def _ctx(h, l, c, gid, L):
    n = len(c); a = 2.0 / 51.0; e50 = np.full(n, np.nan); cnt = np.zeros(n, np.int64); e = 0.0; k = 0
    for i in range(n):
        if i == 0 or gid[i] != gid[i - 1]:
            e = c[i]; k = 0
        else:
            e = a * c[i] + (1 - a) * e
        k += 1; cnt[i] = k
        if k > 100:
            e50[i] = e
    ctx = np.zeros(n, np.bool_); rng = np.full(n, np.nan); low3 = np.zeros(n, np.bool_)
    for t in range(n):
        if cnt[t] < 100 + L or not (e50[t] == e50[t]) or not (e50[t - L] == e50[t - L]):
            continue
        s = t - L + 1; H_ = -1e18; L_ = 1e18; above = 0
        for j in range(s, t + 1):
            if h[j] > H_: H_ = h[j]
            if l[j] < L_: L_ = l[j]
            if c[j] > e50[j]: above += 1
        if not (above >= 0.9 * L and e50[t] > e50[t - L]) or L_ <= 0:
            continue
        ctx[t] = True; rng[t] = H_ / L_ - 1; low3[t] = c[t] <= L_ + (H_ - L_) / 3.0
    return ctx, rng, low3


@njit(cache=True)
def _events(ctx, rng, low3, gid, cool):
    n = len(ctx); typ = np.zeros(n, np.int8); lastA = -10**9; lastC = -10**9
    for t in range(n):
        wide = ctx[t] and rng[t] >= 0.15 and rng[t] <= 0.35
        if t > 0 and gid[t] != gid[t - 1]:
            lastA = -10**9; lastC = -10**9
        if t == 0 or gid[t] != gid[t - 1] or not (ctx[t] and low3[t]):
            continue
        if ctx[t - 1] and low3[t - 1]:
            continue
        if wide and t - lastA > cool:
            typ[t] = 1; lastA = t
        elif (not wide) and t - lastC > cool:
            typ[t] = 2; lastC = t
    return typ


def box_lower(h, l, c, gid):
    ctx, rng, low3 = _ctx(h, l, c, gid, 40)
    return _events(ctx, rng, low3, gid, 20) == 1
