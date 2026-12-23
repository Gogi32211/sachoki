"""Trade mechanics of DAYTRADE_V1 (pure functions, unit-tested in selftest.py before the seal)."""
import numpy as np
CS, CX, CE = 0.0005, 0.001, 0.0001

def run_long(mi, o, l, c, i, stop, cs=CS, cx=CX):
    """enter at o[i]; returns (net, gross, stopped). i = index of the entry bar."""
    e = o[i]; hit = np.flatnonzero(l[i:] <= stop)
    if len(hit): j = i + hit[0]; x = min(stop, o[j]); k = cx; s = True
    else: x = c[-1]; k = cs; s = False
    return x * (1 - k) / (e * (1 + cs)) - 1, x / e - 1, s

def orb_signal(mi, h, h5):
    a = np.flatnonzero((mi >= 575) & (mi <= 930) & (h > h5))
    return a[0] + 1 if len(a) and a[0] + 1 < len(mi) else None

def five(mi, h, l, c, v, vw):
    """5m bars: start minute, low, close, VWAP at bar end, index of the last 1m bar"""
    pv = np.cumsum(vw * v); cv = np.cumsum(v); b = mi // 5; last = np.flatnonzero(np.r_[b[1:] != b[:-1], True]); first = np.r_[0, last[:-1] + 1]
    return b[last] * 5, np.minimum.reduceat(l, first), c[last], pv[last] / np.maximum(cv[last], 1e-9), last

def first_hour_ok(F):
    m = F[0] < 630
    return m.sum() >= 10 and bool((F[2][m] >= F[3][m]).all())

def vwap_signal(F, n):
    """(entry index, touch-bar low) or None"""
    s, lo, cl, vw, last = F; a = np.flatnonzero((s >= 630) & (lo <= vw))
    if not len(a): return None
    k = a[0]
    if cl[k] <= vw[k] or s[k] + 5 > 930 or last[k] + 1 >= n: return None
    return last[k] + 1, lo[k]

def band_paths(O, C, VW, half):
    """O, C, VW: day x 390 arrays (ffilled). -> per day list of (dir, entry col, exit col); exit col 390 = close. O[:,0] = open."""
    nd = len(O); marks = np.arange(30, 361, 30); mv = np.abs(C[:, marks - 1] / O[:, [0]] - 1); out = [[] for _ in range(nd)]
    for t in range(14, nd):
        if half[t]: continue
        prior = [u for u in range(t - 1, -1, -1) if not half[u]][:14]
        if len(prior) < 14: continue
        sg = mv[prior].mean(0); pc = C[t - 1, -1]; up = max(O[t, 0], pc) * (1 + sg); dn = min(O[t, 0], pc) * (1 - sg); p = C[t, marks - 1]; w = VW[t, marks - 1]
        pos = np.where(p > np.maximum(up, w), 1, np.where(p < np.minimum(dn, w), -1, 0)); cur, ent = 0, None
        for k, m in enumerate(marks):
            if pos[k] != cur:
                if cur: out[t].append((cur, ent, int(m)))
                cur = int(pos[k]); ent = int(m)
        if cur: out[t].append((cur, ent, 390))
    return out

def path_ret(path, O, C, t, ce=CE):
    r = 0.0
    for d, a, b in path:
        e = O[t, a]; x = C[t, -1] if b == 390 else O[t, b]; r += d * (x / e - 1) - ce * (1 + x / e)
    return r
