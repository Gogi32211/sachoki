"""the P2-3 pullback kernel of run_a.py, verbatim, importable by run_b.py."""
import numpy as np
from numba import njit


@njit(cache=False)
def pullback(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan); fq = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]; q0 = -1
        for q in range(b + 1, min(b + 6, jend)):
            if l[q] <= l[b] and c[q] > o[q]: q0 = q; break
        if q0 < 0: continue
        fq[k] = q0 - b; e = c[q0] * (1 + S); tr = min(max(atrp[b] * 12.0, 0.15), 0.60)
        pk = e; hd = e * 0.85; end = min(q0 + 61, jend); r = np.nan
        for q in range(q0 + 1, end):
            if o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r
    return out, fq
