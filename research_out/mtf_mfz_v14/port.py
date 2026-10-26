"""User Pine 261025_MTF_MFZ_V14 ported with default inputs, for a DAILY chart: the 4H and 1H packs run on our session-anchored
hist 4H (2 bars/day) and 1H (7 bars/day) bars and each day takes the value of its LAST intraday bar (request.security,
lookahead_off, lower TF from a higher chart). The daily context, score and cycle state machine run on daily bars."""
import numpy as np
from numba import njit


@njit(cache=False)
def _ema(x, n, s, e, out):
    a = 2.0 / (n + 1); v = x[s]
    for i in range(s, e):
        v = x[i] if i == s else v + a * (x[i] - v); out[i] = v


@njit(cache=False)
def _structure(h, l, c, s, e, L, memory, chochR, bosR):
    """internal/swing bullish CHoCH / BOS 'recent' flags (barssince <= memory), pivots used from confirmation."""
    lvlH = np.nan; lvlL = np.nan; crH = False; crL = False; bias = 0; lastCh = -10**9; lastBo = -10**9
    for i in range(s, e):
        j = i - L
        if j - L >= s:
            ph = True; pl = True
            for q in range(j - L, j + L + 1):
                if q == j: continue
                if h[q] >= h[j]: ph = False
                if l[q] <= l[j]: pl = False
            if ph: lvlH = h[j]; crH = False
            if pl: lvlL = l[j]; crL = False
        bb = lvlH == lvlH and (not crH) and c[i] > lvlH
        sb = lvlL == lvlL and (not crL) and c[i] < lvlL
        if bb:
            if bias == -1: lastCh = i
            else: lastBo = i
            crH = True; bias = 1
        elif sb:
            crL = True; bias = -1
        chochR[i] = (i - lastCh) <= memory; bosR[i] = (i - lastBo) <= memory


@njit(cache=False)
def _localbreak(h, c, s, e, look, memory, out):
    last = -10**9
    for i in range(s, e):
        if i - look >= s:
            ph = h[i - look]
            for q in range(i - look + 1, i): ph = max(ph, h[q])
            if c[i] > ph and c[i - 1] <= ph: last = i
        out[i] = (i - last) <= memory


@njit(cache=False)
def pack4h(o, h, l, c, starts, ends):
    n = len(c); R = np.full((n, 5), np.nan)            # score4H, anyBullStructure, mfzRecentMarker-state, mfzReleaseRecent, momNorm
    e9 = np.zeros(n); e20 = np.zeros(n); ich = np.zeros(n, np.bool_); ibo = np.zeros(n, np.bool_); sch = np.zeros(n, np.bool_); sbo = np.zeros(n, np.bool_)
    lb = np.zeros(n, np.bool_)
    for s, e in zip(starts, ends):
        _ema(c, 9, s, e, e9); _ema(c, 20, s, e, e20)
        _structure(h, l, c, s, e, 5, 12, ich, ibo); _structure(h, l, c, s, e, 20, 12, sch, sbo); _localbreak(h, c, s, e, 6, 8, lb)
        atr = np.nan; trs = 0.0; mom = np.full(e - s, np.nan); diff = np.full(e - s, np.nan)
        mfzPrev = False; lastStart = -10**9; relPrevRaw = False; lastRel = -10**9
        for i in range(s, e):
            k = i - s
            tr = h[i] - l[i] if k == 0 else max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            if k < 20:
                trs += tr
                if k == 19: atr = trs / 20
            else:
                atr = atr + (tr - atr) / 20
            if k >= 19:
                hh = h[i]; ll = l[i]; sm = 0.0
                for q in range(i - 19, i + 1):
                    hh = max(hh, h[q]); ll = min(ll, l[q]); sm += c[q]
                diff[k] = c[i] - ((hh + ll) / 2 + sm / 20) / 2
            if k >= 38:                                   # linreg over the last 20 diffs, value at the last point
                sx = 0.0; sy = 0.0; sxx = 0.0; sxy = 0.0
                for t in range(20):
                    yv = diff[k - 19 + t]; sx += t; sy += yv; sxx += t * t; sxy += t * yv
                b = (20 * sxy - sx * sy) / (20 * sxx - sx * sx); a = (sy - b * sx) / 20
                mom[k] = (a + b * 19) / atr if atr > 0 else 0.0
            mfz = False
            if k >= 38 + 5:
                w = mom[k - 5:k + 1]; am = np.mean(np.abs(w)); sd = np.std(w); sl = abs(mom[k] - mom[k - 5])
                mfz = am <= 0.35 and sd <= 0.18 and sl <= 0.30
            if mfz and not mfzPrev: lastStart = i
            mfzPrev = mfz; mfzRecent = (i - lastStart) <= 10
            rel = False
            if k >= 40:
                dlt = mom[k] - mom[k - 1]; pdl = mom[k - 1] - mom[k - 2]
                rel = mfzRecent and dlt > 0.04 and dlt > pdl
            if rel and not relPrevRaw: lastRel = i
            relPrevRaw = rel
            sc = (10 if ich[i] else (7 if ibo[i] else 0)) + (10 if (sch[i] or sbo[i]) else 0) + (5 if e9[i] > e20[i] else 0) + (10 if lb[i] else 0)
            R[i, 0] = sc; R[i, 1] = ich[i] or ibo[i] or sch[i] or sbo[i]; R[i, 2] = mfzRecent; R[i, 3] = (i - lastRel) <= 8; R[i, 4] = mom[k]
    return R


@njit(cache=False)
def pack1h(o, h, l, c, starts, ends):
    n = len(c); R = np.full(n, np.nan); e9 = np.zeros(n); ich = np.zeros(n, np.bool_); ibo = np.zeros(n, np.bool_); lb = np.zeros(n, np.bool_)
    for s, e in zip(starts, ends):
        _ema(c, 9, s, e, e9); _structure(h, l, c, s, e, 5, 16, ich, ibo); _localbreak(h, c, s, e, 6, 12, lb)
        for i in range(s + 1, e):
            R[i] = (10 if ich[i] else (7 if ibo[i] else 0)) + (5 if e9[i] > e9[i - 1] else 0) + (10 if lb[i] else 0)
    return R


@njit(cache=False)
def daily(c, s4, struct4, mfzr4, mfz4, s1, starts, ends):
    """daily context + total score + cycle machine. Returns columns: reset, arm, tce, tcbr, mfz_marker, mfr_marker, total."""
    n = len(c); R = np.zeros((n, 7)); e9 = np.zeros(n); e20 = np.zeros(n); e50 = np.zeros(n); e200 = np.zeros(n)
    for s, e in zip(starts, ends):
        _ema(c, 9, s, e, e9); _ema(c, 20, s, e, e20); _ema(c, 50, s, e, e50); _ema(c, 200, s, e, e200)
        pend = True; active = False; tceP = False; tcbrP = False; cstart = -1; tceBar = -1; lastEnd = -10**9
        prevReset = False; prevTot = np.nan; prevM = False; prevR = False
        for i in range(s, e):
            if i - s < 200 or not (s4[i] == s4[i] and s1[i] == s1[i]):
                prevTot = np.nan; continue
            cl = (max(e9[i], e20[i], e50[i]) - min(e9[i], e20[i], e50[i])) / c[i] * 100
            d20 = abs(c[i] - e20[i]) / e20[i] * 100; d50 = abs(c[i] - e50[i]) / e50[i] * 100
            comp = cl <= 6.0; near = d20 <= 6.0 or d50 <= 10.0; lb = e50[i] > e200[i]; a200 = c[i] > e200[i]; r9 = e9[i] > e9[i - 1]
            rr = lb and a200 and (c[i] < e20[i] or d50 <= 6.0 or comp); rev = rr and not prevReset; prevReset = rr
            armedRaw = lb and a200 and (comp or near) and r9
            ds = (10 if (lb and a200) else 0) + (10 if (comp or near) else 0) + (10 if r9 else 0) + (10 if c[i] > e20[i] else 0)
            tot = ds + s4[i] + s1[i]; rising = prevTot == prevTot and tot > prevTot; prevTot = tot
            if rev: pend = True
            cool = (i - lastEnd) > 10
            arm = pend and armedRaw and (not active) and cool
            if arm:
                active = True; pend = False; tceP = False; tcbrP = False; cstart = i; tceBar = -1
            expired = active and (i - cstart) > 35; invalid = active and c[i] < e200[i]
            tce = active and (not tceP) and tot >= 60 and rising
            if tce: tceP = True; tceBar = i
            tcbr = active and (not tcbrP) and tceP and tceBar >= 0 and i > tceBar and tot >= 75 and struct4[i] > 0
            if tcbr:
                tcbrP = True; active = False; lastEnd = i
            if expired or invalid:
                active = False; lastEnd = i
            mm = mfz4[i] > 0; mr = mfzr4[i] > 0
            R[i, 0] = rev; R[i, 1] = arm; R[i, 2] = tce; R[i, 3] = tcbr; R[i, 4] = mm and not prevM; R[i, 5] = mr and not prevR; R[i, 6] = tot
            prevM = mm; prevR = mr
    return R
