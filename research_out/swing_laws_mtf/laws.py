"""SWING_LAWS_MTF — the statistical laws of swing structure, identical code on every timeframe (1W · 1D · 4H · 1H · 15m).
User 2026-12-09 ("winaswarmetyveleba ki ar minda kanonzomiereba statistikuri … safuzvlianad gamoikvlie es yvelaferi aseve MTF zec!!!"
→ plan → "ki, daiwye"). DESCRIPTIVE: distributions, conditional frequencies, transition matrices, scale behaviour and their stability
(3 eras × price bands × ATR quintiles); no forecast, no edge claim.

Input of `run_tf`: contiguous per-series arrays o, h, l, c, v (float), day index / year per bar, a per-bar 'liquid' flag (the event filter),
series starts / ends. Pivots = the app's 3-3 rule (equal values count; a bar that is both the window high and low with an earlier pivot
low counts as a low only), known on pivot + 3. ATR = Wilder 14 of the timeframe; EMA50 of the timeframe. Horizons are in BARS of the
timeframe (scale test): hold horizon 120 bars, extension look-ahead 40 bars.
"""
from __future__ import annotations

import numpy as np
from numba import njit

HH, LH, EQH, HL, LL, EQL = 1, 2, 3, 4, 5, 6
NAMES = {HH: "HH", LH: "LH", EQH: "EQH", HL: "HL", LL: "LL", EQL: "EQL"}
HOLD = 120
EXT_LOOK = 40


@njit(cache=False)
def atr_ema(h, l, c, starts, ends):
    n = len(c); atr = np.full(n, np.nan); ema = np.full(n, np.nan)
    a50 = 2.0 / 51.0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        if e - s < 15:
            continue
        acc = 0.0
        for j in range(s, s + 14):
            pc = c[j - 1] if j > s else c[j]
            acc += max(h[j] - l[j], abs(h[j] - pc), abs(l[j] - pc))
        atr[s + 13] = acc / 14.0
        for j in range(s + 14, e):
            tr = max(h[j] - l[j], abs(h[j] - c[j - 1]), abs(l[j] - c[j - 1]))
            atr[j] = (atr[j - 1] * 13.0 + tr) / 14.0
        m = c[s]
        for j in range(s, e):
            m = c[j] if j == s else a50 * c[j] + (1 - a50) * m
            if j - s >= 50:
                ema[j] = m
    return atr, ema


@njit(cache=False)
def pivots(h, l, starts, ends):
    """all pivots in confirmation order: series, pivot bar, side (+1 high / −1 low), type, price, run (LL run for lows, HH run for highs,
    HL number since the last LL for HL, LH number since the last HH for LH; −1 unknown)."""
    cap = len(h) + 10        # ≤ 1 pivot per bar (+ the first both-pivot bar); was n // 3 → overflow on flat (merger-pinned) series, 2026-12-10
    S = np.empty(cap, np.int64); P = np.empty(cap, np.int64); SD = np.empty(cap, np.int8); T = np.empty(cap, np.int8)
    PR = np.empty(cap, np.float64); RN = np.empty(cap, np.int32); k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; pl = -1.0; lrun = -1; hrun = -1; hln = -1; lhn = -1
        for cb in range(s + 6, e):
            i = cb - 3
            mx = h[i - 3]; mn = l[i - 3]
            for j in range(i - 2, i + 4):
                if h[j] > mx:
                    mx = h[j]
                if l[j] < mn:
                    mn = l[j]
            isl = l[i] == mn; ish = h[i] == mx
            if ish and isl and pl > 0:
                ph = h[i]
            elif ish:
                p = h[i]
                if ph > 0:
                    if p > ph:
                        t = HH
                        if hrun >= 0:
                            hrun += 1
                        lhn = 0; rn = hrun
                    elif p < ph:
                        t = LH; hrun = 0
                        if lhn >= 0:
                            lhn += 1
                        rn = lhn
                    else:
                        t = EQH; rn = -1
                    S[k] = si; P[k] = i; SD[k] = 1; T[k] = t; PR[k] = p; RN[k] = rn; k += 1
                ph = p
            if isl:
                p = l[i]
                if pl > 0:
                    if p > pl:
                        t = HL; lrun = 0
                        if hln >= 0:
                            hln += 1
                        rn = hln
                    elif p < pl:
                        t = LL
                        if lrun >= 0:
                            lrun += 1
                        hln = 0; rn = lrun
                    else:
                        t = EQL; rn = -1
                    S[k] = si; P[k] = i; SD[k] = -1; T[k] = t; PR[k] = p; RN[k] = rn; k += 1
                pl = p
    return S[:k], P[:k], SD[:k], T[:k], PR[:k], RN[:k]


@njit(cache=False)
def zigzag(S, P, SD, PR):
    """alternating extremes from the pivot list (per series, by pivot bar): consecutive same-side pivots keep the more extreme one."""
    n = len(S); order = np.argsort(S * 10 ** 9 + P)
    ZS = np.empty(n, np.int64); ZP = np.empty(n, np.int64); ZD = np.empty(n, np.int8); ZR = np.empty(n, np.float64); k = 0
    for oi in range(n):
        x = order[oi]
        if k > 0 and ZS[k - 1] == S[x] and ZD[k - 1] == SD[x]:
            if (SD[x] == 1 and PR[x] > ZR[k - 1]) or (SD[x] == -1 and PR[x] < ZR[k - 1]):
                ZP[k - 1] = P[x]; ZR[k - 1] = PR[x]
            continue
        if k > 0 and ZS[k - 1] == S[x] and ZP[k - 1] == P[x]:
            continue
        ZS[k] = S[x]; ZP[k] = P[x]; ZD[k] = SD[x]; ZR[k] = PR[x]; k += 1
    return ZS[:k], ZP[:k], ZD[:k], ZR[:k]


@njit(cache=False)
def legs(o, h, l, c, v, atr, ends_of, ZS, ZP, ZD, ZR):
    """for each zigzag triple A → B → C (A, C the same side): leg 1 = A → B, leg 2 = B → C. Up triples (A low) and down triples.
    Columns: 0 dir (+1 up triple) · 1 A bar · 2 B bar · 3 C bar · 4 leg-1 size / ATR(A) · 5 leg-1 bars · 6 leg-2 retracement (|B − C| / |B − A|)
    · 7 leg-2 bars · 8 bars from B until 50 % retraced (99 = not within leg 2) · 9 leg-1 mean volume / 20 bars before A · 10 B-bar volume /
    its prior 20 · 11 B-bar wick share against the leg (upper wick for up) · 12 leg-1 shape: quadratic curvature of log close / total
    · 13 A holds 120 bars after C is confirmed (1 / 0, −1 censored) · 14 C's own extreme holds 120 bars after its confirmation."""
    n = len(ZS); out = np.full((n, 15), np.nan); k = 0
    for x in range(n - 2):
        if ZS[x] != ZS[x + 2]:
            continue
        a = ZP[x]; b = ZP[x + 1]; cc = ZP[x + 2]; d = ZD[x]
        if not (atr[a] > 0) or a < 20 or b - a < 1 or cc - b < 1:
            continue
        A = ZR[x]; B = ZR[x + 1]; C = ZR[x + 2]
        sz = abs(B - A)
        if sz <= 0:
            continue
        out[k, 0] = -d; out[k, 1] = a; out[k, 2] = b; out[k, 3] = cc
        out[k, 4] = sz / atr[a]; out[k, 5] = b - a; out[k, 6] = abs(B - C) / sz; out[k, 7] = cc - b
        lvl = B - 0.5 * (B - A); t50 = 99
        for j in range(b + 1, cc + 1):
            if (d == -1 and l[j] <= lvl) or (d == 1 and h[j] >= lvl):
                t50 = j - b; break
        out[k, 8] = t50
        pv = 0.0
        for j in range(a - 20, a):
            pv += v[j]
        lv = 0.0
        for j in range(a + 1, b + 1):
            lv += v[j]
        out[k, 9] = (lv / (b - a)) / (pv / 20.0) if pv > 0 else np.nan
        pb = 0.0
        for j in range(max(b - 20, 0), b):
            pb += v[j]
        out[k, 10] = v[b] / (pb / 20.0) if pb > 0 else np.nan
        rng = h[b] - l[b]
        if rng > 0:
            out[k, 11] = (h[b] - max(o[b], c[b])) / rng if d == -1 else (min(o[b], c[b]) - l[b]) / rng
        L = b - a
        if L >= 4 and c[a] > 0 and c[b] > 0 and np.log(c[b]) != np.log(c[a]):
            m = L + 1
            sx = 0.0; sx2 = 0.0; sx3 = 0.0; sx4 = 0.0; sy = 0.0; sxy = 0.0; sx2y = 0.0
            for j in range(m):
                xx = j / L; yy = np.log(c[a + j])
                sx += xx; sx2 += xx * xx; sx3 += xx ** 3; sx4 += xx ** 4; sy += yy; sxy += xx * yy; sx2y += xx * xx * yy
            M = np.empty((3, 3)); bv = np.empty(3)
            M[0, 0] = float(m); M[0, 1] = sx; M[0, 2] = sx2; M[1, 0] = sx; M[1, 1] = sx2; M[1, 2] = sx3; M[2, 0] = sx2; M[2, 1] = sx3; M[2, 2] = sx4
            bv[0] = sy; bv[1] = sxy; bv[2] = sx2y
            co = np.linalg.solve(M, bv)
            out[k, 12] = co[2] / (np.log(c[b]) - np.log(c[a]))
        e = cc + 3; end = e + 1 + HOLD
        if end > ends_of[a]:
            out[k, 13] = -1; out[k, 14] = -1
        else:
            brk = False
            for j in range(b + 1, end):
                if (d == -1 and l[j] < A) or (d == 1 and h[j] > A):
                    brk = True; break
            out[k, 13] = 0 if brk else 1
            brk2 = False
            for j in range(e + 1, end):
                if (d == -1 and l[j] < C) or (d == 1 and h[j] > C):
                    brk2 = True; break
            out[k, 14] = 0 if brk2 else 1
        k += 1
    return out[:k]


@njit(cache=False)
def extension(o, h, l, c, v, atr, ema, ok, starts, ends, X):
    """first bar with high ≥ X ATR over EMA50 (40-bar cool-down, ok bar): 0 bar · 1 give-back = (10-bar peak − next-40-bar low) / (peak −
    EMA50 at the start) · 2 back to EMA50 within 40 bars after the peak · 3 blow-off on the peak bar (volume ≥ 2.5× prior 20 and upper wick
    ≥ 40 % or close ≥ 1.5 ATR under the high)."""
    cap = len(h) // 40 + 100; out = np.full((cap, 4), np.nan); k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]; last = -10 ** 9
        for i in range(s + 60, e - EXT_LOOK - 11):
            if i - last < 40 or not ok[i] or not (atr[i] > 0) or ema[i] != ema[i]:
                continue
            if (h[i] - ema[i]) / atr[i] >= X:
                pk = i
                for j in range(i, i + 10):
                    if h[j] > h[pk]:
                        pk = j
                lo = l[pk + 1]; back = False
                for j in range(pk + 1, pk + 1 + EXT_LOOK):
                    if l[j] < lo:
                        lo = l[j]
                    if ema[j] == ema[j] and l[j] <= ema[j]:
                        back = True
                span = h[pk] - ema[i]
                pv = 0.0
                for j in range(pk - 20, pk):
                    pv += v[j]
                rng = h[pk] - l[pk]
                wick = (h[pk] - max(o[pk], c[pk])) / rng if rng > 0 else 0.0
                blow = pv > 0 and v[pk] / (pv / 20.0) >= 2.5 and (wick >= 0.4 or (h[pk] - c[pk]) / atr[pk] >= 1.5)
                out[k, 0] = i; out[k, 1] = (h[pk] - lo) / span if span > 0 else np.nan; out[k, 2] = 1.0 if back else 0.0
                out[k, 3] = 1.0 if blow else 0.0
                k += 1; last = i
                if k >= cap:
                    return out[:k]
    return out[:k]


@njit(cache=False)
def prestate(S, P, SD, T, n_series_bars_start, a_bars, a_series):
    """for each leg start bar a (series s): the last 3 low types and last 3 high types CONFIRMED before a (pivot + 3 ≤ a), encoded
    as base-7 digits (0 = none) → (lows code, highs code)."""
    m = len(a_bars); lo = np.zeros(m, np.int64); hi = np.zeros(m, np.int64)
    # S, P sorted by (series, confirmation bar = P + 3)
    ptr = 0; n = len(S)
    order = np.argsort(a_series * 10 ** 9 + a_bars)
    l3 = np.zeros(3, np.int64); h3 = np.zeros(3, np.int64); cur = -1
    for oi in range(m):
        x = order[oi]; s = a_series[x]; a = a_bars[x]
        if s != cur:
            while ptr < n and S[ptr] < s:
                ptr += 1
            l3[:] = 0; h3[:] = 0; cur = s
        while ptr < n and S[ptr] == s and P[ptr] + 3 <= a:
            if SD[ptr] == -1:
                l3[0] = l3[1]; l3[1] = l3[2]; l3[2] = T[ptr]
            else:
                h3[0] = h3[1]; h3[1] = h3[2]; h3[2] = T[ptr]
            ptr += 1
        lo[x] = l3[0] * 49 + l3[1] * 7 + l3[2]; hi[x] = h3[0] * 49 + h3[1] * 7 + h3[2]
    return lo, hi


def decode3(code):
    out = []
    for div in (49, 7, 1):
        dgt = (code // div) % 7
        if dgt:
            out.append(NAMES.get(int(dgt), "?"))
    return "→".join(out) if out else "—"
