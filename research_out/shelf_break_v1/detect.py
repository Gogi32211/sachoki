"""SHELF_BREAK_V1 detector — a horizontal ceiling attacked many times with heavy volume (AXTI 2024-08..2025-08, $2.45-2.55,
29 rejections, then +5,600 %), and three entries on it. Causal: everything at bar t uses bars ≤ t; the trade enters next open.

CEILING at bar t (window = the W bars before t; tol = TOL × ATR in price, ATR from bar t-1):
  touches  = bars i in the window with |high_i − high_t| ≤ tol            (the level is where bar t's high is)
  above    = closes > high_t + tol in the last ABOVE_WIN bars since the first touch                   (≤ MAX_ABOVE allowed — a ceiling, not a mid-range;
             closes above before the first touch are the way down into the range — AXTI fell from $3.5 in 2024-07)
  span     = last touch − first touch (bars)                                (months, not one week)
  hv       = touches whose volume ≥ HV_X × avg_vol_20d                       (the "big volumes at one price")
  fresh    = the 3 bars before t all had high < high_t − tol                 (a new approach, not a bar hovering at the level)
  qualifies: touches ≥ MIN_TOUCH, span ≥ MIN_SPAN, above ≤ MAX_ABOVE, hv ≥ MIN_HV
EVENTS
  (a) ATTACK   bar t is a fresh approach to a qualifying ceiling and closes at/below its top (high_t + tol) — enter BEFORE a break
  (b) BREAK    first close above the top of a ceiling that qualified at an attack in the last BRK_WIN bars, every close since ≤ top
  (c) RETEST   within RET_WIN bars after (b): first bar whose low comes back to ≤ top + 0.25 ATR and closes ≥ the level's bottom
Controls built by the same code with the volume gate inverted (hv < MIN_HV): a0 / b0 / c0.
Also returned for description: touches, span, hv, shelf = share of the volume since the first touch traded by bars whose typical
price lies within 2 ATR below the top."""
import numpy as np
from numba import njit

W, TOL, MIN_TOUCH, MIN_SPAN, MAX_ABOVE, HV_X, MIN_HV = 250, 0.5, 5, 60, 1, 2.0, 2
BRK_WIN, RET_WIN = 120, 20
ABOVE_WIN = 120               # the ceiling must have held for the last 120 bars (AXTI poked above for one week in 2024-08)


@njit(cache=True)
def detect(h, l, c, v, avgv, atrp, out_a, out_b, out_c, out_a0, out_b0, out_c0, f_touch, f_span, f_hv, f_shelf):
    n = len(c)
    lv_top = np.nan; lv_bot = np.nan; lv_t = -1; lv_hv = 0; broke = -1; br_top = np.nan; br_bot = np.nan; br_hv = 0; ret_done = True
    for t in range(W + 3, n):
        a = atrp[t - 1] * c[t - 1]
        if not (a > 0):
            continue
        tol = TOL * a
        # (c) retest of a recent break
        if broke >= 0 and not ret_done:
            if t - broke > RET_WIN:
                ret_done = True
            elif l[t] <= br_top + 0.25 * a and c[t] >= br_bot:
                if br_hv >= MIN_HV:
                    out_c[t] = True
                else:
                    out_c0[t] = True
                ret_done = True
        # (b) break of the live ceiling
        if lv_t >= 0:
            if t - lv_t > BRK_WIN:
                lv_t = -1
            elif c[t] > lv_top:
                if lv_hv >= MIN_HV:
                    out_b[t] = True
                else:
                    out_b0[t] = True
                broke = t; br_top = lv_top; br_bot = lv_bot; br_hv = lv_hv; ret_done = False; lv_t = -1
                continue
        # (a) a fresh attack on a ceiling
        if not (h[t - 1] < h[t] - tol and h[t - 2] < h[t] - tol and h[t - 3] < h[t] - tol):
            continue
        touches = 0; above = 0; first = -1; last = -1; hv = 0; shelf_v = 0.0; tot_v = 0.0
        for i in range(t - W, t):                    # the ceiling starts at its first touch: closes above BEFORE it are the
            if first < 0 and abs(h[i] - h[t]) <= tol:  # way down into the range, not a broken ceiling
                first = i
        if first < 0:
            continue
        for i in range(first, t):
            tot_v += v[i]
            tp = (h[i] + l[i] + c[i]) / 3.0
            if tp <= h[t] + tol and tp >= h[t] + tol - 2.0 * a:
                shelf_v += v[i]
            if c[i] > h[t] + tol and i >= t - ABOVE_WIN:
                above += 1
            if abs(h[i] - h[t]) <= tol:
                touches += 1
                last = i
                if avgv[i] > 0 and v[i] >= HV_X * avgv[i]:
                    hv += 1
        if touches >= MIN_TOUCH and above <= MAX_ABOVE and last - first >= MIN_SPAN and c[t] <= h[t] + tol:
            f_touch[t] = touches; f_span[t] = last - first; f_hv[t] = hv; f_shelf[t] = shelf_v / tot_v if tot_v > 0 else np.nan
            if hv >= MIN_HV:
                out_a[t] = True
            else:
                out_a0[t] = True
            if lv_t < 0 or hv >= lv_hv:              # the live ceiling = the latest qualifying one (keeps the stronger)
                lv_top = h[t] + tol; lv_bot = h[t] - tol; lv_t = t; lv_hv = hv


def run(h, l, c, v, avgv, atrp):
    n = len(c); B = lambda: np.zeros(n, np.bool_); F = lambda: np.full(n, np.nan)
    o = dict(a=B(), b=B(), c=B(), a0=B(), b0=B(), c0=B(), touch=F(), span=F(), hv=F(), shelf=F())
    detect(*(np.asarray(x, float) for x in (h, l, c, v, avgv, atrp)), o["a"], o["b"], o["c"], o["a0"], o["b0"], o["c0"],
           o["touch"], o["span"], o["hv"], o["shelf"])
    return o
