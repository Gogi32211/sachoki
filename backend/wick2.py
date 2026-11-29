"""🕯 W2 — two bars with OPPOSITE dominant wicks (2026-11-04, user: five screenshots, "the main idea is the wick first up then
down, or the reverse"). The WICK row's WP↑ / WP↓ (wick_engine.compute_wick, Pine 3112_2C) is the strict version: each wick
≥ 40 % of its bar's range and each body ≤ 55 % — it misses a bar 1 with a big body and a clear but shorter wick (screenshot 4).

Relative rule here: a bar's wick is DOMINANT on one side when it is ≥ 1.5 × the opposite wick, ≥ 20 % of the bar's range and
≥ 0.15 × ATR14. Pair: bar 1 upper-dominant then bar 2 lower-dominant = '↑↓' (rejected above, then rejected below — the
WP↑ reading), bar 1 lower then bar 2 upper = '↓↑' (WP↓). Descriptors: wk2_pos = where bar 2's body sits vs bar 1's body
('▲' wholly above, '▼' wholly below, '=' overlapping; edge contact within 0.1 ATR counts as beyond), wk2_col = colours
('+' up / '−' down, bar 1 then bar 2; white = up on the user's charts), wk2_w1 / wk2_w2 = the two dominant wicks in % of their
bar's range, wk2_strict = the strict WP rule fires too. Description only — not measured."""
from __future__ import annotations

import numpy as np

DOM = 1.5        # dominant wick ≥ 1.5 × the opposite wick
FRAC = 0.20      # … and ≥ 20 % of the bar's range
MIN_ATR = 0.15   # … and ≥ 0.15 × ATR14
EDGE = 0.1       # × ATR: body edge contact counts as beyond


def _atr(h, l, c, n=14):
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)])
    out = np.empty_like(tr); a = 1.0 / n; out[0] = tr[0]
    for i in range(1, len(tr)):
        out[i] = out[i - 1] + a * (tr[i] - out[i - 1])
    return out


def compute(o, h, l, c) -> list[dict | None]:
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    n = len(c); out: list[dict | None] = [None] * n
    if n < 2:
        return out
    atr = _atr(h, l, c)
    top, bot = np.maximum(o, c), np.minimum(o, c)
    U, D, R = h - top, bot - l, h - l
    for i in range(1, n):
        a = atr[i - 1]; j = i - 1
        if not (a > 0) or not (R[i] > 0 and R[j] > 0) or not np.isfinite([o[i], h[i], l[i], c[i], o[j], h[j], l[j], c[j]]).all():
            continue
        dom = lambda w, x, r: w >= DOM * x and w >= FRAC * r and w >= MIN_ATR * a
        if dom(U[j], D[j], R[j]) and dom(D[i], U[i], R[i]):
            tag, w1, w2 = "↑↓", U[j] / R[j], D[i] / R[i]
            strict = U[j] / R[j] >= 0.4 and D[i] / R[i] >= 0.4
        elif dom(D[j], U[j], R[j]) and dom(U[i], D[i], R[i]):
            tag, w1, w2 = "↓↑", D[j] / R[j], U[i] / R[i]
            strict = D[j] / R[j] >= 0.4 and U[i] / R[i] >= 0.4
        else:
            continue
        strict = bool(strict and (top[j] - bot[j]) / R[j] <= 0.55 and (top[i] - bot[i]) / R[i] <= 0.55
                      and max(h[i], h[j]) - min(l[i], l[j]) >= 0.1 * a)
        e = EDGE * a
        pos = "▲" if bot[i] >= top[j] - e and top[i] > top[j] else "▼" if top[i] <= bot[j] + e and bot[i] < bot[j] else "="
        col = ("+" if c[j] >= o[j] else "−") + ("+" if c[i] >= o[i] else "−")
        out[i] = {"wk2": tag, "wk2_pos": pos, "wk2_col": col, "wk2_w1": int(round(100 * w1)), "wk2_w2": int(round(100 * w2)),
                  "wk2_strict": strict}
    return out


# ⤒R (2026-11-29, user DAC/ADSK screenshots: "pirveli bari fitili gasrolili zemot, rejectioni … shemdegi kargi dadebiti bari"):
# bar 1 = upper-wick rejection, bar 2 = full-bodied green bar closing above bar 1's high. Stamped on bar 2. Thresholds loosened
# after ADSK 2026-06-25/26 (user "06.26 ic unda moxvedriliyo"): bar-1 range 0.8 → 0.5 ATR, bar-2 body 0.7 → 0.4 ATR.
# Display only: the sealed UPWICK_RECLAIM_V1 (0.8 / 0.7 version, seal ea01c552d6a6362f) was 0/2 STOP — −0.32 vs the L500 market.
UWR_WICK, UWR_BODY1, UWR_RNG1, UWR_BODY2, UWR_BODY2_ATR = 0.50, 0.35, 0.5, 0.60, 0.4


def compute_uwr(o, h, l, c) -> list[dict | None]:
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    n = len(c); out: list[dict | None] = [None] * n
    if n < 2:
        return out
    atr = _atr(h, l, c); R = h - l; body = np.abs(c - o); top = np.maximum(o, c)
    for i in range(1, n):
        j = i - 1
        if not (R[i] > 0 and R[j] > 0 and atr[i] > 0 and atr[j] > 0) or not np.isfinite([o[i], h[i], l[i], c[i], o[j], h[j], l[j], c[j]]).all():
            continue
        w1 = (h[j] - top[j]) / R[j]
        if w1 >= UWR_WICK and body[j] / R[j] <= UWR_BODY1 and R[j] >= UWR_RNG1 * atr[j] \
                and c[i] > o[i] and body[i] / R[i] >= UWR_BODY2 and body[i] >= UWR_BODY2_ATR * atr[i] and c[i] > h[j]:
            out[i] = {"uwr": True, "uwr_w1": int(round(100 * w1)), "uwr_b1": int(round(100 * body[j] / R[j])),
                      "uwr_b2": int(round(100 * body[i] / R[i])), "uwr_hi1": round(float(h[j]), 4)}
    return out


def attach_bars(result: list, ticker: str | None = None) -> None:
    if len(result) < 2:
        return
    g = lambda k: [float(b.get(k) or np.nan) for b in result]
    o, h, l, c = g("open"), g("high"), g("low"), g("close")
    for b, d in zip(result, compute(o, h, l, c)):
        if d:
            b.update(d)
    for b, d in zip(result, compute_uwr(o, h, l, c)):
        if d:
            b.update(d)
