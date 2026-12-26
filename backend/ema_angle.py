"""EMA° row (2026-12-26, user "ki, daamate gradusebis xazi Superchartis cxrilshi"): the slope of EMA20 / 50 / 200 in degrees on every bar and the bar where it changes sign.

angle = atan( (EMA[t] − EMA[t−10]) / (10 · ATR14[t]) )  → a line that gains 1 ATR per bar stands at 45°. Causal, any timeframe (per bar of that timeframe).
turn  = first bar with the other sign (− → +: ⤴, + → −: ⤵); `prev` = how many bars it stood on the other side before.
Display only. Measured 2026-12-26 on 86,589 up-turns of EMA200, 2004-26: after ≥ 120 falling days −1.24 % vs the same day's market, 2 of 23 years positive; not a buy signal."""
import numpy as np
import pandas as pd

SPANS, K = (20, 50, 200), 10


def angles(h, l, c) -> dict:
    """{span: (angle, turn, prev)}; the first `span` bars of the loaded history stay empty (the EMA still carries its seed)"""
    h, l, c = (pd.Series(np.asarray(x, float)) for x in (h, l, c))
    pc = c.shift(1)
    atr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1).ewm(alpha=1 / 14, adjust=False).mean()
    out = {}
    for s in SPANS:
        e = c.ewm(span=s, adjust=False).mean()
        with np.errstate(all="ignore"):
            a = np.degrees(np.arctan((e - e.shift(K)) / (K * atr))).to_numpy().copy()
        a[:s] = np.nan
        side = np.where(np.isfinite(a), np.where(a > 0, 1, -1), 0)
        turn, prev, run = np.zeros(len(a), int), np.zeros(len(a), int), 0
        for i in range(1, len(a)):
            if side[i] and side[i] == side[i - 1]:
                run += 1
            else:
                if side[i] * side[i - 1] < 0:
                    turn[i], prev[i] = side[i], run
                run = 1
        out[s] = (a, turn, prev)
    return out


def attach_bars(result: list, df: pd.DataFrame) -> None:
    """b["ema_ang"] = [a20, a50, a200], b["ema_turn"] = {"200": [side, bars before]}; df = ALL loaded bars, so the zoom changes nothing"""
    k = len(df) - len(result)
    if not result or k < 0:
        return
    c = df["close"].to_numpy(float)
    A = angles(df["high"], df["low"], c)
    for i, b in enumerate(result):
        j = k + i
        if b.get("close") is None or abs(float(b["close"]) - c[j]) > max(1e-3 * abs(c[j]), .006):        # another bar → leave it empty
            continue
        v = [round(float(A[s][0][j]), 1) + 0.0 if np.isfinite(A[s][0][j]) else None for s in SPANS]
        if any(x is not None for x in v):
            b["ema_ang"] = v
        t = {str(s): [int(A[s][1][j]), int(A[s][2][j])] for s in SPANS if A[s][1][j]}
        if t:
            b["ema_turn"] = t
