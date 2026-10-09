"""U1–U9 / DN1–DN9 — EMA-cross codes graded by the EMA stack (2026-10-09, user design).

Additive to the old P/D family (sig_p2…sig_d89 stay untouched). One function, used by the live
Superchart endpoint, the DB backfill and the nightly step, so every surface shows the same code.

A bar's BODY crosses an EMA when open and close sit on opposite sides of it.

  depth  (the longest EMA crossed)          0 short  = EMA9 AND EMA20, but not 50/89/200
                                            1 mid    = EMA50, but not 89/200
                                            2 long   = EMA89 or EMA200
  U  (open < EMA < close, green)    context 0 trend down          EMA50 <= EMA89          → U1 U2 U3
                                            1 trend up, intact    EMA50 > EMA89, EMA20 > EMA50  → U4 U5 U6
                                            2 trend up, pullback  EMA50 > EMA89, EMA20 <= EMA50 → U7 U8 U9
  DN (open > EMA > close, red)      context 0 trend up            EMA50 > EMA89           → DN1 DN2 DN3
                                            1 trend down, intact  EMA50 <= EMA89, EMA20 < EMA50  → DN4 DN5 DN6
                                            2 trend down, bounce  EMA50 <= EMA89, EMA20 >= EMA50 → DN7 DN8 DN9

code = context*3 + depth + 1, so a higher number is the stronger context in that direction.
The display adds the number of the 5 EMAs the body crossed: U3/4 = U3 that crossed 4 EMAs (u_n / dn_n).
Measured 2022-26 (research only, PD_EMA_STACK_V1): U1-3 −0.5…−0.8, U4-6 +0.2…+0.9, U7-9 +1.0…+1.7;
DN1-3 +0.3…+0.8, DN4-6 −0.3…−1.0, DN7-9 −0.6…−1.3 (book60 excess vs same day × ATR).
Warm-up, by the bar's position in the ticker's own history (user 2026-10-09):
  < WARMUP_MIN (90)      → '' (EMA89 has not seen one period yet)
  90 … WARMUP (150)      → code with the EARLY flag (shown as U3/4~): EMA89 seed weight still ~4-13 %
  < EMA200_MIN (200)     → EMA200 crosses are ignored (depth and count use 9/20/50/89 only)
"""
from __future__ import annotations

import numpy as np
import pandas as pd

SPANS = (9, 20, 50, 89, 200)
WARMUP = 150        # full warm-up: no EARLY flag from here on
WARMUP_MIN = 90     # first bar that gets a code at all
EMA200_MIN = 200    # EMA200 crosses count only from here on


def ema_frame(close: pd.Series) -> dict:
    """{span: EMA series} — span EMA, adjust=False (same as every other engine in the app)."""
    return {s: close.ewm(span=s, adjust=False).mean() for s in SPANS}


def ub_codes(o, c, e: dict, pos=None, counts: bool = False):
    """Vectorised U/DN codes. o, c: arrays; e: {span: array}; pos: each bar's index in the ticker's
    own history (None = fully warmed up). Returns (u, dn) object arrays of 'U1'…'U9' / 'DN1'…'DN9' / ''.
    With counts=True also returns (u_n, dn_n, early): how many EMAs the body crossed (shown as U3/4,
    0 where the code is '') and the EARLY flag (1 = WARMUP_MIN <= pos < WARMUP, shown as U3/4~)."""
    o = np.asarray(o, float); c = np.asarray(c, float)
    P = np.full(len(o), 10 ** 9) if pos is None else np.asarray(pos)
    E = {s: np.asarray(e[s], float) for s in SPANS}
    up = {s: (o < E[s]) & (c > E[s]) for s in SPANS}
    dn = {s: (o > E[s]) & (c < E[s]) for s in SPANS}
    up[200] &= P >= EMA200_MIN
    dn[200] &= P >= EMA200_MIN

    def depth(x):
        long_ = x[89] | x[200]
        mid = x[50] & ~long_
        short = x[9] & x[20] & ~x[50] & ~long_
        d = np.full(len(o), -1)
        d[short] = 0; d[mid] = 1; d[long_] = 2
        return d

    trend_up = E[50] > E[89]
    ctx_u = np.where(~trend_up, 0, np.where(E[20] > E[50], 1, 2))
    ctx_d = np.where(trend_up, 0, np.where(E[20] < E[50], 1, 2))
    du, dd = depth(up), depth(dn)
    ok = (P >= WARMUP_MIN) & np.isfinite(o) & np.isfinite(c) & np.isfinite(E[89])
    u = np.where(ok & (du >= 0), np.char.add("U", (ctx_u * 3 + du + 1).astype(str)), "")
    d = np.where(ok & (dd >= 0), np.char.add("DN", (ctx_d * 3 + dd + 1).astype(str)), "")
    if not counts:
        return u.astype(object), d.astype(object)
    nu = np.where(u != "", sum(up[s].astype(int) for s in SPANS), 0)
    nd = np.where(d != "", sum(dn[s].astype(int) for s in SPANS), 0)
    early = (((u != "") | (d != "")) & (P < WARMUP)).astype(int)
    return u.astype(object), d.astype(object), nu.astype(int), nd.astype(int), early


def ub_for_frame(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """One ticker's OHLC frame (oldest→newest, cols open/close) → (u, dn), warm-up by row position."""
    e = ema_frame(df["close"].astype(float))
    return ub_codes(df["open"].to_numpy(float), df["close"].to_numpy(float),
                    {s: e[s].to_numpy() for s in SPANS}, np.arange(len(df)))
