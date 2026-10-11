"""🔄 TURN% — chance that a daily bar is a turn point (3-bar Williams pivot, high OR low). TURN_PCT_V1.

Validated (spec 53d1d860, 2026-10-11): fitted on 2021-08..2023-12, scored on 2024-01..2026-09.
- It beat a location-only model in Brier in every year (2024 / 2025 / 2026) and in $21-89.
- Calibration error was ≤ 1.2 pp in every decile.
- The top decile turned 47 % against a 20 % base.
Shipped table: the same cells refitted on 2021-08..2026-09 (data/turn_pct_model.json).

Read it honestly:
- Most of the number is LOCATION. A bar that prints a new 10-day low or high has already met the
  backward half of the pivot definition, so the location base alone runs 9 % → 97 %.
- The 15m state (colour zone, O level, C vs the ticker's own norm, C vs yesterday) moves that base
  by roughly ×0.7…×1.5. That multiplier is reported separately (`turn_x`).
- It is a TURN chance, never a direction. Every price test of the 15m colours was NULL.
- It is known at the bar's close, once the 15m day is complete.

ONE implementation for every surface: Superchart (/api/bar_signals), Ultra (vol15_latest), the nightly
store data/turn_pct.parquet (search + history), and the CSVs.
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

_MODEL: list = [None]


def model() -> dict:
    if _MODEL[0] is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "turn_pct_model.json")) as f:
            _MODEL[0] = json.load(f)
    return _MODEL[0]


def _r1(x):
    return np.round(np.asarray(x, float), 1)


def state_codes(o, c, m, crel, cprev) -> np.ndarray:
    """zone|O|Crel|Cchg exactly as the study built it. o/c/m/cprev are the raw 15m ratios (rounded
    here to 0.1, as displayed); crel = raw close_x ÷ median of the previous 60 sessions (NaN = no norm)."""
    o, c, m, cp = _r1(o), _r1(c), _r1(m), _r1(cprev)
    crel = np.asarray(crel, float)
    dl = np.round(m - c, 1); do = np.round(o - m, 1)
    light = np.where(np.isfinite(crel), crel < 0.8, c < 4)
    blue = (o >= 4.5) & (m >= 3) & light
    in_d = np.abs(dl) <= 0.3; in_do = np.abs(do) <= 0.3
    zone = np.select([blue, in_d & in_do, in_d], ["B", "O", "F"], "N")
    ob = np.select([o < 1.5, o < 3.5], ["o0", "o1"], "o2")
    cb = np.select([~np.isfinite(crel), crel < 0.8, crel <= 1.3], ["cNA", "c0", "c1"], "c2")
    chg = np.select([~np.isfinite(cp), c < cp], ["gNA", "gD"], "gU")
    out = np.char.add(np.char.add(np.char.add(np.char.add(np.char.add(np.char.add(zone, "|"), ob), "|"), cb), "|"), chg)
    return np.where(np.isfinite(o) & np.isfinite(c) & np.isfinite(m), out, "")


def location_codes(high, low, close) -> np.ndarray:
    """st = pos20 quintile × new-10-day-low today × new-10-day-high today (past-only). -1 = warm-up."""
    h = pd.Series(np.asarray(high, float)); l = pd.Series(np.asarray(low, float)); cl = pd.Series(np.asarray(close, float))
    hi20 = h.rolling(20, min_periods=20).max(); lo20 = l.rolling(20, min_periods=20).min()
    pos = ((cl - lo20) / (hi20 - lo20)).to_numpy()
    nl = (l <= l.rolling(10, min_periods=10).min()).to_numpy()
    nh = (h >= h.rolling(10, min_periods=10).max()).to_numpy()
    pq = np.digitize(pos, model()["pos20_edges"], right=False)
    st = pq * 4 + nl.astype(int) * 2 + nh.astype(int)
    return np.where(np.isfinite(pos), st, -1)


def turn_pct(st: np.ndarray, state: np.ndarray):
    """→ (pct 0-100 or NaN, location base pct, 15m multiplier)."""
    M = model(); loc, cells = M["loc"], M["cells"]
    pct = np.full(len(st), np.nan); base = np.full(len(st), np.nan)
    for i, (s, z) in enumerate(zip(st, state)):
        if s < 0 or not z:
            continue
        b = loc.get(str(int(s)))
        if b is None:
            continue
        p = cells.get(f"{int(s)}#{z}", b)
        pct[i] = p * 100; base[i] = b * 100
    mult = np.where(base > 0, pct / base, np.nan)
    return np.round(pct, 0), np.round(base, 0), np.round(mult, 2)
