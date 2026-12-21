"""📐 Price cone — calibrated 5..30-session range for any ticker (CONE_CAL_V1, seal 497a0b6e888e235e, user ✅ 2026-12-20).

Method C of the sealed study: sigma = sqrt(0.5 rv20² + 0.3 rv60² + 0.2 rv120²) of daily log returns; the quantiles of
z = ln(C[t+h]/C[t]) / (sigma √h) come from 20 years of history per vol bucket × state (drawdown from the 52-week high ×
above SMA200 × price band), falling back to the vol bucket alone when a cell had < 2,000 rows. Tables:
backend/cone_tables.json (research_out/cone_cal_v1/build_tables.py). Validated: h = 20 and 30 (80 % band covered 79.5-80 %
in 2013-21 and 2022-26). Other horizons are drawn from the same model but were not separately validated.
A range, not a direction: the state tilt added no sharpness (H3 NULL)."""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd
from fastapi import APIRouter, HTTPException

from vt_journal_api import _closes

router = APIRouter(prefix="/api/cone", tags=["cone"])
_TABLES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cone_tables.json")
_T: dict | None = None


def _tables() -> dict:
    global _T
    if _T is None:
        with open(_TABLES_PATH) as f:
            _T = json.load(f)
    return _T


def _future_sessions(last: str, n: int) -> list[str]:
    """next n weekdays after `last` (US holidays are not skipped — a few days of drift at most)."""
    d = pd.bdate_range(pd.Timestamp(last) + pd.Timedelta(days=1), periods=n)
    return [x.strftime("%Y-%m-%d") for x in d]


@router.get("/{ticker}")
def cone(ticker: str):
    T = _tables()
    s = _closes(ticker)
    s = s[s > 0].dropna()
    if len(s) < 131:
        raise HTTPException(404, f"{ticker}: need ≥ 131 daily closes, have {len(s)}")
    c = s.to_numpy(float)
    lr = np.diff(np.log(c))
    rv = {N: float(np.std(lr[-N:], ddof=1)) for N in (20, 60, 120)}
    w = T["sigma_w"]
    sig = float(np.sqrt(w[0] * rv[20] ** 2 + w[1] * rv[60] ** 2 + w[2] * rv[120] ** 2))
    if not sig > 0:
        raise HTTPException(422, "zero volatility")
    last = float(c[-1])
    vb = int(np.searchsorted(T["vb_cuts"], sig, side="right"))
    dd = last / float(c[-250:].max()) - 1
    ddb = 0 if dd > T["dd_cuts"][0] else 1 if dd > T["dd_cuts"][1] else 2
    trend = int(last > float(c[-200:].mean()))
    band = int(np.searchsorted(T["band_cuts"], last, side="right"))
    state = (ddb * 2 + trend) * 4 + band
    qs = T["quantiles"]
    hs = sorted(int(h) for h in T["h"])
    dates = _future_sessions(s.index[-1], max(hs))
    path, methods = [], {}
    for h in hs:
        t = T["h"][str(h)]
        cell = t["C"].get(f"{vb}_{state}")
        m, q = ("C", cell["q"]) if cell else ("B", t["B"][str(vb)]["q"])
        methods[h] = m
        px = [round(last * float(np.exp(sig * np.sqrt(h) * z)), 4) for z in q]
        path.append({"h": h, "date": dates[h - 1], "q": dict(zip([f"{int(round(x * 100)):02d}" for x in qs], px))})
    by_h = {p["h"]: p["q"] for p in path}
    summary = {h: {"p80": [by_h[h]["10"], by_h[h]["90"]], "p50": [by_h[h]["25"], by_h[h]["75"]], "median": by_h[h]["50"],
                   "p80_pct": [round((by_h[h]["10"] / last - 1) * 100, 1), round((by_h[h]["90"] / last - 1) * 100, 1)]}
               for h in (20, 30) if h in by_h}
    touch = _touch(T, sig, vb)
    return {"ticker": ticker.upper(), "as_of": s.index[-1], "close": last, "sigma_daily_pct": round(sig * 100, 2),
            "vol_bucket": vb, "state": {"dd52_pct": round(dd * 100, 1), "above_sma200": bool(trend), "price_band": band},
            "method": methods, "validated_h": T["validated_h"], "path": path, "summary": summary,
            "touch": touch, "tables_built": T.get("built"), "seal": T.get("seal")}


def _touch(T: dict, sig: float, vb: int) -> dict | None:
    """P(high touches +X % / low touches −X % within h sessions) — TOUCH_CAL_V1 (seal 725fb325367899b1) H1 PARTIAL:
    ECE ≤ 1.2 pp, vol buckets 0-3 within ~1 pp; bucket 4 (σ ≥ 4 %/day) off by up to ±5 pp, sign varies by era → `warn`."""
    tt = T.get("touch")
    if not tt:
        return None
    grid = np.linspace(0, 1, tt["grid_n"])
    out = {"warn": vb in tt["warn_vb"], "warn_pp": 5 if vb in tt["warn_vb"] else None, "seal": tt["seal"], "h": {}}
    for h, byvb in tt["h"].items():
        t = byvb[str(vb)]; s = sig * np.sqrt(int(h)); row = {}
        for X in (10, 20, 30):
            up = 1 - float(np.interp(np.log(1 + X / 100) / s, t["zmax"], grid))
            dn = float(np.interp(np.log(1 - X / 100) / s, t["zmin"], grid))
            row[str(X)] = {"up": round(up * 100, 1), "dn": round(dn * 100, 1)}
        out["h"][h] = row
    return out
