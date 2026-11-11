"""DU / PU / PUP / PUU / DUU / DUP — the P/D EMA-cross family with RSI and follow-through context.

Port of the user's Pine (260829_TZ_F_WLNBB_CMB_MR_CONSENSUS, "NEW SIGNAL CONDITIONS", 2026-10-14),
bar for bar, on confirmed daily bars. Nothing here is validated — it is the P/D context the user
asked to see next to the P/D codes; research comes after the display.

  anyP = raw_p66 | raw_p55 | crossEMA89 | raw_p3 | raw_p2 | raw_p50   (body crosses up:  open < EMA < close)
  anyD = raw_d66 | raw_d55 | dropEMA89  | raw_d3 | raw_d2 | raw_d50   (body crosses down: open > EMA > close)
  DU   anyD and RSI14 < 50                                  (arms / refreshes every sequence)
  PU   first anyP with RSI14 >= 50 after a DU
  PUP  first anyP after a DU is the anchor; a later close > that anchor close within 10 bars
  PUU  after a DU: open > EMA9 and close > EMA9 > EMA20 > EMA50 > EMA200
  DUU  after a DU: a later close < the DU close within 10 bars (open condition off, as in the Pine default)
  DUP  first anyD after a PU is the anchor; a later close < that anchor close within 10 bars
Each sequence keeps its own memory, exactly like the Pine `var` state; a PU clears the DU arm for PU,
a PUU clears its own arm, an anchor is consumed when it fires or expires. EMAs = ewm(span, adjust=False)
(Pine ta.ema); RSI = Wilder (Pine ta.rsi), the enricher's formula.
"""
from __future__ import annotations

import os
import time
import logging

import numpy as np
import pandas as pd
from numba import njit

log = logging.getLogger("uvicorn")
BULL = ("PU", "PUP", "PUU"); BEAR = ("DU", "DUU", "DUP")
MAX_BARS = 10
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _ema(c: np.ndarray, span: int) -> np.ndarray:
    return pd.Series(c).ewm(span=span, adjust=False).mean().to_numpy()


def wilder_rsi(c: np.ndarray, n: int = 14) -> np.ndarray:
    d = pd.Series(c).diff(); up = d.clip(lower=0); dn = (-d).clip(lower=0)
    ru = up.ewm(alpha=1.0 / n, adjust=False, min_periods=1).mean(); rd = dn.ewm(alpha=1.0 / n, adjust=False, min_periods=1).mean()
    return (100.0 - 100.0 / (1.0 + ru / rd.replace(0, 1e-10))).to_numpy()


@njit(cache=True)
def _run(anyP, anyD, rsi, o, c, stack_up, max_bars):
    n = len(c)
    du = np.zeros(n, np.bool_); pu = np.zeros(n, np.bool_); pup = np.zeros(n, np.bool_)
    puu = np.zeros(n, np.bool_); duu = np.zeros(n, np.bool_); dup = np.zeros(n, np.bool_)
    dupu_last_du = -1; pup_last_du = -1; pup_anchor = -1; pup_anchor_close = 0.0
    puu_last_du = -1; duu_anchor = -1; duu_anchor_close = 0.0
    dup_last_pu = -1; dup_anchor = -1; dup_anchor_close = 0.0
    for i in range(n):
        if not (rsi[i] == rsi[i]):           # RSI not yet defined
            continue
        du_i = anyD[i] and rsi[i] < 50.0
        pu_i = anyP[i] and rsi[i] >= 50.0 and dupu_last_du >= 0 and i > dupu_last_du
        if pu_i:
            dupu_last_du = -1
        # PUP: later close above the stored P* close
        if pup_anchor >= 0:
            age = i - pup_anchor
            if age > max_bars:
                pup_anchor = -1
            elif age > 0 and c[i] > pup_anchor_close:
                pup[i] = True; pup_anchor = -1
        if anyP[i] and pup_last_du >= 0 and i > pup_last_du:
            pup_anchor = i; pup_anchor_close = c[i]; pup_last_du = -1
        # PUU: open and close above an ordered EMA stack after DU
        puu_i = puu_last_du >= 0 and i > puu_last_du and stack_up[i]
        if puu_i:
            puu_last_du = -1
        # DUU: later close below the stored DU close
        if duu_anchor >= 0:
            age = i - duu_anchor
            if age > max_bars:
                duu_anchor = -1
            elif age > 0 and c[i] < duu_anchor_close:
                duu[i] = True; duu_anchor = -1
        # DUP: later close below the stored D* close
        if dup_anchor >= 0:
            age = i - dup_anchor
            if age > max_bars:
                dup_anchor = -1
            elif age > 0 and c[i] < dup_anchor_close:
                dup[i] = True; dup_anchor = -1
        if anyD[i] and dup_last_pu >= 0 and i > dup_last_pu:
            dup_anchor = i; dup_anchor_close = c[i]; dup_last_pu = -1
        if pu_i:
            dup_last_pu = i
        if du_i:
            dupu_last_du = i; pup_last_du = i; puu_last_du = i; duu_anchor = i; duu_anchor_close = c[i]
        du[i] = du_i; pu[i] = pu_i; puu[i] = puu_i
    return du, pu, pup, puu, duu, dup


def compute(o, c) -> dict:
    """{name: bool ndarray} for one ticker's chronological open/close arrays."""
    o = np.asarray(o, float); c = np.asarray(c, float)
    e = {s: _ema(c, s) for s in (9, 20, 34, 50, 89, 200)}
    up = {s: (o < e[s]) & (c > e[s]) for s in e}; dn = {s: (o > e[s]) & (c < e[s]) for s in e}
    anyP = ((up[200] & (up[9] | up[20] | up[34] | up[50] | up[89])) | (up[89] & (up[9] | up[20] | up[34] | up[50] | up[200]))
            | up[89] | (up[9] & up[20] & up[50]) | (up[9] & up[20]) | up[50])
    anyD = ((dn[200] & (dn[9] | dn[20] | dn[34] | dn[50] | dn[89])) | (dn[89] & (dn[9] | dn[20] | dn[34] | dn[50] | dn[200]))
            | dn[89] | (dn[9] & dn[20] & dn[50]) | (dn[9] & dn[20]) | dn[50])
    stack_up = (e[9] > e[20]) & (e[20] > e[50]) & (e[50] > e[200]) & (o > e[9]) & (c > e[9])
    rsi = wilder_rsi(c)
    du, pu, pup, puu, duu, dup = _run(anyP, anyD, rsi, o, c, stack_up, MAX_BARS)
    return {"DU": du, "PU": pu, "PUP": pup, "PUU": puu, "DUU": duu, "DUP": dup}


def labels(flags: dict) -> tuple[list, list]:
    """Per-bar lists: (bull codes, bear codes) in the Pine's print order."""
    n = len(flags["DU"])
    bull = [[k for k in BULL if flags[k][i]] for i in range(n)]
    bear = [[k for k in BEAR if flags[k][i]] for i in range(n)]
    return bull, bear


_STORE: list = [0.0, {}]


def latest_map(ttl: int = 1800) -> dict:
    """{ticker: (date, bull codes str, bear codes str)} from data/pd_seq.parquet (pd_seq_build.py, nightly)."""
    if _STORE[1] and time.time() - _STORE[0] < ttl:
        return _STORE[1]
    out: dict = {}
    try:
        path = os.path.join(_ROOT, "data", "pd_seq.parquet")
        if os.path.exists(path):
            import duckdb
            with duckdb.connect() as _c:                  # own connection: duckdb.sql() shares ONE default connection across
                rows = _c.execute(f"""SELECT ticker, arg_max(date, date), arg_max(pd_bull, date), arg_max(pd_bear, date)
                                  FROM '{path}' GROUP BY 1""").fetchall()   # threads → GIL/mutex deadlock (2026-11-11)
            out = {str(t).upper(): (str(d)[:10], str(b or ""), str(r or "")) for t, d, b, r in rows}
    except Exception:
        log.debug("pd_seq: store unavailable", exc_info=True)
    _STORE[0], _STORE[1] = time.time(), out
    return out


def attach_latest(results: list) -> list:
    m = latest_map()
    for r in results:
        tk = (r.get("ticker") or "").upper(); st = m.get(tk)
        if not st:
            continue
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10]
        if sd and sd != st[0]:
            continue
        r["pd_bull"] = st[1].split() if st[1] else []; r["pd_bear"] = st[2].split() if st[2] else []
        r["pd_seq_date"] = st[0]
    return results
