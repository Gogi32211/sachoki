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
    in_d = np.abs(dl) < 0.3 - 1e-9; in_do = np.abs(do) < 0.3 - 1e-9          # V2: 0.3 belongs to 🟩 (user 2026-10-12)
    zone = np.select([blue, in_do, in_d], ["B", "O", "F"], "N")          # V3: O = |ΔO| < 0.3 (Δ any), F = |Δ| < 0.3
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


def turn_p(st, state):
    """→ (p, location base p), both 0..1 and unrounded; NaN where there is no location or 15m state."""
    M = model(); loc, cells = M["loc"], M["cells"]
    p = np.full(len(st), np.nan); base = np.full(len(st), np.nan)
    for i, (s, z) in enumerate(zip(st, state)):
        if s < 0 or not z:
            continue
        b = loc.get(str(int(s)))
        if b is None:
            continue
        p[i] = cells.get(f"{int(s)}#{z}", b); base[i] = b
    return p, base


def turn_pct(st: np.ndarray, state: np.ndarray):
    """→ (pct 0-100 or NaN, location base pct, 15m multiplier)."""
    p, b = turn_p(st, state)
    pct = p * 100; base = b * 100
    mult = np.where(base > 0, pct / base, np.nan)
    return np.round(pct, 0), np.round(base, 0), np.round(mult, 2)


# ═══ 🔄+ TURN%+ (TURN_BOOST_V1, spec 68c6cd3b, 2026-10-11) ═══════════════════════════════════════════
# TURN% plus three families that passed out of sample (fit 2021-08..2023-12, scored 2024-01..2026-09):
#   bar anatomy (close position in the range, range/ATR, gap, wicks, colour)   — most of the gain
#   RSI14 / RSI2 state / CCI20,   and the 1H / 4H state at the daily close.
# Each family category is crossed with the location side (new 10-day high / low / both / neither),
# because a weak close means a top on a new-high bar and a bottom never does.
# VERIFY: Brier −0.0118 vs TURN% (CI > 0 in 2024, 2025, 2026 and $21-89), calibration ≤ 0.8 pp,
# top decile 58.7 % against TURN%'s 46.9 %. Still a TURN chance, never a direction.
# Shipped coefficients: same design refitted on 2021-08..2026-09 (data/turn_plus_model.json).
_PLUS: list = [None]
PLUS_FEATS = ["a_clv", "a_rng", "a_gap", "a_green", "a_uw", "a_lw", "o_rsi", "o_rsi2", "o_cci",
              "m_rsi1h", "m_rsi4h", "m_min1h30", "m_rev1h", "m_rev4h", "m_green1h"]
_RSI_BINS = [30, 40, 50, 60, 70]

# 1H / 4H state of one session, evaluated at that session's close. {where} filters the bar rows (ticker,
# date range — start ≥ 10 days before the first session wanted, so the 5-bar REV window is warm).
INTRADAY_DAY_SQL = """WITH r AS (SELECT ticker, date, close, open, rsi_14,
      MIN(rsi_14) OVER w5 m5, LAG(close) OVER w cp, LAG(rsi_14) OVER w rp
      FROM bars WHERE {where} WINDOW w AS (PARTITION BY ticker ORDER BY date),
                       w5 AS (PARTITION BY ticker ORDER BY date ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING))
    SELECT ticker, CAST(CAST(date AS DATE) AS VARCHAR) d,
      arg_max(rsi_14, date) rsi_last, arg_max(CAST(close > open AS INT), date) green_last,
      min(rsi_14) rsi_min,
      max(CAST(close >= 5 AND m5 < 38 AND rsi_14 BETWEEN 30 AND 55 AND close > cp AND rsi_14 > rp AS INT)) rev
    FROM r GROUP BY 1, 2"""


def plus_model() -> dict:
    if _PLUS[0] is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "turn_plus_model.json")) as f:
            _PLUS[0] = json.load(f)
    return _PLUS[0]


def _num(x):
    return pd.to_numeric(pd.Series(x), errors="coerce").reset_index(drop=True).astype(float)


def plus_features(o, h, l, c, pc, atr, rsi, rsi2, cci, rsi1h, rsi4h, rmin1h, rev1h, rev4h, green1h) -> pd.DataFrame:
    """Category codes exactly as TURN_BOOST_V1 built them (research features.py). Every argument is one
    value per bar; pc = previous daily close; missing = NaN / None."""
    o, h, l, c, pc, atr, rsi, cci = (_num(v) for v in (o, h, l, c, pc, atr, rsi, cci))
    rng = (h - l).replace(0, np.nan)
    F = pd.DataFrame(index=o.index)
    F["a_clv"] = np.digitize(((c - l) / rng).fillna(0.5), [.2, .4, .6, .8])
    F["a_rng"] = np.where(atr > 0, np.digitize((rng.fillna(0) / atr).fillna(0), [0.7, 1.2, 2]), -1)
    F["a_gap"] = np.where((atr > 0) & pc.notna(), np.digitize(((o - pc) / atr).fillna(0), [-1, -0.3, 0.3, 1]), -1)
    F["a_green"] = (c > o).astype(int)
    F["a_uw"] = np.digitize(((h - np.maximum(o, c)) / rng).fillna(0), [.15, .4])
    F["a_lw"] = np.digitize(((np.minimum(o, c) - l) / rng).fillna(0), [.15, .4])
    F["o_rsi"] = np.where(rsi.notna(), np.digitize(rsi.fillna(50), _RSI_BINS), -1)
    F["o_rsi2"] = [str(v) if isinstance(v, str) and v else "NA" for v in rsi2]
    F["o_cci"] = np.where(cci.notna(), np.digitize(cci.fillna(0), [-200, -100, 100, 200]), -1)
    r1, r4, mn = _num(rsi1h), _num(rsi4h), _num(rmin1h)
    F["m_rsi1h"] = np.where(r1.notna(), np.digitize(r1.fillna(50), _RSI_BINS), -1)
    F["m_rsi4h"] = np.where(r4.notna(), np.digitize(r4.fillna(50), _RSI_BINS), -1)
    F["m_min1h30"] = np.where(mn.notna(), (mn < 30).astype(int), -1)
    F["m_rev1h"] = _num(rev1h).fillna(-1).astype(int)
    F["m_rev4h"] = _num(rev4h).fillna(-1).astype(int)
    F["m_green1h"] = _num(green1h).fillna(-1).astype(int)
    return F


def plus_keys(F: pd.DataFrame, side) -> dict:
    """{feature: array of 'value@side'} — the coefficient keys of the logistic layer."""
    sd = np.asarray(side).astype(int).astype(str)
    return {f: np.char.add(np.char.add(F[f].astype(str).to_numpy().astype(str), "@"), sd) for f in PLUS_FEATS}


def plus_p(st, p0, F: pd.DataFrame, M: dict) -> np.ndarray:
    """Unrounded 0..1 output of a 🔄+-shaped logistic layer (the rows without a location get a dummy value)."""
    st = np.asarray(st, float); p0 = np.asarray(p0, float)
    ok = (st >= 0) & np.isfinite(p0)
    sti = np.where(ok, st, 0).astype(int)
    side, pq = sti % 4, sti // 4
    q = np.clip(np.where(np.isfinite(p0), p0, 0.5), 1e-4, 1 - 1e-4)
    z = M["intercept"] + M["lp0"] * np.log(q / (1 - q))
    z = z + np.array([M["side"].get(str(s), 0.0) for s in side]) + np.array([M["pq"].get(str(s), 0.0) for s in pq])
    for f, keys in plus_keys(F, side).items():
        cf = M["cells"].get(f, {})
        z = z + np.array([cf.get(k, 0.0) for k in keys])
    return 1 / (1 + np.exp(-z))


def turn_plus(st, p0, F: pd.DataFrame, model: dict | None = None):
    """→ (TURN%+ 0-100 rounded, ×multiplier over TURN%). st = location code, p0 = turn_p() (0..1).
    `model` = another fitted layer of the same shape (🔄+30m / 🔄+1H, plus_tf_model()); default = 🔄+ (15m)."""
    M = model or plus_model()
    st = np.asarray(st, float); p0 = np.asarray(p0, float)
    ok = (st >= 0) & np.isfinite(p0)
    p = plus_p(st, p0, F, M)
    pct = np.where(ok, np.round(p * 100, 0), np.nan)
    mult = np.where(ok & (p0 > 0), np.round(p / p0, 2), np.nan)
    return pct, mult


# ═══ 🔄30m / 🔄1H (TURN_TF_V1, spec df08e8e3, 2026-10-11) ═══════════════════════════════════════════
# The same TURN% built on the 💥30m / 💥1H cells (the 15m bars grouped into 30 / 60-minute blocks; 2-decimal
# ratios, frequency-matched thresholds from lib/vol15.js VOL_TH). VERIFY 2024-26 vs location only:
# 30m +8.4e-4, 1H +7.7e-4 (15m +8.5e-4), every year and $21-89, top decile ~47 %, calibration ≤ 1.2 pp.
# All three together add only +0.95e-4 over 15m alone — same volume, regrouped. Never a direction.
_TF: list = [None]


def tf_model() -> dict:
    if _TF[0] is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "turn_tf_model.json")) as f:
            _TF[0] = json.load(f)
    return _TF[0]


def tf_state_codes(o, c, m, crel, cprev, tf: str) -> np.ndarray:
    """zone|O|Crel|Cchg for a 30m / 1h cell: raw ratios rounded to 2 decimals, the TF's own thresholds."""
    M = tf_model()[tf]; T = M["th"]; e1, e2 = M["o_edges"]
    r2 = lambda x: np.round(np.asarray(x, float), 2)
    o, c, m, cp = r2(o), r2(c), r2(m), r2(cprev)
    crel = np.asarray(crel, float)
    dl = np.round(m - c, 2); do = np.round(o - m, 2)
    light = np.where(np.isfinite(crel), crel < 0.8, c < T["C_fb"])
    blue = (o >= T["O_blue"]) & (m >= T["M_blue"]) & light
    in_d = np.abs(dl) <= T["dl"]; in_do = np.abs(do) <= T["dlo"]
    zone = np.select([blue, in_d & in_do, in_d], ["B", "O", "F"], "N")
    ob = np.select([o < e1, o < e2], ["o0", "o1"], "o2")
    cb = np.select([~np.isfinite(crel), crel < 0.8, crel <= 1.3], ["cNA", "c0", "c1"], "c2")
    chg = np.select([~np.isfinite(cp), c < cp], ["gNA", "gD"], "gU")
    out = np.char.add(np.char.add(np.char.add(np.char.add(np.char.add(np.char.add(zone, "|"), ob), "|"), cb), "|"), chg)
    return np.where(np.isfinite(o) & np.isfinite(c) & np.isfinite(m), out, "")


def tf_turn_pct(st, state, tf: str):
    """→ (pct 0-100 rounded or NaN, location base pct, multiplier) for the 30m / 1h cell."""
    M = tf_model(); loc, cells = M["loc"], M[tf]["cells"]
    pct = np.full(len(st), np.nan); base = np.full(len(st), np.nan)
    for i, (s, z) in enumerate(zip(st, state)):
        if s < 0 or not z:
            continue
        b = loc.get(str(int(s)))
        if b is None:
            continue
        pct[i] = cells.get(f"{int(s)}#{z}", b) * 100; base[i] = b * 100
    mult = np.where(base > 0, pct / base, np.nan)
    return np.round(pct, 0), np.round(base, 0), np.round(mult, 2)


# 🔄+30m / 🔄+1H (TURN_PLUS_TF_V1, spec efcf55b5): the same TURN%+ layer refitted on 🔄30m / 🔄1H as its base.
# VERIFY 2024-26: both pass (+117.9 / +118.5e-4, top decile 58.7 %) — and they are almost the same number as 🔄+
# (corr 0.998, median |diff| ~0.3 pp): the bar / RSI / 1H layer carries it, whichever volume cell is underneath.
_PLUS_TF: list = [None]


def plus_tf_model() -> dict:
    if _PLUS_TF[0] is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "turn_plus_tf_model.json")) as f:
            _PLUS_TF[0] = json.load(f)
    return _PLUS_TF[0]


def tf_turn_p(st, state, tf: str) -> np.ndarray:
    """Unrounded 0..1 🔄30m / 🔄1H (NaN where there is no location or state)."""
    M = tf_model(); loc, cells = M["loc"], M[tf]["cells"]
    p = np.full(len(st), np.nan)
    for i, (s, z) in enumerate(zip(st, state)):
        if s < 0 or not z or str(int(s)) not in loc:
            continue
        p[i] = cells.get(f"{int(s)}#{z}", loc[str(int(s))])
    return p


# ═══ 🔄W / 🔄+W (TURN_W_V1, 2026-10-24, user "esenic damimate W monacemebad") ═══════════════════════════════════
# The same idea on WEEKLY bars (ISO week, tc_events.weekly_bars: stamped on the week's last trading day, the
# unfinished week dropped): the chance that THIS week is a 3-3 Williams pivot week (high OR low), known at the
# week's close. 🔄W = weekly location (20-week pos quintile × new 10-week low × new 10-week high) × weekly volume
# state (week volume ÷ prior-10-week mean: <0.8 / ≤1.3 / >1.3, and up/down vs last week). 🔄+W = the 🔄+ logistic
# layer on top of 🔄W with weekly bar anatomy + RSI14 / CCI20 of the weekly bars (no RSI2, no 1H/4H on weekly).
# Turn chance only, never a direction. Model: data/turn_w_model.json (research_out/turn_w_v1).
_W: list = [None]


def w_model() -> dict:
    if _W[0] is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "turn_w_model.json")) as f:
            _W[0] = json.load(f)
    return _W[0]


def _wilder(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(len(x), np.nan); s = np.nan; k = 0
    for i, v in enumerate(x):
        if not np.isfinite(v):
            out[i] = s; continue
        if k < n:
            s = v if k == 0 else s + v; k += 1
            if k == n:
                s = s / n; out[i] = s
            continue
        s = (s * (n - 1) + v) / n; out[i] = s
    return out


def weekly_inputs(w: pd.DataFrame) -> pd.DataFrame:
    """Weekly bars (columns d, o, h, l, c, v from tc_events.weekly_bars) → the inputs both weekly models need."""
    o, h, l, c, v = (w[k].to_numpy(float) for k in ("o", "h", "l", "c", "v"))
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0)
    atr = _wilder(tr, 14)
    ch = np.r_[np.nan, np.diff(c)]
    up = _wilder(np.where(np.isfinite(ch), np.maximum(ch, 0), np.nan), 14)
    dn = _wilder(np.where(np.isfinite(ch), np.maximum(-ch, 0), np.nan), 14)
    rsi = np.where(dn > 0, 100 - 100 / (1 + up / np.where(dn > 0, dn, 1)), np.where(up > 0, 100, 50))
    tp = pd.Series((h + l + c) / 3); ma = tp.rolling(20, min_periods=20).mean()
    md = tp.rolling(20, min_periods=20).apply(lambda x: np.mean(np.abs(x - x.mean())), raw=True)
    cci = ((tp - ma) / (0.015 * md)).to_numpy()
    vm = pd.Series(v).shift(1).rolling(10, min_periods=10).mean().to_numpy()
    out = pd.DataFrame({"d": w["d"].to_numpy(), "o": o, "h": h, "l": l, "c": c, "v": v, "pc": pc, "atr": atr,
                        "rsi": rsi, "cci": cci, "vrel": np.where(vm > 0, v / vm, np.nan), "vprev": np.r_[np.nan, v[:-1]]})
    return out


def w_location_codes(h, l, c, edges) -> np.ndarray:
    """st = 20-week pos quintile × new 10-week low × new 10-week high (past-only). -1 = warm-up."""
    hs = pd.Series(np.asarray(h, float)); ls = pd.Series(np.asarray(l, float)); cs = pd.Series(np.asarray(c, float))
    hi20 = hs.rolling(20, min_periods=20).max(); lo20 = ls.rolling(20, min_periods=20).min()
    pos = ((cs - lo20) / (hi20 - lo20)).to_numpy()
    nl = (ls <= ls.rolling(10, min_periods=10).min()).to_numpy()
    nh = (hs >= hs.rolling(10, min_periods=10).max()).to_numpy()
    st = np.digitize(pos, edges, right=False) * 4 + nl.astype(int) * 2 + nh.astype(int)
    return np.where(np.isfinite(pos), st, -1)


def w_state_codes(vrel, v, vprev) -> np.ndarray:
    vrel = np.asarray(vrel, float); v = np.asarray(v, float); vp = np.asarray(vprev, float)
    vb = np.select([~np.isfinite(vrel), vrel < 0.8, vrel <= 1.3], ["vNA", "v0", "v1"], "v2")
    chg = np.select([~np.isfinite(vp), v < vp], ["gNA", "gD"], "gU")
    return np.char.add(np.char.add(vb, "|"), chg)


def w_features(X: pd.DataFrame) -> pd.DataFrame:
    """🔄+ feature categories on weekly bars: anatomy + RSI14 / CCI20; RSI2 and the 1H/4H columns stay empty."""
    nan = np.full(len(X), np.nan)
    return plus_features(X.o, X.h, X.l, X.c, X.pc, X.atr, X.rsi, [""] * len(X), X.cci, nan, nan, nan, nan, nan, nan)


def w_turn_p(st, state, M: dict | None = None) -> np.ndarray:
    M = M or w_model(); loc, cells = M["loc"], M["cells"]
    p = np.full(len(st), np.nan)
    for i, (s, z) in enumerate(zip(st, state)):
        if s < 0 or str(int(s)) not in loc:
            continue
        p[i] = cells.get(f"{int(s)}#{z}", loc[str(int(s))])
    return p


def weekly_turn(dates, o, h, l, c, v) -> pd.DataFrame:
    """Daily history of one ticker → one row per FINISHED week: d (last trading day), turnw_rank (🔄W 1-10) and
    turnw_plus_rank (🔄+W 1-10). RANKS, not %: TURN_W_V1 passed on Brier in every year but missed the 2 pp
    calibration bar (top decile predicted 67 / observed 62), so the user chose deciles (2026-10-24). 10 = the
    weeks most likely to be a 3-3 pivot week; the model file carries the observed VERIFY rate per rank."""
    from tc_events import weekly_bars
    M = w_model()
    w = weekly_bars(dates, o, h, l, c, v)
    if len(w) == 0:
        return pd.DataFrame(columns=["d", "turnw_rank", "turnw_plus_rank"])
    X = weekly_inputs(w)
    st = w_location_codes(X.h, X.l, X.c, M["pos20_edges"])
    p0 = w_turn_p(st, w_state_codes(X.vrel, X.v, X.vprev), M)
    p1 = plus_p(st, p0, w_features(X), M["plus"])
    ok = (st >= 0) & np.isfinite(p0)
    r0 = np.where(ok, np.digitize(p0, M["w1_rank_edges"]) + 1, np.nan)
    r1 = np.where(ok, np.digitize(p1, M["w2_rank_edges"]) + 1, np.nan)
    return pd.DataFrame({"d": X.d, "turnw_rank": r0, "turnw_plus_rank": r1})
