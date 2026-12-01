"""🅡 RITA (2026-10-25, user: "am sami kodi signalebi minda davamatot ert axal xazad superchartshi, csv shi da yvelgan
… davarqvat RITA") — three of the user's Pine indicators ported bar for bar, shown as ONE Superchart row.

  A  261025_BASE_TC_EARLY_V8  base / range → EMA compression → local & major breakout → continuation (4H + 1H);
                              trend-continuation pullback → reclaim → early break → confirmed break
        BASE · COMP · TEST · LBR · BRK · BCONT (Pine "CONT") · TCPB · TCR · TCE · TCBR
  B  261024_PB_CONT           prior run-up → pullback → reclaim → continuation breakout
        PB · RC · PCONT (Pine "CONT"; IMP is hidden by default in the Pine and left out here)
  C  261024_MTF_BR_CYCLE      weekly regime + daily EMA compression cycle → cluster reclaim → 4H break → 1H-confirmed BR
        CMP · DCL · 4BR · BR

Defaults exactly as in the Pine inputs. Pine semantics reproduced:
  ta.ema = ewm(span, adjust=False) seeded with the first value · ta.highest(x[1], n) = max of the previous n bars ·
  `var` state machines walked bar by bar in the Pine statement order · request.security of a LOWER timeframe (4H / 1H)
  = the value of the last intraday bar of that day · request.security("W", lookahead_off) on daily history = the last
  COMPLETED week, except on a week's last trading day, where that week has completed (no look-ahead).
4H / 1H come from studio_4h / studio_1h (≈3,200 tickers from 2021-07); without them BCONT / 4BR / BR cannot fire.
Display layer — NOT a validated signal (unmeasured).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

CODES_A = ("BASE", "COMP", "TEST", "LBR", "BRK", "BCONT", "TCPB", "TCR", "TCE", "TCBR")
CODES_B = ("PB", "RC", "PCONT")
CODES_C = ("CMP", "DCL", "4BR", "BR")
CODES_S = ("SELL", "BULL", "RS↓", "Z10↑", "Z10↓")
ALL_CODES = CODES_A + CODES_B + CODES_C + CODES_S

# S  SELL (2026-12-01, user "SELL signali gavaketot da ritashi damimate") — research X200_DISCRIMINATORS_V1 (research_out/
#    x200_discriminators_v1): a P89 bar (open < EMA89 < close) or an EMA200 cross-up (close > EMA200, prev close ≤ EMA200) that comes
#    EXTENDED. Extension marks = the lake's frozen quintile-5 cuts (2004-12): RSI14 > 70 · ATR14/close ≥ 4.70 % · 20-day return ≥ 8.6 % ·
#    (close − EMA50)/ATR14 ≥ 2.35. SELL = P89 & (RSI > 70 or ≥ 3 marks) or X200 & ≥ 3 marks. h20 market-excess with it vs without
#    −1…−5 pp in all three eras (2004-12 / 2013-21 / 2022-26). Meant as "don't buy / take profit", NOT a short (as a short the mean is
#    positive but the median negative and 1 in 3 hits a +15 % stop).
SELL_ATRP, SELL_RET20, SELL_E50 = 0.04695691949027465, 0.086, 2.3499
# S  BULL (2026-12-01, user "kargi shemtxvevebi … yidvis signali davarqvat BULL") — the same P89 / EMA200 cross-up events, but with a
#    base / absorption booster from the V4 store (data/v4_signals.parquet, 2021-05+) on t or the 5 bars before: lead_lag · lead_g3
#    (EDGE lead-in-lag) · uf_edge_atm (Atomic) · uf_dr_z2g (Z2G dual reclaim) · uf_edge_t3rs (T3 + RS edge). Lake check 2004-26
#    (research_out/x200_discriminators_v1/bull_check.out): h20 market-excess full universe +0.18 / +0.31 / +0.50 vs the same events
#    without a booster −0.18 / −0.08 / −0.02; liquid-500 −0.09 / +0.49 / +0.54 (≈ all liquid bars). Descriptive, not sealed.
#    Wyckoff C/D and PHYS AD★A boosters left out (tiny n / no clean source in the app).
BULL_KEYS = frozenset({"lead_lag", "lead_g3", "uf_edge_atm", "uf_dr_z2g", "uf_edge_t3rs"})
# S  RS↓ (2026-12-01, user "RS↓ chipi daamate") — bars 3-180 after a ≥ 2:1 REVERSE split (data/splits_reverse.parquet, Massive
#    2003-26, splits_update.py nightly; joined on the ticker symbol, so a reused symbol can mislabel). RSPLIT_PUMP_V1: h20 vs market
#    −0.08 (2004-12, 59 tickers) / −3.08 (2013-21) / −13.70 (2022-26), median −14, ≤ −30 % in 30 %. A warning state, shown every bar
#    of the window. Descriptive, not sealed.
RS_LO, RS_HI = 3, 180
# S  Z10↑ / Z10↓ (2026-12-01, user "Z10 zrdis da Z10 klebis … daamate ritashi") — research_out/z10_split_v1 (descriptive, full universe
#    h20 vs market, eras 2004-12 / 2013-21 / 2022-26). Z10 = V4 key tz_z10 on the bar; 4H ▲ = x_h4_rev_today; BUY = x_rev_buy_echo ·
#    x_rev_buy_noecho · x_brk_buy; CCI = CCI(20, hlc3); RSI = RSI14 (RMA).
#    Z10↑ = Z10 & 4H ▲ & CCI ≤ −100            (+0.21/+0.37/+0.99 with BUY · +0.13/+0.42/+0.44 without; 16/23 yrs)
#    Z10↓ = Z10 & no 4H ▲ & (RSI < 40 or (CCI ≤ −100 & no BUY))   (−0.30/−0.06/−0.60 · −0.11/−0.17/−0.04)
#    Small effects (win % 52 → 55-57), weaker on liquid-500; groups picked after seeing the table. V4 keys 2021-05+.
#    + Z10↓ also when a VOLUME CLIMAX sits on t or the 5 bars before (2026-12-01, user "ki, daamate Z10↓-shi";
#      Z10_DISCRIMINATORS_V1: VOL7 M6 −0.96/−2.04/−13.7 · M5·σ3 −0.86/−0.92/−7.9 · MR+ −0.67/−1.13/−7.4 · 10× spike −0.67/−1.76/−9.9).
CLIMAX_KEYS = frozenset({"vol7_m6", "x_vol7_m6_sg5", "x_vol7_m6_sg6", "x_vol7_m5_sg3", "vol7_mr_plus", "vol_spike_10x"})
Z10_KEYS = frozenset({"tz_z10", "x_h4_rev_today", "x_rev_buy_echo", "x_rev_buy_noecho", "x_brk_buy"}) | CLIMAX_KEYS


def rsplit_dates(tickers, path=None) -> dict:
    """{ticker: sorted reverse-split dates} from data/splits_reverse.parquet."""
    import os
    path = path or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "splits_reverse.parquet")
    if not os.path.exists(path):
        return {}
    df = pd.read_parquet(path)
    if tickers is not None:
        df = df[df.ticker.isin([t.upper() for t in tickers])]
    return {t: sorted(g.d.tolist()) for t, g in df.groupby("ticker")}


def rs_flags(days, dates) -> np.ndarray:
    """True on bars RS_LO..RS_HI after the bar on/after a reverse-split execution date (causal: split date ≤ bar date)."""
    days = np.asarray([str(x)[:10] for x in days]); out = np.zeros(len(days), bool)
    for sd in dates or []:
        k = int(np.searchsorted(days, sd))           # first bar on/after the execution date
        if k < len(days):
            out[k + RS_LO:k + RS_HI + 1] = True
    return out


def _ema(x, n):
    return pd.Series(x, dtype=float).ewm(span=n, adjust=False).mean().to_numpy()


def _hi_prev(x, n):
    """ta.highest(x[1], n)"""
    return pd.Series(x, dtype=float).shift(1).rolling(n, min_periods=n).max().to_numpy()


def _lo_prev(x, n):
    return pd.Series(x, dtype=float).shift(1).rolling(n, min_periods=n).min().to_numpy()


def _prev(x, fill=np.nan):
    x = np.asarray(x); out = np.empty_like(x, dtype=float if x.dtype.kind == "f" else x.dtype)
    out[1:] = x[:-1]; out[0] = fill
    return out


def _b(x):
    """NaN-safe boolean (Pine: na comparison -> false)."""
    return np.nan_to_num(np.asarray(x, dtype=float), nan=0.0) > 0


# ── intraday helpers (evaluated on the 4H / 1H series, reported per day = last intraday bar of the day) ──────────
def h4_flags(o, h, l, c):
    e9, e20, e50 = _ema(c, 9), _ema(c, 20), _ema(c, 50)
    ph = _hi_prev(h, 6)
    a_bull = _b(e9 > e20) & _b(c > e50) & _b(c > ph)                          # A: f_4hBull (h4Lookback 6)
    e9r = _b(e9 > _prev(e9))
    raw = _b(c > e50) & _b(c > ph) & e9r & _b(e9 > e20)                         # C: f_4hBreakRecent raw (require4H9Above20)
    c_recent = pd.Series(raw.astype(float)).rolling(8, min_periods=1).max().to_numpy() > 0   # h4CaptureBars 8
    c_state = _b(c > e50) & e9r & _b(e9 > e20)                                  # C: f_4hBullState
    return a_bull, c_recent & c_state


def h1_flags(o, h, l, c):
    e9, e20 = _ema(c, 9), _ema(c, 20)
    ph = _hi_prev(h, 6)
    a_bull = _b(e9 > e20) & _b(c > e9) & _b(c > ph)                          # A: f_1hBull (h1Lookback 6)
    raw = _b(e9 > e20) & _b(c > e9) & _b(e9 > _prev(e9)) & _b(c > ph)          # C: f_1hConfirmRecent raw
    c_recent = pd.Series(raw.astype(float)).rolling(12, min_periods=1).max().to_numpy() > 0  # h1CaptureBars 12
    return a_bull, c_recent


def _per_day(dates_intraday, flags_list, days):
    """Map intraday flags to daily dates: value of the LAST intraday bar of each day; days without bars -> False."""
    if dates_intraday is None or len(dates_intraday) == 0:
        return [np.zeros(len(days), bool) for _ in flags_list]
    d = pd.Series(np.asarray(dates_intraday).astype(str))
    last = d.groupby(d).tail(1).index.to_numpy()
    out = []
    for f in flags_list:
        m = dict(zip(d.to_numpy()[last], np.asarray(f)[last]))
        out.append(np.array([bool(m.get(x, False)) for x in days]))
    return out


def _weekly_completed(days, c, n):
    """Weekly EMA(n) of weekly closes, as known on each daily bar: the last completed week (the current week only on its
    last trading day)."""
    # 2026-11-23 (Superchart causality audit, user: only what is known at the bar's close): `wk != wk.shift(-1)` read the NEXT
    # bar, so the latest bar always counted as a week end (a Tuesday's partial week entered the weekly EMA and changed the next
    # day). Now a week's close is stamped on its Friday bar, or — when the week ended before Friday (holiday) — on the first bar
    # of the next week, the first bar on which that week is known to be complete. No bar reads a later bar.
    dts = pd.to_datetime(pd.Series(days)); wk = dts.dt.to_period("W-FRI").to_numpy(); dow = dts.dt.dayofweek.to_numpy()
    cl = np.asarray(c, dtype=float); stamp_at, wclose = [], []
    for i in range(len(days)):
        if dow[i] == 4:
            stamp_at.append(i); wclose.append(cl[i])
        elif i > 0 and wk[i] != wk[i - 1] and dow[i - 1] != 4:
            stamp_at.append(i); wclose.append(cl[i - 1])
    s = pd.Series(np.nan, index=range(len(days)))
    if wclose:
        s[stamp_at] = pd.Series(wclose, dtype=float).ewm(span=n, adjust=False).mean().to_numpy()
    return s.ffill().to_numpy()


# ── script A ───────────────────────────────────────────────────────────────────────────────────────────────────────
def script_a(o, h, l, c, v, h4_bull, h1_bull):
    n = len(c); ev = [[] for _ in range(n)]
    e9, e20, e50, e200 = _ema(c, 9), _ema(c, 20), _ema(c, 50), _ema(c, 200)
    rh, rl = _hi_prev(h, 30), _lo_prev(l, 30)
    rwp = np.where(rl != 0, (rh - rl) / rl * 100.0, np.nan)
    base_ok = _b(rwp <= 18.0)
    inside = _b(c <= rh) & _b(c >= rl)
    bars_in = pd.Series(inside.astype(float)).rolling(30, min_periods=30).mean().to_numpy() * 30
    base_state = base_ok & _b(bars_in >= 10)
    cmax = np.maximum(e9, np.maximum(e20, e50)); cmin = np.minimum(e9, np.minimum(e20, e50))
    cpct = np.where(c != 0, (cmax - cmin) / c * 100.0, np.nan)
    long_ok = _b(c > e200)
    comp_state = base_state & _b(cpct <= 6.0) & long_ok
    dist_hi = np.where(rh != 0, (rh - c) / rh * 100.0, np.nan)
    near_hi = _b(dist_hi >= 0) & _b(dist_hi <= 3.0)
    e9r = _b(e9 > _prev(e9))
    loc_lvl = _hi_prev(c, 5) * 1.0
    maj_lvl = rh * 1.003
    active = False; pr = dict.fromkeys(("base", "comp", "test", "lbr", "brk", "cont"), False)
    start = None; last_end = None; prev_setup = False; last_break = None
    for i in range(n):
        cool = last_end is None or i - last_end > 15
        setup = bool(comp_state[i]) and not active and cool
        if setup and not prev_setup:
            active = True; start = i; pr = dict.fromkeys(pr, False)
        prev_setup = setup
        age = i - start if (active and start is not None) else None
        expired = active and age is not None and age > 40
        if active and not pr["base"] and base_state[i]:
            pr["base"] = True; ev[i].append("BASE")
        if active and not pr["comp"] and comp_state[i]:
            pr["comp"] = True; ev[i].append("COMP")
        if active and pr["comp"] and near_hi[i] and long_ok[i] and not pr["test"]:
            pr["test"] = True; ev[i].append("TEST")
        lbr = (active and pr["comp"] and not pr["lbr"] and long_ok[i] and e9r[i] and c[i] > e20[i] and c[i] > e9[i]
               and loc_lvl[i] == loc_lvl[i] and c[i] > loc_lvl[i])
        if lbr:
            pr["lbr"] = True; ev[i].append("LBR")
        brk = active and pr["comp"] and not pr["brk"] and long_ok[i] and maj_lvl[i] == maj_lvl[i] and c[i] > maj_lvl[i]
        if brk:
            pr["brk"] = True; ev[i].append("BRK")
        if lbr or brk:
            last_break = i
        recent = last_break is not None and i - last_break <= 10
        if active and not pr["cont"] and recent and h4_bull[i] and h1_bull[i]:
            pr["cont"] = True; ev[i].append("BCONT")
        if brk or expired:                                   # closeCycleAfterBRK true, closeCycleAfterLBR false
            active = False; last_end = i
    # trend continuation
    p200 = np.where(e200 != 0, (c / e200 - 1.0) * 100.0, np.nan)
    ctx = _b(e50 > e200) & _b(e50 > _prev(e50)) & _b(p200 >= 8.0) & _b(e20 > e50) & _b(c > e200)
    d20 = np.where(e20 != 0, np.abs(c - e20) / e20 * 100.0, np.nan)
    d50 = np.where(e50 != 0, np.abs(c - e50) / e50 * 100.0, np.nan)
    pb_state = ctx & (_b(d20 <= 5.0) | _b(d50 <= 8.0)) & _b(c < e9)
    pb_raw = pb_state & ~np.r_[False, pb_state[:-1]]
    r_early, r_conf = _hi_prev(c, 4), _hi_prev(c, 6)
    act = False; pb = rc = ea = brp = False; st = None; last = None
    for i in range(n):
        cool = last is None or i - last > 15
        if pb_raw[i] and not act and cool:
            act = True; pb = rc = ea = brp = False; st = i
        age = i - st if (act and st is not None) else None
        if act and age is not None and age > 20:
            act = False; last = i
        if act and not pb and pb_state[i]:
            pb = True; ev[i].append("TCPB")
        if act and pb and not rc and c[i] > e20[i] and e9r[i]:
            rc = True; ev[i].append("TCR")
        if act and pb and rc and not ea and e9r[i] and c[i] > e20[i] and r_early[i] == r_early[i] and c[i] > r_early[i]:
            ea = True; ev[i].append("TCE")
        if (act and pb and rc and not brp and e9[i] > e20[i] and e9r[i] and c[i] > e20[i]
                and r_conf[i] == r_conf[i] and c[i] > r_conf[i]):
            brp = True; ev[i].append("TCBR"); act = False; last = i
    return ev


# ── script B ───────────────────────────────────────────────────────────────────────────────────────────────────────
def script_b(o, h, l, c):
    n = len(c); ev = [[] for _ in range(n)]
    e9, e20, e50, e200 = _ema(c, 9), _ema(c, 20), _ema(c, 50), _ema(c, 200)
    plo, ppk = _lo_prev(l, 40), _hi_prev(h, 40)
    runup = np.where(plo != 0, (ppk / plo - 1.0) * 100.0, np.nan)
    imp = _b(runup >= 20.0) & _b(e9 > e20)
    pbp = np.where(ppk != 0, (ppk - c) / ppk * 100.0, np.nan)
    d50 = np.where(e50 != 0, np.abs(c - e50) / e50 * 100.0, np.nan)
    state = imp & _b(pbp >= 6.0) & _b(pbp <= 30.0) & _b(c > e200) & _b(d50 <= 10.0)
    raw = state & ~np.r_[False, state[:-1]]
    e9r = _b(e9 > _prev(e9))
    ph8 = _hi_prev(h, 8)
    act = False; pb = rc = ct = False; st = None; last = None
    for i in range(n):
        cool = last is None or i - last > 20
        if raw[i] and not act and cool:
            act = True; pb = rc = ct = False; st = i
        age = i - st if (act and st is not None) else None
        if act and age is not None and age > 35:
            act = False
        if act and not pb and state[i]:
            pb = True; ev[i].append("PB")
        if act and pb and c[i] > e9[i] and c[i] > e20[i] and e9r[i] and not rc:
            rc = True; ev[i].append("RC")
        if (act and pb and rc and e9[i] > e20[i] and e9r[i] and c[i] > e9[i] and c[i] > e20[i]
                and ph8[i] == ph8[i] and c[i] > ph8[i] and not ct):
            ct = True; ev[i].append("PCONT"); last = i; act = False
    return ev


# ── script C ───────────────────────────────────────────────────────────────────────────────────────────────────────
def script_c(days, c, h4_br, h1_conf):
    n = len(c); ev = [[] for _ in range(n)]
    w9, w20 = _weekly_completed(days, c, 9), _weekly_completed(days, c, 20)
    wreg = _b(w9 > w20)
    e9, e20, e50 = _ema(c, 9), _ema(c, 20), _ema(c, 50)
    cmax = np.maximum(e9, np.maximum(e20, e50)); cmin = np.minimum(e9, np.minimum(e20, e50))
    cpct = np.where(c != 0, (cmax - cmin) / c * 100.0, np.nan)
    comp = _b(cpct <= 5.0)
    with np.errstate(invalid="ignore", divide="ignore"):
        pv50 = np.where(e50 != 0, (c / e50 - 1.0) * 100.0, np.nan)
    near50 = _b(pv50 <= 5.0)
    d9r = _b(e9 > _prev(e9))
    reclaim = _b(c > cmax) & _b(_prev(c) <= _prev(cmax))
    act = False; cm = dc = fb = br = False; st = None; last = None; prev_setup = False
    for i in range(n):
        cool = last is None or i - last > 20
        setup = wreg[i] and comp[i] and near50[i] and not act and cool
        if setup and not prev_setup:
            act = True; st = i; cm = dc = fb = br = False
        prev_setup = setup
        age = i - st if (act and st is not None) else None
        if act and age is not None and age > 40:
            act = False; last = i
        if act and not cm and comp[i]:
            cm = True; ev[i].append("CMP")
        if act and cm and not dc and reclaim[i]:
            dc = True; ev[i].append("DCL")
        if act and dc and not fb and h4_br[i]:
            fb = True; ev[i].append("4BR")
        if act and cm and dc and fb and not br and wreg[i] and d9r[i] and h1_conf[i]:
            br = True; ev[i].append("BR"); act = False; last = i
    return ev


def _rma(x, n):
    """Pine ta.rma: seeded with the SMA of the first n values, then alpha = 1/n."""
    out = np.full(len(x), np.nan)
    if len(x) < n:
        return out
    out[n - 1] = np.nanmean(x[:n])
    for i in range(n, len(x)):
        out[i] = out[i - 1] + (x[i] - out[i - 1]) / n
    return out


def script_s(o, h, l, c, v4keys=None):
    """SELL — extended P89 / EMA200 cross-up; BULL — the same events with a V4 base/absorption booster in t-5..t
    (see CODES_S notes). Causal: everything from bars ≤ t. v4keys: per-day sets of V4 keys (or None → no BULL)."""
    n = len(c); out = [[] for _ in range(n)]
    if n < 220:
        return out
    pc = np.r_[np.nan, c[:-1]]
    tr = np.fmax(h - l, np.fmax(np.abs(h - pc), np.abs(l - pc))); tr[0] = h[0] - l[0]
    atr = _rma(tr, 14)
    d = np.r_[0.0, np.diff(c)]
    up, dn = _rma(np.clip(d, 0, None)[1:], 14), _rma(np.clip(-d, 0, None)[1:], 14)
    with np.errstate(divide="ignore", invalid="ignore"):
        rsi = np.r_[np.nan, np.where(dn == 0, 100.0, 100 - 100 / (1 + up / dn))]
    e50, e89, e200 = _ema(c, 50), _ema(c, 89), _ema(c, 200)
    c20 = np.r_[np.full(20, np.nan), c[:-20]]
    with np.errstate(divide="ignore", invalid="ignore"):
        marks = ((rsi > 70).astype(int) + (atr / c >= SELL_ATRP) + (c / c20 - 1 >= SELL_RET20)
                 + ((c - e50) / atr >= SELL_E50))
    p89 = (o < e89) & (c > e89)
    x200 = (c > e200) & (pc <= np.r_[np.nan, e200[:-1]])
    sell = (p89 & ((rsi > 70) | (marks >= 3))) | (x200 & (marks >= 3))
    sell[:220] = False
    for i in np.flatnonzero(sell):
        out[i] = ["SELL"]
    if v4keys is not None and len(v4keys) == n:
        boost = np.array([bool(k and (k & BULL_KEYS)) for k in v4keys])
        win = boost.copy()
        for k in range(1, 6):
            win[k:] |= boost[:-k]
        bull = (p89 | x200) & win
        bull[:220] = False
        for i in np.flatnonzero(bull):
            out[i] = out[i] + ["BULL"]
    return out


def v4_keys_for(tickers, path=None) -> dict:
    """{ticker: {date: set(v4 keys)}} from data/v4_signals.parquet (2021-05+, nightly). Own duckdb connection, read-only."""
    import os
    import duckdb
    path = path or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "v4_signals.parquet")
    out: dict = {}
    if not tickers or not os.path.exists(path):
        return out
    ph = ", ".join("?" * len(tickers))
    with duckdb.connect() as cc:
        rows = cc.execute(f"SELECT ticker, date, v4_keys FROM '{path}' WHERE ticker IN ({ph}) AND v4_keys IS NOT NULL",
                          [t.upper() for t in tickers]).fetchall()
    for t, d, k in rows:
        ks = set((k or "").split()) & (BULL_KEYS | Z10_KEYS)
        if ks:
            out.setdefault(t, {})[str(d)[:10]] = ks
    return out


def script_z10(o, h, l, c, v4keys=None):
    """Z10↑ / Z10↓ (see the Z10 note above). Needs the V4 keys (tz_z10, 4H ▲, BUY); without them nothing fires."""
    n = len(c); out = [[] for _ in range(n)]
    if v4keys is None or len(v4keys) != n or n < 40:
        return out
    has = lambda key: np.array([bool(k) and key in k for k in v4keys])
    z10, h4 = has("tz_z10"), has("x_h4_rev_today")
    buy = has("x_rev_buy_echo") | has("x_rev_buy_noecho") | has("x_brk_buy")
    tp = pd.Series((h + l + c) / 3.0)
    sma = tp.rolling(20, min_periods=20).mean()
    mad = tp.rolling(20, min_periods=20).apply(lambda x: np.abs(x - x.mean()).mean(), raw=True)
    with np.errstate(divide="ignore", invalid="ignore"):
        cci = ((tp - sma) / (0.015 * mad)).to_numpy()
    d = np.r_[0.0, np.diff(c)]
    up, dn = _rma(np.clip(d, 0, None)[1:], 14), _rma(np.clip(-d, 0, None)[1:], 14)
    with np.errstate(divide="ignore", invalid="ignore"):
        rsi = np.r_[np.nan, np.where(dn == 0, 100.0, 100 - 100 / (1 + up / dn))]
    zu = z10 & h4 & (cci <= -100)
    clim = np.array([bool(k) and bool(k & CLIMAX_KEYS) for k in v4keys])
    cw = clim.copy()
    for k in range(1, 6):
        cw[k:] |= clim[:-k]
    zd = (z10 & ~h4 & ((rsi < 40) | ((cci <= -100) & ~buy))) | (z10 & cw)
    for i in np.flatnonzero(zu & ~zd):                  # a climax Z10 is never shown as growth
        out[i] = ["Z10↑"]
    for i in np.flatnonzero(zd):
        out[i] = ["Z10↓"]
    return out


def compute(days, o, h, l, c, v, h4=None, h1=None, v4=None, rsplits=None) -> list:
    """days: daily ISO dates; h4 / h1: dict(d=dates per intraday bar, o, h, l, c) or None; v4: {date: set(keys)} or None.
    Returns [codes] per day."""
    days = [str(x)[:10] for x in days]
    if h4 is not None and len(h4["c"]):
        a4, c4 = h4_flags(h4["o"], h4["h"], h4["l"], h4["c"]); a4d, c4d = _per_day(h4["d"], [a4, c4], days)
    else:
        a4d = c4d = np.zeros(len(days), bool)
    if h1 is not None and len(h1["c"]):
        a1, c1 = h1_flags(h1["o"], h1["h"], h1["l"], h1["c"]); a1d, c1d = _per_day(h1["d"], [a1, c1], days)
    else:
        a1d = c1d = np.zeros(len(days), bool)
    A = script_a(o, h, l, c, v, a4d, a1d)
    B = script_b(o, h, l, c)
    C = script_c(days, c, c4d, c1d)
    S = script_s(o, h, l, c, [v4.get(d) for d in days] if v4 is not None else None)
    R = rs_flags(days, rsplits) if rsplits else np.zeros(len(days), bool)
    Z = script_z10(o, h, l, c, [v4.get(d) for d in days] if v4 is not None else None)
    return [A[i] + B[i] + C[i] + S[i] + Z[i] + (["RS↓"] if R[i] else []) for i in range(len(days))]


def load(ticker: str):
    """Daily bars (deduped) + 4H / 1H bars for one ticker."""
    import duckdb
    from studio.paths import ANALYTICS_DB
    from studio.db import UNIVERSE_PRIORITY_SQL as U, tf_db_path
    con = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        D = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v FROM bars
                            WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {U}) = 1 ORDER BY date""",
                        [ticker.upper()]).fetchnumpy()
    finally:
        con.close()
    out = {"daily": D}
    for tf in ("4h", "1h"):
        try:
            cc = duckdb.connect(tf_db_path(tf), read_only=True)
            X = cc.execute(f"""SELECT CAST(date AS VARCHAR) ts, open o, high h, low l, close c FROM bars WHERE ticker = ?
                               QUALIFY row_number() OVER (PARTITION BY date ORDER BY {U}) = 1 ORDER BY date""",
                           [ticker.upper()]).fetchnumpy()
            cc.close()
            out[tf] = {"d": np.array([s[:10] for s in X["ts"]]), "o": X["o"].astype(float), "h": X["h"].astype(float),
                       "l": X["l"].astype(float), "c": X["c"].astype(float)}
        except Exception:
            out[tf] = None
    return out


def for_ticker(ticker: str) -> dict:
    x = load(ticker); D = x["daily"]
    if D is None or len(D["c"]) == 0:
        return {}
    try:
        v4 = v4_keys_for([ticker]).get(ticker.upper(), {})
    except Exception:
        v4 = None
    try:
        rsd = rsplit_dates([ticker]).get(ticker.upper())
    except Exception:
        rsd = None
    ev = compute(D["d"], D["o"].astype(float), D["h"].astype(float), D["l"].astype(float), D["c"].astype(float),
                 D["v"].astype(float), x.get("4h"), x.get("1h"), v4, rsd)
    return {d: e for d, e in zip(D["d"], ev) if e}


def attach_bars(result: list, ticker: str) -> None:
    """Adds `rita` (list of codes) to the bars of /api/bar_signals (tf=1d)."""
    m = for_ticker(ticker)
    for b in result:
        e = m.get(str(b.get("date"))[:10])
        if e:
            b["rita"] = e


_STORE: list = [0.0, {}]


def latest_map(ttl: int = 1800) -> dict:
    """{ticker: (date, codes str)} — the LATEST day with RITA codes per ticker (data/rita_signals.parquet, nightly)."""
    import os
    import time
    if _STORE[1] and time.time() - _STORE[0] < ttl:
        return _STORE[1]
    out: dict = {}
    try:
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "rita_signals.parquet")
        if os.path.exists(path):
            import duckdb
            with duckdb.connect() as _c:                  # own connection, never the shared default (deadlock 2026-11-11)
                rows = _c.execute(f"SELECT ticker, max(date), arg_max(rita, date) FROM '{path}' GROUP BY 1").fetchall()
            out = {str(t).upper(): (str(d)[:10], str(r or "")) for t, d, r in rows}
    except Exception:
        pass
    _STORE[0], _STORE[1] = time.time(), out
    return out


def attach_latest(results: list) -> list:
    """Ultra rows: `rita` = codes of the row's own scan date only (a code from an older day is not today's signal)."""
    m = latest_map()
    for r in results:
        st = m.get((r.get("ticker") or "").upper())
        if not st:
            continue
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10]
        if sd and sd != st[0]:
            continue
        r["rita"] = st[1].split(); r["rita_date"] = st[0]
    return results


if __name__ == "__main__":
    import sys
    sys.path.insert(0, ".")
    t = sys.argv[1] if len(sys.argv) > 1 else "AMD"
    m = for_ticker(t)
    for d in sorted(m)[-25:]:
        print(d, " ".join(m[d]))
    print("total days with RITA codes:", len(m))
