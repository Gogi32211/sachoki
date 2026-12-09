"""HH / LH / HL / LL swing classifier with **forward** pivot-to-pivot returns.

Adds per-bar swing context to a per-ticker OHLCV DataFrame. Must run on
data sorted oldest→newest.

Two metrics:
    swing_ret_from_prev  : backward-looking, % from previous same-direction
                           pivot to this one. LIVE-SAFE (no lookahead).
    fwd_swing_ret        : forward-looking, % from this pivot to the NEXT
                           opposite-direction pivot. **RESEARCH_ONLY**
                           (requires future bars — must NOT enter live trade
                           rules; used in replay analytics + backtesting).

Direction convention for fwd_swing_ret:
    pivot LOW  → next pivot HIGH : fwd_swing_ret > 0 means price rose (bull)
    pivot HIGH → next pivot LOW  : fwd_swing_ret < 0 means price fell (bear)

Empirical SP500 1D edge (60-ticker sample):
    HL fwd_avg +9.98%, win 97.2%, avg bars 6.3
    LL fwd_avg +9.69%, win 97.2%, avg bars 6.5
    HH fwd_avg −8.11%, win 98.4%, avg bars 5.6
    LH fwd_avg −8.30%, win 98.5%, avg bars 5.3
    → fwd is ~3.3× larger than fixed-5d return and a much cleaner signal.

Pivot detection uses pivot_left=3, pivot_right=3 (same as
backend/analyzers/pivot_swing/pivot_detector.py — confirmed pivot,
no lookahead in the pivot detection itself).
"""
from __future__ import annotations
import pandas as pd
import numpy as np


def classify_swings(
    df: pd.DataFrame,
    pivot_left: int = 3,
    pivot_right: int = 3,
) -> pd.DataFrame:
    """
    Add swing classification columns to a per-ticker OHLCV DataFrame.

    Returns a copy of df with:
        swing_type          : str   — "HH" | "LH" | "HL" | "LL" | ""
        swing_ret_from_prev : float — % from previous same-direction pivot
                                      (backward, LIVE-SAFE context)
        fwd_swing_ret       : float — % to NEXT opposite-direction pivot
                                      (forward, RESEARCH_ONLY)
        fwd_swing_bars      : float — bars to next opposite-direction pivot
        is_pivot_high       : bool
        is_pivot_low        : bool
    """
    n = len(df)
    swing_type:           list[str]   = [""] * n
    swing_ret_from_prev:  list[float] = [np.nan] * n
    fwd_swing_ret:        list[float] = [np.nan] * n
    fwd_swing_bars:       list[float] = [np.nan] * n
    is_pivot_high:        list[bool]  = [False] * n
    is_pivot_low:         list[bool]  = [False] * n

    if n == 0 or "high" not in df.columns or "low" not in df.columns:
        df = df.copy()
        df["swing_type"]          = swing_type
        df["swing_ret_from_prev"] = swing_ret_from_prev
        df["fwd_swing_ret"]       = fwd_swing_ret
        df["fwd_swing_bars"]      = fwd_swing_bars
        df["is_pivot_high"]       = is_pivot_high
        df["is_pivot_low"]        = is_pivot_low
        return df

    high_arr = df["high"].to_numpy()
    low_arr  = df["low"].to_numpy()

    # ── Step 1: confirmed pivot detection ──────────────────────────────────
    for i in range(pivot_left, n - pivot_right):
        w = slice(i - pivot_left, i + pivot_right + 1)
        if high_arr[i] == high_arr[w].max():
            is_pivot_high[i] = True
        if low_arr[i] == low_arr[w].min():
            is_pivot_low[i] = True

    highs = [i for i in range(n) if is_pivot_high[i]]
    lows  = [i for i in range(n) if is_pivot_low[i]]

    # ── Step 2: backward classification (HH/LH vs previous high; HL/LL vs previous low)
    prev_hp = None
    for i in highs:
        p = float(high_arr[i])
        if prev_hp is not None and prev_hp > 0:
            swing_type[i] = "HH" if p > prev_hp else "LH"
            swing_ret_from_prev[i] = (p / prev_hp - 1.0) * 100.0
        prev_hp = p

    prev_lp = None
    for i in lows:
        p = float(low_arr[i])
        if prev_lp is not None and prev_lp > 0:
            swing_type[i] = "HL" if p > prev_lp else "LL"
            swing_ret_from_prev[i] = (p / prev_lp - 1.0) * 100.0
        prev_lp = p

    # ── Step 3: forward return to next opposite pivot (RESEARCH_ONLY) ──────
    # pivot LOW  → next pivot HIGH  (positive = bullish move)
    # pivot HIGH → next pivot LOW   (negative = bearish move)
    for i in lows:
        nxt_highs = [h for h in highs if h > i]
        if nxt_highs:
            j = nxt_highs[0]
            lo_i = float(low_arr[i])
            if lo_i > 0:
                fwd_swing_ret[i]  = (float(high_arr[j]) / lo_i - 1.0) * 100.0
                fwd_swing_bars[i] = float(j - i)

    for i in highs:
        nxt_lows = [l for l in lows if l > i]
        if nxt_lows:
            j = nxt_lows[0]
            hi_i = float(high_arr[i])
            if hi_i > 0:
                fwd_swing_ret[i]  = (float(low_arr[j]) / hi_i - 1.0) * 100.0
                fwd_swing_bars[i] = float(j - i)

    df = df.copy()
    df["swing_type"]          = swing_type
    df["swing_ret_from_prev"] = swing_ret_from_prev
    df["fwd_swing_ret"]       = fwd_swing_ret
    df["fwd_swing_bars"]      = fwd_swing_bars
    df["is_pivot_high"]       = is_pivot_high
    df["is_pivot_low"]        = is_pivot_low
    return df


def confirmed_swing_chips(df: pd.DataFrame, pivot_right: int = 3) -> list:
    """Swing chips placed on the bar where they become KNOWN (user 2026-11-01: "signali candes im barze sadac signali
    realurad movidoda da ara galamazebuli") — a 3-3 pivot is only a pivot once 3 more bars exist, so the chip for the
    pivot at i is emitted at i + pivot_right. Needs classify_swings' columns (swing_type, swing_ret_from_prev,
    is_pivot_high/low). Returns, per bar, None or a dict:
        chip  "HL" | "LL" | "EQL" | "LL·sHL" | "HH" | "LH" | "EQH" | "HH·sLH"
        piv   index of the pivot bar it describes, price = that pivot's low/high
        ref   (index, price) of the protected level when the chip carries a structure suffix

    Structure suffix. The plain label compares a pivot with the PREVIOUS pivot of its side, which is often an internal
    pivot of the same correction (OKLO 2025-07-02: 50.08 < 52.12 of 06-23 → "LL", yet the leg that made the 06-16
    higher high started at 45.05 on 06-04, still intact). The protected low is the lowest low between the last two
    pivot highs ending in the most recent HH; while no bar has traded below it, a lower pivot low is an internal LL and
    a structural higher low → "LL·sHL". Mirror image for highs (an internal HH under the high that made the last LL →
    "HH·sLH"). Uses only bars up to the confirmation bar. Display only — no edge was measured on any swing label.
    """
    n = len(df)
    out: list = [None] * n
    if n == 0 or "swing_type" not in df.columns:
        return out
    hi = df["high"].to_numpy(float); lo = df["low"].to_numpy(float)
    st = df["swing_type"].tolist(); ret = df["swing_ret_from_prev"].to_numpy(float)
    ph = np.flatnonzero(df["is_pivot_high"].to_numpy(bool)); pl = np.flatnonzero(df["is_pivot_low"].to_numpy(bool))

    def protected(i, side):
        """low side: protected low of the most recent HH pivot high before i; high side: mirror."""
        piv_same, piv_other = (ph, pl) if side == "low" else (pl, ph)
        want = "HH" if side == "low" else "LL"
        cand = [p for p in piv_same if p < i and st[p] == want]
        if not cand:
            return None
        k = cand[-1]
        before = [p for p in piv_same if p < k]
        a = before[-1] if before else max(0, k - 60)
        seg = slice(a, k + 1)
        if side == "low":
            j = a + int(np.argmin(lo[seg])); lvl = lo[j]
            intact = lo[j + 1:i + 1].min() > lvl if i > j else False
        else:
            j = a + int(np.argmax(hi[seg])); lvl = hi[j]
            intact = hi[j + 1:i + 1].max() < lvl if i > j else False
        return (j, float(lvl)) if intact else None

    for side, piv in (("low", pl), ("high", ph)):
        for i in piv:
            c = i + pivot_right
            s = st[i] if side == "low" or st[i] not in ("HL", "LL") else ""
            if c >= n or s not in (("HL", "LL") if side == "low" else ("HH", "LH")):
                continue
            chip, ref = s, None
            if s in ("LL", "LH") and ret[i] == 0.0:
                chip = "EQL" if s == "LL" else "EQH"
            elif s == "LL" or s == "HH":
                ref = protected(i, side)
                if ref is not None:
                    chip = "LL·sHL" if s == "LL" else "HH·sLH"
            rec = {"chip": chip, "piv": int(i), "price": float(lo[i] if side == "low" else hi[i]),
                   "ref": [int(ref[0]), ref[1]] if ref else None}
            if out[c] is None:
                out[c] = [rec]
            else:
                out[c].append(rec)
    number_swings(out)
    return out


def number_swings(chips: list) -> tuple:
    """HL1, HL2 … after a lower low and LH1, LH2 … after a higher high (user 2026-12-09: "LL-is pirveli HL da meore HL").
    Walks the chips in the order they become known (confirmation bar, then pivot) and sets rec["n"] on every HL / LH:
    LL and LL·sHL restart the HL count, EQL leaves it as it is (an equal low neither raises nor breaks the sequence);
    mirror for highs (HH / HH·sLH restart, EQH neutral). Before the first LL (HH) of the frame the count is unknown, so
    those HL (LH) chips get no number. Returns per-bar running counts (hl, lh) KNOWN at each bar — None while unknown.
    Idempotent; uses only chips confirmed up to each bar (no lookahead)."""
    hl = lh = None
    run_hl: list = []; run_lh: list = []
    for v in chips:
        for r in sorted(v or [], key=lambda x: x["piv"]):
            c = r["chip"]; r.pop("n", None)
            if c in ("LL", "LL·sHL"):
                hl = 0
            elif c == "HL" and hl is not None:
                hl += 1; r["n"] = hl
            elif c in ("HH", "HH·sLH"):
                lh = 0
            elif c == "LH" and lh is not None:
                lh += 1; r["n"] = lh
        run_hl.append(hl); run_lh.append(lh)
    return run_hl, run_lh
