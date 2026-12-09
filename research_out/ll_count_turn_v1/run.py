"""LL_COUNT_TURN_V1 — descriptive (no returns): after how many consecutive lower lows (LL1, LL2, LL3 …) does the next low turn
into a higher low (HL1)? Does the count matter beyond the depth of the fall? User 2026-12-09 ("ramdeni LL shemdeg xdeba
shemobruneba?"), 5-line plan approved ("ki, daiwye").

Pivots = the app's swing chips (same 3-3 scan as research_out/lh_count_turn_v1, parity 60/60 with swing_classifier): a pivot is
KNOWN on its confirmation bar (pivot + 3). Low side: HL (> previous pivot low) / LL (<) / EQL (=). LL run m = lower lows in a row
since the last HL (HL restarts it, EQL neutral, unknown before the first HL of a series).
  A  m at the moment the next HL (= HL1) is confirmed — distribution.
  B  at every LLm: P(the next non-equal low is an HL) = p_turn, m = 1, 2, 3, 4, 5+; bars to that HL.
     Depth control: (last HH pivot high − this LL low) / ATR at the confirmation bar, terciles over the liquid-500 LL states.
  C  HL1 → HL2: P(the next non-equal low after the HL1 is again an HL), by m.
Pre-registered: the count MATTERS if p_turn(LL1) − p_turn(LL3+) differs by ≥ 5 pp with the same sign in all three eras
(2004-12 / 2013-21 / 2022-26) and all three price bands (< 21 / 21-89 / ≥ 89); it matters BEYOND DEPTH if the same-sign
difference is ≥ 3 pp in all three depth terciles; otherwise memoryless / depth only. Unresolved states (no later non-equal low)
are dropped and counted.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/ll_count_turn_v1/run.py
"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21  # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
HL_, LL_, EQL_ = 4, 5, 6
ERAS = (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))
BANDS = (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))


@njit(cache=False)
def scan_lows(h, l, starts, ends):
    """low-side swing events (HL / LL / EQL) in the order they become known, with the LL run m BEFORE the event (HL: how many
    LLs preceded it; LL: its own number = run after), the pivot low, and the last HH pivot high known at that moment.
    The high side is tracked only to know the last HH (same pivot rules and the app's one-type-per-bar quirk)."""
    cap = len(h)
    row = np.empty(cap, np.int64); ser = np.empty(cap, np.int64); typ = np.empty(cap, np.int8)
    m_ = np.empty(cap, np.int32); piv = np.empty(cap, np.float64); hhp = np.empty(cap, np.float64)
    k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; pl = -1.0; run = -1; last_hh = np.nan
        for c in range(s + 6, e):
            i = c - 3
            mx = h[i - 3]; mn = l[i - 3]
            for j in range(i - 2, i + 4):
                if h[j] > mx:
                    mx = h[j]
                if l[j] < mn:
                    mn = l[j]
            isl = l[i] == mn
            if h[i] == mx and isl and pl > 0:
                ph = h[i]
            elif h[i] == mx:
                if ph > 0 and h[i] > ph:
                    last_hh = h[i]
                ph = h[i]
            if isl:
                p = l[i]
                if pl > 0:
                    if p > pl:
                        t = HL_; mm = run; run = 0
                    elif p < pl:
                        t = LL_
                        if run >= 0:
                            run += 1; mm = run
                        else:
                            mm = -1
                    else:
                        t = EQL_; mm = run
                    row[k] = c; ser[k] = si; typ[k] = t; m_[k] = mm; piv[k] = p; hhp[k] = last_hh; k += 1
                pl = p
    return row[:k], ser[:k], typ[:k], m_[:k], piv[:k], hhp[:k]


@njit(cache=False)
def next_low(row, ser, typ):
    """for each event: the next non-equal low event (row, type) in the same series."""
    n = len(row)
    nr = np.full(n, -1, np.int64); nt = np.zeros(n, np.int8)
    a_r = -1; a_t = 0; cur = -1
    for x in range(n - 1, -1, -1):
        if ser[x] != cur:
            cur = ser[x]; a_r = -1; a_t = 0
        nr[x] = a_r; nt[x] = a_t
        if typ[x] == HL_ or typ[x] == LL_:
            a_r = row[x]; a_t = typ[x]
    return nr, nt


@njit(cache=False)
def ema_series(c, starts, ends, span):
    out = np.full(len(c), np.nan); a = 2.0 / (span + 1.0)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]; m = c[s]
        for j in range(s, e):
            m = c[j] if j == s else a * c[j] + (1 - a) * m
            if j - s >= span:
                out[j] = m
    return out


def pct(x):
    return None if len(x) == 0 else round(float(np.mean(x)) * 100, 1)


def main():
    bk = Book21(first="2004-01-02", last="2026-10-28")
    B = bk.B
    tk = bk.tk; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    dv = bk.c * B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    e200 = ema_series(bk.c, starts, ends, 200)
    row, ser, typ, mm, piv, hhp = scan_lows(bk.h, bk.l, starts, ends)
    nr, nt = next_low(row, ser, typ)
    log("frame", bk.n, "low events", len(row), {"HL": int((typ == HL_).sum()), "LL": int((typ == LL_).sum()), "EQL": int((typ == EQL_).sum())})
    yr = bk.D[row].astype("U4"); cl = bk.c[row]; up200 = bk.c[row] > e200[row]
    atr = bk.atrp[row] * bk.c[row]                                # atrp = ATR / close (a fraction)
    depth = (hhp - piv) / atr                                     # last HH high → this low, in ATRs (NaN without an HH / ATR)
    res = {"frame_rows": int(bk.n), "low_events": int(len(row))}
    cuts = None
    for uni, U in (("liquid500", L5), ("all_eligible", bk.ok)):
        R = {}
        inU = U[row]
        # A — LL run before each HL1
        a = inU & (typ == HL_) & (mm >= 1)
        M = np.minimum(mm[a], 5)
        R["A_LLs_before_HL1"] = {"n": int(a.sum()), "share_%": {("5+" if k == 5 else str(k)): pct(M == k) for k in range(1, 6)}}
        # B — hazard after LLm
        b = inU & (typ == LL_) & (mm >= 1)
        res_b = nr[b] >= 0
        R["B_censored"] = int((~res_b).sum())
        b = b.copy(); b[b] = res_b
        m = np.minimum(mm[b], 5); turn = nt[b] == HL_; bars = (nr[b] - row[b]).astype(float)
        yb, cb, ub, db = yr[b], cl[b], up200[b], depth[b]
        if cuts is None:
            cuts = np.nanpercentile(db, [33.33, 66.67]); res["depth_tercile_cuts_atr"] = [round(float(x), 2) for x in cuts]

        def hz(sel):
            o = {}
            for k in range(1, 6):
                s_ = sel & (m == k)
                o["LL5+" if k == 5 else f"LL{k}"] = {"n": int(s_.sum()), "p_turn": pct(turn[s_]),
                                                     "bars_to_HL_median": None if not (s_ & turn).any() else float(np.median(bars[s_ & turn]))}
            s3 = sel & (m >= 3)
            o["LL3+"] = {"n": int(s3.sum()), "p_turn": pct(turn[s3])}
            p1, p3 = o["LL1"]["p_turn"], o["LL3+"]["p_turn"]
            o["diff_LL1_minus_LL3+"] = None if p1 is None or p3 is None else round(p1 - p3, 1)
            return o
        allb = np.ones(len(m), bool)
        R["B_hazard"] = hz(allb)
        R["B_eras"] = {en: hz((yb >= lo) & (yb <= hi)) for en, lo, hi in ERAS}
        R["B_bands"] = {bn: hz((cb >= lo) & (cb < hi)) for bn, lo, hi in BANDS}
        R["B_ema200"] = {"above": hz(ub), "below": hz(~ub)}
        R["B_depth"] = {"shallow": hz(db <= cuts[0]), "mid": hz((db > cuts[0]) & (db <= cuts[1])), "deep": hz(db > cuts[1]),
                        "no_HH_or_ATR": hz(~np.isfinite(db))}
        R["B_depth_median_atr_by_m"] = {("LL5+" if k == 5 else f"LL{k}"): (None if not np.isfinite(db[m == k]).any()
                                                                         else round(float(np.nanmedian(db[m == k])), 2)) for k in range(1, 6)}
        R["B_years_diff"] = {y: hz(yb == y)["diff_LL1_minus_LL3+"] for y in sorted(set(yb))}
        de = [R["B_eras"][e]["diff_LL1_minus_LL3+"] for e, _, _ in ERAS] + [R["B_bands"][x]["diff_LL1_minus_LL3+"] for x, _, _ in BANDS]
        dd = [R["B_depth"][x]["diff_LL1_minus_LL3+"] for x in ("shallow", "mid", "deep")]
        matters = all(d is not None and d >= 5 for d in de) or all(d is not None and d <= -5 for d in de)
        beyond = matters and (all(d is not None and d >= 3 for d in dd) if de[0] > 0 else all(d is not None and d <= -3 for d in dd))
        R["criterion"] = {"diffs_eras_then_bands": de, "diffs_depth_terciles": dd, "count_matters": bool(matters),
                          "beyond_depth": bool(beyond)}
        # C — HL1 → HL2 by the LL run before the HL1
        cm = inU & (typ == HL_) & (mm >= 1) & (nr >= 0)
        Mc = np.minimum(mm[cm], 5); hl2 = nt[cm] == HL_
        R["C_HL2_after_HL1"] = {("m=5+" if k == 5 else f"m={k}"): {"n": int((Mc == k).sum()), "p_HL2": pct(hl2[Mc == k])} for k in range(1, 6)}
        R["C_HL2_all"] = {"n": int(cm.sum()), "p_HL2": pct(hl2)}
        res[uni] = R
        log(uni, "A", R["A_LLs_before_HL1"], "\n  B", {k: (v["n"], v["p_turn"]) for k, v in R["B_hazard"].items() if isinstance(v, dict)},
            "diff", R["B_hazard"]["diff_LL1_minus_LL3+"], "\n  depth", {x: R["B_depth"][x]["diff_LL1_minus_LL3+"] for x in R["B_depth"]},
            "\n  criterion", R["criterion"])
    json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
