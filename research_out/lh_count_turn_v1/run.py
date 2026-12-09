"""LH_COUNT_TURN_V1 — descriptive (no returns): after how many lower highs does the turn come — LL → HL1, then HL2?
User 2026-12-09 ("ramdeni LH1,2,3 Semdeg iwyeba xolme Semobruneba anu LL-HL1 da LL-HL1-HL2"), 5-line plan approved ("ki, daiwye").

Pivots = the app's swing chips (analyzers/tz_wlnbb/swing_classifier.classify_swings + number_swings): 3-3 window, equal values
count, a pivot is KNOWN on its confirmation bar (pivot + 3). High: HH (> previous pivot high) / LH (<) / EQH (=); low: HL / LL / EQL.
Numbering: LL restarts the HL count, HH the LH count, EQL / EQH are neutral, unknown before the first LL / HH of a series.

Measured on Book21 (20-year stitched 1D frame), states on liquid-500 rows (top 500 Book21-eligible names by close × avg_vol_20d of
that day), full eligible universe as robustness:
  A  K = lower highs since the last HH at the moment an HL1 (first higher low after a lower low) is confirmed — distribution.
  B  at every LHk confirmation (k = 1, 2, 3, 4+): P(an HL1 is confirmed before the next LH) = p_turn; plus which of HL1 / LH / HH
     comes first, and bars to the HL1.
  C  at every HL1 with K preceding LHs: P(the next non-equal low is an HL, i.e. HL2, rather than an LL).
Pre-registered criterion: the count MATTERS if p_turn(LH1) − p_turn(LH3+) differs by ≥ 5 pp with the same sign in all three eras
(2004-12 / 2013-21 / 2022-26) and all three price bands (< 21 / 21-89 / ≥ 89); otherwise memoryless.
States whose outcome never resolves before the series end are dropped (right-censored) and counted.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/lh_count_turn_v1/run.py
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
HH_, LH_, EQH_, HL_, LL_, EQL_ = 1, 2, 3, 4, 5, 6
NAMES = {HH_: "HH", LH_: "LH", EQH_: "EQH", HL_: "HL", LL_: "LL", EQL_: "EQL"}
ERAS = (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))
BANDS = (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))


@njit(cache=False)
def scan(h, l, starts, ends):
    """confirmed swing events per series, in the order they become known (confirmation bar c = pivot + 3; high before low)."""
    cap = len(h)
    row = np.empty(cap, np.int64); ser = np.empty(cap, np.int64); typ = np.empty(cap, np.int8)
    num = np.empty(cap, np.int32); lhr = np.empty(cap, np.int32); hlr = np.empty(cap, np.int32)
    k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; pl = -1.0; lh = -1; hl = -1
        for c in range(s + 6, e):
            i = c - 3
            mx = h[i - 3]; mn = l[i - 3]
            for j in range(i - 2, i + 4):
                if h[j] > mx:
                    mx = h[j]
                if l[j] < mn:
                    mn = l[j]
            isl = l[i] == mn
            # the app (classify_swings) writes ONE swing_type per bar and the low overwrites the high, so a bar that is a typed
            # pivot low emits no high chip; its high still becomes the previous pivot high
            if h[i] == mx and isl and pl > 0:
                ph = h[i]
            elif h[i] == mx:
                p = h[i]
                if ph > 0:
                    if p > ph:
                        t = HH_; lh = 0; n = 0
                    elif p < ph:
                        t = LH_
                        if lh >= 0:
                            lh += 1; n = lh
                        else:
                            n = -1
                    else:
                        t = EQH_; n = -1
                    row[k] = c; ser[k] = si; typ[k] = t; num[k] = n; lhr[k] = lh; hlr[k] = hl; k += 1
                ph = p
            if isl:
                p = l[i]
                if pl > 0:
                    if p > pl:
                        t = HL_
                        if hl >= 0:
                            hl += 1; n = hl
                        else:
                            n = -1
                    elif p < pl:
                        t = LL_; hl = 0; n = 0
                    else:
                        t = EQL_; n = -1
                    row[k] = c; ser[k] = si; typ[k] = t; num[k] = n; lhr[k] = lh; hlr[k] = hl; k += 1
                pl = p
    return row[:k], ser[:k], typ[:k], num[:k], lhr[:k], hlr[:k]


@njit(cache=False)
def nexts(row, ser, typ, num):
    """for each event: confirmation row of the next HL1 / LH / HH / any non-equal low (and its type) in the same series."""
    n = len(row)
    nh1 = np.full(n, -1, np.int64); nlh = np.full(n, -1, np.int64); nhh = np.full(n, -1, np.int64)
    nlow = np.full(n, -1, np.int64); nlowt = np.zeros(n, np.int8)
    a_h1 = -1; a_lh = -1; a_hh = -1; a_low = -1; a_lowt = 0; cur = -1
    for x in range(n - 1, -1, -1):
        if ser[x] != cur:
            cur = ser[x]; a_h1 = -1; a_lh = -1; a_hh = -1; a_low = -1; a_lowt = 0
        nh1[x] = a_h1; nlh[x] = a_lh; nhh[x] = a_hh; nlow[x] = a_low; nlowt[x] = a_lowt
        t = typ[x]
        if t == HL_ and num[x] == 1:
            a_h1 = row[x]
        if t == LH_:
            a_lh = row[x]
        if t == HH_:
            a_hh = row[x]
        if t == HL_ or t == LL_:
            a_low = row[x]; a_lowt = t
    return nh1, nlh, nhh, nlow, nlowt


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
    log("frame", bk.n, "series", len(starts), "ok", int(bk.ok.sum()), "liquid-500 rows", int(L5.sum()))
    e200 = ema_series(bk.c, starts, ends, 200)
    row, ser, typ, num, lhr, hlr = scan(bk.h, bk.l, starts, ends)
    nh1, nlh, nhh, nlow, nlowt = nexts(row, ser, typ, num)
    log("events", len(row), {NAMES[t]: int((typ == t).sum()) for t in NAMES})
    INF = np.iinfo(np.int64).max
    f = lambda a: np.where(a < 0, INF, a)
    yr = bk.D[row].astype("U4"); cl = bk.c[row]; up200 = bk.c[row] > e200[row]
    res = {"frame_rows": int(bk.n), "events": {NAMES[t]: int((typ == t).sum()) for t in NAMES}}

    for uni, U in (("liquid500", L5), ("all_eligible", bk.ok)):
        R = {}
        inU = U[row]
        # ── A: K at HL1
        a = inU & (typ == HL_) & (num == 1) & (lhr >= 0)
        K = np.minimum(lhr[a], 4)
        R["A_K_at_HL1"] = {"n": int(a.sum()), "share_%": {("4+" if k == 4 else str(k)): pct(K == k) for k in range(5)}}
        # ── B: hazard after LHk
        b = inU & (typ == LH_) & (num >= 1)
        h1, lhn, hhn = f(nh1[b]), f(nlh[b]), f(nhh[b])
        resolved = (h1 < INF) | (lhn < INF)
        kk = np.minimum(num[b], 4); turn = h1 < lhn
        first = np.where((h1 < lhn) & (h1 < hhn), "HL1", np.where((hhn < lhn) & (hhn < h1), "HH", np.where(lhn < INF, "LH", "none")))
        bars = (h1 - row[b]).astype(float); bars[~turn] = np.nan
        def hz(m):
            m = m & resolved
            o = {}
            for k in (1, 2, 3, 4):
                mk = m & (kk == k)
                o["LH4+" if k == 4 else f"LH{k}"] = {"n": int(mk.sum()), "p_turn": pct(turn[mk]),
                                                     "first_HL1": pct(first[mk] == "HL1"), "first_HH": pct(first[mk] == "HH"),
                                                     "first_LH": pct(first[mk] == "LH"),
                                                     "bars_to_HL1_median": None if not (mk & turn).any() else float(np.nanmedian(bars[mk & turn]))}
            m3 = m & (kk >= 3)
            o["LH3+"] = {"n": int(m3.sum()), "p_turn": pct(turn[m3])}
            d = None if o["LH1"]["p_turn"] is None or o["LH3+"]["p_turn"] is None else round(o["LH1"]["p_turn"] - o["LH3+"]["p_turn"], 1)
            o["diff_LH1_minus_LH3+"] = d
            return o
        allb = np.ones(len(kk), bool)
        R["B_hazard"] = hz(allb)
        R["B_censored"] = int((~resolved).sum())
        yb = yr[b]; cb = cl[b]; ub = up200[b]
        R["B_eras"] = {en: hz((yb >= lo) & (yb <= hi)) for en, lo, hi in ERAS}
        R["B_bands"] = {bn: hz((cb >= lo) & (cb < hi)) for bn, lo, hi in BANDS}
        R["B_ema200"] = {"above": hz(ub), "below": hz(~ub)}
        R["B_years_diff"] = {y: hz(yb == y)["diff_LH1_minus_LH3+"] for y in sorted(set(yb))}
        diffs = [R["B_eras"][e]["diff_LH1_minus_LH3+"] for e, _, _ in ERAS] + [R["B_bands"][x]["diff_LH1_minus_LH3+"] for x, _, _ in BANDS]
        same = all(d is not None and d >= 5 for d in diffs) or all(d is not None and d <= -5 for d in diffs)
        R["criterion"] = {"diffs_eras_then_bands": diffs, "count_matters": bool(same)}
        # ── C: HL2 after HL1 by K
        cm = inU & (typ == HL_) & (num == 1) & (lhr >= 0) & (nlow >= 0)
        Kc = np.minimum(lhr[cm], 4); hl2 = nlowt[cm] == HL_
        R["C_HL2_after_HL1"] = {("K=4+" if k == 4 else f"K={k}"): {"n": int((Kc == k).sum()), "p_HL2": pct(hl2[Kc == k])} for k in range(5)}
        R["C_HL2_all"] = {"n": int(cm.sum()), "p_HL2": pct(hl2)}
        # ── D (control, added before reporting — the B rise could be mechanical: HL1 needs an LL first, and at LH1 the lows
        #    often still form an HL sequence, while at LH3 an LL has usually printed). At every LL with K lower highs since the
        #    last HH: P(the next non-equal low is an HL = HL1). Same eras / bands / EMA200 splits.
        d = inU & (typ == LL_) & (lhr >= 0) & (nlow >= 0)
        Kd = np.minimum(lhr[d], 4); turn_d = nlowt[d] == HL_
        def hzd(m):
            o = {("K=4+" if k == 4 else f"K={k}"): {"n": int((m & (Kd == k)).sum()), "p_HL1": pct(turn_d[m & (Kd == k)])} for k in range(5)}
            o["K=3+"] = {"n": int((m & (Kd >= 3)).sum()), "p_HL1": pct(turn_d[m & (Kd >= 3)])}
            a1, a3 = o["K=1"]["p_HL1"], o["K=3+"]["p_HL1"]
            o["diff_K1_minus_K3+"] = None if a1 is None or a3 is None else round(a1 - a3, 1)
            return o
        yd = yr[d]; cd_ = cl[d]; ud = up200[d]
        R["D_after_LL"] = hzd(np.ones(len(Kd), bool))
        R["D_eras"] = {en: hzd((yd >= lo) & (yd <= hi)) for en, lo, hi in ERAS}
        R["D_bands"] = {bn: hzd((cd_ >= lo) & (cd_ < hi)) for bn, lo, hi in BANDS}
        R["D_ema200"] = {"above": hzd(ud), "below": hzd(~ud)}
        R["D_years_diff"] = {y: hzd(yd == y)["diff_K1_minus_K3+"] for y in sorted(set(yd))}
        # ── E (control): the B hazard only where an LL is already the latest low state (hl run 0) at the LHk
        e_ = hlr[b] == 0
        R["E_hazard_after_LL_state"] = hz(e_)
        R["E_share_LL_state_by_k"] = {f"LH{k}" if k < 4 else "LH4+": pct(e_[(kk == k) & resolved]) for k in (1, 2, 3, 4)}
        res[uni] = R
        log(uni, "A", R["A_K_at_HL1"], "\n  B", {k: (v["n"], v["p_turn"]) for k, v in R["B_hazard"].items() if isinstance(v, dict)},
            "diff", R["B_hazard"]["diff_LH1_minus_LH3+"], "criterion", R["criterion"],
            "\n  D", {k: (v["n"], v["p_HL1"]) for k, v in R["D_after_LL"].items() if isinstance(v, dict)}, "diff", R["D_after_LL"]["diff_K1_minus_K3+"],
            "\n  E", {k: (v["n"], v["p_turn"]) for k, v in R["E_hazard_after_LL_state"].items() if isinstance(v, dict)},
            "LL-state share", R["E_share_LL_state_by_k"])
    json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
