"""HH_COUNT_TURN_V1 — descriptive (no returns): after how many consecutive higher highs (HH1, HH2, HH3 …) does the next high turn
into a lower high (LH1)? Does the count matter beyond the height of the rise? User 2026-12-09 ("HH-is ramdeni shemdeg xdeba
shemobruneba?"), 5-line plan approved ("ki, daiwye"). Mirror of research_out/ll_count_turn_v1.

Pivots = the app's swing chips (same 3-3 scan, parity 60/60 with swing_classifier): KNOWN on the confirmation bar (pivot + 3).
High side: HH (> previous pivot high) / LH (<) / EQH (=); a bar that is also a typed pivot low emits no high chip (app quirk).
HH run m = higher highs in a row since the last LH (LH restarts it, EQH neutral, unknown before the first LH of a series).
  A  m at the moment the next LH (= LH1) is confirmed — distribution.
  B  at every HHm: P(the next non-equal high is an LH) = p_turn, m = 1 … 5+; bars to that LH.
     Height control: (this HH high − last LL pivot low) / ATR at the confirmation bar, terciles over the liquid-500 HH states.
  C  LH1 → LH2: P(the next non-equal high after the LH1 is again an LH), by m.
Pre-registered: the count MATTERS if p_turn(HH1) − p_turn(HH3+) differs by ≥ 5 pp with the same sign in all three eras and all
three price bands; BEYOND HEIGHT if the same-sign difference is ≥ 3 pp in all three height terciles; otherwise memoryless.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/hh_count_turn_v1/run.py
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
HH_, LH_, EQH_ = 1, 2, 3
ERAS = (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))
BANDS = (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))


@njit(cache=False)
def scan_highs(h, l, starts, ends):
    """high-side swing events (HH / LH / EQH) in the order they become known, with the HH run m (HH: its own number; LH: how
    many HHs preceded it), the pivot high and the last LL pivot low known at that moment."""
    cap = len(h)
    row = np.empty(cap, np.int64); ser = np.empty(cap, np.int64); typ = np.empty(cap, np.int8)
    m_ = np.empty(cap, np.int32); piv = np.empty(cap, np.float64); llp = np.empty(cap, np.float64)
    k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; pl = -1.0; run = -1; last_ll = np.nan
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
                ph = h[i]                                  # the low wins this bar's single swing_type: no high chip
            elif h[i] == mx:
                p = h[i]
                if ph > 0:
                    if p > ph:
                        t = HH_
                        if run >= 0:
                            run += 1; mm = run
                        else:
                            mm = -1
                    elif p < ph:
                        t = LH_; mm = run; run = 0
                    else:
                        t = EQH_; mm = run
                    row[k] = c; ser[k] = si; typ[k] = t; m_[k] = mm; piv[k] = p; llp[k] = last_ll; k += 1
                ph = p
            if isl:
                if pl > 0 and l[i] < pl:
                    last_ll = l[i]
                pl = l[i]
    return row[:k], ser[:k], typ[:k], m_[:k], piv[:k], llp[:k]


@njit(cache=False)
def next_high(row, ser, typ):
    n = len(row)
    nr = np.full(n, -1, np.int64); nt = np.zeros(n, np.int8)
    a_r = -1; a_t = 0; cur = -1
    for x in range(n - 1, -1, -1):
        if ser[x] != cur:
            cur = ser[x]; a_r = -1; a_t = 0
        nr[x] = a_r; nt[x] = a_t
        if typ[x] == HH_ or typ[x] == LH_:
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
    row, ser, typ, mm, piv, llp = scan_highs(bk.h, bk.l, starts, ends)
    nr, nt = next_high(row, ser, typ)
    log("frame", bk.n, "high events", len(row), {"HH": int((typ == HH_).sum()), "LH": int((typ == LH_).sum()), "EQH": int((typ == EQH_).sum())})
    yr = bk.D[row].astype("U4"); cl = bk.c[row]; up200 = bk.c[row] > e200[row]
    atr = bk.atrp[row] * bk.c[row]                                # atrp = ATR / close (a fraction)
    height = (piv - llp) / atr                                    # last LL low → this high, in ATRs
    res = {"frame_rows": int(bk.n), "high_events": int(len(row))}
    cuts = None
    for uni, U in (("liquid500", L5), ("all_eligible", bk.ok)):
        R = {}
        inU = U[row]
        a = inU & (typ == LH_) & (mm >= 1)
        M = np.minimum(mm[a], 5)
        R["A_HHs_before_LH1"] = {"n": int(a.sum()), "share_%": {("5+" if k == 5 else str(k)): pct(M == k) for k in range(1, 6)}}
        b = inU & (typ == HH_) & (mm >= 1)
        res_b = nr[b] >= 0
        R["B_censored"] = int((~res_b).sum())
        b = b.copy(); b[b] = res_b
        m = np.minimum(mm[b], 5); turn = nt[b] == LH_; bars = (nr[b] - row[b]).astype(float)
        yb, cb, ub, hb = yr[b], cl[b], up200[b], height[b]
        if cuts is None:
            cuts = np.nanpercentile(hb, [33.33, 66.67]); res["height_tercile_cuts_atr"] = [round(float(x), 2) for x in cuts]

        def hz(sel):
            o = {}
            for k in range(1, 6):
                s_ = sel & (m == k)
                o["HH5+" if k == 5 else f"HH{k}"] = {"n": int(s_.sum()), "p_turn": pct(turn[s_]),
                                                     "bars_to_LH_median": None if not (s_ & turn).any() else float(np.median(bars[s_ & turn]))}
            s3 = sel & (m >= 3)
            o["HH3+"] = {"n": int(s3.sum()), "p_turn": pct(turn[s3])}
            p1, p3 = o["HH1"]["p_turn"], o["HH3+"]["p_turn"]
            o["diff_HH1_minus_HH3+"] = None if p1 is None or p3 is None else round(p1 - p3, 1)
            return o
        allb = np.ones(len(m), bool)
        R["B_hazard"] = hz(allb)
        R["B_eras"] = {en: hz((yb >= lo) & (yb <= hi)) for en, lo, hi in ERAS}
        R["B_bands"] = {bn: hz((cb >= lo) & (cb < hi)) for bn, lo, hi in BANDS}
        R["B_ema200"] = {"above": hz(ub), "below": hz(~ub)}
        R["B_height"] = {"low": hz(hb <= cuts[0]), "mid": hz((hb > cuts[0]) & (hb <= cuts[1])), "high": hz(hb > cuts[1]),
                         "no_LL_or_ATR": hz(~np.isfinite(hb))}
        R["B_height_median_atr_by_m"] = {("HH5+" if k == 5 else f"HH{k}"): (None if not np.isfinite(hb[m == k]).any()
                                                                          else round(float(np.nanmedian(hb[m == k])), 2)) for k in range(1, 6)}
        R["B_years_diff"] = {y: hz(yb == y)["diff_HH1_minus_HH3+"] for y in sorted(set(yb))}
        de = [R["B_eras"][e]["diff_HH1_minus_HH3+"] for e, _, _ in ERAS] + [R["B_bands"][x]["diff_HH1_minus_HH3+"] for x, _, _ in BANDS]
        dd = [R["B_height"][x]["diff_HH1_minus_HH3+"] for x in ("low", "mid", "high")]
        matters = all(d is not None and d >= 5 for d in de) or all(d is not None and d <= -5 for d in de)
        beyond = matters and (all(d is not None and d >= 3 for d in dd) if de[0] > 0 else all(d is not None and d <= -3 for d in dd))
        R["criterion"] = {"diffs_eras_then_bands": de, "diffs_height_terciles": dd, "count_matters": bool(matters),
                          "beyond_height": bool(beyond)}
        cm = inU & (typ == LH_) & (mm >= 1) & (nr >= 0)
        Mc = np.minimum(mm[cm], 5); lh2 = nt[cm] == LH_
        R["C_LH2_after_LH1"] = {("m=5+" if k == 5 else f"m={k}"): {"n": int((Mc == k).sum()), "p_LH2": pct(lh2[Mc == k])} for k in range(1, 6)}
        R["C_LH2_all"] = {"n": int(cm.sum()), "p_LH2": pct(lh2)}
        res[uni] = R
        log(uni, "A", R["A_HHs_before_LH1"], "\n  B", {k: (v["n"], v["p_turn"]) for k, v in R["B_hazard"].items() if isinstance(v, dict)},
            "diff", R["B_hazard"]["diff_HH1_minus_HH3+"], "\n  height", {x: R["B_height"][x]["diff_HH1_minus_HH3+"] for x in R["B_height"]},
            "\n  criterion", R["criterion"])
    json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
