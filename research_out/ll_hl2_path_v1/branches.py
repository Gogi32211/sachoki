"""LL_HL2_PATH_V1 — branches after the HL1 (descriptive, user 2026-12-09: "ki, gazome Gartley D-shto da mere kidev erti sto gavzomot
rodesac HL2 aris <HL1 da aseve LL-s qvemot isev aqvs rejection da mifrinavs").
After LL (p) → HL1 (q1), the next non-equal low pivot (y, pivot bar q, confirmation c = q + 3) falls in one of:
  A  HL2      : low_q > low_q1
  B  D-branch : low_p < low_q < low_q1   (Gartley's point 4 zone; 'Gartley-like' = also H2 < H1 and (H1 − low_q)/(H1 − low_p) ∈ [0.70, 0.886])
  C  undercut : low_q < low_p            — C-wick: bar q closes back above low_p; C-rej: close_c > low_p (back above by the confirmation);
                                           C-no: close_c ≤ low_p
Everything is known at c. Outcomes: OWN = the branch's own low (low_q) holds 120 bars after c; LL0 = the original LL holds (A, B);
Book60 market-excess A2 (Book21, entry at the next open) and raw R2.
Baseline: every confirmed low pivot (HL / LL / EQL of the app's swing scan) — P(its own low holds 120 bars) by distance of the
confirmation close from the pivot low (ATR bins); branch excess = Σ_bins w (P_branch − P_base), w = branch counts.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/ll_hl2_path_v1/branches.py
"""
import importlib.util
import json
import os
import sys
import time

import numpy as np
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402
_sp = importlib.util.spec_from_file_location("llpath", f"{RO}/ll_hl1_path_v1/run.py")
P1 = importlib.util.module_from_spec(_sp); _sp.loader.exec_module(P1)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = P1.WIN; HZ = 120; HL_, LL_ = 4, 5
EDGES = np.array([0.5, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10])


@njit(cache=False)
def holds(l, ends_of, c, lvl, hz):
    n = len(c); out = np.zeros(n, np.int8)
    for x in range(n):
        e = c[x]; end = e + 1 + hz
        if end > ends_of[e]:
            out[x] = -1; continue
        ok = 1
        for j in range(e + 1, end):
            if l[j] < lvl[x]:
                ok = 2; break
        out[x] = ok
    return out


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
    nxt = P1.pairs(row, ser, typ)
    # ── baseline: every confirmed low pivot
    okb = bk.ok[row]
    rb = row[okb]; pb = piv[okb]; qb = rb - 3
    ab = bk.atrp[qb] * bk.c[qb]
    hb = holds(bk.l, bk.ends_of, rb, pb, HZ)
    db = (bk.c[rb] - pb) / ab
    endb = D[np.minimum(rb + 1 + HZ, bk.ends_of[rb] - 1)]
    Wb = {w: (D[rb] >= a) & (endb <= b) & (hb > 0) for w, (a, b) in WIN.items()}
    binb = np.digitize(db, EDGES); nb = len(EDGES) + 1
    base = {w: (np.bincount(binb[Wb[w]], minlength=nb), np.bincount(binb[Wb[w] & (hb == 1)], minlength=nb)) for w in WIN}
    R = {"baseline_own_low_holds_%": {w: round(float((hb[Wb[w]] == 1).mean()) * 100, 1) for w in WIN},
         "baseline_A2_mean": {w: round(float(np.nanmean(bk.A2[rb[Wb[w]]])), 3) for w in WIN}}
    log("baseline: all confirmed low pivots, own low holds %", R["baseline_own_low_holds_%"], "| A2", R["baseline_A2_mean"])
    # ── LL → HL1 → next low pivot
    s1 = (typ == LL_) & (mm >= 1) & (nxt >= 0); s1[s1] = typ[nxt[s1]] == HL_
    x1 = np.flatnonzero(s1); y1 = nxt[x1]; y2 = nxt[y1]
    keep = (y2 >= 0) & bk.ok[row[np.maximum(y2, 0)]]
    x1, y1, y2 = x1[keep], y1[keep], y2[keep]
    p = row[x1] - 3; q1 = row[y1] - 3; c = row[y2]; q = c - 3
    lowp = bk.l[p]; lowq1 = bk.l[q1]; lowq = piv[y2]
    atr = bk.atrp[q] * bk.c[q]
    H1 = np.array([a + 1 + int(np.argmax(bk.h[a + 1:b])) if b - a > 1 else -1 for a, b in zip(p, q1)])
    H2 = np.array([a + 1 + int(np.argmax(bk.h[a + 1:b])) if b - a > 1 else -1 for a, b in zip(q1, q)])
    good = (H1 > 0) & (H2 > 0)
    p, q1, q, c, lowp, lowq1, lowq, atr, H1, H2 = (z[good] for z in (p, q1, q, c, lowp, lowq1, lowq, atr, H1, H2))
    own = holds(bk.l, bk.ends_of, c, lowq, HZ); ll0 = holds(bk.l, bk.ends_of, c, lowp, HZ)
    dist = (bk.c[c] - lowq) / atr; binx = np.digitize(dist, EDGES)
    endx = D[np.minimum(c + 1 + HZ, bk.ends_of[c] - 1)]
    W = {w: (D[c] >= a) & (endx <= b) & (own > 0) for w, (a, b) in WIN.items()}
    A = lowq > lowq1
    B = (lowq < lowq1) & (lowq > lowp)
    C = lowq < lowp
    h1v = bk.h[H1]; h2v = bk.h[H2]
    ret0 = (h1v - lowq) / (h1v - lowp)
    gart = B & (h2v < h1v) & (ret0 >= 0.70) & (ret0 <= 0.886)
    cwick = C & (bk.c[q] > lowp)
    crej = C & (bk.c[c] > lowp)
    cno = C & ~crej
    under = (lowp - lowq) / atr
    C_sh = C & (under <= 0.5); C_dp = C & (under > 1.0)
    BR = {"A HL2": A, "B D-branch (below HL1, above LL)": B, "B Gartley-like (H2<H1, 0.70-0.886)": gart,
          "C undercut (below LL)": C, "C-wick (undercut bar closes back above LL)": cwick, "C-rej (back above LL by confirmation)": crej,
          "C-no (still below LL at confirmation)": cno, "C undercut ≤ 0.5 ATR": C_sh, "C undercut > 1 ATR": C_dp,
          "C-rej & undercut ≤ 0.5 ATR": crej & C_sh}
    out = {}
    for nm, m in BR.items():
        o = {}
        for w in WIN:
            mw = m & W[w]
            n_b, r_b = base[w]; nbr = np.bincount(binx[mw], minlength=nb); rbr = np.bincount(binx[mw & (own == 1)], minlength=nb)
            okk = (n_b >= 50) & (nbr > 0); wg = nbr[okk] / max(nbr[okk].sum(), 1)
            a2 = bk.A2[c[mw]]; r2 = bk.R2[c[mw]]
            o[w] = {"n": int(mw.sum()), "share_%": round(float(mw.sum() / max((W[w] & (A | B | C)).sum(), 1)) * 100, 1),
                    "own_holds_%": round(float((own[mw] == 1).mean()) * 100, 1) if mw.sum() else None,
                    "vs_any_low_same_distance_pp": round(float((wg * (rbr[okk] / nbr[okk] - r_b[okk] / n_b[okk])).sum() * 100), 1) if mw.sum() else None,
                    "LL0_holds_%": round(float((ll0[mw] == 1).mean()) * 100, 1) if mw.sum() and not nm.startswith("C") else None,
                    "median_dist_atr": round(float(np.median(dist[mw])), 2) if mw.sum() else None,
                    "A2_mean": round(float(np.nanmean(a2)), 2) if mw.sum() else None, "A2_median": round(float(np.nanmedian(a2)), 2) if mw.sum() else None,
                    "R2_mean": round(float(np.nanmean(r2)), 2) if mw.sum() else None, "R2_win_%": round(float(np.nanmean(r2 > 0)) * 100, 1) if mw.sum() else None}
        out[nm] = o
        log(nm, {w: (o[w]["n"], o[w]["share_%"], o[w]["own_holds_%"], o[w]["vs_any_low_same_distance_pp"], o[w]["LL0_holds_%"], o[w]["median_dist_atr"], o[w]["A2_mean"], o[w]["A2_median"], o[w]["R2_win_%"]) for w in WIN})
    R["branches"] = out
    # years for the C-rej branch (A2 by year)
    yrs = D[c].astype("U4")
    R["C_rej_A2_by_year"] = {y: round(float(np.nanmean(bk.A2[c[crej & (yrs == y) & (own > 0)]])), 2) for y in sorted(set(yrs[crej])) if (crej & (yrs == y) & (own > 0)).sum() > 30}
    R["A_A2_by_year"] = {y: round(float(np.nanmean(bk.A2[c[A & (yrs == y) & (own > 0)]])), 2) for y in sorted(set(yrs[A])) if (A & (yrs == y) & (own > 0)).sum() > 30}
    log("C-rej A2 by year", R["C_rej_A2_by_year"]); log("A (HL2) A2 by year", R["A_A2_by_year"])
    # LL0 holds at the same distance from the ORIGINAL LL: D-branch / Gartley vs HL2
    d0 = (bk.c[c] - lowp) / atr; b0 = np.digitize(d0, EDGES)
    R["LL0_same_distance_vs_HL2_pp"] = {}
    for nm, m in (("B D-branch", B), ("B Gartley-like", gart)):
        o = {}
        for w in WIN:
            nA = np.bincount(b0[A & W[w]], minlength=nb); rA = np.bincount(b0[A & W[w] & (ll0 == 1)], minlength=nb)
            nB = np.bincount(b0[m & W[w]], minlength=nb); rB = np.bincount(b0[m & W[w] & (ll0 == 1)], minlength=nb)
            okk = (nA >= 50) & (nB > 0); wg = nB[okk] / nB[okk].sum()
            o[w] = round(float((wg * (rB[okk] / nB[okk] - rA[okk] / nA[okk])).sum() * 100), 1)
        R["LL0_same_distance_vs_HL2_pp"][nm] = o
    log("LL0 holds, same distance from the LL, minus HL2:", R["LL0_same_distance_vs_HL2_pp"])
    json.dump(R, open(f"{H_}/BRANCHES.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
