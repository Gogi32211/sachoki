"""LAG — how late is a zigzag pivot, and how much earlier is ⌛? (descriptive, user 2026-12-12 "tu signali imdenad dagvianebulad
modis … koreqcia titqmis fskerzea, ra azri aqvs?"). Lake 1D 2004-21 liquid, 4,000 random series, K = 2 / 3 / 5.
For every leg end P_i with a known next pivot P_{i+1}: share of the NEXT leg (P_i → P_{i+1}) already travelled
  - at the zigzag confirmation (the bar that makes P_i known),
  - at the first ⌛ bar that was right (the running extreme was already P_i),
and the share of legs that had a false ⌛ first (⌛ on, then the leg still made a new extreme)."""
import sys, json, os
import numpy as np
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import elliott as E, elliott_v2 as V
import multiprocessing as mp

R = V.resume_table()["1d"]
THR = {k: next(i / 10 for i, (a, b) in enumerate(R[str(int(k))]) if a and b / a < 0.5) for k in V.KS_AUTO}


def scan(args):
    h, l, c, keep, k = args
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c, k)
    a = E.atr14(h, l, c)
    hg = V._rv_max(V._rv(h, l, dirn, ep, a, k), npv, ei) >= THR[k]          # sticky ⌛ (deepest reversal since the extreme)
    out = []
    for i in range(1, len(piv) - 1):
        pi, ci, pr, kd = piv[i]
        if not keep[ci]:
            continue
        nxt = piv[i + 1][2]
        S = abs(nxt - pr)
        if S <= 0:
            continue
        px = (lambda t: l[t]) if kd == 1 else (lambda t: h[t])
        conf = min(abs(pr - px(ci)) / S, 1)
        lo = piv[i - 1][1]                                  # the leg runs from the previous confirmation to ci
        seg = np.arange(lo, ci)
        true_t = seg[(ei[seg] == pi) & hg[seg]]
        false_ = bool((hg[seg] & (ei[seg] != pi)).any())
        first = (min(abs(pr - px(true_t[0])) / S, 1), ci - true_t[0]) if len(true_t) else (None, None)
        out.append((conf, first[0], first[1], false_, S / a[ci]))
    return out


if __name__ == "__main__":
    S = V._lake_series()
    h, l, c, keep, st, en, ml = S["1d"]
    rng = np.random.default_rng(12)
    ser = [(s, e) for s, e in zip(st, en) if keep[s:e].any() and e - s >= 120]
    pick = sorted(rng.choice(len(ser), 4000, replace=False))
    res = {}
    for k in V.KS_AUTO:
        jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e], k) for s, e in (ser[i] for i in pick)]
        with mp.get_context("fork").Pool(5) as pool:
            rows = [x for r in pool.map(scan, jobs, chunksize=40) for x in r]
        conf = np.array([r[0] for r in rows]); hgs = np.array([r[1] for r in rows if r[1] is not None])
        early = np.array([r[2] for r in rows if r[2] is not None]); fal = np.mean([r[3] for r in rows]); size = np.median([r[4] for r in rows])
        res[f"K{k:g}"] = {"threshold_share_of_K": THR[k], "legs": len(rows), "next_leg_median_ATR": round(float(size), 1),
                          "done_at_confirmation_median_pct": round(100 * float(np.median(conf)), 1),
                          "legs_with_a_right_hourglass_pct": round(100 * len(hgs) / len(rows), 1),
                          "done_at_first_right_hourglass_median_pct": round(100 * float(np.median(hgs)), 1),
                          "hourglass_bars_earlier_median": float(np.median(early)),
                          "legs_with_a_false_hourglass_first_pct": round(100 * float(fal), 1)}
        print(f"K{k:g}", res[f"K{k:g}"], flush=True)
    json.dump(res, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "lag_check.json"), "w"), indent=1)
