"""LL_HL2_PATH_V1 — descriptive anatomy of the full path LL → H1 → HL1 → H2 → HL2, REAL (the LL holds 120 bars after the HL2 is
confirmed) vs FAKE (price breaks the LL). User 2026-12-09 ("exla mivabat amas HL1-HL2 mozraobac barebze da gveqneba mteli kargi gza
LL-HL1-HL2"), 5-line plan approved ("ki, daiwye"). No seal — description, like LL_HL1_PATH_V1.

Events: typed LL pivot p (app swing chips 3-3, LL run ≥ 1), the next non-equal low pivot q1 is an HL (HL1), the next non-equal low
pivot after q1 is an HL again (q2 = HL2, the app's HL2), state bar c2 = q2 + 3 (Book21 ok). H1 = highest high strictly between p and
q1, H2 = highest high strictly between q1 and q2. Everything used is known at c2.
Outcome (120 bars after c2): REAL = no low below low_p; also reported: HL1 holds (no low below low_q1).
First check: what follows an HL1 (HL2 / a low below HL1 / none), and P(REAL) at the HL2 state vs at the HL1 state AT THE SAME DISTANCE
from the LL (ATR bins × LL number) — if < 3 pp, HL2 = position only.
Features: segment 1 (as LL_HL1_PATH) + segment 2: bars HL1→H2, bars H2→HL2, rally2 / ATR, retrace2, H2 − H1 (HH / LH), HL2 over HL1,
rally2 / pullback2 volume, rally2 / rally1 volume, HL2-bar volume, up-close shares, bars LL→HL2, first 50 % touch bar of pullback 2.
Control strata: distance of the c2 close from low_p (ATR terciles, MINE cuts) × LL number (1, 2, 3+) × rally-1 size tercile = 27.
Matched Δ = Σ w_k (P(real | x, k) − P(real | not x, k)); features = top vs bottom tercile. Signals: lake atoms at H2 [H2−1, H2+1] and
HL2 [q2, c2], dense P:/C: on c2; CMH p (MINE), BH-FDR. "Tangible" = matched Δ ≥ 3 pp same sign in MINE / VERIFY / HOLDOUT (signals also
q ≤ 0.10). Pre-defined path profile (set before results): seg-1 good = rally1 ≥ 4 ATR and retrace1 < 0.5; seg-2 good = H2 > H1 and
retrace2 < 0.5; P(REAL) of the 4 combinations, distance-matched.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/ll_hl2_path_v1/run.py
"""
import importlib.util
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402
_sp = importlib.util.spec_from_file_location("llpath", f"{RO}/ll_hl1_path_v1/run.py")
P1 = importlib.util.module_from_spec(_sp); _sp.loader.exec_module(P1)

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = P1.WIN; HZ = 120; HL_, LL_ = 4, 5
FEAT = ["bars_LL_to_H1", "bars_H1_to_HL1", "rally1_atr", "retrace1", "hl1_height_atr",
        "bars_HL1_to_H2", "bars_H2_to_HL2", "rally2_atr", "retrace2", "h2_minus_h1_atr", "hl2_over_hl1_atr",
        "vol_rally2_vs_pullback2", "vol_rally2_vs_rally1", "vol_HL2_bar", "upclose_share_rally2", "upclose_share_pullback2",
        "bars_LL_to_HL2", "touch50_bar2"]


@njit(cache=False)
def path2(o, h, l, c, v, ends_of, p, q1, q2, c2, atr):
    n = len(p); out = np.full((n, 18), np.nan); lab = np.zeros(n, np.int8); lab1 = np.zeros(n, np.int8)
    H1 = np.full(n, -1, np.int64); H2 = np.full(n, -1, np.int64)
    for x in range(n):
        a = p[x]; b = q1[x]; d = q2[x]; e = c2[x]
        if b - a < 2 or d - b < 2:
            lab[x] = -2; continue
        i1 = a + 1
        for j in range(a + 1, b):
            if h[j] > h[i1]:
                i1 = j
        i2 = b + 1
        for j in range(b + 1, d):
            if h[j] > h[i2]:
                i2 = j
        H1[x] = i1; H2[x] = i2
        r1 = h[i1] - l[a]; r2 = h[i2] - l[b]
        vr1 = 0.0
        for j in range(a + 1, i1 + 1):
            vr1 += v[j]
        vr1 /= (i1 - a)
        vr2 = 0.0; up2 = 0.0
        for j in range(b + 1, i2 + 1):
            vr2 += v[j]
            if c[j] > c[j - 1]:
                up2 += 1
        nr2 = i2 - b; vr2 /= nr2
        vp2 = 0.0; uq2 = 0.0; tch = 0
        lvl = h[i2] - 0.5 * r2
        for j in range(i2 + 1, d + 1):
            vp2 += v[j]
            if c[j] > c[j - 1]:
                uq2 += 1
            if tch == 0 and l[j] <= lvl:
                tch = j - i2
        np2 = d - i2; vp2 /= np2
        pv = 0.0
        for j in range(d - 20, d):
            pv += v[j]
        out[x, 0] = i1 - a; out[x, 1] = b - i1; out[x, 2] = r1 / atr[x]
        out[x, 3] = (h[i1] - l[b]) / r1 if r1 > 0 else np.nan
        out[x, 4] = (l[b] - l[a]) / atr[x]
        out[x, 5] = i2 - b; out[x, 6] = d - i2; out[x, 7] = r2 / atr[x]
        out[x, 8] = (h[i2] - l[d]) / r2 if r2 > 0 else np.nan
        out[x, 9] = (h[i2] - h[i1]) / atr[x]
        out[x, 10] = (l[d] - l[b]) / atr[x]
        out[x, 11] = vr2 / vp2 if vp2 > 0 else np.nan
        out[x, 12] = vr2 / vr1 if vr1 > 0 else np.nan
        out[x, 13] = v[d] / (pv / 20.0) if pv > 0 else np.nan
        out[x, 14] = up2 / nr2; out[x, 15] = uq2 / np2
        out[x, 16] = d - a
        out[x, 17] = tch if tch > 0 else 99
        end = e + 1 + HZ
        if end > ends_of[e]:
            lab[x] = -1; continue
        b1 = False; b0 = False
        for j in range(e + 1, end):
            if l[j] < l[b]:
                b1 = True
            if l[j] < l[a]:
                b0 = True; break
        lab[x] = 2 if b0 else 1
        lab1[x] = 2 if b1 else 1
    return H1, H2, out, lab, lab1


def matched_fn(strat, real, ns):
    def cells(pres, msk):
        a = np.bincount(strat[msk & pres & real], minlength=ns).astype(float); n1 = np.bincount(strat[msk & pres], minlength=ns).astype(float)
        m1 = np.bincount(strat[msk & real], minlength=ns).astype(float); N = np.bincount(strat[msk], minlength=ns).astype(float)
        return a, n1, m1, N

    def matched(a, n1, m1, N):
        n0 = N - n1; b0 = m1 - a; okk = (n1 > 0) & (n0 > 0)
        if n1[okk].sum() < 30:
            return None
        w = n1[okk] / n1[okk].sum()
        return float((w * (a[okk] / n1[okk] - b0[okk] / n0[okk])).sum() * 100)
    return cells, matched


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    vol = bk.B.volume.to_numpy(float)
    row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
    nxt = P1.pairs(row, ser, typ)
    R = {}
    # ── HL1 stage (same population as LL_HL1_PATH_V1)
    s1 = (typ == LL_) & (mm >= 1) & (nxt >= 0); s1[s1] = typ[nxt[s1]] == HL_
    x1 = np.flatnonzero(s1); y1 = nxt[x1]
    p = row[x1] - 3; cq1 = row[y1]; q1 = cq1 - 3; m = mm[x1]
    ok = bk.ok[cq1] & (p - 20 >= starts[np.searchsorted(starts, p, side="right") - 1])
    x1, y1, p, q1, cq1, m = x1[ok], y1[ok], p[ok], q1[ok], cq1[ok], m[ok]
    atr = bk.atrp[p] * bk.c[p]
    _, F1, lab1st = P1.path(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, p, q1, cq1, atr)
    # what follows the HL1: next non-equal low pivot (HL2 / lower than HL1) — and is that lower low also below the LL?
    y2 = nxt[y1]
    nt = np.where(y2 >= 0, typ[np.maximum(y2, 0)], -1)
    below_ll = (y2 >= 0) & (piv[np.maximum(y2, 0)] < bk.l[p])
    end1 = D[np.minimum(cq1 + 1 + HZ, bk.ends_of[cq1] - 1)]
    W1 = {w: (D[cq1] >= a) & (end1 <= b) for w, (a, b) in WIN.items()}
    R["after_HL1_%"] = {w: {"HL2": round(float((nt[W1[w]] == HL_).mean()) * 100, 1),
                            "lower_than_HL1_above_LL": round(float(((nt == LL_) & ~below_ll)[W1[w]].mean()) * 100, 1),
                            "below_LL": round(float(((nt == LL_) & below_ll)[W1[w]].mean()) * 100, 1),
                            "none_yet": round(float((nt[W1[w]] == -1).mean()) * 100, 1)} for w in WIN}
    log("after an HL1, the next low pivot is (%):", R["after_HL1_%"])
    # ── HL2 events
    h2 = nt == HL_
    k2 = np.flatnonzero(h2)
    P = p[k2]; Q1 = q1[k2]; C2 = row[y2[k2]]; Q2 = C2 - 3; M = m[k2]; A = atr[k2]
    okc = bk.ok[C2]
    P, Q1, Q2, C2, M, A = P[okc], Q1[okc], Q2[okc], C2[okc], M[okc], A[okc]
    Hi1, Hi2, F, lab, labH = path2(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, P, Q1, Q2, C2, A)
    log("HL2 events", len(P), {k: int((lab == v).sum()) for v, k in ((1, "REAL"), (2, "FAKE"), (-1, "no 120 bars"), (-2, "too short"))})
    use = np.isin(lab, (1, 2))
    P, Q1, Q2, C2, M, A, Hi1, Hi2, F, lab, labH = (z[use] for z in (P, Q1, Q2, C2, M, A, Hi1, Hi2, F, lab, labH))
    real = lab == 1
    end2 = D[np.minimum(C2 + 1 + HZ, bk.ends_of[C2] - 1)]
    W = {w: (D[C2] >= a) & (end2 <= b) for w, (a, b) in WIN.items()}
    dec = W["MINE"] | W["VERIFY"]
    dist2 = (bk.c[C2] - bk.l[P]) / A
    R["HL2_events"] = int(len(P))
    R["real_%_HL2_stage"] = {w: round(float(real[W[w]].mean()) * 100, 1) for w in WIN}
    R["HL1_holds_%_HL2_stage"] = {w: round(float((labH[W[w]] == 1).mean()) * 100, 1) for w in WIN}
    # ── first check: HL2 state vs HL1 state at the same distance from the LL
    use1 = np.isin(lab1st, (1, 2)); real1 = lab1st == 1
    dist1 = (bk.c[cq1] - bk.l[p]) / atr
    edges = np.array([0.5, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10])
    b1 = np.digitize(dist1, edges) * 3 + (np.minimum(m, 3) - 1); b2 = np.digitize(dist2, edges) * 3 + (np.minimum(M, 3) - 1)
    nb = (len(edges) + 1) * 3
    fc = {}
    for w in WIN:
        m1_ = use1 & W1[w]; m2_ = W[w]
        n1b = np.bincount(b1[m1_], minlength=nb); r1b = np.bincount(b1[m1_ & real1], minlength=nb)
        n2b = np.bincount(b2[m2_], minlength=nb); r2b = np.bincount(b2[m2_ & real], minlength=nb)
        okb = (n1b >= 30) & (n2b > 0)
        wgt = n2b[okb] / n2b[okb].sum()
        fc[w] = {"HL1_stage_real_%": round(float(real1[m1_].mean()) * 100, 1), "HL2_stage_real_%": round(float(real[m2_].mean()) * 100, 1),
                 "HL2_minus_HL1_same_distance_pp": round(float((wgt * (r2b[okb] / n2b[okb] - r1b[okb] / n1b[okb])).sum() * 100), 1),
                 "median_distance_atr": [round(float(np.median(dist1[m1_])), 2), round(float(np.median(dist2[m2_])), 2)]}
    R["first_check"] = fc
    log("FIRST CHECK (HL2 state vs HL1 state, same distance × LL number):", fc)
    # ── strata
    dcut = np.percentile(dist2[W["MINE"]], [33.33, 66.67]); d3 = np.digitize(dist2, dcut)
    rcut = np.nanpercentile(F[W["MINE"], 2], [33.33, 66.67]); r3 = np.digitize(F[:, 2], rcut)
    strat = (d3 * 3 + (np.minimum(M, 3) - 1)) * 3 + r3
    cells, matched = matched_fn(strat, real, 27)
    R["real_by_distance_tercile_%"] = [round(float(real[dec & (d3 == t)].mean()) * 100, 1) for t in range(3)]
    R["typical_path"] = {f: {"REAL_median": round(float(np.nanmedian(F[dec & real, i])), 3), "FAKE_median": round(float(np.nanmedian(F[dec & ~real, i])), 3)}
                         for i, f in enumerate(FEAT) if f != "touch50_bar2"}
    log("HL2 stage real %", R["real_%_HL2_stage"], "HL1 holds %", R["HL1_holds_%_HL2_stage"], "by distance", R["real_by_distance_tercile_%"])
    log("typical path (median REAL vs FAKE):", {f: (v["REAL_median"], v["FAKE_median"]) for f, v in R["typical_path"].items()})
    PF = {}
    for i, f in enumerate(FEAT):
        if f == "touch50_bar2":
            continue
        xv = F[:, i]; fin = np.isfinite(xv)
        cut = np.nanpercentile(xv[W["MINE"] & fin], [33.33, 66.67]); t3 = np.where(fin, np.digitize(xv, cut), -1)
        o = {"cuts": [round(float(z), 3) for z in cut]}
        for w in WIN:
            both = W[w] & ((t3 == 2) | (t3 == 0))
            v_ = matched(*cells(t3 == 2, both)) if both.sum() else None
            o[w] = None if v_ is None else round(v_, 1)
            o[w + "_real_by_tercile_%"] = [round(float(real[W[w] & (t3 == t)].mean()) * 100, 1) for t in range(3)]
        vals = [o[w] for w in WIN]
        o["tangible"] = bool(all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals))
        PF[f] = o
    R["path_features"] = PF
    log("path features (matched top − bottom tercile, MINE / VERIFY / HOLDOUT):", {f: (o["MINE"], o["VERIFY"], o["HOLDOUT"], o["tangible"]) for f, o in PF.items()})
    # HH vs LH, pullback-2 touch speed
    hh = F[:, 9] > 0
    R["H2_above_H1_share_%"] = round(float(hh[dec].mean()) * 100, 1)
    R["HH_vs_LH_matched_pp"] = {w: (None if (v_ := matched(*cells(hh, W[w]))) is None else round(v_, 1)) for w in WIN}
    R["HH_vs_LH_real_%"] = {w: [round(float(real[W[w] & hh].mean()) * 100, 1), round(float(real[W[w] & ~hh].mean()) * 100, 1)] for w in WIN}
    log("H2 > H1 share", R["H2_above_H1_share_%"], "| real % HH vs LH", R["HH_vs_LH_real_%"], "| matched", R["HH_vs_LH_matched_pp"])
    tb = F[:, 17]; tcat = np.where(tb >= 99, 0, np.minimum(tb, 4)).astype(int)
    labt = {0: "never", 1: "bar1", 2: "bar2", 3: "bar3", 4: "bar4+"}
    R["touch50_pullback2"] = {w: {labt[k]: [round(float(real[W[w] & (tcat == k)].mean()) * 100, 1), int((W[w] & (tcat == k)).sum())] for k in range(5)} for w in WIN}
    R["touch50_bar12_vs_never_matched_pp"] = {w: (None if (v_ := matched(*cells(np.isin(tcat, (1, 2)), W[w] & np.isin(tcat, (0, 1, 2))))) is None else round(v_, 1)) for w in WIN}
    log("pullback-2 first 50 % touch → real %:", R["touch50_pullback2"], "| bar1-2 vs never matched", R["touch50_bar12_vs_never_matched_pp"])
    # pre-defined path profile
    g1 = (F[:, 2] >= 4) & (F[:, 3] < 0.5); g2 = hh & (F[:, 8] < 0.5)
    prof = {}
    for nm, msk in (("seg1 good + seg2 good", g1 & g2), ("seg1 good only", g1 & ~g2), ("seg2 good only", ~g1 & g2), ("neither", ~g1 & ~g2)):
        prof[nm] = {w: {"real_%": round(float(real[W[w] & msk].mean()) * 100, 1), "n": int((W[w] & msk).sum()),
                        "matched_vs_rest_pp": None if (v_ := matched(*cells(msk, W[w]))) is None else round(v_, 1)} for w in WIN}
    R["path_profile"] = prof
    log("PROFILE:", {k: {w: (v[w]["real_%"], v[w]["matched_vs_rest_pp"], v[w]["n"]) for w in WIN} for k, v in prof.items()})
    # ── lake signals at H2 and HL2
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(P)), "t": tk[P], "dP": D[P], "dC": D[C2]})
    con = duckdb.connect(); con.register("ev", ev)
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT t FROM ev))
                        SELECT ev.k, x.rid AS rP, y.rid AS rC FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                        JOIN b y ON y.ticker = ev.t AND y.d = ev.dC""").fetchdf(); con.close()
    rP = np.full(len(P), -1, np.int64); rC = np.full(len(P), -1, np.int64)
    rP[J.k.to_numpy()] = J.rP.to_numpy(); rC[J.k.to_numpy()] = J.rC.to_numpy()
    okj = (rP >= 0) & (rC >= 0) & ((rC - rP) == (C2 - P))
    rH2 = rP + (Hi2 - P); rQ2 = rP + (Q2 - P)
    log("lake join", int(okj.sum()), "of", len(P))
    meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
    indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
    LOC = {"H2": (rH2 - 1, rH2 + 1), "HL2": (rQ2, rC)}
    tests, freq = [], {k: [] for k in LOC}
    Wm = {w: W[w] & okj for w in WIN}

    def evaluate(nm, loc, pres):
        n_all = int((pres & dec & okj).sum())
        if n_all >= 500:
            freq[loc].append((nm, round(n_all / int((dec & okj).sum()) * 100, 1), round(float(real[pres & dec & okj].mean()) * 100, 1),
                              round(float(real[~pres & dec & okj].mean()) * 100, 1)))
        if int((pres & Wm["MINE"]).sum()) < 200:
            return
        o = {"atom": nm, "loc": loc}
        for w in WIN:
            cl = cells(pres, Wm[w]); v_ = matched(*cl)
            o[w] = None if v_ is None else round(v_, 1); o[w + "_n"] = int(cl[1].sum())
            if w == "MINE":
                o["p"] = P1.cmh(*cl)
        tests.append(o)

    for j, nm in enumerate(names):
        if not (cov.get(nm) or {}).get("hist"):
            continue
        Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
        if len(Rr) < 1000:
            continue
        for loc, (a, b) in LOC.items():
            evaluate(nm, loc, okj & (np.searchsorted(Rr, b, side="right") > np.searchsorted(Rr, a, side="left")))
    for f in sorted(z[:-4] for z in os.listdir(f"{LAKE}/atoms/dense") if z.endswith(".npy")):
        arr = np.load(f"{LAKE}/atoms/dense/{f}.npy", mmap_mode="r")
        vv = np.asarray(arr[np.where(rC >= 0, rC, 0)])
        for val in sorted(set(vv.tolist()) - {-1}):
            evaluate(f"{f}={val}", "HL2", okj & (vv == val))
    qv = P1.bh([o["p"] for o in tests])
    for o, qq in zip(tests, qv):
        o["q"] = round(float(qq), 4); vals = [o[w] for w in WIN]
        o["tangible"] = bool(qq <= 0.10 and (all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals)))
    tang = sorted([o for o in tests if o["tangible"]], key=lambda o: -min(abs(o[w]) for w in WIN))
    R["signal_tests"] = len(tests); R["tangible_signals"] = tang
    R["most_frequent"] = {loc: sorted(v, key=lambda z: -z[1])[:30] for loc, v in freq.items()}
    log("signal tests", len(tests), "tangible", len(tang), "| real-side", sum(o["MINE"] > 0 for o in tang), "fake-side", sum(o["MINE"] < 0 for o in tang))
    for o in tang[:45]:
        log("TANGIBLE", o["loc"], o["atom"], "MINE", o["MINE"], "VER", o["VERIFY"], "HOLD", o["HOLDOUT"], "n", o["MINE_n"], o["VERIFY_n"], o["HOLDOUT_n"], "q", o["q"])
    for loc in LOC:
        log("FREQ", loc, R["most_frequent"][loc][:12])
    # ── examples: the LL dates of the chart cases, if they reached an HL2
    ex = []
    pos = {(tk[pp], D[pp]): k for k, pp in enumerate(P)}
    for t, d in P1.EXAMPLES:
        k = pos.get((t, d))
        if k is None:
            ex.append({"ticker": t, "LL": d, "note": "no HL2 after this LL (or no 120 bars)"}); continue
        e = {"ticker": t, "LL": d, "H1": D[Hi1[k]], "HL1": D[Q1[k]], "H2": D[Hi2[k]], "HL2": D[Q2[k]], "outcome": "REAL" if real[k] else "FAKE",
             "HL1_holds": bool(labH[k] == 1), **{f: round(float(F[k, i]), 3) for i, f in enumerate(FEAT)}}
        ex.append(e); log("EXAMPLE", e)
    R["examples"] = ex
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
