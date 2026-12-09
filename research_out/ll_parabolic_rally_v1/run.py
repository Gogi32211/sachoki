"""LL_PARABOLIC_RALLY_V1 — descriptive: the rally out of an LL — ACCELERATING (parabolic) vs LINEAR vs DECELERATING at the same size and
length: does the shape change the pullback that follows, whether an HL1 forms, whether the LL holds, and the return?
User 2026-12-09 ("exla gvinda paraboluri zrdsa LL jer da unda vnaxot riti gansxvavdeba is ubralo zrdisgan rasac moyveba mere HL1" →
5-line plan → "ki, daiwye"). No seal.

Events (Book21 2004-26): typed LL pivot p (app swing chips 3-3, LL run ≥ 1), the next non-equal low pivot q (HL = an HL1 formed, LL = the
LL broke), state bar cq = q + 3 (ok). H1 = highest high strictly between p and q; rally = p → H1 (≥ 3 bars for the shape).
Shape = MINE terciles of the quadratic curvature of log close over [p, H1] / the total log rise (positive = ACCELERATING up).
Outcomes: HL1 = the next low pivot is an HL; LL HOLDS = no low under low_p from H1 to cq + 120; pullback depth (H1 − low_q) / rally;
first 50 % touch bar after H1; Book60 A2 at cq (HL1 branch = the decision moment).
Matched Δ: rally size bins (ATR) × rally-bar tercile × LL number × price band. "Tangible" = ≥ 3 pp same sign MINE / VERIFY / HOLDOUT.
The shape is known only once the next pivot confirms (cq) — description; a display would show it at cq.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/ll_parabolic_rally_v1/run.py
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
_sp2 = importlib.util.spec_from_file_location("pfall", f"{RO}/parabolic_fall_v1/run.py")
PF = importlib.util.module_from_spec(_sp2); _sp2.loader.exec_module(PF)       # rsi_wilder, matched, strat_fn, pp, r1

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = P1.WIN; HZ = 120; HL_, LL_ = P1.HL_, P1.LL_
SIZE_EDGES = np.array([2.0, 3.0, 4.0, 6.0, 8.0])
FEAT = ["rally_atr", "rally_bars", "accel_ratio", "fit_r2", "vol_rally_vs_prior", "vol_H1_bar", "upper_wick_H1", "rsi_H1", "gapups",
        "green_share", "rally_pct"]
r1, pp, matched, strat_fn = PF.r1, PF.pp, PF.matched, PF.strat_fn


@njit(cache=False)
def rally(o, h, l, c, v, rsi, ends_of, p, q, cq, atr):
    n = len(p); F = np.full((n, 11), np.nan); Q = np.full(n, np.nan); Hi = np.full(n, -1, np.int64)
    pb = np.full(n, np.nan); tch = np.zeros(n, np.int64); holds = np.zeros(n, np.int8)
    for x in range(n):
        a = p[x]; b = q[x]
        if b - a < 2 or not (atr[x] > 0):
            holds[x] = -2; continue
        hi = a + 1
        for j in range(a + 1, b):
            if h[j] > h[hi]:
                hi = j
        Hi[x] = hi; L = hi - a
        ra = h[hi] - l[a]
        F[x, 0] = ra / atr[x]; F[x, 1] = L; F[x, 10] = (h[hi] / l[a] - 1) * 100
        if L >= 3 and c[hi] > c[a]:
            m = L + 1
            sx = 0.0; sx2 = 0.0; sx3 = 0.0; sx4 = 0.0; sy = 0.0; sxy = 0.0; sx2y = 0.0
            for j in range(m):
                xx = j / L; yy = np.log(c[a + j])
                sx += xx; sx2 += xx * xx; sx3 += xx ** 3; sx4 += xx ** 4; sy += yy; sxy += xx * yy; sx2y += xx * xx * yy
            A = np.empty((3, 3)); bv = np.empty(3)
            A[0, 0] = float(m); A[0, 1] = sx; A[0, 2] = sx2; A[1, 0] = sx; A[1, 1] = sx2; A[1, 2] = sx3; A[2, 0] = sx2; A[2, 1] = sx3; A[2, 2] = sx4
            bv[0] = sy; bv[1] = sxy; bv[2] = sx2y
            co = np.linalg.solve(A, bv)
            ybar = sy / m; sst = 0.0; sse = 0.0
            for j in range(m):
                xx = j / L; yy = np.log(c[a + j]); f = co[0] + co[1] * xx + co[2] * xx * xx
                sst += (yy - ybar) ** 2; sse += (yy - f) ** 2
            tot = np.log(c[hi]) - np.log(c[a])
            Q[x] = co[2] / tot
            F[x, 3] = 1 - sse / sst if sst > 0 else np.nan
            a1 = a + L // 3; a2 = a + (2 * L) // 3
            d1 = np.log(c[a1]) - np.log(c[a]); d3 = np.log(c[hi]) - np.log(c[a2])
            F[x, 2] = d3 / d1 if d1 > 0.002 else 20.0
        pv = 0.0
        for j in range(a - 20, a):
            pv += v[j]
        pv /= 20.0
        vr = 0.0; up = 0.0; gu = 0
        for j in range(a + 1, hi + 1):
            vr += v[j]
            if c[j] > c[j - 1]:
                up += 1
            if l[j] > h[j - 1]:
                gu += 1
        vr /= L
        ph = 0.0
        for j in range(hi - 20, hi):
            ph += v[j]
        ph /= 20.0
        F[x, 4] = vr / pv if pv > 0 else np.nan
        F[x, 5] = v[hi] / ph if ph > 0 else np.nan
        top = max(o[hi], c[hi])
        F[x, 6] = (h[hi] - top) / (h[hi] - l[hi]) if h[hi] > l[hi] else 0.0
        F[x, 7] = rsi[hi]; F[x, 8] = gu; F[x, 9] = up / L
        pb[x] = (h[hi] - l[b]) / ra if ra > 0 else np.nan
        lvl = h[hi] - 0.5 * ra; t_ = 0
        for j in range(hi + 1, b + 1):
            if l[j] <= lvl:
                t_ = j - hi; break
        tch[x] = t_ if t_ > 0 else 99
        e = cq[x]; end = e + 1 + HZ
        if end > ends_of[e]:
            holds[x] = -1; continue
        br = False
        for j in range(hi + 1, end):
            if l[j] < l[a]:
                br = True; break
        holds[x] = 2 if br else 1
    return F, Q, Hi, pb, tch, holds


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    vol = bk.B.volume.to_numpy(float)
    rsi = PF.rsi_wilder(bk.c, starts, ends)
    row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
    nxt = P1.pairs(row, ser, typ)
    sel = (typ == LL_) & (mm >= 1) & (nxt >= 0)
    x = np.flatnonzero(sel); y = nxt[x]
    p = row[x] - 3; cq = row[y]; q = cq - 3; m = mm[x]; hl1 = typ[y] == HL_
    ok = bk.ok[cq] & (p - 20 >= starts[np.searchsorted(starts, p, side="right") - 1])
    p, cq, q, m, hl1 = p[ok], cq[ok], q[ok], m[ok], hl1[ok]
    atr = bk.atrp[p] * bk.c[p]
    F, Q, Hi, pb, tch, holds = rally(bk.o, bk.h, bk.l, bk.c, vol, rsi, bk.ends_of, p, q, cq, atr)
    use = (holds > 0) & np.isfinite(Q)
    p, cq, q, m, hl1, F, Q, Hi, pb, tch, holds = (z[use] for z in (p, cq, q, m, hl1, F, Q, Hi, pb, tch, holds))
    held = (holds == 1).astype(float); hl1f = hl1.astype(float); A2 = bk.A2[cq]
    endd = D[np.minimum(cq + 1 + HZ, bk.ends_of[cq] - 1)]
    W = {w: (D[cq] >= a) & (endd <= b) for w, (a, b) in WIN.items()}
    qc = np.percentile(Q[W["MINE"]], [33.33, 66.67]); shape = 2 - np.digitize(Q, qc)      # 0 = ACCELERATING (highest curvature)
    SH = {0: "ACCELERATING (parabolic)", 1: "LINEAR", 2: "DECELERATING"}
    size = np.digitize(F[:, 0], SIZE_EDGES); bc = np.percentile(F[W["MINE"], 1], [33.33, 66.67]); bars3 = np.digitize(F[:, 1], bc)
    band = bk.band[cq].astype(np.int64)
    st = strat_fn((size, 6), (bars3, 3), (np.minimum(m, 3) - 1, 3), (band, 3)); ns = 162
    R = {"events": int(len(p)), "curvature_cuts": [round(float(z), 3) for z in qc], "rally_bar_cuts": bc.tolist(),
         "accel_ratio_median": {SH[s]: r1(np.nanmedian(F[shape == s, 2])) for s in SH}}
    dec = W["MINE"] | W["VERIFY"]
    R["by_shape"] = {SH[s]: {w: {"n": int((shape == s)[W[w]].sum()), "rally_atr_med": r1(np.median(F[(shape == s) & W[w], 0])),
                                 "bars_med": r1(np.median(F[(shape == s) & W[w], 1])),
                                 "HL1_next_%": r1(hl1f[(shape == s) & W[w]].mean() * 100), "LL_holds_%": r1(held[(shape == s) & W[w]].mean() * 100),
                                 "pullback_med_%": r1(np.nanmedian(pb[(shape == s) & W[w]]) * 100),
                                 "touch50_bar1-2_%": r1(np.isin(tch[(shape == s) & W[w]], (1, 2)).mean() * 100),
                                 "A2_at_HL1": r1(np.nanmean(A2[(shape == s) & W[w] & hl1]))} for w in WIN} for s in SH}
    log("events", len(p), "| by shape (n, rally ATR, bars, HL1 next %, LL holds %, pullback med %, touch 1-2 %, A2 at HL1):",
        {k: {w: tuple(v.values()) for w, v in d.items()} for k, d in R["by_shape"].items()})
    for other in (1, 2):
        R[f"accel_minus_{SH[other].lower()}_matched"] = {w: {
            "HL1_next_pp": pp(matched(hl1f, (shape == 0) & W[w], (shape == other) & W[w], st, ns), 100),
            "LL_holds_pp": pp(matched(held, (shape == 0) & W[w], (shape == other) & W[w], st, ns), 100),
            "pullback_pp": pp(matched(pb, (shape == 0) & W[w], (shape == other) & W[w], st, ns), 100),
            "touch50_1-2_pp": pp(matched(np.isin(tch, (1, 2)).astype(float), (shape == 0) & W[w], (shape == other) & W[w], st, ns), 100),
            "A2_at_HL1_pp": pp(matched(A2, (shape == 0) & W[w] & hl1, (shape == other) & W[w] & hl1, st, ns))} for w in WIN}
        log(f"accelerating − {SH[other]} (matched size × bars × LL# × band):", R[f"accel_minus_{SH[other].lower()}_matched"])
    # by rally size: accelerating vs linear (raw)
    SZ = ["<2", "2-3", "3-4", "4-6", "6-8", "≥8"]
    R["by_size"] = {}
    for si, nm in enumerate(SZ):
        o = {}
        for s in (0, 1):
            msk = (size == si) & (shape == s)
            o[SH[s]] = {"n_2004_21": int((msk & dec).sum()), "LL_holds_%": [r1(held[msk & W[w]].mean() * 100) for w in WIN],
                        "HL1_next_%": [r1(hl1f[msk & W[w]].mean() * 100) for w in WIN], "pullback_med_%": [r1(np.nanmedian(pb[msk & W[w]]) * 100) for w in WIN]}
        R["by_size"][nm] = o
    log("by rally size (accelerating vs linear: LL holds % M/V/H · pullback med % M/V/H):",
        {k: (v[SH[0]]["LL_holds_%"], v[SH[1]]["LL_holds_%"], "|", v[SH[0]]["pullback_med_%"], v[SH[1]]["pullback_med_%"], v[SH[0]]["n_2004_21"]) for k, v in R["by_size"].items()})
    # pullback depth then LL holds, accelerating vs linear (does a deep pullback after a parabola mean the same?)
    pbb = np.digitize(pb, [0.5, 0.7, 0.9, 1.0])
    R["holds_by_pullback"] = {SH[s]: {lab: [r1(held[(shape == s) & (pbb == i) & W[w]].mean() * 100) for w in WIN]
                                      for i, lab in enumerate(["<50", "50-70", "70-90", "90-100", "LL broke"])} for s in (0, 1)}
    log("LL holds % by pullback depth (M/V/H):", R["holds_by_pullback"])
    # features inside accelerating rallies
    acc = shape == 0
    st2 = strat_fn((size, 6), (bars3, 3), (band, 3)); ns2 = 54
    PFt = {}
    for i, f in enumerate(FEAT):
        xv = F[:, i]; fin = np.isfinite(xv)
        cut = np.nanpercentile(xv[W["MINE"] & acc & fin], [33.33, 66.67]); t3 = np.where(fin, np.digitize(xv, cut), -1)
        e = {"cuts": [round(float(z), 3) for z in cut]}
        for w in WIN:
            hi = acc & W[w] & (t3 == 2); lo = acc & W[w] & (t3 == 0)
            e[w] = pp(matched(held, hi, lo, st2, ns2), 100); e[w + "_HL1"] = pp(matched(hl1f, hi, lo, st2, ns2), 100)
            e[w + "_A2"] = pp(matched(A2, hi & hl1, lo & hl1, st2, ns2))
        vals = [e[w] for w in WIN]
        e["tangible"] = bool(all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals))
        PFt[f] = e
    R["features_in_accelerating"] = PFt
    log("features in accelerating rallies (top − bottom tercile; LL holds pp M/V/H · HL1 pp M/V/H · A2 M/V/H):",
        {f: (e["MINE"], e["VERIFY"], e["HOLDOUT"], "|", e["MINE_HL1"], e["VERIFY_HL1"], e["HOLDOUT_HL1"], "|", e["MINE_A2"], e["VERIFY_A2"], e["HOLDOUT_A2"], e["tangible"]) for f, e in PFt.items()})
    R["typical"] = {f: [r1(np.nanmedian(F[acc & dec, i])), r1(np.nanmedian(F[(shape == 1) & dec, i]))] for i, f in enumerate(FEAT)}
    log("typical (median accelerating vs linear, 2004-21):", R["typical"])
    # lake signals at H1 [H1 − 1, H1 + 1], accelerating rallies, LL holds
    import duckdb
    ev = pd.DataFrame({"k": np.arange(len(p)), "t": tk[p], "dP": D[p], "dH": D[Hi]})
    con = duckdb.connect(); con.register("ev", ev)
    J = con.execute(f"""WITH b AS (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)
                          WHERE ticker IN (SELECT DISTINCT t FROM ev))
                        SELECT ev.k, x.rid AS rP, y.rid AS rH FROM ev JOIN b x ON x.ticker = ev.t AND x.d = ev.dP
                        JOIN b y ON y.ticker = ev.t AND y.d = ev.dH""").fetchdf(); con.close()
    rP = np.full(len(p), -1, np.int64); rH = np.full(len(p), -1, np.int64)
    rP[J.k.to_numpy()] = J.rP.to_numpy(); rH[J.k.to_numpy()] = J.rH.to_numpy()
    okj = (rP >= 0) & (rH >= 0) & ((rH - rP) == (Hi - p))
    log("lake join", int(okj.sum()), "of", len(p))
    meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
    indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
    Wa = {w: W[w] & acc & okj for w in WIN}
    tests = []

    def evaluate(nm, pres):
        if int((pres & Wa["MINE"]).sum()) < 200 or (pres & Wa["MINE"]).mean() > 0.9 * Wa["MINE"].mean():
            return
        e = {"atom": nm}
        for w in WIN:
            a_ = pres & Wa[w]; b_ = ~pres & Wa[w]
            e[w] = pp(matched(held, a_, b_, st2, ns2), 100); e[w + "_A2"] = pp(matched(A2, a_ & hl1, b_ & hl1, st2, ns2)); e[w + "_n"] = int(a_.sum())
            if w == "MINE":
                a = np.bincount(st2[a_ & (held == 1)], minlength=ns2).astype(float); n1 = np.bincount(st2[a_], minlength=ns2).astype(float)
                m1 = np.bincount(st2[Wa[w] & (held == 1)], minlength=ns2).astype(float); N = np.bincount(st2[Wa[w]], minlength=ns2).astype(float)
                e["p"] = P1.cmh(a, n1, m1, N)
        tests.append(e)

    for j, nm in enumerate(names):
        if not (cov.get(nm) or {}).get("hist"):
            continue
        Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
        if len(Rr) < 1000:
            continue
        evaluate(nm, okj & (np.searchsorted(Rr, rH + 1, side="right") > np.searchsorted(Rr, rH - 1, side="left")))
    for f in sorted(z[:-4] for z in os.listdir(f"{LAKE}/atoms/dense") if z.endswith(".npy")):
        arr = np.load(f"{LAKE}/atoms/dense/{f}.npy", mmap_mode="r")
        vv = np.asarray(arr[np.where(okj, rH, 0)])
        for val in sorted(set(vv.tolist()) - {-1}):
            evaluate(f"{f}={val}@H1", okj & (vv == val))
    qv = P1.bh([e["p"] for e in tests])
    for e, q_ in zip(tests, qv):
        e["q"] = round(float(q_), 4); vals = [e[w] for w in WIN]
        e["tangible"] = bool(q_ <= 0.10 and (all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals)))
    tang = sorted([e for e in tests if e["tangible"]], key=lambda e: -min(abs(e[w]) for w in WIN))
    R["signals_at_H1_accelerating"] = {"tests": len(tests), "tangible": tang}
    log("signals at H1 (accelerating): tests", len(tests), "tangible", len(tang), "hold-side", sum(e["MINE"] > 0 for e in tang), "break-side", sum(e["MINE"] < 0 for e in tang))
    for e in tang[:36]:
        log("   SIG", e["atom"], e["MINE"], e["VERIFY"], e["HOLDOUT"], "| A2", e["MINE_A2"], e["VERIFY_A2"], e["HOLDOUT_A2"], "n", e["MINE_n"], e["VERIFY_n"], e["HOLDOUT_n"], "q", e["q"])
    ex = []
    for i in np.flatnonzero(np.isin(tk[p], ["ASTS", "AMD", "MSFT", "WDAY", "HRTG"]) & (D[p] >= "2022-01-01")):
        ex.append({"ticker": tk[p[i]], "LL": D[p[i]], "H1": D[Hi[i]], "next": "HL1" if hl1[i] else "LL broke", "shape": SH[int(shape[i])],
                   "LL_holds": bool(held[i] == 1), "pullback_%": r1(pb[i] * 100), "A2": r1(A2[i]), **{f: r1(F[i, j]) for j, f in enumerate(FEAT)}})
    R["examples"] = ex
    for e in ex:
        if e["rally_atr"] and e["rally_atr"] >= 4:
            log("   EX", e)
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
