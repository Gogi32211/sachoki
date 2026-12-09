"""PARABOLIC_FALL_V1 — descriptive: after an ACCELERATING (parabolic) fall, what marks the end vs a continuation, and does the parabola
shape add anything beyond the depth of the fall? User 2026-12-09 ("parabolur gavardnebs mivxedot" → 5-line plan → "ki, daiwye"). No seal.

Event (causal, Book21 2004-26): the first bar t (ok) whose close sits ≥ X ATR under the highest high of the last 40 bars (peak k, ATR on
the peak bar, 10 ≤ t − k ≤ 40), at most one event per ticker per 40 bars. X = 8 (primary), 6 and 12 (robustness).
Shape at t: quadratic fit of log close over [k, t] (x ∈ [0, 1]) → curvature q / |total log drop| (negative = the fall ACCELERATES), R²;
also the last-third / first-third drop ratio. Shape groups = MINE terciles of the normalised curvature: PARABOLIC (most negative) /
LINEAR / DECELERATING.
Outcomes: LOW HOLDS = the lowest low of [k, t] is not broken in the next 120 bars; FURTHER drop = (that low − the 120-bar minimum) / ATR;
Book60 A2 (market-excess, entry t + 1 open) and R2 (raw %, win share).
Comparisons: parabolic vs linear matched on fall duration tercile × price band × ATR quintile (same depth by construction); features
inside parabolic falls (top vs bottom MINE tercile, matched on duration tercile × band); lake signals at [t − 2, t] and dense on t;
the first LL → HL1 after the fall (LL pivot within [t − 5, t + 30]) — leg-1 good vs not (LL_HL1_PATH_V1 rule).
"Tangible" = ≥ 3 pp same sign in MINE 2004-12 / VERIFY 2013-21 / HOLDOUT 2022-26 (signals also BH q ≤ 0.10).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/parabolic_fall_v1/run.py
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
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = P1.WIN; HZ = 120; LOOKP = 40; COOL = 40
FEAT = ["duration", "drop_pct", "r2_fit", "accel_ratio", "vol_t", "vol_max5", "gapdowns5", "atr_expansion", "down_streak", "rsi14",
        "below_ema50_atr", "clv_t", "drop_last5_atr"]


def r1(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 1)


@njit(cache=False)
def rsi_wilder(c, starts, ends, n=14):
    out = np.full(len(c), np.nan)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        if e - s <= n:
            continue
        g = 0.0; d = 0.0
        for j in range(s + 1, s + n + 1):
            ch = c[j] - c[j - 1]
            if ch > 0:
                g += ch
            else:
                d -= ch
        g /= n; d /= n
        out[s + n] = 100.0 if d == 0 else 100 - 100 / (1 + g / d)
        for j in range(s + n + 1, e):
            ch = c[j] - c[j - 1]
            g = (g * (n - 1) + (ch if ch > 0 else 0.0)) / n
            d = (d * (n - 1) + (-ch if ch < 0 else 0.0)) / n
            out[j] = 100.0 if d == 0 else 100 - 100 / (1 + g / d)
    return out


@njit(cache=False)
def events(h, l, c, v, atr, ok, starts, ends, X):
    cap = len(h) // 20 + 1000
    T = np.empty(cap, np.int64); K = np.empty(cap, np.int64); n = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]; last = -10 ** 9
        for t in range(s + 60, e):
            if t - last < COOL or not ok[t]:
                continue
            k = t - LOOKP
            for j in range(t - LOOKP, t + 1):
                if h[j] > h[k]:
                    k = j
            L = t - k
            if L < 10 or not (atr[k] > 0):
                continue
            if (h[k] - c[t]) / atr[k] >= X:
                T[n] = t; K[n] = k; n += 1; last = t
                if n >= cap:
                    return T[:n], K[:n]
    return T[:n], K[:n]


@njit(cache=False)
def shape_feats(h, l, c, v, atr, rsi, ema50, ends_of, T, K):
    n = len(T); F = np.full((n, 13), np.nan); Q = np.full(n, np.nan)
    hold = np.zeros(n, np.int8); further = np.full(n, np.nan); tlow = np.full(n, -1, np.int64)
    for x in range(n):
        t = T[x]; k = K[x]; L = t - k
        # quadratic fit of log close on x in [0, 1]
        m = L + 1
        sx = 0.0; sx2 = 0.0; sx3 = 0.0; sx4 = 0.0; sy = 0.0; sxy = 0.0; sx2y = 0.0
        for j in range(m):
            xx = j / L; yy = np.log(c[k + j])
            sx += xx; sx2 += xx * xx; sx3 += xx ** 3; sx4 += xx ** 4; sy += yy; sxy += xx * yy; sx2y += xx * xx * yy
        A = np.empty((3, 3)); bvec = np.empty(3)
        A[0, 0] = float(m); A[0, 1] = sx; A[0, 2] = sx2; A[1, 0] = sx; A[1, 1] = sx2; A[1, 2] = sx3; A[2, 0] = sx2; A[2, 1] = sx3; A[2, 2] = sx4
        bvec[0] = sy; bvec[1] = sxy; bvec[2] = sx2y
        coef = np.linalg.solve(A, bvec)
        ybar = sy / m; sst = 0.0; sse = 0.0
        for j in range(m):
            xx = j / L; yy = np.log(c[k + j]); fit = coef[0] + coef[1] * xx + coef[2] * xx * xx
            sst += (yy - ybar) ** 2; sse += (yy - fit) ** 2
        tot = np.log(c[t]) - np.log(c[k])
        Q[x] = coef[2] / abs(tot) if tot != 0 else np.nan
        a1 = k + L // 3; a2 = k + (2 * L) // 3
        d1 = np.log(c[k]) - np.log(c[a1]); d3 = np.log(c[a2]) - np.log(c[t])
        pv = 0.0
        for j in range(t - 20, t):
            pv += v[j]
        pv /= 20.0
        vm5 = 0.0; gd = 0
        for j in range(t - 4, t + 1):
            if pv > 0 and v[j] / pv > vm5:
                vm5 = v[j] / pv
            if h[j] < l[j - 1]:
                gd += 1
        ds = 0
        for j in range(t, k, -1):
            if c[j] < c[j - 1]:
                ds += 1
            else:
                break
        F[x, 0] = L; F[x, 1] = (c[t] / h[k] - 1) * 100; F[x, 2] = 1 - sse / sst if sst > 0 else np.nan
        F[x, 3] = d3 / d1 if d1 > 0.002 else 20.0
        F[x, 4] = v[t] / pv if pv > 0 else np.nan; F[x, 5] = vm5; F[x, 6] = gd
        F[x, 7] = atr[t] / atr[k] if atr[k] > 0 else np.nan; F[x, 8] = ds; F[x, 9] = rsi[t]
        F[x, 10] = (ema50[t] - c[t]) / atr[k] if ema50[t] == ema50[t] else np.nan
        F[x, 11] = (c[t] - l[t]) / (h[t] - l[t]) if h[t] > l[t] else 0.5
        F[x, 12] = (c[t - 5] - c[t]) / atr[k]
        lo = l[k]
        for j in range(k, t + 1):
            if l[j] < lo:
                lo = l[j]
        end = t + 1 + HZ
        if end > ends_of[t]:
            hold[x] = -1; continue
        mn = lo; mi = -1
        for j in range(t + 1, end):
            if l[j] < mn:
                mn = l[j]; mi = j
        hold[x] = 1 if mi < 0 else 2
        further[x] = (lo - mn) / atr[k]
        tlow[x] = mi - t if mi >= 0 else 0
    return F, Q, hold, further, tlow


def strat_fn(*parts):
    s = np.zeros(len(parts[0][0]), np.int64)
    for p_, nlev in parts:
        s = s * nlev + p_
    return s


def matched(y, x, base, strat, ns):
    """Σ w_k (mean y | x, k − mean y | base, k), w = x counts; y real-valued (works for 0/1 and A2)."""
    ok = np.isfinite(y)
    xs = x & ok; bs = base & ok
    n1 = np.bincount(strat[xs], minlength=ns).astype(float); s1 = np.bincount(strat[xs], y[xs], ns)
    n0 = np.bincount(strat[bs], minlength=ns).astype(float); s0 = np.bincount(strat[bs], y[bs], ns)
    k = (n1 > 0) & (n0 > 0)
    if n1[k].sum() < 30:
        return None
    w = n1[k] / n1[k].sum()
    return float((w * (s1[k] / n1[k] - s0[k] / n0[k])).sum())


def pp(v, scale=1.0):
    return None if v is None or not np.isfinite(v) else round(float(v) * scale, 1)


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    vol = bk.B.volume.to_numpy(float); atr = bk.atrp * bk.c
    rsi = rsi_wilder(bk.c, starts, ends); ema50 = LLC.ema_series(bk.c, starts, ends, 50)
    yrs = D.astype("U4")
    R = {}
    for X in (8.0, 6.0, 12.0):
        T, K = events(bk.h, bk.l, bk.c, vol, atr, bk.ok, starts, ends, X)
        F, Q, hold, further, tlow = shape_feats(bk.h, bk.l, bk.c, vol, atr, rsi, ema50, bk.ends_of, T, K)
        use = hold > 0
        T, K, F, Q, hold, further, tlow = (z[use] for z in (T, K, F, Q, hold, further, tlow))
        held = (hold == 1).astype(float); A2 = bk.A2[T]; R2 = bk.R2[T]
        endd = D[np.minimum(T + 1 + HZ, bk.ends_of[T] - 1)]
        W = {w: (D[T] >= a) & (endd <= b) for w, (a, b) in WIN.items()}
        qc = np.nanpercentile(Q[W["MINE"]], [33.33, 66.67]); shape = np.digitize(Q, qc)      # 0 = most negative = PARABOLIC
        dc = np.nanpercentile(F[W["MINE"], 0], [33.33, 66.67]); dur3 = np.digitize(F[:, 0], dc)
        band = bk.band[T].astype(np.int64); aq = bk.aq(T).astype(np.int64)
        st = strat_fn((dur3, 3), (band, 3), (aq, 5)); ns = 45
        SH = {0: "PARABOLIC (accelerating)", 1: "LINEAR", 2: "DECELERATING"}
        o = {"events": int(len(T)), "curvature_cuts": [round(float(z), 3) for z in qc],
             "accel_ratio_median_by_shape": {SH[s]: r1(np.nanmedian(F[shape == s, 3])) for s in SH},
             "shape": {}}
        for s in SH:
            m = shape == s
            o["shape"][SH[s]] = {w: {"n": int((m & W[w]).sum()), "low_holds_%": r1(held[m & W[w]].mean() * 100),
                                     "further_drop_atr_median": r1(np.nanmedian(further[m & W[w]])),
                                     "A2_mean": r1(np.nanmean(A2[m & W[w]])), "A2_median": r1(np.nanmedian(A2[m & W[w]])),
                                     "R2_win_%": r1(np.nanmean(R2[m & W[w]] > 0) * 100), "R2_mean": r1(np.nanmean(R2[m & W[w]]))} for w in WIN}
        o["parabolic_minus_linear_matched"] = {w: {"low_holds_pp": pp(matched(held, (shape == 0) & W[w], (shape == 1) & W[w], st, ns), 100),
                                                   "A2_pp": pp(matched(A2, (shape == 0) & W[w], (shape == 1) & W[w], st, ns))} for w in WIN}
        o["parabolic_minus_decel_matched"] = {w: {"low_holds_pp": pp(matched(held, (shape == 0) & W[w], (shape == 2) & W[w], st, ns), 100),
                                                  "A2_pp": pp(matched(A2, (shape == 0) & W[w], (shape == 2) & W[w], st, ns))} for w in WIN}
        log(f"X={X:g} ATR events", len(T), "| shape:", {SH[s]: {w: (v["n"], v["low_holds_%"], v["further_drop_atr_median"], v["A2_mean"], v["R2_win_%"]) for w, v in o["shape"][SH[s]].items()} for s in SH})
        log(f"   parabolic − linear (matched dur × band × ATRq):", o["parabolic_minus_linear_matched"], "| − decel:", o["parabolic_minus_decel_matched"])
        if X == 8.0:
            par = shape == 0
            o["A2_by_year_parabolic"] = {y: r1(np.nanmean(A2[par & (yrs[T] == y)])) for y in sorted(set(yrs[T])) if (par & (yrs[T] == y)).sum() >= 30}
            o["A2_by_year_linear"] = {y: r1(np.nanmean(A2[(shape == 1) & (yrs[T] == y)])) for y in sorted(set(yrs[T])) if ((shape == 1) & (yrs[T] == y)).sum() >= 30}
            o["typical"] = {f: [r1(np.nanmedian(F[par & (W["MINE"] | W["VERIFY"]), i])), r1(np.nanmedian(F[(shape == 1) & (W["MINE"] | W["VERIFY"]), i]))] for i, f in enumerate(FEAT)}
            log("   typical (median parabolic vs linear, 2004-21):", o["typical"])
            # features inside parabolic falls
            st2 = strat_fn((dur3, 3), (band, 3)); ns2 = 9
            PF = {}
            for i, f in enumerate(FEAT):
                xv = F[:, i]; fin = np.isfinite(xv)
                cut = np.nanpercentile(xv[W["MINE"] & par & fin], [33.33, 66.67]); t3 = np.where(fin, np.digitize(xv, cut), -1)
                e = {"cuts": [round(float(z), 3) for z in cut]}
                for w in WIN:
                    hi = par & W[w] & (t3 == 2); lo = par & W[w] & (t3 == 0)
                    e[w] = pp(matched(held, hi, lo, st2, ns2), 100); e[w + "_A2"] = pp(matched(A2, hi, lo, st2, ns2))
                    e[w + "_holds_by_tercile"] = [r1(held[par & W[w] & (t3 == z)].mean() * 100) for z in range(3)]
                    e[w + "_A2_by_tercile"] = [r1(np.nanmean(A2[par & W[w] & (t3 == z)])) for z in range(3)]
                vals = [e[w] for w in WIN]; av = [e[w + "_A2"] for w in WIN]
                e["tangible_holds"] = bool(all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals))
                e["A2_same_sign_3"] = bool(all(v is not None and v > 0.3 for v in av) or all(v is not None and v < -0.3 for v in av))
                PF[f] = e
            o["features_in_parabolic"] = PF
            log("   features in parabolic falls (top − bottom tercile: holds pp M/V/H · A2 M/V/H):",
                {f: (e["MINE"], e["VERIFY"], e["HOLDOUT"], "|", e["MINE_A2"], e["VERIFY_A2"], e["HOLDOUT_A2"], e["tangible_holds"], e["A2_same_sign_3"]) for f, e in PF.items()})
            # time to the 120-bar low and further drop distribution (parabolic)
            o["further_drop_atr_quantiles_parabolic"] = {w: [r1(np.nanpercentile(further[par & W[w]], q_)) for q_ in (25, 50, 75, 90)] for w in WIN}
            o["bars_to_120bar_low_median_parabolic"] = {w: r1(np.nanmedian(tlow[par & W[w] & (hold == 2)])) for w in WIN}
            log("   further drop ATR p25/50/75/90 (parabolic):", o["further_drop_atr_quantiles_parabolic"], "| bars to the low:", o["bars_to_120bar_low_median_parabolic"])
            # the first LL → HL1 after the fall
            row, ser, typ, mm, piv, hhp = LLC.scan_lows(bk.h, bk.l, starts, ends)
            nxt = P1.pairs(row, ser, typ)
            s1 = (typ == P1.LL_) & (nxt >= 0); s1[s1] = typ[nxt[s1]] == P1.HL_
            xi = np.flatnonzero(s1); pL = row[xi] - 3; cq = row[nxt[xi]]; qq = cq - 3
            okp = bk.ok[cq]; pL, cq, qq = pL[okp], cq[okp], qq[okp]
            atrL = bk.atrp[pL] * bk.c[pL]
            Hi, FP, lab = P1.path(bk.o, bk.h, bk.l, bk.c, vol, bk.ends_of, pL, qq, cq, atrL)
            good = (FP[:, 2] >= 4) & (FP[:, 3] < 0.5)
            order = np.argsort(pL); pLs = pL[order]
            fb = {}
            for nm, msk in (("parabolic", par), ("linear", shape == 1), ("decelerating", shape == 2)):
                idx = np.flatnonzero(msk)
                lo_i = np.searchsorted(pLs, T[idx] - 5, "left"); hi_i = np.searchsorted(pLs, T[idx] + 30, "right")
                pick = np.array([order[a] if a < b and tk[pL[order[a]]] == tk[T[i]] else -1 for a, b, i in zip(lo_i, hi_i, idx)])
                okk = pick >= 0
                ev_i = idx[okk]; pk = pick[okk]; lb = lab[pk]; gd = good[pk]; real = lb == 1; val = np.isin(lb, (1, 2))
                fb[nm] = {"with_first_LL_HL1_%": r1(okk.mean() * 100),
                          **{w: {"leg1_good_share_%": r1(gd[val & W[w][ev_i]].mean() * 100),
                                 "LL_holds_leg1_good_%": r1(real[val & gd & W[w][ev_i]].mean() * 100),
                                 "LL_holds_leg1_not_%": r1(real[val & ~gd & W[w][ev_i]].mean() * 100),
                                 "A2_at_HL1_good": r1(np.nanmean(bk.A2[cq[pk[val & gd & W[w][ev_i]]]])),
                                 "A2_at_HL1_not": r1(np.nanmean(bk.A2[cq[pk[val & ~gd & W[w][ev_i]]]]))} for w in WIN}}
            o["first_bounce"] = fb
            log("   first LL → HL1 after the fall:", fb)
            # lake signals at [t − 2, t] + dense on t, inside parabolic falls
            con = __import__("duckdb").connect()
            ev = pd.DataFrame({"k": np.arange(len(T)), "t": tk[T], "d": D[T]}); con.register("ev", ev)
            J = con.execute(f"""SELECT ev.k, b.rid FROM ev JOIN (SELECT ticker, CAST(d AS VARCHAR) d, file_row_number AS rid
                                 FROM read_parquet('{LAKE}/bars_1d.parquet', file_row_number = true)) b ON b.ticker = ev.t AND b.d = ev.d""").fetchdf()
            con.close()
            rT = np.full(len(T), -1, np.int64); rT[J.k.to_numpy()] = J.rid.to_numpy(); okj = rT >= 0
            log("   lake join", int(okj.sum()), "of", len(T))
            meta = json.load(open(f"{LAKE}/atoms/atoms.json")); names = meta["names"]; cov = meta["coverage"]
            indptr = np.load(f"{LAKE}/atoms/indptr.npy"); rows = np.load(f"{LAKE}/atoms/rows.npy", mmap_mode="r")
            tests = []
            Wp = {w: W[w] & par & okj for w in WIN}

            def evaluate(nm, pres):
                if int((pres & Wp["MINE"]).sum()) < 150:
                    return
                e = {"atom": nm}
                for w in WIN:
                    a_ = pres & Wp[w]; b_ = ~pres & Wp[w]
                    e[w] = pp(matched(held, a_, b_, st2, ns2), 100); e[w + "_A2"] = pp(matched(A2, a_, b_, st2, ns2))
                    e[w + "_n"] = int(a_.sum())
                    if w == "MINE":
                        a = np.bincount(st2[a_ & (held == 1)], minlength=ns2).astype(float); n1 = np.bincount(st2[a_], minlength=ns2).astype(float)
                        m1 = np.bincount(st2[Wp[w] & (held == 1)], minlength=ns2).astype(float); N = np.bincount(st2[Wp[w]], minlength=ns2).astype(float)
                        e["p"] = P1.cmh(a, n1, m1, N)
                tests.append(e)

            for j, nm in enumerate(names):
                if not (cov.get(nm) or {}).get("hist"):
                    continue
                Rr = np.asarray(rows[indptr[j]:indptr[j + 1]])
                if len(Rr) < 1000:
                    continue
                evaluate(nm, okj & (np.searchsorted(Rr, rT, side="right") > np.searchsorted(Rr, rT - 2, side="left")))
            for f in sorted(z[:-4] for z in os.listdir(f"{LAKE}/atoms/dense") if z.endswith(".npy")):
                arr = np.load(f"{LAKE}/atoms/dense/{f}.npy", mmap_mode="r")
                vv = np.asarray(arr[np.where(okj, rT, 0)])
                for val_ in sorted(set(vv.tolist()) - {-1}):
                    evaluate(f"{f}={val_}", okj & (vv == val_))
            qv = P1.bh([e["p"] for e in tests])
            for e, q_ in zip(tests, qv):
                e["q"] = round(float(q_), 4); vals = [e[w] for w in WIN]
                e["tangible"] = bool(q_ <= 0.10 and (all(v is not None and v >= 3 for v in vals) or all(v is not None and v <= -3 for v in vals)))
            tang = sorted([e for e in tests if e["tangible"]], key=lambda e: -min(abs(e[w]) for w in WIN))
            o["signals"] = {"tests": len(tests), "tangible": tang}
            log("   signal tests", len(tests), "tangible", len(tang), "end-side", sum(e["MINE"] > 0 for e in tang), "continuation-side", sum(e["MINE"] < 0 for e in tang))
            for e in tang[:40]:
                log("   SIG", e["atom"], e["MINE"], e["VERIFY"], e["HOLDOUT"], "| A2", e["MINE_A2"], e["VERIFY_A2"], e["HOLDOUT_A2"], "n", e["MINE_n"], e["VERIFY_n"], e["HOLDOUT_n"], "q", e["q"])
            # examples
            ex = []
            for i in np.flatnonzero((tk[T] == "ASTS") | (tk[T] == "AMD") | (tk[T] == "WDAY") | (tk[T] == "MSFT")):
                if D[T[i]] >= "2022-01-01":
                    ex.append({"ticker": tk[T[i]], "event": D[T[i]], "peak": D[K[i]], "shape": SH[int(shape[i])], "curv": r1(Q[i] * 10) if np.isfinite(Q[i]) else None,
                               "low_holds": bool(held[i] == 1), "further_atr": r1(further[i]), "A2": r1(A2[i]), **{f: r1(F[i, j]) for j, f in enumerate(FEAT)}})
            o["examples"] = ex
            for e in ex:
                log("   EX", e)
        R[f"X{int(X)}"] = o
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
