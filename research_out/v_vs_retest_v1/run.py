"""V_VS_RETEST_V1 — descriptive (no returns): after a deep low, at the first HL1, does price go straight up (V), come back to the low
zone first (retest) or break the low (fail)? Can features known AT the HL1 tell V from retest? User 2026-12-09 ("V-dabloba vs
retest-dabloba kvleva"), 5-line plan approved ("ki, daiwye").

Pivots = the app's swing chips (3-3, known on pivot + 3; same scan as research_out/lh_count_turn_v1, parity 60/60).
Deep low L: a typed LL pivot whose low is the lowest low of the last 120 bars and ≤ 75 % of the highest high of the last 250 bars.
Event: the next low pivot after L is an HL (= HL1); the state time is its confirmation bar c (knowable).
  B = the high of the last pivot high before L (the swing high the decline left behind); zone = low(L) + 1 ATR(L).
  Target T = max(B, low(L) + 4 ATR(L)) (first run with T = B: 36 % already broken before the HL1 — replaced before any feature result).
  From c + 1, within 120 bars: FAIL = a low below low(L) before a high above T; V = a high above T before any low inside the zone;
  RETEST = the zone is touched (low not broken) and then a high above T; NONE = none of these in 120 bars. A bar that breaks the
  low counts as FAIL even if it also breaks B. Events already above B at c (broke out before the HL1 confirmed) are reported apart.
Features at c: depth (close / EMA200 − 1 on L), LL run ending in L, 60-bar drop to L, volume climax (max vol of the 3 bars to L /
mean of the 20 before), HL1 height ((HL1 low − L low) / ATR(L)), market drawdown (median close / 250-bar high − 1 of all eligible
names on L's day).
Pre-registered: a feature SEPARATES V from retest if, among V + RETEST, P(V) of its top tercile − bottom tercile is ≥ 10 pp with
the same sign in all three eras (2004-12 / 2013-21 / 2022-26) and all three price bands (< 21 / 21-89 / ≥ 89). Terciles are fixed
on the liquid-500 events. P(FAIL) by tercile is reported beside it, descriptive.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/v_vs_retest_v1/run.py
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
ERAS = (("2004-12", "2004", "2012"), ("2013-21", "2013", "2021"), ("2022-26", "2022", "2026"))
BANDS = (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))
HORIZON = 120


@njit(cache=False)
def events(h, l, starts, ends):
    """per deep LL followed directly by an HL1: (L pivot, HL1 pivot, HL1 confirmation, last pivot high before L, LL run at L).
    Same pivot rules and one-type-per-bar quirk as the app; LL run = lower lows in a row since the last HL (EQL neutral)."""
    cap = len(h) // 20 + 10
    oL = np.empty(cap, np.int64); oH = np.empty(cap, np.int64); oC = np.empty(cap, np.int64); oB = np.empty(cap, np.int64)
    oR = np.empty(cap, np.int32)
    k = 0
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1.0; pl = -1.0; run = -1; last_hp = -1; cand = -1; cand_B = -1; cand_run = 0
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
                ph = h[i]; last_hp = i
            if isl:
                p = l[i]
                if pl > 0:
                    if p > pl:                                   # HL
                        if cand >= 0 and run >= 1 and k < cap:
                            oL[k] = cand; oH[k] = i; oC[k] = c; oB[k] = cand_B; oR[k] = cand_run; k += 1
                        cand = -1; run = 0
                    elif p < pl:                                 # LL
                        run = run + 1 if run >= 0 else -1
                        cand = -1
                        if run >= 1 and i - s >= 250 and last_hp >= 0:
                            lo120 = l[i - 119]
                            for j in range(i - 118, i + 1):
                                if l[j] < lo120:
                                    lo120 = l[j]
                            hi250 = h[i - 249]
                            for j in range(i - 248, i + 1):
                                if h[j] > hi250:
                                    hi250 = h[j]
                            if p <= lo120 and p <= 0.75 * hi250:
                                cand = i; cand_B = last_hp; cand_run = run
                pl = p
    return oL[:k], oH[:k], oC[:k], oB[:k], oR[:k]


@njit(cache=False)
def outcomes(h, l, ends_of, oL, oC, tgt, zone):
    """0 NONE, 1 V, 2 RETEST, 3 FAIL, 4 already above the target at c; plus the bar of the resolution."""
    n = len(oL); res = np.zeros(n, np.int8); when = np.full(n, -1, np.int64)
    for x in range(n):
        L = oL[x]; c = oC[x]; B = tgt[x]; lowL = l[L]; z = zone[x]
        pre = False
        for j in range(L + 1, c + 1):
            if h[j] > B:
                pre = True
                break
        if pre:
            res[x] = 4; when[x] = c
            continue
        touched = False
        end = min(c + 1 + HORIZON, ends_of[c])
        for j in range(c + 1, end):
            if l[j] < lowL:
                res[x] = 3; when[x] = j
                break
            if h[j] > B:
                res[x] = 2 if touched else 1; when[x] = j
                break
            if l[j] <= z:
                touched = True
    return res, when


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


@njit(cache=False)
def dd250(c, h, starts, ends):
    """close / highest high of the last 250 bars − 1 (NaN before 250 bars or on a non-positive max); monotonic deque, O(n)."""
    out = np.full(len(c), np.nan)
    dq = np.empty(len(c), np.int64)
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]; head = 0; tail = 0
        for j in range(s, e):
            while tail > head and h[dq[tail - 1]] <= h[j]:
                tail -= 1
            dq[tail] = j; tail += 1
            if dq[head] <= j - 250:
                head += 1
            if j - s >= 249:
                m = h[dq[head]]
                if m > 0:
                    out[j] = c[j] / m - 1.0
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
    vol = B.volume.to_numpy(float)
    e200 = ema_series(bk.c, starts, ends, 200)
    oL, oH, oC, oB, oR = events(bk.h, bk.l, starts, ends)
    atrL = bk.atrp[oL] * bk.c[oL]
    zone = bk.l[oL] + atrL
    # target (2026-12-09, fixed BEFORE any feature result was seen): the first run used the bare last pivot high B, which was
    # already exceeded before the HL1 confirmed in 36 % of events (59,796 / 168,419) — too close to tell V from retest (WDAY 2026
    # broke it, then retested the low). Target = max(B, low + 4 ATR).
    tgt = np.maximum(bk.h[oB], bk.l[oL] + 4 * atrL)
    res, when = outcomes(bk.h, bk.l, bk.ends_of, oL, oC, tgt, zone)
    log("deep-low → HL1 events", len(oL), {n: int((res == v).sum()) for v, n in enumerate(("NONE", "V", "RETEST", "FAIL", "PRE_BROKEN"))})
    # market drawdown: median close / 250-bar high − 1 of eligible names, per day
    d250 = dd250(bk.c, bk.h, starts, ends)
    mk = pd.Series(np.where(bk.ok, d250, np.nan)).groupby(bk.D).median()
    F = pd.DataFrame({
        "depth": bk.c[oL] / e200[oL] - 1,
        "ll_run": oR.astype(float),
        "drop60": np.array([bk.l[L] / bk.h[max(L - 59, s_):L + 1].max() - 1 for L, s_ in zip(oL, starts[np.searchsorted(starts, oL, side="right") - 1])]),
        "vol_climax": np.array([vol[L - 2:L + 1].max() / max(np.nanmean(vol[L - 22:L - 2]), 1.0) for L in oL]),
        "hl1_height": (bk.l[oH] - bk.l[oL]) / atrL,
        "mkt_dd": mk.reindex(bk.D[oL]).to_numpy(),
    })
    yr = bk.D[oC].astype("U4"); cl = bk.c[oC]
    res_all = {"events": int(len(oL)), "outcomes_all": {n: int((res == v).sum()) for v, n in enumerate(("NONE", "V", "RETEST", "FAIL", "PRE_BROKEN"))},
               "definition": {"deep_low": "typed LL, lowest low of 120 bars, ≤ 75 % of the 250-bar high", "zone_atr": 1.0, "horizon": HORIZON}}
    cuts = {}
    for uni, U in (("liquid500", L5), ("all_eligible", bk.ok)):
        R = {}
        m0 = U[oC] & (res != 4)
        R["n_events"] = int(m0.sum()); R["pre_broken"] = int((U[oC] & (res == 4)).sum())
        R["outcome_share_%"] = {n: pct(res[m0] == v) for v, n in ((1, "V"), (2, "RETEST"), (3, "FAIL"), (0, "NONE"))}
        succ = m0 & ((res == 1) | (res == 2))
        R["P_V_among_success_%"] = pct(res[succ] == 1)
        R["eras"] = {en: {"n": int((m0 & (yr >= lo) & (yr <= hi)).sum()),
                          **{n: pct(res[m0 & (yr >= lo) & (yr <= hi)] == v) for v, n in ((1, "V"), (2, "RETEST"), (3, "FAIL"))},
                          "P_V_succ": pct(res[succ & (yr >= lo) & (yr <= hi)] == 1)} for en, lo, hi in ERAS}
        R["bands"] = {bn: {"n": int((m0 & (cl >= lo) & (cl < hi)).sum()),
                           **{n: pct(res[m0 & (cl >= lo) & (cl < hi)] == v) for v, n in ((1, "V"), (2, "RETEST"), (3, "FAIL"))},
                           "P_V_succ": pct(res[succ & (cl >= lo) & (cl < hi)] == 1)} for bn, lo, hi in BANDS}
        bars_v = (when - oC).astype(float)
        R["median_bars_to_resolution"] = {n: (None if not (m0 & (res == v)).any() else float(np.median(bars_v[m0 & (res == v)])))
                                          for v, n in ((1, "V"), (2, "RETEST"), (3, "FAIL"))}
        FE = {}
        for f in F.columns:
            x = F[f].to_numpy(float)
            if f not in cuts:
                cuts[f] = np.nanpercentile(x[m0], [33.33, 66.67])
            t3 = np.where(np.isnan(x), -1, np.digitize(x, cuts[f]))
            o = {"cuts": [round(float(v), 4) for v in cuts[f]]}
            for t in (0, 1, 2):
                s_ = succ & (t3 == t); a_ = m0 & (t3 == t)
                o[f"T{t + 1}"] = {"n": int(a_.sum()), "P_V_succ": pct(res[s_] == 1), "P_FAIL": pct(res[a_] == 3)}
            d = lambda s1, s3: None if pct(res[s1] == 1) is None or pct(res[s3] == 1) is None else round(pct(res[s3] == 1) - pct(res[s1] == 1), 1)
            o["diff_T3_minus_T1"] = d(succ & (t3 == 0), succ & (t3 == 2))
            seg = [d(succ & (t3 == 0) & (yr >= lo) & (yr <= hi), succ & (t3 == 2) & (yr >= lo) & (yr <= hi)) for _, lo, hi in ERAS] + \
                  [d(succ & (t3 == 0) & (cl >= lo) & (cl < hi), succ & (t3 == 2) & (cl >= lo) & (cl < hi)) for _, lo, hi in BANDS]
            o["diffs_eras_then_bands"] = seg
            o["separates"] = bool(all(v is not None and v >= 10 for v in seg) or all(v is not None and v <= -10 for v in seg))
            FE[f] = o
        R["features"] = FE
        res_all[uni] = R
        log(uni, "n", R["n_events"], "pre-broken", R["pre_broken"], R["outcome_share_%"], "P(V|success)", R["P_V_among_success_%"],
            "\n  ", {f: (FE[f]["T1"]["P_V_succ"], FE[f]["T3"]["P_V_succ"], FE[f]["diff_T3_minus_T1"], FE[f]["separates"]) for f in FE})
    json.dump(res_all, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
