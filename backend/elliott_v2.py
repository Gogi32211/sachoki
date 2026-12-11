"""
backend/elliott_v2.py — 〽️ EW v2 counting (user 2026-12-12 "ki, daiwye 1-dan da gaagrdzele yvela", after the TradingView review
research_out/elliott_v1/TV_REVIEW.md). Same causal ATR zigzag as v1 (elliott.zigzag); what changes is how a count is chosen:

  #2 protected-swing context (MQLSoftware): in an up-trend the low before each new HH is protected; the trend flips only on a CLOSE
     beyond the protected level. A count against that context, while it is ≤ 3 legs, is read as a correction A-B-C (not 1-2-3).
  #3 count lock (Willy EIE / LunqFX / SMC Fusion): the previous bar's anchor is kept while it still gives a valid reading; a new anchor
     is searched only when it fails.
  #4 diagonal (Pattern Analyzer / Geometrics / Rule Checker): a wave-4 / wave-1 overlap is allowed when the shape contracts —
     wave 4 stays beyond wave 2's end, L4 ≤ L2, L3 ≤ 1.15·L1 and (once wave 5 runs) L5 ≤ 1.15·L3. Marked dg = 1.
  #5 auto degree (FEELS): among K = 2 / 3 / 5 × ATR the largest whose count is past its second leg is shown (k field).
  #1 (3-vs-5 on 1H) was tested first and STOPPED (sub35_test.py): it carries no information, so it is not used here.

Everything stays causal: a bar's record uses only bars ≤ that bar (tests/test_elliott_no_lookahead.py covers v2 too).
Record fields as v1 (d, w, nx, ok, p, np, guess, inv, fib, abc) + m ("imp" | "corr"), dg, k.
"""
from __future__ import annotations

import numpy as np

import elliott as E

KS_AUTO = (2.0, 3.0, 5.0)
CORR = {1: "A", 2: "B", 3: "C"}


def _valid_v2(x: list, n: int):
    """→ (valid, diagonal) for an impulse reading of x[0..n] (count's own frame)."""
    dg = False
    if n >= 4 and x[3] <= x[1]:
        return False, False                              # wave 3 must end beyond wave 1
    if n >= 4 and x[4] <= x[1]:                          # wave 4 in wave 1's zone: only as a contracting diagonal
        l1, l2, l3, l4 = x[1] - x[0], x[1] - x[2], x[3] - x[2], x[3] - x[4]
        if not (x[4] > x[2] and l4 <= l2 and l3 <= 1.15 * l1):
            return False, False
        dg = True
    if n >= 5:
        l1, l3, l5 = x[1] - x[0], x[3] - x[2], x[5] - x[4]
        if l3 < l1 and l3 < l5:
            return False, False                          # rule 2
        if dg and l5 > 1.15 * l3:
            return False, False
    if n >= 7 and x[7] > x[5] + 0.382 * (x[5] - x[6]):
        return False, False
    return True, dg


def _fib_corr(x: list, n: int, s: int):
    L, inv = [], None
    if n == 1:
        inv = x[0]
    elif n == 2:
        L = [(f"B: {r * 100:.1f}%", x[1] - r * (x[1] - x[0])) for r in (0.5, 0.618, 0.786)]; inv = x[0]
    elif n == 3:
        L = [(f"C: {r:g}×A", x[2] + r * (x[1] - x[0])) for r in (0.618, 1.0, 1.618)]; inv = x[2]
    return [(lab, s * v) for lab, v in L], (s * inv if inv is not None else None)


def choose(pts: list, prev: tuple | None, trend: int):
    """pts = [(bar, price, kind)], last = running extreme. → dict or None. prev = (anchor_bar, s) of the previous bar."""
    m = len(pts)
    if m < 2:
        return None
    cands = []
    for i in range(max(0, m - 1 - E.MAXLEG), m - 1):
        kind = pts[i][2]
        s = 1 if kind == -1 else -1
        x0 = s * pts[i][1]
        if any(s * p[1] < x0 for p in pts[i + 1:] if p[2] == kind):
            continue
        n = m - 1 - i
        x = [s * p[1] for p in pts[i:]]
        ok, dg = _valid_v2(x, n)
        corr_ok = n <= 3
        if ok or corr_ok:
            cands.append((i, s, n, x, ok, dg, corr_ok))
    if not cands:
        return None
    pick = None
    if prev is not None:                                  # #3 lock: keep yesterday's anchor while it still reads
        pick = next((c for c in cands if pts[c[0]][0] == prev[0] and c[1] == prev[1]), None)
    if pick is None:
        pick = cands[0]
    i, s, n, x, ok, dg, corr_ok = pick
    # #2: against the protected-swing trend and still ≤ 3 legs → a correction; with it (or no trend) → an impulse when valid
    mode = "corr" if (corr_ok and (trend == -s or not ok)) else "imp"
    return {"i": i, "s": s, "n": n, "x": x, "mode": mode, "dg": dg and mode == "imp", "anchor": pts[i][0]}


def run_v2(h: np.ndarray, l: np.ndarray, c: np.ndarray, k: float = E.K, from_bar: int = 0, T: dict | None = None, tf: str = "1d"):
    """Per-bar v2 records for bars ≥ from_bar (the state machine runs from bar 0), pivots, last state."""
    T = table_v2(k) if T is None else T
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c, k)
    rv = _rv_max(_rv(h, l, dirn, ep, E.atr14(h, l, c), k), npv, ei)   # ⌛: deepest reversal since the running extreme (share of K×ATR)
    RC = (resume_table().get(tf) or {}).get(str(int(k)))
    n_bars = len(c)
    recs = [None] * n_bars
    trend, prot, seen = 0, None, 0
    last_px = {1: None, -1: None}                         # the last confirmed high / low pivot price
    prev = None
    last = None
    for t in range(n_bars):
        j = int(npv[t])
        while seen < j:                                   # pivots confirmed on this bar → protected-swing update
            pi, ci, pr, kd = piv[seen]
            prv = last_px[kd]
            if prv is not None and seen >= 1:
                beyond = pr > prv if kd == 1 else pr < prv
                if beyond:                                 # HH (kd = 1) or LL (kd = -1)
                    trend = 1 if kd == 1 else -1
                    prot = piv[seen - 1][2]                # the swing before this extreme is protected
            last_px[kd] = pr
            seen += 1
        if trend == 1 and prot is not None and c[t] < prot:
            trend, prot = -1, last_px[1]                   # broke the protected low: down, the last high is now protected
        elif trend == -1 and prot is not None and c[t] > prot:
            trend, prot = 1, last_px[-1]
        d = int(dirn[t])
        if d == 0 or j == 0:
            prev = None
            continue
        lo = max(0, j - E.MAXLEG - 1)
        pts = [(p[0], p[2], p[3]) for p in piv[lo:j]] + [(int(ei[t]), float(ep[t]), d)]
        ch = choose(pts, prev, trend)
        if ch is None:
            prev = None
            continue
        prev = (ch["anchor"], ch["s"])
        if t < from_bar:
            continue
        s, n, x = ch["s"], ch["n"], ch["x"]
        tx_high = (n % 2 == 1)
        ref = s * pts[-3][1] if len(pts) >= 3 else None
        dec = 0
        if ref is not None:
            if tx_high and x[-1] > ref:
                dec = 1
            elif (not tx_high) and x[-1] < ref:
                dec = -1
        if ch["mode"] == "corr":
            fib, inv = _fib_corr(x, n, s)
            w = CORR[n]
        else:
            fib, inv = E.fib_levels(x, n, s)
            w = E.WAVE[n]
        st = {"s": s, "n": n, "anchor": ch["anchor"], "pts": pts[ch["i"]:], "tx_high": tx_high, "ref": None if ref is None else s * ref,
              "dec": dec, "fib": fib, "inv": inv}
        Tm = {"cells": T.get(f"cells_{ch['mode']}"), "cells_1w": T.get(f"cells_1w_{ch['mode']}")} if T else {}
        rec = E.describe(st, Tm, tf)                       # the same next-swing logic; the table cell of this mode × direction × leg
        rec["w"] = w
        rec["m"] = ch["mode"]
        rec["n"] = n
        if ch["dg"]:
            rec["dg"] = 1
        rec["k"] = k
        if np.isfinite(rv[t]):
            rec["rv"] = round(float(rv[t]), 2)
            cell = RC[min(int(rv[t] * RV_BINS), RV_BINS - 1)] if RC else None
            pr = cell[1] / cell[0] if cell and cell[0] >= 200 else None
            if pr is not None:
                rec["pr"] = round(100 * pr)             # P(the running leg still makes a new extreme), 2004-21 at this reversal share
            if (pr < 0.5) if pr is not None else (rv[t] >= 0.6):
                rec["hg"] = 1                           # ⌛ more likely over than not — the zigzag has not confirmed it yet
        recs[t] = rec
        if t == n_bars - 1:
            last = {**st, "mode": ch["mode"], "dg": ch["dg"]}
    # ↺ABC as in v1: the bar before was an impulse wave 4 (not a diagonal) and bar t entered wave 1's zone
    for t in range(max(from_bar, 1), n_bars):
        p = recs[t - 1]
        q = recs[t]
        if q and q.get("dg") and q.get("w") == "4" and q.get("d") == (p or {}).get("d"):
            continue                                       # wave 4 entered wave 1's zone but the shape is a contracting diagonal
        if p and p.get("m") == "imp" and p["w"] == "4" and not p.get("dg") and p["inv"] is not None and \
                ((p["d"] == "↑" and l[t] <= p["inv"]) or (p["d"] == "↓" and h[t] >= p["inv"])):
            recs[t] = {**(recs[t] or {}), "abc": p["d"]}
    return recs, piv, last


def run_auto(h, l, c, from_bar: int = 0, tf: str = "1d"):
    """#5: per bar the largest K (2 / 3 / 5 × ATR) whose count is past its second leg AND whose running leg is not ⌛ (more likely
    already over — user 2026-12-12 "daamate ⌛ da autoc shecvale", AAPL 2026-03-12: 5× still said ↑3 at 98 % of its reversal while
    3× had confirmed ↓3); if every such degree is ⌛, the largest one; else the K = 2 record."""
    per = {k: run_v2(h, l, c, k=k, from_bar=from_bar, tf=tf)[0] for k in KS_AUTO}
    out = [None] * len(c)
    order = sorted(KS_AUTO, reverse=True)
    for t in range(from_bar, len(c)):
        best = next((per[k][t] for k in order if per[k][t] and per[k][t].get("n", 0) >= 3 and not per[k][t].get("hg")), None) \
            or next((per[k][t] for k in order if per[k][t] and per[k][t].get("n", 0) >= 3), None)
        out[t] = best or per[2.0][t]
    return out


# ── v2 tables: P(the leg ends beyond its reference) per (mode, direction, leg), + the distance-matched check ─────────────────
TABLE_V2 = E.os.path.join(E.ROOT, "data", "elliott_table_v2_k{}.json")


_TCACHE: dict = {}
RESUME = E.os.path.join(E.ROOT, "data", "elliott_resume.json")
RV_BINS = 10


def _rv(h, l, dirn, ep, a, k):
    """Per bar: the reversal of the running zigzag leg as a share of its confirmation threshold K×ATR (0 … <1; NaN undecided)."""
    rv = np.full(len(h), np.nan)
    thr = k * a
    up, dn = (dirn == 1) & (thr > 0), (dirn == -1) & (thr > 0)
    rv[up] = (ep[up] - l[up]) / thr[up]
    rv[dn] = (h[dn] - ep[dn]) / thr[dn]
    return np.clip(rv, 0, 0.999)


def _rv_max(rv, npv, ei):
    """Sticky ⌛ (2026-12-12): the deepest reversal reached since the running leg's last extreme — a bounce back toward the extreme
    does not erase it; a new extreme or a confirmed pivot starts a new segment. Causal (running max inside the segment)."""
    out = rv.copy()
    for t in range(1, len(rv)):
        if npv[t] == npv[t - 1] and ei[t] == ei[t - 1] and np.isfinite(out[t - 1]) and np.isfinite(out[t]):
            out[t] = max(out[t], out[t - 1])
    return out


def resume_table() -> dict:
    try:
        mt = E.os.path.getmtime(RESUME)
        hit = _TCACHE.get(RESUME)
        if hit and hit[0] == mt:
            return hit[1]
        import json
        with open(RESUME) as f:
            R = json.load(f)
        _TCACHE[RESUME] = (mt, R)
        return R
    except Exception:
        return {}


def _scan_resume(args):
    """[bin] → (bars, bars whose running leg still made a new extreme later) over the kept bars of one series."""
    h, l, c, keep, k = args
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c, k)
    rv = _rv_max(_rv(h, l, dirn, ep, E.atr14(h, l, c), k), npv, ei)
    n = len(c)
    ends = np.r_[np.flatnonzero(npv[1:] != npv[:-1]), n - 1]
    gl = np.repeat(ends, np.diff(np.r_[-1, ends]))           # each bar → the last bar of its leg (same confirmed-pivot count)
    ok = keep & (dirn != 0) & (gl != n - 1) & np.isfinite(rv)  # leg still open at the series end → unknown, dropped
    res = ei[gl] != ei
    b = np.minimum((np.nan_to_num(rv) * RV_BINS).astype(int), RV_BINS - 1)
    out = np.zeros((RV_BINS, 2))
    np.add.at(out[:, 0], b[ok], 1)
    np.add.at(out[:, 1], b[ok], res[ok])
    return out


def _lake_series():
    """Lake 1D + weekly arrays, liquid 2004-21 keep masks, series bounds (the same universe as build_v2)."""
    import pandas as pd, pyarrow.parquet as pq
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "high", "low", "close", "volume"],
                      read_dictionary=["ticker"]).to_pandas()
    T["d"] = pd.to_datetime(T.d)
    tk = T.ticker.cat.codes.to_numpy()
    h = T.high.to_numpy(float); l = T.low.to_numpy(float); c = T.close.to_numpy(float); v = T.volume.to_numpy(float)
    yr = T.d.dt.year.to_numpy()
    st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(T)]
    keep = (yr >= 2004) & (yr <= 2021) & (c >= 3) & (c * v >= 1e6)
    day = T.d.values.astype("datetime64[D]").astype("int64")
    wk = (day + 3) // 7
    brk = np.r_[True, (tk[1:] != tk[:-1]) | (wk[1:] != wk[:-1])]
    ws = np.flatnonzero(brk); we = np.r_[ws[1:], len(T)] - 1
    W = (np.maximum.reduceat(h, ws), np.minimum.reduceat(l, ws), c[we])
    Wdv = np.add.reduceat(c * v, ws); Wtk = tk[ws]; Wyr = yr[we]
    Wkeep = (Wyr >= 2004) & (Wyr <= 2021) & (W[2] >= 3) & (Wdv >= 5e6)
    W_st = np.r_[0, np.flatnonzero(Wtk[1:] != Wtk[:-1]) + 1]; W_en = np.r_[W_st[1:], len(Wtk)]
    return {"1d": (h, l, c, keep, st, en, 60), "1w": (*W, Wkeep, W_st, W_en, 30)}


def build_resume(workers: int = 5) -> None:
    """data/elliott_resume.json: per tf × K, per 10 % bin of the running leg's reversal (share of K×ATR), how often the leg still
    made a new extreme before it was confirmed (2004-21 liquid lake). ⌛ = that share < 50 %."""
    import json, time, multiprocessing as mp
    t0 = time.time()
    S = _lake_series()
    out = {"built": time.strftime("%Y-%m-%d %H:%M"), "bins": RV_BINS, "note": "[bars, resumed] per bin; 2004-21"}
    for tf, (h, l, c, keep, st, en, ml) in S.items():
        out[tf] = {}
        for k in KS_AUTO:
            jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e], k) for s, e in zip(st, en) if keep[s:e].any() and e - s >= ml]
            with mp.get_context("fork").Pool(workers) as pool:
                tot = sum(pool.map(_scan_resume, jobs, chunksize=50))
            out[tf][str(int(k))] = [[int(a_), int(b_)] for a_, b_ in tot]
            print(tf, f"k{k:g}", " ".join(f"{10 * i}-{10 * i + 10}%:{b_ / max(a_, 1):.0%}" for i, (a_, b_) in enumerate(tot)), f"({time.time() - t0:.0f}s)", flush=True)
    with open(RESUME + ".tmp", "w") as f:
        json.dump(out, f)
    E.os.replace(RESUME + ".tmp", RESUME)


def table_v2(k: float) -> dict:
    p = TABLE_V2.format(int(k))
    try:
        mt = E.os.path.getmtime(p)
        hit = _TCACHE.get(p)
        if hit and hit[0] == mt:
            return hit[1]
        import json
        with open(p) as f:
            T = json.load(f)
        _TCACHE[p] = (mt, T)
        return T
    except Exception:
        return {}


def _scan_v2(args):
    h, l, c, keep, era, k = args
    recs, piv, _ = run_v2(h, l, c, k=k, T={})
    _, dirn, ei, ep, npv = E.zigzag(h, l, c, k)
    a = E.atr14(h, l, c)
    out = {}
    for t in np.flatnonzero(keep):
        r = recs[t]
        if not r or "w" not in r or r.get("ok"):
            continue
        j = int(npv[t])
        if j >= len(piv) or j < 2:
            continue
        s = 1 if r["d"] == "↑" else -1
        ref = piv[j - 2][2]
        higher = s * piv[j][2] > s * ref
        dist = min(abs(ref - float(ep[t])) / a[t], 9.99)
        db = int(np.digitize(dist, [0.5, 1, 2, 3, 5]))
        key = (r["m"], s, r["n"], int(era[t]), db, bool(higher))
        out[key] = out.get(key, 0) + 1
    return out


def _cells_v2(h, l, c, keep, era, starts, ends, workers, k, min_len=60):
    import multiprocessing as mp
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e], era[s:e], k) for s, e in zip(starts, ends) if keep[s:e].any() and e - s >= min_len]
    with mp.get_context("fork").Pool(workers) as pool:
        res = pool.map(_scan_v2, jobs, chunksize=50)
    tot: dict = {}
    for r in res:
        for k_, v in r.items():
            tot[k_] = tot.get(k_, 0) + v
    names = {0: "2004-12", 1: "2013-21", 2: "2022-26"}
    cells = {"imp": {}, "corr": {}}
    # distance-matched base over ALL legs of the same direction-of-leg (tx high vs low) in 2004-21
    base = {}
    for (m_, s_, n_, e_, db, hi), v in tot.items():
        if e_ < 2:
            kk = (n_ % 2, db)
            a_, b_ = base.get(kk, (0, 0))
            base[kk] = (a_ + (v if hi else 0), b_ + v)
    for m_ in ("imp", "corr"):
        for s_ in (1, -1):
            for n_ in range(1, E.MAXLEG + 1):
                rows = [(e_, db, hi, v) for (mm, ss, nn, e_, db, hi), v in tot.items() if mm == m_ and ss == s_ and nn == n_]
                if not rows:
                    continue
                fit = [(db, hi, v) for e_, db, hi, v in rows if e_ < 2]
                nn_ = sum(v for _, _, v in fit)
                if not nn_:
                    continue
                ph = sum(v for _, hi, v in fit if hi) / nn_
                exp = sum(v * base[(n_ % 2, db)][0] / base[(n_ % 2, db)][1] for db, hi, v in fit) / nn_
                eras = {}
                for e_ in (0, 1, 2):
                    rr = [(hi, v) for ee, db, hi, v in rows if ee == e_]
                    if rr:
                        eras[names[e_]] = {"p_higher": round(sum(v for hi, v in rr if hi) / sum(v for _, v in rr), 4), "n": sum(v for _, v in rr)}
                cells[m_][f"{s_}:{n_}"] = {"p_higher": round(ph, 4), "n": nn_, "dist_matched": round(exp, 4), "delta_pp": round(100 * (ph - exp), 2),
                                           "eras": eras}
    return cells, sum(v for (m_, s_, n_, e_, db, hi), v in tot.items() if e_ < 2)


def build_v2(workers: int = 5, k: float = 2.0) -> None:
    import json, time
    import pandas as pd, pyarrow.parquet as pq
    t0 = time.time()
    T = pq.read_table("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["ticker", "d", "high", "low", "close", "volume"],
                      read_dictionary=["ticker"]).to_pandas()
    T["d"] = pd.to_datetime(T.d)
    tk = T.ticker.cat.codes.to_numpy()
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(T)]
    h = T.high.to_numpy(float); l = T.low.to_numpy(float); c = T.close.to_numpy(float)
    keep = ((T.d >= "2004-01-02") & (c >= 3) & (c * T.volume.to_numpy(float) >= 1e6)).to_numpy()
    yr = T.d.dt.year.to_numpy()
    era = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2)).astype(np.int8)
    cells, fit = _cells_v2(h, l, c, keep, era, starts, ends, workers, k)
    day = T.d.values.astype("datetime64[D]").astype("int64")
    wk = (day + 3) // 7
    brk = np.r_[True, (tk[1:] != tk[:-1]) | (wk[1:] != wk[:-1])]
    ws = np.flatnonzero(brk); we = np.r_[ws[1:], len(T)] - 1
    Wh = np.maximum.reduceat(h, ws); Wl = np.minimum.reduceat(l, ws); Wc = c[we]
    Wdv = np.add.reduceat(c * T.volume.to_numpy(float), ws)
    Wtk = tk[ws]; Wyr = yr[we]
    Wkeep = (Wyr >= 2004) & (Wc >= 3) & (Wdv >= 5e6)
    Wera = np.where(Wyr <= 2012, 0, np.where(Wyr <= 2021, 1, 2)).astype(np.int8)
    W_st = np.r_[0, np.flatnonzero(Wtk[1:] != Wtk[:-1]) + 1]; W_en = np.r_[W_st[1:], len(Wtk)]
    cells_w, fit_w = _cells_v2(Wh, Wl, Wc, Wkeep, Wera, W_st, W_en, workers, k, min_len=30)
    out = {"built": time.strftime("%Y-%m-%d %H:%M"), "engine": "v2", "k_atr": k, "bars": int(fit), "bars_1w": int(fit_w),
           "cells_imp": cells["imp"], "cells_corr": cells["corr"], "cells_1w_imp": cells_w["imp"], "cells_1w_corr": cells_w["corr"]}
    path = TABLE_V2.format(int(k))
    with open(path + ".tmp", "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
    E.os.replace(path + ".tmp", path)
    mx = max(abs(v["delta_pp"]) for m_ in ("imp", "corr") for v in cells[m_].values() if v["n"] >= 20000)
    print(f"v2 k{k:g}: {fit:,} bars (1W {fit_w:,}), max |Δ vs distance| over cells with n ≥ 20 k = {mx:.1f} pp ({time.time() - t0:.0f}s)", flush=True)
    for m_ in ("imp", "corr"):
        print("  ", m_, {kk: (v["p_higher"], v["delta_pp"], v["n"]) for kk, v in cells[m_].items()}, flush=True)


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "resume":
        build_resume(int(sys.argv[2]) if len(sys.argv) > 2 else 5)
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        for kk in (2.0, 3.0, 5.0):
            build_v2(int(sys.argv[2]) if len(sys.argv) > 2 else 5, k=kk)
