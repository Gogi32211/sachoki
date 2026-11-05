"""N3.4 + N5.1 + N5.3 — belief cards for every signal, month by month, point in time (docs/analytics_brain_architecture.html).

Signals: every sparse atom (Superchart mark / Edge fire) with ≥ 1,000 eligible events and ≥ 200 fire days.
Unit: day-mean Book60 A (each fire day once) — and the same on A_idio (N1.3, factor-free).
Point in time: a snapshot at month-end S sees a fire day d only when d + 61 bars ≤ S (every Book60 trade of that day is settled).

Per signal and snapshot:
  monthly y_m  = mean of the month's day-means;  R_m = s² / days_m   (s² = variance of the signal's day-means up to S)
  state        μ_m = μ_{m−1} + η,  η ~ N(0, q)          (local level, numba Kalman filter — FILTERED, never smoothed)
  prior        μ_0 ~ N(family mean, max(τ²_family, 0.05))  (empirical Bayes across the signals of the same family, as of S)
  q            maximum likelihood on a grid {0} ∪ geom(1e-4 … 2), re-estimated at each January snapshot (expanding window)
  class        variable ⇔ LR(q̂ vs 0) > 2.71 (one-sided boundary test, ≈ 5 %) · else static
  m, v         filtered level and its variance after the last settled month
  p_level      P(true level > 0) = Φ(m / √v)
  p_next6      P(day-mean of the NEXT 6 months > 0) = Φ(m / √(v + 6q + s²/E[days in 6 months]))   ← the calibratable one
  p_win        (wins + 25) / (events + 50)  (share of trades with A > 0 = beat the same-day cell, shrunk to ½)
  p_win_abs    the same with R > 0 (the trade itself closed in profit, market included) — "win $" in the UI
  avg_win / avg_loss / payoff / pf   absolute Book60 R (%) of the settled trades: mean of R > 0, mean of R ≤ 0, avg_win / |avg_loss|,
               Σ R⁺ / |Σ R⁻| (profit factor) — the expectancy pieces next to the win share
N5.3 calibration: pairs (p_next6 at S, realised day-mean of fire days in (S, S+6 months] > 0, read when settled) for every snapshot;
reliability in 10 bins, ECE; an isotonic map fitted on snapshots ≤ 2016-12 is applied to every snapshot (p_next6_cal) and its ECE is
reported out of sample (snapshots ≥ 2017-01). Output: lake/beliefs.parquet, lake/calibration.json."""
import os, sys, json, time
import numpy as np, pandas as pd
from numba import njit
from scipy.stats import norm
from . import paths

A = os.path.join(paths.LAKE, "atoms"); OUT = os.path.join(A, "out")
MIN_EVENTS, MIN_DAYS, SETTLE = 1000, 200, 61
QGRID = np.r_[0.0, np.geomspace(1e-4, 2.0, 20)]


@njit(cache=True)
def _kf(y, R, q, m0, P0):
    """local-level Kalman filter over months (y NaN = no data); returns (loglik, m_last, P_last)."""
    m = m0; P = P0; ll = 0.0
    for t in range(len(y)):
        P = P + q
        if y[t] == y[t]:
            S = P + R[t]; v = y[t] - m
            ll += -0.5 * (np.log(2 * np.pi * S) + v * v / S)
            K = P / S; m = m + K * v; P = (1 - K) * P
    return ll, m, P


LAMBDA = np.array([1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0])


@njit(cache=True)
def _best_q(y, R, m0, P0, grid, lam):
    """joint ML of the drift variance q and the measurement-noise scale λ (R → λ·R).
    λ exists because the day-means of one month are NOT independent: their 60-bar outcomes overlap and share one market path,
    so s²/days understates a month's noise (2026-11-05: without λ, q ran to the grid edge and the level chased the last months).
    LR compares the best q > 0 with q = 0 at the same best λ."""
    best = -1e18; bq = 0.0; bl = 1.0
    for j in range(len(lam)):
        for i in range(len(grid)):
            ll, _, _ = _kf(y, R * lam[j], grid[i], m0, P0)
            if ll > best:
                best = ll; bq = grid[i]; bl = lam[j]
    ll0, _, _ = _kf(y, R * bl, 0.0, m0, P0)
    return bq, 2 * (best - ll0), bl


def _signal_days(st, log):
    """per signal: fire days (int), day-mean A, day-mean A_idio, events, wins — eligible rows only."""
    elig = np.asarray(st.elig); A60 = st.Akind["book60"]
    AI = np.load(os.path.join(OUT, "AI_book60.npy"), mmap_mode="r")
    Rr = pd.read_parquet(paths.OUTCOMES, columns=["R_book60"]).R_book60.to_numpy(np.float32)
    sig = {}
    for nm, j in st.idx.items():
        if st.nrows[j] < MIN_EVENTS:
            continue
        r = st.atom_rows(nm); r = r[elig[r]]
        a = np.asarray(A60[r], np.float64); ok = np.isfinite(a); r, a = r[ok], a[ok]
        if len(r) < MIN_EVENTS:
            continue
        d = np.asarray(st.day[r]); u, inv = np.unique(d, return_inverse=True)
        if len(u) < MIN_DAYS:
            continue
        n = np.bincount(inv); s = np.bincount(inv, a); w = np.bincount(inv, (a > 0).astype(float))
        rr = np.nan_to_num(Rr[r].astype(np.float64)); pos = rr > 0
        wa = np.bincount(inv, pos.astype(float), len(u))
        ps = np.bincount(inv, np.where(pos, rr, 0.0), len(u)); ns = np.bincount(inv, np.where(pos, 0.0, rr), len(u))
        ai = np.asarray(AI[r], np.float64); oi = np.isfinite(ai)
        si = np.bincount(inv[oi], ai[oi], len(u)); ni = np.bincount(inv[oi], minlength=len(u))
        sig[nm] = (u, s / n, np.where(ni > 0, si / np.maximum(ni, 1), np.nan), n, w, wa, ps, ns)
    log("N5.1 signals", len(sig))
    return sig


def build(log=print):
    t0 = time.time()
    from .engine import Store
    st = Store.get()
    days = st.days; month = np.array([int(d[:4]) * 12 + int(d[5:7]) - 1 for d in days]); m0_ = month[0]
    sig = _signal_days(st, log)
    fam = {nm: st.meta["family"][st.idx[nm]] for nm in sig}
    # snapshots: last trading day of each month from 2008-01 + the last day
    me = np.r_[np.flatnonzero(np.diff(month)) , len(days) - 1]
    snaps = [int(i) for i in me if days[i] >= "2008-01-31"]
    if snaps[-1] != len(days) - 1:
        snaps.append(len(days) - 1)
    qcache = {}; rows = []
    for si, S in enumerate(snaps):
        cut = S - SETTLE; M = month[S] - m0_ + 1
        # per-signal settled series for this snapshot
        series = {}
        for nm, (u, dm, dmi, n, w, wa, ps, ns) in sig.items():
            k = np.searchsorted(u, cut, side="right")
            if k < 30:
                continue
            mo = month[u[:k]] - m0_
            cnt = np.bincount(mo, minlength=M); sm = np.bincount(mo, dm[:k], M); s2 = float(np.var(dm[:k], ddof=1))
            y = np.where(cnt > 0, sm / np.maximum(cnt, 1), np.nan); R = s2 / np.maximum(cnt, 1)
            fi = dmi[:k]; fo = np.isfinite(fi)
            smi = np.bincount(mo[fo], fi[fo], M); ci = np.bincount(mo[fo], minlength=M)
            yi = np.where(ci > 0, smi / np.maximum(ci, 1), np.nan); s2i = float(np.nanvar(fi, ddof=1)) if fo.sum() > 2 else s2
            series[nm] = (y, R, yi, s2i / np.maximum(ci, 1), s2, k, int(n[:k].sum()), float(w[:k].sum()), float(np.mean(dm[:k])), float(np.nanmean(fi)), float(wa[:k].sum()),
                          float(ps[:k].sum()), float(ns[:k].sum()))
        # family priors (empirical Bayes over the signals' long-run means as of S)
        fp = {}
        for f in set(fam[nm] for nm in series):
            lv = np.array([series[nm][8] for nm in series if fam[nm] == f])
            fp[f] = (float(lv.mean()), max(float(lv.var()) if len(lv) > 2 else 0.25, 0.05))
        jan = days[S][5:7] == "01" or si == 0
        for nm, (y, R, yi, Ri, s2, k, nev, wins, lr, lri, wabs, psum, nsum) in series.items():
            mu0, P0 = fp[fam[nm]]
            if jan or nm not in qcache:
                qcache[nm] = _best_q(y, R, mu0, P0, QGRID, LAMBDA)
            q, LR, lam = qcache[nm]
            R = R * lam; Ri = Ri * lam; s2 = s2 * lam
            _, m, P = _kf(y, R, q, mu0, P0)
            _, mi, Pi = _kf(yi, Ri, q, 0.0, P0)
            dpm = k / max(1, (u_len := (month[sig[nm][0][k - 1]] - month[sig[nm][0][0]] + 1)))     # fire days per month
            pv = P + 6 * q + s2 / max(dpm * 6, 1)
            rows.append((days[S], nm, fam[nm], float(m), float(P), float(pv), float(norm.cdf(m / np.sqrt(P))), float(norm.cdf(m / np.sqrt(pv))),
                         float(mi), float(norm.cdf(mi / np.sqrt(Pi))), float(q), float(LR), "variable" if LR > 2.71 else "static",
                         int(k), nev, float((wins + 25) / (nev + 50)), lr, lri, float((wabs + 25) / (nev + 50)),
                         psum / wabs if wabs else np.nan, nsum / (nev - wabs) if nev > wabs else np.nan,
                         (psum / wabs) / abs(nsum / (nev - wabs)) if wabs and nev > wabs and nsum else np.nan,
                         psum / abs(nsum) if nsum else np.nan))
        if si % 24 == 0:
            log("N5.1 snapshot", days[S], len(series), f"[{time.time()-t0:.0f}s]")
    Bf = pd.DataFrame(rows, columns=["as_of", "signal", "family", "m", "v", "pv", "p_level", "p_next6", "m_idio", "p_level_idio", "q",
                                     "lr", "cls", "days", "events", "p_win", "longrun", "longrun_idio", "p_win_abs", "avg_win", "avg_loss", "payoff", "pf"])
    # realised next-6-months day-mean (fire days in (S, S+6 months], read when settled) for calibration
    snap_day = {days[S]: S for S in snaps}
    real = []
    for nm, (u, dm, dmi, n, w, *_r) in sig.items():
        for S in snaps:
            lo = S; hi = min(len(days) - 1, S + 126)
            if hi + SETTLE > len(days) - 1:
                continue
            a, b = np.searchsorted(u, lo, side="right"), np.searchsorted(u, hi, side="right")
            if b - a >= 5:
                real.append((days[S], nm, float(dm[a:b].mean())))
    Rz = pd.DataFrame(real, columns=["as_of", "signal", "next6"])
    Bf = Bf.merge(Rz, on=["as_of", "signal"], how="left")
    cal = calibrate(Bf, log)
    Bf["p_next6_c"] = norm.cdf(Bf.m / np.sqrt(Bf.pv + cal["common_var"]))
    Bf["p_next6_cal"] = np.interp(Bf.p_next6_c, cal["map_x"], cal["map_y"])
    Bf.to_parquet(os.path.join(paths.LAKE, "beliefs.parquet"), index=False)
    json.dump(cal, open(os.path.join(paths.LAKE, "calibration.json"), "w"), indent=1)
    log("N5.1 beliefs", len(Bf), "rows", Bf.as_of.nunique(), "snapshots", Bf.signal.nunique(), "signals", f"[{time.time()-t0:.0f}s]")


def _ece(p, y, bins=10):
    e = np.clip((p * bins).astype(int), 0, bins - 1); out = 0.0; tab = []
    for b in range(bins):
        m = e == b
        if m.any():
            out += m.mean() * abs(p[m].mean() - y[m].mean()); tab.append((b, int(m.sum()), round(float(p[m].mean()), 3), round(float(y[m].mean()), 3)))
    return round(out, 4), tab


def calibrate(Bf, log):
    """Two steps, both fitted on snapshots ≤ 2016-12 and judged on ≥ 2017-01:
    (1) COMMON TIME SHOCK — in a given 6-month window nearly every signal does well or badly together (per-snapshot base rate
        0.26-0.78 in 2017-26), so a per-signal predictive variance is too narrow: add one common variance c to it,
        p = Φ(m / √(pv + c)), c by minimum log-loss on the training snapshots;
    (2) isotonic map of that p → realised P(next6 > 0)."""
    from sklearn.isotonic import IsotonicRegression
    d = Bf.dropna(subset=["next6"]); y = (d.next6 > 0).astype(float).to_numpy()
    tr = d.as_of.to_numpy() <= "2016-12-31"; te = ~tr
    m, pv = d.m.to_numpy(), d.pv.to_numpy()
    best = (np.inf, 0.0)
    for c in np.r_[0, np.geomspace(0.01, 50, 60)]:
        pp = np.clip(norm.cdf(m[tr] / np.sqrt(pv[tr] + c)), 1e-6, 1 - 1e-6)
        ll = -np.mean(y[tr] * np.log(pp) + (1 - y[tr]) * np.log(1 - pp))
        if ll < best[0]:
            best = (ll, float(c))
    cvar = best[1]
    p = norm.cdf(m / np.sqrt(pv + cvar))
    p_raw = d.p_next6.to_numpy()
    # isotonic only if it helps on a VALIDATION split inside the training years (fit ≤ 2012, check 2013-16) — chosen a priori,
    # never on the test years (2026-11-05: fitted on all ≤ 2016 it memorised that era's base rates, test ECE 0.044 → 0.065)
    dd_ = d.as_of.to_numpy(); fit = dd_ <= "2012-12-31"; val = tr & ~fit
    iso_v = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0).fit(p[fit], y[fit])
    use_iso = _ece(iso_v.predict(p[val]), y[val])[0] < _ece(p[val], y[val])[0]
    xs = np.linspace(0, 1, 101)
    ys = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0).fit(p[tr], y[tr]).predict(xs) if use_iso else xs.copy()
    raw_te, tab_raw = _ece(p_raw[te], y[te]); cshock_te, _ = _ece(p[te], y[te]); cal_te, tab_cal = _ece(np.interp(p[te], xs, ys), y[te])
    raw_tr, _ = _ece(p_raw[tr], y[tr])
    out = {"pairs_train": int(tr.sum()), "pairs_test": int(te.sum()), "ece_raw_train": raw_tr, "ece_raw_test": raw_te,
           "common_var": cvar, "ece_common_test": cshock_te, "isotonic_used": bool(use_iso), "ece_cal_test": cal_te,
           "reliability_raw_test": tab_raw, "reliability_cal_test": tab_cal,
           "map_x": xs.tolist(), "map_y": [float(v) for v in ys], "base_rate_test": round(float(y[te].mean()), 3)}
    log("N5.3 calibration", {k: v for k, v in out.items() if k.startswith(("ece", "pairs", "base"))})
    return out


if __name__ == "__main__":
    build(); sys.exit(0)
