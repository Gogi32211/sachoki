"""Protocol v2 statistics add-ons (user 2026-11-07 "1 da 2 gaakete"):

1. fmb()  — Fama-MacBeth: every day one cross-sectional OLS  y = a + b·signal + Σ c·controls (dummies), then the time series of
            the daily b: mean, Newey-West t (Bartlett, lag = the outcome horizon, 60 by default — the 60-bar outcomes overlap),
            by window and by year. Answers "what does the signal add with ALL the controls at once", not one control at a time.
2. power() — minimal detectable effect and the chance a sealed bar is met, from the long-run (Newey-West) variance of a daily
            contrast series: SE(T days) = sqrt(LRV / T). Use it BEFORE sealing (especially forward reads): a NULL is only
            informative when the design could have seen the effect.

Inputs are plain numpy arrays (row-aligned), so any study (lake or Book21) can call them."""
import numpy as np
from math import erf, sqrt


def _ncdf(x):
    return 0.5 * (1 + erf(x / sqrt(2)))


def _nppf(p):
    lo, hi = -10.0, 10.0
    for _ in range(80):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if _ncdf(mid) < p else (lo, mid)
    return (lo + hi) / 2


def nw_se(x, lag=60):
    """Newey-West standard error of the mean of a (daily) series, Bartlett kernel."""
    x = np.asarray(x, float); x = x[np.isfinite(x)]; T = len(x)
    if T < 3:
        return float("nan"), T
    e = x - x.mean(); lrv = (e @ e) / T
    for k in range(1, min(lag, T - 1) + 1):
        lrv += 2 * (1 - k / (lag + 1)) * (e[k:] @ e[:-k]) / T
    return float(sqrt(max(lrv, 1e-12) / T)), T


def dummies(codes, drop_first=True):
    """int codes (−1 = missing → all zeros) → 0/1 columns."""
    codes = np.asarray(codes); vals = sorted(v for v in np.unique(codes) if v >= 0)
    if drop_first:
        vals = vals[1:]
    return np.stack([(codes == v).astype(np.float32) for v in vals], 1) if vals else np.zeros((len(codes), 0), np.float32)


def fmb(y, day, signal, controls, mask, min_rows=50, lag=60, day_labels=None, windows=None):
    """y, day (int), signal (0/1 or float), controls (n × k matrix), mask (bool) → dict with the daily b on `signal`.
    windows = {"MINE": (lo_day, hi_day), ...} in day-index units (inclusive)."""
    m = mask & np.isfinite(y) & np.isfinite(signal)
    idx = np.flatnonzero(m); o = np.argsort(day[idx], kind="stable"); idx = idx[o]
    d = day[idx]; cut = np.flatnonzero(np.r_[True, d[1:] != d[:-1], True])
    B, D = [], []
    for a, b in zip(cut[:-1], cut[1:]):
        if b - a < min_rows:
            continue
        r = idx[a:b]; s = signal[r].astype(float)
        if s.std() == 0:
            continue
        X = np.column_stack([np.ones(len(r)), s, controls[r]]); keep = X.std(0) > 0; keep[0] = keep[1] = True
        coef, *_ = np.linalg.lstsq(X[:, keep], y[r], rcond=None)
        B.append(coef[1]); D.append(int(d[a]))
    B = np.array(B); D = np.array(D)
    out = {"days": int(len(B))}
    se, T = nw_se(B, lag); out["all"] = {"b": round(float(B.mean()), 3), "nw_t": round(float(B.mean() / se), 2), "days": T}
    for w, (lo, hi) in (windows or {}).items():
        sel = (D >= lo) & (D <= hi)
        if sel.sum() > 10:
            se, T = nw_se(B[sel], lag); out[w] = {"b": round(float(B[sel].mean()), 3), "nw_t": round(float(B[sel].mean() / se), 2), "days": T}
    if day_labels is not None:
        yr = np.array([int(str(day_labels[x])[:4]) for x in D])
        out["by_year"] = {int(y_): round(float(B[yr == y_].mean()), 3) for y_ in np.unique(yr)}
        out["years_pos"] = f"{sum(v > 0 for v in out['by_year'].values())}/{len(out['by_year'])}"
    return out, B, D


def power(daily, days_fwd, alpha=0.05, pw=0.80, lag=60, bar_mean=None, true_effects=(), halves=True):
    """daily = historical daily contrast series (one value per day). Returns the minimal detectable effect for days_fwd days and,
    for each assumed true effect, the approximate chance that a forward read meets: mean >= bar_mean AND one-sided lower bound > 0
    (AND both halves > 0 when halves)."""
    se_hist, T = nw_se(daily, lag)
    lrv = se_hist ** 2 * T
    se = sqrt(lrv / days_fwd); za, zb = _nppf(1 - alpha), _nppf(pw)
    out = {"hist_days": T, "hist_mean": round(float(np.nanmean(daily)), 3), "se_fwd": round(se, 3), "days_fwd": days_fwd,
           "MDE": round((za + zb) * se, 3)}
    rows = []
    for d in true_effects:
        need = max(bar_mean if bar_mean is not None else -1e9, za * se)
        p = 1 - _ncdf((need - d) / se)
        if halves:
            sh = se * sqrt(2); p *= _ncdf(d / sh) ** 2 / max(_ncdf(d / sh), 1e-9)   # second half given the first (rough)
        rows.append({"true_effect": d, "P_meet_bar": round(float(p), 3)})
    out["scenarios"] = rows
    for T2 in (250, 500, 750, 1000):
        out.setdefault("MDE_by_days", {})[T2] = round((za + zb) * sqrt(lrv / T2), 3)
    return out
