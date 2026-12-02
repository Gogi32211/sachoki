"""QUIET_BOTTOM_V1 events (no outcomes). Imported by test.py and run alone for the pre-seal count check.
Universe: eligible lake rows with close >= $3. Deep fall at t: close <= 0.70 × max(close t−60..t) AND place in the 60-bar close range <= 10 %.
Quiet day: rvol = volume / mean(volume of the previous 20 days) <= 0.9. NYSE half-days (day after Thanksgiving, Dec 24, Jul 3) are
NEUTRAL: skipped — they neither count toward the streak nor break it. Tight: max − min of the streak's closes <= 1 × atr_14[t].
H1 event = the day a quiet, tight streak first reaches 4 days (one per episode), deep fall at t.
H2 event = the first 'thrust' day within 10 days after a H1 base: any T code, rvol >= 1.2, close > max close of the base; deep fall at t−1.
H2 control = the same thrust (T code, rvol >= 1.2, close > max of the previous 4 closes, deep fall at t−1) with no quiet streak >= 2 in t−10..t−1."""
import os, sys, numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")


def half_days(dates):
    d = pd.to_datetime(pd.Index(dates)); out = np.zeros(len(d), bool)
    thx = (d.month == 11) & (d.weekday == 4) & (d.day >= 23) & (d.day <= 29)          # Friday after the 4th Thursday
    out |= thx | ((d.month == 12) & (d.day == 24)) | ((d.month == 7) & (d.day == 3))
    return out


@njit(cache=False)
def streaks(quiet, half, c, tid, atr, N_MAX):
    """for each row: length of the current quiet streak (half-days skipped) and the min/max close over it (capped at N_MAX days)."""
    n = len(c); L = np.zeros(n, np.int16); lo = np.full(n, np.nan); hi = np.full(n, np.nan)
    for i in range(n):
        if half[i] or not quiet[i]:
            continue
        k = 0; j = i; mn = 1e18; mx = -1e18
        while j >= 0 and tid[j] == tid[i] and k < N_MAX:
            if half[j]:
                j -= 1; continue
            if not quiet[j]:
                break
            k += 1; mn = min(mn, c[j]); mx = max(mx, c[j]); j -= 1
        L[i] = k; lo[i] = mn; hi[i] = mx
    return L, lo, hi


def build(st=None):
    from analytics import paths
    from analytics.engine import Store
    st = st or Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
    dstr = np.asarray([str(x)[:10] for x in st.days])
    elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
    B = pd.read_parquet(paths.BARS, columns=["sym", "open", "high", "low", "close", "volume", "atr_14"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); o, h, l, c, v, atr = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "atr_14")); del B
    idx = np.arange(N)
    cs = np.r_[0.0, np.cumsum(np.nan_to_num(v))]
    ok20 = idx >= 20; ok20[ok20] = tid[idx[ok20] - 20] == tid[idx[ok20]]
    m20 = np.full(N, np.nan); m20[ok20] = (cs[idx[ok20]] - cs[idx[ok20] - 20]) / 20
    rv = np.where((m20 > 0) & (v > 0), v / np.where(m20 > 0, m20, 1), np.nan)
    s = pd.Series(c); g = pd.Series(tid)
    mx60 = s.groupby(g).transform(lambda x: x.rolling(61, min_periods=61).max()).to_numpy()
    mn60 = s.groupby(g).transform(lambda x: x.rolling(61, min_periods=61).min()).to_numpy()
    pos60 = np.where(mx60 > mn60, (c - mn60) / np.where(mx60 > mn60, mx60 - mn60, 1), np.nan)
    U = elig & (c >= 3) & np.isfinite(rv) & (atr > 0)
    deep = U & (c <= 0.70 * mx60) & (pos60 <= 0.10)
    half = half_days(dstr[day])
    quiet = np.isfinite(rv) & (rv <= 0.9)
    L, lo, hi = streaks(quiet, half, c, tid, atr, 10)
    tight = (hi - lo) <= atr
    # code (T?) for the thrust
    from signal_engine import compute_signals
    r1 = idx[1:][tid[1:] == tid[:-1]]
    pair = np.empty(2 * len(r1), np.int64); pair[0::2] = r1 - 1; pair[1::2] = r1
    code = np.full(N, "", dtype=object); code[r1] = compute_signals(pd.DataFrame({"open": o[pair], "high": h[pair], "low": l[pair], "close": c[pair]})).sig_name.to_numpy()[1::2]
    isT = pd.Series(code).str.startswith("T").to_numpy()
    # H1: the day the tight quiet streak first reaches 4 (its previous non-half row had L == 3)
    prevL = np.zeros(N, np.int16); last = np.full(N, -1)
    # previous non-half row of the same chain
    pr = idx - 1; pr[0] = 0
    for _ in range(3):                                              # skip up to 3 consecutive half-days (never more)
        hh = (pr >= 0) & half[pr] & (tid[pr] == tid[idx]); pr = np.where(hh, pr - 1, pr)
    same = (pr >= 0) & (tid[np.maximum(pr, 0)] == tid)
    prevL = np.where(same, L[np.maximum(pr, 0)], 0)
    H1 = deep & ~half & (L == 4) & (prevL == 3) & tight
    # H2: first thrust within 10 rows after an H1 base, close above the base high; deep at t−1
    base_end = np.full(N, -1, np.int64); bi = np.flatnonzero(H1)
    thr = U & isT & (rv >= 1.2)
    deep_prev = np.r_[False, deep[:-1] & (tid[1:] == tid[:-1])]
    H2 = np.zeros(N, bool)
    for b in bi:
        bh = hi[b]
        for j in range(b + 1, min(b + 11, N)):
            if tid[j] != tid[b]: break
            if thr[j] and c[j] > bh:
                H2[j] = True; break
    # H2 control: thrust over the previous 4 closes, deep at t−1, no quiet streak >= 2 in t−10..t−1
    mx4 = pd.Series(c).groupby(g).transform(lambda x: x.shift(1).rolling(4).max()).to_numpy()
    Lmax10 = pd.Series(L.astype(float)).groupby(g).transform(lambda x: x.shift(1).rolling(10, min_periods=1).max()).to_numpy()
    C2 = thr & deep_prev & (c > mx4) & (Lmax10 < 2) & ~H2
    # H1 control: deep-fall days whose quiet streak < 2
    C1 = deep & ~half & (L < 2)
    return dict(st=st, tid=tid, day=day, dstr=dstr, sym=sym, o=o, h=h, l=l, c=c, v=v, atr=atr, rv=rv, U=U, deep=deep, L=L, tight=tight,
                H1=H1, H2=H2, C1=C1, C2=C2, code=code, half=half, lo=lo, hi=hi)


if __name__ == "__main__":
    X = build(); yr = np.asarray(X["st"].year)[X["day"]]
    for nm in ("H1", "C1", "H2", "C2"):
        m = X[nm]
        print(nm, {w: int((m & (yr >= a) & (yr <= b)).sum()) for w, a, b in (("MINE", 2004, 2012), ("VERIFY", 2013, 2021), ("HOLDOUT", 2022, 2026))},
              "days", len(np.unique(X["day"][m])), "tickers", len(np.unique(X["tid"][m])))
    for n_ in (1, 2, 3, 4, 5):
        m = X["deep"] & ~X["half"] & (X["L"] == n_) & X["tight"]
        print("streak", n_, "tight & deep rows", int(m.sum()))
    u = np.flatnonzero(X["sym"] == "USAR"); u = u[X["dstr"][X["day"][u]] >= "2026-11-18"]
    for i in u: print(X["dstr"][X["day"][i]], X["code"][i], "rv", round(X["rv"][i], 2), "L", X["L"][i], "tight", X["tight"][i], "deep", X["deep"][i], "half", X["half"][i], "H1", X["H1"][i], "H2", X["H2"][i])
