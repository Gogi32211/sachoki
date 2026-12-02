"""REACC_DRYUP_V1 flags (no outcomes) — mirror of zone_dryup_v1/events.py: a re-accumulation base AFTER A RISE, near the high. Imported by test.py; run alone for the pre-seal count check.
Zone at t (causal): box = closes t−15..t−1; box height (hi − lo) / lo <= 0.25; the box low was set >= 10 days ago (argmin in t−15..t−11);
box lo >= 1.30 × min(close t−120..t−1) (>= 30 % above the 120-day low) AND box hi >= 0.90 × max(close t−120..t−1) (near the high); close[t] inside the box.
Quiet family bar: code in the family AND rvol <= 0.6 (rvol = volume / mean volume t−20..t−1).
H_one(fam)  = zone day, t is a quiet family bar and the ONLY quiet family bar in t−4..t.
H_many(fam) = zone day, t is a quiet family bar and there are >= 2 quiet family bars in t−4..t.
Control = zone days with no quiet family bar (either family) in t−4..t.
Universe: eligible lake rows, close >= $3."""
import os, sys, numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
FAM = {"INSIDE": ["Z9", "T10", "Z10", "T9"], "ODD": ["T11", "T12", "T5", "Z5", "Z11", "Z12"]}


@njit(cache=False)
def zone(c, tid):
    n = len(c); Z = np.zeros(n, np.bool_); bhi = np.full(n, np.nan); blo = np.full(n, np.nan)
    for i in range(120, n):
        if tid[i - 120] != tid[i]:
            continue
        hi120 = -1e18; lo120 = 1e18
        for j in range(i - 120, i):
            hi120 = max(hi120, c[j]); lo120 = min(lo120, c[j])
        hi = -1e18; lo = 1e18; am = -1
        for j in range(i - 15, i):
            if c[j] > hi: hi = c[j]
            if c[j] < lo: lo = c[j]; am = j
        bhi[i] = hi; blo[i] = lo
        if lo > 0 and (hi - lo) / lo <= 0.25 and am <= i - 11 and lo >= 1.30 * lo120 and hi >= 0.90 * hi120 and lo <= c[i] <= hi:
            Z[i] = True
    return Z, bhi, blo


def build():
    from analytics import paths
    from analytics.engine import Store
    from signal_engine import compute_signals
    st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
    dstr = np.asarray([str(x)[:10] for x in st.days])
    elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
    B = pd.read_parquet(paths.BARS, columns=["sym", "open", "high", "low", "close", "volume", "avg_vol_20d"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); o, h, l, c, v, av = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "avg_vol_20d")); del B
    idx = np.arange(N); cs = np.r_[0.0, np.cumsum(np.nan_to_num(v))]
    ok20 = idx >= 20; ok20[ok20] = tid[idx[ok20] - 20] == tid[idx[ok20]]
    m20 = np.full(N, np.nan); m20[ok20] = (cs[idx[ok20]] - cs[idx[ok20] - 20]) / 20
    rv = np.where((m20 > 0) & (v > 0), v / np.where(m20 > 0, m20, 1), np.nan)
    U = elig & (c >= 3) & np.isfinite(rv)
    Z, bhi, blo = zone(c, tid); Z &= U
    r1 = idx[1:][tid[1:] == tid[:-1]]; pair = np.empty(2 * len(r1), np.int64); pair[0::2] = r1 - 1; pair[1::2] = r1
    code = np.full(N, "", dtype=object); code[r1] = compute_signals(pd.DataFrame({"open": o[pair], "high": h[pair], "low": l[pair], "close": c[pair]})).sig_name.to_numpy()[1::2]
    out = dict(st=st, tid=tid, day=day, dstr=dstr, sym=sym, o=o, h=h, l=l, c=c, v=v, rv=rv, U=U, Z=Z, bhi=bhi, blo=blo, code=code)
    anyq = np.zeros(N, bool)
    for fam, cl in FAM.items():
        q = np.isin(code, cl) & (rv <= 0.6)
        cnt = q.astype(int).copy()
        for k in range(1, 5):
            sh = np.zeros(N, int); sh[k:] = (q[:-k] & (tid[k:] == tid[:-k])).astype(int); cnt += sh
        out[f"q_{fam}"] = q; out[f"one_{fam}"] = Z & q & (cnt == 1); out[f"many_{fam}"] = Z & q & (cnt >= 2)
        w5 = q.copy()
        for k in range(1, 5):
            w5[k:] |= q[:-k] & (tid[k:] == tid[:-k])
        anyq |= w5
    out["C"] = Z & ~anyq
    # liquid-500 (descriptive)
    rk = pd.Series(c * av).where(elig & np.isfinite(c * av)).groupby(day).rank(ascending=False, method="first").to_numpy(); out["L5"] = elig & (rk <= 500)
    return out


if __name__ == "__main__":
    X = build(); yr = np.asarray(X["st"].year)[X["day"]]
    W = (("MINE", 2004, 2012), ("VERIFY", 2013, 2021), ("HOLDOUT", 2022, 2026))
    for nm in ("Z", "C", "one_INSIDE", "many_INSIDE", "one_ODD", "many_ODD"):
        m = X[nm]; print(f"{nm:12}", {w: int((m & (yr >= a) & (yr <= b)).sum()) for w, a, b in W}, "days", len(np.unique(X["day"][m])), "tickers", len(np.unique(X["tid"][m])), "liq500", int((m & X["L5"]).sum()))
    u = np.flatnonzero(X["sym"] == "USAR"); u = u[X["dstr"][X["day"][u]] >= "2026-11-24"]
    for i in u: print(X["dstr"][X["day"][i]], X["code"][i], "rv", round(X["rv"][i], 2), "Z", X["Z"][i], "box", round(X["blo"][i], 2), round(X["bhi"][i], 2))
