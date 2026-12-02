"""🤫 ყუთი row — a QUIET INSIDE bar inside a box (2026-12-02, user 'ki, chartze mianishnebad gamoachine').

Research: ZONE_DRYUP_V1 (box after a fall) and REACC_DRYUP_V1 (box after a rise, near the high) — both 0/4 STOP: the 20-day result
≈ the box's ordinary days, but a quiet inside bar tilts the FIRST exit from the box upward in every era (after a fall 61 % vs 56 %,
near the high 64.5 % vs 60.4 %). Shown as a direction hint only, never a signal.
Definitions (same as research_out/zone_dryup_v1 / reacc_dryup_v1 events.py, except the research's 'eligible' filter, which needs matured
outcomes and would hide every recent day): box = closes t−15..t−1, height <= 25 %, box low set >= 10 days ago, close[t] inside;
fall: box hi <= 0.70 × 120-day high; reacc: box lo >= 1.30 × 120-day low AND box hi >= 0.90 × 120-day high.
Quiet inside bar: code in {Z9, T10, Z10, T9} (signal_engine) AND volume <= 0.6 × mean volume t−20..t−1, close >= $3.
  build:  python quiet_box.py build [since]  → data/quiet_box.parquet (ticker, date, kind, code, rv, lo, hi, nth)
  app:    attach_bars(result, ticker) → b['qbox'] = [kind, code, rv, lo, hi, nth]  (nth = quiet inside bars in t−4..t)"""
from __future__ import annotations

import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
STORE = os.path.join(ROOT, "data", "quiet_box.parquet")
INSIDE = ("Z9", "T10", "Z10", "T9")


def _zones(c, tid, first):
    from numba import njit

    @njit(cache=False)
    def z(c, tid, first):
        n = len(c); F = np.zeros(n, np.bool_); R = np.zeros(n, np.bool_); bhi = np.full(n, np.nan); blo = np.full(n, np.nan)
        for i in range(max(first, 120), n):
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
            if lo > 0 and (hi - lo) / lo <= 0.25 and am <= i - 11 and lo <= c[i] <= hi:
                if hi <= 0.70 * hi120: F[i] = True
                if lo >= 1.30 * lo120 and hi >= 0.90 * hi120: R[i] = True
        return F, R, bhi, blo
    return z(c, tid, first)


def compute(st, paths, since: str) -> pd.DataFrame:
    import sys
    sys.path.insert(0, HERE)
    from signal_engine import compute_signals
    tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
    dstr = np.asarray([str(x)[:10] for x in st.days])
    B = pd.read_parquet(paths.BARS, columns=["sym", "open", "high", "low", "close", "volume"])
    sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); o, h, l, c, v = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume")); del B
    idx = np.arange(N); cs = np.r_[0.0, np.cumsum(np.nan_to_num(v))]
    ok20 = idx >= 20; ok20[ok20] = tid[idx[ok20] - 20] == tid[idx[ok20]]
    m20 = np.full(N, np.nan); m20[ok20] = (cs[idx[ok20]] - cs[idx[ok20] - 20]) / 20
    rv = np.where((m20 > 0) & (v > 0), v / np.where(m20 > 0, m20, 1), np.nan)
    F, R, bhi, blo = _zones(c, tid, 0)
    keep = (dstr[day] >= since)
    r1 = idx[(idx >= 1) & keep]; r1 = r1[tid[r1 - 1] == tid[r1]]
    pair = np.empty(2 * len(r1), np.int64); pair[0::2] = r1 - 1; pair[1::2] = r1
    code = np.full(N, "", dtype=object); code[r1] = compute_signals(pd.DataFrame({"open": o[pair], "high": h[pair], "low": l[pair], "close": c[pair]})).sig_name.to_numpy()[1::2]
    q = np.isin(code, INSIDE) & (rv <= 0.6) & (c >= 3)
    cnt = q.astype(int).copy()
    for k in range(1, 5):
        sh = np.zeros(N, int); sh[k:] = (q[:-k] & (tid[k:] == tid[:-k])).astype(int); cnt += sh
    m = q & (F | R) & keep
    i = np.flatnonzero(m)
    return pd.DataFrame({"row": i, "ticker": sym[i], "date": dstr[day[i]], "kind": np.where(F[i], "fall", "reacc"), "code": code[i],
                         "rv": np.round(rv[i], 2), "lo": np.round(blo[i], 4), "hi": np.round(bhi[i], 4), "nth": cnt[i].astype(np.int8)})


def build(since: str = "2018-01-01") -> None:
    import sys
    import time
    sys.path.insert(0, HERE)
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time()
    A = compute(Store.get(), paths, since)
    tmp = STORE + ".tmp"; A.drop(columns=["row"]).to_parquet(tmp, index=False); os.replace(tmp, STORE)
    print(f"quiet box: {len(A)} bars ({int((A.kind == 'fall').sum())} after a fall, {int((A.kind == 'reacc').sum())} near the high) since {since} · last {A.date.max() if len(A) else '—'} · {time.time() - t0:.0f}s")


def attach_bars(result: list, ticker: str) -> None:
    if not os.path.exists(STORE):
        return
    import duckdb
    with duckdb.connect() as cc:                          # own connection (never the shared default)
        rows = cc.execute(f"SELECT date, kind, code, rv, lo, hi, nth FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()
    m = {str(d)[:10]: [k, cd, float(rv), float(lo), float(hi), int(n)] for d, k, cd, rv, lo, hi, n in rows}
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v:
            b["qbox"] = v


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(sys.argv[2] if len(sys.argv) > 2 else "2018-01-01")
