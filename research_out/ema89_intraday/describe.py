"""EMA89_INTRADAY — DESCRIPTIVE (user plan approved 2026-11-23 'ki, daiwye'). How do 1H / 15m bars behave at the DAILY EMA89?
Level for day d = EMA89 of the daily close at d-1 (known before the open; no lookahead). Liquid-500 (point-in-time, ranked on d-1).
Each (ticker, day, level) where the level is touched intraday = one event; side from the prior daily close (above = support test).
Placebo levels L ± 0.5 ATR (same construction, same day) — first test: hold_day(L) − mean(hold_day placebo) < 3 pp → STOP.
Intraday bars are rescaled per day to the daily close basis (split seams). Usage: describe.py [1h|15m] [first] [last]"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from multiprocessing import get_context  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
TF = sys.argv[1] if len(sys.argv) > 1 else "1h"
FIRST = sys.argv[2] if len(sys.argv) > 2 else "2022-01-03"; LAST = sys.argv[3] if len(sys.argv) > 3 else "2026-11-20"
NB = {"1h": 7, "15m": 26}[TF]; FWD = {"1h": (4, 7, 14), "15m": (8, 26, 52)}[TF]
SRC = f"/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/{TF}"
OFFS = (-0.5, 0.0, 0.5)
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def work(args):
    sym, items, dcl = args          # items: list of (d, L, A, pc, dclose, meta-index); dcl: {day: daily close}
    f = f"{SRC}/{sym}.parquet"
    if not os.path.exists(f):
        return []
    g = pd.read_parquet(f, columns=["day", "b", "open", "high", "low", "close"])
    g = g[g.day.isin(dcl.keys())].sort_values(["day", "b"])
    if g.empty:
        return []
    last = g.groupby("day").close.last(); fac = (pd.Series(dcl).reindex(last.index) / last).reindex(g.day).to_numpy()
    O, Hh, Lo, C = (g[k].to_numpy() * fac for k in ("open", "high", "low", "close"))
    days = g.day.to_numpy(); B = g.b.to_numpy()
    first_ix = {}; cnt = {}
    for k, (d, b) in enumerate(zip(days, B)):
        first_ix.setdefault(d, k); cnt[d] = cnt.get(d, 0) + 1
    out = []
    for d, L, A, pc, dclose, mi in items:
        s0 = first_ix.get(d)
        if s0 is None or cnt[d] < NB - 1:
            continue
        e0 = s0 + cnt[d]
        for off in OFFS:
            X = L + off * A; s = 1.0 if pc > X else -1.0
            if pc == X:
                continue
            gap = s * (O[s0] - X) < 0
            hit = np.flatnonzero((Lo[s0:e0] <= X) & (Hh[s0:e0] >= X))
            if gap:
                j = s0
            elif len(hit):
                j = s0 + hit[0]
            else:
                out.append((mi, off, False, gap, -1) + (np.nan,) * (6 + 2 * len(FWD))); continue
            side = s * (C[j:e0] - X) > 0
            ncross = int(np.sum(side[1:] != side[:-1])) + int(not side[0])
            ext = Lo[j:e0].min() if s > 0 else Hh[j:e0].max()
            fw = []
            for k in FWD:
                q = j + k
                if q < len(C) and days[q] >= d:
                    fw += [s * (C[q] - X) / A, float(s * (C[q] - X) > 0)]
                else:
                    fw += [np.nan, np.nan]
            out.append((mi, off, True, gap, int(B[j]), float(s * (C[j] - X) > 0), float(s * (dclose - X) > 0), ncross,
                        s * (X - ext) / A, s * (C[j] - X) / A, s * (dclose - X) / A, *fw))
    return out


def main():
    from book2 import Book21
    bk = Book21(first="2019-01-02", last=LAST); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = np.arange(n) - starts[sid]
    sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float); atr = bk.atrp * c
    cs = pd.Series(c); grp = cs.groupby(sid)
    e89 = grp.transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    e200 = grp.transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    log("book + emas", n)
    dv = c * av; rk = pd.Series(dv).where(bk.liq & np.isfinite(dv)).groupby(D).rank(ascending=False).to_numpy(); L500 = rk <= 500
    # daily touch of the prior-day EMA89 → days since the last daily touch
    prev = np.r_[np.nan, e89[:-1]]; same = np.r_[False, sid[1:] == sid[:-1]]; prev[~same] = np.nan
    dtouch = (l <= prev) & (h >= prev)
    last_t = pd.Series(np.where(dtouch, np.arange(n), np.nan)).groupby(sid).ffill().to_numpy()
    i = np.flatnonzero(same & (D >= FIRST) & (D <= LAST) & (pos >= 250))
    p = i - 1; i = i[L500[p] & np.isfinite(e89[p]) & (atr[p] > 0)]; p = i - 1
    away = p - np.nan_to_num(np.r_[np.nan, last_t[:-1]][i], nan=-1e9)   # days since the last daily touch before day i
    M = pd.DataFrame({"sym": sym[i], "d": D[i], "L": e89[p], "A": atr[p], "pc": c[p], "dclose": c[i],
                      "slope": (e89[p] / np.where(pos[p] >= 5, e89[np.maximum(p - 5, 0)], np.nan) - 1) * 100,
                      "above200": c[p] > e200[p], "dist": (c[p] - e89[p]) / atr[p], "away": np.minimum(away, 9999), "band": np.asarray(bk.band)[p]})
    log("candidate days", len(M), "tickers", M.sym.nunique())
    M = M[M.dist.abs() <= 3].reset_index(drop=True)          # line within 3 ATR of the prior close (else no touch possible in practice)
    log("within 3 ATR", len(M))
    dclose_all = pd.DataFrame({"sym": sym, "d": D, "c": c}); dclose_all = dclose_all[(dclose_all.d >= FIRST) & (dclose_all.d <= LAST)]
    dcl = {k: dict(zip(v.d, v.c)) for k, v in dclose_all[dclose_all.sym.isin(M.sym.unique())].groupby("sym")}
    jobs = [(s_, list(zip(g.d, g.L, g.A, g.pc, g.dclose, g.index)), dcl.get(s_, {})) for s_, g in M.groupby("sym")]
    del bk
    with get_context("fork").Pool(6) as pool:
        res = pool.map(work, jobs, chunksize=4)
    cols = ["mi", "off", "touched", "gap", "bar", "rej_bar", "hold_day", "ncross", "pen", "touch_close", "day_close"]
    for k in FWD:
        cols += [f"f{k}", f"h{k}"]
    E = pd.DataFrame([x for r in res for x in r], columns=cols)
    E = E.join(M, on="mi").drop(columns="mi")
    E.to_parquet(f"{H}/data/events_{TF}_{FIRST[:4]}_{LAST[:4]}.parquet", index=False)
    log("events", len(E), "touched", int(E.touched.sum()))


if __name__ == "__main__":
    main()
