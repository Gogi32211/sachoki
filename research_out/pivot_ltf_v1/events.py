"""PIVOT_LTF_V1 stage 1 — events + 15m features (NO outcomes). User 2026-12-11 ("ki, daiwye"): use the fake-breakout 15m anatomy
on swing structure — a close above the last confirmed swing HIGH (a new HH in the making) or below the last confirmed swing LOW (a new LL).
Pivots: 3-3 (the swing-laws / 🛤 grain), stamped on the confirmation bar p + 3 (known). A break of level P on bar t: close[t] beyond P,
close[t−1] not beyond, the pivot confirmed by t−1; each pivot level is used once.
Geometry known at t (the speed controls the user asked about): dist = close beyond P (ATR); depth = the pullback between the pivot and t
(ATR, from P to the extreme on the other side); back_bars = bars from that pullback extreme to t (arrival speed); age = bars since the pivot.
15m (hist_15m.duckdb ≤ 2021 · bars_from_1m ≥ 2022) through research_out/fake_break_ltf_v2/features.feats — the same feature code.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/pivot_ltf_v1/events.py"""
import os, sys, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/fake_break_ltf_v2"); sys.path.insert(0, f"{RO}/fib_sr_v1")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
K = 3
DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_15m.duckdb"; M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m"


@njit(cache=False)
def breaks(h, l, c, starts, ends):
    o_t = [0]; o_up = [0]; o_P = [0.0]; o_p = [0]; o_ext = [0]
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        ph = -1; pl = -1; ph_used = True; pl_used = True
        for t in range(s + 2 * K + 1, e):
            p = t - 1 - K                                                  # pivot confirmed on bar t−1
            if h[p] == np.max(h[p - K:p + K + 1]): ph = p; ph_used = False
            if l[p] == np.min(l[p - K:p + K + 1]): pl = p; pl_used = False
            if not ph_used and ph >= 0 and c[t] > h[ph] and c[t - 1] <= h[ph]:
                j = ph + int(np.argmin(l[ph:t]))
                o_t.append(t); o_up.append(1); o_P.append(h[ph]); o_p.append(ph); o_ext.append(j); ph_used = True
            if not pl_used and pl >= 0 and c[t] < l[pl] and c[t - 1] >= l[pl]:
                j = pl + int(np.argmax(h[pl:t]))
                o_t.append(t); o_up.append(0); o_P.append(l[pl]); o_p.append(pl); o_ext.append(j); pl_used = True
    return np.array(o_t)[1:], np.array(o_up)[1:], np.array(o_P)[1:], np.array(o_p)[1:], np.array(o_ext)[1:]


class Ev:                                                                  # what feats() expects
    __slots__ = ("close", "up", "ceil", "floor", "atr")


def main():
    from book2 import Book21
    from features import wilder                                            # fib_sr_v1 Wilder ATR (numba)
    import features as F_fib
    sys.path.remove(f"{RO}/fib_sr_v1"); del sys.modules["features"]
    from features import feats                                             # fake_break_ltf_v2 15m feature code
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    h, l, c = (np.asarray(z, float) for z in (bk.h, bk.l, bk.c)); atr = wilder(h, l, c, starts, ends)
    dv = c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    t_, up_, P_, p_, x_ = breaks(h, l, c, starts, ends)
    X = pd.DataFrame({"row": t_, "up": up_.astype(bool), "P": P_, "piv": p_, "ext": x_})
    X = X[L500[X.row.to_numpy()] & np.isfinite(atr[X.row.to_numpy()])].reset_index(drop=True)
    r = X.row.to_numpy(np.int64); A = atr[r]; s = np.where(X.up, 1.0, -1.0)
    X["atr"] = A; X["close"] = c[r]; X["d"] = D[r]; X["tk"] = tk[r]; X["sym"] = bk.B["sym"].to_numpy()[r]
    X["dist"] = s * (c[r] - X.P) / A
    X["depth"] = np.where(X.up, X.P - l[X.ext.to_numpy()], h[X.ext.to_numpy()] - X.P) / A
    X["back_bars"] = r - X.ext.to_numpy(); X["age"] = r - X.piv.to_numpy()
    X["band"] = bk.band[r]
    log("breaks on liquid-500 days", len(X), "| up / down", int(X.up.sum()), int((~X.up).sum()), "| by year", X.d.str[:4].value_counts().sort_index().to_dict())
    # 15m features
    X["key"] = X.sym.astype(str) + "|" + X.d
    H_ = X[X.d <= "2021-12-31"].copy(); H_["eid"] = np.arange(len(H_))
    ev = pd.DataFrame({"eid": H_.eid, "sym": H_.sym.astype(str), "d0": pd.to_datetime(H_.d), "d1": pd.to_datetime(H_.d) + pd.Timedelta(days=6)})
    con = duckdb.connect(DB, read_only=True); con.execute("SET threads TO 4"); con.execute("SET memory_limit='4GB'"); con.register("ev", ev)
    B = con.execute("""SELECT e.eid, CAST(b.date AS DATE) AS day, b.date AS ts, b.open, b.high, b.low, b.close, b.volume FROM bars b
                       JOIN ev e ON b.ticker = e.sym AND b.date >= e.d0 AND b.date < e.d1 ORDER BY e.eid, b.date""").fetchdf()
    B["day"] = B.day.astype(str); G = dict(tuple(B.groupby("eid", sort=False)))
    log("hist 15m rows", len(B), "| events with bars", B.eid.nunique(), "of", len(H_))
    rows = []
    for e in H_.itertuples(index=False):
        g = G.get(e.eid)
        if g is None: continue
        days = sorted(g.day.unique())
        if days[0] != e.d: continue
        o_ = Ev(); o_.close = e.close; o_.up = e.up; o_.ceil = e.P; o_.floor = e.P; o_.atr = e.atr
        f = feats(o_, g[g.day == e.d], g[g.day == days[1]] if len(days) > 1 else None)
        if f: rows.append({"key": e.key, **f})
    P_ = X[X.d >= "2022-01-01"]
    for sym, grp in P_.groupby("sym"):
        fp = f"{M1}/{sym}.parquet"
        if not os.path.exists(fp): continue
        S = pd.read_parquet(fp, columns=["day", "b", "open", "high", "low", "close", "volume"]); S["day"] = S.day.astype(str)
        S = S.sort_values(["day", "b"]); dd = np.array(sorted(S.day.unique())); by = dict(tuple(S.groupby("day", sort=False)))
        for e in grp.itertuples(index=False):
            if e.d not in by: continue
            j = int(np.searchsorted(dd, e.d)); nx = by.get(dd[j + 1]) if j + 1 < len(dd) else None
            o_ = Ev(); o_.close = e.close; o_.up = e.up; o_.ceil = e.P; o_.floor = e.P; o_.atr = e.atr
            f = feats(o_, by[e.d], nx)
            if f: rows.append({"key": e.key, **f})
    Fd = pd.DataFrame(rows).drop_duplicates("key")
    X = X.drop_duplicates("key").merge(Fd, on="key", how="left")
    os.makedirs(f"{H}/data", exist_ok=True)
    X.to_parquet(f"{H}/data/events.parquet", index=False)
    log("saved", len(X), "| with 15m", int(X.nbins.notna().sum()), "| by year with 15m", X[X.nbins.notna()].d.str[:4].value_counts().sort_index().to_dict())


if __name__ == "__main__":
    main()
