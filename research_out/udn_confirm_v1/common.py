"""Shared harness for UDN_CONFIRM_V1 and EVIDENCE_EDGE_V1: DB bars, Edge-board fires, book exit, ATR-matched control."""
import os, sys, time, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
import duckdb
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from qlib_lab.combo_lab.search_v2 import russell_recon_days

S_ = 0.0015; FIRST, LAST = "2021-10-04", "2026-07-20"
MINE, VERIFY = (FIRST, "2023-12-31"), ("2024-01-01", LAST)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def trail_many(o, h, l, c, atrp, idx, ends_of):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S_)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; break
            if l[q] <= hd: r = -0.15 - S_; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; break
            if l[q] <= ts: r = ts / e - 1 - S_; break
        if r != r: r = c[end - 1] / e - 1 - S_
        out[k] = r
    return out


def edge_fires() -> pd.DataFrame:
    """(ticker, d, codes) of every Edge-board fire; cached next to this file."""
    p = f"{H}/edge_fires.parquet"
    if os.path.exists(p):
        return pd.read_parquet(p)
    import edge_replay as ER
    grp, as_of = ER._frame(60, 3_000_000); log("edge frame", len(grp), "tickers, as_of", as_of)
    rows = []
    for tk, g in grp.items():
        for d, codes in ER._edges_from_group(g).items():
            if codes: rows.append((tk, d, " ".join(codes)))
    ER._CACHE.clear(); del grp
    F = pd.DataFrame(rows, columns=["ticker", "d", "codes"]); F.to_parquet(p); log("edge fire-days", len(F))
    return F


class Book:
    def __init__(self, seed=20261023):
        self.rng = np.random.default_rng(seed)
        a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av,
                coalesce(u_sig, '') u, coalesce(dn_sig, '') dn, coalesce(u_n, 0) un, coalesce(dn_n, 0) dnn
            FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
        self.B = B; n = self.n = len(B); tk = self.tk = B.ticker.to_numpy(); D = self.D = B.d.to_numpy()
        starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
        self.ends_of = np.repeat(ends, ends - starts).astype(np.int64)
        self.o, self.h, self.l, self.c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); self.atrp = atr / self.c
        recon = np.isin(D, [str(x) for x in russell_recon_days()])
        self.liq = (self.c >= 8) & (self.c * B.av.to_numpy(float) >= 3e6) & np.isfinite(self.atrp)
        # bad prints (2026-10-26, BADPRINT_AUDIT_V1 — same rule as hist_1d_v1/hbook.py amendment A1): open < 0.5·min(prev
        # close, close) or > 2·max(…), or low < 0.5·min(…), or high > 2·max(…). 581 bars in this frame; events whose bars
        # t..t+61 contain one are not eligible (1,605 of 2.57 M events; board setups move ≤ 0.16 pp). Forward seals use
        # their own frozen_common copies and are unaffected.
        _same = np.r_[False, tk[1:] == tk[:-1]]; _pc = np.r_[np.nan, self.c[:-1]]; _pc[~_same] = np.nan
        _lo, _hi = np.fmin(_pc, self.c), np.fmax(_pc, self.c)
        _bad = _same & ((self.o < 0.5 * _lo) | (self.o > 2 * _hi) | (self.l < 0.5 * _lo) | (self.h > 2 * _hi))
        _cs = np.r_[0, np.cumsum(_bad)]; _j1 = np.minimum(np.arange(n) + 62, self.ends_of)
        self.bad_window = (_cs[_j1] - _cs[np.arange(n)]) > 0
        self.ok = self.liq & (D >= FIRST) & (D <= LAST) & (np.arange(n) + 61 < self.ends_of) & ~recon & ~self.bad_window
        self.band = np.where(self.c >= 89, 2, np.where(self.c >= 21, 1, 0))
        ctrl = np.concatenate([np.arange(s + self.rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[self.ok[ctrl]]
        self.qs = np.quantile(self.atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
        C = pd.DataFrame({"d": D[ctrl], "b": self.band[ctrl], "q": self.aq(ctrl), "r": self.ret(ctrl)}).dropna()
        self.cm = C.groupby(["d", "b", "q"]).r.mean()
        if os.environ.get("PROTOCOL_V3") == "1":                         # v3 re-run switch: control = same-day mean
            self.cm_day = C.groupby("d").r.mean(); print("[V3-SWITCH] Book.adj = ret − same-day mean", flush=True)
        self.pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
        # mark present in t-2..t on the same ticker
        u = (B.u.to_numpy() != ""); dn = (B.dn.to_numpy() != "")
        self.u_now, self.dn_now = u, dn
        same1 = np.r_[False, tk[1:] == tk[:-1]]; same2 = np.r_[False, False, tk[2:] == tk[:-2]]
        self.u3 = u | (np.r_[False, u[:-1]] & same1) | (np.r_[False, False, u[:-2]] & same2)
        self.dn3 = dn | (np.r_[False, dn[:-1]] & same1) | (np.r_[False, False, dn[:-2]] & same2)
        log("book ready", n, "rows,", int(self.ok.sum()), "eligible,", len(C), "controls")

    def aq(self, ix): return np.searchsorted(self.qs, self.atrp[ix])

    def ret(self, ix): return trail_many(self.o, self.h, self.l, self.c, self.atrp, np.asarray(ix, np.int64), self.ends_of) * 100

    def adj(self, ix):
        ix = np.asarray(ix, np.int64)
        if getattr(self, "cm_day", None) is not None:
            return self.ret(ix) - self.cm_day.reindex(self.D[ix]).to_numpy()
        return self.ret(ix) - self.cm.reindex(pd.MultiIndex.from_arrays([self.D[ix], self.band[ix], self.aq(ix)])).to_numpy()

    def index_of(self, tickers, dates):
        i = self.pos.reindex(pd.MultiIndex.from_arrays([np.asarray(tickers), np.asarray(dates)])).to_numpy()
        return i


def ci_mean(rng, x, d, lvl=95, nb=2000):
    x = np.asarray(x, float); m = np.isfinite(x); x, d = x[m], np.asarray(d)[m]
    if len(x) < 2: return [np.nan, np.nan, np.nan]
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); a = (100 - lvl) / 2
    return [round(float(x.mean()), 3), *np.round(np.percentile(s[I].sum(1) / w[I].sum(1), [a, 100 - a]), 3)]


def ci_diff(rng, xa, da, xb, db, lvl=95, nb=2000):
    xa, xb = np.asarray(xa, float), np.asarray(xb, float); ma, mb = np.isfinite(xa), np.isfinite(xb)
    xa, da, xb, db = xa[ma], np.asarray(da)[ma], xb[mb], np.asarray(db)[mb]
    if len(xa) < 2 or len(xb) < 2: return [np.nan, np.nan, np.nan]
    days = np.unique(np.r_[da, db]); ia = np.searchsorted(days, da); ib = np.searchsorted(days, db); nd = len(days)
    sa, wa = np.bincount(ia, xa, nd), np.bincount(ia, None, nd); sb, wb = np.bincount(ib, xb, nd), np.bincount(ib, None, nd)
    I = rng.integers(0, nd, (nb, nd)); a = (100 - lvl) / 2
    with np.errstate(invalid="ignore", divide="ignore"):
        bd = sa[I].sum(1) / wa[I].sum(1) - sb[I].sum(1) / wb[I].sum(1)
    return [round(float(xa.mean() - xb.mean()), 3), *np.round(np.nanpercentile(bd, [a, 100 - a]), 3)]


def window(d, w): return (d >= w[0]) & (d <= w[1])
