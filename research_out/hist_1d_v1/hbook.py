"""HBook — the research Book (research_out/udn_confirm_v1/common.py) on the 20-year hist frame (bars_hist.parquet).
Same exit (trail_many: entry open[t+1]+15bp, 15 % stop, trail clip(12 x ATR%, 15, 60) %, 60 bars), same liquidity
(close >= 8, close x avg_vol_20d >= 3e6, finite ATR%), 61 bars of future, Russell recon days excluded, same control
(random-phase every-40th eligible bar per series; cell = date x band x ATR quintile). Plus ret_fixed() = the legacy
fixed-trail exit for exit comparisons."""
import os, sys
import numpy as np, pandas as pd
from numba import njit
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "udn_confirm_v1"))
from common import trail_many, S_                                   # noqa: E402
from qlib_lab.combo_lab.search_v2 import russell_recon_days          # noqa: E402

HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"


@njit(cache=False)
def trail_fixed(o, h, l, c, idx, ends_of, tr):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S_)
        if not (e > 0): continue
        pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; break
            if l[q] <= hd: r = -0.15 - S_; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; break
            if l[q] <= ts: r = ts / e - 1 - S_; break
        if r != r: r = c[end - 1] / e - 1 - S_
        out[k] = r
    return out


class HBook:
    def __init__(self, seed, first="2003-09-01", last="2021-12-31", cols=(), hist=HIST, price_basis=None):
        self.rng = np.random.default_rng(seed)
        B = pd.read_parquet(hist, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume", "atr_14", "rsi_14", "avg_vol_20d", *cols])
        B = B.sort_values(["ticker", "d"]).reset_index(drop=True); self.B = B
        n = self.n = len(B); tk = self.tk = B.ticker.to_numpy(); D = self.D = B.d.to_numpy()
        starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; self.starts = starts
        self.ends_of = np.repeat(ends, ends - starts).astype(np.int64)
        self.o, self.h, self.l, self.c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close"))
        self.atrp = B.atr_14.to_numpy(float) / self.c; self.rsi = B.rsi_14.to_numpy(float)
        recon = np.isin(D, [str(x) for x in russell_recon_days(2003, max(2021, int(last[:4])))])
        # DATA QUALITY (2026-10-26, EDGE_HIST_V1 amendment A1): single bad prints in the grouped-daily store (e.g. ASEI
        # 2007-08-09 open $0.01 at a $62 stock → a +356,184 % "trade"). A bar is a bad print when open < 0.5 x
        # min(prev close, close) or open > 2 x max(…), or low < 0.5 x min(…), or high > 2 x max(…) (1,069 of 25 M bars).
        # Any event whose bars t .. t+61 contain one is not eligible — controls included.
        same = np.r_[False, tk[1:] == tk[:-1]]; pc = np.r_[np.nan, self.c[:-1]]; pc[~same] = np.nan
        lo_ref = np.fmin(pc, self.c); hi_ref = np.fmax(pc, self.c)
        bad = same & ((self.o < 0.5 * lo_ref) | (self.o > 2 * hi_ref) | (self.l < 0.5 * lo_ref) | (self.h > 2 * hi_ref))
        cs = np.r_[0, np.cumsum(bad)]; j1 = np.minimum(np.arange(n) + 62, self.ends_of)
        self.bad_window = (cs[j1] - cs[np.arange(n)]) > 0; self.n_bad = int(bad.sum())
        # PRICE BASIS (2026-12-17, SPLIT_FILTER_AUDIT, user ✅): the $8 floor and the $21 / $89 bands use the AS-TRADED close
        # (adjusted close × later splits, traded_price.py). On adjusted closes they selected on the future (later splitters dropped,
        # later reverse-splitters kept; A2 of the Edge book −0.22 on average). price_basis="adjusted" (or env BOOK_PRICE_BASIS=adjusted)
        # reproduces every study sealed before 2026-12-17. Dollar volume is split-invariant; exits use the adjusted bars as before.
        self.price_basis = price_basis or os.environ.get("BOOK_PRICE_BASIS", "traded")
        if self.price_basis == "traded":
            sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "protocol_v2"))
            from traded_price import traded_close
            self.c_px, self.split_stats = traded_close(B.sym.to_numpy(), D.astype(str), self.c, self.ends_of, frame_path=hist)
        elif self.price_basis == "adjusted":
            self.c_px, self.split_stats = self.c, {}
        else:
            raise ValueError(f"price_basis {self.price_basis!r}")
        self.liq = (self.c_px >= 8) & (self.c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(self.atrp)
        self.ok = self.liq & (D >= first) & (D <= last) & (np.arange(n) + 61 < self.ends_of) & ~recon & ~self.bad_window
        self.band = np.where(self.c_px >= 89, 2, np.where(self.c_px >= 21, 1, 0))
        ctrl = np.concatenate([np.arange(s + self.rng.integers(40), e, 40) for s, e in zip(starts, ends)]); self.ctrl = ctrl[self.ok[ctrl]]
        self.qs = np.quantile(self.atrp[self.ctrl], [0.2, 0.4, 0.6, 0.8])
        C = pd.DataFrame({"d": D[self.ctrl], "b": self.band[self.ctrl], "q": self.aq(self.ctrl), "r": self.ret(self.ctrl)}).dropna()
        self.cm = C.groupby(["d", "b", "q"]).r.mean()
        if os.environ.get("PROTOCOL_V3") == "1":                         # v3 re-run switch: control = same-day mean, no band / ATR cell
            self.cm_day = C.groupby("d").r.mean(); print("[V3-SWITCH] HBook.adj = ret − same-day mean", flush=True)

    def aq(self, ix): return np.searchsorted(self.qs, self.atrp[ix])

    def ret(self, ix): return trail_many(self.o, self.h, self.l, self.c, self.atrp, np.asarray(ix, np.int64), self.ends_of) * 100

    def ret_fixed(self, ix, tr=0.25): return trail_fixed(self.o, self.h, self.l, self.c, np.asarray(ix, np.int64), self.ends_of, tr) * 100

    def adj(self, ix):
        ix = np.asarray(ix, np.int64)
        if getattr(self, "cm_day", None) is not None:
            return self.ret(ix) - self.cm_day.reindex(self.D[ix]).to_numpy()
        return self.ret(ix) - self.cm.reindex(pd.MultiIndex.from_arrays([self.D[ix], self.band[ix], self.aq(ix)])).to_numpy()
