"""Protocol v2 measuring unit (2026-10-26, after the external review the user pasted). Changes vs hbook.HBook:

1. TRAIL — the stop is tested against the trail from the peak of bars BEFORE the current one; the peak is raised after the
   test (no same-bar high→low ordering assumption). Measured impact on the 2004-21 edge book: 0.04 % of trades, ≤ 0.02 pp.
2. CONTROL — the full opportunity set: the cell mean (date × price band × ATR quintile) over EVERY eligible bar, not a
   1-in-40 sample (the sample left a median of 4 controls per cell, 60 % of cells < 5). Name: "excess vs matched opportunity set".
3. EMBARGO — windows are separated by 61 bars of outcome horizon: an event is assigned to a window only if its whole 60-bar
   path ends inside that window (purge), so MINE / VERIFY / HOLDOUT outcomes never overlap.
4. INFERENCE — day sums resampled with a stationary block bootstrap (mean block 20 trading days) on the calendar of event days;
   the plain day-clustered bound is reported next to it, the BLOCK bound decides.
5. VERDICT — SUPPORTED needs, besides mean ≥ +0.5 / bound > 0 / ≥ 12 of 18 years: VERIFY sign = MINE sign, ≥ 200 unique days,
   ≥ 100 tickers, no single year > 25 % of the summed yearly edge, and it reports median year, worst 3-year block, worst year.
   k is read against the global ledger (research_out/LEDGER.md) — the study's own k is the minimum, not the family size.
Secondary horizons (5 / 10 / 20 bar adj) are separate sealed estimands; Book.adj stays the canonical scale."""
import os, sys
import numpy as np, pandas as pd
from numba import njit
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "hist_1d_v1"))
from hbook import HBook, S_                                                      # noqa: E402


@njit(cache=False)
def trail_v2(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan); xb = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan; q = b + 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S; q = end - 1
        out[k] = r; xb[k] = q
    return out, xb


@njit(cache=False)
def trail_v2_short(o, h, l, c, atrp, idx, ends_of, S):
    """A1 (2026-11-01): the SHORT mirror of trail_v2. Sell short at open t+1 less S; hard stop 15 % ABOVE the entry; trail =
    clip(12 × ATR%, 15 %, 60 %) above the lowest low seen BEFORE the current bar; 60-bar time stop at the close. Same
    ordering rules as the long side (gap through a stop exits at the open; the trough is lowered after the test).
    Returns the price return of the short (before carry) and the exit bar."""
    out = np.full(len(idx), np.nan); xb = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 - S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); tg = e; hs = e * 1.15; end = min(b + 61, jend); r = np.nan; q = b + 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] >= hs: r = 1 - o[q] * (1 + S) / e; break
            if h[q] >= hs: r = 1 - hs * (1 + S) / e; break
            ts = tg * (1 + tr)
            if q > b + 1 and o[q] >= ts: r = 1 - o[q] * (1 + S) / e; break
            if h[q] >= ts: r = 1 - ts * (1 + S) / e; break
            tg = min(tg, l[q])
        if r != r: r = 1 - c[end - 1] * (1 + S) / e; q = end - 1
        out[k] = r; xb[k] = q
    return out, xb


# short carry (A1): borrow + the dividends a short pays, per calendar year of holding. Assumptions, not data:
SHORT_GC = 0.03          # general-collateral borrow fee
SHORT_HTB = 0.20         # hard-to-borrow proxy: close < $15 or 20-day dollar volume < $10 M
SHORT_DIV = 0.015        # average dividend yield the short pays (flat — the bars are not dividend-adjusted)


class Book2(HBook):
    def __init__(self, seed=20261124, first="2004-01-02", last="2021-09-30", ended_ok=False, **kw):
        super().__init__(seed=seed, first=first, last=last, **kw)
        if ended_ok:
            # Protocol v2.1 (DELIST_V1, 2026-10-30): a series that ENDS more than 10 sessions before the frame's last date (delisting,
            # rename, deal) keeps its last-60-bar signals; the trade exits at the last known close (trail_v2 already does that).
            # Series still trading at the data end stay right-censored (61 bars ahead required).
            from hbook import russell_recon_days
            n = self.n; idx = np.arange(n); days = np.unique(self.D)
            last_i = self.ends_of - 1; gap = len(days) - 1 - np.searchsorted(days, self.D[last_i])
            ended = gap > 10
            recon = np.isin(self.D, [str(x) for x in russell_recon_days(2003, max(2021, int(last[:4])))])
            self.ok = self.liq & (self.D >= first) & (self.D <= last) & ~recon & ~self.bad_window & \
                      ((idx + 61 < self.ends_of) | (ended & (idx + 1 < self.ends_of)))
            self.protocol = "v2.1"
        else:
            self.protocol = "v2"
        el = np.flatnonzero(self.ok); r, _ = trail_v2(self.o, self.h, self.l, self.c, self.atrp, el.astype(np.int64), self.ends_of, S_)
        self.R2 = np.full(self.n, np.nan); self.R2[el] = r * 100
        C = pd.DataFrame({"d": self.D[el], "b": self.band[el], "q": self.aq(el), "r": self.R2[el]})
        self.cm2 = C.groupby(["d", "b", "q"]).r.mean(); self.cn2 = C.groupby(["d", "b", "q"]).size()
        self.A2 = np.full(self.n, np.nan)
        self.A2[el] = self.R2[el] - self.cm2.reindex(pd.MultiIndex.from_arrays([self.D[el], self.band[el], self.aq(el)])).to_numpy()
        if os.environ.get("PROTOCOL_V3") == "1":                         # v3 re-run switch (2026-11-08): A2 → market-excess M2
            self.A2_v2 = self.A2; self.A2 = day_demean(self.R2, self.D, self.ok & np.isfinite(self.R2)); self.A2[~self.ok] = np.nan
            print("[V3-SWITCH] Book2.A2 = R2 − same-day mean (market-excess)", flush=True)
        # exit date of the 60-bar horizon (for the embargo): the bar 60 after entry, capped at the series end
        self.horizon_end = self.D[np.minimum(np.arange(self.n) + 61, self.ends_of) - 1]

    def short_book(self):
        """A1: SHORT outcome on every eligible bar. RS2 = short return after costs (S both sides) and carry (borrow + dividend,
        per calendar day held); AS2 = RS2 − the mean RS2 of the same date × price band × ATR-quintile cell (the matched
        opportunity set shorted). Sets self.RS2, self.AS2, self.short_exit. Computed on demand (~same cost as the long side)."""
        if getattr(self, "AS2", None) is not None:
            return self
        el = np.flatnonzero(self.ok)
        r, xb = trail_v2_short(self.o, self.h, self.l, self.c, self.atrp, el.astype(np.int64), self.ends_of, S_)
        dvol = self.c * self.B.avg_vol_20d.to_numpy(float)
        htb = (self.c_px < 15) | (dvol < 10e6)          # as-traded price (2026-12-17)
        days = (pd.to_datetime(pd.Series(self.D[np.maximum(xb, 0)])) - pd.to_datetime(pd.Series(self.D[el]))).dt.days.to_numpy()
        carry = (np.where(htb[el], SHORT_HTB, SHORT_GC) + SHORT_DIV) * np.maximum(days, 1) / 365.0
        self.RS2 = np.full(self.n, np.nan); self.RS2[el] = (r - carry) * 100
        self.short_exit = np.full(self.n, -1); self.short_exit[el] = xb
        C = pd.DataFrame({"d": self.D[el], "b": self.band[el], "q": self.aq(el), "r": self.RS2[el]})
        cm = C.groupby(["d", "b", "q"]).r.mean()
        self.AS2 = np.full(self.n, np.nan)
        self.AS2[el] = self.RS2[el] - cm.reindex(pd.MultiIndex.from_arrays([self.D[el], self.band[el], self.aq(el)])).to_numpy()
        self.short_htb = htb
        return self

    def market_excess(self):
        """Protocol v3: M2 = R2 (Book exit, raw %) minus the same-day mean R2 of all eligible bars (no band / ATR matching)."""
        if getattr(self, "M2", None) is None:
            self.M2 = day_demean(self.R2, self.D, self.ok & np.isfinite(self.R2))
        return self.M2

    def in_window(self, ix, lo, hi):
        """purged assignment: event date >= lo and its full 60-bar horizon ends <= hi."""
        ix = np.asarray(ix, np.int64); return (self.D[ix] >= lo) & (self.horizon_end[ix] <= hi)


def block_bound(x, d, alpha, side=+1, mb=20, nb=5000, seed=20261124):
    """stationary block bootstrap over the calendar of event days (day sums), one-sided bound at alpha."""
    rng = np.random.default_rng(seed); days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    n = len(days); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st + np.arange(k)) % n; i += k
        out[b] = s[idx].sum() / w[idx].sum()
    return float(np.percentile(out, 100 * alpha if side > 0 else 100 * (1 - alpha)))


def day_bound(x, d, alpha, side=+1, nb=5000, seed=20261124):
    rng = np.random.default_rng(seed); days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    I = rng.integers(0, len(days), (nb, len(days))); bb = s[I].sum(1) / w[I].sum(1)
    return float(np.percentile(bb, 100 * alpha if side > 0 else 100 * (1 - alpha)))


def verdict_v2(x, d, tk, alpha, mine_sign=None, side=+1):
    """Protocol v2 verdict for a mean-of-events claim with the claimed side (+1 booster / edge, −1 veto)."""
    x = np.asarray(x, float); m = np.isfinite(x); x, d, tk = x[m], np.asarray(d)[m], np.asarray(tk)[m]
    y = d.astype("U4"); yy = pd.Series(x).groupby(y).mean(); ys = pd.Series(x).groupby(y).sum()
    mean = float(x.mean()); bb = block_bound(x, d, alpha, side); db = day_bound(x, d, alpha, side)
    share_max = float((side * ys).clip(lower=0).max() / max((side * ys).clip(lower=0).sum(), 1e-9))
    blk3 = pd.Series(yy.values).rolling(3).mean(); n_days = len(np.unique(d)); n_tk = len(np.unique(tk))
    rec = {"n": int(len(x)), "mean": round(mean, 3), "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_sign": f"{int((side * yy > 0).sum())}/{len(yy)}",
           "median_year": round(float(yy.median()), 3), "worst_year": round(float((yy if side > 0 else -yy).min() * side), 3),
           "worst_3yr_block": round(float((blk3 if side > 0 else -blk3).min() * side), 3) if len(yy) >= 3 else None,
           "max_year_share": round(share_max, 3), "unique_days": n_days, "tickers": n_tk}
    if os.environ.get("PROTOCOL_V3") == "1":                             # v3 re-run switch: +0.19, no years / era / share requirement
        ok = side * mean >= BAR_V3 and side * bb > 0 and n_days >= 200 and n_tk >= 100
        rec["verdict"] = "SUPPORTED" if ok else ("WEAK" if (side * mean >= BAR_V3 / 2 and side * db > 0) else "NULL"); rec["protocol"] = "v3"
        print(f"[V3-VERDICT] mean {mean:+.3f} bb {bb:+.3f} → {rec['verdict']}", flush=True)
        return rec
    ok = (side * mean >= 0.5 and side * bb > 0 and int((side * yy > 0).sum()) >= 12 and n_days >= 200 and n_tk >= 100 and share_max <= 0.25
          and (mine_sign is None or np.sign(mine_sign) == side))
    rec["verdict"] = "SUPPORTED" if ok else ("WEAK" if (side * mean >= 0.3 and side * db > 0) else "NULL")
    return rec


# ── Protocol v3 (2026-11-08, user: "A2 ise Secvale rom zrda davinaxot · zRvari 0.19 · epoqebi ar mokla, vicodet sad muSaobda") ──
# RAW return is shown first; the DECISION uses the return minus the SAME-DAY average of all eligible bars (market-excess M — no
# price-band / ATR matching, so a signal that picks volatile stocks keeps that); A2 (matched cell) stays as a descriptive column.
# Bar +0.19 pp; eras are REPORTED (where it worked), never required; one-year dominance is a flag, not a kill.
ERAS = (("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"),
        ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2099-12-31"))
BAR_V3 = 0.19


def day_demean(x, d, base_mask):
    """x minus the same-day mean of x over base_mask rows (market-excess). x, d (dates / day ints), base_mask: row-aligned arrays."""
    x = np.asarray(x, float); d = np.asarray(d); m = np.asarray(base_mask, bool) & np.isfinite(x)
    cm = pd.Series(x[m]).groupby(d[m]).mean()
    return x - pd.Series(d).map(cm).to_numpy(float)


def verdict_v3(raw, mkt, d, tk, alpha, side=+1, bar=BAR_V3, a2=None):
    """Protocol v3 verdict for one arm. raw = plain % return of each event, mkt = raw minus the same-day market average (decides),
    a2 = matched-cell excess (descriptive, optional); d = event dates (YYYY-MM-DD), tk = tickers."""
    raw = np.asarray(raw, float); mkt = np.asarray(mkt, float); d = np.asarray(d).astype(str); tk = np.asarray(tk)
    k = np.isfinite(mkt) & np.isfinite(raw); raw, mkt, d, tk = raw[k], mkt[k], d[k], tk[k]
    a2 = None if a2 is None else np.asarray(a2, float)[k]
    if len(mkt) < 20:
        return {"n": int(len(mkt)), "verdict": "NULL", "note": "fewer than 20 events"}
    mean = float(mkt.mean()); bb = block_bound(mkt, d, alpha, side); db = day_bound(mkt, d, alpha, side)
    y = d.astype("U4"); yy = pd.Series(mkt).groupby(y).mean(); ys = pd.Series(mkt).groupby(y).sum()
    share = float((side * ys).clip(lower=0).max() / max((side * ys).clip(lower=0).sum(), 1e-9))
    eras = []
    for name, lo, hi in ERAS:
        m = (d >= lo) & (d <= hi)
        if m.sum() < 20 or len(np.unique(d[m])) < 10:
            eras.append({"era": name, "n": int(m.sum())}); continue
        e_db = day_bound(mkt[m], d[m], 0.05, side); e = float(mkt[m].mean())
        eras.append({"era": name, "n": int(m.sum()), "days": int(len(np.unique(d[m]))), "mkt": round(e, 3), "raw": round(float(raw[m].mean()), 3),
                     "raw_median": round(float(np.median(raw[m])), 3), "up": round(float((raw[m] > 0).mean() * 100), 1),
                     "state": "works" if side * e > 0 and side * e_db > 0 else ("against" if side * e < 0 and side * day_bound(mkt[m], d[m], 0.05, -side) < 0 else "flat")})
    n_days, n_tk = len(np.unique(d)), len(np.unique(tk))
    ok = side * mean >= bar and side * bb > 0 and n_days >= 200 and n_tk >= 100
    v = "SUPPORTED" if ok else ("WEAK" if side * mean >= bar / 2 and side * db > 0 else "NULL")
    works = [e["era"] for e in eras if e.get("state") == "works"]; against = [e["era"] for e in eras if e.get("state") == "against"]
    return {"n": int(len(mkt)), "days": n_days, "tickers": n_tk,
            "raw_mean": round(float(raw.mean()), 3), "raw_median": round(float(np.median(raw)), 3), "up": round(float((raw > 0).mean() * 100), 1),
            "mkt_mean": round(mean, 3), "mkt_median": round(float(np.median(mkt)), 3), "a2_mean": None if a2 is None else round(float(np.nanmean(a2)), 3),
            "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_sign": f"{int((side * yy > 0).sum())}/{len(yy)}",
            "max_year_share": round(share, 3), "eras": eras, "works_in": works, "against_in": against,
            "flags": [f for f, c in (("one year > 25 % of the edge", share > 0.25), ("works only in some eras", bool(works) and bool(against or len(works) < len([e for e in eras if 'mkt' in e])))) if c],
            "verdict": v + (f" (eras: {', '.join(works)})" if v != "NULL" and works and len(works) < len([e for e in eras if 'mkt' in e]) else "")}


STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


class Book21(Book2):
    """Protocol v2.1 measuring unit (from 2026-10-30, user-approved after DELIST_V1): Book2 on the RENAME-STITCHED frame
    (delist_v1/stitch.py: 1,056 renames joined, e.g. FB → META~1, indicators recomputed) + ended-series signals with last-quote exit.
    `ticker` is the chain id (the root series), `series` the original series id, `sym` the raw symbol of the day.
    Join external data on (sym, d) with `rows_of("sym", ...)` — a raw symbol is unique per day.
    Use this for every NEW study; Book2 stays for reproducing studies sealed before 2026-10-30.
    PRICE BASIS (2026-12-17, SPLIT_FILTER_AUDIT): the $8 floor and the $21 / $89 bands use the AS-TRADED close (hbook.py,
    traded_price.py). Studies sealed before 2026-12-17 are reproduced with price_basis="adjusted" (or env BOOK_PRICE_BASIS=adjusted)."""
    def __init__(self, *a, hist=STITCHED, cols=(), **kw):
        super().__init__(*a, ended_ok=True, hist=hist, cols=tuple(cols) + (("series",) if hist == STITCHED else ()), **kw)

    def rows_of(self, by, keys, dates):
        """frame row index for (key, date) pairs; by = 'sym' | 'series' | 'ticker'; −1 where absent."""
        col = self.B[by].to_numpy() if by != "ticker" else self.tk
        pos = pd.Series(np.arange(self.n), index=pd.MultiIndex.from_arrays([col, self.D]))
        pos = pos[~pos.index.duplicated()]
        v = pos.reindex(pd.MultiIndex.from_arrays([np.asarray(keys), np.asarray(dates).astype(str)])).to_numpy()
        return np.where(np.isfinite(v), v, -1).astype(np.int64)
