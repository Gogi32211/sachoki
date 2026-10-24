"""brain/expectation.py — what each setup SHOULD produce under the Brain's OWN live exit (2026-10-24).

Why: the Brain stored no per-trade expectation, so 11 closed losses could not be read against anything. This module
replays every historical Edge-board fire of a setup through the exact mechanics the paper book uses and stores the
outcome distribution, so the live path can ask "where does this realized result sit?" cheaply.

THE BRAIN'S LIVE EXIT (read from brain/live.py auto_take/auto_close, brain/pending.py check_fills, brain/spine.py):
  decision  after the close of fire bar D: P = close[D]; swing = min(low[D-14..D]);
            stop = max(min(swing*0.995, P*0.96), P*0.85) if 0<swing<P else P*0.85   (spine.decide, fixed price)
  entry     PULLBACK: first bar q in D+1..D+5 with low[q] <= low[D] AND close[q] > open[q] -> enter at close[q];
            none in 5 bars -> order expires, never bought (pending.check_fills)
  exit      walk bars after q (auto_close): low <= stop -> exit AT stop (structural, checked first); peak = max(peak, high);
            low <= peak*(1-trail) -> exit AT that level, trail = clip(12*ATR14/close on the entry bar q, 15%, 60%);
            60th bar -> exit at its close. No costs; gap-blind (a gap through a level is still filled at the level).
THE RESEARCH BOOK EXIT (research_out/udn_confirm_v1/common.py trail_many) — DOES NOT MATCH:
  entry open[D+1]+15bp (immediate, no pullback) · 15% hard stop from entry (not structural) · trail ATR% taken on D ·
  gap-aware (opens through a level exit at the open) · 15bp out.
So expectations are computed under the Brain's exit ("literal" = exactly what journal.close_position will record) and,
as a sensitivity, the same rules made gap-aware with 15bp each side ("costed"). The Book-exit mean of the same fires is
stored as `book_mean` so the size of the mismatch is visible.

Not modelled (documented, not hidden): brain.gates vetoes/multipliers, the portfolio envelope, the Opus decider, fires
that reach the Brain one bar late (max_age=1), the close>=5 price filter on the swing-low query, stop rounding to cents.

CLI (from backend/):  .venv/bin/python -m brain.expectation build [--refresh-fires]  -> data/brain_expectations.json
                      (fires auto-rebuild from edge_replay when the cache lags the DB by > 7 days)
                      .venv/bin/python -m brain.expectation show g3abs
Live use:  from brain.expectation import expect, pctile
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import time
from functools import lru_cache

import numpy as np

_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(_DIR))
CACHE = os.path.join(ROOT, "data", "brain_expectations.json")
FIRES_RESEARCH = os.path.join(ROOT, "research_out", "udn_confirm_v1", "edge_fires.parquet")
FIRES_OWN = os.path.join(ROOT, "data", "brain_edge_fires.parquet")
FIRST = "2021-10-04"
S_ = 0.0015                       # 15bp per side (research Book convention)
EXPIRE_BARS = 5                   # pending.EXPIRE_BARS
MAXHOLD = 60                      # auto_close maxhold
ATR_K, TRAIL_LO, TRAIL_HI = 12.0, 0.15, 0.60
HARD_STOP, MIN_STOP = 0.15, 0.04  # spine.HARD_STOP / MIN_STOP
SWING_N = 15                      # live.run_universe: min(low) over rn<=15
GRID = np.linspace(0, 100, 201)   # stored quantile grid (percent points)

# reason codes returned by the kernels
R_CENS, R_STOP, R_TRAIL, R_TIME, R_OPEN = 0, 1, 2, 3, 4
_log_t0 = time.time()


def log(*a):
    print(f"[{time.time() - _log_t0:5.0f}s]", *a, flush=True)


# ───────────────────────────── kernels ─────────────────────────────
try:
    from numba import njit
except Exception:                                    # pragma: no cover - numba is in the venv
    def njit(*a, **k):
        def w(f):
            return f
        return w if not (a and callable(a[0])) else a[0]


@njit(cache=False)
def brain_sim(o, h, l, c, atrp, starts_of, ends_of, idx, below_in, stop_in, mode, gap_aware, cost):
    """Brain policy for fire bars idx.
    mode 0 = pullback entry (close of first dip-and-reclaim bar in D+1..D+5), mode 1 = enter open[D+1] (shadow),
    mode 2 = enter close[D] (the pre-pullback direct entries in the journal: opened on the fire bar at its close).
    below_in / stop_in: NaN -> derive (low[D] / structural stop from the decision close); else use the given level.
    gap_aware=False reproduces auto_close exactly; True exits at the open when it gaps through a level. cost per side.
    Returns filled(-1 unresolved, 0 expired, 1 filled), qbar, entry, stop, ret%, hold, reason, last_bar_index."""
    n = len(idx)
    filled = np.full(n, -1, np.int64); qb = np.full(n, -1, np.int64); ent = np.full(n, np.nan)
    stp = np.full(n, np.nan); ret = np.full(n, np.nan); hold = np.zeros(n, np.int64); why = np.zeros(n, np.int64)
    for k in range(n):
        b = idx[k]
        if b < 0:
            continue
        jend = ends_of[b]; s0 = starts_of[b]
        P = c[b]
        st = stop_in[k]
        if not (st == st):
            sw = 1e300
            for j in range(max(s0, b - 14), b + 1):
                if l[j] < sw:
                    sw = l[j]
            if 0 < sw < P:
                st = max(min(sw * 0.995, P * (1 - 0.04)), P * (1 - 0.15))
            else:
                st = P * (1 - 0.15)
        stp[k] = st
        bl = below_in[k]
        if not (bl == bl):
            bl = l[b]
        q = -1
        if mode == 0:
            m = 0
            for j in range(b + 1, min(b + 1 + 5, jend)):
                m += 1
                if l[j] <= bl and c[j] > o[j]:
                    q = j
                    break
            if q < 0:
                filled[k] = 0 if m >= 5 else -1
                continue
            E = c[q]
        elif mode == 1:
            if b + 1 >= jend:
                continue
            q = b + 1
            E = o[q]
        else:                                         # mode 2: direct entry at the fire bar's own close
            q = b
            E = c[q]
        if not (E > 0):
            continue
        filled[k] = 1; qb[k] = q; ent[k] = E
        tr = atrp[q] * 12.0
        if not (tr == tr):
            tr = 0.25                                 # auto_close fallback `trail`
        tr = min(max(tr, 0.15), 0.60)
        Ec = E * (1 + cost)
        # mode 1 enters at the OPEN of bar q, so bar q itself is held; mode 0 enters at the close of q
        r0 = q if mode == 1 else q + 1
        pk = E; x = np.nan; rs = 0; i = 0
        for r in range(r0, jend):
            i += 1
            if gap_aware and (mode == 0 or r > q):     # mode 1 bought bar q's open: no gap on q itself
                if o[r] <= st:
                    x = o[r]; rs = 1; break
                if o[r] <= pk * (1 - tr):
                    x = o[r]; rs = 2; break
            if l[r] <= st:
                x = st; rs = 1; break
            if h[r] > pk:
                pk = h[r]
            ts = pk * (1 - tr)
            if l[r] <= ts:
                x = ts; rs = 2; break
            if i >= 60:
                x = c[r]; rs = 3; break
        hold[k] = i
        if rs == 0:                                   # data ended first: mark to market, flag open
            if i > 0:
                ret[k] = (c[min(r0 + i - 1, jend - 1)] / Ec - 1 - cost) * 100
            why[k] = 4
        else:
            ret[k] = (x / Ec - 1 - cost) * 100
            why[k] = rs
    return filled, qb, ent, stp, ret, hold, why


@njit(cache=False)
def book_ret(o, h, l, c, atrp, idx, ends_of, H):
    """research_out/udn_confirm_v1/common.py trail_many, with the 60-bar horizon generalised to H (H=60 = identical)."""
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]
        if b < 0:
            continue
        jend = ends_of[b]
        if b + 1 >= jend:
            continue
        e = o[b + 1] * (1 + 0.0015)
        if not (e > 0):
            continue
        tr = atrp[b] * 12.0
        if not (tr == tr):
            continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + H + 1, jend); r = np.nan
        if end < b + H + 1:                            # immature at H -> NaN (right-edge censoring)
            continue
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd:
                r = o[q] / e - 1 - 0.0015; break
            if l[q] <= hd:
                r = -0.15 - 0.0015; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts:
                r = o[q] / e - 1 - 0.0015; break
            if l[q] <= ts:
                r = ts / e - 1 - 0.0015; break
        if r != r:
            r = c[end - 1] / e - 1 - 0.0015
        out[k] = r * 100
    return out


# ───────────────────────────── data ─────────────────────────────
class Bars:
    """One row per ticker-day (universe priority, no index) from 2021-06-01 — the research Book's frame."""

    def __init__(self):
        import duckdb
        import pandas as pd
        sys.path.insert(0, os.path.join(ROOT, "backend"))
        from studio.paths import db_path
        from studio.db import UNIVERSE_PRIORITY_SQL as U
        a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr,
                avg_vol_20d av FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf()
        a.close()
        self.B = B; n = self.n = len(B)
        tk = self.tk = B.ticker.to_numpy(); self.D = B.d.to_numpy().astype(str)
        starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
        self.starts, self.ends = starts, ends
        self.ends_of = np.repeat(ends, ends - starts).astype(np.int64)
        self.starts_of = np.repeat(starts, ends - starts).astype(np.int64)
        self.o, self.h, self.l, self.c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr"))
        with np.errstate(divide="ignore", invalid="ignore"):
            self.atrp = atr / self.c
        self.av = B.av.to_numpy(float)
        self.band = np.where(self.c >= 89, 2, np.where(self.c >= 21, 1, 0))
        self.pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, self.D]))
        self.max_date = str(B.d.max())

    def index_of(self, tickers, dates) -> np.ndarray:
        import pandas as pd
        i = self.pos.reindex(pd.MultiIndex.from_arrays([np.asarray(tickers), np.asarray(dates)])).to_numpy()
        return np.where(np.isfinite(i), i, -1).astype(np.int64)

    def first_after(self, ticker: str, date: str) -> int:
        """index of the ticker's first bar strictly after `date` (-1 if none)."""
        try:
            s = self.pos.loc[ticker]
        except KeyError:
            return -1
        ds = s.index.to_numpy().astype(str)
        j = np.searchsorted(ds, date[:10], side="right")
        return int(s.iloc[j]) if j < len(ds) else -1

    def last_on_or_before(self, ticker: str, date: str) -> int:
        try:
            s = self.pos.loc[ticker]
        except KeyError:
            return -1
        ds = s.index.to_numpy().astype(str)
        j = np.searchsorted(ds, date[:10], side="right") - 1
        return int(s.iloc[j]) if j >= 0 else -1


def fires(max_age_days: int = 7, rebuild: bool = False, db_max: str | None = None):
    """Edge-board fire-days (ticker, d, codes). Uses the newest of data/brain_edge_fires.parquet and the research cache;
    rebuilds from edge_replay (heavy: ~2 min, several GB) when rebuild=True, when no cache exists, or when the newest
    cache lags db_max by more than max_age_days calendar days."""
    import pandas as pd
    cands = [p for p in (FIRES_OWN, FIRES_RESEARCH) if os.path.exists(p)]
    best = None
    for p in cands:
        F = pd.read_parquet(p)
        if best is None or F.d.max() > best[1].d.max():
            best = (p, F)
    stale = False
    if best is not None and db_max:
        lag = (dt.date.fromisoformat(db_max[:10]) - dt.date.fromisoformat(str(best[1].d.max())[:10])).days
        stale = lag > max_age_days
    if best is not None and not rebuild and not stale:
        return best[1], best[0]
    log("rebuilding Edge-board fires from edge_replay (heavy)")
    import edge_replay as ER
    grp, as_of = ER._frame(60, 3_000_000)
    rows = []
    for tk, g in grp.items():
        for d, codes in ER._edges_from_group(g).items():
            if codes:
                rows.append((tk, str(d)[:10], " ".join(codes)))
    ER._CACHE.clear(); del grp
    F = pd.DataFrame(rows, columns=["ticker", "d", "codes"]); F.to_parquet(FIRES_OWN)
    return F, FIRES_OWN


def setup_codes() -> dict:
    """{registry edge id: {"codes": [display codes], "col", "date", "tier", "title"}} for the Brain's live signal edges."""
    import edge_replay as er
    from .live import er_registry_cols
    col2codes: dict = {}
    for code, col in er.DISPLAY_SETUPS + getattr(er, "MINED_DISPLAY", []):
        col2codes.setdefault(col, []).append(code)
    out = {}
    for e in er_registry_cols():
        out[e["id"]] = {"codes": col2codes.get(e.get("col"), []), "col": e.get("col"), "date": e.get("date"),
                        "tier": e.get("tier"), "title": e.get("title")}
    return out


def fire_index(F, codes: list) -> tuple:
    """(tickers, dates) arrays of fires carrying any of `codes`."""
    if not codes:
        return np.array([], dtype=object), np.array([], dtype=object)
    cs = set(codes)

    def _toks(s):                     # "WSH🔎💥" (edge_replay._collapse_codes) -> WSH, WSH🔎, WSH💥
        out = set()
        for c in s.split():
            out.add(c)
            if c.startswith("WSH") and c != "WSH":
                out.update(["WSH"] + [f"WSH{q}" for q in ("🔎", "💥") if q in c])
        return out
    m = np.fromiter((bool(cs & _toks(s)) for s in F.codes.to_numpy()), bool, len(F))
    return F.ticker.to_numpy()[m], F.d.to_numpy()[m].astype(str)


def _q(x, p):
    return round(float(np.percentile(x, p)), 3) if len(x) else None


def _stats(ret, hold, why):
    m = np.isfinite(ret) & (why != R_OPEN) & (why != R_CENS)
    r, hd, w = ret[m], hold[m], why[m]
    if not len(r):
        return {"n": 0}
    return {"n": int(len(r)), "mean": round(float(r.mean()), 3), "median": _q(r, 50), "p25": _q(r, 25), "p75": _q(r, 75),
            "win": round(float((r > 0).mean()), 4), "stop_prob": round(float((w == R_STOP).mean()), 4),
            "trail_prob": round(float((w == R_TRAIL).mean()), 4), "time_prob": round(float((w == R_TIME).mean()), 4),
            "median_hold": float(np.median(hd))}


def build(verbose: bool = True, refresh_fires: bool = False) -> dict:
    """Replay every fire of every live setup through the Brain's exit; write CACHE."""
    t0 = time.time()
    Bk = Bars(); log("bars", Bk.n, "max", Bk.max_date)
    F, fsrc = fires(rebuild=refresh_fires, db_max=Bk.max_date); log("fires", len(F), "from", os.path.relpath(fsrc, ROOT), "max d", F.d.max())
    from qlib_lab.combo_lab.search_v2 import russell_recon_days
    recon = set(str(x) for x in russell_recon_days(2021, 2027))
    liq = (Bk.c >= 5) & (Bk.c * Bk.av >= 3e6) & np.isfinite(Bk.atrp)
    SC = setup_codes()
    out = {}
    for sid, meta in SC.items():
        tks, ds = fire_index(F, meta["codes"])
        rec = {"codes": meta["codes"], "registered": meta["date"], "tier": meta["tier"], "title": meta["title"]}
        if not len(tks):
            rec["n"] = 0; rec["note"] = "no Edge-board fires for this setup's col (mined/no display code)"
            out[sid] = rec; continue
        ix = Bk.index_of(tks, ds)
        ix = ix[ix >= 0]
        # mature only: the whole 5-bar fill window + 60-bar hold is observable (else quick stop-outs of recent fires
        # would be counted while their still-open siblings are not — right-edge censoring)
        ix = np.unique(ix[liq[ix] & (Bk.D[ix] >= FIRST) & ~np.isin(Bk.D[ix], list(recon))
                          & (ix + EXPIRE_BARS + MAXHOLD + 1 < Bk.ends_of[ix])])
        nan = np.full(len(ix), np.nan)
        fl, qb, en, st, rl, hl, wl = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, nan, 0, False, 0.0)
        _, _, _, _, rc, hc, wc = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, nan, 0, True, S_)
        from . import policy
        if policy.book_equal():
            # 📏 live policy since 2026-10-26 (brain/policy.py): a reclaim closing at/below the structural stop is no trade;
            # the exit is a hard 15 % stop from the fill (+ the same trail / 60 bars), gap-aware like auto_close now is
            inval = (fl == 1) & (en <= st)
            fl = np.where(inval, 0, fl)
            stB = np.where(np.isfinite(en), en * (1 - policy.HARD_STOP), np.nan)
            _, _, _, _, rl, hl, wl = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, stB, 0, True, 0.0)
            _, _, _, _, rc, hc, wc = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, stB, 0, True, S_)
            st = stB
        _, _, en1, _, r1, h1, w1 = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, nan, 1, False, 0.0)
        bk = book_ret(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, ix, Bk.ends_of, 60)
        resolved = fl >= 0
        done = (fl == 1) & np.isfinite(rl) & (wl != R_OPEN)
        unf = (fl == 0) & np.isfinite(r1) & (w1 != R_OPEN)
        lit = _stats(np.where(done, rl, np.nan), hl, wl)
        rec.update(lit)
        rec["window"] = [min(Bk.D[ix[done]]), max(Bk.D[ix[done]])] if done.any() else None
        rec["n_fires"] = int(len(ix))
        rec["fill_rate"] = round(float((fl[resolved] == 1).mean()), 4) if resolved.any() else None
        rec["n_resolved"] = int(resolved.sum())
        rec["costed"] = _stats(np.where(done, rc, np.nan), hc, wc)
        rec["shadow_unfilled_next_open"] = _stats(np.where(unf, r1, np.nan), h1, w1)
        rec["filled_same_fires_next_open"] = _stats(np.where(done & np.isfinite(r1), r1, np.nan), h1, w1)
        alln = resolved & np.isfinite(r1) & (w1 != R_OPEN)      # immediate entry on EVERY resolved fire, same exit
        rec["all_fires_next_open"] = _stats(np.where(alln, r1, np.nan), h1, w1)
        r1a = r1[alln]
        rec["grid_next_open"] = [round(float(v), 3) for v in np.percentile(r1a, GRID)] if len(r1a) >= 20 else None
        _, _, _, _, r2, h2, w2 = brain_sim(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, ix, nan, nan, 2, False, 0.0)
        all2 = np.isfinite(r2) & (w2 != R_OPEN)
        rec["all_fires_close_D"] = _stats(np.where(all2, r2, np.nan), h2, w2)
        rec["grid_close_D"] = [round(float(v), 3) for v in np.percentile(r2[all2], GRID)] if all2.sum() >= 20 else None
        bb = bk[np.isfinite(bk)]
        rec["book_mean"] = round(float(bb.mean()), 3) if len(bb) else None
        rec["book_n"] = int(len(bb))
        nb1 = ix[done] + 1
        disc = en[done] / (Bk.o[nb1] * (1 + S_)) - 1
        rec["entry_vs_open1_15bp_median_pct"] = round(float(np.median(disc) * 100), 3) if len(disc) else None
        rec["entry_below_stop_rate"] = round(float((en[done] < st[done]).mean()), 4) if done.any() else None
        r = rl[done]
        rec["grid"] = [round(float(v), 3) for v in np.percentile(r, GRID)] if len(r) >= 20 else None
        yrs = Bk.D[ix[done]].astype("U4")
        rec["by_year_mean"] = {y: round(float(r[yrs == y].mean()), 3) for y in sorted(set(yrs))}
        out[sid] = rec
        if verbose:
            log(f"{sid:28s} n={rec.get('n', 0):6d} fill={rec['fill_rate']} med={rec.get('median')} mean={rec.get('mean')} "
                f"stop={rec.get('stop_prob')} book={rec['book_mean']}")
    doc = {"built": dt.datetime.now().isoformat(timespec="seconds"), "bars_max_date": Bk.max_date,
           "fires_source": os.path.relpath(fsrc, ROOT), "fires_max_date": str(F.d.max()),
           "policy": __import__("brain.policy", fromlist=["MODE"]).MODE,
           "exit": "brain-literal (see policy; book_equal = hard 15 % stop from the fill): pullback close entry (low<=low[D] & green within D+1..D+5), structural stop "
                   "max(min(swing15*0.995,P*0.96),P*0.85) from close[D], trail clip(12*ATR%[entry],15,60) from peak, 60 bars, "
                   "gap-blind, no costs (= journal mechanics)",
           "costed": "same rules, gap-aware, 15bp each side",
           "book_mismatch": "research Book (udn_confirm_v1/common.py): entry open[D+1]+15bp, 15% hard stop, ATR% on D, gap-aware, "
                            "15bp out — DIFFERENT from the Brain's exit; book_mean shown for scale only",
           "universe": "close>=5, close*avg_vol_20d>=3e6, finite ATR, signal date>=2021-10-04, Russell recon days excluded; "
                       "gates/portfolio/Opus not applied",
           "secs": round(time.time() - t0, 1), "setups": out}
    tmp = CACHE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(doc, f, indent=1, ensure_ascii=False)
    os.replace(tmp, CACHE)
    _load.cache_clear()
    return doc


# ───────────────────────────── live API ─────────────────────────────
@lru_cache(maxsize=2)
def _load_at(mtime: float) -> dict:
    with open(CACHE) as f:
        return json.load(f)


def _load() -> dict:
    if not os.path.exists(CACHE):
        return {"setups": {}}
    return _load_at(os.path.getmtime(CACHE))


_load.cache_clear = _load_at.cache_clear  # type: ignore[attr-defined]


def expect(setup: str) -> dict | None:
    """{median, p25, p75, mean, stop_prob, median_hold, n, window, fill_rate, win, costed_mean, book_mean} under the
    Brain's literal exit, or None when the setup has no cached distribution."""
    r = _load().get("setups", {}).get(setup)
    if not r or not r.get("n"):
        return None
    return {"median": r.get("median"), "p25": r.get("p25"), "p75": r.get("p75"), "mean": r.get("mean"),
            "stop_prob": r.get("stop_prob"), "median_hold": r.get("median_hold"), "n": r.get("n"),
            "window": r.get("window"), "fill_rate": r.get("fill_rate"), "win": r.get("win"),
            "costed_mean": (r.get("costed") or {}).get("mean"), "book_mean": r.get("book_mean")}


def pctile_from_grid(grid, x: float) -> float | None:
    """Percentile (0-100) of x inside a distribution stored as values at GRID percent points. Monotone non-decreasing
    in x; ties (flat runs of equal values, e.g. many exact −stop exits) get the middle of their probability range."""
    if grid is None or x is None or not np.isfinite(x):
        return None
    g = np.asarray(grid, float)
    p = GRID[: len(g)] if len(g) == len(GRID) else np.linspace(0, 100, len(g))
    if x < g[0]:
        return 0.0
    if x > g[-1]:
        return 100.0
    u, first = np.unique(g, return_index=True)
    last = np.r_[first[1:] - 1, len(g) - 1]
    pm = (p[first] + p[last]) / 2
    if len(u) == 1:
        return float(pm[0])
    return round(float(np.interp(x, u, pm)), 2)


def pctile(setup: str, realized_ret: float, entry: str = "pullback") -> float | None:
    """Percentile (0-100) of a realized return in % (journal convention: (exit/entry-1)*100, no costs) within the setup's
    historical distribution under the same exit. entry="pullback" (the live policy, default), "next_open" (shadow
    entry at open[D+1]) or "close_D" (direct entry at the fire bar's close — how the 11 trades of Jul-Aug 2026 were opened). None when the setup has < 20 historical trades."""
    r = _load().get("setups", {}).get(setup) or {}
    key = {"pullback": "grid", "next_open": "grid_next_open", "close_D": "grid_close_D"}[entry]
    return pctile_from_grid(r.get(key), realized_ret)


if __name__ == "__main__":
    os.chdir(os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "backend"))
    cmd = sys.argv[1] if len(sys.argv) > 1 else "show"
    if cmd == "build":
        d = build(refresh_fires="--refresh-fires" in sys.argv)
        print(json.dumps({"built": d["built"], "n_setups": len(d["setups"]), "secs": d["secs"]}))
    else:
        sid = sys.argv[2] if len(sys.argv) > 2 else None
        print(json.dumps(expect(sid) if sid else {k: expect(k) for k in _load().get("setups", {})}, indent=1))
