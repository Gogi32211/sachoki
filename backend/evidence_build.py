"""⚖️ Evidence-count history store → data/evidence.parquet  (nightly, after the TURN% store).

Same definition as backend/evidence.py::attach_bars (the Superchart row), for the WHOLE universe and
the whole history, so the Ultra column can read an exact 3-bar-window count for the latest bar instead
of the partial floor a screener row can compute on its own. Columns: ticker, date, ev_n (0..8),
ev_ax (letters of the axes present in t-2..t), m_cov (ECHO axis readable on that bar).

Axes: E edge (edge_replay warm-frame masks, DISPLAY_SETUPS) · C CONF (conf_score core if nonzero else
ext, > 0; tickers with ≥ 30 bars, the chart's gate) · A ▽△ 🔻💪 (anatomy_signals.parquet) · M 4H∧1H REV
(mtf_rev_signals.parquet, NULL = not covered) · T 🔄+ ≥ 50 or jump ≥ +25 (turn_pct.parquet, this bar
only) · V volume ≥ 2× prior-20 mean · S w2_sc / w2_spring / wyc_spring / wt_spring or a 25-bar coil
≤ 35 % · Q close > EMA200 and close/SPY > EMA200(ratio).

MEMORY (2026-10-15): the first version pulled all 5.5M rows with the ~250 CONF raw columns into one
frame and was OOM-killed (Killed: 9) inside the nightly while the backend held 12 GB. It now runs in
TICKER CHUNKS end to end: the edge frame (the one unavoidable big object) is built first, reduced to a
set of fire-days and freed; then ~150 tickers at a time are queried, scored and windowed. Every axis is
a per-ticker rolling/row-wise computation, so chunking by whole tickers changes nothing in the result.
Peak ≈ edge frame, then < 1 GB. Read-only inputs, atomic replace.

Descriptive layer (BOTTOM_EVIDENCE_V1): identification + veto, never a direction, never a ranking input.
"""
from __future__ import annotations

import gc
import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); DATA = os.path.join(ROOT, "data")
OUT = os.path.join(DATA, "evidence.parquet")
CHUNK = 150
from studio.paths import db_path                       # noqa: E402
from studio.db import UNIVERSE_PRIORITY_SQL as U       # noqa: E402
from evidence import AXES                               # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
LETTERS = np.array([c for c, _ in AXES])


def _ema(x: np.ndarray, span: int) -> np.ndarray:
    return pd.Series(x).ewm(span=span, adjust=False).mean().to_numpy()


def _edge_hits() -> pd.MultiIndex:
    """(ticker, date) of every Edge-board fire, from the same frame/masks as the Superchart chips."""
    import edge_replay as ER
    grp, as_of = ER._frame(60, 3_000_000)
    hits = []
    for t_, g in grp.items():
        em = ER._edges_from_group(g)
        hits += [(t_, d_) for d_, codes in em.items() if codes]
    log("edges", len(hits), "fire-days; frame as_of", as_of)
    ER._CACHE.clear(); del grp; gc.collect()
    return pd.MultiIndex.from_tuples(hits) if hits else pd.MultiIndex.from_tuples([("", "")])


def _chunk(con, tickers: list, rawsel: str, spym: dict, EH, AN, MCOV, MBOTH, TP) -> pd.DataFrame:
    import conf_score
    ph = ", ".join("?" * len(tickers))
    D = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, volume, atr_14, rsi_14, cci_20,
            coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
            coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp,
            coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt,
            coalesce(CAST(w2_sc AS INT),0)+coalesce(CAST(w2_spring AS INT),0)+coalesce(CAST(wyc_spring AS INT),0)+coalesce(CAST(wt_spring AS INT),0) wy,
            {rawsel}
        FROM bars WHERE universe<>'index' AND ticker IN ({ph})
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""", tickers).fetchdf()
    n = len(D)
    if n == 0:
        return pd.DataFrame(columns=["ticker", "date", "ev_n", "ev_ax", "m_cov"])
    tk = D.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    close = D.close.to_numpy(float); high = D.high.to_numpy(float); low = D.low.to_numpy(float); vol = D.volume.to_numpy(float)
    spyv = np.array([spym.get(d, np.nan) for d in D.d], float)
    per = np.zeros((n, len(AXES)), dtype=bool)
    # C — CONF (conf_score computes its EMAs per ticker internally; chunk = whole tickers)
    try:
        sc, _, ext, _ = conf_score.compute(D, with_ext=True)
        c = np.where(np.asarray(sc) != 0, np.asarray(sc), np.asarray(ext)); per[:, 1] = c > 0
    except Exception as exc:
        log("⚠ CONF chunk failed:", exc)
    for s, e in zip(starts, ends):
        if e - s < 30:
            per[s:e, 1] = False
    # V, S, Q — per ticker
    for s, e in zip(starts, ends):
        c_ = close[s:e]; h_ = high[s:e]; l_ = low[s:e]; v_ = vol[s:e]; m = e - s
        if m >= 21:
            cs = np.cumsum(np.nan_to_num(v_)); prev20 = (cs[20:] - cs[:-20]) / 20.0
            per[s + 20:e, 5] = v_[20:] >= 2 * prev20
        if m >= 26:
            hs = pd.Series(h_).shift(1).rolling(25).max().to_numpy(); ls = pd.Series(l_).shift(1).rolling(25).min().to_numpy()
            with np.errstate(invalid="ignore", divide="ignore"):
                coil = (hs - ls) / ls <= 0.35
            per[s:e, 6] = np.nan_to_num(coil, nan=False)
        e200 = _ema(c_, 200); q = (np.arange(m) >= 200) & (c_ > e200)
        sp = spyv[s:e]; ratio = np.where(np.isfinite(sp) & (sp > 0), c_ / sp, np.nan)
        if np.isfinite(ratio).sum() >= 200:
            r200 = pd.Series(ratio).ewm(span=200, adjust=False).mean().to_numpy(); q = q & (ratio > r200)
        per[s:e, 7] = np.nan_to_num(q, nan=False)
    per[:, 6] |= D.wy.to_numpy() > 0
    # E, A, M (stores keyed by ticker x date)
    key = pd.MultiIndex.from_arrays([D.ticker, D.d])
    per[:, 0] = key.isin(EH); per[:, 2] = key.isin(AN); mcov = key.isin(MCOV); per[:, 3] = key.isin(MBOTH)
    # T — 🔄+ (this bar only; jump vs the previous bar of the same ticker)
    tp = TP.reindex(key).to_numpy(float); tpp = np.r_[np.nan, tp[:-1]]; tpp[starts] = np.nan
    per[:, 4] = np.nan_to_num((tp >= 50) | ((tp - tpp) >= 25), nan=False)
    # 3-bar window (🔄+ on t only)
    win = per.copy()
    for k in (1, 2):
        sh = np.zeros_like(per); sh[k:] = per[:-k]
        ok = np.zeros(n, bool); ok[k:] = tk[k:] == tk[:-k]
        sh[~ok] = False; sh[:, 4] = False
        win |= sh
    return pd.DataFrame({"ticker": tk, "date": D.d.to_numpy(), "ev_n": win.sum(1).astype(np.int8),
                         "ev_ax": ["".join(LETTERS[w]) for w in win], "m_cov": mcov})


def main() -> None:
    import conf_score
    raw = conf_score.needed_raw_columns()
    rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
    EH = _edge_hits()
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    spy = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY'").fetchdf()
    spym = dict(zip(spy.d, spy.close.astype(float)))
    tickers = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe<>'index' ORDER BY 1").fetchall()]
    A = pd.read_parquet(os.path.join(DATA, "anatomy_signals.parquet"), columns=["ticker", "date", "v", "rs"])
    A = A[(A.v == "rev") & A.rs.fillna(False).astype(bool)]; AN = pd.MultiIndex.from_arrays([A.ticker, A.date.astype(str).str[:10]]); del A
    M = pd.read_parquet(os.path.join(DATA, "mtf_rev_signals.parquet")); M["d"] = M.date.astype(str).str[:10]
    cov = M[M.mature_4h & M.mature_1h & M.rev_4h.notna() & M.rev_1h.notna()]
    MCOV = pd.MultiIndex.from_arrays([cov.ticker, cov.d]); both = cov[cov.rev_4h.astype(bool) & cov.rev_1h.astype(bool)]
    MBOTH = pd.MultiIndex.from_arrays([both.ticker, both.d]); del M, cov, both
    T = pd.read_parquet(os.path.join(DATA, "turn_pct.parquet"), columns=["ticker", "date", "turn_plus"])
    TP = pd.Series(T.turn_plus.to_numpy(float), index=pd.MultiIndex.from_arrays([T.ticker, T.date.astype(str).str[:10]])); del T
    TP = TP[~TP.index.duplicated()]
    log("stores: anatomy", len(AN), "echo covered", len(MCOV), "both", len(MBOTH), "turn", len(TP), "| tickers", len(tickers))
    parts = []
    for i in range(0, len(tickers), CHUNK):
        parts.append(_chunk(con, tickers[i:i + CHUNK], rawsel, spym, EH, AN, MCOV, MBOTH, TP))
        if (i // CHUNK) % 10 == 0:
            log("chunk", i // CHUNK + 1, "/", (len(tickers) + CHUNK - 1) // CHUNK)
    con.close()
    out = pd.concat(parts, ignore_index=True)
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    log("saved", len(out), "→", OUT, "| ev_n share %:", (out.ev_n.value_counts(normalize=True).sort_index() * 100).round(1).to_dict())


if __name__ == "__main__":
    main()
