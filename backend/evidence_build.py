"""⚖️ Evidence-count history store → data/evidence.parquet  (nightly, after the TURN% store).

Same definition as backend/evidence.py::attach_bars (the Superchart row), for the WHOLE universe and
the whole history, so the Ultra column can read an exact 3-bar-window count for the latest bar instead
of the partial floor a screener row can compute on its own. Columns: ticker, date, ev_n (0..8),
ev_ax (letters of the axes present in t-2..t), m_cov (ECHO axis readable on that bar).

Axes: E edge (edge_replay warm-frame masks, DISPLAY_SETUPS) · C CONF (conf_score core if nonzero else
ext, > 0) · A ▽△ 🔻💪 (anatomy_signals.parquet) · M 4H∧1H REV (mtf_rev_signals.parquet, NULL = not
covered) · T 🔄+ ≥ 50 or jump ≥ +25 (turn_pct.parquet, this bar only) · V volume ≥ 2× prior-20 mean ·
S w2_sc / w2_spring / wyc_spring / wt_spring or a 25-bar coil ≤ 35 % · Q close > EMA200 and
close/SPY > EMA200(ratio).

Read-only on every input, atomic replace of the output, ~21 min (CONF in 300-ticker chunks 17 min, the edge
frame build 3 min). Parity with a per-ticker CONF computation (the chart's path): 99.983 % of 5.49M rows;
the 0.017 % that differ are the C axis on the first ≤ 20 bars of 104 tickers — cause not isolated
(no cross-row op in conf_score.build_features), irrelevant for the latest bar the Ultra column reads.
Descriptive layer (BOTTOM_EVIDENCE_V1): identification + veto, never a direction, never a ranking input.
"""
from __future__ import annotations

import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); DATA = os.path.join(ROOT, "data")
OUT = os.path.join(DATA, "evidence.parquet")
from studio.paths import db_path                       # noqa: E402
from studio.db import UNIVERSE_PRIORITY_SQL as U       # noqa: E402
from evidence import AXES                               # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def _ema(x: np.ndarray, span: int) -> np.ndarray:
    return pd.Series(x).ewm(span=span, adjust=False).mean().to_numpy()


def main() -> None:
    import conf_score
    raw = conf_score.needed_raw_columns()
    rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    D = con.execute(f"""SELECT ticker, date, open, high, low, close, volume, atr_14, rsi_14, cci_20,
            coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
            coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp,
            coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt,
            coalesce(CAST(w2_sc AS INT),0)+coalesce(CAST(w2_spring AS INT),0)+coalesce(CAST(wyc_spring AS INT),0)+coalesce(CAST(wt_spring AS INT),0) wy,
            {rawsel}
        FROM bars WHERE universe<>'index'
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    spy = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY'").fetchdf()
    con.close()
    D["d"] = D["date"].astype(str).str[:10]; n = len(D); log("db rows", n, "tickers", D.ticker.nunique())
    spym = dict(zip(spy.d, spy.close.astype(float)))
    tk = D.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    close = D.close.to_numpy(float); high = D.high.to_numpy(float); low = D.low.to_numpy(float); vol = D.volume.to_numpy(float)
    spyv = np.array([spym.get(d, np.nan) for d in D.d], float)
    per = np.zeros((n, len(AXES)), dtype=bool); mcov = np.zeros(n, dtype=bool)

    # ── C CONF (the Superchart's rule: core if nonzero else ext). Vectorised in CHUNKS of whole tickers:
    # build_features computes the EMAs per ticker itself (groupby inside) and the cell aggregation is
    # row-wise, so a chunk equals the per-ticker call the chart makes — but one call over all 5.5M rows
    # (≈250 feature arrays + object columns) was OOM-killed on the 16 GB box (2026-10-14), and the
    # per-ticker loop took 38 min. ~300 tickers per chunk keeps peak memory modest.
    CH = 300
    for i in range(0, len(starts), CH):
        s, e = starts[i], ends[min(i + CH, len(starts)) - 1]
        try:
            sc, _, ext, _ = conf_score.compute(D.iloc[s:e].reset_index(drop=True), with_ext=True)
            c = np.where(np.asarray(sc) != 0, np.asarray(sc), np.asarray(ext))
            per[s:e, 1] = c > 0
        except Exception as exc:
            log("⚠ CONF chunk failed:", i, exc)
    for s, e in zip(starts, ends):          # the chart computes CONF only for tickers with ≥ 30 bars
        if e - s < 30:
            per[s:e, 1] = False
    log("CONF done", int(per[:, 1].sum()))

    # ── V, S, Q (vectorised per ticker)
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
    log("V/S/Q done")

    # ── E edges from the warm frame definition (DISPLAY_SETUPS, same as the Superchart chips)
    try:
        import edge_replay as ER
        grp, as_of = ER._frame(60, 3_000_000)
        key = pd.MultiIndex.from_arrays([D.ticker, D.d])
        hits = []
        for t_, g in grp.items():
            em = ER._edges_from_group(g)
            hits += [(t_, d_) for d_, codes in em.items() if codes]
        per[:, 0] = key.isin(pd.MultiIndex.from_tuples(hits)) if hits else False
        log("edges done", len(hits), "fire-days; frame as_of", as_of)
    except Exception as exc:
        log("⚠ edge frame failed — E axis empty:", exc)

    # ── A anatomy, M echo, T turn+ (stores)
    key = pd.MultiIndex.from_arrays([D.ticker, D.d])
    try:
        A = pd.read_parquet(os.path.join(DATA, "anatomy_signals.parquet"), columns=["ticker", "date", "v", "rs"])
        A = A[(A.v == "rev") & A.rs.fillna(False).astype(bool)]
        per[:, 2] = key.isin(pd.MultiIndex.from_arrays([A.ticker, A.date.astype(str).str[:10]])); log("anatomy done", int(per[:, 2].sum()))
    except Exception as exc:
        log("⚠ anatomy store missing:", exc)
    try:
        M = pd.read_parquet(os.path.join(DATA, "mtf_rev_signals.parquet"))
        M["d"] = M.date.astype(str).str[:10]
        cov = M[M.mature_4h & M.mature_1h & M.rev_4h.notna() & M.rev_1h.notna()]
        mcov = key.isin(pd.MultiIndex.from_arrays([cov.ticker, cov.d]))
        both = cov[cov.rev_4h.astype(bool) & cov.rev_1h.astype(bool)]
        per[:, 3] = key.isin(pd.MultiIndex.from_arrays([both.ticker, both.d])); log("echo done", int(per[:, 3].sum()), "covered", int(mcov.sum()))
    except Exception as exc:
        log("⚠ mtf store missing:", exc)
    try:
        T = pd.read_parquet(os.path.join(DATA, "turn_pct.parquet"), columns=["ticker", "date", "turn_plus"])
        T["d"] = T.date.astype(str).str[:10]
        tp = D[["ticker", "d"]].merge(T[["ticker", "d", "turn_plus"]], on=["ticker", "d"], how="left").turn_plus.to_numpy(float)
        tpp = np.r_[np.nan, tp[:-1]]; tpp[starts] = np.nan
        per[:, 4] = np.nan_to_num((tp >= 50) | ((tp - tpp) >= 25), nan=False); log("turn+ done", int(per[:, 4].sum()))
    except Exception as exc:
        log("⚠ turn store missing:", exc)

    # ── 3-bar window (🔄+ on t only), count, letters
    win = per.copy()
    for k in (1, 2):
        sh = np.zeros_like(per); sh[k:] = per[:-k]
        ok = np.zeros(n, bool); ok[k:] = tk[k:] == tk[:-k]
        sh[~ok] = False; sh[:, 4] = False
        win |= sh
    ev_n = win.sum(1).astype(np.int8)
    letters = np.array([c for c, _ in AXES])
    ev_ax = ["".join(letters[w]) for w in win]
    out = pd.DataFrame({"ticker": D.ticker, "date": D.d, "ev_n": ev_n, "ev_ax": ev_ax, "m_cov": mcov})
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    log("saved", len(out), "→", OUT, "| ev_n share %:", (out.ev_n.value_counts(normalize=True).sort_index() * 100).round(1).to_dict())


if __name__ == "__main__":
    main()
