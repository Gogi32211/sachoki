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

INCREMENTAL CONF (2026-12-09, user "shevinaxot da meore dghes naklebi gvaqneba dasatvleli"): the C axis was ~90 % of this
build (the gray ext tier aggregated over every bar of every ticker, every night). CONF of a bar depends only on that
ticker's rows up to the bar (verified: truncating 1 / 5 / 30 rows changes 0 core / ext values and 0 features), and the
aggregate is row-wise, so a bar's C never changes unless the ticker's history does. data/evidence_conf_cache.parquet keeps
(ticker, d, h = hash of the bar's input row, c); a ticker whose cached rows are an unchanged prefix of today's rows only
gets its NEW rows aggregated, anything else (split rebase, repair, < 30 rows, new ticker) is recomputed whole. The cache
is rebuilt from scratch when conf_score.py / its cell files / this rule change (CODE_KEY) or with --full. Every
incremental run re-computes 100 random tickers in full and compares; one mismatch → the whole build reruns --full.
C rule: served CONF rounded to 1e-9 > 0 — a sum that is mathematically 0 (bull + bear cancel) used to land on ±1e-14
depending on summation order (17 of 627k bars); rounding makes full and incremental bit-identical.
Every other axis is still recomputed for every bar every night (cheap).
"""
from __future__ import annotations

import gc
import hashlib
import json
import os
import random
import sys
import time

import duckdb
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); DATA = os.path.join(ROOT, "data")
OUT = os.environ.get("EVIDENCE_OUT") or os.path.join(DATA, "evidence.parquet")
CACHE = os.environ.get("EVIDENCE_CACHE") or os.path.join(DATA, "evidence_conf_cache.parquet")
CACHE_META = CACHE + ".meta.json"
CHUNK = 150
PARITY_N = 100
C_RULE = "served-core-else-ext round(9) > 0; v1"
from studio.paths import db_path                       # noqa: E402
from studio.db import UNIVERSE_PRIORITY_SQL as U       # noqa: E402
from evidence import AXES                               # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
LETTERS = np.array([c for c, _ in AXES])


def _ema(x: np.ndarray, span: int) -> np.ndarray:
    return pd.Series(x).ewm(span=span, adjust=False).mean().to_numpy()


def _code_key() -> str:
    """changes whenever the CONF definition can change → the cache is rebuilt in full."""
    import conf_score
    h = hashlib.sha256(C_RULE.encode())
    for f in (conf_score.__file__, os.path.join(os.path.dirname(conf_score.__file__), "data", "allpairs_qualified.csv"),
              os.path.join(os.path.dirname(conf_score.__file__), "data", "allpairs_all.csv")):
        with open(f, "rb") as fh:
            h.update(fh.read())
    return h.hexdigest()[:16]


def _served_pos(sc, ext) -> np.ndarray:
    s = np.round(np.asarray(sc, float), 9); e = np.round(np.asarray(ext, float), 9)
    return np.where(s != 0, s, e) > 0


def _conf_c(D: pd.DataFrame, need: np.ndarray) -> np.ndarray:
    """C (served CONF > 0) on the rows of `need`; features are built on the whole frame (EMAs need the history)."""
    import conf_score
    Q, E = conf_score.cells(), conf_score.ext_cells()
    F = conf_score.build_features(D, set(Q.a) | set(Q.b) | set(E.a) | set(E.b))
    if not need.all():
        F = {k: np.asarray(v)[need] for k, v in F.items()}
    m = int(need.sum())
    sc, _ = conf_score._aggregate(Q, F, m, 1)
    ext, _ = conf_score._aggregate(E, F, m, 1)
    return _served_pos(sc, ext)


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


def _chunk(con, tickers: list, rawsel: str, spym: dict, EH, AN, MCOV, MBOTH, TP, cache_path=None, stats=None):
    """→ (evidence rows, cache rows (ticker, d, h, c)). cache_path = the previous night's CONF cache (None = full)."""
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
        return (pd.DataFrame(columns=["ticker", "date", "ev_n", "ev_ax", "m_cov"]),
                pd.DataFrame({"ticker": pd.Series([], dtype=str), "d": pd.Series([], dtype=str),
                              "h": pd.Series([], dtype=np.uint64), "c": pd.Series([], dtype=bool)}))
    tk = D.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    close = D.close.to_numpy(float); high = D.high.to_numpy(float); low = D.low.to_numpy(float); vol = D.volume.to_numpy(float)
    spyv = np.array([spym.get(d, np.nan) for d in D.d], float)
    per = np.zeros((n, len(AXES)), dtype=bool)
    # C — CONF (conf_score computes its EMAs per ticker internally; chunk = whole tickers). Incremental: rows whose ticker
    # history is an unchanged prefix of the cache take the cached C; only new rows / changed tickers are aggregated.
    hcols = [x for x in D.columns if x not in ("ticker", "d")]
    hrow = pd.util.hash_pandas_object(D[hcols], index=False).to_numpy(np.uint64)
    need = np.ones(n, bool); cknown = np.zeros(n, bool); tail = np.zeros(len(starts), np.int64)
    if cache_path:
        with duckdb.connect() as cc:
            Cc = cc.execute(f"SELECT ticker, d, h, c FROM read_parquet(?) WHERE ticker IN ({ph}) ORDER BY ticker, d",
                            [cache_path] + list(tickers)).fetchdf()
        if len(Cc):
            # TAIL rule (2026-12-10): C of a bar depends only on the ticker's rows up to it, so the cached C stays exact up to
            # the FIRST row that differs (changed hash, inserted / removed date); from there on it is recomputed. The old rule
            # recomputed the whole ticker on any difference — on 12-10 that was 2,831 of 5,985 tickers (revised recent bars).
            ct = Cc.ticker.to_numpy(); cs_ = np.r_[0, np.flatnonzero(ct[1:] != ct[:-1]) + 1]; ce_ = np.r_[cs_[1:], len(ct)]
            cidx = {ct[a]: (a, b) for a, b in zip(cs_, ce_)}
            cd = Cc.d.to_numpy(); chh = Cc.h.to_numpy(np.uint64); cv = Cc.c.to_numpy(bool); dd = D.d.to_numpy()
            for i_, (s, e) in enumerate(zip(starts, ends)):
                ab = cidx.get(tk[s])
                if ab is None:
                    continue
                a, b = ab; k = min(b - a, e - s)
                ok = (cd[a:a + k] == dd[s:s + k]) & (chh[a:a + k] == hrow[s:s + k])
                j = k if ok.all() else int(np.argmin(ok))          # first changed / inserted / removed row
                if j >= 30:
                    need[s:s + j] = False; cknown[s:s + j] = cv[a:a + j]
                    tail[i_] = (b - a) - j                          # cached rows that are recomputed (0 = pure append)
    try:
        if need.any():
            cn = _conf_c(D, need)
            per[need, 1] = cn
        per[~need, 1] = cknown[~need]
    except Exception as exc:
        log("⚠ CONF chunk failed:", exc)
        per[:, 1] = False
    for s, e in zip(starts, ends):
        if e - s < 30:
            per[s:e, 1] = False
    if stats is not None:
        stats["rows"] += n; stats["computed"] += int(need.sum())
        full_ = np.array([need[s] for s in starts], bool)
        stats["tk_full"] += int(full_.sum()); stats["tk_append"] += int((~full_ & (tail == 0)).sum())
        stats["tk_tail"] = stats.get("tk_tail", 0) + int((~full_ & (tail > 0)).sum())
        stats["tail_rows"] = stats.get("tail_rows", 0) + int(tail[~full_].sum())
        stats["tail_max"] = max(stats.get("tail_max", 0), int(tail[~full_].max()) if (~full_).any() else 0)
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
    ev = pd.DataFrame({"ticker": tk, "date": D.d.to_numpy(), "ev_n": win.sum(1).astype(np.int8),
                       "ev_ax": ["".join(LETTERS[w]) for w in win], "m_cov": mcov})
    return ev, pd.DataFrame({"ticker": tk, "d": D.d.to_numpy(), "h": hrow, "c": per[:, 1].copy()})


def _cache_ok():
    """the previous night's CONF cache when it was built by the same CONF definition, else None (→ full)."""
    try:
        with open(CACHE_META) as f:
            m = json.load(f)
    except Exception:
        return None
    return CACHE if m.get("key") == _code_key() and os.path.exists(CACHE) else None


def main(full: bool = False) -> None:
    import conf_score
    import pyarrow as pa
    import pyarrow.parquet as pq
    raw = conf_score.needed_raw_columns()
    rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
    key = _code_key()
    prev = None if full else _cache_ok()
    log("CONF mode", "FULL" if prev is None else "incremental", "| key", key)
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
    stats = {"rows": 0, "computed": 0, "tk_full": 0, "tk_append": 0, "tk_tail": 0, "tail_rows": 0, "tail_max": 0}
    sample = set(random.Random(time.strftime("%Y%m%d")).sample(tickers, min(PARITY_N, len(tickers)))) if prev else set()
    kept: dict = {}
    schema = pa.schema([("ticker", pa.string()), ("d", pa.string()), ("h", pa.uint64()), ("c", pa.bool_())])
    ctmp = CACHE + ".tmp"
    writer = pq.ParquetWriter(ctmp, schema)
    parts = []
    try:
        for i in range(0, len(tickers), CHUNK):
            ev, cr = _chunk(con, tickers[i:i + CHUNK], rawsel, spym, EH, AN, MCOV, MBOTH, TP, cache_path=prev, stats=stats)
            parts.append(ev)
            writer.write_table(pa.Table.from_pandas(cr, schema=schema, preserve_index=False))
            if sample:
                for t_, g in cr[cr.ticker.isin(sample)].groupby("ticker"):
                    kept[t_] = (g.d.to_numpy(), g.c.to_numpy(bool))
            if (i // CHUNK) % 10 == 0:
                log("chunk", i // CHUNK + 1, "/", (len(tickers) + CHUNK - 1) // CHUNK)
    finally:
        writer.close()
    if prev:
        # fail-closed parity: the sampled tickers recomputed in FULL must give the same C on every bar
        S = sorted(kept); bad = []
        for j in range(0, len(S), CHUNK):
            _, cr = _chunk(con, S[j:j + CHUNK], rawsel, spym, EH, AN, MCOV, MBOTH, TP)
            for t_, g in cr.groupby("ticker"):
                d0, c0 = kept[t_]
                if not (np.array_equal(d0, g.d.to_numpy()) and np.array_equal(c0, g.c.to_numpy(bool))):
                    bad.append(t_)
        log("parity:", len(S), "tickers recomputed in full,", len(bad), "mismatched", bad[:5])
        if bad:
            con.close(); os.remove(ctmp)
            log("⚠ incremental CONF parity FAILED → full rebuild")
            return main(full=True)
    con.close()
    out = pd.concat(parts, ignore_index=True)
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    os.replace(ctmp, CACHE)
    with open(CACHE_META + ".tmp", "w") as f:
        json.dump({"key": key, "built": time.strftime("%Y-%m-%d %H:%M"), "mode": "full" if prev is None else "incremental",
                   **stats}, f)
    os.replace(CACHE_META + ".tmp", CACHE_META)
    log("saved", len(out), "→", OUT, "| CONF", stats, "| ev_n share %:",
        (out.ev_n.value_counts(normalize=True).sort_index() * 100).round(1).to_dict())


if __name__ == "__main__":
    main(full="--full" in sys.argv)
