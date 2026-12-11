"""🧩 STRUCT row + Ultra filters (2026-12-06, user: "es axali signalebi momwons da minda rom tableshi erti xazi iyos da aseve
ultra screenershi parametrebshi rom mqondes").

The marks of the Superchart 🧩 Struct layer (ai_journal/structure.py, STRUCT v2, causal — the same marks as the TradingView
script "261206 Structure Confluence ▭△╲"): on a bar where something broke, every same-direction kind that broke within the
last WINDOW (3) bars:
  ▭ box   exit from a tracked base (bases.track_causal, 20-bar same-direction cooldown)
  △ tri   triangle break (triangles.track_causal, ≥ 8 touches)
  ╲ tl    LuxAlgo-style sloped pivot line (14-bar pivots, ATR/14 slope)
Display layer. What the history says: research_out/structure_confluence_desc (descriptive, 2021-26 = in-sample).

⛓ ▭ CHAIN (2026-12-07, user on GIS 1W: "gadadebuli zonebis mozebna" → ✅ "sami rekomendacia miigheba"): consecutive ▭ boxes that
overlap (≥ ⅓ of the smaller one), ↗ / → / ↘ — ai_journal.structure.box_chains. Tag on the same 🧩 STRUCT row (no new row) on 1D
and 1W, plus Ultra filters "▭ chain ≥ 3 ↗" and "break up from a chain" for 1D and 1W. Search / reading layer, not tested on returns.
  data/struct_chain.parquet        (tf, ticker, date, ev join|exit, dir, n, trend, net)   — the chips
  data/struct_chain_state.parquet  (tf, ticker, bar, n, trend, net, floor, ceil, since)  — the current box's chain (n ≥ 2)

  build:  python struct_signals.py build [workers]   → data/struct_signals.parquet (ticker, date, dir, kinds, new, n)
                                                      + data/struct_signals.meta.json (last_bar, tickers, built)
Superchart (1D): the store, or a live computation when the ticker is missing or the store is older than the bars.
Ultra: the marks of the row's own scan date only (an older mark is not today's signal).
"""
from __future__ import annotations

import json
import logging
import os
import sys
import time

log = logging.getLogger(__name__)
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.environ.get("STRUCT_OUT_DIR") or os.path.join(ROOT, "data")        # tests write elsewhere; the app reads data/
STORE = os.path.join(OUT, "struct_signals.parquet")
META = os.path.join(OUT, "struct_signals.meta.json")
CHAIN = os.path.join(OUT, "struct_chain.parquet")
CHAIN_STATE = os.path.join(OUT, "struct_chain_state.parquet")
# EXACT INCREMENTAL (2026-12-10, user ✅ 12-09 "ki, xval gaakete"): bases._base_at at bar t (78 % of the build) depends only on
# bars ≤ t (windows end at t, pivots used only when confirmed by t). struct_cache/{tf}.parquet keeps, per ticker and bar, the
# row hash of (date, high, low, close, atr_14) and _base_at's answer (b: −1 never computed · 0 no base · 1 base); the next night reuses the answers up to the FIRST bar whose
# hash / date differs and recomputes from there; the cheap trackers (box tracking, chains, △, ╲, marks) are replayed in full.
# Fail-closed: every incremental pass recomputes PARITY_N random tickers in full and compares the _base_at answers, marks,
# chains and state — one difference → the whole pass reruns in full. The cache is rebuilt when bases.py / BOX_CFG / LOOK change
# (key) or with `build N --full`.
CACHE_DIR = os.environ.get("STRUCT_CACHE_DIR") or os.path.join(ROOT, "data", "struct_cache")
PARITY_N = 100
BF_INT = ("s", "t", "ft", "ct")
BF_FLT = ("floor", "ceil", "atr", "tol", "inside", "drift")
BF = ("s", "t", "floor", "ceil", "atr", "tol", "inside", "ft", "ct", "drift")        # _base_at's dict order
LOOK_W = 2500                    # ≥ the whole 1W history (2021-06 →)
TREND_ARROW = {"up": "↗", "flat": "→", "down": "↘"}
LOOK = 2500                      # ≥ the whole Studio 1D history (2021-05 →, = the chart's max); live and store share the start
GLYPH = {"box": "▭", "tri": "△", "rv": "△↺", "tl": "╲"}


def _marks_of(g, marks: bool = True, base_fn=None):
    """one ticker's bars (oldest first, columns date/high/low/close/atr_14) →
    ([(date, dir, kinds str, new str, n)], [(date, ev, dir, n, trend, net)] chain chips, (bar, n, trend, net, floor, ceil, since) | None)."""
    from ai_journal.structure import box_causal, tri_causal, tri_reverse, tl_lines, _marks, box_chains, TRI_TOUCH, WINDOW
    if len(g) < 60:
        return [], [], None
    d = [str(x)[:10] for x in g["date"]]
    h, l, c, a = (g[k].to_numpy(float) for k in ("high", "low", "close", "atr_14"))
    bs, bx = box_causal(h, l, c, a, base_fn=base_fn)
    ch_ev, st = box_chains(bs)
    chains = [(d[e["i"]], e["ev"], e["dir"], e["n"], e["trend"], e["net"]) for e in ch_ev]
    state = (d[-1], st["n"], st["trend"], st["net"], st["floor"], st["ceil"], d[st["i0"]]) if st else None
    if not marks:
        return [], chains, state
    ps, tb = tri_causal(h, l, c, a, min_touch=TRI_TOUCH)
    rv, _ = tri_reverse(ps, c)
    _, tl = tl_lines(d, h, l, c)
    ev = [{**e, "date": d[e["i"]]} for e in bx] + [{**e, "date": d[e["i"]]} for e in tb] + [{**e, "date": d[e["i"]]} for e in rv] + tl
    return [(m["date"], m["dir"], " ".join(m["kinds"]), " ".join(m["new"]), m["n"]) for m in _marks(ev, WINDOW)], chains, state


_G = None
_IDX: dict = {}
_MARKS = True
_C = None                        # last night's cache of this tf (dict of numpy arrays) or None
_CIDX: dict = {}                 # ticker → (first row, end row) in _C
_FULL = True


def _code_key(tf: str) -> str:
    import hashlib
    from ai_journal import bases, structure
    h = hashlib.sha256(open(bases.__file__, "rb").read())
    h.update(repr((structure.BOX_CFG, LOOK, LOOK_W, tf, BF, "b: -1 not computed · 0 none · 1 base")).encode())
    return h.hexdigest()[:16]


def _cache_load(tf: str):
    """→ (arrays, {ticker: (a, b)}) of last night's cache, or (None, {}) when missing / built by other code."""
    import numpy as np
    import pyarrow.parquet as pq
    p, m = os.path.join(CACHE_DIR, f"{tf}.parquet"), os.path.join(CACHE_DIR, f"{tf}.meta.json")
    try:
        with open(m) as f:
            if json.load(f).get("key") != _code_key(tf):
                return None, {}
        T = pq.read_table(p)
    except Exception:
        return None, {}
    col = T.column("ticker").combine_chunks().dictionary_encode()
    codes = col.indices.to_numpy(); names = col.dictionary.to_pylist()
    C = {k: T.column(k).to_numpy() for k in ("di", "h", "b") + BF}
    if not len(codes):
        return None, {}
    starts = np.r_[0, np.flatnonzero(codes[1:] != codes[:-1]) + 1]; ends = np.r_[starts[1:], len(codes)]
    return C, {names[codes[a]]: (int(a), int(b)) for a, b in zip(starts, ends)}


def _one(tk, full=None):
    """one ticker → (marks rows, chain rows, state, cache piece, (mode, base_at calls computed))."""
    import numpy as np
    import pandas as pd
    from ai_journal.bases import _base_at
    full = _FULL if full is None else full
    g = _G.iloc[_IDX[tk]].reset_index(drop=True)
    n = len(g)
    di = g["di"].to_numpy(np.int32)
    hrow = pd.util.hash_pandas_object(g[["date", "high", "low", "close", "atr_14"]], index=False).to_numpy(np.uint64)
    j, mode = 0, "full"
    if not full and _C is not None and tk in _CIDX:
        a, b = _CIDX[tk]; k = min(b - a, n)
        ok = (_C["di"][a:a + k] == di[:k]) & (_C["h"][a:a + k] == hrow[:k])
        j = k if ok.all() else int(np.argmin(ok))
        mode = "append" if j == b - a else "tail" if j > 0 else "full"
    NC = object()                                   # "never computed" (e.g. a ticker < 60 bars yesterday) ≠ "no base"
    rec = [NC] * n
    cnt = [0]

    def base_fn(h, l, c, atr, pl, ph, t, cfg):
        i = _CIDX[tk][0] + t if t < j else -1
        if i >= 0 and _C["b"][i] >= 0:
            r = None if _C["b"][i] == 0 else {f: (int(_C[f][i]) if f in BF_INT else float(_C[f][i])) for f in BF}
        else:
            r = _base_at(h, l, c, atr, pl, ph, t, cfg); cnt[0] += 1
        rec[t] = r
        return r
    mk, ch, st = _marks_of(g, _MARKS, base_fn=base_fn)
    piece = {"di": di, "h": hrow, "b": np.array([-1 if r is NC else 0 if r is None else 1 for r in rec], np.int8)}
    for f in BF:
        piece[f] = np.array([(r[f] if isinstance(r, dict) else (-1 if f in BF_INT else np.nan)) for r in rec],
                            np.int64 if f in BF_INT else float)
    return [(tk, *m) for m in mk], [(tk, *x) for x in ch], ((tk, *st) if st else None), piece, (mode, cnt[0])


def _one_full(tk):
    return _one(tk, True)


def _pass(tf: str, workers: int, t0: float, full: bool = False):
    """one timeframe over every ticker → (tickers, last bar, marks rows, chain rows, state rows); writes the tf's cache."""
    import multiprocessing as mp
    import random
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    from ai_journal.spike_zones import _load
    global _G, _IDX, _MARKS, _C, _CIDX, _FULL
    _G = _load(tf, None, LOOK if tf == "1d" else LOOK_W).sort_values(["ticker", "date"]).reset_index(drop=True)
    _G["date"] = _G["date"].astype(str).str[:10]
    if os.environ.get("STRUCT_TEST_DROP_LAST"):                  # tests: "yesterday" = without the newest date
        _G = _G[_G.date < _G.date.max()].reset_index(drop=True)
    _G["di"] = _G["date"].str.replace("-", "", regex=False).astype("int32")
    _IDX = _G.groupby("ticker", sort=False).indices
    _MARKS = tf == "1d"                                       # 1W: the ▭ chain only (the 🧩 marks row is 1D)
    _C, _CIDX = (None, {}) if full else _cache_load(tf)
    _FULL = _C is None
    tickers = sorted(_IDX)
    last_bar = str(_G["date"].max())
    rows, chains, states, pieces, modes = [], [], [], {}, {"full": 0, "append": 0, "tail": 0}
    res = {}
    calls = 0
    bad = []
    with mp.get_context("fork").Pool(workers) as pool:
        for i, (tk, out) in enumerate(zip(tickers, pool.imap(_one, tickers, chunksize=8))):
            r, ch, st, piece, (mode, cnt) = out
            rows += r; chains += [(tf, *x) for x in ch]
            if st:
                states.append((tf, *st))
            pieces[tk] = piece; modes[mode] += 1; calls += cnt; res[tk] = (r, ch, st)
            if (i + 1) % 1000 == 0:
                print(f"  {tf} {i + 1}/{len(tickers)} {time.time() - t0:.0f}s marks {len(rows):,} chain chips {len(chains):,}", flush=True)
        if not _FULL:
            # fail-closed parity: PARITY_N random tickers recomputed in full must give the same answers everywhere
            S = sorted(random.Random(time.strftime("%Y%m%d") + tf).sample(tickers, min(PARITY_N, len(tickers))))
            for tk, out in zip(S, pool.imap(_one_full, S, chunksize=4)):
                r, ch, st, piece, _ = out
                p0 = pieces[tk]
                same = (r, ch, st) == res[tk] and all(
                    np.array_equal(piece[f], p0[f], equal_nan=(f in BF_FLT)) for f in ("di", "h", "b") + BF)
                if not same:
                    bad.append(tk)
            print(f"  {tf} parity: {len(S)} tickers recomputed in full, {len(bad)} mismatched {bad[:5]}", flush=True)
    if not _FULL and bad:
        print(f"  ⚠ {tf} incremental parity FAILED → full pass", flush=True)
        _G = _C = None; _CIDX = {}
        return _pass(tf, workers, t0, full=True)
    nb = sum(len(p["di"]) for p in pieces.values())
    print(f"  {tf} {'FULL' if _FULL else 'incremental'}: tickers {modes} · _base_at computed {calls:,} of {nb:,} bars", flush=True)
    # the new cache (atomic): one row per ticker × bar, tickers in order
    os.makedirs(CACHE_DIR, exist_ok=True)
    lens = np.array([len(pieces[t]["di"]) for t in tickers], np.int64)
    cols = {"ticker": pa.DictionaryArray.from_arrays(pa.array(np.repeat(np.arange(len(tickers), dtype=np.int32), lens)),
                                                     pa.array(tickers, pa.string()))}
    for f in ("di", "h", "b") + BF:
        cols[f] = pa.array(np.concatenate([pieces[t][f] for t in tickers]) if tickers else np.zeros(0))
    p = os.path.join(CACHE_DIR, f"{tf}.parquet")
    pq.write_table(pa.table(cols), p + ".tmp", compression="zstd")
    os.replace(p + ".tmp", p)
    with open(os.path.join(CACHE_DIR, f"{tf}.meta.json") + ".tmp", "w") as f:
        json.dump({"key": _code_key(tf), "built": time.strftime("%Y-%m-%d %H:%M"), "last_bar": last_bar,
                   "mode": "full" if _FULL else "incremental", "tickers": modes, "base_at_computed": calls, "bars": nb}, f)
    os.replace(os.path.join(CACHE_DIR, f"{tf}.meta.json") + ".tmp", os.path.join(CACHE_DIR, f"{tf}.meta.json"))
    _G = _C = None; _CIDX = {}
    return tickers, last_bar, rows, chains, states


def _write(df, path):
    tmp = path + ".tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def build(workers: int = 4, full: bool = False) -> None:
    import pandas as pd
    t0 = time.time()
    tickers, last_bar, rows, chains, states = _pass("1d", workers, t0, full)
    out = pd.DataFrame(rows, columns=["ticker", "date", "dir", "kinds", "new", "n"])
    out["n"] = out["n"].astype("int8")
    if len(out) == 0 or len(tickers) < 1000:
        raise SystemExit(f"struct store: only {len(tickers)} tickers / {len(out)} marks — not replacing the store")
    _write(out, STORE)
    tk_w, last_w, _, ch_w, st_w = _pass("1w", workers, t0, full)
    CH = pd.DataFrame(chains + ch_w, columns=["tf", "ticker", "date", "ev", "dir", "n", "trend", "net"])
    ST = pd.DataFrame(states + st_w, columns=["tf", "ticker", "bar", "n", "trend", "net", "floor", "ceil", "since"])
    if len(tk_w) < 1000:
        print(f"struct chain: only {len(tk_w)} 1W tickers — the 1W chain is left out of this build")
        CH, ST = CH[CH.tf == "1d"], ST[ST.tf == "1d"]
        last_w = None
    _write(CH, CHAIN); _write(ST, CHAIN_STATE)
    meta = {"last_bar": last_bar, "tickers": len(tickers), "marks": int(len(out)), "built": time.strftime("%Y-%m-%d %H:%M"),
            "lookback": LOOK, "secs": round(time.time() - t0), "last_bar_1w": last_w, "tickers_1w": len(tk_w),
            "chain_chips": {tf: int((CH.tf == tf).sum()) for tf in ("1d", "1w")},
            "chain_now_3up": {tf: int(((ST.tf == tf) & (ST.n >= 3) & (ST.trend == "up")).sum()) for tf in ("1d", "1w")}}
    with open(META + ".tmp", "w") as f:
        json.dump(meta, f)
    os.replace(META + ".tmp", META)
    last = out[out.date == last_bar]
    print(f"struct store: {len(tickers):,} tickers · {len(out):,} marks · last bar {last_bar} "
          f"({len(last):,} marks: ↑{(last.dir == 'up').sum()} ↓{(last.dir == 'down').sum()}) · ⛓ chips {meta['chain_chips']} "
          f"· now ≥3↗ {meta['chain_now_3up']} · {time.time() - t0:.0f}s")


def _meta() -> dict:
    try:
        with open(META) as f:
            return json.load(f)
    except Exception:
        return {}


def _store_rows(ticker: str):
    if not os.path.exists(STORE):
        return None
    import duckdb
    with duckdb.connect() as con:                     # own connection, never the shared default (deadlock 2026-11-11)
        return con.execute(f"SELECT date, dir, kinds, new, n FROM '{STORE}' WHERE ticker = ?", [ticker.upper()]).fetchall()


def for_ticker(ticker: str, last_bar: str | None = None) -> dict:
    """{date: [[dir, kinds, new, n], …]} — from the store; live (structure.for_ticker, cached) when the store does not cover
    the ticker's last bar."""
    m = _meta()
    rows = None
    if m.get("last_bar") and (last_bar is None or last_bar <= m["last_bar"]):
        try:
            rows = _store_rows(ticker)
        except Exception:
            log.debug("struct store read failed", exc_info=True)
    if rows is None or (not rows and last_bar and last_bar > m.get("last_bar", "")):
        from ai_journal.structure import for_ticker as _live, WINDOW
        r = _live(ticker, "1d", LOOK, window=WINDOW)
        rows = [(x["date"], x["dir"], " ".join(x["kinds"]), " ".join(x["new"]), x["n"]) for x in r.get("marks", [])]
    out: dict = {}
    for d, dr, k, nw, n in rows:
        out.setdefault(str(d)[:10], []).append([dr, k, nw, int(n)])
    return out


def chain_for_ticker(ticker: str, tf: str = "1d", last_bar: str | None = None):
    """⛓ ({date: [[ev, dir, n, trend], …]}, state dict | None) — from the store; live (structure.for_ticker, cached) when the
    store does not cover the ticker's last bar of that tf."""
    m = _meta()
    lb = m.get("last_bar" if tf == "1d" else "last_bar_1w")
    rows = st = None
    if lb and os.path.exists(CHAIN) and (last_bar is None or last_bar <= lb):
        try:
            import duckdb
            with duckdb.connect() as con:
                rows = con.execute(f"SELECT date, ev, dir, n, trend FROM '{CHAIN}' WHERE tf = ? AND ticker = ? ORDER BY date",
                                   [tf, ticker.upper()]).fetchall()
                s_ = con.execute(f"SELECT bar, n, trend, net, floor, ceil, since FROM '{CHAIN_STATE}' WHERE tf = ? AND ticker = ?",
                                 [tf, ticker.upper()]).fetchone()
            st = dict(zip(("bar", "n", "trend", "net", "floor", "ceil", "since"), s_)) if s_ else None
        except Exception:
            log.debug("struct chain store read failed", exc_info=True)
            rows = None
    if rows is None:
        from ai_journal.structure import for_ticker as _live
        r = _live(ticker, tf, LOOK if tf == "1d" else LOOK_W)
        rows = [(x["date"], x["ev"], x["dir"], x["n"], x["trend"]) for x in r.get("chains", [])]
        st = r.get("chain_state")
    out: dict = {}
    for d, ev, dr, n, tr in rows:
        out.setdefault(str(d)[:10], []).append([ev, dr, int(n), tr])
    return out, st


def attach_bars(result: list, ticker: str, tf: str = "1d") -> None:
    """Superchart /api/bar_signals: `struct` = [[dir, kinds, new, n], …] on the bars that carry a mark (1D);
    `hold` = [[k sw|box, dir, p %, st day|am, from, lvl, dist ATR, base %, p_day], …] ↩ break-hold chips (1D, break_hold.py);
    `st_chain` = [[ev, dir, n, trend], …] ⛓ chain chips (1D and 1W) — ev join / exit, and "now" on the last bar while the current
    box belongs to a chain of ≥ 2 boxes."""
    if not result:
        return
    last = str(result[-1].get("date"))[:10]
    if tf == "1d":
        m = for_ticker(ticker, last)
        for b in result:
            e = m.get(str(b.get("date"))[:10])
            if e:
                b["struct"] = e
        try:                                             # ↩ BREAK_HOLD chips (backend/break_hold.py): P(back across the level in 5 d)
            import break_hold
            hd = break_hold.for_ticker(ticker)
            for b in result:
                e = hd.get(str(b.get("date"))[:10])
                if e:
                    b["hold"] = [[x["k"], x["dir"], x["p"], x["st"], x.get("from"), x["lvl"], x.get("dist"), x.get("base"), x.get("p_day")] for x in e]
        except Exception:
            log.debug("break_hold attach failed", exc_info=True)
    try:
        ch, st = chain_for_ticker(ticker, tf, last)
    except Exception:
        log.debug("struct chain attach failed", exc_info=True)
        return
    for b in result:
        e = ch.get(str(b.get("date"))[:10])
        if e:
            b["st_chain"] = list(e)
    if st and str(st.get("bar"))[:10] == last:
        result[-1].setdefault("st_chain", []).append(["now", None, int(st["n"]), st["trend"]])


_LATEST: list = [0.0, {}]


def latest_map(ttl: int = 1800) -> dict:
    """{ticker: (date, [[dir, kinds, new, n], …])} — the latest day with a mark per ticker."""
    if _LATEST[1] and time.time() - _LATEST[0] < ttl:
        return _LATEST[1]
    out: dict = {}
    try:
        if os.path.exists(STORE):
            import duckdb
            with duckdb.connect() as con:
                rows = con.execute(f"""SELECT s.ticker, s.date, s.dir, s.kinds, s.new, s.n FROM '{STORE}' s
                    JOIN (SELECT ticker, max(date) d FROM '{STORE}' GROUP BY 1) m ON s.ticker = m.ticker AND s.date = m.d""").fetchall()
            for t, d, dr, k, nw, n in rows:
                e = out.setdefault(str(t).upper(), (str(d)[:10], []))
                e[1].append([dr, k, nw, int(n)])
    except Exception:
        log.debug("struct latest_map failed", exc_info=True)
    _LATEST[0], _LATEST[1] = time.time(), out
    return out


_CHAIN_NOW: list = [0.0, {}]


def chain_now_map(ttl: int = 1800) -> dict:
    """{(tf, ticker): {"bar", "n", "trend", "brk": [n, trend] | None}} — the current chain (n ≥ 2) and an up exit from a ≥ 3
    chain on the store's last bar of that tf."""
    if _CHAIN_NOW[1] and time.time() - _CHAIN_NOW[0] < ttl:
        return _CHAIN_NOW[1]
    out: dict = {}
    m = _meta()
    try:
        if os.path.exists(CHAIN_STATE) and os.path.exists(CHAIN):
            import duckdb
            with duckdb.connect() as con:
                for tf, tk, bar, n, tr in con.execute(f"SELECT tf, ticker, bar, n, trend FROM '{CHAIN_STATE}'").fetchall():
                    out[(tf, str(tk).upper())] = {"bar": str(bar)[:10], "n": int(n), "trend": tr, "brk": None}
                for tf in ("1d", "1w"):
                    lb = m.get("last_bar" if tf == "1d" else "last_bar_1w")
                    if not lb:
                        continue
                    for tk, n, tr in con.execute(f"""SELECT ticker, max(n), arg_max(trend, n) FROM '{CHAIN}'
                            WHERE tf = ? AND date = ? AND ev = 'exit' AND dir = 'up' GROUP BY 1""", [tf, lb]).fetchall():
                        e = out.setdefault((tf, str(tk).upper()), {"bar": lb, "n": 0, "trend": None, "brk": None})
                        e["brk"] = [int(n), tr]; e["brk_bar"] = lb
    except Exception:
        log.debug("struct chain_now_map failed", exc_info=True)
    _CHAIN_NOW[0], _CHAIN_NOW[1] = time.time(), out
    return out


def _same_week(week_bar: str, day: str) -> bool:
    """1W bars are stamped on the week's Sunday — the scan day belongs to that week."""
    from datetime import date
    try:
        return 0 <= (date.fromisoformat(day[:10]) - date.fromisoformat(week_bar[:10])).days < 7
    except Exception:
        return False


def attach_latest(results: list) -> list:
    """Ultra rows: `struct` = marks of the row's own scan date only; `st_chain` = {"1d" | "1w": {"n", "trend", "brk"}} — the ⛓ chain
    of the current box and an up exit from a ≥ 3 chain, only when the row's scan date is the store's last 1D bar (1W: in that
    bar's week)."""
    m = latest_map()
    meta = _meta()
    last = meta.get("last_bar") or max((v[0] for v in m.values()), default="")
    cn = chain_now_map()
    for r in results:
        tk = (r.get("ticker") or "").upper()
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or last   # no date on the row → the store's last bar
        st = m.get(tk)
        if st and sd == st[0]:
            r["struct"] = st[1]; r["struct_date"] = st[0]
        if sd != last:
            continue                                     # the chain state is today's (store) state — not an older scan date
        ch = {}
        for tf in ("1d", "1w"):
            e = cn.get((tf, tk))
            if not e or not (e["bar"] == sd if tf == "1d" else _same_week(e["bar"], sd)):
                continue
            ch[tf] = {"n": e["n"], "trend": e["trend"], "brk": e["brk"]}
        if ch:
            r["st_chain"] = ch
    return results


def chain_text(chips: list) -> str:
    """'⛓3↗↑ ⛓4→' — the ⛓ chips of a bar (CSV)."""
    out = []
    for ev, dr, n, tr in chips:
        t = f"⛓{n}{TREND_ARROW.get(tr, '')}"
        out.append(t + ("↑" if dr == "up" else "↓") if ev == "exit" else t + " now" if ev == "now" else t)
    return " ".join(out)


def text(marks: list) -> str:
    """'▭△╲3↑ ╲↓' — the chip text of a bar's marks (CSV)."""
    return " ".join("".join(GLYPH[k] for k in kd.split()) + (str(n) if n > 1 else "") + ("↑" if dr == "up" else "↓")
                    for dr, kd, nw, n in marks)


if __name__ == "__main__":
    sys.path.insert(0, HERE)
    logging.disable(logging.WARNING)
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 4, full="--full" in sys.argv)
    else:
        t = sys.argv[1] if len(sys.argv) > 1 else "AMD"
        m = for_ticker(t)
        for d in sorted(m)[-15:]:
            print(d, text(m[d]))
        for tf in ("1d", "1w"):
            ch, st = chain_for_ticker(t, tf)
            print(tf, "⛓", {d: chain_text(ch[d]) for d in sorted(ch)[-6:]}, "now", st)
