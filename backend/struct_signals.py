"""🧩 STRUCT row + Ultra filters (2026-12-06, user: "es axali signalebi momwons da minda rom tableshi erti xazi iyos da aseve
ultra screenershi parametrebshi rom mqondes").

The marks of the Superchart 🧩 Struct layer (ai_journal/structure.py, STRUCT v2, causal — the same marks as the TradingView
script "261206 Structure Confluence ▭△╲"): on a bar where something broke, every same-direction kind that broke within the
last WINDOW (3) bars:
  ▭ box   exit from a tracked base (bases.track_causal, 20-bar same-direction cooldown)
  △ tri   triangle break (triangles.track_causal, ≥ 8 touches)
  ╲ tl    LuxAlgo-style sloped pivot line (14-bar pivots, ATR/14 slope)
Display layer. What the history says: research_out/structure_confluence_desc (descriptive, 2021-26 = in-sample).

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
STORE = os.path.join(ROOT, "data", "struct_signals.parquet")
META = os.path.join(ROOT, "data", "struct_signals.meta.json")
LOOK = 2500                      # ≥ the whole Studio 1D history (2021-05 →, = the chart's max); live and store share the start
GLYPH = {"box": "▭", "tri": "△", "tl": "╲"}


def _marks_of(g) -> list:
    """[(date, dir, kinds str, new str, n)] for one ticker's bars (oldest first, columns date/high/low/close/atr_14)."""
    from ai_journal.structure import box_causal, tri_causal, tl_lines, _marks, TRI_TOUCH, WINDOW
    if len(g) < 60:
        return []
    d = [str(x)[:10] for x in g["date"]]
    h, l, c, a = (g[k].to_numpy(float) for k in ("high", "low", "close", "atr_14"))
    _, bx = box_causal(h, l, c, a)
    _, tb = tri_causal(h, l, c, a, min_touch=TRI_TOUCH)
    _, tl = tl_lines(d, h, l, c)
    ev = [{**e, "date": d[e["i"]]} for e in bx] + [{**e, "date": d[e["i"]]} for e in tb] + tl
    return [(m["date"], m["dir"], " ".join(m["kinds"]), " ".join(m["new"]), m["n"]) for m in _marks(ev, WINDOW)]


_G = None
_IDX: dict = {}


def _one(tk):
    g = _G.iloc[_IDX[tk]].reset_index(drop=True)
    return [(tk, *m) for m in _marks_of(g)]


def build(workers: int = 4) -> None:
    import multiprocessing as mp
    import pandas as pd
    from ai_journal.spike_zones import _load
    global _G, _IDX
    t0 = time.time()
    _G = _load("1d", None, LOOK).sort_values(["ticker", "date"]).reset_index(drop=True)
    _G["date"] = _G["date"].astype(str).str[:10]
    _IDX = _G.groupby("ticker", sort=False).indices
    tickers = sorted(_IDX)
    last_bar = str(_G["date"].max())
    rows = []
    with mp.get_context("fork").Pool(workers) as pool:
        for i, r in enumerate(pool.imap_unordered(_one, tickers, chunksize=8)):
            rows += r
            if (i + 1) % 1000 == 0:
                print(f"  {i + 1}/{len(tickers)} {time.time() - t0:.0f}s marks {len(rows):,}", flush=True)
    out = pd.DataFrame(rows, columns=["ticker", "date", "dir", "kinds", "new", "n"])
    out["n"] = out["n"].astype("int8")
    if len(out) == 0 or len(tickers) < 1000:
        raise SystemExit(f"struct store: only {len(tickers)} tickers / {len(out)} marks — not replacing the store")
    tmp = STORE + ".tmp"
    out.to_parquet(tmp, index=False)
    os.replace(tmp, STORE)
    meta = {"last_bar": last_bar, "tickers": len(tickers), "marks": int(len(out)), "built": time.strftime("%Y-%m-%d %H:%M"),
            "lookback": LOOK, "secs": round(time.time() - t0)}
    with open(META + ".tmp", "w") as f:
        json.dump(meta, f)
    os.replace(META + ".tmp", META)
    last = out[out.date == last_bar]
    print(f"struct store: {len(tickers):,} tickers · {len(out):,} marks · last bar {last_bar} "
          f"({len(last):,} marks: ↑{(last.dir == 'up').sum()} ↓{(last.dir == 'down').sum()}) · {time.time() - t0:.0f}s")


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


def attach_bars(result: list, ticker: str) -> None:
    """Superchart /api/bar_signals (tf=1d): `struct` = [[dir, kinds, new, n], …] on the bars that carry a mark."""
    if not result:
        return
    last = str(result[-1].get("date"))[:10]
    m = for_ticker(ticker, last)
    for b in result:
        e = m.get(str(b.get("date"))[:10])
        if e:
            b["struct"] = e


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


def attach_latest(results: list) -> list:
    """Ultra rows: `struct` = marks of the row's own scan date only."""
    m = latest_map()
    last = _meta().get("last_bar") or max((v[0] for v in m.values()), default="")
    for r in results:
        st = m.get((r.get("ticker") or "").upper())
        if not st:
            continue
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or last   # no date on the row → the store's last bar
        if sd != st[0]:
            continue
        r["struct"] = st[1]; r["struct_date"] = st[0]
    return results


def text(marks: list) -> str:
    """'▭△╲3↑ ╲↓' — the chip text of a bar's marks (CSV)."""
    return " ".join("".join(GLYPH[k] for k in kd.split()) + (str(n) if n > 1 else "") + ("↑" if dr == "up" else "↓")
                    for dr, kd, nw, n in marks)


if __name__ == "__main__":
    sys.path.insert(0, HERE)
    logging.disable(logging.WARNING)
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(int(sys.argv[2]) if len(sys.argv) > 2 else 4)
    else:
        t = sys.argv[1] if len(sys.argv) > 1 else "AMD"
        m = for_ticker(t)
        for d in sorted(m)[-15:]:
            print(d, text(m[d]))
