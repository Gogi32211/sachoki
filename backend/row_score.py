"""🎚 row scores A / B / C for the app (2026-11-29, user "1 da 2 ertad gaakete … B da C score mainc gvqondes").

Reads data/row_score.parquet (sym, d, A, B, C, *_dec), written nightly by the Analytics lake node N6.1 (analytics/n61_rowscore.py)
from FROZEN points (research_out/row_score3/frozen_points.json, 2004-21 only). Liquid bars only (close ≥ 8, $vol ≥ 3M).
Bars: row_a / row_b / row_c (score) and row_ad / row_bd / row_cd (same-day decile 1-10). Display + research; not a Brain gate.
Descriptive result (RESULT_RAW.md): score A top − bottom same-year decile, raw close t+20, 2022-26 +2.37 (5/5 years), factor-free +0.46."""
from __future__ import annotations

import os
import time

PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "row_score.parquet")
HIST = os.path.join(os.path.dirname(PATH), "hist", "row_score_hist.parquet")   # 2003-2017, hist_build/hist_arrows_rowscore.py
WHY = os.path.join(os.path.dirname(PATH), "row_why.parquet")          # N6.2 breakdown strings (row␟vote␟detail ␞ …)
_LATEST: list = [0.0, 0.0, {}]          # loaded-at, file mtime, {SYM: (date, A, B, C, Ad, Bd, Cd)}


def _q(sql: str, params=None):
    import duckdb
    with duckdb.connect() as c:          # own connection, never the shared default
        return c.execute(sql, params or []).fetchall()


def attach_bars(result: list, ticker: str) -> None:
    """1D /api/bar_signals: row_a … row_cd on the bars that have a score."""
    if not result or not os.path.exists(PATH):
        return
    lo = str(result[0].get("date"))[:10]
    rows = _q(f"SELECT d, A, B, C, A_dec, B_dec, C_dec FROM '{PATH}' WHERE sym = ? AND d >= ?", [ticker.upper(), lo])
    if lo < "2018-01-02" and os.path.exists(HIST):      # 2003-2017 (2026-12-10): hist_build/hist_arrows_rowscore.py, same frozen points
        rows += _q(f"SELECT d, A, B, C, A_dec, B_dec, C_dec FROM '{HIST}' WHERE sym = ? AND d >= ?", [ticker.upper(), lo])
    m = {str(d)[:10]: v for d, *v in rows}
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v:
            b["row_a"], b["row_b"], b["row_c"], b["row_ad"], b["row_bd"], b["row_cd"] = (int(x) for x in v)
    # 🎚 tooltip breakdown (2026-11-30, user): which rows make each score — analytics/n62_rowwhy.py, last 300 sessions
    if os.path.exists(WHY):
        w = {str(d)[:10]: v for d, *v in _q(f"SELECT d, A_why, B_why, C_why FROM '{WHY}' WHERE sym = ? AND d >= ?", [ticker.upper(), lo])}
        for b in result:
            v = w.get(str(b.get("date"))[:10])
            if v and "row_a" in b:
                b["row_why_a"], b["row_why_b"], b["row_why_c"] = v


def latest_map(ttl: int = 1800) -> dict:
    if not os.path.exists(PATH):
        return {}
    mt = os.path.getmtime(PATH)
    if _LATEST[2] and time.time() - _LATEST[0] < ttl and _LATEST[1] == mt:
        return _LATEST[2]
    rows = _q(f"""SELECT sym, d, A, B, C, A_dec, B_dec, C_dec FROM '{PATH}'
                  WHERE CAST(d AS DATE) >= (SELECT max(CAST(d AS DATE)) FROM '{PATH}') - INTERVAL 10 DAY""")
    out: dict = {}
    for sym, d, *v in rows:
        out.setdefault(str(sym).upper(), {})[str(d)[:10]] = tuple(int(x) for x in v)
    _LATEST[:] = [time.time(), mt, out]
    return out


def attach_latest(results: list) -> list:
    """Ultra rows: the score of the row's own scan date (else the newest scored session)."""
    m = latest_map()
    newest = max((d for v in m.values() for d in v), default="")
    for r in results:
        ev = m.get((r.get("ticker") or "").upper())
        if not ev:
            continue
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or newest
        v = ev.get(sd)
        if v:
            r["row_a"], r["row_b"], r["row_c"], r["row_ad"], r["row_bd"], r["row_cd"] = v
            r["row_date"] = sd
    return results
