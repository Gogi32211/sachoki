"""⚖️ Evidence count — how many independent, separately validated axes agree on / around a bar.

BOTTOM_EVIDENCE_V1 (2026-10-13, research_out/BOTTOM_EVIDENCE_V1.md): on 482k anchor bars (new 10-day
low or floor retest, S&P 500 + Nasdaq, 2024-26 read once) the count of agreeing axes is a monotone
bottom ladder — 0 axes → 6 % confirmed bottoms, 5+ → 25 %, Spearman 1.00, R(≥4/≤1) 1.256 [1.17, 1.35]
with the candle held fixed, 5/5 years, inside both anchor types. Each axis alone lifts only ×1.01-1.09.
What the count buys is IDENTIFICATION and a VETO, not alpha: xbook −16 pp at N=0 → ≈ 0 at N≥5.
The row is descriptive. It never says which way, and it is not an entry signal on its own.

Axes (a letter each; "present" = seen in t-2..t, 🔄+ on t only):
  E EDGE   any Edge-board family fired
  C CONF   served CONF (conf_ext, else conf) > 0 — the study's CONF-not-negative axis (p80 cut = 0)
  A ANAT   ▽△ anatomy REVERSAL with RS intact (🔻💪), from data/anatomy_signals.parquet
  M ECHO   4H REV and 1H REV both printed in the session
  T TURN+  🔄+ ≥ 50 or a jump of ≥ +25 over the previous bar
  V VOL    volume ≥ 2 × mean of the prior 20 bars (climax)
  S STRUCT Wyckoff SPRING token or a 25-bar coil (range ≤ 35 % of its low)
  Q QUAL   close > EMA200 and close/SPY > EMA200 of the ratio (RS intact)
"""
from __future__ import annotations

import logging
import os
import time

import numpy as np

log = logging.getLogger("uvicorn")
AXES = (("E", "EDGE"), ("C", "CONF"), ("A", "ANAT"), ("M", "ECHO"), ("T", "TURN+"), ("V", "VOL"), ("S", "STRUCT"), ("Q", "QUAL"))
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SPY: list = [0.0, {}]          # [ts, {date: close}]
_ANAT: dict = {}                # ticker -> (ts, {date: True})


def _spy_map(ttl: int = 3600) -> dict:
    if _SPY[1] and time.time() - _SPY[0] < ttl:
        return _SPY[1]
    try:
        import duckdb
        from studio.paths import db_path
        c = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        rows = c.execute("SELECT CAST(date AS VARCHAR)[:10], close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchall()
        c.close()
        _SPY[0], _SPY[1] = time.time(), {d: float(x) for d, x in rows if x is not None}
    except Exception:
        log.debug("evidence: SPY map unavailable", exc_info=True)
    return _SPY[1]


def _anat_days(ticker: str, ttl: int = 3600) -> dict:
    """{date: True} for the ticker's 🔻💪 sessions (anatomy verdict 'rev' with RS intact)."""
    hit = _ANAT.get(ticker)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    out: dict = {}
    try:
        import pyarrow.parquet as pq
        path = os.path.join(_ROOT, "data", "anatomy_signals.parquet")
        if os.path.exists(path):
            t = pq.read_table(path, columns=["date", "v", "rs"], filters=[("ticker", "==", ticker)]).to_pandas()
            m = (t["v"] == "rev") & t["rs"].fillna(False).astype(bool)
            out = {str(d)[:10]: True for d in t.loc[m, "date"]}
    except Exception:
        log.debug("evidence: anatomy read failed", exc_info=True)
    _ANAT[ticker] = (time.time(), out)
    return out


def _ema(x: np.ndarray, span: int) -> np.ndarray:
    a = 2.0 / (span + 1); out = np.full(len(x), np.nan); prev = np.nan
    for i, v in enumerate(x):
        if not np.isfinite(v):
            out[i] = prev; continue
        prev = v if not np.isfinite(prev) else a * v + (1 - a) * prev
        out[i] = prev
    return out


def _f(v, default=np.nan) -> float:
    try:
        return float(v) if v is not None else default
    except Exception:
        return default


def attach_bars(result: list, ticker: str) -> None:
    """Per-bar ⚖️ for the Superchart (chronological api_bar_signals rows, tf=1d). Adds ev_n (0..8) and
    ev_ax (letters of the axes present in the window, 🔄+ marked only when on this bar)."""
    n = len(result)
    if n == 0:
        return
    dates = [str(b.get("date"))[:10] for b in result]
    close = np.array([_f(b.get("close")) for b in result]); high = np.array([_f(b.get("high")) for b in result])
    low = np.array([_f(b.get("low")) for b in result]); vol = np.array([_f(b.get("volume")) for b in result])
    spy = _spy_map(); spyv = np.array([_f(spy.get(d)) for d in dates])
    e200 = _ema(close, 200)
    ratio = np.where(np.isfinite(spyv) & (spyv > 0), close / spyv, np.nan); r200 = _ema(ratio, 200)
    anat = _anat_days(ticker.upper())
    per = np.zeros((n, len(AXES)), dtype=bool)
    for i, b in enumerate(result):
        per[i, 0] = bool(b.get("edges"))
        cf = b.get("conf_ext"); cf = b.get("conf") if cf is None else cf
        per[i, 1] = _f(cf, -1.0) > 0
        per[i, 2] = dates[i] in anat
        per[i, 3] = bool(b.get("h4_rev_today")) and bool(b.get("h1_rev_today"))
        tp = _f(b.get("turn_plus")); tpp = _f(result[i - 1].get("turn_plus")) if i > 0 else np.nan
        per[i, 4] = (np.isfinite(tp) and tp >= 50) or (np.isfinite(tp) and np.isfinite(tpp) and tp - tpp >= 25)
        if i >= 20 and np.isfinite(vol[i]):
            m20 = np.nanmean(vol[i - 20:i]); per[i, 5] = np.isfinite(m20) and m20 > 0 and vol[i] >= 2 * m20
        coil = False
        if i >= 25:
            hi, lo = np.nanmax(high[i - 25:i]), np.nanmin(low[i - 25:i])
            coil = np.isfinite(hi) and np.isfinite(lo) and lo > 0 and (hi - lo) / lo <= 0.35
        per[i, 6] = ("SPRING" in (b.get("wy523") or [])) or coil
        q = np.isfinite(e200[i]) and i >= 200 and close[i] > e200[i]
        if q and np.isfinite(r200[i]) and np.isfinite(ratio[i]):
            q = ratio[i] > r200[i]
        per[i, 7] = bool(q)
    for i, b in enumerate(result):
        win = per[max(0, i - 2):i + 1].any(axis=0); win[4] = per[i, 4]          # 🔄+ counts on this bar only
        b["ev_n"] = int(win.sum())
        b["ev_ax"] = "".join(code for (code, _), on in zip(AXES, win) if on)
    # ⚖️W (2026-10-24, user): the WEEKLY count — an axis counts if it was present on ANY day of the ISO week (the
    # per-day flags, not the 3-bar window), stamped on the week's last trading day like 📶 TC·W. The final week is
    # left out until its last NYSE session (an unfinished week would repaint). Descriptive, never measured.
    import datetime as _dt
    from nyse_periods import period_over
    wk = [_dt.date.fromisoformat(d).isocalendar()[:2] for d in dates]
    j = 0
    while j < n:
        k = j
        while k + 1 < n and wk[k + 1] == wk[j]:
            k += 1
        if k + 1 < n or period_over(dates[k]):
            u = per[j:k + 1].any(axis=0)
            result[k]["evw_n"] = int(u.sum())
            result[k]["evw_ax"] = "".join(code for (code, _), on in zip(AXES, u) if on)
        j = k + 1


_VOL: list = [0.0, {}]        # [ts, {ticker: (date, volume)}]


def _latest_vol_map(ttl: int = 3600) -> dict:
    if _VOL[1] and time.time() - _VOL[0] < ttl:
        return _VOL[1]
    try:
        import duckdb
        from studio.paths import db_path
        c = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        rows = c.execute("""SELECT ticker, CAST(max(date) AS VARCHAR)[:10], arg_max(volume, date) FROM bars
                            WHERE universe<>'index' AND date >= current_date - INTERVAL 10 DAY GROUP BY 1""").fetchall()
        c.close()
        _VOL[0], _VOL[1] = time.time(), {str(t).upper(): (d, float(v)) for t, d, v in rows if v is not None}
    except Exception:
        log.debug("evidence: latest volume map unavailable", exc_info=True)
    return _VOL[1]


_STORE: list = [0.0, {}]      # [ts, {ticker: (date, ev_n, ev_ax)}]


def latest_map(ttl: int = 1800) -> dict:
    """{ticker: (date, ev_n, ev_ax)} — the last row per ticker of data/evidence.parquet (evidence_build.py,
    nightly). The exact Superchart definition (3-bar window on every axis), so the screener can print the
    real count instead of a floor whenever the store's last date is the row's bar date."""
    if _STORE[1] and time.time() - _STORE[0] < ttl:
        return _STORE[1]
    out: dict = {}
    try:
        path = os.path.join(_ROOT, "data", "evidence.parquet")
        if os.path.exists(path):
            import duckdb
            with duckdb.connect() as _c:                  # own connection, never the shared default (deadlock 2026-11-11)
                rows = _c.execute(f"""SELECT ticker, arg_max(date, date), arg_max(ev_n, date), arg_max(ev_ax, date)
                                  FROM '{path}' GROUP BY 1""").fetchall()
            out = {str(t).upper(): (str(d)[:10], int(n), str(a or "")) for t, d, n, a in rows}
    except Exception:
        log.debug("evidence: store unavailable", exc_info=True)
    _STORE[0], _STORE[1] = time.time(), out
    return out


def attach_latest(results: list) -> list:
    """⚖️ for screener rows (latest bar). EDGE honours the 3-bar window (latest_edges_map ages ≤ 2); the
    other axes read the ticker's last bar, and CONF is only evaluable on enriched rows (conf_ext /
    conf_score present) — ev_partial marks rows where an axis could not be read, so ev_n there is a
    floor, not the Superchart's number."""
    try:
        from edge_replay import latest_edges_map
        emap = latest_edges_map(lookback=2, build=False)
    except Exception:
        emap = {}
    try:
        from bottom_anatomy import latest_anatomy_map
        amap = latest_anatomy_map()
    except Exception:
        amap = {}
    try:
        from vol15_latest import latest_intraday_map
        imap = latest_intraday_map()
    except Exception:
        imap = {}
    vmap = _latest_vol_map(); smap = latest_map()
    for r in results:
        tk = (r.get("ticker") or "").upper(); ax = []; partial = False
        vd = vmap.get(tk); sd = str(r.get("scan_date") or r.get("vol15_date") or (vd[0] if vd else "") or "")[:10]
        st = smap.get(tk)
        if st and sd and st[0] == sd:            # nightly store covers this bar → the exact Superchart count
            r["ev_n"], r["ev_ax"], r["ev_partial"] = st[1], st[2], False
            continue
        if emap.get(tk) or r.get("edges"):
            ax.append("E")
        cf = r.get("conf_ext"); cf = r.get("conf_score") if cf is None else cf; cf = r.get("conf") if cf is None else cf
        if cf is None:
            partial = True
        elif _f(cf, -1.0) > 0:
            ax.append("C")
        a = amap.get(tk) or {}
        if a.get("v") == "rev" and a.get("rs"):
            ax.append("A")
        mt = imap.get((tk, sd)) or {}
        if not mt:
            partial = True
        elif mt.get("rev_4h") and mt.get("rev_1h"):
            ax.append("M")
        if _f(r.get("turn_plus"), -1.0) >= 50:
            ax.append("T")
        av = _f(r.get("avg_vol"))
        if vd and np.isfinite(av) and av > 0:
            if vd[1] >= 2 * av:
                ax.append("V")
        else:
            partial = True
        if bool(r.get("wyc_spring")):          # the 25-bar coil needs history the row does not carry
            ax.append("S")
        c, e200 = _f(r.get("last_price") or r.get("close") or r.get("price")), _f(r.get("ema200"))
        if np.isfinite(c) and np.isfinite(e200) and c > e200 and bool(r.get("rs_intact")):
            ax.append("Q")
        r["ev_n"] = len(ax); r["ev_ax"] = "".join(ax); r["ev_partial"] = bool(partial)
    return results
