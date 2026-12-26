"""anat_hl.py — ▽△ fields + HL💪🏆 (higher low with RS) on every bar of /api/bar_signals (2026-10-22).

User (SNDK 2026-03-09 → 03-30): the second bottom was 8 % ABOVE the first, both with 💪🏆 — not a TC
Double Bottom (TC needs the two lows within ~3 % and only fires on the break of the middle peak), but in
an uptrend a higher low held with relative strength is the stronger picture. "csv-shic chavcero".

DEFINITION (display / export only — UNMEASURED, no edge claimed)
  bottom bar  ▽△ v in (rev, shake) on the nightly anatomy store, with 💪 (close/SPY > EMA200, store `rs`)
              AND 🏆 (close / sector ETF > EWM span 200, min 120 — the edges' 🏆RS formula, SPY fallback)
  HL💪🏆 at t  t is a bottom bar AND at least one bottom bar exists in t-30 .. t-10, and low[t] is ABOVE
              the lowest low of those earlier bottom bars. anat_hl_ref = that earlier bar's date,
              anat_hl_pct = low[t] / low[ref] - 1 (%).

  LL💪🏆 at t  (2026-10-22, after HL_RS_V1) t is a bottom bar AND at least one bottom bar exists in t-30 .. t-10, and
              low[t] is AT OR BELOW the lowest of them — an undercut of the earlier 💪🏆 bottom with RS still intact.
              anat_ll_ref / anat_ll_pct (≤ 0 %). In HL_RS_V1 this comparison arm scored +1.92 VERIFY / +1.00 MINE vs
              control (HL +1.03 / +0.45) — a lead, confirmed only by the sealed forward test LL_RS_FWD_V1.

Fields set on each bar dict: anat_v, anat_s, anat_rs, anat_rs_sec, anat_hl (bool), anat_hl_ref, anat_hl_pct,
anat_ll (bool), anat_ll_ref, anat_ll_pct.
One source for the ▽△ chip, the Superchart CSV and bulk_export.
"""
from __future__ import annotations
import os
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
_S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
        "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU",
        "Communication Services": "XLC", "Real Estate": "XLRE"}
WIN_LO, WIN_HI = 10, 30


def _bench():
    """(etf price DataFrame indexed by date-str, sector map) — edge_replay's loader, then topped up from the DB.
    2026-10-23: edge_replay only extends etf_px.parquet when it is > 5 days stale (and caches it for the process
    lifetime), so the LAST 1-5 sessions had no ETF price → 🏆 sector-RS read False on exactly the bars the Ultra
    'today' / '≤5d' chips look at (10-22: 17 🔻🏆 'today' vs 313 the day before). SPY + the XL* ETFs are in the
    bars table (universe 'index') up to the latest session, so every missing date is filled from there."""
    px, smap = None, {}
    try:
        import edge_replay as ER
        px, smap = ER._load_rs_ref()
        if px is not None:
            px = px.copy(); px.index = px.index.astype(str).str[:10]
    except Exception:
        px = None
    if px is None:
        import json
        px = pd.read_parquet(os.path.join(HERE, "..", "data", "etf_px.parquet")); px.index = px.index.astype(str).str[:10]
        smap = json.load(open(os.path.join(HERE, "..", "data", "sector_map.json")))
    try:
        import duckdb
        from studio.paths import db_path
        cols = [c for c in px.columns]
        con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        try:
            Z = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars
                WHERE universe = 'index' AND ticker IN ({','.join("'" + c + "'" for c in cols)}) AND date > DATE '{px.index.max()}'
                GROUP BY 1, 2""").fetchdf()
        finally:
            con.close()
        if len(Z):
            fx = Z.pivot(index="d", columns="ticker", values="c").reindex(columns=cols)
            px = pd.concat([px, fx[~fx.index.isin(px.index)]]).sort_index()
    except Exception:
        pass
    return px, smap or {}


def compute(ticker: str) -> dict:
    """{date: {anat_v, anat_s, anat_rs, anat_rs_sec, anat_hl, anat_hl_ref, anat_hl_pct}} over the ticker's full history."""
    import duckdb
    import pyarrow.parquet as pq
    from studio.paths import DATA_DIR, db_path
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    tk = ticker.upper().strip()
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        from studio.fill_paths import bars_con, with_fill; con = bars_con(con, tk)
        B = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, low, close FROM bars WHERE ticker = ? AND universe <> 'index'
            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {U}) = 1 ORDER BY date""", [tk]).fetchdf()
    finally:
        con.close()
    if B.empty:
        return {}
    path = os.path.join(DATA_DIR, "anatomy_signals.parquet")
    A = pd.concat([pq.read_table(p, columns=["date", "v", "s", "rs"], filters=[("ticker", "==", tk)]).to_pandas() for p in with_fill(path)]) if os.path.exists(path) else pd.DataFrame(columns=["date", "v", "s", "rs"])
    A["date"] = A["date"].astype(str).str[:10]
    A = A.drop_duplicates("date").set_index("date").reindex(B.d)
    v = A["v"].fillna("").astype(str).to_numpy()
    s = pd.to_numeric(A["s"], errors="coerce").to_numpy()
    rs = A["rs"].astype("boolean").fillna(False).to_numpy(dtype=bool)
    px, smap = _bench()
    et = _S2E.get(smap.get(tk, ""), None)
    col = et if (et and et in px.columns) else "SPY"
    b = pd.Series(B.d.to_numpy()).map(px[col]).to_numpy(float)
    cl = B["close"].to_numpy(float)
    with np.errstate(invalid="ignore", divide="ignore"):
        ratio = cl / b
    ema = pd.Series(ratio).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    sec = (ratio > ema) & ~np.isnan(ema) & ~np.isnan(ratio)
    # 🏆 age (2026-11-07, RS_AGE_V1 2/3 SUPPORTED, user "samive"): consecutive bars sector-RS intact up to t, over the full
    # history. 1-20 = fresh RS (−0.3..−0.6 vs held RS, same date × momentum), ≥ 21 = held (+0.48 over fresh). Forward read
    # RS_AGE_FWD_V1 ≥ 2028-02-07 before any gate change. Display only.
    idx = np.arange(len(sec)); st_ = sec & ~np.r_[False, sec[:-1]]
    age = np.where(sec, idx - np.maximum.accumulate(np.where(st_, idx, 0)) + 1, 0)
    low = B["low"].to_numpy(float); D = B.d.to_numpy()
    bottom = np.isin(v, ["rev", "shake"]) & rs & sec
    out = {}
    for i in range(len(B)):
        hl, ref, pct = False, "", None
        ll, lref, lpct = False, "", None
        if bottom[i]:
            lo_j = max(0, i - WIN_HI); hi_j = i - WIN_LO
            if hi_j >= lo_j:
                cand = [j for j in range(lo_j, hi_j + 1) if bottom[j]]
                if cand:
                    j = min(cand, key=lambda q: low[q])
                    if low[i] > low[j]:
                        hl, ref, pct = True, D[j], round(100 * (low[i] / low[j] - 1), 2)
                    else:
                        ll, lref, lpct = True, D[j], round(100 * (low[i] / low[j] - 1), 2)
        out[D[i]] = {"anat_v": v[i] or None, "anat_s": (None if s[i] != s[i] else int(s[i])), "anat_rs": bool(rs[i]),
                     "anat_rs_sec": bool(sec[i]), "anat_rs_age": int(age[i]), "anat_rs_bench": col, "anat_hl": hl, "anat_hl_ref": ref or None, "anat_hl_pct": pct,
                     "anat_ll": ll, "anat_ll_ref": lref or None, "anat_ll_pct": lpct}
    return out


def attach_bars(result, ticker: str):
    """Set the ▽△ / HL fields on each bar dict in `result` (a list of bar dicts with 'date'). Never raises."""
    try:
        m = compute(ticker)
        for bar in result:
            f = m.get(str(bar.get("date"))[:10])
            if f:
                bar.update(f)
    except Exception:
        pass
    return result


_LATEST: list = [0.0, {}]


def latest_map(ttl: int = 3600, max_age: int = 5) -> dict:
    """Whole-universe HL / LL state on each ticker's LAST bar, for the Ultra screener (2026-10-22, user "LL💪🏆 daamate
    ultra screenershi"). Same definitions as compute(); vectorised over the universe, cached `ttl` seconds.
    {ticker: {ll, ll_pct, ll_ref, ll_age, hl, hl_pct, hl_ref, hl_age, rs_sec, sec_b, sec_age}} — ll_age / hl_age = bars
    since the most recent LL💪🏆 / HL💪🏆 within the last `max_age` bars (0 = today), None if none.
    sec_b / sec_age (2026-10-23, user "calke marto seqtoruli RS mxardachera rogorc Today, aseve bolo 5 dgeshi"):
    a ▽△ 🔻/🌀 bottom with 🏆 sector-RS — 💪 SPY-RS NOT required. Only tickers with something to show are returned."""
    import time, duckdb
    from studio.paths import DATA_DIR, db_path
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    if _LATEST[1] and time.time() - _LATEST[0] < ttl:
        return _LATEST[1]
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        B = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, low, close FROM bars
            WHERE universe <> 'index' AND date >= (SELECT max(date) FROM bars) - INTERVAL 560 DAY
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    finally:
        con.close()
    path = os.path.join(DATA_DIR, "anatomy_signals.parquet")
    A = pd.read_parquet(path, columns=["ticker", "date", "v", "rs"])
    A["date"] = A["date"].astype(str).str[:10]
    A = A.drop_duplicates(["ticker", "date"]).set_index(["ticker", "date"]).reindex(pd.MultiIndex.from_arrays([B.ticker, B.d]))
    v = A["v"].fillna("").astype(str).to_numpy(); rs = A["rs"].astype("boolean").fillna(False).to_numpy(dtype=bool)
    px, smap = _bench()
    tk = B.ticker.to_numpy(); D = B.d.to_numpy(); low = B["low"].to_numpy(float); cl = B["close"].to_numpy(float)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(B)]
    out = {}
    for s0, e0 in zip(starts, ends):
        t = tk[s0]
        et = _S2E.get(smap.get(t, ""), None); col = et if (et and et in px.columns) else "SPY"
        with np.errstate(invalid="ignore", divide="ignore"):
            ratio = cl[s0:e0] / pd.Series(D[s0:e0]).map(px[col]).to_numpy(float)
        ema = pd.Series(ratio).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
        sec = (ratio > ema) & ~np.isnan(ema) & ~np.isnan(ratio)
        anat_b = np.isin(v[s0:e0], ["rev", "shake"])
        bottom = anat_b & rs[s0:e0] & sec
        secb = anat_b & sec
        lo = low[s0:e0]; n = e0 - s0
        rec = {"rs_sec": bool(sec[-1]) if n else False, "ll": False, "hl": False, "ll_age": None, "hl_age": None,
               "sec_b": bool(secb[-1]) if n else False, "sec_age": None}
        for age in range(0, max_age + 1):
            if n - 1 - age >= 0 and secb[n - 1 - age]:
                rec.update(sec_age=age, sec_date=D[s0 + n - 1 - age]); break
        for age in range(0, max_age + 1):
            i = n - 1 - age
            if i < WIN_HI or not bottom[i]:
                continue
            cand = [j for j in range(i - WIN_HI, i - WIN_LO + 1) if bottom[j]]
            if not cand:
                continue
            j = min(cand, key=lambda q: lo[q])
            pct = round(100 * (lo[i] / lo[j] - 1), 2)
            if lo[i] > lo[j]:
                if age == 0:
                    rec.update(hl=True, hl_pct=pct, hl_ref=D[s0 + j])
                if rec["hl_age"] is None:
                    rec.update(hl_age=age, hl5_pct=pct, hl5_ref=D[s0 + j], hl_date=D[s0 + i])
            else:
                if age == 0:
                    rec.update(ll=True)
                if rec["ll_age"] is None:
                    rec.update(ll_age=age, ll_pct=pct, ll_ref=D[s0 + j], ll_date=D[s0 + i])
        if rec["ll"] or rec["hl"] or rec["ll_age"] is not None or rec["hl_age"] is not None or rec["rs_sec"] or rec["sec_age"] is not None:
            out[t] = rec
    _LATEST[0] = time.time(); _LATEST[1] = out
    return out
