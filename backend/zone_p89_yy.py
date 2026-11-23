"""BYY / SYY — zone P89 follow-through chips on the Superchart EDGE row (2026-11-23, user "ori signali davamatot BYY gasvlistvis
zemotken da SYY gasvlistvis qvemotken. EDGE-s zolshi rom davamatot"). DISPLAY ONLY — not a validated Edge setup.

Zone = zones_v2 (research_out/zone_1m_anatomy/spring_zone.py, the zone_pcross store definition): a 20-bar box whose range is
<= 3.5 ATR becomes active on the bar it qualifies (Z0) and stays active until a close beyond the box ± 0.5 ATR (or 120 bars).
P89 = open < EMA89(close) < close (span 89, adjust=False; first 200 bars ignored).
For an in-zone P89 on bar t, scan q = t+1..t+3:
  BYY  on the first q with close[q] > high[t] and no low below low[t] on t+1..q  (the P89 bar held and was taken out upward)
  SYY  on the first q with close[q] < low[t], before any BYY                    (closed back under the P89 bar)
  NYY  on the first q that BOTH trades under low[t] and closes above high[t]    (outside bar: spring + reclaim in one bar; user
       2026-11-23 "arc iqit da arc aqet" — neither; lets NYY→BYY / NYY→SYY sequences be read, the NYY bar is often a new P89)
Stamped on bar q = known at q's close (no history rewritten). Computed on the bars the chart fetched (incl. the 600-bar warm-up),
like 🏛 TR, so a zone near the very first fetched bar can differ with the window.

Research (research_out/zone_last_p89/sp50, 50 random current S&P 500 names 2004-26 = survivor list, descriptive):
  BYY 54 % of in-zone P89 · 15 % of them are the zone's last P89 before an UP exit (vs 3-5 % otherwise) · Book60 from BYY +2.37 %.
  SYY 23 % · 39 % are the last P89 before a DOWN exit (vs 6 % for BYY) · but Book60 LONG from SYY +3.36 % (shakeout, not a short).
  Neither entry adds money over the P89 itself; the separation is already in the price by t+3."""
import numpy as np
import pandas as pd


def _zones_v2(h, l, c, atrp):
    n = len(c); zid = np.full(n, -1)
    rlo = pd.Series(l).rolling(20).min().to_numpy(); rhi = pd.Series(h).rolling(20).max().to_numpy()
    c = c.tolist() if hasattr(c, "tolist") else c
    t = 19
    while t < n:
        if not (atrp[t] == atrp[t]):
            t += 1; continue
        lo = rlo[t]; hi = rhi[t]
        if (hi - lo) / c[t] > 3.5 * atrp[t]:
            t += 1; continue
        bk = -1; j = t
        while j < n and j < t + 120:
            zid[j] = t
            mg = 0.5 * atrp[j] * c[j]
            if j > t and (c[j] > hi + mg or c[j] < lo - mg):
                bk = j; zid[j] = -1; break
            j += 1
        t = bk + 1 if bk > 0 else j
    return zid


def signals(o, h, l, c):
    with np.errstate(all="ignore"):
        return _signals(o, h, l, c)


def _signals(o, h, l, c):
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    n = len(c)
    out = {}
    if n < 220:
        return out
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.vstack([h - l, np.abs(h - pc), np.abs(l - pc)]), axis=0)
    atrp = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy() / c
    atrp[:14] = np.nan
    e89 = pd.Series(c).ewm(span=89, adjust=False).mean().to_numpy()
    p89 = (o < e89) & (e89 < c); p89[:200] = False
    zid = _zones_v2(h, l, c, atrp)
    for t in np.flatnonzero(p89 & (zid >= 0)):
        for k in (1, 2, 3):
            q = t + k
            if q >= n:
                break
            if l[q] < l[t] and c[q] > h[t]:                      # NYY: undercut AND take-out on the same bar (spring + reclaim, outside bar)
                out.setdefault(q, []).append(("NYY", k, t)); break
            if c[q] > h[t] and not (l[t + 1:q + 1] < l[t]).any():
                out.setdefault(q, []).append(("BYY", k, t)); break
            if c[q] < l[t]:
                out.setdefault(q, []).append(("SYY", k, t)); break
    return out


def attach_bars(result: list) -> None:
    if not result:
        return
    g = lambda k: [float(b.get(k)) if b.get(k) is not None else np.nan for b in result]
    sig = signals(g("open"), g("high"), g("low"), g("close"))
    for q, lst in sig.items():
        b = result[q]
        b["zyy"] = sorted({s for s, _, _ in lst})
        b["zyy_info"] = "; ".join(f"{s}: {k} bar(s) after the in-zone P89 of {str(result[t].get('date'))[:10]}" for s, k, t in lst)


# ── Ultra (2026-11-23, user "Ultra-shic BYY/SYY filtri davamatot"): the same rule on each ticker's last `bars` daily bars of the app DB
# (900 = the Superchart's default 300 shown + 600 warm-up, so the two agree). Cached per DB data date; ~0.3 ms per ticker.
_DB = __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.dirname(__import__("os").path.abspath(__file__))),
                                  "data", "studio_analytics.duckdb")
_CACHE = {"stamp": None, "map": {}}


def latest_map(tickers, bars: int = 900, lookback: int = 1) -> dict:
    """{TICKER: [(code, age_bars, info)]} for BYY / SYY fired on the ticker's last bar (age 0) or the bar before (age 1)."""
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    tks = sorted({str(t).upper() for t in tickers if t})
    if not tks:
        return {}
    con = duckdb.connect(_DB, read_only=True)
    try:
        stamp = str(con.execute("SELECT max(date) FROM bars WHERE universe <> 'index'").fetchone()[0])[:10]
        if _CACHE["stamp"] != (stamp, bars, lookback):              # the cached fires depend on the window and the lookback too
            _CACHE["stamp"], _CACHE["map"] = (stamp, bars, lookback), {}
        todo = [t for t in tks if t not in _CACHE["map"]]
        lo = str((pd.Timestamp(stamp) - pd.Timedelta(days=int(bars * 1.5) + 30)).date())
        for i in range(0, len(todo), 800):
            part = pd.DataFrame({"tk": todo[i:i + 800]})
            con.register("TK", part)
            df = con.execute(f"""SELECT ticker, date, open, high, low, close FROM bars JOIN TK ON bars.ticker = TK.tk
                                 WHERE universe <> 'index' AND date >= '{lo}'
                                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {_UPS}) = 1
                                 ORDER BY ticker, date""").fetchdf()
            con.unregister("TK")
            got = set()
            for tk, g in df.groupby("ticker", sort=False):
                g = g.tail(bars); got.add(tk)
                sig = signals(g.open.to_numpy(float), g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float))
                n = len(g); d = g.date.astype(str).str[:10].to_numpy(); fires = []
                trr = None
                for q, lst in sig.items():
                    age = int(n - 1 - q)
                    if age <= lookback:
                        tr_bad = False
                        if any(x[0] == "BYY" for x in lst):            # 'good BYY' needs the 🏛 TR state on the BYY bar (phase E / BC = bad)
                            if trr is None:
                                from tr_range import compute as _trc
                                trr = _trc(g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float))
                            x_ = trr[q] or {}
                            tr_bad = x_.get("tr_phase") == "E" or any(str(v).startswith("BC") for v in (x_.get("tr_ev") or []))
                        fires += [(str(s), age, f"{s} {d[q]}: {int(k)} bar(s) after the in-zone P89 of {d[t]}", tuple(d[max(0, q - 10):q]), d[q], tr_bad)
                                  for s, k, t in lst]
                _CACHE["map"][tk] = fires
            for tk in set(todo[i:i + 800]) - got:
                _CACHE["map"][tk] = []
    finally:
        con.close()
    return {t: _CACHE["map"].get(t, []) for t in tks}


def edge_codes_by_date(tickers, last_n: int = 16) -> dict:
    """{TICKER: {date: [Edge codes]}} for each ticker's last `last_n` rows of the warm Edge frame (edge_replay (60, 3M) — the same
    masks as the Superchart EDGE row). A cold frame → {} (never builds inside a scan)."""
    try:
        import edge_replay as ER
        if (60, 3_000_000) not in ER._CACHE:
            return {}
        grp, _ = ER._frame(60, 3_000_000)
    except Exception:
        return {}
    out = {}
    for tk in {str(t).upper() for t in tickers if t}:
        g = grp.get(tk)
        if g is None or not len(g):
            continue
        g = g.tail(last_n); ds = g["date"].astype(str).str[:10].to_numpy(); m = {}
        for code, col in ER.DISPLAY_SETUPS + ER.MINED_DISPLAY:
            if col in g:
                for dd in ds[g[col].to_numpy(bool)]:
                    m.setdefault(dd, []).append(code)
        out[tk] = {dd: ER._collapse_codes(cs) for dd, cs in m.items()}
    return out


def attach_latest(results: list) -> None:
    """Ultra rows: r['zyy'] (codes fired on the ticker's last DB bar or the one before), r['zyy_age'], r['zyy_info'].
    Used by /api/ultra-scan/results, /api/studio/ultra-from-db and /api/studio/ultra-preview (DB bars = last completed session)."""
    if not results:
        return
    zm = latest_map([r.get("ticker") for r in results])
    hit = [t for t, f in zm.items() if f]
    em = edge_codes_by_date(hit) if hit else {}
    for r in results:
        tk = (r.get("ticker") or "").upper(); f = zm.get(tk)
        if f:
            r["zyy"] = sorted({c for c, *_ in f}); r["zyy_age"] = int(min(x[1] for x in f))
            r["zyy_info"] = "; ".join(x[2] for x in f)
            # BYY + EDGE (2026-11-23, user "Ultra-shi BYY + EDGE filtri daamate"): Edge codes in the 10 sessions BEFORE the BYY bar
            ed = em.get(tk, {}); codes = []
            for c, _, _, prior, *_ in f:
                if c == "BYY":
                    codes += [x for dd in prior for x in ed.get(dd, [])]
            if codes:
                r["byy_edge"] = sorted(set(codes))
    _attach_good_byy(results, zm)


GOOD_FLAGS = ["price_lt_20", "psar_bear", "ad_fresh", "sig_p3", "wt_lps", "sig_buy", "buy_here", "um_2809", "d_absorb_bull"]


def _attach_good_byy(results: list, zm: dict) -> None:
    """'Good BYY' (2026-11-23, user "Ultra-shi 'kargi BYY' filtri daamate"; research_out/zone_last_p89/byy_best.py + good_byy.py):
    BYY AND (price < SMA20 OR PSAR bear) AND (AD-fresh OR P3 OR wt-LPS) on the BYY bar, AND NOT (🏛 phase E OR 🏛 BC on the bar)
    AND NOT (BUY_2809 OR UM_2809 OR d_absorb_bull). Flags read from the app DB on the BYY bar's date. Descriptive 2004-26 (in-sample):
    +0.95 / +0.64 / +0.70 market-excess over other BYY (2004-12 / 2013-21 / 2022-26), 18/23 years, ~16 % of BYY."""
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    want = [(tk, x[4], x[5]) for tk, f in zm.items() for x in f if x[0] == "BYY"]
    if not want:
        return
    K = pd.DataFrame(want, columns=["tk", "d", "tr_bad"]).drop_duplicates(["tk", "d"])
    con = duckdb.connect(_DB, read_only=True)
    try:
        con.register("K", K[["tk", "d"]])
        sel = ", ".join(f'coalesce(b."{c}", 0) "{c}"' for c in GOOD_FLAGS)
        X = con.execute(f"""SELECT K.tk, K.d, {sel} FROM K JOIN bars b ON b.ticker = K.tk AND CAST(b.date AS VARCHAR)[:10] = K.d
                             WHERE b.universe <> 'index' QUALIFY row_number() OVER (PARTITION BY K.tk, K.d ORDER BY {_UPS}) = 1""").fetchdf()
    finally:
        con.close()
    X = X.merge(K, on=["tk", "d"])
    good = {}
    for _, x in X.iterrows():
        dip = x.price_lt_20 > 0 or x.psar_bear > 0
        trig = [n for n, c in (("AD-fresh", "ad_fresh"), ("P3", "sig_p3"), ("wt-LPS", "wt_lps")) if x[c] > 0]
        bad = [n for n, c in (("BUY_2809", "sig_buy"), ("BUY_2809", "buy_here"), ("UM_2809", "um_2809"), ("d_absorb_bull", "d_absorb_bull")) if x[c] > 0]
        if x.tr_bad:
            bad.append("🏛 E/BC")
        if dip and trig and not bad:
            why = ("<SMA20" if x.price_lt_20 > 0 else "PSAR bear") + " + " + "/".join(trig)
            good.setdefault(x.tk, []).append(f"{x.d}: {why}")
    for r in results:
        g = good.get((r.get("ticker") or "").upper())
        if g:
            r["byy_good"] = True
            r["byy_good_why"] = "; ".join(g)
