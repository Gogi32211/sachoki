"""brain/live.py — run the decision spine over TODAY's real edge fires.

Bridges the live detectors (edge_replay.latest_edges_map — what fired on each ticker's latest
bars) to the brain: map display-codes -> registry edges, fetch price/ADV/sector, and ask
spine.decide() for a BUY/NO with its full chain. Read-only; isolated from the live app.
"""
from __future__ import annotations

REPORT_DUE_D = 80     # 📅 ≥ this many days since the last report = next quarterly report may have happened
FEED_MAX_AGE_D = 10   # 📅 earnings_dates.json refreshes weekly; older than this = stale → gate_earnings abstains


def _mtf_echo_map(tickers: list[str], last2: dict) -> dict:
    """{ticker: bool} — did ANY intraday TF (4h/1h/15m) print the strict REV-turn on the
    ticker's last daily bar (D) or the one before (D-1)?

    The REV-turn definition is copied VERBATIM from the Superchart ①②③ turn-echo annotator
    (main.py, turn_echo.py 2026-07-19): rolling-5 RSI min (shifted) < 38, RSI now 30-55,
    close up, RSI rising. Same definition on the display == same definition in the gate.

    HONESTY RULE: a ticker with no intraday rows is OMITTED (gate abstains), never False —
    absence of data is not absence of echo. Any DB error likewise omits rather than fails.
    """
    import numpy as np
    import pandas as pd
    import duckdb
    from studio.db import tf_db_path
    echo: dict = {}
    seen: dict = {}                       # ticker -> set of TF day-strings with a REV-turn
    have: set = set()                     # tickers with computable data on >=1 TF
    if not tickers:
        return echo
    ph = ",".join("?" * len(tickers))
    for tf in ("4h", "1h", "15m"):
        try:
            con = duckdb.connect(tf_db_path(tf), read_only=True)
            df = con.execute(
                f"SELECT ticker, date, close, rsi_14 FROM bars "
                f"WHERE ticker IN ({ph}) AND close >= 5 "
                f"AND date >= (SELECT max(date) FROM bars) - INTERVAL 15 DAY "
                f"ORDER BY ticker, date", tickers).fetchdf()
            con.close()
        except Exception:
            continue                       # this TF contributes nothing; others may
        for tk, g in df.groupby("ticker", sort=False):
            if len(g) < 6:
                continue
            have.add(tk)
            rs = g["rsi_14"].to_numpy(float); cl = g["close"].to_numpy(float)
            m5 = pd.Series(rs).rolling(5, min_periods=2).min().shift(1).to_numpy()
            up = np.concatenate([[False], cl[1:] > cl[:-1]])
            ri = np.concatenate([[False], rs[1:] > rs[:-1]])
            mm = (m5 < 38) & (rs >= 30) & (rs <= 55) & up & ri
            mm[np.isnan(m5) | np.isnan(rs)] = False
            if mm.any():
                days = {str(x)[:10] for x in g["date"][mm]}
                seen.setdefault(tk, set()).update(days)
    for tk in have:
        d01 = last2.get(tk)
        if not d01:
            continue
        echo[tk] = bool(seen.get(tk, set()) & set(d01))
    return echo


def _gex_states(tickers: list[str]) -> dict:
    """{ticker: {gex_net, gex_vrp, gex_age_days}} from the nightly 💠 forward log
    (gex_edge_log.parquet — snapshots on edge-fire days). REPORT-ONLY input: the log is
    days old (started 2026-07-22), so gates may describe, never size. Stale (>5d) or
    missing tickers are omitted -> the gate abstains."""
    import os
    import duckdb
    p = "/Users/sachoki/Desktop/sachoki-desktop/data/gex_edge_log.parquet"
    if not tickers or not os.path.exists(p):
        return {}
    try:
        con = duckdb.connect()
        ph = ",".join("?" * len(tickers))
        df = con.execute(
            f"""SELECT ticker, any_value(net_gex ORDER BY date DESC) net_gex,
                   any_value(vrp ORDER BY date DESC) vrp, max(date) d,
                   (SELECT max(date) FROM read_parquet('{p}')) mx
                FROM read_parquet('{p}') WHERE ticker IN ({ph})
                GROUP BY ticker""", tickers).fetchdf()
        con.close()
    except Exception:
        return {}
    from datetime import date as _date
    out = {}
    for r in df.itertuples():
        try:
            # dates arrive as ISO strings from the parquet (VARCHAR) — parse, don't subtract
            _p = lambda s: _date.fromisoformat(str(s)[:10])
            age = (_p(r.mx) - _p(r.d)).days
            if age > 5 or r.net_gex is None or r.net_gex != r.net_gex:
                continue
            out[r.ticker] = {"gex_net": float(r.net_gex),
                             "gex_vrp": float(r.vrp) if r.vrp == r.vrp else None,
                             "gex_age_days": int(age)}
        except Exception:
            continue
    return out


def frame_coverage(tickers: list[str], window: int = 60) -> dict:
    """{ticker: share of the last `window` market sessions present in the WARM edge_replay frame} (report-only, 2026-12-07).

    edge_replay._pull keeps a bar only when THAT day's close*volume >= $3M, so a thin name's series has holes: its EMAs,
    ret20, rs_age and the frame's own rs_intact / lead_in_lag run on a calendar that can span years (BWFG kept 129 of 1,309
    bars in 5 y), and a name with < 60 kept bars (FMAO 12-07) gets no state at all, so all 24 gates abstain. This helper
    only MEASURES it for the dossier / critic; _bar_states and the gates are unchanged. Calendar = the dates of the most
    liquid names in the frame (always above the floor)."""
    import edge_replay as er
    try:
        grp, _ = er._frame(60, 3_000_000)
    except Exception:
        return {}
    cal = set()
    for ref in ("AAPL", "MSFT", "NVDA", "AMZN"):
        g = grp.get(ref)
        if g is not None:
            cal.update(str(d)[:10] for d in g["date"])
    cal = sorted(cal)[-window:]
    if len(cal) < window:
        return {}
    lo = cal[0]
    out = {}
    for t in tickers:
        g = grp.get(t)
        n = 0 if g is None else int(sum(1 for d in g["date"] if str(d)[:10] >= lo))
        out[t] = round(min(n, window) / window, 2)
    return out


def _bar_states(tickers: list[str]) -> dict:
    """{ticker: state dict} for brain.gates, taken from the WARM edge_replay frame.

    Only keys we can compute honestly are included; anything else is omitted so the gate
    abstains loudly instead of passing silently. EMAs are derived here because the frame
    carries close but no ema columns, and Hurst is the variance-ratio estimator from the
    2026-07-30 study (std of k-step log returns scales as k^H).
    """
    import numpy as np
    import edge_replay as er          # module-level `er` lives inside run_universe, not here
    out: dict = {}
    try:
        grp, _ = er._frame(60, 3_000_000)
    except Exception:
        return out
    lags = (1, 2, 4, 8)
    x = np.log(np.asarray(lags, float)); xc = x - x.mean(); den = float((xc ** 2).sum())
    for t in tickers:
        g = grp.get(t)
        if g is None or len(g) < 60:
            continue
        c = g["close"]
        st: dict = {"close": float(c.iloc[-1])}
        try:
            st["month"] = int(str(g["date"].iloc[-1])[5:7])
        except Exception:
            pass
        try:                                                 # 🧊 gate_cf_regime (report-only, 2026-11-29): SPY > EMA200 on the bar's date
            from spy_regime import spy_up_flags
            _su = spy_up_flags().get(str(g["date"].iloc[-1])[:10])
            if _su is not None:
                st["spy_up"] = bool(_su)
        except Exception:
            pass
        for span, key in ((9, "e9"), (20, "e20"), (50, "e50"), (200, "e200")):
            if len(g) >= span:
                st[key] = float(c.ewm(span=span, adjust=False).mean().iloc[-1])
        if len(c) >= 21 and float(c.iloc[-21]) > 0:          # 📉🚀 gate_s2d_rally
            st["ret20"] = float(c.iloc[-1]) / float(c.iloc[-21]) - 1
        for col, key in (("rs_intact", "rs_intact"), ("conso", "conso"),
                         ("iv_dry", "no_vol_event"), ("supp", "vol_extreme"),
                         ("h1_dr", "h1_dr"), ("iv_vspike", "iv_vspike"),
                         # 2026-08-06 macro/sector layer (gate_sector_lag, gate_macro_vix);
                         # both are computed in edge_replay._prep, so they ride the same frame
                         ("lead_in_lag", "lead_in_lag"), ("macro_vix_up", "macro_vix_up"),
                         # 2026-08-07 ADX regime (gate_adx_trend, report-only)
                         ("adx_trend_up", "adx_trend_up")):
            if col in g.columns:
                v = g[col].iloc[-1]
                if v == v:                       # not NaN
                    st[key] = bool(v)
        # 🏆 RS age (2026-11-07, RS_AGE_V1 2/3 SUPPORTED, proposal approved by the user): consecutive bars rs_intact up to today
        # — gate_rs_dr_default counts RS as intact only from day 21 (fresh RS 1-20 d lagged held RS by −0.3..−0.6 pp).
        if "rs_intact" in g.columns:
            ri = g["rs_intact"].fillna(False).astype(bool).to_numpy()
            n_ = 0
            for v in ri[::-1]:
                if not v:
                    break
                n_ += 1
            st["rs_age"] = int(n_)
        # 📌 PINNED (2026-10-25, user "mikruloba vetoshi exlave shevitanot"): last 20 closes span <= 3 % and ATR14 <= 1.5 %
        # of the close — a stock stuck to a deal price. Same definition as run_speed.pinned / the Superchart 📌 chip.
        try:
            if len(c) >= 20 and "atr_14" in g.columns:
                last20 = c.iloc[-20:]; cl = float(c.iloc[-1]); at = float(g["atr_14"].iloc[-1])
                if cl > 0 and at == at:
                    st["pinned"] = bool((float(last20.max()) - float(last20.min())) / cl <= 0.03 and at / cl <= 0.015)
        except Exception:
            pass
        # 🧬 SPLIT SEAM (2026-11-18, found by the routine: SENEA fired ⚡G3-Abs on 11-17 when the stored bars went 179.31 → open
        # 35.57, a 5:1 split the 1D store had not adjusted). A gap of ≥ 1.8× whose ratio is within 4 % of a split factor
        # (2,3,4,5,8,10,20 or the inverse) in the last 10 bars means the bars are on two price bases: every level, stop and
        # signal on them is fiction until the store is re-based. Data-integrity veto, not an edge rule.
        try:
            if "open" in g.columns and len(g) >= 2:
                _c = g["close"].to_numpy()[-11:]; _o = g["open"].to_numpy()[-11:]
                seam = False
                for i in range(1, len(_c)):
                    if not (_c[i - 1] > 0 and _o[i] > 0):
                        continue
                    r = float(_c[i - 1] / _o[i])
                    if abs(np.log(r)) < np.log(1.8):
                        continue
                    if any(abs(r / ff - 1) < 0.04 for f in (2, 3, 4, 5, 8, 10, 20) for ff in (f, 1 / f)):
                        seam = True; break
                st["split_seam"] = seam
        except Exception:
            pass
        # Hurst, variance-ratio over the trailing 60 bars
        try:
            lp = np.log(c.replace(0, np.nan))
            num, ok = 0.0, True
            for j, k in enumerate(lags):
                sd = lp.diff(k).rolling(60, min_periods=30).std().iloc[-1]
                if not (sd == sd) or sd <= 0:
                    ok = False; break
                num += xc[j] * float(np.log(sd))
            if ok:
                st["hurst"] = round(num / den, 3)
        except Exception:
            pass
        out[t] = st
    # 🕯️ T1+NB indecision state (2026-08-03 suffix study): today's bar being a no-effort
    # both-wick T1 measured −1.24pp vs other T1s with the sign holding 6/6 years. Report-only
    # input; the mirror cell (T1G+NB) is a POSITIVE and lives in the edge book, not here.
    try:
        import duckdb as _dk
        from studio.db import tf_db_path as _tfp
        _ph = ",".join("?" * len(out))
        _con = _dk.connect(_tfp("1d"), read_only=True)
        _sfx = dict(_con.execute(
            f"""WITH b AS (SELECT ticker, date, any_value(full_suffix) sfx FROM bars
                  WHERE ticker IN ({_ph}) GROUP BY ticker, date),
                r AS (SELECT ticker, sfx,
                        row_number() OVER (PARTITION BY ticker ORDER BY date DESC) rn FROM b)
              SELECT ticker, sfx FROM r WHERE rn = 1""", list(out)).fetchall())
        _con.close()
        for t, st in out.items():
            sfx = _sfx.get(t)
            g = grp.get(t)
            if sfx and g is not None and len(g):
                st["t1_nb"] = bool(g["t"].iloc[-1] == "T1" and sfx == "NB")
    except Exception:
        pass
    # 📅 days since last SEC report event (2026-08-03 EDGAR study): the CAUSAL side of the
    # earnings-proximity finding — filings are public the moment they exist. Closes the
    # brain-map L0 "can't see earnings" gap.
    # A stale feed (2026-10-30: last refresh 08-03 — the Sunday refresh in update_db.sh never runs because the
    # nightly skips Sundays) misses every new report and reads ~90 d for stocks that reported this week, so past
    # FEED_MAX_AGE_D the key stays unset and gate_earnings abstains instead of reporting a wrong window.
    try:
        import os as _os
        import time as _time
        from datetime import date as _date
        from earnings_feed import load as _eload, OUT as _eout
        _fresh = (_time.time() - _os.path.getmtime(_eout)) / 86400 <= FEED_MAX_AGE_D
        _ed = _eload() if _fresh else {}
        _feed_day = _date.fromtimestamp(_os.path.getmtime(_eout))
        for t, st in out.items():
            ds = _ed.get(t) or []
            if not ds:
                continue
            try:
                last_bar = _date.fromisoformat(str(grp[t]["date"].iloc[-1])[:10])
                past = [d for d in ds if d <= last_bar.isoformat()]
                if past:
                    _dsr = (last_bar - _date.fromisoformat(past[-1])).days
                    # 2026-12-03 (routine): a report due (≥ REPORT_DUE_D) after the feed's last refresh is
                    # invisible — CRDO reported 12-01, feed refreshed 11-28 → read 91 d. Unknowable → unset
                    # (gate_earnings abstains) instead of a wrong "~90 d".
                    if _dsr >= REPORT_DUE_D and last_bar > _feed_day:
                        continue
                    st["days_since_report"] = _dsr
            except Exception:
                continue
    except Exception:
        pass
    # 💠 GEX context (2026-08-03, user request): report-only facts from the forward log —
    # net dealer gamma + VRP. Never sizes anything until the log matures (~4-6 months).
    try:
        for t, gx in _gex_states(list(out)).items():
            out[t].update(gx)
    except Exception:
        pass
    # ⚖️ BOTTOM_EVIDENCE axis count on the signal bar (2026-10-23, from data/evidence.parquet, nightly store):
    # gate_evidence (veto at ev_n ≤ 1 since EVIDENCE_EDGE_V1). Tickers without a row on the latest bar stay unset → the gate abstains.
    try:
        import os as _os
        import pandas as _pd
        _p = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))), "..", "data", "evidence.parquet")
        _ev = _pd.read_parquet(_p, columns=["ticker", "date", "ev_n"], filters=[("ticker", "in", list(out))])
        _ev["date"] = _ev["date"].astype(str).str[:10]
        _evm = {(t_, d_): int(n_) for t_, d_, n_ in zip(_ev.ticker, _ev.date, _ev.ev_n)}
        for t, st in out.items():
            g = grp.get(t)
            if g is not None and len(g):
                v = _evm.get((t, str(g["date"].iloc[-1])[:10]))
                if v is not None:
                    st["ev_n"] = v
    except Exception:
        pass
    # 🗓 previous-week context (WEEKLY_CTX_V1, 2026-10-24, data/weekly_ctx.parquet, nightly): evw_prev = ⚖️W of the
    # last complete ISO week before the signal bar; wk_repeat = one of today's Edge codes already fired on that week's
    # WEEKLY bar. No row → unset → the gates abstain.
    try:
        import datetime as _dtw
        import edge_replay as _ERw
        _wp = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))), "..", "data", "weekly_ctx.parquet")
        _wc = _pd.read_parquet(_wp, filters=[("ticker", "in", list(out))])
        _wcm = {(t_, int(k_)): (e_, c_) for t_, k_, e_, c_ in zip(_wc.ticker, _wc.k, _wc.evw, _wc.w_codes)}
        for t, st in out.items():
            g = grp.get(t)
            if g is None or not len(g):
                continue
            d0 = _dtw.date.fromisoformat(str(g["date"].iloc[-1])[:10])
            y_, w_, _ = (d0 - _dtw.timedelta(days=d0.weekday() + 7)).isocalendar()
            row = _wcm.get((t, y_ * 100 + w_))
            if row is None:
                continue
            if row[0] == row[0]:
                st["evw_prev"] = int(row[0])
            today = set(_ERw._edges_from_group(g.iloc[-1:]).get(str(g["date"].iloc[-1])[:10], []))
            st["wk_repeat"] = bool(today & set(str(row[1]).split()))
    except Exception:
        pass
    # 🕐 cross-TF echo (2026-08-03): tickers with intraday data get mtf_echo; the rest stay
    # unset so gate_mtf abstains for them instead of vetoing on missing data.
    try:
        last2 = {}
        for t, st in out.items():
            g = grp.get(t)
            ds = [str(x)[:10] for x in g["date"].iloc[-2:]] if g is not None else []
            if ds:
                last2[t] = ds
        for t, v in _mtf_echo_map(list(out), last2).items():
            out[t]["mtf_echo"] = v
    except Exception:
        pass                              # echo unavailable -> gate abstains, loudly
    return out

def run_universe(*, max_age: int = 0, regime: dict | None = None,
                 open_positions: list[dict] | None = None, drawdown: float = 0.0,
                 losing_streak: int = 0, limit: int = 200, critique: bool = False, only: list | None = None) -> dict:
    """max_age: fires this many bars old or newer (0 = fired today). Returns
    {regime, as_of, n_candidates, decisions:[...BUY plans...]}."""
    import duckdb
    import edge_replay as er
    from studio.db import tf_db_path
    from . import spine, regime as regime_mod, journal, policy, pending

    reg = regime or regime_mod.current_regime()
    # 🤖 regime-synth agent (advisory, may only reduce risk) — optional
    synth = None
    if critique:
        from . import agents
        synth = agents.regime_synth(reg.get("facts", {}),
                                    context="; ".join(reg.get("reasons", [])))
        if synth.get("risk_adjust", 0) < 0:
            reg = {**reg, "risk_mult": max(0.0, reg["risk_mult"] + synth["risk_adjust"])}
    if reg.get("risk_mult", 0) <= 0:
        return {"regime": reg, "decisions": [], "note": "regime: no trading", "regime_synth": synth}

    # LIVE account state (L9): open book + drawdown + losing-streak feed the envelope.
    acct = journal.account_state()
    if open_positions is None:
        open_positions = journal.open_positions()
    if not drawdown:
        drawdown = acct["drawdown"]
    if not losing_streak:
        losing_streak = acct["losing_streak"]
    held = {p["ticker"] for p in open_positions}
    # live orders (Brain Map audit 2026-11-01): they count against the MAX_ORDERS cap and a ticker with one is not
    # re-allocated. They are NOT counted as cash/sector exposure here — orders are over-subscribed by design (20 orders,
    # 10 slots, first fills win); the cash and sector caps are enforced on the actual fill (pending.check_fills).
    try:
        pend = pending.list_pending()
    except Exception:
        pend = []
    queued = {o["ticker"] for o in pend}
    equity = acct.get("equity")

    emap = er.latest_edges_map(build=True)             # {ticker: [(code, age), ...]} (build if cold)
    code2col = {code: col for code, col in er.DISPLAY_SETUPS + getattr(er, "MINED_DISPLAY", [])}
    # only registry edges have decision value — restrict to their cols
    reg_cols = {e["col"] for e in er_registry_cols()}

    fired, fire_age = {}, {}
    def _expand(c):
        # 2026-10-24: edge_replay._collapse_codes folds WSH / WSH🔎 / WSH💥 into ONE chip ("WSH🔎💥"), which has no
        # code2col entry — washout fires carrying both qualifiers never reached the Brain. Expand back to the parts.
        if c.startswith("WSH") and c != "WSH" and c not in code2col:
            return ["WSH"] + [f"WSH{q}" for q in ("🔎", "💥") if q in c]
        return [c]
    for t, fires in emap.items():
        fires = [(c2, age) for c, age in fires for c2 in _expand(c)]
        pairs = [(code2col.get(c), age) for c, age in fires if age <= max_age]
        pairs = [(c, age) for c, age in pairs if c and c in reg_cols]
        if pairs:
            fired[t] = [c for c, _ in pairs]
            fire_age[t] = min(age for _, age in pairs)   # freshest registry fire = bar D
    if only:                                            # 🗣 brain.ask — one ticker through the same path (2026-11-01)
        fired = {t: v for t, v in fired.items() if t in set(only)}
    if not fired:
        return {"regime": reg, "as_of": None, "n_candidates": 0, "decisions": [],
                "note": "no registry-edge fires today", "decided": {}}

    # price + 20d ADV$ for the fired tickers
    tickers = list(fired)
    con = duckdb.connect(tf_db_path("1d"), read_only=True)
    ph = ",".join("?" * len(tickers))
    px = con.execute(
        f"""WITH b AS (SELECT ticker, date, any_value(close) AS "close",
              any_value(low) AS "low", any_value(close*volume) AS dvol
            FROM bars WHERE ticker IN ({ph}) AND close>=5 GROUP BY ticker, date),
          -- GROUP BY first: multi-universe tickers store each bar once per universe (×3),
          -- which made rn count ROWS not DAYS (rn=2 was the SAME day, adv spanned ~7 days)
          r AS (SELECT *, row_number() OVER (PARTITION BY ticker ORDER BY date DESC) rn FROM b)
          SELECT ticker, any_value(CASE WHEN rn=1 THEN close END) px,
                 avg(CASE WHEN rn<=20 THEN dvol END) adv,
                 min(CASE WHEN rn<=15 THEN low END) swing_low,
                 any_value(CASE WHEN rn=1 THEN low END) low1,
                 any_value(CASE WHEN rn=2 THEN low END) low2,
                 any_value(CASE WHEN rn=1 THEN date END) d1,
                 any_value(CASE WHEN rn=2 THEN date END) d2
          FROM r WHERE rn<=20 GROUP BY ticker""", tickers).fetchdf()
    maxd = con.execute("SELECT max(date) FROM bars WHERE universe<>'index'").fetchone()[0]
    con.close()
    price = {r.ticker: (float(r.px) if r.px is not None else None,
                        float(r.adv) if r.adv else None,
                        float(r.swing_low) if r.swing_low is not None else None)
             for r in px.itertuples()}
    # bar-D anchor for the 🎯 pullback entry policy: the FIRE bar's own low + date
    fire_bar = {r.ticker: ((float(r.low1), str(r.d1)[:10]) if fire_age.get(r.ticker, 0) == 0
                           else (float(r.low2) if r.low2 == r.low2 else None, str(r.d2)[:10]))
                for r in px.itertuples()}
    try:
        _, smap = er._load_rs_ref()
    except Exception:
        smap = {}

    # ── bar STATE for the L4 gate layer ───────────────────────────────────────────
    # Read off the warm edge_replay frame (latest_edges_map already built it), so the gates
    # see exactly the same numbers the backtest did. A key we cannot compute honestly is
    # LEFT OUT — gates.evaluate() then abstains and says so, which is the whole point.
    #
    # mtf_echo (wired 2026-08-03): the strict intraday REV-turn on 4h/1h/15m on D or D-1,
    # the same definition as the Superchart ①②③ turn-echo — NOT the frame's h1_dr (that is
    # the narrow 1H dual-reclaim, ~0.42 fires/ticker-year, and would veto nearly everything).
    # Tickers without intraday data get no key -> gate_mtf abstains for them.
    bar_state = _bar_states(tickers)

    decisions = []
    # 🧭 per-ticker trace of today's run (2026-11-01, user: "make the decision process understandable") — every fired
    # ticker with the stage it reached and why it stopped; auto_take(apply) writes it to reports/brain_daily/day_trace.json
    trace, decided = {}, {}
    held_decisions = []                                # 📙 BUY decisions on tickers STRICT already holds (shadow only)
    for t, cols in fired.items():
        trace[t] = {"ticker": t, "setups": list(cols)[:6], "stage": "fired", "reason": ""}
        if t in held:                                  # already in the book — skip
            trace[t].update(stage="held", reason="already in the book")
            # 📙 shadow book (user 2026-11-02 "добавь и тикеры, которые уже открыты в STRICT"): decide it anyway, for the
            # observation book only — never allocated, never ordered in STRICT
            ph, advh, swh = price.get(t, (None, None, None))
            fb = fire_bar.get(t)
            if ph and fb and fb[0] is not None:
                try:
                    dh = spine.decide(t, cols, ph, sector=smap.get(t, "?"), adv_dollars=advh, swing_low=swh,
                                      bar_state=bar_state.get(t), open_positions=open_positions, drawdown=drawdown,
                                      losing_streak=losing_streak, regime=reg, equity=equity)
                    if dh.get("decision") == "BUY":
                        dh["pullback"] = {"below": round(fb[0], 4), "fire_date": fb[1], "expire_bars": 5}
                        held_decisions.append(dh)
                except Exception:
                    pass
            continue
        p, adv, swing = price.get(t, (None, None, None))
        if not p:
            trace[t].update(stage="no_price", reason="no price / below $5")
            continue
        d = spine.decide(t, cols, p, sector=smap.get(t, "?"), adv_dollars=adv, swing_low=swing,
                         bar_state=bar_state.get(t),
                         open_positions=open_positions, drawdown=drawdown,
                         losing_streak=losing_streak, regime=reg, equity=equity)
        if only:
            decided[t] = d
        if d.get("decision") != "BUY":
            r_ = str(d.get("reason") or "")
            stg = ("gate" if r_.startswith("gate:") else "no_edge" if r_.startswith("no registry edge") else
                   "regime" if r_.startswith("regime") else "sizing")
            trace[t].update(stage=stg, reason=r_[:220], edge=d.get("edge"))
            if stg == "gate" and fire_bar.get(t):            # 📙 shadow book: the vetoed control needs the fire-bar anchor
                trace[t]["fire_bar"] = list(fire_bar[t])
        if d.get("decision") == "BUY":
            trace[t].update(stage="eligible", edge=d.get("edge"), edge_title=d.get("edge_title"), tier=d.get("tier"))
            # 🎯 pullback entry policy (project_entry_timing, +0.74..+1.89pp matched, 6/6yr):
            # don't chase the fire — queue a dip-and-reclaim order under the fire bar's low.
            fb = fire_bar.get(t)
            if fb and fb[0] is not None:
                d["pullback"] = {"below": round(fb[0], 4), "fire_date": fb[1],
                                 "expire_bars": 5}
            decisions.append(d)
    # rank by edge quality (core first, then by historical median), and inside one setup by ⚖️ ev_n — WITHIN_SETUP_V1
    # (sealed 9cd90144, PASS, user "ki, STRICT-shic chartე" 2026-10-24): top-half vs bottom-half of a (day, setup) group
    # +0.87 pp in 2024-26, every year (🏅 RANK failed MINE). Before this the order inside a setup was arbitrary.
    from . import registry, portfolio
    med = {e["id"]: e.get("stats", {}).get("median", 0) for e in registry.live_edges()}
    decisions.sort(key=lambda d: (d.get("tier") == "core", med.get(d.get("edge"), 0),
                                  (bar_state.get(d.get("ticker")) or {}).get("ev_n") or 0), reverse=True)

    # sequential portfolio allocation: walk the ranked decisions, add each to the running book (open + pending) while the
    # envelope (sector ≤ 40 % of current equity, drawdown throttle) has room and the live-order cap is not reached.
    book = list(open_positions or [])
    pcfg = policy.portfolio_cfg(equity)                 # caps as a share of CURRENT equity, not a fixed $10k
    allocated = []
    why_not = {}                                        # ticker -> the constraint that kept it out (day_trace, 2026-11-11)
    for d in decisions:
        if d.get("ticker") in queued:
            continue                                    # already has a live order (counted in the book above)
        cand = {"sector": d.get("sector", "?"), "risk_dollars": d["risk_dollars"],
                "position_value": d["position_value"]}
        if policy.book_equal() and len(allocated) + len(pend) >= policy.MAX_ORDERS:
            break                                       # book_equal: at most MAX_ORDERS live orders; slots bind at fill
        pf = portfolio.portfolio_check(cand, book, drawdown=drawdown, cfg=pcfg)
        if not pf["ok"]:
            why_not[d.get("ticker")] = f"portfolio: {pf.get('reason')}"
            continue
        frac = float(pf["allowed_fraction"])
        if frac < 1.0 and pf.get("binding") != "drawdown":
            why_not[d.get("ticker")] = f"no full slot — {pf.get('binding')} limit ({frac:.2f} of a slot fits)"
            continue                                    # no full slot -> skip (another may fit)
        if frac < 1.0:
            # the throttle shrinks the WHOLE book, not only each order: total open risk <= dd_mult x the risk cap
            budget = frac * pcfg.max_total_risk_pct * pcfg.capital
            gross_budget = frac * min(pcfg.max_gross_pct, 1 - pcfg.cash_reserve_pct) * pcfg.capital
            if (sum(float(b.get("risk_dollars", 0)) for b in book) + d["risk_dollars"] * frac > budget or
                    sum(float(b.get("position_value", 0)) for b in book) + d["position_value"] * frac > gross_budget):
                why_not[d.get("ticker")] = (f"drawdown throttle x{frac:.2f} (drawdown {drawdown:.1%}): the book is held at "
                                            f"{frac:.0%} of equity and is full")
                continue
            # 2026-10-24 (EXIT_COMPARE_V1 audit): the drawdown throttle {5 %: x0.75, 10 %: x0.50} is a SIZE multiplier.
            # Skipping every candidate with allowed_fraction < 1 turned it into a full trading halt at -5 %.
            sh = int(int(d.get("shares") or 0) * frac)
            if sh < 1:
                why_not[d.get("ticker")] = f"drawdown throttle x{frac:.2f} -> size < 1 share"
                continue
            k_ = sh / max(1, int(d.get("shares") or 1))
            d = {**d, "shares": sh, "risk_dollars": round(d["risk_dollars"] * k_, 2),
                 "position_value": round(d["position_value"] * k_, 2), "dd_throttle": frac}
            cand = {**cand, "risk_dollars": d["risk_dollars"], "position_value": d["position_value"]}
        book.append(cand)
        allocated.append(d)
    for d in decisions:
        tr_ = trace.get(d.get("ticker"))
        if tr_ is not None:
            if any(a is d or a.get("ticker") == d.get("ticker") for a in allocated):
                tr_.update(stage="allocated", reason="fits a free slot")
            elif d.get("ticker") in queued:
                tr_.update(stage="skipped", reason="already has a live pending order")
            else:
                tr_.update(stage="not_allocated",
                           reason=why_not.get(d.get("ticker"), "ranked below the free order slots / portfolio room"))

    # 🤖 adversarial critic (advisory) — critique ONLY the allocated set (cheap), split off vetoes
    vetoed = []
    if critique and allocated:
        from . import agents
        kept = []
        for d in allocated:
            d["critic"] = agents.critic(d, regime=reg)
            (vetoed if d["critic"]["verdict"] == "veto" else kept).append(d)
        allocated = kept

    out = {"regime": {k: reg[k] for k in ("risk_mult", "setups", "reasons") if k in reg},
           "as_of": str(maxd)[:10], "n_candidates": len(fired), "n_eligible": len(decisions),
           "account": acct,                            # live account state (L9)
           "open_positions": open_positions,           # current book (skipped from candidates)
           "allocated": allocated,                     # buy THESE today (fit the risk budget)
           "watchlist": decisions[:limit],             # all eligible, ranked (for context)
           "decisions_all": decisions,                 # 📙 every eligible fire, uncapped (brain/shadow.py observes them all)
           "decisions_held": held_decisions,           # 📙 BUY on tickers already open in STRICT (shadow only)
           "trace": list(trace.values()), "decided": decided}
    if critique:
        out["regime_synth"] = synth
        out["vetoed"] = vetoed
        out["agents_on"] = True
    return out


def _write_day_trace(res: dict, placed: list, skipped: list, fills: dict) -> None:
    """reports/brain_daily/day_trace.json — the 18:35 run as a funnel + one row per fired ticker (stage, reason)."""
    import json as _json
    import os as _os
    from datetime import datetime as _dt
    rows = {r["ticker"]: dict(r) for r in res.get("trace", [])}
    for p_ in placed:
        rows.setdefault(p_["ticker"], {"ticker": p_["ticker"], "setups": []}).update(stage="ordered", reason=f"pullback order below ${p_['below']}")
    for s_ in skipped:
        r_ = rows.setdefault(s_["ticker"], {"ticker": s_["ticker"], "setups": []})
        if r_.get("stage") == "allocated":
            r_.update(stage="skipped", reason=s_.get("why", ""))
    for f_ in fills.get("filled", []) or []:
        rows.setdefault(f_["ticker"], {"ticker": f_["ticker"], "setups": []}).update(stage="filled", reason=f"filled at ${f_.get('entry')}")
    order = ["filled", "ordered", "skipped", "allocated", "not_allocated", "eligible", "gate", "sizing", "no_edge", "regime",
             "held", "no_price", "fired"]
    cnt = {k: sum(1 for r in rows.values() if r.get("stage") == k) for k in order}
    out = {"built": _dt.now().strftime("%Y-%m-%d %H:%M"), "as_of": res.get("as_of"), "regime": res.get("regime"),
           "funnel": {"fired": len(res.get("trace", [])),
                      "considered": len(res.get("trace", [])) - cnt["held"] - cnt["no_price"],
                      "passed_gates": cnt["eligible"] + cnt["allocated"] + cnt["not_allocated"] + cnt["ordered"] + cnt["skipped"],
                      "allocated": cnt["allocated"] + cnt["ordered"] + cnt["skipped"],
                      "ordered": cnt["ordered"], "filled": cnt["filled"],
                      "expired": len(fills.get("expired", []) or [])},
           "stages": cnt, "rows": sorted(rows.values(), key=lambda r: (order.index(r.get("stage", "fired")) if r.get("stage") in order else 99, r["ticker"])),
           "expired": [x.get("ticker") for x in fills.get("expired", []) or []]}
    d = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))), "reports", "brain_daily")
    _os.makedirs(d, exist_ok=True)
    tmp = _os.path.join(d, "day_trace.json.tmp")
    with open(tmp, "w") as f:
        _json.dump(out, f, ensure_ascii=False, default=str)
    _os.replace(tmp, _os.path.join(d, "day_trace.json"))


def preflight() -> dict:
    """P0 (Brain Map audit 2026-11-01): the decision loop may only run on data that is current. The latest 1D bar in the
    store must be at least the last complete US session before today (New York date). A failed / late nightly update
    otherwise makes yesterday's bars look like "today" (fire age 0 on a stale bar) — the loop then STOPS with the reason."""
    import datetime as _dt
    import duckdb
    from zoneinfo import ZoneInfo
    from studio.db import tf_db_path
    from .heartbeat import last_session_before
    today_ny = _dt.datetime.now(ZoneInfo("America/New_York")).date()
    expected = last_session_before(today_ny).isoformat()
    try:
        con = duckdb.connect(tf_db_path("1d"), read_only=True)
        dmax = str(con.execute("SELECT max(date) FROM bars WHERE universe<>'index'").fetchone()[0])[:10]
        con.close()
    except Exception as e:
        return {"ok": False, "reason": f"cannot read the 1D store: {e}"[:200], "expected": expected, "data_session": None}
    # 2026-12-08: a heal run fetched during the open US session and wrote PARTIAL 12-08 bars (1,115 tickers) — the store then
    # "passed" (12-08 ≥ 12-07) while the loop would read an unfinished bar. A bar dated after the last complete session is
    # an unfinished session: stop too.
    if dmax > expected:
        return {"ok": False, "data_session": dmax, "expected": expected,
                "reason": f"PARTIAL DATA: 1D store has bars for {dmax}, after the last complete session {expected} (fetched during the open session) — no orders placed"}
    ok = dmax >= expected
    return {"ok": ok, "data_session": dmax, "expected": expected,
            "reason": "" if ok else f"STALE DATA: latest 1D bar {dmax} < expected last session {expected} — nightly update missing/failed; no orders placed"}


def auto_take(max_age: int = 1, apply: bool = False) -> dict:
    from .runlog import track
    with track("paper_loop.auto_take" if apply else "auto_take.preview") as run:
        pf = preflight()
        run.set(data_session=pf.get("data_session"))
        if apply and not pf["ok"]:
            run.set("blocked", pf["reason"])
            return {"applied": False, "blocked": pf["reason"], "preflight": pf}
        out = _auto_take(max_age=max_age, apply=apply)
        out["preflight"] = pf
        run.set(detail=f"placed {len(out.get('placed', []))} · filled {len(out.get('taken', []) or [])} · expired {len(out.get('expired', []) or [])}")
        return out


def _auto_take(max_age: int = 1, apply: bool = False) -> dict:
    """Paper 'auto-click +take' — PULLBACK edition (2026-08-03, project_entry_timing).

    The old behavior opened every allocated BUY at once (= the measured LOSING policy of
    chasing the fire). Now each daily run does two things:
      1. FILL/EXPIRE yesterday's pending pullback orders (dip-and-reclaim under the fire
         bar's low within 5 bars → open at that bar's close; else expire).
      2. QUEUE a pending pullback order for each newly allocated BUY instead of buying it.
    NO real money / NO broker — writes ONLY brain/book.json + brain/pending.json.
    apply=False previews both steps. A fire that never dips is never bought — that cost is
    part of the measured policy (see brain/pending.py docstring)."""
    from . import journal, pending
    fills = pending.check_fills(apply=apply)             # step 1 — resolve existing orders
    res = run_universe(max_age=max_age)
    allocated = res.get("allocated", [])
    held = {p["ticker"] for p in journal.open_positions()}
    queued = {o["ticker"] for o in pending.list_pending()}
    # 🧠 step 1½ — OPUS FINAL DECIDER (2026-08-03): the last word on today's set. It sees every
    # candidate's full gate trace + regime + account + open data-gaps and may take or skip —
    # nothing else. Fail-open: with no API key the spine's decisions stand unchanged.
    opus = {"decisions": {}, "summary": None}
    if allocated:
        from . import agents, requests as breq
        try:
            open_qs = breq.list_requests(status="open")
        except Exception:
            open_qs = []
        opus = agents.final_decider(allocated, regime=res.get("regime"),
                                    account=res.get("account"), open_questions=open_qs)
    placed, skipped = [], []
    for d in allocated:
        tk = d.get("ticker")
        if tk in held:
            skipped.append({"ticker": tk, "why": "already open"});  continue
        if tk in queued:
            skipped.append({"ticker": tk, "why": "already pending"});  continue
        ov = opus["decisions"].get(tk)
        if ov and ov["action"] == "skip":
            skipped.append({"ticker": tk, "why": f"🧠 opus: {ov['reason']}"});  continue
        pb = d.get("pullback")
        if not pb:                                        # no fire-bar low -> no honest anchor
            skipped.append({"ticker": tk, "why": "no pullback anchor (fire bar low missing)"})
            continue
        o = pending.place(d, fire_date=pb["fire_date"], below=pb["below"], apply=apply)
        if o.get("skipped"):
            skipped.append({"ticker": tk, "why": o["skipped"]})
        else:
            placed.append({"ticker": tk, "edge": d.get("edge"), "below": pb["below"],
                           "fire_date": pb["fire_date"], "shares": d.get("shares"),
                           "preview": not apply})
    # 🧭 day trace — the funnel and every ticker's path, for the Brain panel's "How it decided" view
    if apply:
        try:
            _write_day_trace(res, placed, skipped, fills)
        except Exception:
            pass
    # 📙 shadow book (user 2026-11-02): every candidate the Brain selected, no slot / cash limit, same entry + exit
    shadow_out = None
    if apply:
        try:
            from . import shadow
            shadow_out = shadow.observe(res, placed, apply=True)
        except Exception as e:
            shadow_out = {"error": str(e)[:160]}
    # ❓ answer the brain's own open questions (paper fill = recorded fill, SEC report dates) — user 2026-11-01
    autoans = None
    if apply:
        try:
            from .requests_auto import auto_answer
            a = auto_answer(apply=True); autoans = {"answered": len(a["answered"]), "left": len(a["left"])}
        except Exception as e:
            autoans = {"error": str(e)[:160]}
    return {"applied": apply, "as_of": res.get("as_of"), "n_allocated": len(allocated), "auto_answered": autoans, "shadow": shadow_out,
            "taken": fills["filled"],                    # backward-compat: fills open positions
            "placed": placed, "expired": fills["expired"], "waiting": fills["waiting"],
            "skipped": skipped, "opus": opus.get("summary"), "opus_model": opus.get("model"),
            "account": journal.account_state()}


def auto_close(apply: bool = False, trail: float = 0.25, maxhold: int = 60,
               atr_k: float = 12.0) -> dict:
    from .runlog import track
    with track("paper_loop.auto_close" if apply else "auto_close.preview") as run:
        out = _auto_close(apply=apply, trail=trail, maxhold=maxhold, atr_k=atr_k)
        run.set(detail=f"closed {len(out.get('closed', []) or [])}")
        return out


def _auto_close(apply: bool = False, trail: float = 0.25, maxhold: int = 60,
                atr_k: float = 12.0) -> dict:
    """Paper auto-EXIT: walk each open paper position forward on DAILY bars since it opened and close
    it on the validated exit rule — STRUCTURAL STOP (the position's own stop, stop-first) /
    ATR-ADAPTIVE TRAILING stop from the peak / 60-bar time stop.
    ATR trail (2026-08-06, user-approved 6yr validation, 49/49 setups improved): per-position
    trail = clip(atr_k x ATR14%/close at entry, 15%, 60%) — a fixed 25% sits inside a volatile
    name's noise band and was the whole "segment weakness" artifact. atr_k=None reverts to the
    fixed `trail` fraction. Writes ONLY journal book.json. apply=False previews."""
    import duckdb
    from studio.db import tf_db_path
    from . import journal
    positions = journal.open_positions()
    con = duckdb.connect(tf_db_path("1d"), read_only=True)
    closed, kept = [], []
    # 🧬 split basis (2026-11-26, SPLIT_SEAM_AUDIT_1D): the 1D store is rebased in place on a split; a position written
    # before that still carries entry / stop / target on the old basis — bring it onto the store's basis first.
    try:
        from . import split_adjust as _SA
        if _SA.adjust_positions(positions, con) and apply:
            _doc = journal._load(); _doc["positions"] = positions; journal._save(_doc)
    except Exception:
        _SA = None
    for p in positions:
        tk = p["ticker"]; entry = float(p.get("entry") or 0); stop = float(p.get("stop") or 0)
        opened = str(p.get("opened", ""))[:10]
        if not entry:
            kept.append({"ticker": tk, "why": "no entry"}); continue
        # per-position ATR trail from the entry-day state (fallback: fixed `trail`)
        pos_trail = trail
        if atr_k:
            try:
                row = con.execute(
                    "SELECT any_value(atr_14)/any_value(\"close\") FROM bars "
                    "WHERE ticker=? AND substr(CAST(date AS VARCHAR),1,10) <= ? "
                    "GROUP BY date ORDER BY date DESC LIMIT 1", [tk, opened]).fetchone()
                if row and row[0] and row[0] > 0:
                    pos_trail = min(0.60, max(0.15, atr_k * float(row[0])))
            except Exception:
                pass
        # GROUP BY date — multi-universe tickers duplicate each bar ×3, which made the 60-BAR
        # time stop fire after 60 ROWS (= 20 days for a triple-listed name)
        bars = con.execute(
            "SELECT date, any_value(high) h, any_value(low) l, any_value(close) c, any_value(open) o FROM bars "
            "WHERE ticker=? AND substr(CAST(date AS VARCHAR),1,10) > ? "
            "GROUP BY date ORDER BY date", [tk, opened]).fetchall()
        if not bars:
            kept.append({"ticker": tk, "why": "no bars since open (opened today)"}); continue
        peak = entry; ex_px = ex_why = ex_date = None
        seam_hold = False
        for i, (d, hi, lo, cl, op) in enumerate(bars):
            hi, lo, cl = float(hi), float(lo), float(cl)
            op = float(op) if op is not None else cl
            # 🧬 an UNREBASED split step on the newest bar: hold one night — the nightly self-heal rebases it; a step that
            # is still there tomorrow is a real gap and exits normally on this bar
            if _SA and i == len(bars) - 1 and _SA.raw_seam(float(bars[i - 1][3]) if i else entry, op):
                seam_hold = True; break
            # 2026-10-24 (execution audit): a bar that OPENS through a stop fills at the open, not at the stop —
            # booking the stop price on a gap-down overstated every gapped exit.
            if stop and lo <= stop:                       # the position's own stop first
                # 2026-11-14: book_equal fills carry the hard −15 % stop (pending.check_fills) — label it as such;
                # positions opened before the switch keep their structural stop and its label.
                kind = "hard stop -15%" if p.get("policy") == "book_equal" else "structural stop"
                ex_px, ex_why, ex_date = round(min(stop, op), 4), kind + (" (gap)" if op < stop else ""), d; break
            peak = max(peak, hi)
            tstop = peak * (1 - pos_trail)
            if lo <= tstop:                               # ATR-adaptive (or fixed) trailing
                ex_px, ex_why, ex_date = round(min(tstop, op), 4), f"trail-{pos_trail*100:.0f}%" + (" (gap)" if op < tstop else ""), d; break
            if i + 1 >= maxhold:                          # 60-bar time stop
                ex_px, ex_why, ex_date = cl, "60-bar time", d; break
        if seam_hold:
            kept.append({"ticker": tk, "bars_held": len(bars), "why": "split-sized gap on the newest bar, not rebased yet — held"}); continue
        if ex_px is None:
            kept.append({"ticker": tk, "bars_held": len(bars), "peak": round(peak, 2),
                         "unrealized_pct": round((float(bars[-1][3]) / entry - 1) * 100, 2)}); continue
        if apply:
            rec = journal.close_position(tk, round(ex_px, 4), ex_why, exit_date=str(ex_date)[:10])
            a = rec.get("analysis", {})
            closed.append({"ticker": tk, "exit": rec["exit"], "pnl": rec["pnl"], "reason": ex_why, "exit_date": rec.get("exit_date"),
                           "verdict": a.get("verdict"), "quality": a.get("quality")})
        else:
            closed.append({"ticker": tk, "would_close": round(ex_px, 2), "reason": ex_why,
                           "ret_pct": round((ex_px / entry - 1) * 100, 2), "preview": True})
    con.close()
    return {"applied": apply, "n_open": len(positions), "closed": closed, "kept": kept,
            "account": journal.account_state()}


def er_registry_cols() -> list:
    """registry edges the spine may FIRE on standalone: a live edge_replay col AND action=signal.
    action=context edges (broad/booster: atomic, zoneretest, parabola, p55, spring, t6_sc) stay in
    the brain's memory + revalidation but are not standalone buy-triggers — they inform confluence."""
    from . import registry
    return [e for e in registry.live_edges(direction="long")
            if e.get("col") and e.get("action") == "signal"]
