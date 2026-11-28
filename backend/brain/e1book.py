"""brain/e1book.py — 📈 E1 paper book (2026-11-29, user "ki, A da B orive gaakete").

The E1_BOOK_V1 account (seal 952b0ae573c84b61) run as a PAPER book beside STRICT / FULL / SHADOW. Nothing else in the Brain reads it.
  event   data/e1_events.parquet rows with e1 = True (earnings reaction >= 2.95 ATR over SPY on session R; nightly store)
  entry   the open of the next session after R, + 15 bp; size 2.5 % of the variant's equity at the previous close; max 40 open;
          one position per ticker; same-day events in a fixed pseudo-random order (hash of ticker + date)
  exit    Book exit, identical to research_out/e1_book_v1 sim(): 15 % hard stop (open / low), trail = clip(12 × ATR%_R, 15 %, 60 %)
          from the running high (open / low), time exit at the 60th bar's close; − 15 bp
  books   OVERLAY: idle capital held in SPY (close-to-close) · SLEEVE: idle capital in cash. Both start at $100,000 on START.
Prices come only from COMPLETE daily bars in the app DB (read-only), so a day is booked once its bar exists; the run is idempotent
(it resumes from the last processed session). State: brain/book_e1.json. No broker, no real money.
"""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
STATE = os.path.join(HERE, "book_e1.json")
EVENTS = os.path.join(ROOT, "data", "e1_events.parquet")
START = "2026-11-30"            # first entry session (events from the session before)
EQ0 = 100_000.0
SIZE, MAX_OPEN, S = 0.025, 40, 0.0015
HARD, TR_MULT, TR_LO, TR_HI, HOLD = 0.15, 12.0, 0.15, 0.60, 60
STALE_DAYS = 10                 # a ticker with no bar for this many sessions is closed at its last close


def _load() -> dict:
    if os.path.exists(STATE):
        with open(STATE) as f:
            return json.load(f)
    return {"start": START, "last_day": None, "cash": {"OVERLAY": EQ0, "SLEEVE": EQ0}, "open": {}, "closed": [], "curve": [],
            "created": datetime.now().isoformat(timespec="seconds")}


def _save(st: dict) -> None:
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, indent=1, default=str)
    os.replace(tmp, STATE)


def _bars(tickers: list, lo: str, hi: str) -> pd.DataFrame:
    import duckdb
    from studio.paths import ANALYTICS_DB
    if not tickers:
        return pd.DataFrame(columns=["ticker", "d", "open", "high", "low", "close", "atr_14"])
    con = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        q = ",".join("'" + t.replace("'", "") + "'" for t in sorted(set(tickers)))
        return con.execute(f"""select ticker, cast(date as varchar)[:10] d, any_value(open) "open", any_value(high) "high", any_value(low) "low",
                                      any_value(close) "close", any_value(atr_14) "atr_14"
                               from bars where ticker in ({q}) and date between '{lo}' and '{hi}' group by 1, 2 order by 1, 2""").fetchdf()
    finally:
        con.close()


def _sessions(lo: str) -> list:
    b = _bars(["SPY"], lo, "2100-01-01")
    return b.d.tolist(), dict(zip(b.d, b.close.astype(float)))


def _events() -> pd.DataFrame:
    E = pd.read_parquet(EVENTS)
    E = E[E.e1.astype(bool) & E.liq.astype(bool)].copy()
    E["d"] = E.d.astype(str).str[:10]
    return E[["ticker", "d", "ar"]]


def _order_key(t: str, d: str) -> str:
    return hashlib.sha256(f"{t}|{d}".encode()).hexdigest()


def update(apply: bool = True) -> dict:
    """Book every complete session after the last processed one. apply=False computes without saving."""
    st = _load()
    prev_lo = (pd.Timestamp(st["start"]) - pd.Timedelta(days=20)).strftime("%Y-%m-%d")
    days, spy = _sessions(prev_lo)
    todo = [d for d in days if d >= st["start"] and (st["last_day"] is None or d > st["last_day"])]
    if not todo:
        return {"status": "up to date", "last_day": st["last_day"], "open": len(st["open"])}
    E = _events()
    need = set(st["open"]) | set(E[E.d >= days[max(0, days.index(todo[0]) - 1)]].ticker)
    B = _bars(list(need), days[max(0, days.index(todo[0]) - 1)], todo[-1])
    bar = {(r.ticker, r.d): r for r in B.itertuples(index=False)}
    log = []
    for d in todo:
        i = days.index(d); dprev = days[i - 1]
        eq_prev = {v: st["curve"][-1][v] if st["curve"] else EQ0 for v in ("OVERLAY", "SLEEVE")}
        # 1) entries at today's open: E1 events dated on the previous session
        ev = E[E.d == dprev].copy()
        ev["k"] = [_order_key(t, dprev) for t in ev.ticker]
        for r in ev.sort_values("k").itertuples(index=False):
            if len(st["open"]) >= MAX_OPEN:
                break
            if r.ticker in st["open"]:
                continue
            b0, bR = bar.get((r.ticker, d)), bar.get((r.ticker, dprev))
            if b0 is None or bR is None or not (b0.open > 0) or not (bR.close > 0) or not (bR.atr_14 == bR.atr_14):
                log.append(f"{d} skip {r.ticker}: no bar"); continue
            e = float(b0.open) * (1 + S); a = float(bR.atr_14) / float(bR.close)
            size = {v: SIZE * eq_prev[v] for v in eq_prev}
            st["open"][r.ticker] = {"event_day": dprev, "entry_day": d, "entry": e, "atrp": a, "hard": e * (1 - HARD),
                                    "trail": min(max(a * TR_MULT, TR_LO), TR_HI), "peak": e, "bars": 0, "last_close": float(b0.open),
                                    "last_seen": d, "size": size, "ar": float(r.ar)}
            for v in size:
                st["cash"][v] -= size[v]
            log.append(f"{d} BUY {r.ticker} @ {e:.2f} (E1 {dprev}, AR {r.ar:+.2f})")
        # 2) idle capital: SPY for OVERLAY
        st["cash"]["OVERLAY"] *= spy[d] / spy[dprev]
        # 3) exits on today's bar (sim order: hard stop open/low → trail open/low → peak update; time exit at bar 60)
        for t in list(st["open"]):
            p = st["open"][t]; b = bar.get((t, d))
            if b is None:
                gap = i - days.index(p["last_seen"]) if p["last_seen"] in days else 0
                if gap >= STALE_DAYS:
                    _close(st, t, p["last_close"], d, "stale (no bar)", log)
                continue
            p["bars"] += 1; first = p["entry_day"] == d; o_, h_, l_, c_ = float(b.open), float(b.high), float(b.low), float(b.close)
            px = why = None
            if not first and o_ <= p["hard"]:
                px, why = o_, "hard stop (open)"
            elif l_ <= p["hard"]:
                px, why = p["hard"], "hard stop"
            else:
                ts = p["peak"] * (1 - p["trail"])
                if not first and o_ <= ts:
                    px, why = o_, "trail (open)"
                elif l_ <= ts:
                    px, why = ts, "trail"
            if px is None:
                p["peak"] = max(p["peak"], h_)
                if p["bars"] >= HOLD:
                    px, why = c_, "time (60 bars)"
            p["last_close"], p["last_seen"] = c_, d
            if px is not None:
                _close(st, t, px, d, why, log)
        # 4) mark to market
        row = {"d": d, "spy": spy[d], "n_open": len(st["open"])}
        for v in ("OVERLAY", "SLEEVE"):
            row[v] = st["cash"][v] + sum(p["size"][v] * p["last_close"] / p["entry"] for p in st["open"].values())
        st["curve"].append(row)
        st["last_day"] = d
    if apply:
        _save(st)
    return {"status": "booked", "days": todo, "events_log": log[-60:], "open": len(st["open"]),
            "equity": {v: round(st["curve"][-1][v], 2) for v in ("OVERLAY", "SLEEVE")}}


def _close(st: dict, t: str, px: float, d: str, why: str, log: list) -> None:
    p = st["open"].pop(t)
    r = px / p["entry"] - 1 - S
    for v in p["size"]:
        st["cash"][v] += p["size"][v] * (1 + r)
    st["closed"].append({"ticker": t, "event_day": p["event_day"], "entry_day": p["entry_day"], "exit_day": d, "entry": round(p["entry"], 4),
                         "exit": round(px, 4), "ret_pct": round(r * 100, 2), "bars": p["bars"], "why": why, "ar": p.get("ar")})
    log.append(f"{d} SELL {t} @ {px:.2f} ({why}, {r * 100:+.1f} %)")


def overview() -> dict:
    """Dashboard / daily report: equity vs SPY, open positions, recent closes, the latest E1 events (today's list)."""
    st = _load(); cv = pd.DataFrame(st["curve"])
    out = {"start": st["start"], "last_day": st["last_day"], "rules": "2.5 % per E1 event · max 40 · Book exit · OVERLAY idle→SPY · SLEEVE idle→cash",
           "seal": "E1_BOOK_V1 952b0ae573c84b61 (erratum: vs SPY total return NOT better) · forward E1_BOOK_FWD 2028-03-01 / 2029-03-01 · SPY shown = price only, without dividends (~−1.5 %/yr)", "open": [], "closed_recent": st["closed"][-15:][::-1]}
    if len(cv):
        days_, spy_ = _sessions((pd.Timestamp(st["start"]) - pd.Timedelta(days=10)).strftime("%Y-%m-%d"))
        prev = [d for d in days_ if d < st["start"]]
        s0 = spy_[prev[-1]] if prev else float(cv.spy.iloc[0])
        out["equity"] = {"OVERLAY": round(cv.OVERLAY.iloc[-1] / EQ0 * 100 - 100, 2), "SLEEVE": round(cv.SLEEVE.iloc[-1] / EQ0 * 100 - 100, 2),
                         "SPY": round(cv.spy.iloc[-1] / s0 * 100 - 100, 2)}
        out["curve"] = [{"d": r.d, "OVERLAY": round(r.OVERLAY / EQ0 * 100, 2), "SLEEVE": round(r.SLEEVE / EQ0 * 100, 2),
                         "SPY": round(r.spy / s0 * 100, 2)} for r in cv.itertuples(index=False)]
        cl = pd.DataFrame(st["closed"])
        if len(cl):
            out["closed_stats"] = {"n": int(len(cl)), "win_pct": round(float((cl.ret_pct > 0).mean() * 100), 1),
                                   "mean_ret": round(float(cl.ret_pct.mean()), 2), "median_ret": round(float(cl.ret_pct.median()), 2)}
    for t, p in sorted(st["open"].items(), key=lambda kv: kv[1]["entry_day"]):
        out["open"].append({"ticker": t, "entry_day": p["entry_day"], "entry": round(p["entry"], 2), "last": round(p["last_close"], 2),
                            "ret_pct": round((p["last_close"] / p["entry"] - 1) * 100, 2), "bars": p["bars"],
                            "stop": round(max(p["hard"], p["peak"] * (1 - p["trail"])), 2)})
    try:
        E = _events(); last = E.d.max(); today = E[E.d == last].sort_values("ar", ascending=False)
        out["latest_events"] = {"session": last, "n": int(len(today)), "tickers": [{"ticker": r.ticker, "ar": round(float(r.ar), 2)} for r in today.itertuples(index=False)]}
    except Exception as e:
        out["latest_events"] = {"error": str(e)[:120]}
    return out


if __name__ == "__main__":
    import sys
    print(json.dumps(update(apply="--apply" in sys.argv), indent=1, default=str))
