"""brain/journal.py — Layer 9 (live): the account state the brain protects.

Tracks open positions + closed trades so the portfolio envelope (Layer 8) runs on REAL state
instead of an empty paper book: open risk, drawdown, and losing-streak feed straight into the
size/allocation math. JSON-backed, isolated. Starts empty (paper) — behaves like before until
the first trade is recorded, then the envelope becomes live.
"""
from __future__ import annotations
import json
import os
from typing import Optional

_DIR = os.path.dirname(os.path.abspath(__file__))
_PATH = os.path.join(_DIR, "book.json")


def _load() -> dict:
    if not os.path.exists(_PATH):
        return {"starting_capital": 10_000.0, "peak_equity": 10_000.0,
                "positions": [], "closed": []}
    with open(_PATH) as f:
        return json.load(f)


def _save(doc: dict) -> None:
    with open(_PATH, "w") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
        f.write("\n")


def open_position(pos: dict) -> dict:
    """Record an opened trade (from a brain BUY decision). Idempotent by ticker (one at a time)."""
    doc = _load()
    if any(p["ticker"] == pos["ticker"] for p in doc["positions"]):
        raise ValueError(f"{pos['ticker']} already open")
    keep = ("ticker", "edge", "edge_title", "tier", "shares", "entry", "stop", "target", "sector",
            "risk_dollars", "opened", "log", "regime_risk_mult", "opened_regime",
            "fire_date", "below",   # 🎯 signal-bar date + pullback trigger — the chart's markers
            "policy", "struct_stop")  # 📏 which exit/sizing policy opened it + the plan's invalidation level (audit)
    rec = {k: pos.get(k) for k in keep if pos.get(k) is not None}
    if "opened" not in rec:
        from datetime import date
        rec["opened"] = date.today().isoformat()
    rec["position_value"] = round(rec.get("shares", 0) * rec.get("entry", 0), 2)
    try:                                     # 📈 what the backtest expects of this setup under the Brain's own exit
        from . import expectation
        rec["expected"] = expectation.expect(rec.get("edge") or "")
    except Exception:
        pass
    if "fingerprint" not in rec:             # snapshot which signals were active at entry
        try:
            from . import fingerprint
            rec["fingerprint"] = fingerprint.capture(rec["ticker"])
        except Exception:
            rec["fingerprint"] = []
    doc["positions"].append(rec)
    _save(doc)
    try:                                     # the brain asks for what it can't see, at open time
        from . import requests
        requests.raise_for_position(rec)
    except Exception:
        pass
    return rec


def close_position(ticker: str, exit_price: float, reason: str = "", exit_date: str | None = None) -> dict:
    doc = _load()
    idx = next((i for i, p in enumerate(doc["positions"]) if p["ticker"] == ticker), None)
    if idx is None:
        raise ValueError(f"{ticker} not open")
    p = doc["positions"].pop(idx)
    pnl = round((exit_price - p["entry"]) * p["shares"], 2)
    from datetime import date
    rec = {**p, "exit": round(exit_price, 4), "pnl": pnl, "closed": date.today().isoformat(),
           "reason": reason}
    if exit_date:                            # 2026-11-11: the bar the exit happened on ("closed" = the day it was booked)
        rec["exit_date"] = str(exit_date)[:10]
    try:                                     # 📈 where the realized result falls in the backtest's distribution
        from . import expectation
        r = (exit_price / p["entry"] - 1) * 100
        rec["ret_pct"] = round(r, 3)
        rec["pctile"] = expectation.pctile(p.get("edge") or "", r,
                                           entry="pullback" if p.get("below") is not None else "close_D")
    except Exception:
        pass
    # ── autopsy: dissect the trade against its edge's base-rate, store + log the lesson ──
    try:
        from . import autopsy
        rec["analysis"] = autopsy.analyze(rec)
    except Exception as e:
        rec["analysis"] = {"verdict": "unknown", "note": f"autopsy failed: {e}"}
    doc["closed"].append(rec)
    # update peak equity on realized gains
    eq = doc["starting_capital"] + sum(c["pnl"] for c in doc["closed"])
    doc["peak_equity"] = max(doc.get("peak_equity", doc["starting_capital"]), eq)
    _save(doc)
    try:                                     # append the lesson to the brain's learning memory
        from .learn import _log_append
        a = rec.get("analysis", {})
        _log_append({"date": rec["closed"], "kind": "trade_autopsy", "edge": rec.get("edge"),
                     "ticker": ticker, "observation": f"{a.get('verdict')} / {a.get('attribution')} "
                     f"({a.get('ret_pct')}%, {a.get('r_multiple')}R)", "action": a.get("lesson", "")})
    except Exception:
        pass
    return rec


def closed_trades() -> list:
    """Closed trades newest-first, each carrying its autopsy (for the UI's win/loss analysis)."""
    return list(reversed(_load()["closed"]))


def open_positions() -> list:
    """The list the portfolio envelope consumes: {sector, risk_dollars, position_value, ...}."""
    return _load()["positions"]


def _last_closes(tickers: list) -> dict:
    """Latest daily close per ticker from the 1D store (read-only, the same connection live.auto_close uses)."""
    if not tickers:
        return {}
    try:
        import duckdb
        from studio.db import tf_db_path
        con = duckdb.connect(tf_db_path("1d"), read_only=True)
        try:
            ph = ",".join("?" * len(tickers))
            rows = con.execute(f"""SELECT ticker, close FROM bars WHERE ticker IN ({ph})
                    QUALIFY row_number() OVER (PARTITION BY ticker ORDER BY date DESC) = 1""", list(tickers)).fetchall()
        finally:
            con.close()
        return {t: float(c) for t, c in rows if c is not None}
    except Exception:
        return {}


def _history_peak() -> float:
    """Highest daily mark-to-market equity this book reached in reports/brain_daily/history.json (seed for the MTM peak)."""
    key = "equity_full" if os.path.basename(_PATH).startswith("book_full") else "equity"
    try:
        with open(os.path.join(_DIR, "..", "..", "reports", "brain_daily", "history.json")) as f:
            return max([float(r.get(key) or 0) for r in json.load(f)] or [0.0])
    except Exception:
        return 0.0


def account_state() -> dict:
    """Realized equity, mark-to-market drawdown, losing-streak, open risk — fed to the brain.

    2026-11-11 (user "Yes, switch to MTM"): the drawdown that drives the throttle {5 %: x0.75, 10 %: x0.50, 15 %: x0.25}
    is measured on MARK-TO-MARKET equity (realized + open positions at the latest close) from the highest MTM equity seen
    (persisted as peak_equity_mtm). Before, it was realized-only: on 11-10 that read −6.7 % while the book was +2.3 %
    and the throttle blocked every new order. `equity` stays realized (sizing unchanged); `drawdown_realized` is kept
    for the audit. If a close is missing the position counts at its entry (0 unrealized)."""
    doc = _load()
    closed = doc["closed"]
    realized = sum(c["pnl"] for c in closed)
    equity = doc["starting_capital"] + realized
    peak_r = max(doc.get("peak_equity", doc["starting_capital"]), equity)
    drawdown_realized = (peak_r - equity) / peak_r if peak_r > 0 else 0.0
    closes = _last_closes([p["ticker"] for p in doc["positions"]])
    unreal = sum((closes[p["ticker"]] - float(p["entry"])) * float(p["shares"])
                 for p in doc["positions"] if p["ticker"] in closes and p.get("entry") and p.get("shares"))
    equity_mtm = equity + unreal
    stored = doc.get("peak_equity_mtm")
    peak = max(float(stored) if stored else max(float(doc["starting_capital"]), _history_peak()), equity_mtm)
    if stored is None or peak > float(stored) + 0.005:
        try:                                            # persist only the peak, on a fresh read (no lost writes)
            fresh = _load(); fresh["peak_equity_mtm"] = round(peak, 2); _save(fresh)
        except Exception:
            pass
    drawdown = (peak - equity_mtm) / peak if peak > 0 else 0.0
    # trailing consecutive losses
    streak = 0
    for c in reversed(closed):
        if c["pnl"] < 0:
            streak += 1
        else:
            break
    open_risk = sum(float(p.get("risk_dollars", 0)) for p in doc["positions"])
    return {
        "starting_capital": doc["starting_capital"],
        "equity": round(equity, 2),
        "realized_pnl": round(realized, 2),
        "drawdown": round(max(0.0, drawdown), 4),
        "drawdown_basis": "mtm",
        "equity_mtm": round(equity_mtm, 2),
        "peak_equity_mtm": round(peak, 2),
        "drawdown_realized": round(drawdown_realized, 4),
        "losing_streak": streak,
        "open_positions": len(doc["positions"]),
        "open_risk": round(open_risk, 2),
        "open_risk_pct": round(open_risk / doc["starting_capital"], 4),
        "n_closed": len(closed),
    }


def reset() -> None:
    """Wipe the paper book back to starting capital."""
    _save({"starting_capital": 10_000.0, "peak_equity": 10_000.0, "positions": [], "closed": []})
