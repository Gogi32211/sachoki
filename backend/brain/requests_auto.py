"""brain/requests_auto.py — the routine answers the brain's open questions itself (user 2026-11-01:
"I want the routine to answer all open questions itself — NEEDS INPUT 16 open").

Every question the brain raises has an answer it can find in its own data:
  fill_price  both books are PAPER books — the fill IS the price the paper loop recorded (book.json /
              book_full.json). Answering with that price is a no-op apply that closes the question.
  catalyst    SEC report dates from earnings_feed (data/earnings_dates.json): last filed report, and the
              next one as a ~91-day cadence ESTIMATE (marked as such — never presented as confirmed),
              and whether it falls inside the 60-bar hold.
  other kinds a policy answer (see POLICY) — e.g. outcome logging is automatic (auto_close).
Anything it cannot answer stays open and is listed by `left`, so the routine (ROUTINE.md step 1½)
answers it by hand with requests.answer(id, value, by="routine"). Nothing is ever invented.

CLI:  backend/.venv/bin/python -m brain.requests_auto            (preview)
      backend/.venv/bin/python -m brain.requests_auto apply
"""
from __future__ import annotations
import json
import os
import sys
from datetime import date, timedelta

from . import requests as breq

_DIR = os.path.dirname(os.path.abspath(__file__))
BOOKS = (("STRICT", os.path.join(_DIR, "book.json")), ("FULL", os.path.join(_DIR, "book_full.json")))
HOLD_CAL_DAYS = 87          # 60 trading bars ≈ 87 calendar days
CADENCE_DAYS = 91

POLICY = {
    "outcome_logging": "Automatic: the 17:30 paper loop closes trades (auto_close) and logs every outcome; no manual logging needed.",
    "config": "Not needed: the LLM overlays (critic / regime-synth / postmortem) are optional and fail-open; the daily routine (Claude) does the reasoning, and no API key is added by the routine.",
}


def _jload(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def _position(tk: str):
    """(book, position) of the newest open paper position for the ticker, else the newest closed one."""
    best = None
    for name, path in BOOKS:
        doc = _jload(path, {})
        for p in doc.get("positions", []):
            if p.get("ticker") == tk and (best is None or str(p.get("opened", "")) > str(best[1].get("opened", ""))):
                best = (name, p, "open")
    if best:
        return best
    for name, path in BOOKS:
        for p in _jload(path, {}).get("closed", []):
            if p.get("ticker") == tk and (best is None or str(p.get("closed", "")) > str(best[1].get("closed", ""))):
                best = (name, p, "closed")
    return best


def _fill(r: dict):
    hit = _position(r.get("ticker") or "")
    if not hit:
        return None
    book, p, state = hit
    px = p.get("entry")
    if px is None:
        return None
    return str(round(float(px), 4)), f"paper {book} fill recorded by the paper loop on {p.get('opened')} ({state}); no broker — plan price = fill"


def _catalyst(r: dict, feed: dict, feed_age_d: float | None):
    tk = r.get("ticker") or ""
    hit = _position(tk)
    opened = date.fromisoformat(str(hit[1].get("opened"))[:10]) if hit and hit[1].get("opened") else date.today()
    ds = sorted(feed.get(tk) or [])
    stale = f" (feed {feed_age_d:.0f} d old)" if feed_age_d is not None and feed_age_d > 10 else ""
    if not ds:
        return (f"No SEC report dates on file for {tk}{stale} — no known catalyst; treated as none.",
                "earnings_feed has no 10-Q/10-K/8-K 2.02 for this ticker")
    last = date.fromisoformat(ds[-1])
    nxt, how = next_report(ds)
    end = opened + timedelta(days=HOLD_CAL_DAYS)
    inside = opened <= nxt <= end
    return (f"Last report filed {last.isoformat()}; next ≈ {nxt.isoformat()} ({how}, not confirmed)"
            f" — {'INSIDE' if inside else 'outside'} the 60-bar hold (to ≈ {end.isoformat()}){stale}.",
            "SEC EDGAR filing dates (earnings_feed); " + how)


def _events(ds: list) -> list:
    """report EVENTS: filing dates within 20 days (8-K 2.02 + the 10-Q a few days later) collapse to the first."""
    ev = []
    for x in sorted({date.fromisoformat(str(v)[:10]) for v in ds}):
        if not ev or (x - ev[-1]).days > 20:
            ev.append(x)
    return ev


def next_report(ds: list, today: date | None = None):
    """Next report date. Same quarter last year + 364 d (measured 2026-11-01 on 24,130 reports 2025-26: median error
    1 d, 89 % within 7 d) beats last + 91 d (median 8 d, 49 % within 7 d); the cadence rule is the fallback only."""
    today = today or date.today()
    ev = _events(ds)
    cands = sorted(y + timedelta(days=364) for y in ev if y + timedelta(days=364) >= today - timedelta(days=3))
    cands = [c for c in cands if not ev or (c - ev[-1]).days > 30]          # skip the year-ago twin of the latest report
    if cands:
        return cands[0], "same quarter last year + 364 d — median error 1 d, 89 % within 7 d"
    nxt = ev[-1] + timedelta(days=CADENCE_DAYS)
    while nxt < today:
        nxt += timedelta(days=CADENCE_DAYS)
    return nxt, "last report + 91 d cadence (fallback; median error 8 d)"


def auto_answer(apply: bool = False) -> dict:
    try:
        from earnings_feed import load as _eload, OUT as _eout
        import time
        feed = _eload(); feed_age = (time.time() - os.path.getmtime(_eout)) / 86400
    except Exception:
        feed, feed_age = {}, None
    open_reqs = breq.list_requests(status="open")
    # catalyst answers age (the next report date moves as filings land) — the routine's own catalyst answers on still-open
    # positions are re-resolved every run; a user's answer is never overwritten
    held = {p.get("ticker") for _, path in BOOKS for p in _jload(path, {}).get("positions", [])}
    redo = [r for r in breq.list_requests(status="answered")
            if r.get("kind") == "catalyst" and r.get("answered_by") == "routine" and r.get("ticker") in held]
    answered, left = [], []
    for r in open_reqs + redo:
        kind = r.get("kind")
        got = None
        if kind == "fill_price":
            got = _fill(r)
        elif kind == "catalyst":
            got = _catalyst(r, feed, feed_age)
        elif kind in POLICY:
            got = (POLICY[kind], "policy answer")
        if not got:
            left.append({"id": r["id"], "kind": kind, "ticker": r.get("ticker"), "question": r.get("question")})
            continue
        value, note = got
        if r.get("status") == "answered" and r.get("answer") == value:
            continue
        row = {"id": r["id"], "kind": kind, "ticker": r.get("ticker"), "value": value, "note": note}
        if apply:
            res = breq.answer(r["id"], value, by="routine")
            row["applied"] = res.get("applied") if isinstance(res, dict) else None
        answered.append(row)
    return {"applied": apply, "open_before": len(open_reqs), "answered": answered, "left": left}


if __name__ == "__main__":
    print(json.dumps(auto_answer(apply=len(sys.argv) > 1 and sys.argv[1] == "apply"), ensure_ascii=False, indent=1))
