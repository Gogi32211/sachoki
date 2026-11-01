"""brain/weekly.py — 📰 the facts for the Friday review (user 2026-11-01). The routine (skill `brain-weekly-review`) turns
them into a short Georgian review in reports/brain_daily/weekly_review.md, shown in the Brain panel.

Facts only, all from the Brain's own files: both books this week (equity change, opens, closes with their exit reason),
FULL vs STRICT disagreements and what they did, drift status changes, open proposals, answer accuracy, and the
report dates of held names in the next 10 days.
CLI: backend/.venv/bin/python -m brain.weekly → reports/brain_daily/weekly.json
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged

import json
import os
import re
from datetime import date, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.join(os.path.dirname(os.path.dirname(_DIR)), "reports", "brain_daily")


def _j(p, d):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return d


@_rl_logged("weekly.build")
def build(today: date | None = None) -> dict:
    today = today or date.today()
    start = (today - timedelta(days=today.weekday())).isoformat()          # Monday of this week
    hist = _j(os.path.join(REPORT, "history.json"), [])
    before = [h for h in hist if h.get("date", "") < start]
    now = hist[-1] if hist else {}
    base = before[-1] if before else (hist[0] if hist else {})
    books = {}
    for name, f in (("STRICT", "book.json"), ("FULL", "book_full.json")):
        doc = _j(os.path.join(_DIR, f), {})
        books[name] = {
            "opened": [{"ticker": p["ticker"], "opened": p.get("opened"), "entry": p.get("entry"), "edge": p.get("edge_title") or p.get("edge")}
                       for p in doc.get("positions", []) if str(p.get("opened", "")) >= start],
            "closed": [{"ticker": t.get("ticker"), "closed": t.get("closed"), "pnl": t.get("pnl"), "reason": t.get("reason") or t.get("exit_reason")}
                       for t in doc.get("closed", []) if str(t.get("closed", "")) >= start],
            "open_now": len(doc.get("positions", [])),
        }
    log = [e for e in _j(os.path.join(_DIR, "full_log.json"), []) if e.get("date", "") >= start]
    disagree = [e for e in log if (e.get("action") == "take") != bool(e.get("strict_allocated"))]
    held = {p["ticker"] for f in ("book.json", "book_full.json") for p in _j(os.path.join(_DIR, f), {}).get("positions", [])}
    soon = []
    for r in _j(os.path.join(_DIR, "requests.json"), []):
        if r.get("kind") == "catalyst" and r.get("ticker") in held:
            m = re.search(r"(\d{4}-\d{2}-\d{2})", ((r.get("predicted") or {}).get("next_report") or r.get("answer") or ""))
            nr = (r.get("predicted") or {}).get("next_report") or (m.group(1) if m else None)
            if nr and today.isoformat() <= nr <= (today + timedelta(days=14)).isoformat():
                soon.append({"ticker": r["ticker"], "next_report": nr, "confidence": r.get("confidence")})
    drift = _j(os.path.join(REPORT, "drift.json"), [])
    out = {"week_from": start, "built": today.isoformat(),
           "equity": {"STRICT": [base.get("equity"), now.get("equity")], "FULL": [base.get("equity_full"), now.get("equity_full")]},
           "books": books, "full_decisions": len(log), "full_disagreements": disagree[:30],
           "drift": {k: [r.get("title") for r in drift if isinstance(r, dict) and r.get("status_code") == k] for k in ("broken", "weakening")},
           "proposals_open": _j(os.path.join(REPORT, "proposals.json"), {}).get("open", []),
           "answer_quality": {k: v for k, v in _j(os.path.join(REPORT, "answer_quality.json"), {}).items() if k in ("catalyst_live", "answers")},
           "reports_next_14d": sorted(soon, key=lambda x: x["next_report"])}
    os.makedirs(REPORT, exist_ok=True)
    with open(os.path.join(REPORT, "weekly.json"), "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    return {"week_from": start, "full_decisions": len(log), "disagreements": len(disagree), "reports_next_14d": len(soon)}


if __name__ == "__main__":
    print(json.dumps(build(), ensure_ascii=False))
