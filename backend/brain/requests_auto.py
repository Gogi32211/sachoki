"""brain/requests_auto.py — the routine answers the brain's open questions itself (user 2026-11-01: "I want the routine
to answer all open questions itself"). Thin driver over brain/answers.py (catalog, resolvers, ledger):

  every open question  → answers.resolve() → requests.answer(..., by="routine", meta={confidence, sources, resolver,
                         valid_until, predicted}); machine-checkable answers also go to the accuracy ledger.
  routine answers that expired (valid_until passed) on still-held names are re-resolved; a user's answer is never
  overwritten.
Anything with no resolver stays open and is listed under `left` — the routine answers those by hand with the
`brain-question-resolver` skill (ROUTINE.md step 2¼). Nothing is ever invented.

CLI:  backend/.venv/bin/python -m brain.requests_auto            (preview)
      backend/.venv/bin/python -m brain.requests_auto apply
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged
import json
import sys
from datetime import date

from . import answers as A
from . import requests as breq


@_rl_logged("requests_auto")
def auto_answer(apply: bool = False) -> dict:
    feed, feed_age = A._feed()
    allr = breq.list_requests()
    open_reqs = [r for r in allr if r.get("status") == "open"]
    held = {p.get("ticker") for _, path in A.BOOKS for p in A._jload(path, {}).get("positions", [])}
    today = date.today().isoformat()
    redo = [r for r in allr if r.get("status") == "answered" and r.get("answered_by") in ("routine", "opus-5")
            and (not r.get("confidence")                                            # legacy answer without evidence
                 or (r.get("kind") == "catalyst" and r.get("ticker") in held and (r.get("valid_until") or "") < today))]
    answered, left = [], []
    for r in open_reqs + redo:
        res = A.resolve(r, feed, feed_age)
        if not res:
            if r.get("status") == "answered":             # a historical answer the books no longer cover — keep as is
                continue
            left.append({"id": r["id"], "kind": r.get("kind"), "ticker": r.get("ticker"), "question": r.get("question")})
            continue
        row = {"id": r["id"], "kind": r.get("kind"), "ticker": r.get("ticker"), "value": res["value"],
               "confidence": res["confidence"], "resolver": res["resolver"], "re_resolved": r.get("status") == "answered"}
        if apply:
            meta = {k: res.get(k) for k in ("confidence", "sources", "resolver", "valid_until", "predicted")}
            out = breq.answer(r["id"], res["value"], by="routine", meta=meta)
            row["applied"] = out.get("applied") if isinstance(out, dict) else None
            A.record_prediction(r["id"], r.get("ticker") or "", res)
        answered.append(row)
    return {"applied": apply, "open_before": len(open_reqs), "re_resolved": len(redo), "answered": answered, "left": left}


if __name__ == "__main__":
    print(json.dumps(auto_answer(apply=len(sys.argv) > 1 and sys.argv[1] == "apply"), ensure_ascii=False, indent=1))
