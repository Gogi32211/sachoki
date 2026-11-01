# Brain question resolver — the routine's playbook (2026-11-01)

The user: "a system so the answers are much more accurate — do it 100 %". The Brain raises questions about its own
data gaps; nobody but the routine answers them. An answer is only as good as its measured accuracy, so every answer
carries its evidence and, where it can be checked later, becomes a scored prediction.

Code: `brain/answers.py` (CATALOG, resolvers, ledger, FULL decision audit) · driver `brain/requests_auto.py` ·
output `reports/brain_daily/answer_quality.json` (shown in the Brain panel under 🎯 Answers).

## 1 · Every run
1. `cd backend && .venv/bin/python -m brain.requests_auto apply` — code resolvers answer every kind they know, and
   re-resolve the routine's expired answers on held names.
2. For each id under `left` (a kind with no resolver), answer by hand — section 2.
3. `.venv/bin/python -m brain.answers score` (daily_report.py also runs it) — scores the ledger and the FULL audit.
4. Goal: 0 open questions. Never ask the user.

## 2 · Answering by hand (a kind code cannot settle)
Look in this order and stop at the first that settles it:
1. the Brain's own files — book.json / book_full.json, pending*.json, full_log.json, learning.json, findings.json;
2. the app's own endpoints (the dossier's sources): `/api/dashboard/ticker-news/{T}`, `/api/company-intel/{T}`,
   `/api/journal/insider/marks/{T}`, `/api/brain/*`. Never a vendor API directly; never invent.
Then record:
```python
from brain import requests
requests.answer("<id>", "<one or two sentences, English, with the date of every fact>", by="routine",
                meta={"confidence": "confirmed" | "estimate" | "unknown",
                      "resolver": "routine_manual",
                      "sources": [{"name": "<file or endpoint>", "ref": "<the exact line / headline / value>"}],
                      "valid_until": "<YYYY-MM-DD, when this must be re-checked>",
                      "predicted": None})        # or a machine-checkable value, e.g. {"next_report": "YYYY-MM-DD"}
```
Confidence rubric — be strict:
- **confirmed** — the fact is recorded in a file / filing that already happened (a fill in the book, a report filed).
- **estimate** — a projection (calendar rule, headline saying "set to report", cadence). Say how it was made.
- **unknown** — no source settles it. "Unknown, treated as none" is a correct answer; a guess presented as a fact is not.
If a new kind keeps coming back, add a resolver to `brain/answers.py` (CATALOG entry + resolve branch) instead of
answering it by hand every day — that is Brain-scope work (ROUTINE.md step 3).

## 3 · 📗 FULL decisions are answers too
Each FULL take / skip is a prediction ("this candidate beats / does not beat its peers"). `decision_audit()` scores
them at 5 and 20 trading days (takes vs skips, and the experiment cells: FULL took what STRICT did not / skipped what
STRICT took). To make the audit able to learn which reasons work, write `flags` from this fixed vocabulary
(several allowed), and keep the free-text reason for the detail:

| flag | meaning |
|---|---|
| `rs_broken` / `rs_intact` | RS vs SPY (and sector) state |
| `low_evidence` / `high_evidence` | ⚖️ ev_n ≤ 2 / ≥ 5 |
| `earnings_soon` / `post_report` | next report ≤ 10 sessions / last report ≤ 5 sessions ago |
| `news_negative` / `news_positive` / `news_none` | what the headlines themselves say (not the keyword tags) |
| `insider_buy` | open-market Form-4 buy in the dossier |
| `sector_weak` / `sector_strong` | sector RS state |
| `lead_in_lag` | 🥇 leader in a lagging sector |
| `extended` | far above its trend / late in the move |
| `slot_limit` | skipped only for lack of a slot |
| `strict_disagree` | a deliberate disagreement with STRICT (say why in the reason) |

Read 🎯 Answers → FULL decisions before deciding: a flag whose skips keep out-performing its takes is a reason that
does not work — stop using it as a skip reason. Treat < 20 decision-days as anecdote.

## 4 · What never changes
Answers never change exit / sizing policy, never promote or retire an edge, never touch research_out/. They inform
(report-only) unless a validated gate already uses that fact.
