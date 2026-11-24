# 🎭 Storyteller — playbook (2026-11-01)

The user: "the contrarian brain should reason in stories — who attacked, who absorbed, who is trapped — not only numbers".
Every story must be able to be WRONG: it ends in one prediction from the fixed vocabulary (brain/stories.py), which the bars
settle automatically. Report-only — stories never change a trade.

## Every trading-day run (ROUTINE 2⅔, after the FULL decisions)
1. `cd backend && .venv/bin/python -m brain.stories pack` → reports/brain_daily/stories_pack.json (≤ 20 candidates with the
   last 10 bars, setup, gate trace, headlines, `story_bar` = the last known bar).
2. For each candidate write two stories IN GEORGIAN, 2-3 sentences each, in the language of the tape: who attacked, who sold
   into it, who absorbed whom, who is trapped now and where their stop is. Read the bars themselves (open vs close, where the
   close sits in the range, volume vs the days before, gaps), not the setup's name.
   - **ours** — why the setup's own logic works here.
   - **contra** — the opposite reading of the SAME bars ("the gap was where big holders sold to late buyers", "the bounce was
     the trap") — the strongest honest case against, not a straw man.
3. Each story ends in ONE prediction (bars 1-10, counted after story_bar; levels relative to story_bar):
   `close_below` {level, bars} · `close_above` {level, bars} · `low_holds` {level, bars} · `return_over` {bars, pct} ·
   `return_under` {bars, pct}; level = "signal_low" | "signal_high" | "signal_open" | "signal_close" | a price.
   Shape (the key is `kind`, not `type` — brain/stories.py validates it): `{"kind": "low_holds", "level": "signal_low", "bars": 5}`,
   `{"kind": "return_over", "bars": 5, "pct": 3}`. A wrong key is rejected by `record` (`errors`), not silently fixed.
   The two predictions should be able to disagree (e.g. ours `low_holds` signal_low 5 vs contra `close_below` signal_low 5).
4. `lean` ("ours" | "contra"), `confidence` 0.5-0.9, `why` (one sentence: the fact that tipped it).
5. Write reports/brain_daily/stories_today.json as a JSON array of
   `{ticker, setup, signal_date, story_bar, ours: {story, prediction}, contra: {story, prediction}, lean, confidence, why, by: "routine"}`
   then `.venv/bin/python -m brain.stories record`.
Scoring is automatic (`brain.stories score`, run by daily_report). The panel shows the stories and, later, ✓ / ✗.
Read stories_quality.json now and then: where the CONTRA story keeps winning (by setup / context) is a hypothesis for a sealed study.
