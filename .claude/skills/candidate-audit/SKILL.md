---
name: candidate-audit
description: Try to KILL one discovery candidate before it goes anywhere (agent A5, the skeptic) — top-20 tickers removed, +50 bp cost, factor-free A_idio, 1/99 trim, price bands, plus a lookahead / magnitude review of what the atoms are. Use for every N4.5 survivor, for any combination the user wants promoted, or when a result looks too good ("audit", "shemowmebe", "проверь кандидата", "is this real").
---

# candidate-audit (A5)

1. Run the mechanical kill checks (out-of-sample validate windows of the candidate only):
   ```bash
   cd backend && .venv/bin/python -m analytics.cli audit <batch> "<candidate id>"
   ```
   One failed check = KILL. The output names it.
2. **Read what each atom IS** in the code: formula, causal or not, hist vs prod, nightly recompute. Delegate to an Explore
   agent if needed.
   - Pivots stamped on the pivot bar, centred windows, and labels assigned after the fact are LOOKAHEAD, so the candidate is KILLED.
   - Hist ≠ prod definitions mean the HOLDOUT read must use the prod version and say so.
3. **Magnitude audit.** An effect > ~3 pp, or median opposite to mean, or < 150 tickers = tail or lottery: check the distribution.
4. Report in Georgian: PASS / KILL with the deciding check. A PASS goes to **sealed-study** (A6) for one HOLDOUT read.
   Never into the Brain directly.

Rules: `quant-study` (matched base, controls) and `backtest-expert` apply. Never relax a check to let a candidate through.
