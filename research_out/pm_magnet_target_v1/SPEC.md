# PM_MAGNET_TARGET_V1 — sealed 2026-12-13 (k = 2)

**Question.** Does the overnight / premarket range, which pulls price toward it beyond geometry (+4.9 pp, DAY_STATS_MAP_V1), work as a target? User-approved plan: "ki, daiwye".

**A — day trade from the open, toward the nearer overnight extreme.**
- Target = the nearer extreme; stop = the farther one; otherwise exit at the close.
- Both distances must be ≥ 0.05 ATR.
- A same-minute double touch counts as a loss.
- Cost: 0.05 % per side; 0.15 % is also reported.
- Expectancy in R, unweighted.
- Geometry yardstick: the gambler's-ruin chance that the nearer level is hit first, far / (near + far).

**B — our Edge trades.**
- On the entry day, sell half at the overnight high if it is touched (and lies above the open); the rest uses the Book exit.
- Compared with the full Book exit; families get equal total weight.

**First test (MINE 2004-12).** A < +0.03 R → STOP; B < +0.10 pp → STOP.

**Bar (pooled MINE + VERIFY).**
- A: ≥ +0.05 R, block bound > 0.
- B: ≥ +0.19 pp, block bound > 0.

**Expectation stated before the run.** A ≈ 0, because a two-sided magnet gives no direction. B negative, because selling early cuts the slow-trend winners.

**Data contract.**
- Inputs come from the DAY_STATS_MAP_V1 extraction and the ENTRY_CLOCK_V1 signals, both already checked: 0 duplicates, guards applied.
- features.py reads no outcomes.
- Sizes: A has 344,463 days, of which ~80 k in 2004-12 (premarket coverage is thin before 2013). B has 125,679 signals.
