# TURN_USE_V1 — can 🔄+ improve trades? · 2026-10-12 · spec `0fcb27872de19465`

**Design.**
- 🔄+ uses MINE-only fits (2021-08..2023-12).
- Population: 1,118,194 edge-book fires (73 families) whose fire day has 15m data.
- Testing: k=5, Bonferroni (99 % day-clustered CI); VERIFY sig_date 2024-01..2026-07-16, read once.
- The book60 re-simulation equals `book_returns_vec` on 1,080,559 / 1,080,559 trades with the rule off.

## A — 🔄+ as a gate on edge fires

Top vs bottom tercile, xbook, stratified by family.

| H | tercile edges | VERIFY pp | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | verdict |
|---|---|---:|---|---|---:|---|
| H1 LOW (new 10-day low) | 0.27 / 0.50 | −0.02 | −1.69..1.08 | 0.1 / −1.7 / 0.5 / 0.7 / −2.7 | 0.02 | FAIL |
| H2 NONE | 0.08 / 0.14 | +0.39 | −0.08..0.84 | 0.0 / 0.4 / 0.7 / 0.0 / 0.6 | 0.59 | FAIL (CI touches 0) |
| H3 HIGH (new 10-day high) | 0.18 / 0.35 | +0.03 | −0.83..0.88 | −0.4 / 0.1 / 0.3 / −0.6 / 0.7 | −0.68 | FAIL |

## B — 🔄+ as an exit

Flag: a new 10-day high with 🔄+ ≥ 50 % during the hold. Outcome: the paired difference against book60.

| H | trades changed | VERIFY pp / trade | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | book60 → rule |
|---|---:|---:|---|---|---:|---|
| H4 exit at next open | 89.7 % | **−2.20** | −2.96..−1.32 | +0.2 / −2.7 / −1.0 / −2.4 / −3.6 | −2.39 | 4.54 % → 2.34 % |
| H5 halve the trail | 32.2 % | **−0.47** | −0.72..−0.23 | −0.4 / −0.6 / −0.6 / −0.3 / −0.7 | −0.44 | 4.54 % → 4.07 % |

**Verdict.**
- **A is NULL.** 🔄+ does not pick better or worse fires.
- **B is significant, but HARMFUL.** Both exit rules cost money in every VERIFY year: −2.2 pp and −0.5 pp per trade. A high turn chance on a new high is just a pullback inside a winner, and acting on it cuts the winners the 12×ATR trail is there to keep.
- **Nothing built.** It confirms the ATR×12 exit law: do not tighten on turn signals.
- 🔄 / 🔄+ stay descriptive: a turn chance, never a trade input.
