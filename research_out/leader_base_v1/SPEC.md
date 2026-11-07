# LEADER_BASE_V1 — sealed 2026-11-07

**Idea.** On AMD 04-02 and in HB15, what paid was the context, not the trigger: a strong stock, at a high base, not overheated, with RS above its sector.

**State.** All five must hold:
- 🏆 RS intact (vs the sector ETF);
- close above EMA200;
- close ≥ 85 % of the 20-day high;
- RSI between 40 and 60;
- the 60-day return is not in the top 20 %.

**Event.** The first day of the state, with a 20-bar cooldown.

**Hypotheses (k = 3, α = 0.05/3).**

| | measure | bar |
|---|---|---|
| H1 | A on events | ≥ +0.5 |
| H2 | A minus the same-date mean of RS-intact rows that are not in the state (the add over RS) | ≥ +0.3 |
| H3 | a leader in a lagging sector (sector ETF 20-day return < SPY − 1 %) minus one in a non-lagging sector (CA difference) | ≥ +0.3 |

**First test.** If H1 MINE is below +0.25, both H1 and H2 STOP. H3 STOPs if its MINE difference is below +0.15.

**Bar.**
- verdict_v2 for H1 and H2.
- For H3, the block-bootstrap bound of the difference must be > 0, MINE and VERIFY must both be > 0, and at least 12/18 years must agree.

**Descriptive.** Dynamics, components and leave-one-out, by year, SPY regime, price band, the three regimes, and 2022-26.
