# FURIE_QUIET_V1 — sealed 2026-11-07 (Protocol v2.1)

**Question.** The user's screenshot shows how the R² of the 〰 FURIE fits moved over time. The 12- and 32-bar fits collapse to /8 /0 (noise) while the 64-bar wave stays at R² ~82. Then the 12-bar R² climbs 63 → 98, which is order returning. This is the first test of R² dynamics: X4, U64 and ALIGN4 looked only at the arrows and the σ.

**Data.** `features.py` → `data/quiet.parquet`, with no outcomes. It holds the causal slope and R² for 12/32/64/128 (parity with `furie.describe`) and the 25-bar range.

**Hypotheses (k = 2, α = 0.05/2 one-sided).**

| | arm | side |
|---|---|---|
| H1 QUIET | first bar with R²12 < 15 and R²32 < 15 and R²64 ≥ 75, 20-bar cooldown | booster + |
| H2 ORDER | first bar with R²12 ≥ 80, where R²12 was < 15 within the prior 8 bars, 20-bar cooldown | veto − |

**Base.** A2. The compression control is CC = A2 minus the mean of same-date bars in the same 25-bar-range quintile; it decides H1. Its purpose is to show that QUIET is not just a quiet, narrow range.

**First test.**
- H1 STOPs if MINE A2 < +0.25 or MINE CC < 0.
- H2 STOPs if MINE A2 > −0.25.

**Bar.**
- verdict_v2 on the claimed side.
- H1 also needs pooled CC ≥ +0.25, with MINE and VERIFY CC > 0. Otherwise the verdict is COMPRESSION_ONLY.
- HOLDOUT 2022-26 is descriptive.
- AMD, CAR and NVCT are excluded.

**Dynamics (descriptive).**
- State, stale state, and the moment over stale.
- Source: collapsed from structure or not.
- Development at t+1/2/3/5: still quiet vs order returning.
- A WAKE entry at the first bar where R²12 ≥ 40.
- Run length.
- Coil-base and floor overlap.
- By year, SPY regime, price bands and the 128 arrow.
