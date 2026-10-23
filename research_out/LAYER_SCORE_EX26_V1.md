# LAYER_SCORE_EX26_V1 — 🧩LS trained without 2026

Sealed 2026-10-23, seal `b6f2503823e48c24`, k = 1. Code and output are in `research_out/layer_score_ex26_v1/`.

**Setup.**
- **Model:** same 83 features and parameters as production. Trained only on bars whose 60-bar horizon closes by 2025-12-31 (990k rows, 50 % sample).
- **Test:** 2026-01-01 .. 07-20, 136 dates, 340k bars. Out-of-sample for both the full model and its baseline.

## Verdict: NULL

| | spread Q5−Q1 |
|---|---|
| Δ full − baseline | **+0.01 [−0.68, +0.68]** |
| full | −0.16 [−1.26, +0.92] |
| baseline | −0.17 [−1.16, +0.82] |

EX26 quintiles: −0.48 / +0.06 / +0.32 / +0.39 / **−0.65**.

## By month (spread)

| month | EX26 full | EX26 base | MINE full | MINE base | production (in-sample < 04-23) |
|---|---:|---:|---:|---:|---:|
| Jan | +3.33 | −1.10 | +2.23 | −1.70 | +7.71 |
| Feb | +2.69 | −0.73 | +0.36 | −1.45 | +6.28 |
| Mar | −1.22 | −2.56 | −3.96 | −2.14 | +10.20 |
| Apr | −0.05 | +1.08 | −1.64 | +0.65 | +4.55 |
| May | −2.18 | +1.04 | +4.58 | +4.70 | −2.69 |
| Jun | −2.84 | +0.57 | +4.02 | +5.06 | −4.12 |
| Jul | −0.68 | +0.94 | +0.46 | +1.54 | −1.79 |

**By price band**, Δ EX26 full − base: $8-21 −1.24 · $21-89 +1.19 · $89+ +0.55.

**Agreement:** EX26 ranks like the production model (median daily ρ **0.82**). Against the MINE-only model ρ is 0.51.

## What it says

- **Removing 2026 does not fix it.** The 2021-25 model ranks almost like production (ρ 0.82) and inverts the same way in May–June, after a strong Jan–Feb.
- **The cause is not "2026 in training".** What the layers learned in 2024-25 (and early 2026) reversed from spring 2026. The MINE-only model happened to be on the right side in May–June, but it was wrong in March–April. That instability is the result.
- **Over the whole 2026 window, no version adds anything over ATR/price/RSI** (Δ +0.01). The layer ranking is regime-dependent, not a stable edge.
- **No build.** The recommendation stands: hide 🧩LS until the LAYER_SCORE_FWD_V1 read (≥ 2027-04-01). That decision is the user's.
