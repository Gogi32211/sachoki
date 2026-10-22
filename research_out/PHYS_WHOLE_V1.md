# PHYS_WHOLE_V1 — the ⚛ physics layer as a whole (one OOS model)

Sealed 2026-10-23, seal `2465904926ce899a`, k = 2. Code, spec and `out.txt` are in `research_out/phys_whole_v1/`.

**Design.** Two LightGBM regressors are trained on MINE 2021-23 and tested on VERIFY 2024-26.
- **Baseline:** ATR% rank, log price, RSI.
- **Full:** baseline plus every physics value, as raw ranks per date (R, C, H, M, E, K, S) and the categorical chips.
- **Label:** the ATR-matched adjusted book-exit return.
- **Metric:** the top-minus-bottom prediction-quintile spread, computed within each day.

**Sample.** 2.47 M liquid bars; 197k of them are ▽△ 💪🏆 bottoms.

## Verdict: 0 / 2 (by the registered +1 pp rule)

| | VERIFY quintiles, full model | spread full | spread baseline | Δ (CI) | years 24 / 25 / 26 | verdict |
|---|---|---:|---:|---|---|---|
| T1 all bars | −0.90 · −0.10 · +0.05 · +0.23 · +0.70 | +1.59 | +1.17 | **+0.42 [+0.12, +0.70]** | +0.63 / +1.26 / −1.21 | NULL (< +1 pp) |
| T2 💪🏆 bottoms | +0.69 · +1.10 · +1.67 · +1.42 · +1.57 | +0.87 | −0.06 | **+0.93 [+0.27, +1.55]** | −0.01 / +1.85 / +0.89 | NULL (just under +1 pp) |

## What it says

- **Physics does carry some information.** In both tests the CI of Δ excludes 0, but the gain is small: +0.4 pp on all bars and +0.9 pp on 💪🏆 bottoms. It is also unstable by year: 2026 is negative on all bars, and 2024 is ~0 on bottoms. It is not a tool on its own.
- **No single line carries the information.** The model spreads gain over S-net (resonance) 13-18 %, E (energy) 9-11 %, H (entropy) 7-8 %, M (momentum) 5-7 %, K (Hooke) 5-7 % and C 4-6 %. The categorical chips contribute almost nothing; the raw values are what it uses.
- **The raw ladders mostly flip between windows,** which means they are regime, not law.

| raw value | MINE (q1 → q5) | VERIFY (q1 → q5) | reading |
|---|---|---|---|
| K (Hooke) | +0.28 → −0.47 (falls) | −0.63 → +0.11 (rises) | flips |
| S-net | flat, top −0.25 | −0.99 → +0.74 → −0.15 (inverted U) | inconsistent |
| C (Coulomb) | flat | −0.51 → +0.13 | VERIFY only |
| **E-raw** | top quintile −0.35 | top quintile −0.26 | **consistent: the most loaded spring is the weakest quintile in both windows** |
| **M-raw** | top quintile −0.02 | top quintile −0.37 | top momentum weakest in VERIFY, flat in MINE |

- **The Pine thresholds.** E2 = loaded spring falls in the top E quintile, the weak one, which agrees with E being energy, not direction. For the other lines no threshold placement would make them predictive, because their ladders change sign between windows.

## Expectation check

| registered expectation | result |
|---|---|
| T1 small (+0.3..+0.8), NULL | ✔ (+0.42) |
| E and R carry it | ½ — E yes; R no; S-net is the top feature |
| M/K/C/H ~flat | ✘ partly: they carry small, regime-flipping signal |
| T2 bottoms ~0 | ✘ (+0.93, borderline) |

## Consequence

- **Physics stays a description layer.** As a whole it adds about +0.4-0.9 pp over price/ATR/RSI, below the +1 pp bar and not year-stable.
- **The only consistent single fact:** the most loaded spring (top E-raw quintile) is the weakest bucket in both windows. This matches E being energy, not direction (CONT_E2STAR, V3-A).
- **A possible lead for forward data, not a claim.** On 💪🏆 bottoms a physics model added +0.93 pp (CI > 0). It could be re-registered as a forward test if wanted.
- **Chips and thresholds are unchanged.**
