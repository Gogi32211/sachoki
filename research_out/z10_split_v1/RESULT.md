# Z10_SPLIT_V1 — DESCRIPTIVE (2026-12-01): 4H ▲ is the only consistent separator; effects small, mainly in the full universe

489,555 Z10 bars 2004-26. h20 market-excess (entry open t+1), eras 2004-12 / 2013-21 / 2022-26, full eligible universe:

| group | 2004-12 | 2013-21 | 2022-26 | yrs > 0 |
|---|---|---|---|---|
| all Z10 | +0.00 | +0.11 | +0.13 | — |
| **Z10 + 4H ▲ + BUY + CCI ≤ −100** | +0.21 | +0.37 | +0.99 | 16/23 |
| Z10 + 4H ▲ + CCI ≤ −100 (no BUY) | +0.13 | +0.42 | +0.44 | 16/23 |
| Z10 + 4H ▲ + RSI < 40 / 40-60 | +0.10 / +0.08 | +0.37 / +0.43 | +0.63 / +0.76 | 17 / 16 |
| Z10 without 4H ▲ (all) | −0.03 | +0.02 | −0.06 | 10/23 |
| **Z10 + RSI < 40, no 4H ▲** | −0.30 | −0.06 | −0.60 | 9/23 |
| Z10 + CCI ≤ −100, no 4H, no BUY | −0.11 | −0.17 | −0.04 | 8/23 |

Single factors: RSI and CCI bins alone ≈ market (±0.3, inconsistent); 🟢 REV+echo +0.03/+0.37/+0.46 (15/23); 1H △ adds nothing.
Liquid-500: weaker / inconsistent (4H▲·BUY·CCI≤−100 +0.09/+0.71/+0.95, 13/23; no4H·RSI<40 −0.19/+0.18/+0.69).
Win % moves only 52 → 55-57 %. Descriptive, not sealed; groups chosen after seeing the single-factor table.

## 1H △ in detail (run_1h.py, RESULT_1H.json) — user 2026-12-02

4H ▲ and 1H △ never fire on the same Z10 (n < 30) → three states. Full universe, h20 vs mkt:

| state | 2004-12 | 2013-21 | 2022-26 | yrs > 0 |
|---|---|---|---|---|
| 4H ▲ | +0.09 | +0.39 | +0.68 | 16/23 |
| 1H △ only | −0.02 | +0.13 | +0.58 | 14/23 |
| neither | −0.03 | −0.05 | −0.41 | 7/23 |

Inside 1H △: RSI 40-60 +0.04/+0.22/+0.47 (15/23) steadiest; CCI ≤ −100 +0.96 and BUY +1.24 only in 2022-26 (2004-12 −0.10 / −0.24);
△ streak 1-4 days no pattern; △ yesterday only ≈ nothing. Liquid-500: no separation (neither +0.61 in 2022-26 ≈ all Z10 +0.64).
→ 1H △ ≈ half of the 4H effect, mostly 2013-26; the weak group is a Z10 with NO reversal on either TF (−0.41 in 2022-26, 7/23 yrs).

## Turn-echo ①②③ (run_te.py, RESULT_TURNECHO.json) — the cyan circled digit in the BUY row = v4 turn_echo_n (0-3 intraday TFs
4H / 1H / 15m with a strict REV-turn on D or D-1). Full universe, h20 vs mkt:

| Z10 + turn-echo | 2004-12 | 2013-21 | 2022-26 | yrs > 0 |
|---|---|---|---|---|
| 0 | −0.05 | −0.03 | −0.44 | 8/23 |
| ① | −0.12 | −0.01 | +0.05 | 9/23 |
| ② | +0.08 | +0.19 | +0.58 | 15/23 |
| ③ | +0.10 | +0.41 | +0.83 | 15/23 |
| ② + RSI 40-60 / ③ + RSI 40-60 | +0.11 / +0.12 | +0.26 / +0.47 | +0.54 / +0.90 | 16 / 17 |

Monotone, but it re-states the 4H/1H split: ③ ≈ 4H ▲ (20k of 20k), ② ≈ 1H △ (20k of 25k), 0 ≈ "no reversal". Liquid-500: ① worst
(−0.18/−0.26/−0.01, 6/23), 0 ≈ market. RGTI 2025-09-04 / 09-08 = ② (with 1H △, RSI 48) → the mildly positive group.
