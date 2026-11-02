# OPTIONS_FLOW_V1 — result (seal d75c46db60538f16, Protocol v2.1, k = 3, 2024-11..2026-10)

**0/3 — all NULL by the sealed rules.**

- **Universe.** 333 optionable stocks with earnings coverage; 111 k bars outside earnings windows. ETFs drop out (not in the frame).
- **Survivor bias.** The option universe itself runs **A2 +3.1** above the market-wide matched set. It was picked by 2026 liquidity, so it is a survivor set. Every test is therefore event vs the same universe, not vs the market.

| | MINE IC (claimed side) | Δ arm − base | MINE | VERIFY | block bound | months | verdict |
|---|---|---|---|---|---|---|---|
| H1 PCR_z ≥ 2 (fear) booster | −0.007 → **STOP** | +1.61 | +0.68 | +2.34 | +0.08 | 15/19 | NULL (first test) |
| H2 call surge ≥ 3× | +0.013 | +0.91 | **−0.58** | +2.29 | −0.47 | 11/21 | NULL |
| H3 steep skew top decile veto | +0.044 | **+0.29 (wrong side)** | −0.11 | +0.66 | — | 11/20 | NULL |

## Notes

- **H1** clears every bar except the sealed first test: the continuous PCR_z has no ranking; only the spike tail moves.
  - The tail is fat and concentrated: the median arm is −2.1 (mean ≫ median).
  - By price band: $8-21 +9.2 (n 326), $21-89 +1.8 (n 1,413), ≥ $89 +0.15 (n 2,484).
  - Post-hoc only: a forward candidate at best.
- **H2** is not just stock volume (21 % overlap).
  - Inside stock-volume days: +1.9. Outside: +0.8.
  - The sign flips between windows.
- **H3**: the continuous IC follows the literature (steeper skew → lower A2), but the edge sits in the FLATTEST decile (+3.85 vs universe), and the steepest decile is not worse (+0.26).
- **Descriptive, era effect.** IV_ATM decile ladder runs −2.2 … +6.6 (D9). High-IV names won in 2024-26, the speculative era. Not tradable as is, and not tested.
