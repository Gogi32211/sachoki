# PULLBACK_ENTRY_V1 — result

**Sealed rule (seal c543bcf8e5227546): B3 / BATR / Bp3 / Bp5 / BpATR SUPPORTED (IN-SAMPLE), B5 / B7 / Bp7 WEAK, A1 / A2 NULL.
POST-HOC AUDIT: ARTEFACT → 0/10.** The edge over the placebo comes from the entry mechanics, not from the LL structure:
the B variants fill intraday with a limit order, while the placebo buys at the next open. Put on the same entry (next open after
the 50 % touch), every variant is Δ −0.02…+0.04 R. The 2004-12 B3 / B5 / B7 means came from one bad print.

| variant | MINE R / placebo / Δ | VERIFY R / placebo / Δ | HOLDOUT Δ | years | sealed | next-open Δ (audit) |
|---|---|---|---|---|---|---|
| A1 HL1 confirmed | −0.06 / −0.11 / +0.05 | −0.10 / −0.12 / +0.02 (bound −0.01) | +0.03 | 15/18 | NULL | — |
| A2 first up-close | −0.07 / −0.11 / +0.04 | −0.08 / −0.11 / +0.03 | +0.04 | 16/18 | NULL | — |
| B3 | +2.90 / −0.19 / +3.10 (bad print) | −0.01 / −0.14 / +0.12 | +0.11 | 18/18 | SUPPORTED (IS) | −0.02 / −0.00 / +0.01 |
| B5 | +1.80 / −0.11 / +1.91 (bad print) | +0.03 / −0.06 / +0.09 | +0.07 | 18/18 | WEAK | −0.01 / −0.01 / +0.00 |
| B7 | +1.31 / −0.07 / +1.38 (bad print) | +0.05 / −0.02 / +0.06 | +0.05 | 18/18 | WEAK | −0.00 / −0.01 / −0.01 |
| BATR | −0.03 / −0.20 / +0.17 | −0.03 / −0.17 / +0.13 | +0.11 | 18/18 | SUPPORTED (IS) | −0.02 / −0.01 / +0.01 |
| Bp3 | +0.02 / −0.17 / +0.18 | +0.01 / −0.14 / +0.15 | +0.13 | 18/18 | SUPPORTED (IS) | −0.01 / +0.00 / +0.04 |
| Bp5 | +0.04 / −0.08 / +0.12 | +0.06 / −0.06 / +0.11 | +0.09 | 18/18 | SUPPORTED (IS) | −0.01 / +0.01 / +0.02 |
| Bp7 | +0.04 / −0.05 / +0.09 | +0.07 / −0.01 / +0.08 | +0.06 | 18/18 | WEAK | −0.01 / +0.00 / +0.01 |
| BpATR | +0.02 / −0.17 / +0.19 | −0.00 / −0.17 / +0.17 | +0.14 | 18/18 | SUPPORTED (IS) | −0.01 / +0.01 / +0.03 |

R per trade after 0.15 % per side; placebo = 5 same-day draws, same price band × ATR quintile, same stop / target distances,
entry at the next open. Next-open column = MINE / VERIFY / HOLDOUT.

## Audit (post-hoc, audit.py / audit.out)

1. **Bad print.** ASEI 2007-08-09: a $0.01 low filled the 50 % limit at $0.01 → +690,000 %. The top 20 trades carry 101 % of
   the B3 MINE sum; median trade −3.3 % / −1.05 R. Dropping targets ≥ 3× the fill: B3 MINE Δ +0.16, R −0.03.
2. **Touch-only fills.** 11 % of B fills had the bar's low within 0.05 ATR of the fill price — the order bought the exact low of
   the day. Those trades: Δ +0.60 / +0.59 / +0.56 R. Fills where the price traded through the level: R −0.10 / −0.10 / −0.13,
   Δ +0.11 / +0.08 / +0.06. A resting limit that is only touched often does not fill in reality.
3. **Entry mechanics.** With the same entry as the placebo (next open after the touch) the advantage disappears in every
   variant, B+ included (Δ −0.01…+0.04). The 50 % level after a ≥ 4-ATR first rally carries no information beyond the
   intraday reversal of the fill bar (53.5 % of fill bars close above the fill).
4. **Absolute.** No variant makes money with a realistic fill: R per trade −0.10…+0.05, % per trade −0.3…+0.3.

## Notes

- The B+ filter (≥ 6-bar rally, volume event at the LL, slow touch) lifts setup and placebo alike (B5 → Bp5 VERIFY R
  +0.03 → +0.06), and at the next open adds nothing.
- A (pullback stays above 50 %) beats the placebo by +0.02…+0.05 R in 15-16/18 years — consistent but too small to trade
  after costs (R −0.06…−0.10 per trade).
- Design flaw owned: the placebo should have used the same limit-fill mechanics (or the setup the next-open entry). The sealed
  verdict is kept as computed; the audit decides how it is read.
