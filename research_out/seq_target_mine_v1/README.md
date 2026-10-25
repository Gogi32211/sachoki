# SEQ_TARGET_MINE_V1 (seal d9104cd99e3866b9) — MINING_NULL on both sides

2-3 bar code sequences (8 families: TZ2, TZ3, TZ2+VOL/L/GAP/BODY/SFX, TZ+L pairs), mined on MINE (2021-10..2023) with a
defined target — Book.adj (next-open entry, 15 % stop, ATR×12 trail, 60 bars, minus the same-day/band/ATR control) —
then read once on VERIFY (2024-01..2026-07).

- 5,686 eligible sequences (n ≥ 300, ≥ 100 days in MINE); top / bottom 1 % = 57 each by day-clustered t-stat.
- **Deciding test (placebo = 1000 random sets of 57 eligible sequences):**

| set | MINE mean | VERIFY (unique bars) | placebo p5 / p50 / p95 | verdict |
|---|---|---|---|---|
| top 57 | +2.30 | **−0.02** (53,727 bars) | −0.15 / +0.04 / +0.23 | MINING_NULL |
| bottom 57 | −1.82 | **+0.05** (60,710 bars) | | MINING_NULL |

- The MINE winners kept ~0 % of their edge; the MINE losers ~0 % of theirs. Per-sequence verdicts were not computed (the spec
  forbids it after a failed deciding test).
- Rank IC (MINE t-stat vs VERIFY mean over all eligible sequences): **0.035**; by family 0.011 (TZL2) .. 0.081 (TZ2_VOL), TZ3 −0.012.
- Base rate of the ATR barrier (+3 ATR before −3 ATR within 20 bars, stop-first): 31.8 %.

Conclusion: with a defined, volatility-neutral target, the bar-code sequences carry no out-of-sample ordering — the
"good" sequences in any one window are selection noise. This agrees with Combo Lab, EDGE ∩ Robust-Seq and the
legacy seq signals. Nothing changes in the Brain. The Exact Sequence tab gets the two defined targets so that every
manual lookup is read against the control (and the warning that a single good-looking cell is expected by chance).
