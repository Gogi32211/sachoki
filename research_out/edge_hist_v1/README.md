# EDGE_HIST_V1 (seal 17fafe40b292e1d1, amendment A1) — the Edge book on 2004-2021

20-year studio DB (exact production signal path), edge_replay unchanged in 4 time chunks (all tickers, breadth intact),
RS from the grouped-daily ETFs, CAUSAL OB days, intraday loaders empty → 76 of 103 setups testable (31 need 1H/15m).
Outcome Book.adj (hbook = common.py rules) 2004-01-02..2021-09-30; A1 = bad-print exclusion (see AMENDMENT_A1.md;
pre-A1 output kept — only 🎬StopVol-Confirm moved: +19.9 → +0.32).

## A — season veto: VETO_NOT_SUPPORTED
Unique Edge fire-days (2.25 M): raw Book.ret Dec-Mar **+1.38** vs Apr-Jun+Sep-Nov **+1.08**; Dec-Mar below the good months
in only **8 of 18** years; Book.adj +0.09 vs +0.06. The Brain's `gate_season_decmar` (hard veto from Dec 1) rests on the
2021-26 seasons only; 18 earlier years of the same setups do not support it.

## B — per setup: 0 HOLDS · 18 WEAK · 56 FAILS · 2 THIN
Nothing reaches +1.0 pp with the corrected bound. Best (WEAK = mean > 0 and 95 % bound > 0, or close):
🧊Coil-Floor +0.63 [lb95 > 0] 14/18 · RTB-Base🏆RS +0.62 15/18 · 🎯T3-RS-Dip +0.65 13/18 · Atomic-R +0.65 14/18 ·
⚡G3-Abs🏆RS +0.61 15/18 · Washout🏆RS +0.60 · 🥇G3·LEAD-in-LAG +0.81 · Atomic🏆RS💎 +0.39 · Zone-Retest-DiT +0.26.
Base reversal setups ≈ 0: Washout +0.11 · Atomic +0.10 · G3-gap +0.14 · D+L1 −0.07 · Spring +0.14 · L43-TRIPLE +0.13 ·
Zone-Retest +0.06 · RTB-Base −0.21 · G3→G3 −0.61 (4/18) · Z11-T11 −0.64 · Z-Absorb-Turn −1.39.
Pattern: the 🏆RS-gated variants are the durable part of the book; the raw patterns are 2021-26 effects.

## Survivorship (descriptive)
Production DB = today's index members (survivors). In the hist frame, fires on series alive at 2021-12 vs delisted:
pooled +0.15 vs −0.12; Washout +0.39 vs −0.41; RTB-Base🏆RS +0.82 vs +0.13. Survivorship flatters dip-buying by
~0.3-0.8 pp, but survivors-only are still far below the 2021-26 levels (+1..+4) → it explains part, not all.

Nothing in the Brain or the board was changed by this run.
