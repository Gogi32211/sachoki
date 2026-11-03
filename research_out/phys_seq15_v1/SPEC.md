# PHYS_SEQ15_V1 — which 3- and 5-bar orders inside each physics row lead to +15 %? (sealed 2026-11-03, k = 20, side +)

**Data.** The production physics run over 20 years (phys_vol7_ladders_v1): 18 M bars, 2004-2021, joined to Book21 100 %.
There are 10 rows, each analysed separately:
- R, C, H, M (3 states each);
- E (E0-2 × ★, 6 states);
- K and S (5 states each);
- regime and AD★ (2 states each);
- TRUE gap (4 states).

**Sequences.** Consecutive bars of one series: 3-bar (t-2..t) and 5-bar (t-4..t). That gives 20 families.

**Target.** HIT = +15 % before −15 %, within 60 bars of the next open, with the stop checked first.
- lift = HIT minus the same date × price band × ATR-quintile cell (pp).
- A2 checks that it also pays on the Book exit.
- The universe needs ATR ≤ 10 %.

**Windows.** MINE 2004-2012, VERIFY 2013-2021-09, purged. There is no holdout, because the store ends in 2021.

**Mining.**
- Per family, the top 5 % of sequences by MINE lift (n ≥ 300 / 100).
- **First test, pooled:** the mean VERIFY lift of the selected sequences must beat p95 of 2,000 random selections of the
  same size. Otherwise MINING_NULL.

**Per-sequence bar.** All five must hold:
- VERIFY lift ≥ +3 pp;
- a day-clustered bound > 0 at α = 0.05 / number selected;
- MINE > 0;
- VERIFY A2 > 0;
- ≥ 100 tickers.

**Prior.** The single-bar physics ladders were 0/15 over 20 years, and every earlier sequence-mining study was NULL or an
artefact.
