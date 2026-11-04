# WICK_SEQ3_V1 — WP↑ → WP↓ → WP↑ three-bar sequence (sealed 2026-11-04)

User 2026-11-04 (WICK row screenshot WP↑ · WP↓ · WP↑ on three bars): "es sambariani tanimidevroba minda gavtestot".

Each WP chip covers two bars (bar 1 dominant wick, bar 2 the opposite one), so WP↑ → WP↓ → WP↑ on consecutive bars is four bars of
alternating dominant wicks: upper, lower, upper, lower. Single WP↑ / WP↓ were ≈ 0 (WICK_WP_WC_V1); the question is the sequence.

| arm | event | side | compared with |
|---|---|---|---|
| H1_UDU | WP↑ → WP↓ → WP↑ (event = last bar) | + booster | same-date single WP↑ bars that are not the sequence |
| H2_DUD | WP↓ → WP↑ → WP↓ | − veto | same-date single WP↓ bars |

k = 2, α = 0.05/2. 20-bar cooldown. Features recompute the WICK row on every bar (the WICK_WP_WC_V1 table dropped empty bars,
so its row order is not bar order).

**First test (STOP):** side × MINE PC < +0.25.
**Bar:** verdict_v2 on MINE 2004-12 + VERIFY 2013-21 A2, plus side × pooled PC ≥ +0.25 with MINE and VERIFY PC on the side
(else SINGLE_ONLY). HOLDOUT 2022-26 descriptive. Descriptive: contexts (rev / flat / retest), up5 count, ↑↓↑ + WC↑, bands.
