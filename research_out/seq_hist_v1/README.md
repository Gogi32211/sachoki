# SEQ_HIST_V1 — TZL sequences on 20 years (seal 377c30b46f1fc1e8)

MINE 2004-2012 → VERIFY 2013-2021-09 → HOLDOUT 2021-10..2026-07 (production, survivorship-biased). Book.adj target (hbook, A1).

**Part 1 standalone** — 12,164 eligible keys (n_MINE ≥ 700, ≥ 200 days), set = 122.
- Deciding test PASSES both sides for the first time: top-1 % VERIFY **+0.130** vs placebo p95 +0.074 (p50 +0.015); bottom-1 % **−0.091** vs p5 −0.044.
- Rank IC MINE-t vs VERIFY mean **+0.064** pooled, positive in all 11 families (+0.03 … +0.13; best TZ2 0.13, TZL2 0.12, TZ2_VOL 0.11).
- Per key: **0 / 244 candidates** — no key reaches a corrected bound > 0 (22 buy / 28 veto keys had |mean_V| ≥ 0.5 but none survived the bound).
- HOLDOUT reverses: top set −0.047, bottom set +0.124 (all-bar mean +0.015).

**Part 2 inside Edge fires** — 24,717 cells, set 247. Buy side MINING_NULL (top +0.056 < p95 +0.107); veto side passes the deciding test (−0.189 < p5 −0.075) but **0 / 247 cells** confirm. Rank IC +0.017.

**Reading.** With 20 years the sequence score carries a real but tiny ordering (~+0.1 pp per trade between the top set and a random set); it is far below the +0.5 needed to matter after costs, no single sequence is usable, and the 2021-26 holdout runs the other way. The bar-code sequence line stays closed; the 20-year data only confirms the ordering exists at a size that cannot be traded.
