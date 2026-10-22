# EXIT_HIGHVOL_V1 — a better exit for high-ATR book entries?

Sealed 2026-10-22, seal `94861b59dd19b647`, k = 3. Code, spec and `out.txt` are in `research_out/exit_highvol_v1/`.

**Population.** Book edge fires (E_any, 5-bar cooldown, $8+) where ATR ≥ 6 %: 26,531 trades, MINE 12,530 / VERIFY 14,001.

**Contrast.** Each variant is compared with BOOK on the same entry (paired Δ, day-clustered). All exits share one bar-by-bar path-sim, so the BOOK level here can differ slightly from edge_replay's. The paired Δ is the object.

## Verdict: 0 / 3

| variant | MINE Δ | VERIFY Δ | VERIFY CI | verdict |
|---|---:|---:|---|---|
| A — trail cap 35 % (not 60 %) | **+0.43** (sig) | +0.19 | [−0.12, +0.49] | NULL |
| B — sell half at +10 × ATR % | +0.17 | −0.23 | [−0.51, +0.03] | NULL |
| C — sell half at +50 % | +0.64 | **−0.56** | **[−0.96, −0.18]** | NULL (VERIFY significantly NEGATIVE) |

## What it says

- **Taking profit early hurts in the bull regime.** In VERIFY 2024-26, 25 % of high-ATR trades reach +50 %. Selling half there cuts the tail, and the tail pays for everything. The p95 trade falls from +74.6 % to +63.0 %, and the mean drops 0.56 pp. In MINE 2021-23 the same rule helped (+0.64): only 15 % of trades reached +50 %, and cashing in protected them. Partial take-profit is a regime bet, not a rule.
- **A narrower trail cap (35 %) is a small, consistent help.** It is significant in MINE and positive in VERIFY, but not significant there, and it is slightly better in every worst year. Most of the gain sits in ATR 12 %+ names (VERIFY +1.15, descriptive). It is not enough to change the law.
- **The real problem with high-ATR entries is the ENTRY stop, not the exit.** The median trade is −15.15 % in both windows; only 22-32 % of trades win. A −15 % stop is only 1.5-2.5 ATR on these names, so most trades are stopped out at once. That is a separate question and was not tested here.
- **Sanity check.** On ATR < 6 % names the three variants change nothing (|Δ| ≤ 0.06).

## Expectation check

- **A ≈ 0 or slightly positive:** ✔
- **B/C as the most promising:** ✘. C is significantly harmful in VERIFY, and B is slightly negative.

## Consequence

- **No change.** The ATR exit law stays.
- **Peak-taking is refuted.** Selling into strength on volatile names costs money in the regime where those names pay. This is the same lesson as the 🔄+ exit (TURN_USE_V1, −2.2 pp).
- **Open question, not tested.** An ATR-scaled ENTRY stop for ATR ≥ 6 % names.
