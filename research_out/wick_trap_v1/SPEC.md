# WICK_TRAP_V1 — failed WP↓ (bear trap) → WC↑, with and without CTX WRC (sealed 2026-11-04)

User 2026-11-04 screenshot: 🕯 W2 `↑↓=` → WP↓ + CTX WRC → (1 bar) → WC↑. In wick_engine WC↑ fires after ANY pattern
(`wick_engine.py:75`); after a WP↓ it means the bearish wick pattern failed and price closed above the pair's high = a bear trap.
WICK_WP_WC_V1 tested WC↑ pooled (−0.14, = breakout chase) but never split by the pattern it breaks. WRC never tested.

| arm | event | side | compared with |
|---|---|---|---|
| H1_TRAP | WC↑ after a WP↓ | + | PC1 same-date WC↑ after a WP↑; PC2 same-date plain breakouts (bo_up) |
| H2_TRAP_WRC | H1 & CTX WRC on t-3..t | + | the same controls restricted to WRC bars |

k = 2, α = 0.05/2, 20-bar cooldown. WRC from the app's GOG engine output (context_tokens): hist DB ≤ 2021, prod DB ≥ 2022
(read-only); agreement on 2018-21 checked before the run. Plan change before sealing: H2 was planned on 2021-26 only, the
hist DB turned out to carry context_tokens 2003-21, so H2 runs on 20 years like H1.

**First test (STOP):** MINE PC1 < +0.25 or MINE PC2 < +0.25.
**Bar:** verdict_v2 on MINE 2004-12 + VERIFY 2013-21 A2 + both PCs ≥ +0.25 pooled and > 0 in MINE and VERIFY (else CONTROL_ONLY).
**By year (required):** yearly day-mean A2 with CI, eras, SPY regime, persistence. Descriptive: bull-trap mirror (veto), the screenshot
chain, WRC alone, bands, HOLDOUT 2022-26.
