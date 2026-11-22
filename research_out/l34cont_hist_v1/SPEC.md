# L34CONT_HIST_V1 — sealed audit 2026-11-22 (k = 2, α = 0.025 one-sided, side +)

**Rule audited.** Live core setup 🏆L34→L34 (edge_replay E_l34cont): T1 bar, prior bar any Z code, L34 on both, close $21-377.
Events = official hist fires (edge_hist_v1, 2004-21). Entry next open, Book60, M = market-excess.
- **H1** vs all eligible bars, cell = day × band × ATR-q × ret60-q.
- **H2** vs T1 + L34 bars whose prior bar is NOT an L34 Z bar ("the continuity is the edge").

**No clean window** (2021-26 discovery; close variant read today on 2004-21) → audit, read conservatively.

**First test.** hist fires vs studio-DB recompute agreement ≥ 0.90 both ways; ≥ 200 event days.

**Bar (pooled 2004-21).** SUPPORTED: ≥ +0.5, block bound > 0, MINE and VERIFY > 0, ≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days,
≥ 100 tickers. WEAK: ≥ +0.3 and day bound > 0. Descriptive: +RS, bands, zone in/out, ACC/REACC, 2022-26 live fires, raw vs M.
**Decision:** H1 NULL → ask the user to demote 🏆L34C to report-only and lower its V4 weight; nothing changes without ✅.
