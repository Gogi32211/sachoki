# MDRY_RALLY_V1 — 0/3 SUPPORTED (H1 NULL · H2 NULL first-test STOP · H3 WEAK) · seal 0d24fe03ecd5462c

| test | MINE 04-12 | VERIFY 13-21 | pooled 04-21 | bound (α 0.0167) | years − | HOLDOUT 22-26 | verdict |
|---|---|---|---|---|---|---|---|
| H1 DRY rally (rv5 ≤ 0.6) M | −0.259 | −0.068 | −0.161 | block +0.162 | 9/18 | −0.035 | NULL |
| H2 DRY − WET (month × ATR q) | +0.014 | +0.301 | +0.162 | block +0.492 | 8/18 | −0.352 | NULL (first-test STOP) |
| H3 DRY: top − bottom 1m dry% tercile (year × band) | −0.387 | −0.875 | −0.628 | block +0.029 / day −0.145 | 10/18 | −1.123 | WEAK |

n: DRY 25,280 events / 3,690 days / 6,446 tickers (2004-21); WET 75,976; 1m coverage 93 / 85 / 81 % (MINE / VERIFY / HOLDOUT).

Notes
- H1: the dry rally under-performed only in 2004-07 (−0.56); flat after. The whole rally family is below the market (all rally episodes −0.39), so "dry" adds nothing over "rally" (H2 opposite sign in VERIFY: WET −0.44 is worse than DRY −0.16).
- H3: 1m dryness ranks monotonically inside dry rallies in every window (T0 / T1 / T2 M: MINE +0.03 / −0.04 / −0.42 · VERIFY +0.21 / +0.09 / −0.72 · HOLDOUT +0.73 / +0.21 / −0.47) but the yearly sign is 10/18 and the block bound misses → WEAK. Not checked: whether the top dry% tercile is simply thinner names (zero-volume minutes count as dry) — a liquidity confound is possible.
- Descriptive (post-hoc): rv5 ladder on first rally bars is monotone — ≤0.5 −1.03 (HOLDOUT −1.48, n 2,992) · 0.5-0.6 −0.81 · 0.6-0.8 −0.48 · 0.8-1.0 −0.25 · >1.0 −0.34. A rally that STARTS on dry volume is the bad one; can only become a new sealed / forward test.
- Price bands: rallies at ≥ $89 are −1.7 (DRY) / −2.6 (WET) — the band, not the volume.
- AMD 2025-11-03: DRY, rv5 0.53, 1m dry% 59 (T2-ish), Book60 −15.2 %, M −20.3 — the origin case behaved as told, the rule does not generalise.
