# SPIKE_ZONE2_V1 — 0/3 NULL (all three arms STOPPED by the first test) · seal 8dd1d71d13164ec7 · 2026-11-21

Market-excess M (Book60, entry next open), pp. First test: MINE M < +0.10 → STOP.

| Test | MINE 2004-12 | VERIFY 2013-21 | pooled | block bound | years + | HOLDOUT 22-26 (descr.) | verdict |
|---|---|---|---|---|---|---|---|
| H1 ZONE2 (2nd spike at an earlier spike's price) | −0.11 | −0.01 | −0.05 | −0.20 | 6/18 | +0.22 | NULL (STOP) |
| H2 FLOOR (down day into the band, MCK type) | −0.08 | +0.09 | +0.01 | −0.17 | 9/18 | +0.38 | NULL (STOP) |
| H3 ZONE2 − OTHER (month × band) | −0.27 | −0.16 | −0.21 | −0.43 | 5/18 | +0.15 | NULL (STOP) |

**Sample, 2004-21:**
- ZONE2: n 185,882, 4,438 days, 7,927 tickers.
- FLOOR: n 90,633.
- OTHER: n 114,006.

**Descriptive:**
- **Distribution.** Medians are negative everywhere (M median −1.8 to −2.1), and the up share is 47 %. Raw Book60 is +0.6 to +0.7 against the market's ~+0.7.
- **The same level is slightly WORSE than a different level.** OTHER (a repeat spike at a new price) is +0.08; ZONE2 is −0.05.
- **Stronger spikes are worse.** At ×3, ZONE2 is −0.33 and FLOOR −0.51. Zones with 3+ episodes (−0.09) are worse than 2-episode zones (−0.01).
- **Price bands.** <$21 is +0.4 to +0.6, which matches the general small-cap base. **≥$89 (the MCK class) is −1.1 to −1.6.**
- **Close position.** A close below the band is −0.23, inside −0.02, above −0.10.
- **Horizon.** h20 is +0.10 for both ZONE2 and FLOOR; h5 and h10 are ≈ 0.
- **ANYBAR variant.** It gives the same picture: ZONE2 −0.09, FLOOR −0.02.
- **HOLDOUT 2022-26.** It is positive (+0.15 to +0.38), but descriptive only. This is the same modern-era tilt seen in other volume studies.
- **MCK 2026-06-18.** It is detected as ZONE2 and FLOOR, with Book60 +19.3 % (M +17.4). It is the right tail of a coin-flip distribution, just like the AXTI case in SHELF_BREAK_V1.

**Conclusion.** "Two volume spikes at one level" is a watchlist description, not an edge. This joins SPIKE_RETEST_V1, SHELF_BREAK_V1 and HHZ_RETEST_V1 in the closed volume-level family.
