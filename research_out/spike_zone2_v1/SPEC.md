# SPIKE_ZONE2_V1 — sealed 2026-11-21 (Protocol v3, Book21)

**Origin.** User, 2026-11-20. On MCK, volume spikes on 2026-05-06 (×3.3) and 2026-06-18 (×2.1) hit the same $741–777 band, and the stock then rose 36 %.
The tab's "episodes ≥ 2" option was added for this case (7e44b3ae).

**Prior.** Three related studies were all NULL:
- SPIKE_RETEST_V1: 0/3;
- SHELF_BREAK_V1: 0/3;
- HHZ_RETEST_V1: 0/3.

What is new here: a second spike episode at the price of an earlier spike (no break is needed), and the direction of the spike day.

**Detector** (`detect.py`, frozen; causal; entry at the next open):

| Rule | Definition |
|---|---|
| Spike | volume ≥ 2 × avg_vol_20d |
| Episode | spikes ≤ 5 bars apart are one episode |
| When it is evaluated | at the first spike bar t of each new episode |
| Prior spikes | spikes s with t−180 ≤ s ≤ t−20 |
| Overlap | the bar ranges intersect |
| Band | [mean of the two lows, mean of the two highs], width ≤ 30 % |
| ZONE2 | an overlapping prior spike exists |
| FLOOR | ZONE2, and close < open, and close ≤ band high |
| OTHER | prior spikes exist in the window, but none overlaps |

**Parity check (prices only):** MCK on 2026-06-18 is both ZONE2 and FLOOR.

| Test | Estimand | Side |
|---|---|---|
| H1 | ZONE2 mean M (Book60, market-excess) | + |
| H2 | FLOOR mean M | + |
| H3 | ZONE2 M − mean M of OTHER in the same month × price band | + |

- **Multiple testing:** k = 3, α = 0.05/3, one-sided.
- **First test:** if an arm's MINE (2004-12) mean is < +0.10, that arm stops. The stop is final.
- **Windows:** MINE 2004-12 and VERIFY 2013-21, both purged. HOLDOUT 2022-26 is descriptive only.
- **Verdict:** SUPPORTED needs M ≥ +0.19, block bound > 0, MINE > 0 and VERIFY > 0, ≥ 12/18 years, ≥ 200 days and ≥ 100 tickers. WEAK needs ≥ +0.095 and a day bound > 0. Anything else is NULL.

**Descriptive only:**
- raw mean, median and up%; h5, h10 and h20;
- A2;
- eras and price bands;
- with the top-20 tickers removed;
- up-day spikes;
- where the close sits relative to the band;
- 3+ episodes;
- ×3 spikes;
- the ANYBAR variant;
- the OTHER group on its own.
