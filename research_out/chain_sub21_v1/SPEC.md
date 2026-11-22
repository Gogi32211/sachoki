# CHAIN_SUB21_V1 — sealed spec (2026-11-22)

**Question.** In the $8-21 band, does the chain SPRING1M → good P89 → good zone-v2 UP breakout give a higher Book60 market-excess than a good breakout without the chain (H1) and than spring → good breakout (H2)? Side +.

**Origin.** research_out/zone_1m_anatomy/sequence.py descriptive 2004-12 (commits e666c991 liquid-500, full universe run 2026-11-22): CHAIN vs good breakouts +1.59 [−0.60, 3.74] n 243, median −0.36 (pre-registered descriptive pass FAILED on median); POST-HOC band <$21: n 93, +6.50 [2.67, 10.57], 7/9 years, median +1.79; $21-89 −1.24. User approved the 5-line plan 2026-11-22 ('ki, daluqe da gaushvi').

**Definitions (frozen).** Frozen verbatim from research_out/zone_1m_anatomy/sequence.py (copied into test.py): zone v2 (spring_zone.zones_v2); UP break bk = first close > box hi + 0.5 ATR; GOOD breakout = volume ≥ 1.5 × avg_vol_20d(bk−1), close in top 1/3 of the bar, close ≤ hi + 2 ATR; SPRING1M = reclaim day r inside the active zone (zid[r] = zone, r < bk) whose undercut day u (low_u < min low(u−20..u−1), first reclaim within 3 sessions) had first-hour return < 0 and RTH close > session VWAP (Massive 1m A ≤2021 / B ≥2022); GOOD P89 = row p inside the zone, p < bk: open < EMA89 < close (span 89, adjust=False, ≥178 bars of history), volume ≥ 1.3 × avg_vol_20d(p−1), close in top 1/3; CHAIN = some r < p with p − r ≤ 15 and bk − p ≤ 20. Event row = bk.

**Universe / cells.** full Book21 (bk.ok, finite M; close ≥ 8, $vol ≥ 3M); band <$21 = bk.band == 0 at bk. · cells = year × dvq ($-vol quintile within year over eligible rows) × aq (bk.aq)

**Windows.** MINE 2004-12 = discovery, already seen (reported only) · **VERIFY 2013-21 decides** · HOLDOUT 2022-26 descriptive.

**Tests (k = 2, α = 0.025 one-sided).** H1: CHAIN & band<21: M − mean M of GOOD breakouts & band<21 in the same cell · H2: CHAIN & band<21: M − mean M of (SPRING1M → good breakout) & band<21 in the same cell

**First test.** VERIFY H1 mean delta < +0.19 OR n(VERIFY chain <$21) < 60 → STOP (both NULL, H2 not read)

**Bar.** SUPPORTED = VERIFY: mean delta ≥ +0.5 AND block bound (mean block 20 d) > 0 at α 0.025 one-sided AND median delta > 0 AND delta after dropping the 3 largest-M events > 0 AND ≥ 6/9 years positive AND ≥ 60 days AND ≥ 50 tickers. WEAK = VERIFY mean delta ≥ +0.19 AND day-cluster bound > 0 (but not SUPPORTED). Else NULL.
