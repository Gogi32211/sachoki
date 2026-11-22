# ZONE_P89P34_FWD — sealed forward test, 2026-11-22 (k = 2, α = 0.025 one-sided, side +)

**From** the post-hoc cells of P89_P34_RECLAIM_V1 (0/2 NULL): in zone VERIFY +0.76 (bb +0.09), fresh P89 1-3 bars +0.58. All history
seen → forward only.

- **F1** first P34 1-10 bars after a P89, **inside an active zones_v2 box**, vs all eligible bars (day × band × ATR-q × ret60-q), liquid-500.
- **F2** the same event with the **P89 1-3 bars** before, vs all eligible bars, liquid-500.

**Pre-seal (no outcomes).** Store agreement 1.0; 2022-25 liquid-500 F1 ≈ 158 events / year (≥ 100 → liquid-500 kept), F2 ≈ 280.
**Power:** 3 years ≈ 480 F1 events, SE ≈ 0.6 → only ≥ ~+1.2 can confirm; a NULL is a sign check.

**Events** from 2026-11-23 (Analytics-lake bars + nightly zone store). **Reads:** interim 2027-11-22 (report only),
final 2029-11-19 (verdict); test.py refuses earlier and refuses a stale store.

**Bar (final).** CONFIRMED: ≥ +0.5, block bound > 0, median > 0. WEAK: ≥ +0.19 and day bound > 0. Else NULL (underpowered).
No Brain change.
