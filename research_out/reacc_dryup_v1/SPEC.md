# REACC_DRYUP_V1 — sealed 2026-12-02

**Question.** Inside a re-accumulation base that formed after a rise, near the high, does a volume dry-up on our codes precede an UP breakout more often? And does it beat the same zone's days without it over 20 days?
- The dry-up is either one quiet bar, or several quiet bars within 5 days.
- The bars are INSIDE (Z9 T10 Z10 T9) or ODD (T11 T12 T5 Z5 Z11 Z12) codes with rvol ≤ 0.6.

- **Zone at t:**
  - box = the closes of the previous 15 days;
  - box height ≤ 25 %;
  - box low set ≥ 10 days ago (the floor holds);
  - box low ≥ 130 % of the 120-day low (after a rise);
  - box top ≥ 90 % of the 120-day high (near the high);
  - today's close inside the box.
- **Tests (k = 4, α 0.0125):**
  - {INSIDE, ODD} × {one quiet bar, ≥ 2 quiet bars in 5 days};
  - control = zone days without any quiet bar.
- **Outcomes:**
  - up-breakout within 20 days: close above the box before a close below it;
  - h20 vs the market (M20 decides).
- **First test (MINE 2004-12, final):** STOP if up-breakout lift < 1.10 AND Δ vs control < +0.19.
- **Bar:** SUPPORTED = M20 ≥ +0.19 AND block bound > 0 AND VERIFY > 0 AND ≥ 200 days AND ≥ 100 tickers. WEAK at half.
- **Backward descriptive (the user's literal question):** how often a quiet bar sat in the 5 days before working up-breakouts, failed ones and down-breakouts, compared with ordinary zone days.

- **Mirror of ZONE_DRYUP_V1** (the after-a-fall version, 0/4). The two are compared side by side. Prior art: REACC_TIGHT_V1 (0/2, no volume).
