# ORDERLY_RECOVERY_V1 — sealed spec (human version of spec.json)

**Question.** After a deep low, at the confirmation of the first higher low (HL1):
- **H1 (booster +):** an *orderly recovery* — ⚛ PHYS K0 (close back near EMA20) **and** ⚛ PHYS M1 (momentum class 1) both printed
  between the low and the HL1 confirmation — earns more over Book60 than other HL1s at the same price position.
- **H2 (veto −):** RSI still in its lowest quintile on the HL1 confirmation bar earns less.
k = 2, α = 0.025.

**Honesty.** Both features were picked after looking at structural outcomes in 2004-12, 2013-21 and 2022-26
(research_out/bottom_fingerprint_v1). Returns were never looked at. **Stage 1 (this test) is in-sample for selection** and can at most
say IN-SAMPLE SUPPORTED. Only a stage-2 forward read on events after the seal (2026-12-10 … 2027-12-31, read ≥ 2028-04-01) decides.

**Events.** research_out/v_vs_retest_v1: deep low = typed LL that is the lowest low of 120 bars and ≤ 75 % of the 250-bar high; the
HL1 that directly follows; state bar c = its confirmation bar (pivot + 3); all events with Book21 ok at c.
**Price position** u = (close_c − low) / (T − low), T = max(last pivot high before the low, low + 4 ATR), clipped to [0, 1.5];
terciles cut on MINE.

**Measure.** M = Book60 market excess at c (entry next open). Δ = Σ_t w_t (arm − contrast mean M in u-tercile t), w_t = arm share of t.
Windows MINE 2004-01-02 … 2012-12-31, VERIFY 2013-01-02 … 2021-12-31 (purged), HOLDOUT 2022-01-03 … 2026-10-28 reported.

**Stage-1 gate.** Per hypothesis: MINE **and** VERIFY each Δ ≥ +0.19 (H1) / ≤ −0.19 (H2) **and** a one-sided stationary block-bootstrap
bound (mean block 20 event-days, 5000 draws, seed 20261124) beyond 0 at α. Pass → seal the forward stage with the same definitions.
Fail → STOP, NULL. No live change under any stage-1 result.
