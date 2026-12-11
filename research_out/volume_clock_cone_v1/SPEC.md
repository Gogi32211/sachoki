# VOLUME_CLOCK_CONE_V1 — sealed spec (Protocol v3)

**Question.** Take two 60-bar moves of the same calendar size (z_cal). One was QUIET in market time: Clark's volume clock dτ = V/V̄ ran slowly, so rho = z_tau / z_cal is high. The other was LOUD (low rho). Does the next Book60 trade differ between them?
- Prior: Lee & Swaminathan (2000) — low-volume winners continue; high-volume winners reverse.
- Context: VOLUME_CLOCK_V1 showed that on 1D, volume is the clock (kurtosis 14.1 → 2.0-2.4).

**Data.**
- Book21 stitched frame, 2003-09 to 2026-10-28.
- features.py is causal and reads no outcomes.
- Decision universe: point-in-time liquid-500. Full Book21-eligible universe: robustness only.

**Features.**
- q = V / (mean of the previous 50 bars).
- z_cal = 60-bar log move / (σ_cal · √60).
- z_tau = the same move / (σ_τ · √Σq).
- σ_cal and σ_τ are taken over the 100 bars ending at the anchor t−60.
- Seam guard: no |r| ≥ 0.4 inside the window.

**Events.** z_cal crosses +1.5 upward (UP) or −1.5 downward (DOWN), with a 20-bar cooldown per ticker. Entry is the next open.

**Arms.**
- rho terciles are cut on MINE liquid-500 events, per side, and frozen. QUIET = top third, LOUD = bottom third.
- Contrast for each QUIET event: x = M − (mean M of LOUD events in the same year × price band × ATR quintile × z_cal quintile cell).

**Tests (k = 2, α = 0.025 one-sided).**
- H1_UP_QUIET (+): QUIET up-moves beat LOUD ones.
- H2_DN_QUIET (−): QUIET down-moves do worse than LOUD ones (capitulation).

**First test.** An arm STOPs if its MINE mean x on the claimed side is below +0.19 pp.

**Verdict bar.**
- SUPPORTED needs all of:
  - verdict_v3 SUPPORTED on pooled MINE 2004-12 + VERIFY 2013-21: mean ≥ +0.19, block bound beyond 0, ≥ 200 days, ≥ 100 tickers;
  - VERIFY on the claimed side.
- WEAK: ≥ +0.095 with the day bound beyond 0.
- Otherwise NULL. HOLDOUT 2022-26 is descriptive only.

**Descriptive.** Full universe, h20, raw / median / up % / A2, eras, price bands, each arm vs all eligible bars, rho vs relative volume, and the overlap of DOWN events with Washout / QZ-Capit Edge fires.

## Data contract (check_frame.py --features: PASS with warnings)
- 254,401 events (123,789 UP, 130,612 DOWN), 14,547 tickers, 2004-05 to 2026-10. No duplicate (ticker, d).
- **WARN thin 2009.** Volatility measured over the prior 100 bars was very high in 2009, so ±1.5σ crossings were rarer. This is a market property, not a feed gap: 2009 has 5k events vs a median of 11k.
- **WARN z_cal / z_tau "filled on the first 5 rows".** The table holds events only, so a key's first rows are events, not series starts. Every feature requires ≥ 160 bars of history (100-bar σ + 60-bar move), and nothing uses min_periods = 1.
- **"Keys ending > 30 d before data end".** The table is events only. Ended series are handled by Book21 v2.1 (last-quote exit).
- **Knowability.** Every input is known at the close of t: volumes ≤ t, σ ≤ t−60. Entry is the next open (Book21).
