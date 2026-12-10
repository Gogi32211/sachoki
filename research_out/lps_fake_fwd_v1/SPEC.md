# LPS_FAKE_FWD_V1 — forward read of spring → LPS (booster) and upthrust → LPS (veto)

- **Events:** 🏛 TR LPS on liquid-500 days, 2026-12-14 … 2029-12-31. Nightly lake: bars + atom `T|🏛 TR|LPS`.
  - **H2:** a fake ▭ box exit DOWN re-entered in the 40 sessions before (the AMD 2026 path).
  - **H1:** a fake exit UP.
- **Measure:** PC = M (h20 − the same-day liquid-500 mean) − the mean M of LPS without a fake, in the same band × ATR-quintile cell (cuts frozen from Book21).
- **Bar:**
  - H2 SUPPORTED: ≥ +0.19, block bound > 0 at 0.025, ≥ 100 days.
  - H1 mirrored (≤ −0.19).
  - WEAK: ± 0.095 and day bound.
- **Read dates:** interim 2028-01-03 (descriptive, `--dry`); final once on 2030-04-01.
- **Power:** ~250 events per arm by 2029. Only effects ≥ ~1 pp are confirmable; a NULL is not a refutation.
- **Origin:** LPS_AFTER_FAKE_V1, 0/2 STOP.
  - H1 −0.06 / −0.56 / −0.23.
  - H2 −0.46 / +0.28 / +1.03, an era flip.
- **Frozen code:**
  - read.py;
  - fake_break_v1 `exits_of` (box_causal);
  - tr_range.py (hashes in spec.json).
