# ARROW_ABC_FWD_V1 — sealed 2026-12-02

**Question.** After the seal, does a 1D ↑ arrow on a bar whose ABC A score is in the same-day top decile beat, over 20 sessions:
- **H1:** ↑ arrows with A in deciles 1-7 (does A10 add to the arrow?);
- **H2:** coded bars without an arrow in A decile 10 (does the arrow add to A10)?

- **Frozen inputs:** the arrow rules (`rules_frozen.json` + `arrows_frozen.py`) and the ABC points (`frozen_points.json` sha16 780d9b955008b173, asserted at the read).
- **Seen, not evidence (2021-26 descriptive):**
  - ↑ alone +0.39, A10 alone +0.46, ↑ + A10 +0.83;
  - ↑A10 > ↑A1-7 in every year.
- **Read:** verdict 2027-12-31, once; interim 2027-07-01 is descriptive. The script refuses earlier.
- **Bar:**
  - CONFIRMED = Δ ≥ +0.19 AND block bound > 0 AND ≥ 200 days AND ≥ 100 tickers;
  - WEAK = Δ ≥ +0.095 AND day bound > 0;
  - else NULL.
