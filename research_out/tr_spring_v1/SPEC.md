# TR_SPRING_V1 — sealed 2026-11-08

**Question.** Does buying a 🏛 TR SPRING pay over 20 years? Does context matter, and does it add to Zone-Retest?
- SPRING = low below the range floor, close back within ≤ 3 bars; entry next open.
- Context: after rise ↑ = RA candidate; after fall ↓ = A candidate.

**Data.**
- The app's backend/tr_range.py (sha 193d837e72992e86), causal, run on every lake 1D chain 2004-26.
- 530k springs: ↑ 205k, ↓ 245k, flat 80k.
- Outcome: lake A_book60.

**Tests (k = 3, α = 0.0167).**
- **H1:** SPRING ↑, A > 0 (verdict_v2). It must also hold in a daily Fama-MacBeth with dd60 / ret60 / RSI / band / ATR controls (b > 0, t ≥ 1.96).
- **H2:** SPRING ↑ − same-month SPRING ↓ > 0.
- **H3:** SPRING − same-month Zone-Retest (not a spring) > 0.

**First test.** If MINE mean A of all springs < +0.25, STOP H1 and H2 (H3 still runs).

**Bar.**
- **SUPPORTED:** verdict_v2 standard AND MINE > 0 AND VERIFY > 0.
- **WEAK:** ≥ +0.3 and day bound > 0.

2022-26 is descriptive, because the parameters were set by eye on 2023-26 charts.

**Descriptive.**
- First vs repeat spring; depth; FLOOR vs plain range low; impulse vs drift; range age.
- ATTACK / SOS / SOW events; overlap with the old W2 spring.
- Medians, top-20 removed, bands, years, regimes.
