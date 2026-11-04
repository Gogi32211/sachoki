# FURIE_EMA_X_V1 — does the FURIE curve crossing an EMA add anything? (sealed 2026-11-04)

User 2026-11-04: "am mrudebis kveta EMA-ebtan sheizleba iyos rame signalis momcemi?"

**The chart curve repaints** (it is one fit over the last N bars, redrawn every bar), so crosses seen on it in history are lookahead.
The tradeable object is the **end of the curve**: on each day t, the BIC-best FURIE formula fitted to closes t−N+1..t, evaluated at t.
Strung together this is a smoother; its cross with an EMA is a moving-average-cross variant (that family has been weak here:
EMA stacks, RSI-50 cross NULL; FURIE_X4_V1 found price far above the curve mildly negative).

| arm | event | side |
|---|---|---|
| H1 / H2 | FURIE 32 end crosses above / below EMA20 | + / − |
| H3 / H4 | FURIE 64 end × EMA50 | + / − |
| H5 / H6 | FURIE 128 end × EMA200 | + / − |

k = 6, α = 0.05/6 one-sided. 20-bar cooldown per ticker per arm.

**Control (PC):** A2 minus the same-date mean A2 of bars where the **close** crossed the same EMA in the same direction (not arm bars).
That is the question: is the FURIE cross better than the plain price cross?

**First test (STOP):** OVERLAP > 80 % (arm event has a same-direction price cross of the same EMA on the bar or in the 5 bars before)
or side × MINE PC < +0.25.

**Bar:** verdict_v2 on MINE 2004-12 + VERIFY 2013-21 A2, plus side × pooled PC ≥ +0.25 with MINE and VERIFY PC on the side
(else CROSS_ONLY). HOLDOUT 2022-26 descriptive. Bands <21 / 21-89 / ≥89, mean and median.

Features: features.py (no outcomes), parity of the curve end with furie._fit asserted. Test: test.py <seal16>.
