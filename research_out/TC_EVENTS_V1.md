# TC_EVENTS_V1 — Trading Central's indicator events: 0/24 alone, no count-ladder, confirmation costs −2.4 pp (2026-10-22)

**Question (user, Webull panels on CRL/ALLE/NDSN/RGTI/KMI).** The "Technical Signals" panel (Trading Central) lists MACD / Momentum / CCI / Fast Stochastic / Williams %R / RSI / price-vs-MA crosses / Bollinger / inside bar / engulfing events, and several seemed to fire together on the days our layers fire. Do they add anything — individually, as a COUNT (concurrence), as CONFIRMATION after an ⚖️ EVIDENCE bottom, or inside one OOS model? Spec sealed `e47dfb35492ec23c`, k = 26, VERIFY 2024-01-01..2026-07-20 read once. 24 events reconstructed from OHLC with TC's published rules (PIT at the cross bar); 3.0M eligible bars, 1.67M bull and 1.70M bear event-fires (≈ one event per two bars — the panel is dense by construction).

## 1. Individual events — $21-89, VERIFY (Δ = event − matched random-phase control, long book-exit, α 0.05/26)
| event | BULL Δ [CI] | yrs 24/25/26 | BEAR Δ (long value) | yrs |
|---|---|---|---|---|
| MACD cross | +0.15 [−0.52, +0.76] | +0.09 / +0.42 / −0.23 | +0.13 | +0.37 / +0.16 / −0.35 |
| Momentum 0-cross | −0.03 | −0.39 / +0.33 / −0.04 | +0.03 | |
| CCI ±100 | +0.02 | +0.10 / +0.30 / −0.65 | +0.41 [−0.20, +0.99] | all + |
| Fast Stoch | −0.35 | all − | +0.11 | |
| Williams %R (TC rule) | −0.14 | | +0.13 | |
| RSI 50-cross | +0.10 | | +0.25 | |
| MA21 / MA50 / MA200 cross | −0.14 / +0.11 / +0.05 | MA200: −0.98 / +1.02 / −0.08 | −0.00 / +0.17 / +0.12 | |
| Bollinger re-entry | +0.24 [−0.81, +1.30] | +0.11 / +0.53 / −0.11 | −0.00 | |
| Inside bar | −0.35 [−1.01, +0.30] | all − | −0.05 | |
| Engulfing | +0.12 | | −0.19 | |

**0 / 24.** Every CI straddles zero; no event has the same sign three years running in both bands. The BEAR events are *not* negative for a long either — the "bearish" panel entries carry no veto value (CCI-bear even +0.41). $8-21: the same, slightly more negative (inside-bar-bull −0.81). MINE agrees.

## 2. Count ladder — distinct bullish events in t−2..t (VERIFY, $21-89, N 793k)
| NB | 0 | 1 | 2 | 3+ |
|---|---|---|---|---|
| Δ return vs control | +0.11 | −0.10 | −0.14 | +0.05 |
| P(turn) | 0.325 | 0.338 | 0.344 | 0.361 |
| P(turn) expected from the candle alone | 0.325 | 0.327 | 0.328 | 0.335 |

Not monotone on return; on P(turn) the raw rise (+3.6 pp) is 0.3 pp once the candle is held fixed at 1-2 events and +2.6 pp at 3+ — a residual that does not survive the year split (3+: −0.26 / +0.24 / +0.24). The bear count is flat everywhere. The contrarian reading (many bearish events at an ⚖️ ≥ 4 bottom) does not pay either: bear-count ≥ 2 vs 0 at ⚖️ ≥ 4 → Δ +0.66 vs +0.35, P(turn) 0.357 vs 0.383 — no information in either direction.

## 3. Confirmation — ⚖️ ≥ 4 bar (A) vs the first TC cluster (≥ 3 bullish events) within 6 bars (B), paired
| band | ⚖️≥4 bars | followed by a cluster ≤ 6 bars | **B − A** | A / B |
|---|---|---|---|---|
| $21-89 | 289,362 | 28.7 % | **−2.38 [−2.82, −1.83]** | +5.09 / +2.70 |
| $8-21 | 118,364 | 28.8 % | **−3.36 [−3.89, −2.82]** | +5.83 / +2.47 |

Waiting for the Trading Central cluster costs **half the move** — KMI (30.5 → 32.2 before the first TC event) and ALLE/NDSN were typical, not lucky. The non-PIT contrast (A-bars that *later* got a cluster +5.09 vs those that did not +1.21) is survivorship: the cluster appears *because* the price rose; it cannot be known at A.

## 4. One OOS model (LightGBM, turn label, train MINE → test VERIFY, 632k test bars)
AUC ⚖️ + candle **0.5451** → + 24 events + counts **0.5430** (Δ −0.002; gate +0.02). The events are one momentum axis already present in ⚖️'s T/Q axes and the candle; nothing to add.

## Verdict
NULL on all four registered questions (0/24, ladder ✗, model ✗) and the confirmation contrast passes in the *negative* direction as predicted: the panel is a lagging confirmation layer. Nothing built. Reading rule for the Webull panel: **a bullish TC cluster marks ⛰ ▲⇅ / P-code days 3–6 bars after our ⚖️/🎯 cluster; a bearish TC cluster at an ⚖️ ≥ 4 bottom is noise, not a contrarian signal.** Artifacts: `tc_events_v1/{spec.json, run.py, out.txt}`.
