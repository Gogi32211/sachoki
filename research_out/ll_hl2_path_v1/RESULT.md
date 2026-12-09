# LL_HL2_PATH_V1 — the full path LL → H1 → HL1 → H2 → HL2 (descriptive, no seal)

REAL = the LL holds 120 bars after the HL2 is confirmed. 179,392 HL2 events (172,508 with 120 bars), Book21 2004-26, app swing
chips 3-3. Controls: distance of the HL2-state close from the LL (ATR terciles) × LL number × first-rally size = 27 strata.

**HL2 itself ≈ position.** After an HL1 the next low is an HL2 in 51-54 %, lower than HL1 but above the LL in 25 %, below the
LL in 21-24 %. The HL2 state holds more often than the HL1 state (48 / 50 / 44 % vs 36 / 37 / 31 %), but at the same distance
from the LL only +1.8 / +1.7 / +1.7 pp (< 3 pp: the HL2 = the price is further from the low; median 4.1 vs 2.7 ATR).

**The shape of the second leg separates (matched pp, MINE / VERIFY / HOLDOUT):**

| feature | REAL median | FAKE median | matched top − bottom third |
|---|---|---|---|
| bars HL1 → H2 | 6 | 5 | +5.1 / +4.8 / +5.4 |
| rally 2 (ATR) | 3.4 | 2.9 | +0.9 / +3.7 / +0.6 (not tangible) |
| H2 − H1 (ATR) | +1.4 | +0.9 | +4.9 / +5.2 / +3.6 (HH vs LH +4.3 / +5.4 / +3.0; HH = 78 %) |
| pullback 2 depth | 59 % | 69 % | −8.7 / −9.4 / −10.1 |
| HL2 over HL1 (ATR) | 1.3 | 0.8 | +6.0 / +6.6 / +6.3 |
| bars LL → HL2 | 21 | 19 | +7.9 / +5.2 / +6.1 |
| pullback 1 depth | 57 % | 68 % | −9.6 / −8.2 / −9.1 (still) |
| HL1 over LL (ATR) | 1.5 | 0.9 | +8.9 / +6.3 / +6.9 (still) |
| volume (rally 2 / pullback 2, rally 2 / rally 1, HL2 bar) | 1.14 / 0.93 / 0.86 | 1.13 / 0.92 / 0.86 | all within ±3.2 |

Pullback 2 first touches its 50 % level: never → 60 / 62 / 58 % REAL; bar 1 → 41 / 42 / 35 %; bar 1-2 vs never matched
−7.2 / −9.2 / −8.6.

**Pre-defined profile** (set before results; seg-1 good = rally 1 ≥ 4 ATR and pullback 1 < 50 %; seg-2 good = H2 > H1 and
pullback 2 < 50 %):

| profile | REAL % | matched vs rest (pp) | n MINE |
|---|---|---|---|
| both good | 73.7 / 74.6 / 73.4 | +10.3 / +7.6 / +12.6 | 2,873 (≈ 5 %) |
| segment 1 only | 63.2 / 64.8 / 58.8 | +3.5 / +1.5 / +1.6 | 8,859 |
| segment 2 only | 57.2 / 60.0 / 54.5 | +7.1 / +6.9 / +6.8 | 12,719 |
| neither | 38.1 / 40.0 / 34.3 | −9.4 / −8.9 / −8.1 | 34,462 |

**Signals** (lake, H2 [H2 ± 1] and HL2 [HL2 … confirmation]; 4,536 tests, 121 tangible: 68 real-side, 53 fake-side). Same
law as at the HL1: strength at the HL2 is real-side (PHYS K2U +7 / +5 / +12, RSI overbought +4 / +6 / +10, ▽△ continuation
+5 / +6 / +6, CONS at H2 +12 / +5 / +8, FURIE high-cycle marks 〰98-99 +7…+17); weakness is fake-side (RSI lowest quintile
−8 / −9 / −9, HL2 at the 20-day range bottom −8 / −7 / −7, below EMA20 −8 / −6 / −7, 🏛 TR B↓L −10 / −10 / −5, DN2 −5, AD★★ −5;
at H2: RTV −8 / −8 / −6, CCI↓ −7 / −6 / −10). UDN★ lbal mode flags (present on ~70 % of events) = coverage, ignored.

**Examples.** MSFT 2025-04-07: textbook second leg (pullback 2 = 27 %, never touched 50 %, HL2 2.7 ATR over HL1) → REAL.
WDAY 2022-11-04 and MSFT 2022-11-04: REAL despite an ugly second leg (pullback 2 = 91-95 %, H2 ≤ H1). The profile is a
probability. The 2026 cases have no HL2 yet or no 120 bars.

Caveat: this is P(the LL holds), not returns — PULLBACK_ENTRY_V1 and BOTTOM_STRUCT_TRADE_V1 showed hold-probability from shape
did not become profit at the entry. Any trade test needs the same entry mechanics in the placebo.

## Branches after the HL1 (branches.py / BRANCHES.json, descriptive)

The next low after the HL1: A = HL2, B = below HL1 but above the LL (Gartley's point-4 zone), C = below the LL. OWN = the
branch's own new low holds 120 bars; baseline = every confirmed low pivot at the same distance of the confirmation close from
its low (18 / 20 / 16 % hold, A2 −0.16). A2 = Book60 market-excess (pp).

| branch | share | OWN holds % | vs any low, same distance (pp) | LL holds % | A2 mean |
|---|---|---|---|---|---|
| A HL2 | 52-55 % | 16.5 / 18.0 / 15.5 | −1.4 / −1.1 / −1.0 | 48 / 51 / 44 | −0.27 / −0.09 / −0.15 |
| B D-branch | 24-25 % | 18.3 / 18.5 / 15.2 | 0.0 / −1.1 / −1.1 | 35 / 37 / 30 | −0.14 / −0.16 / −0.25 |
| B Gartley-like (H2 < H1, 0.70-0.886) | 4.4 % | 18.3 / 18.4 / 14.3 | +0.2 / −0.9 / −1.7 | 28 / 30 / 23 | −0.29 / −0.47 / −1.22 |
| C undercut | 21-24 % | 20.2 / 22.4 / 19.3 | +1.3 / +1.9 / +2.8 | — | +0.15 / −0.23 / −0.22 |
| C-wick (undercut bar closes above the LL) | 7 % | 21.1 / 22.6 / 18.2 | +1.3 / +1.4 / +0.7 | — | +0.36 / −0.22 / −0.20 |
| C-rej (above the LL by the confirmation) | 12-13 % | 23.7 / 25.2 / 21.0 | +1.9 / +1.5 / +1.4 | — | +0.18 / −0.29 / +0.10 |
| C-no (still below the LL) | 9-10 % | 15.5 / 18.7 / 17.2 | +0.5 / +2.4 / +4.5 | — | +0.10 / −0.14 / −0.63 |

LL holds at the same distance from the original LL, minus HL2: D-branch −0.5 / −1.6 / −0.6, Gartley-like −1.2 / −1.8 / −2.4
(the D-branch's lower LL-hold rate = its low sits closer to the LL). C-rej A2 by year: 11 of 23 years positive. Every branch
≈ any swing low at the same distance; consistent with LIQ_GRAB (4 axes closed) and the harmonic nulls.
