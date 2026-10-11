# ACC_EPISODE_V1 — stage 1: episode table (descriptive, no outcomes) · 2026-10-12

The schema is the user's "აკუმულაციისა და გარღვევის ეპიზოდის აღწერის სქემა — v1" (pasted 2026-10-12; summary below).
Builder: `backend/acc_episode_build.py`. Outputs (gitignored data/):
- `data/acc_zones_v1.parquet` — 188,700 zones, 5,582 tickers; 2021-05 .. 2026-10-09; HH→HL 122,291 · HH→LL 66,409; 23,787 censored (<120 bars after confirmation).
- `data/acc_events_v1.parquet` — 4,224,584 events with 43 columns: memory + context known at the bar's close.
- `data/ACC_EPISODE_V1.json` — build meta.

## Definitions as built

- **Pivot.** `swing_classifier` step 1: the bar equals the max/min of the 7-bar window, ties allowed. A bar that is both a pivot high and a pivot low is dropped. A pivot is usable only from its 3rd right bar.
- **Zone.**
  - Formed by an HH pivot followed IMMEDIATELY by a low pivot; that low is HL or LL vs the previous low pivot.
  - H = high of the HH bar, L = low of the low-pivot bar, M = (H+L)/2.
  - Confirmed at low pivot + 3 bars.
  - Every zone is kept, including the ones where nothing happens. A new zone gets a new ID.
- **Tracking window.** 120 bars after confirmation; the initial state is the close on the confirmation bar.
- **Events (close-based, schema §3).**
  - L_LOSS / L_RECOVER
  - L_WICK_BREACH: low < L, close ≥ L
  - L_WICK_TOUCH: low within L .. L+0.25·ATR, close ≥ L
  - M_UP / M_DOWN
  - H_BREAK, the first close above H; later ones are H_REBREAK
  - H_LOSS
  - H_WICK: high > H, close ≤ H
- **Memory at each event (schema §4).**
  - Counts of every event type so far.
  - Bars spent below L, the deepest breach below L (in ATR), below-L now, H lost and not regained.
  - Consecutive closes on the current side of L / M / H.
- **Context.** All EMA fields are 6-bit masks over EMA 9/20/34/50/89/200.
  - EMA: above, regained (close-state), lost, body cross up (open < EMA < close), opened above, held every bar since confirmation, plus the 20/50/89 stack.
  - Codes on the bar: the P/D set (all codes as a set), U/DN, VBO↑, STRONG.
  - Volume source: the last ABS/CLIMB/LOAD bar (date, age, high/low, trigger set, before/after confirmation, replacements since confirmation). ATR.
- **No outcome column** (fwd / book / MFE / MAE / next-pivot): checked.

## Checks

1. **Truncation invariance.** Zones detected on history cut at 300 / 600 / 900 / 1200 bars equal the full-history zones confirmed before the cut. 24/24 checks, 0 mismatches.
2. **Replication of the schema's own counts** (AMD, RGTI, OKLO, RKLB; window 2022-10-06..2026-10-06):

| | schema | built |
|---|---:|---:|
| zones | 122 | 125 |
| with the full 10 bars after confirmation | 120 | 123 |
| first M cross within 10 bars (zones starting ≤ M) — zones / unique bars | 33 / 32 | **33 / 32** |
| H breakout within 10 bars of that M cross — zones / bars | 20 / 19 | 21 / 20 |
| re-breakouts | 9 | 6 |

The zone and M definitions replicate exactly. The ±1 on H and the rebreak count depend on window details the schema does not pin down.

## Next (needs its own approved plan)

Stage 2: ≤ 6 hypotheses fixed before any outcome is read.
- First: support loss → recovery, L held after touches, and a price-only baseline.
- One H-breakout hypothesis as the control.

Stage 3: VERIFY 2024-26 once, book60 xbook (day × ATR matched), day-clustered CI, $21-89, ≥ 4/5 years.
