# NAKED_POC_V1 — sealed spec (human version of spec.json)

## Data contract
- check_frame.py on `data/events.parquet --features --key key --date d`: **PASS** — 505,484 rows (touch session × tf × side),
  0 duplicate (key, d), no outcome column, 2,745 tickers, 2004-01-02..2026-10-01.
- WARN answers: keys end > 30 d before the data end (99.7 %) — events are sparse per ticker × tf × side and the universe is
  point-in-time liquid-500 incl. delisted chains, not a survivor list; the last event date (2026-10-01) is Book21 `ok`
  (61 sessions ahead for live series), purged again by `in_window`.
- Valid source sessions on liquid-500 rows 0.953 (2004 0.997 → 2021 0.873 → 2026 0.986); invalid = no level from that session.
- Distinct share 1D 0.518 (10.57 M sources), 1W 0.476 (2.14 M) → the POC ≈ MID STOP cannot fire.
- MINE arm size H1 2,162 days / 1,401 tickers · H2 1,956 / 1,226 · H3 2,204 / 1,375 → only the MINE Δ screen can stop.
- Raw audit: 5 random 1D POCs read against the 15m bars (IBRX, IFF, MU, ACC, PFSI) — POC in the heaviest traded area each time.
  Some pre-2022 15m volumes are small (IFF 2017 ≈ 5 k / bar); only the within-session distribution is used.
- Knowability: source profile known at the source close; naked side fixed by the next session; the touch is known at the touch
  session's close; Book21 enters at the next open. No level is stamped before its source session ends.

## Question
When price comes back for the **first time** to an old session POC (point of control of the volume-at-price profile) that has
stayed untouched ("naked") since, is the Book60 after a buy at the next open better than after the first touch of an equally
old, equally untouched level of the **same source session** that is not a volume peak (its MID = (high + low) / 2)?

| | level | touched from | side | k = 3, α = 0.0167 |
|---|---|---|---|---|
| H1 | daily POC, naked 5-250 sessions | above | + booster | vs same-source daily MID |
| H2 | weekly POC, naked 2-52 weeks | above | + booster | vs same-source weekly MID |
| H3 | daily POC, naked 5-250 sessions | below | − veto | vs same-source daily MID |

## Features (no outcome read)
- 15m regular-session bars (≤ 2021 hist_15m per-symbol parquet, UTC → ET; ≥ 2022 bars_from_1m), joined by (raw sym, ET day).
- **Basis:** each session's 15m bars × (frame close / last 15m close); volume ÷ ratio. A session is valid with ≥ 13 bars and the
  rescaled 15m high / low within 1 % of the frame's — split seams of the intraday store cannot reach the levels.
- **Profile:** 50 bins over the session's frame [low, high]; each 15m bar's volume spread evenly over its [low, high];
  POC = fullest bin centre. Weekly: Saturday..Friday, all sessions valid, stamped on the last session.
- **Distinct sources only:** |POC − MID| ≥ 0.20 × range, for both kinds (same sources → the only difference is the volume peak).
- **Naked / first touch** on the daily frame: side fixed by the next session (1W: first session after the week); first later
  session whose low ≤ level (from above) / high ≥ level (from below), gaps count. Event = first touch at 1D age 5-250 sessions /
  1W age 2-52 weeks on a liquid-500 session; Book21 enters at the next open.

## Test
- M = Book60 market excess (bk.market_excess()); Δ = arm − contrast; arm = touch sessions with ≥ 1 POC first touch, contrast =
  touch sessions with ≥ 1 MID first touch and no POC first touch (same tf, side).
- **First test (MINE 2004-12):** STOP if Δ is not ≥ 0.25 on the claimed side, distinct share < 0.20, or arm < 200 days.
- **VERIFY 2013-21:** SUPPORTED = Δ ≥ 0.19 on the claimed side, joint block bound (mean block 20 days) beyond 0 at α, arm M on
  the claimed side of 0, ≥ 200 days, ≥ 100 tickers. WEAK = ≥ 0.095 and iid bound beyond 0. Else NULL.
- **HOLDOUT 2022-26** reported with sign agreement — a genuine out-of-sample read (the feature was never built on any window),
  not part of the verdict.

## Priors
Level-retest family mostly NULL (HHZ_RETEST 0/3, BASE_RETEST 0/3, SPIKE_ZONE2 0/3, LIQ_GRAB ×3, WIDE_BOX_VOL POC-only ≈ 0,
🗺 Landscape FREE FLIGHT −0.004). Expectation: NULL — a pullback-into-support effect should show in both arms and cancel in Δ.

## Action
No live change. SUPPORTED + HOLDOUT same side → propose a naked-POC chart display and a forward seal. WEAK / NULL → recorded;
the 🗺 tooltip may get one line with the user's ✅.
