# NAKED_POC_V1 — RESULT (seal c5adc1f1b170428b, sealed bf91cbfb)

**0/3 — all three NULL by first-test STOP (MINE Δ not on the claimed side by 0.25).** An untouched old session POC is not a
better (or worse) level to buy on its first touch than the untouched MID of the same session.

| H | level · touched from · side | MINE Δ | VERIFY Δ | VERIFY arm M | block bound | HOLDOUT Δ | years claimed side | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 | 1D POC · above · + | −0.068 | −0.168 | +0.341 | −0.406 | +0.190 | 12/23 | NULL (STOP) |
| H2 | 1W POC · above · + | +0.210 | −0.057 | +0.515 | −0.397 | +0.233 | 13/23 | NULL (STOP) |
| H3 | 1D POC · below · − | +0.180 | −0.114 | +0.047 | +0.178 | +0.206 | 10/23 | NULL (STOP) |

Δ = Book60 market excess (M) of touch sessions with ≥ 1 naked-POC first touch − sessions with only same-source naked-MID first
touches (same tf, side, window). Arms ≈ 2,100 days / 1,200-1,400 tickers per window; A2 (date × band × ATR) Δ agrees in sign
everywhere (H1 −0.04 / −0.13 / +0.22, H2 +0.28 / −0.03 / +0.28, H3 +0.20 / −0.09 / +0.17).

## Notes
- **No magnet (descriptive, no outcome):** of distinct levels still naked at the age floor, the share first-touched within 60
  sessions is the same for POC and MID — 1D from above 72.6 % vs 73.3 %, from below 78.3 % vs 78.1 %; 1W within 12 weeks
  66.9 % vs 69.8 % and 73.7 % vs 74.4 %. Price does not come back to a volume peak more often than to the plain middle of the
  same session.
- **Pullback into an old level from above pays in both arms** (all 1D-above touch days M +0.24 / +0.42 / +0.99 by window;
  1W +0.36 / +0.54 / +0.94) and cancels in Δ, as the spec expected. Medians are negative in every arm (tail-driven means).
- **HOLDOUT 2022-26: all three Δ ≈ +0.2, VERIFY all three negative** — the POC-over-MID sign flips by era regardless of side, so
  it is not a support/resistance effect (H3 "veto" points the wrong way in 2 of 3 windows). Post-hoc, era-level; not a lead.
- Bands, ATR quintiles, age, held/broke, POC–MID distance and ≥ 2 POCs on one session show no stable cell (ATR-matched Δ
  H1 −0.13, H2 +0.11, H3 +0.05; top-20 tickers removed H1 −0.10, H2 +0.07, H3 +0.02).
- Data: 15m volume profile, 50 bins, valid source sessions 95.3 % on liquid-500 rows; contract PASS (SPEC.md).

**Action:** none. Recorded as NULL; joins the level-retest family (HHZ_RETEST, BASE_RETEST, SPIKE_ZONE2, LIQ_GRAB, WIDE_BOX_VOL).
