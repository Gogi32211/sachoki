# UPWICK_RECLAIM_V1 — 0/2: both STOP at the first test (seal ea01c552d6a6362f)

Upper-wick rejection bar (wick ≥ 50 %, body ≤ 35 %, ≥ 0.8 ATR) → big green bar (body ≥ 60 %, ≥ 0.7 ATR) closing above it.
Liquid-500, Book exit, 2004-26. 12,173 events on L500 (123,833 on all names). DAC 2026-07-21 fires (sanity ✓).

| test | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | pooled 04-21 | median | block bound | years + | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 vs L500 market | −0.47 | −0.16 | −0.33 | −0.32 | −1.24 | −0.71 | 5/18 | STOP |
| H2 vs the same green bar without the wick | −0.09 | −0.10 | −0.51 | −0.10 | −1.03 | −0.46 | 7/18 | STOP |

- Raw Book return: MINE −0.28 %, VERIFY +1.62 %, HOLDOUT −0.10 %; % up 47 / 52 / 44. Median trade −1 … −3 %.
- Fixed horizons (vs L500): h5 −0.34 / −0.05 / −0.11, h10 −0.43 / −0.09 / −0.37, h20 −0.43 / −0.37 / −0.40 — no short-term pop either.
- Top-20 tickers removed: −0.96 / −0.96 / −1.51 → the few positive cells are a handful of names.
- Bands: ≥ $89 worst (−3.16 / −0.84 / −0.56); < $21 positive in 2004-21 (+0.56 / +4.37, n 837 / 353) but −0.94 in 2022-26 — post-hoc, small.
- Bar-1 colour, bar-2 gap-up / no gap: every split negative or ≈ 0.
- The same green breakout bar WITHOUT the wick (control, 206k events): −0.19 / +0.05 / +0.38 — the wick makes it slightly worse, not better.
- SPY-regime split failed to run (SPY is not in the stitched stock frame → every event fell in "SPY down"); descriptive only, not re-run.

Conclusion: the "rejection reclaimed" pair is another breakout chase (cf. WICK_TRAP_V1 −0.16, WC↑ −0.14). DAC 07-21 was a good case,
the pattern is not. Nothing changes in the app or the Brain.
