# SUPERTREND_HIST_V1 — does the Supertrend Buy flip pay? (sealed 2026-12-05)

**User:** pasted the Pine v4 "Supertrend" (KivancOzbilgic) → explanation → "ki, gatesté supertrend buy 20 wlianze" → plan → "ki, daiwye".

**Question.** Supertrend uses ATR 10, multiplier 3, Wilder ATR, hl2. Its BUY flip is the bar where the trend turns from −1 to 1 at the close.
Is that bar followed by a better Book-exit return than the same day's liquid-500 market? The claimed side is + (a booster).

| | |
|---|---|
| Signal | The user's script, transliterated line by line in `features.py`: tr(true), an rma seeded by sma(10), nz semantics, na comparisons false. The bar must be at least 50 bars into the ticker chain. |
| Universe | Liquid-500: each day, the top 500 Book21-eligible rows by close × avg_vol_20d. The full eligible universe is descriptive. |
| Outcome | Book exit: entry at the next open + 15 bp, 15 % stop, ATR×12 trail, 60 bars. **Decides: M = R2 − the same-day mean of all liquid-500 rows.** A2 is descriptive. |
| Windows | MINE 2004-12, **VERIFY 2013-21 (decides)**, HOLDOUT 2022-26 (to 2026-10-28). Windows are purged. |
| Test | H1, k = 1, α 0.05. **First test:** if the VERIFY mean is below +0.19, STOP. |
| Bar (v3) | SUPPORTED needs a mean ≥ +0.19, a block bound > 0, ≥ 200 days and ≥ 100 tickers. WEAK needs ≥ +0.095 and a day bound > 0. MINE, HOLDOUT and the 5 eras are reported. A HOLDOUT sign opposite to VERIFY is flagged. |

**Descriptive:**
- price bands, mean and median
- the full universe
- state lens (trend = 1 or −1)
- development lens (bars 1, 2, 3 and 5 after the flip)
- **momentum-matched contrast:** same day × ATR quintile × ret10 quintile. Does Supertrend add anything beyond "it already rose"?
- Sell flips
- SPY above or below its SMA200
- h20
- **Supertrend's own exit:** hold until the next Sell flip, capped at 250 bars, measured against SPY on the same dates and against the Book exit on the same fires.

**Honesty.**
- The prior expectation is NULL or negative, because the flip comes after a rise of about 3 ATR (strength-chase).
- No parameter was fitted on our data, so HOLDOUT is out of sample as well.
- Arm sizes were counted before sealing: VERIFY L500 has 15,865 fires on 2,050 days across 1,230 tickers.
- **The planned TradingView parity was not run.** TradingView was in active use; the chart's symbol changed between calls. The read-only community script could not be added as a temporary study. Nothing in the user's layout was changed, and the editor text was restored.
- Algorithmic parity is checked instead: numba against a plain line-by-line transliteration of the Pine. They match exactly on 20 of 20 chains.
- The cross-build check against the analytics lake is not independent, because it uses the same price data.

**Contract** (CONTRACT.json): PASS.
- 0 duplicates.
- Causality: 0 of 300 mismatches on series truncated at t.
- Row alignment is exact.
- A bad print in the 10 bars before a VERIFY flip: 1 case.
