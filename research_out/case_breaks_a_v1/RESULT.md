# CASE_BREAKS_A_V1 — 0/6 HOLD on the pre-registered metric (screen, descriptive)

Pre-registration: PREREG.md (commit 0632a390, written before any A-ticker outcome).
Sample: A-tickers (AMD excluded), close ≥ $8, avg20 $vol ≥ $3 M, TL + ▭ up-breaks 2022-02 … 2026-12.
**6,269 breaks, 316 tickers** after dropping 320 breaks with a > 35 % one-day jump within ±60 bars (unadjusted reverse
splits in the app DuckDB for small caps; data hygiene, decided before reading). ⚖️ coverage 100 %.
Base: all breaks r20 median 0.0 %, 49 % positive, r20x (minus SPY) −0.34, r60x −1.40 → a break alone ≈ market.

| H | claim | group n | diff vs rest | 95 % CI (month bootstrap) | verdict | case studies said |
|---|---|---|---|---|---|---|
| H1 | drop ≤ −4 % ∧ ⚖️ ≥ 4 → worse r20x | 342 | −0.11 | [−2.51, +2.13] | DIRECTION (≈ 0) | 0/15 runaway, r20 med −5.8 % |
| H2 | drop ≤ −4 % ∧ ⚖️ ≤ 3 → better r20x | 162 | −0.82 | [−4.67, +2.95] | REVERSED | 90 % positive |
| H3 | ext ≥ 4.5 ATR → worse r60x | 1,756 | −1.23 | [−2.66, +0.30] | DIRECTION | weak (CAT against) |
| H3' | same, r20x (reported) | 1,791 | −0.97 | [−1.72, −0.19] | (holds, secondary) | |
| H4 | explosive ∨ earnings day → worse r60x | 841 | −1.30 | [−2.97, +0.46] | DIRECTION | 4/5 gave back |
| H5 | quiet (<1×) fails less than loud (≥1.4×) | 2,658 / 1,915 | FAIL +3.6 pp | [+0.7, +6.7] | **REVERSED** | 13 % vs 39 % |
| H6 | uptrend (c > EMA200 ∧ EMA50 > EMA200) → better | 3,602 | −0.71 (r20x) / −0.03 (r60x) | [−1.59, +0.24] | REVERSED | "trend matters most" |

Notes:
- H1 group: NONE 22.9 % vs 23.5 %, FAIL 25 % vs 23 % — the "0 of 15 ran away" picture does not exist on 342 A-breaks.
  Years −1.5 / −1.8 / −5.2 / **+8.0** / −1.5; price bands 0.0 / +0.6 / −1.9.
- H3 is the only consistent direction: all three price bands negative (−1.8 / −1.4 / −0.7), r20x CI clear of 0; it repeats
  known results (entry timing: pullback beats strength-chase; ZONE_BREAK_FEATURES extended veto) — nothing new.
- H4: explosive/event breaks run away far more often (NONE 44 % vs 20 %) yet end lower at 60 bars; CI includes 0.
  With split-affected rows kept it reads −2.25 [−4.0, −0.4] — driven by reverse-split small caps, not trusted.
- H5: loud breaks fail LESS (21.6 % vs 25.2 %) and run away more (31.6 % vs 18.4 %), but pay the same (r20x −0.52 vs −0.44).
- H6: the case-study "trend" was read with hindsight (we knew where the peak was); a causal EMA trend at the break adds nothing
  after the market is subtracted.
- Robustness (jump rows kept): same signs except H4 (above) and H6 r60x (+0.98, CI incl. 0).

**Conclusion.** The 10-ticker case-study patterns were anecdote. Non-A tickers remain untouched; nothing here earns a
sealed test except possibly H3, which is already known. Screen, not a ledger experiment.

## CORRECTION 2026-12-13 (same day) — the jump exclusion was wrong; the pre-registered sample is the "all" read
The 320 dropped breaks were removed on the belief that > 35 % one-day jumps were unadjusted reverse splits. Checked against
the Massive split record (splits_all.parquet): of 1,952 such jumps on A-tickers only **1** is a split seam (APUS 2026-07-22,
not an eligible event); the rest are real microcap pumps/crashes (median volume 16× on the day) or sub-$1 tick noise.
The exclusion was also not in PREREG.md. So the pre-registered reading is RESULT_all.json (6,520 breaks):

| H | diff | 95 % CI | verdict |
|---|---|---|---|
| H1 drop+⚖️≥4 | −0.83 | [−3.21, +1.42] | DIRECTION |
| H2 drop+⚖️≤3 | **−4.69** | [−8.42, −1.04] | **REVERSED (significant)** |
| H3 ext ≥ 4.5 (r60x) | −1.50 | [−3.04, +0.08] | DIRECTION (r20x −0.99, CI < 0) |
| H4 explosive ∨ event (r60x) | **−2.25** | [−4.00, −0.40] | **HOLDS** |
| H5 quiet fails less | FAIL +3.6 pp | [+0.8, +6.5] | REVERSED |
| H6 uptrend | r20x −0.04 / r60x +0.98 | incl. 0 | REVERSED / DIRECTION |

**1/6 HOLDS: explosive/earnings-day breaks end lower at 60 bars (−2.25 vs other breaks).** Fragile: it rests on the 5 % of
breaks near very large moves (without them −1.30, CI incl. 0) — a tail effect, matching EXPLOSIVE_BREAK_V1 (tail-driven,
fading by era). Candidate for a sealed test on non-A tickers, with that fragility stated up front.
