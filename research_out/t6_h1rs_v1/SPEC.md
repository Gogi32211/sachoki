# T6_H1RS_V1 — T*→T6 split by the 1H session (first / last hour) and by SPY-RS · SEALED 2026-10-31

User 2026-10-31: after a 6-case look (3 good / 3 bad T6, picked with hindsight) → "ki, gegma dawere orivეze" → plan → "ki, daamtkice da daiwye". Committed before any outcome. The ideas come from 6 hand-picked cases: shrinkage is expected.

**Frame.** Protocol v2.1 Book21 (2004-01-02..2026-10-28), trail_v2, entry open t+1 + 15 bp (the whole 1H session of t is known), A2 = excess vs date × price band × ATR quintile.
**E** = Book21-eligible bar with a usable 1D code (stitched DB, rows_of("sym"), shape check) = T6 and previous bar's code T*.

**(a) 1H session — H1, H2.** 1H bars: data/studio_1h.duckdb (2021-07 → today). For each (ticker, day): first and last 1H bar of the regular session and their code (t_sig, else z_sig). Joined to Book21 with rows_of("sym", ticker, day), used only if |first 1H open / 1D open − 1| < 1 % and |last 1H close / 1D close − 1| < 1 %.
Windows (purged in_window): MINE 2021-07-02..2023-12-29 · VERIFY 2024-01-02..2026-10-28. No HOLDOUT (short data).
- H1 (booster): Δ1 = A2[E & first-1H = T6] − A2[E & first-1H ≠ T6].
- H2 (veto, side −1): Δ2 = A2[E & last-1H code Z*] − A2[E & last-1H code not Z*].
**(b) RS — H3.** RS_t = close/SPY > EWM(span 200, min_periods 120) of the ratio, per chain (the app's anat_hl formula). SPY = hist DB ≤ 2021 chained to prod DB ≥ 2022 by returns. Windows: MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, once).
- H3 (booster): Δ3 = A2[E & RS] − A2[E & ¬RS]; additionally A2[E & RS] − A2[U & RS] > 0 on MINE ∪ VERIFY (T6 adds over RS alone; point).

**Deciding first test (MINE).** Per hypothesis: H1/H3 stop if Δ < +0.3; H2 stops if Δ > −0.3.

**Verdict** (k = 3, α = 0.05/3, contrast block bootstrap over event days, mean block 20; plain day bootstrap reported):
SUPPORTED = side·Δ ≥ 0.5 on MINE ∪ VERIFY · side·bound > 0 · side·Δ > 0 in MINE and in VERIFY · years with side·Δ > 0 ≥ 4/6 (a) or ≥ 12/18 (b) · max year share ≤ 0.25 · ≥ 100 days and ≥ 100 tickers per arm (a) / ≥ 200 days (b) · for H3 also the RS-alone condition. WEAK = side·Δ ≥ 0.3 and the day bound on the right side of 0. Else NULL.

**Controls / descriptive.** first-1H = T6 on 1D days that are NOT T6 (A2 vs all bars) · H2 inside 1D CLV terciles (is "last hour Z" just a weak 1D close?) · all bars RS vs ¬RS · price bands $5-21 / $21-89 / ≥ $89 · yearly · 1H coverage of E.
**Consequence:** none automatic.
