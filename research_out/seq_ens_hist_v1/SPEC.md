# SEQ_ENS_HIST_V1 — do the Superchart SEQ / ENS chips work out of sample? (sealed 2026-11-02)

User 2026-11-02: "es SEQ / ENS / CONF gazomili gvaqvs? edged gamodgeba?" → "shevamowmot".
CONF already failed on 20 years (CONF_HIST_V1, 0/3). SEQ (⤴/⤵ chip, `seq_ctx`) and ENS (`seq_ens`) come from the frozen
`backend/buyseq_context.json` table (as_of 2026-07-20; cells selected on 2024-26 by fwd-20 up %). They were never tested out of sample.

1. **Question.** Do ⤴ bars beat ⤵ bars on the Book outcome on 2004-2021, which the table never saw?
2. **Deciding first test.** If the MINE (2004-12) Δ for a hypothesis is < +0.25 pp → STOP for that hypothesis.
3. **Hypotheses (k = 2, α = 0.025 one-sided).**
   - H1 SEQ: A2(⤴) − A2(⤵), with 🎲 tail chips excluded.
   - H2 ENS: A2(ENS up) − A2(ENS down).
4. **Controls.**
   - A2 is already excess over the same-day × price band × ATR-quintile opportunity set (ATR-matched).
   - Each arm is also reported against all bars.
   - The chip's own metric (fwd-20 up-rate) is reported descriptively, so a "right on up %, wrong on payoff" outcome is visible.
5. **Bar.** SUPPORTED requires all of:
   - pooled Δ ≥ +0.5;
   - block bound > 0;
   - MINE > 0 and VERIFY > 0;
   - ≥ 12/18 years positive;
   - year share ≤ 25 %;
   - ≥ 200 days and ≥ 100 tickers.

   WEAK = Δ ≥ +0.3 and day bound > 0. Otherwise NULL.

**Limitation.** On 2004-21 only the `anyb` and `lh` (red-L34) signal keys can be rebuilt. Live bars that also carry rev/brk/h4/… may get a
different winner chip. Most chips the row shows come from `anyb` (3,158 of the table's rules).

**Parity.** The vectorised lookup must match `buyseq_context.lookup` / `lookup_ensemble` on a 5,000-bar sample (≥ 99.9 %), or the run aborts.
