# VOL7_SPIKE_VETO_V1 — is an extreme volume spike (M6 / MR+) a veto? (sealed 2026-11-03, k = 2, side −)

**Origin, post-hoc.** VOL7_SEQ15_V1 found fewer +15 % hits on 2004-21 in both windows: M6 −4.1 / −4.9 pp and consensus MR+
−7.2 / −7.5 pp. The earlier A2 ladder had clean M6 at +0.12, so the two measures disagree. 2004-21 has been SEEN, and the
**confirmation runs on 2022-26** from production VOL7 (`data/vol7_signals.parquet`, which agrees 99.8 % with the 20-year store).

**Hypotheses.**
- **H1:** MR level M6, volume ≥ 5 × median20.
- **H2:** consensus MR+, MR level − σ level ≥ 2.

**Two outcomes, both required for a veto:**
- **HIT lift:** +15 % before −15 % within 60 bars, minus the date × band × ATR-quintile cell;
- **A2:** the Book exit.

The universe needs ATR ≤ 10 %. Ended series are kept (v2.1).

**First test.** In 2022-23, HIT lift > −1 pp → STOP.

**Bar.**
- **VETO_SUPPORTED:**
  - HIT ≤ −2 pp, with a block bound < 0 and both halves < 0;
  - A2 ≤ −0.5, with a block bound < 0 and both halves < 0;
  - ≥ 3 of 5 years with A2 < 0;
  - ≥ 200 days and ≥ 100 tickers.
- **HIT_ONLY:** only the HIT part holds. The stock moves less often, but the trade is not worse.
- **WEAK:** A2 ≤ −0.3 and a day bound < 0.
