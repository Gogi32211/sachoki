# DELIST_V1 — how series ends affect our measuring unit (audit + impact, no new outcome claim)

User 2026-10-30: "delisting aqciebze midgoma Sevcvalot torem martla gvirevs analizs" → plan approved "ki".

**1. Audit** (bars_hist_2026: 22,325 series built purely by symbol, a new series after a gap of more than 10 sessions).

| how a series ends | series |
|---|---|
| still active | 6,280 |
| rename | 1,692 |
| pinned / deal-like (last 20 bars within 3 %) | 4,292 |
| distress-like (last close < $1 or −50 % in the last 20 bars) | 1,799 |
| other end | 8,262 |

- Renames are found two ways. By SEC CIK through the Massive reference list: 1,270. By price + volume continuity on the next session: 629 links, with the false-match control at 100 (≈ 16 % false). Where both methods fire they agree 93 % of the time. FB → META~1 is caught.
- Book2's "61 bars ahead" rule drops 1.5 % of liquid bars (otherwise-eligible signals inside the last 60 bars of an ended series).

**2. Impact.**
- NEW = those bars become eligible and exit at the last known close. NEW_HC additionally takes −30 pp on distress trades still open at the end.
- The cell means are recomputed for each version.
- **+215,301 eligible bars (+1.5 %).**

| added bars by end type | n | mean R2 | median R2 | A2 |
|---|---|---|---|---|
| pinned / deal-like | 81,031 | +4.07 | +0.32 | +3.18 |
| other end | 101,028 | +1.43 | +0.60 | +0.90 |
| rename | 31,410 | +1.54 | −0.17 | +0.64 |
| distress-like | 1,832 | −25.1 | −15.2 | −22.7 |

- Distress ends are almost all already illiquid (< $8) before they end, so very few signal bars are lost to them. The excluded set was mostly **deals and other exits that paid**.
- So the old rule biased results slightly **down**, not up.

**Effect on results** (A2, OLD → NEW; NEW_HC is identical to within 0.003):

| result | 2004-12 | 2013-21 | 2022-26 |
|---|---|---|---|
| opportunity-set mean R2 | +0.52 → +0.54 | +1.13 → +1.15 | +0.09 → +0.11 |
| edge core (RS / DR / Coil-Floor) | +0.41 → +0.43 | +0.47 → +0.49 | — |
| edge book, all setups | +0.12 → +0.12 | −0.02 → −0.01 | — |
| E1 | — | +1.45 → +1.42 | +1.44 → +1.43 |
| CONF20 bottom decile | −0.82 → −0.85 | −0.80 → −0.83 | −0.38 → −0.41 |

**Reading.**
- Our measuring unit was not distorted by delistings: every result moves by ≤ 0.03 pp. No past verdict changes.
- The external study's −100 % valuation of unresolved positions is what moved its raw net returns. Its matched excess, like ours, is unaffected.
- Not done (minor): physically stitching renamed series (RSI / ATR / EMA warm-up restarts after a rename; FB → META).
- Decision for the user: adopt NEW as Protocol v2.1 going forward (more complete and costless), or keep v2 as is.
