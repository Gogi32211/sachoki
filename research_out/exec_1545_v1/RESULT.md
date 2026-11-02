# EXEC_1545_V1 — NEGLIGIBLE: the paper close-entry is executable (seal 7e6c7cd92edbcc92, k = 1)

**Verdict.** The paper rule overstates the result by **+0.015 pp per fire event**. The bootstrap 5-95 % interval is
[−0.000, +0.030], far inside the ±0.25 bar. Half A is +0.006 and half B is +0.022.

**First test.** 93.9 % of P0 trades sit in eligible events (bar 70 %).
- Parity: P0 equals `brain_sim` mode 0 with the B exit on all 146,612 trades.
- Paired set: 265,074 events on 1,197 fire days.

| | trades | fill rate | mean % | median % | win |
|---|---|---|---|---|---|
| P0 paper (green close, buy close) | 137,614 | 51.9 % | 1.938 | 0.203 | 50.5 % |
| P1 decide 15 min before close, MOC | 136,658 | 51.6 % | 1.923 | 0.229 | 50.5 % |
| P1b same decision, buy the 15:45 price | 136,658 | 51.6 % | 1.911 | 0.206 | 50.5 % |

These are raw trade returns, not excess. They measure execution, not edge.

**Agreement (events):**

| case | share | mean gap (pp) |
|---|---|---|
| same day | 45.7 % | 0 |
| neither | 46.3 % | 0 |
| P0 only (missed by P1) | 2.1 % | +1.93 |
| P1 only (false entry) | 1.8 % | −1.09 |
| P1 earlier | 2.1 % | −0.90 |
| P1 later | 2.0 % | +0.61 |

The two policies disagree on about 8 % of events. Their contributions largely cancel out.

**Descriptive.**
- P1b − P0 = −0.021 pp per event: buying at 15:45 instead of the close costs a hair.
- Price bands and setups are in `RESULT.json`.

**Decision it feeds.** The paper books' close entry is honest. A live watcher would be for visibility, not a correction of
the results.

**Caveat.** Live use needs an intraday price before the MOC cutoff (NYSE 15:50 ET).
