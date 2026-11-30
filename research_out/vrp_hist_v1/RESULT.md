# VRP_HIST_V1 — RESULT (seal c72f8fca819cad0d)

**Verdict.** H1 FAIL, but reversed. H2 is STOPPED (descriptively WEAK, negative). H3 NULL.

**Data.**
- 163,221 ticker-days on 480 names, 2024-11 → 2026-07-20.
- With the historical IV the app thresholds gave COMPLACENT 28.4 % and EVENT 0.5 % of rows.
- So the pre-registered fallback applied: same-day VRP quintiles (q1 = COMPLACENT, q5 = EVENT).

| Test | MINE | VERIFY | Pooled | Block bound | Verdict |
|---|---|---|---|---|---|
| H1 vol expansion after COMPLACENT (pp) | −10.0 | −10.6 | **−10.3** | −11.8 | FAIL — the opposite: vol **contracts** |
| H1 mirror: EVENT − BALANCED vol (pp) | | | **+11.8** | | high VRP → vol expands |
| H2 COMPLACENT h20 return | −0.03 | −0.98 | −0.50 | +0.47 | STOPPED (descriptive WEAK) |
| H3 EVENT h20 return (veto side) | +0.89 | +0.35 | +0.63 | +1.45 | NULL (positive, not a veto) |

**Reading.**
- Realised vol moves toward the options' implied vol. This holds inside day × ATR-quintile cells, so it is not just ATR's own mean reversion.
- Low VRP means recent realised vol is high relative to IV, and it fades.
- High VRP means the options price a move, and realised vol rises.
- **The ⚖️ tooltip line "COMPLACENT often precedes a volatility expansion" is wrong.**
- Book60 contrast (descriptive): COMPLACENT −0.90, EVENT −0.14.
- Price bands: COMPLACENT is +1.46 below $21 but −0.90 at ≥ $89. The effect is not uniform.

**Caveat.**
- The historical IV is from EOD traded calls, so it is not identical to the app's snapshot IV.
- The direction of the vol result does not depend on the threshold (it uses quintiles).
