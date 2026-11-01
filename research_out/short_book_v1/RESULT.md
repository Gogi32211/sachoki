# SHORT_BOOK_V1 — RESULT (run 2026-11-01, spec b657d0c; first run crashed in the descriptive SI join — dtype bug fixed, T0 identical)

**STOP at T0.** No candidate is a profitable short in MINE: RS2 after all costs S1 −2.94 · S2 −2.86 · S3 −4.08 · S4 −3.49 · S5 −3.64
(baseline random short −3.62). Main tests not judged; tables descriptive.

| short | RS2 MINE / VERIFY / HOLDOUT (% per trade, all costs) | AS2 M / V / H (vs shorting the matched cell) | hard stop % | worst 1 % |
|---|---|---|---|---|
| S1 explosion ≥ +30 %/10 d | −2.94 / −4.12 / **+0.14** | −0.30 / +0.56 / +1.59 | 62 | −27.8 |
| S2 shock without a report | −2.86 / −2.59 / −2.18 | +0.19 / +0.61 / +0.54 | 28 | −23.7 |
| S3 sub-200 rally | −4.08 / −3.36 / −2.01 | +0.33 / +0.59 / +0.63 | 40 | −23.1 |
| S4 failed breakout | −3.49 / −3.51 / −2.79 | +0.14 / +0.04 / −0.18 | 37 | −21.2 |
| S5 post-peak | −3.64 / −4.09 / **+1.12** | −0.65 / +0.30 / +2.45 | 64 | −29.4 |

Reading:
- S2 / S3 are genuinely WORSE stocks than their matched cell (AS2 ≈ +0.5..+0.6 in VERIFY and HOLDOUT) — which is why they work
  as LONG vetoes (⛔ sub-200 gate, E1s) — but that relative edge is far below the ~3.5 % a short costs (drift up, borrow, squeezes).
- Explosion / post-peak shorts are stopped out 62-64 % of the time (+15 % hard stop): the fade is real on average but the path
  kills the short. Positive only in 2022-26 (post-hoc, one era) — a forward-seal candidate at most.
- 2018+ short interest: the LOWEST days-to-cover tercile of S1/S5 is the only positive cell (+0.3 / +1.3) — descriptive.
Conclusion: under this unit the short side is closed for these five effects; they stay as long vetoes.
