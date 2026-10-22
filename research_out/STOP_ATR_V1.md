# STOP_ATR_V1 — an ATR-scaled entry stop for high-ATR book entries?

Sealed 2026-10-22, seal `3aeb7f165aa4486b`, k = 3. Code, spec and `out.txt` are in `research_out/stop_atr_v1/`.

- **Population.** Same as EXIT_HIGHVOL_V1: 26,531 book edge fires with ATR ≥ 6 %.
- **What changes.** Only the initial stop, set to clip(m × ATR %, 15 %, 45 %). The trail and the 60 bars are unchanged.
- **Note on the "stopped" column.** It had a threshold bug; I fixed it and re-ran the deterministic script, and the registered numbers did not change.

## Levels

| | stop (median) | stopped | mean | median | win | p5 | p95 | mean R |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| MINE BOOK −15 % | 15.0 % | 74 % | −4.77 | −15.15 | 22 % | −16.2 | +45.0 | −0.318 |
| MINE S3 (3 ATR) | 22.8 % | 56 % | −6.89 | −19.39 | 31 % | −37.4 | +49.7 | −0.259 |
| MINE S4 (4 ATR) | 30.4 % | 41 % | −7.36 | −16.71 | 34 % | −45.1 | +51.2 | −0.215 |
| VERIFY BOOK | 15.0 % | 64 % | +3.67 | −15.15 | 32 % | −16.6 | +74.6 | +0.245 |
| VERIFY S3 | 22.6 % | 44 % | +4.53 | −11.56 | 42 % | −40.3 | +82.5 | +0.223 |
| VERIFY S4 | 30.1 % | 30 % | +5.29 | −4.34 | 46 % | −45.1 | +84.2 | +0.189 |

## Verdict: 0 / 3

Paired Δ is the variant minus BOOK, at the same position size.

| | MINE Δ | VERIFY Δ (CI) | worst year: variant vs book | verdict |
|---|---:|---|---|---|
| S2 | −1.05 | −0.40 [−0.80, −0.01] | −14.7 vs −12.0 | NULL |
| S3 | −2.12 | +0.86 [+0.04, +1.80] | −19.5 vs −12.0 | NULL |
| S4 | −2.59 | **+1.62 [+0.52, +2.83]** | **−23.6 vs −12.0** | NULL |

## What it says

- **A wider stop is a regime bet.** In the 2024-26 bull it keeps more trades alive: S4 cuts stop-outs from 64 % to 30 %, raises the win rate from 32 % to 46 %, and adds +1.6 pp at the same size. In 2021-23 it loses −2.6 pp, and the worst year (2021) doubles from −12 % to −24 %.
- **Per unit of risk it does not help in the bull.** In VERIFY, mean R goes from +0.245 to +0.189 for S4, so equal-risk sizing would be smaller and earn less. In MINE, R is less negative (−0.318 → −0.215) because the losses come from many small stop-outs, but every trade there still loses on average.
- **The bands do not offer a safe niche.** ATR 12 %+ is negative under every stop, at −3.6 to −4.3 vs BOOK. ATR 6-12 % gains +1.4 to +2.4 at the same size in VERIFY, but with the same bull-only caveat.
- **High-ATR book entries are mostly a 2024-26 phenomenon.** Their level is −4.8 in MINE and +3.7 in VERIFY. No stop or exit geometry fixes the regime dependence; it only moves where the loss lands.

## Expectation check

| expectation | result |
|---|---|
| VERIFY Δ positive | ✔ (S3, S4) |
| MINE and 2022 worse | ✔ (worst year 2021) |
| NULL on the worst-year rule | ✔ |
| R no better | ✔ in VERIFY |

## Consequence

- **No change.** The book's −15 % stop and the ATR trail stay.
- **What the high-ATR study series actually found.** It is not an exit problem. High-ATR book entries are a bull-regime trade: they pay in 2024-26 and lose in 2021-23 under any stop.
- **Sizing these names.** A smaller position is the honest lever, not a different stop.
