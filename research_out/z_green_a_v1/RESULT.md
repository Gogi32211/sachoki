# Z_GREEN_A_V1 — result (seal ac4ba315f16fc136)

**0/2 — NULL.** First test passed (H1 mean +0.62 ≥ +0.19), but neither hypothesis clears its block bound. A green A > 10 candle after a high-A Z bar is not a reversal signal.

| DECIDE 2022-26 (liquid-500, Book exit) | n / days / tickers | mean Δ | median Δ | block bound (α 0.025) | years + | verdict |
|---|---|---|---|---|---|---|
| **H1** green after high-A Z − same-day high-A Z not followed by green | 36,929 / 1,117 / 884 | **+0.62** | −1.83 | **−0.05** | 4/5 | NULL |
| **H2** green after high-A Z − same-day × A-decile green A > 10 without high-A Z | 36,049 / 1,123 / 883 | +0.04 | −2.00 | −0.43 | 2/5 | NULL |
| DESC 2018-21 (A in-sample): H1 / H2 | 25,026 / 24,178 | +0.005 / +0.001 | | −0.58 / −0.60 | 2/4 · 3/4 | — |

Raw and fixed-horizon view (DECIDE 2022-26):

| | Book raw mean / median | vs liquid-500 | h10 raw | h20 raw mean / median / up % | low held 20 bars |
|---|---|---|---|---|---|
| arm: high-A Z → green A > 10 | +1.70 / −0.39 | +0.28 (bound −0.20) | +0.23 | +0.84 / +0.48 / 52.3 | 27.1 % |
| c1: high-A Z → not green | +1.62 / −0.30 | +0.02 | **+0.44** | **+1.08** / +0.62 / 52.8 | 11.0 % |
| c2: green A > 10, no high-A Z before | +1.15 / −1.14 | +0.22 | −0.00 | +0.60 / +0.19 / 50.9 | 27.3 % |
| all liquid-500 bars | | | | | 20.6 % |

Notes:
- **The green day does not help over 5-20 days:** at fixed horizons the stocks that stayed red did as well or better (h20 +1.08 vs +0.84; 2018-21 +1.39 vs +1.29) — the short-term reversal of a down day. H1's Book +0.62 comes from the trailing-stop tail (median −1.83), it is zero in 2018-21 and its bound is below 0.
- **"Low held" is mechanical:** a green bar closes far above its low, a red bar near it. The arm holds its two-bar low as often as any green A > 10 bar (27.1 vs 27.3 %); the high-A Z adds nothing (= H2).
- A > 10 on the green bar hardly filters (≈ 94 % of green bars after a high-A Z already have it).
- Descriptive leads, post-hoc only (a new forward seal could test them, nothing more): H1 with the control on the same previous Z code +0.59 (bound +0.045; 2018-21 −0.08); A(t−1) ≥ 40 +2.10 (n 297; 2018-21 +0.03); SPY below its 200-day +1.21 (2022-26); Z2G +1.10 in 2022-26 but −0.41 in 2018-21. Years H1: 2018 −0.45, 2019 +0.28, 2020 −0.25, 2021 +0.95, 2022 −0.37, 2023 +0.19, 2024 +0.88, 2025 +1.62, 2026 +1.11.
- Bands 2022-26 (H1): < $21 +0.53 (median −4.85), $21-89 +0.81, ≥ $89 +0.51.
