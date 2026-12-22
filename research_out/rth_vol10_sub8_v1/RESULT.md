# RTH_VOL10_SUB8_V1: 0/2, both STOP at the pre-registered first test (seal e32e1d4c4d38e014)

Universe: as-traded close $0.50–8, 20-day $-volume ≥ $1M. Cost is 0.5 % per side. A3 is matched on date × price band (<$1 / 1–3 / 3–8) × ATR quintile × $-volume quintile.

| test | MINE 22-24 | VERIFY 25 | HOLDOUT 26 | pooled | raw mean | raw median | up % | verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| H1 RTH ≥ 10× (booster) | −0.04 | −3.59 | −0.08 | −1.02 | −4.24 | −15.5 | 14.0 | STOP |
| H2 AH-dependent V×10 (veto) | **+4.99** | −7.28 | −6.07 | −2.86 | −6.16 | −15.5 | 13.5 | STOP |

## Notes
- **Hard stop dominates.** In this universe the median trade hits the 15 % hard stop (−15.5 after costs). For the whole pool the raw mean is −0.58 and 26.8 % of trades are up. After a ≥ 10× RTH day, only 14 % are up.
- **Cost and the bad-print guard do not change the picture:**

  | run | RTH10 A3 | RTH10 raw mean |
  |---|---:|---:|
  | 0.15 % per side | −0.98 | −3.55 |
  | no bad-print guard | −0.81 | −4.16 |
- **H2 is labelled POST-HOC.** It was negative in 2024 (−6.0), 2025 (−7.3) and 2026 (−6.1). It failed only on 2023 (+11.5, a tail). Pooled it is −2.86, but the block bound is +1.76, so not significant. This can only become a NEW forward test.
- **Join rate:** 71.5 % (2022) up to 90.6 % (2026). The early years lean toward survivors.
