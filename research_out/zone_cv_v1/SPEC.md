# ZONE_CV_V1 — sealed ticker-holdout test (2026-11-10)

## Hypotheses (k = 2, α = 0.025)

Both are measured on the first bar after a 🏛 TR range that carries an SOS→ / SOW→ exit. Book60 market-excess, entry next open.

- **A (veto, −):** a two-sided exit bar (▽ and △ 🤝 tiers both on) does worse than ordinary exits with the same direction × range type × year.
  - SUPPORTED needs all of: Δ ≤ −0.19, block bound < 0, ≥ 150 events, ≥ 100 days.
- **B (booster, +):** an UP exit from an accumulation range (range after a fall) with ≥ 3 two-sided bars inside does better than UP exits from such ranges with 0 two-sided bars (same year).
  - Fewer than 60 events → INCONCLUSIVE.
  - Otherwise SUPPORTED needs Δ ≥ +0.19 and block bound > 0.

## Data

- **Tickers:** 900 holdout names (`holdout.json`), none of them in the 311 names where the hints were found.
- **Window:** 2022-01..2026-08.
- **Frozen 🤝:** code and map.
- **🏛 TR:** today's backend code (sha recorded).
- **Bars:** `fetch.py` pulls bar_signals with bars=1250, trimmed to the needed fields. Outcome-free.

## Honesty

- This is the same era as the discovery, so shared market regime is not removed.
- Holdout names are current listings (survivors).
- The discovery numbers:

  | hint | mean | median | n |
  |---|---|---|---|
  | A (two-sided exit) | −3.1 / −2.1 | −10.9 / −5.7 | 46 / 90 |
  | B (accumulation range) | +10.2 | +1.7 | 24 |

  For B, ranges after a rise gave the opposite sign.

## Next

- **SUPPORTED:** a forward seal on all 1,211 names, proposed to the user.
- **NULL:** the 🤝 tooltip says the hint did not hold.
