# LOW_RS_AGE_V1 — FIRST TEST = STOP (2026-12-13; not sealed, no forward)

## მოკლედ (ქართულად)
- **კითხვა.** დადასტურებულ ძირზე ყიდვა (11-დღიანი დაბალი close, შემდეგ 3 დღე დაბლა არ დაიხურა, ყიდვა მე-4 დღეს) RS-ის 21-60 დღიან შენარჩუნებასთან ერთად რამეს მატებს თუ არა უკვე ცნობილ RS-ასაკის ეფექტს (RS_AGE_V1, Brain-ში ცოცხლად მუშაობს)?
- **პასუხი: არა.** „ძირი + RS 21-60“ vs „RS 21-60 ძირის გარეშე“ იმავე დღეს, ATR-სა და ფასის ზოლში:
  - 2004-21: **−0.08** (95 %: −0.37…+0.20), 10/18 წელი;
  - 2022-26: −0.11.
  
  წინასწარ დაწესებული ზღვარი +0.19 იყო, ამიტომ **STOP**. forward არ დაიხურა.
- **რას ნიშნავს.** ძირზე ყიდვა RS-იან აქციაში უბრალოდ RS-იანი აქციის ყიდვას არ სჯობს, ცოტათი უარესიც კია. ძირების შიგნით RS 21-60 ახალ ან გატეხილ RS-ს +0.63-ით სჯობს (ეპოქებში −0.03 / +0.91 / +1.21), მაგრამ ეს თვითონ RS-ასაკის ეფექტია, რომელიც უკვე ვიცით და Brain-ში მუშაობს. stop-იან ვაჭრობაში R-ის სხვაობა ≈ 0-ია (+0.03).

## Details (English)
- **Script / output:** [first_test.py](first_test.py) → [first_test.json](first_test.json).
- **Data:** the historical data was already seen by IGNITION_MAP_V1, so this is descriptive and decides only whether to seal a forward.
- **RS age:** consecutive lake days with C:rs == 1, read at the decision row; Book21 → lake match 100 %.

| event group (RS age at D) | n | Book M2 | stop-trade R | win |
|---|---|---|---|---|
| RS 21-60 | 56,926 | +0.651 | +0.124 | 34.7 % |
| fresh 1-20 | 59,922 | +0.260 | +0.081 | 38.4 % |
| RS > 60 | 99,222 | +0.466 | +0.107 | 34.4 % |
| broken | 313,077 | −0.137 | +0.065 | 32.3 % |

- **Interaction** (low ∧ RS21-60 − no-low RS21-60). Cells = date × ATR quintile × price band, ≥ 3 no-low rows. No-low = ok rows with age 21-60 not within ±10 bars of a low decision day (683,298 rows).

  | window | n | days | interaction M | 95 % CI | by era |
  |---|---|---|---|---|---|
  | 2004-21 | 38,655 | 3,609 | **−0.083** | [−0.372, +0.197] | −0.03 / −0.13 |
  | 2022-26 | | | −0.112 | [−0.68, +0.52] | |

  A2 gives the same value. **STOP** (< +0.19).

  The CI was corrected the same day to a day-cluster bootstrap of the event-weighted mean (the first version resampled per-day means). Equal weight per day gives −0.37 (2004-21).
- **Within lows, same cells (descriptive):**
  - RS21-60 vs fresh-or-broken: M +0.629 (by era −0.025 / +0.906 / +1.205);
  - R +0.031 (by era +0.015 / +0.007 / +0.105).
- **Power inputs (not needed after the STOP):** about 2,475 RS21-60 lows per year, sd of event M 16.8.
