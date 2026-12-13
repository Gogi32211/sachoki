# LOW_MARK_V1 — FIRST TEST: both arms pass the point threshold, but they are fragile; a forward is underpowered (2026-12-13; not sealed)

## მოკლედ (ქართულად)
**კითხვა.** დადასტურებულ ძირზე (ყიდვა მე-4 დღეს) ნიშანი პირველ 3 დღეში რამეს მატებს თუ არა იმავე ნიშანს ძირის გარეშე? შედარება იმავე დღეს, ATR-სა და ფასის ზოლში. ზღვარი +0.19.

| | T11/T12 | L43 |
|---|---|---|
| ძირის დამატება, 2004-21 | **+0.22** (95 %: −0.51…+0.99) | **+0.47** (95 %: **+0.04**…+0.92) |
| ეპოქებით | +0.48 / +0.03 / **−0.30** | +0.31 / +0.60 / **+0.70** |
| დადებითი წლები | 11/18 | 13/18 |
| თუ ყველა დღეს თანაბარი წონა აქვს | **−0.27** | **−0.01** |
| ძირები ნიშნით: ბაზართან / R / მოგებიანი | +0.47 / +0.27R / 30 % | +0.49 / +0.21R / 30 % |

ყველა დადასტურებული ძირი: ბაზართან +0.11, +0.08R.

- **ფორმალურად ორივემ გაიარა** (წერტილი ≥ +0.19), მაგრამ:
  - **T11/T12 მყიფეა.** 2013-21-ში ≈ 0, 2022-26-ში უარყოფითი, დღეების თანაბარი წონით −0.27.
  - **L43 უფრო მყარია.** ინტერვალი 0-ზე მაღლაა, სამივე ეპოქა დადებითია, 13/18 წელი. მაგრამ დღეების თანაბარი წონით ≈ 0: ეფექტი იმ დღეებზე ცხოვრობს, როცა ბევრი აქცია ერთად ძირზეა (მოვლენების 35 % ყველაზე „მძიმე“ 5 % დღეზე მოდის, ბაზრის საერთო ვარდნის შემდეგ).
- **forward ვერაფერს დაამტკიცებს.**
  - L43-ის ძირები წელიწადში ≈ 600-ია.
  - ისტორიული ცდომილებიდან 1 წლის MDE ≈ 2.4, 2 წლის ≈ 1.7, 3 წლის ≈ 1.4 (ბაზართან).
  - ეფექტი +0.47-ია, ამიტომ 2 წლის forward-ის სიმძლავრე ≈ 17 %. ის ნიშნის შემოწმებაზე მეტს ვერ მოგვცემს.

---

## Details (English)
- **Files:** [first_test.py](first_test.py) → [first_test.json](first_test.json).
- **Events:** IGNITION_MAP_V1 confirmed lows. The mark must be present in D−2 … D (= t+1 … t+3).
- **No-low control:** ok rows with the mark in their last 3 bars, not within ±10 bars of a low decision row. T11/T12: 197,364 rows; L43: 337,820.
- **Cells:** date × ATR quintile × price band, ≥ 3 control rows.
- **CI:** day-cluster bootstrap of the event-weighted mean, 2,000 draws.

| arm | window | n | interaction M | 95 % CI | equal / day | top-5 % days share |
|---|---|---|---|---|---|---|
| T11/T12 | 2004-21 | 6,632 | +0.221 | [−0.505, +0.987] | −0.267 | 40 % |
| T11/T12 | 2022-26 | 1,735 | −0.303 | | −0.483 | |
| L43 | 2004-21 | 12,229 | +0.471 | [+0.041, +0.916] | −0.007 | 35 % |
| L43 | 2022-26 | 2,927 | +0.695 | [−0.33, +1.75] | +0.485 | |

**Within lows** (mark vs no mark, same cells):
- T11/T12: M +0.379 (by era +0.56 / +0.50 / −0.07), R +0.119;
- L43: M +0.385 (by era +0.26 / +0.30 / +0.73), R +0.054;
- both marks: n 7,331, M +0.61, R +0.34.

**Power (from the 2004-21 bootstrap, SE ≈ 0.225 over 18 years):**
- SE ≈ 0.95 at 1 year, 0.67 at 2 years, 0.55 at 3 years;
- MDE (one-sided 5 %, 80 %) ≈ 2.4 / 1.7 / 1.4;
- P(confirm +0.47 at 2 years) ≈ 17 %.

**Status.** Per the pre-stated rule neither arm STOPs. Whether to seal a sign-check forward (L43) or record WATCH is the user's decision.
