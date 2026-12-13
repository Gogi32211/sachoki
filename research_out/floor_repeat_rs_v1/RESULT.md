# FLOOR_REPEAT_RS_V1 — 2/2 SUPPORTED, narrowly (seal abbdc935d6da40e2, run 2026-12-14)

## მოკლედ (ქართულად)
**კითხვა.** მომხმარებლის სურათი წესებად: მწვანე დღე შემოწმებულ ფსკერზე + ბოლო 10 ბარში L34 / T9 / L43 მინიმუმ 2-ჯერ + RS შენარჩუნებული 21+ დღე. სჯობს თუ არა ბაზარს (H1) და ამატებს თუ არა რამეს „RS + მწვანე დღე"-ს (H2)?

| | შემთხვევა | 2004-21 | 2004-12 | 2013-21 | ბლოკის ზღვარი | წლები + | 2022-26 (აღწერითი) | ვერდიქტი |
|---|---|---|---|---|---|---|---|---|
| H1 ბაზართან | 155,566 | **+0.43** | +0.23 | +0.64 | +0.04 | 12/18 | +1.64 | SUPPORTED |
| H2 „RS + მწვანე"-სთან | 153,519 | **+0.24** | +0.35 | +0.13 | +0.04 | 14/18 | +0.86 | SUPPORTED |

- **გაიარა, მაგრამ ვიწროდ.** ორივე ბლოკის ზღვარი ნულს ოდნავ სცდება (+0.04). H2-ის მეორე ნახევარი სუსტია (+0.13, ინტერვალი −0.03…+0.30), 2018-21 ბრტყელია (+0.06).
- **რა ატარებს შედეგს** (ერთი პირობის ამოღებით):
  - RS-ის გარეშე სურათი +0.05-ია → RS მთავარი ნაწილია (ეს უკვე გვქონდა).
  - გამეორების გარეშე +0.23 → **გამეორება ამატებს დაახლოებით +0.2-ს**.
  - ფსკერის გარეშე +0.42 და წითელ დღეზე +0.37 → **ფსკერი და მწვანე დღე არაფერს ამატებს.**
- **გამეორების შიგნით L34 და T9 მუშაობს, L43 არა:** მხოლოდ L34 / T9-ით +0.21; როცა გამეორებას L43 სჭირდება, +0.02.
- **გამეორება მხოლოდ ფსკერზე მუშაობს:** ფსკერზე +0.16, ფსკერიდან მოშორებით +0.04.
- **კუდზეა დამოკიდებული** (როგორც ყველა ჩვენი უპირატესობა): მედიანა −1.4, 1 %-იანი კუდების მოჭრით +0.08, 20 საუკეთესო ტიკერის გარეშე +0.10 (შემთხვევითი ნიმუში იმავე ოპერაციით −0.10-ზე ჩადის, ანუ სხვაობა რჩება), 50-ის გარეშე ≈ 0.
- **ცალკე აღებული გამეორების ეფექტი მყიფეა:** იმავე უჯრედებში +0.16, მაგრამ ბლოკის ზღვარი −0.09 და 9 წელი 18-დან.

**დასკვნა.** დალუქული ტესტით სურათი ისტორიულად დადასტურდა, პირველად დღევანდელ დღეს. რეალური შინაარსი ასეთია: RS (ძველი) + L34 / T9-ის გამეორება ფსკერზე მყოფ ძლიერ აქციაში (ახალი, +0.2-ის რიგის, მყიფე). Brain-ის წესი ამით არ იცვლება; შემდეგი ნაბიჯი forward ტესტია.

---

## Details (English)
**Data contract.** check_frame PASS, no warnings; frame-to-lake match 100 %; FULL 194,561 rows (155,566 in the purged decision window), 6,236 tickers, 4,330 days; H2 control-cell coverage 98.8 % (pool 2,056,730 RS + GREEN rows that are not FULL).

| | H1_FULL_vs_MARKET | H2_FULL_vs_RS_GREEN |
|---|---|---|
| first test MINE (bar +0.19) | +0.227 [+0.014, +0.430] | +0.353 [+0.213, +0.494] |
| VERIFY | +0.641 [+0.466, +0.827] | +0.134 [−0.026, +0.296] |
| pooled mean · block bound · day bound | +0.434 · +0.038 · +0.286 | +0.243 · +0.035 · +0.136 |
| years + · max year share | 12/18 · 0.185 | 14/18 · 0.195 |
| eras 2004-07 / 2008-12 / 2013-17 / 2018-21 | +0.87 / **−0.32** / +0.66 / +0.61 | +0.41 / +0.31 / +0.19 / +0.06 |
| HOLDOUT 2022-26 | +1.644 [+1.311, +1.968] | +0.858 [+0.576, +1.134] |
| price bands < $21 / $21-89 / ≥ $89 | +0.81 / +0.40 / −0.05 | −0.20 / +0.34 / +0.54 |
| median · win % · raw mean | −1.50 · 49.7 % · +1.41 % | −1.38 |
| top-20 tickers removed | +0.287 | +0.096 |

**Descriptive, decision window (market excess M).** Alone: GREEN +0.02, FLOOR −0.01, REP +0.12 [+0.10, +0.14], RS +0.34 [+0.29, +0.40]. With RS: RS & GREEN +0.34, RS & FLOOR +0.30, RS & REP +0.41. FULL A2 +0.50 [+0.37, +0.62].

| leave one out (rest true) | arm M | FULL − arm | MINE / VERIFY |
|---|---|---|---|
| red day instead of GREEN | +0.372 | +0.062 [−0.10, +0.22] | +0.08 / +0.04 |
| not at the FLOOR | +0.421 | +0.013 [−0.13, +0.14] | +0.14 / −0.09 |
| no REP | +0.226 | **+0.208 [+0.07, +0.34]** | +0.27 / +0.13 |
| no RS | +0.051 | **+0.383 [+0.21, +0.55]** | −0.04 / +0.75 |

REP with L34 / T9 only (the user's first wording): FULL_LT +0.453 [+0.30, +0.61], HOLDOUT +1.57; vs RS + GREEN not FULL_LT +0.125 [−0.02, +0.27].

**Post-hoc kill audit ([audit.py](audit.py), changes no verdict).**
| check | result |
|---|---|
| H2 trimmed at 1 / 99 % | +0.082 |
| H2 without the top 20 / 50 tickers | +0.096 / −0.042 (placebo, same-size random control rows: +0.013 → −0.095 without its top 20) |
| H2 equal weight per day | +0.177 |
| H2, first bar of an episode only (n 52,986) | +0.216 [+0.065, +0.374], block +0.032, MINE +0.29 / VERIFY +0.15, equal-per-day +0.02 |
| REP vs no REP inside RS + GREEN + FLOOR, same cells | +0.155 [+0.002, +0.305], block −0.094, 9/18 yrs; HOLDOUT +0.437 |
| REP vs no REP inside RS + GREEN, NOT at the floor | +0.040 [−0.02, +0.10] |
| REP through L34 / T9 only vs no REP (at the floor) | +0.205 [+0.03, +0.37], 11/18 |
| REP that needs L43 vs no REP (at the floor) | +0.015 [−0.21, +0.23] |

Reading: both sealed hypotheses pass the pre-registered bar, narrowly. The picture = RS held (known) + repeated L34 / T9 bars while a strong stock sits at its 20-bar floor (new; about +0.2, right-tail, weaker after 2013). FLOOR and GREEN as such add nothing; L43 inside the repetition adds nothing. No live rule changes; a forward read is the next step.

Files: [spec.json](spec.json) · [SPEC.md](SPEC.md) · [features.py](features.py) · [test.py](test.py) → [RESULT.json](RESULT.json), [test.out](test.out) · [audit.py](audit.py) → [audit.json](audit.json).
