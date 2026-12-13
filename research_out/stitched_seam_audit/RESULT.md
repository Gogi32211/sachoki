# STITCHED_SEAM_AUDIT — 20-წლიანი ფრეიმის ნაკერები (2026-12-13, მხოლოდ კითხვა, არაფერი შეცვლილა)

## მოკლედ (ქართულად)

- **20-წლიან ფრეიმში ორი სახის პრობლემაა, რომელსაც Book21-ის „ცუდი ბარის“ დაცვა ვერ იჭერს.**
  1. **ერთდღიანი ცუდი close.** 164 ბარია, აქედან 86 ერთ დღეს, 2007-06-13-ზე: close დაახლოებით 9.3×-ით მაღალია, მეორე დღეს ნორმაშია. მაგალითად SIRI: 255.5 ნაცვლად 27.6. არსებული დაცვა მხოლოდ open / high / low-ს ამოწმებს, ამიტომ 164-დან მხოლოდ 2 დაიჭირა.
  2. **მუდმივი ნახტომი (ნაკერი).** 398 ბარია: 31 სპლიტი ჩანაწერში არის, მაგრამ ფასი დარეგულირებული არ არის; 367 ჩანაწერში არ არის. ესენია სპლიტი ძველი სიმბოლოთი, spin-off, ADR-ის თანაფარდობის ცვლილება, შერწყმა, და 6 ნაკერი 2022-01-03-ზე (hist→prod საზღვარი). ცნობილი შემთხვევებიდან ოთხივე სწორად კლასიფიცირდა: HTZ 2016, CZR 2020, PLD 2011 და SIRI 2007.
- **რამდენ ვაჭრობას ეხება.** Book21-ის ვაჭრობის ფანჯარაში ასეთი ბარი 10,707 სტრიქონს აქვს 14.3 მლნ-დან (0.075 %), ლიკვიდურ 500-ში 2,922-ს 2.83 მლნ-დან (0.10 %). ამ სტრიქონების შედეგი ყალბია:
  - ქვემოთ ნაკერი: −43 % საშუალოდ;
  - ზემოთ ნაკერი: +77 %.
- **საშუალოზე გავლენა მცირეა.** ლიკვიდური 500-ის უპირობო M2 +0.275-დან +0.296-მდე იზრდება (+0.02 პპ), ყველა სტრიქონზე +0.01 პპ-ით. დაბინძურება ძირითადად 2004-08 წლებშია. დაბალი სიხშირის სიგნალზე, ან კუდზე დამოკიდებულ შედეგზე, ერთმა ასეთმა სტრიქონმა შეიძლება დიდი გავლენა იქონიოს: HTZ-მა ტოპ გაქცევების სიას +426 % „მისცა“.
- **შეთავაზება (არ არის გამოყენებული):** Book21-ის დაცვაში დაემატოს
  - ცუდი close-ის შემოწმება;
  - ნაკერების სია ([repair_proposal.csv](repair_proposal.csv)).
  
  ეს გამოთვლის ერთეულს ცვლის, ამიტომ შენი ✅ სჭირდება (პროტოკოლის ცვლილება A2). ფასების გადათვლას (repair) ახლა არ ვურჩევ.

---

## Details (English)

**Frame.** /Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet, 32,689,523 rows, read through Book21
(2004-01-02 … 2026-10-28; 14,331,216 ok rows; 2,829,527 liquid-500 rows = PIT top 500 of ok rows by close × avg_vol_20d).
Script: [audit.py](audit.py) (read-only). Outputs: [seams.csv](seams.csv) (all 9,438 candidates with measures),
[repair_proposal.csv](repair_proposal.csv) (the 574 non-REAL rows), [RESULT.json](RESULT.json).

### 1. Candidates
Same chain, |ln(c/pc)| ≥ ln 1.5 and |ln(o/pc)| ≥ ln 1.4 (the open is already on the new level): **9,438 bars** (4,015 at ≥ 2× / ≤ 0.5×).

### 2. Classes (first that applies)
| class | rule | all | liquid | ≥ 2× |
|---|---|---|---|---|
| SPLIT_RECORDED | Massive split record (raw symbol) within ±5 calendar days, c/pc ≈ k = from/to | 31 | 12 | 25 |
| BADPRINT | one-day outlier: the bar before (or this bar) is ≥ 1.5× off and the next bar is back within 25 % of the level before it, on normal share volume (≤ 3× the 10-bar median) | 176 (164 bad bars) | 67 | 91 |
| STITCH | series / raw symbol changes at the jump, or > 90 days since the previous bar | **0** | 0 | 0 |
| BASIS_PROBABLE | DOWN: jump-day $vol ≤ 2× the 10-bar median, 10-bar $vol after within ⅓-3×, day % range ≤ 2× normal. UP: $vol ≤ 3×, after within ⅓-3×, not back within 25 % in 20 bars | 367 | 185 | 150 |
| REAL | everything else (news: the median REAL up-jump has 389× the dollar volume) | 8,864 | 3,750 | 3,749 |

- **STITCH = 0.** The rename stitching (delist_v1) introduced no jumps ≥ 1.5×.
- **The 2007-06-13 vendor day.** 86 of the 164 bad bars are on this one day: the close is about 9.3× the true price, while open / high / low are normal.
  The existing hbook guard flags o / l / h only. It caught **2 of 164** bad bars (it flags 1,842 bars in total).
- **How the BASIS_PROBABLE rules were set.** They were tuned after looking at the cases:
  - the first pass (money flat only) labelled the 2020-03-09 oil crash as seams, so the range test was added for down jumps;
  - the second pass labelled the CZR~1 and PLD mergers as REAL, so the up rule now uses $vol + no revert.
  
  It is a classifier, not a measured claim.
- **Eyeball of the 40 largest liquid level seams.** Most are identifiable corporate actions:
  - splits missing from the record under the old symbol: PCU 2006/2008 (→ SCCO), FRO 2016, RSO 2015;
  - spin-offs: WEN 2006, NRF 2014, MSG 2015, HTZ 2016 (with a 1:5 reverse split);
  - ADR ratio changes: RTP 2010, VIP 2007;
  - mergers / symbol takeovers: CZR~1 2020, PLD 2011, TIVO 2016, TCB 2019;
  - six reverse-split penny names at the hist→prod boundary 2022-01-03 (SXTC ×103, OMEX, HCTI, ENLV~1, IPW~2, …; forward-split names such as NVDA / AMZN are continuous there).
  
  A few real moves slip in, e.g. SBET 2025-06-13 (crash after a spike) and C 2008-11-24 (bailout day).
- **Not covered.** Corporate actions smaller than 1.5× (5:4 splits, small spin-offs) are below the threshold.

### 3. Exposure of Book21 rows
A trade is contaminated when a level seam falls at t+2 … t+61 (the entry is the t+1 open) or a bad print falls at t … t+61
(the same window as the existing guard).

| | ok rows | liquid-500 rows |
|---|---|---|
| rows | 14,331,216 | 2,829,527 |
| contaminated (share) | 10,707 (0.075 %) | 2,922 (0.103 %) |
| level seam / bad print | 8,869 / 2,060 | 2,721 / 201 |
| bad print ON the signal bar t | 56 | 9 |
| seam inside the 60-bar feature look-back | 9,768 | 2,621 |
| M2 mean: all → clean | −0.000 → +0.010 | +0.275 → +0.296 |
| A2 mean: all → clean | 0.000 → +0.010 | +0.251 → +0.270 |
| contaminated M2: mean / median | −13.5 / −26.2 | −19.2 / −42.0 |
| up seam: n, mean | 1,486, +79.0 | 531, +76.9 |
| down seam: n, mean | 7,383, −36.3 | 2,190, −43.1 |
| bad print: n, mean | 1,838, +3.6 | 201, −12.8 |

**Contaminated liquid-500 rows by year.**

| years | rows |
|---|---|
| 2004 | 350 |
| 2005 | 225 |
| 2006 | 442 |
| 2007 | 582 |
| 2008 | 371 |
| 2009-12 | 599 |
| 2014-17 | 246 |
| 2020-25 | 107 |

Liquid level seams by era: 2003-08 96 · 2009-13 29 · 2014-18 28 · 2019-21 13 · 2022-26 31.

### 4. Proposals (NOT applied)
1. **Guard, recommended (protocol amendment A2, needs the user's ✅).** In hbook, mark as `bad`:
   - (a) every bar in repair_proposal.csv: level seams at their row, bad prints at `bad_row`;
   - (b) a generic close check: c > 2 × max(pc, next c) or c < 0.5 × min(pc, next c). This uses the next bar, which is fine for data cleaning that applies to all arms and controls alike.
   
   Windows t … t+61 that contain such a bar become ineligible, as with A1. Effect: −10,707 ok rows; unconditional M2 +0.010 (all) / +0.020 (liquid-500).
   Sealed results keep their direction, but tail-driven or low-count findings that touch these names can move. Re-reading every ledger entry is not required; worth re-checking are the tail-driven studies (EXPLOSIVE_BREAK_V1, and the post-hoc best-runaway profile, where HTZ was #1).
2. **Repair, not recommended now.** Rebasing pre-seam prices by `repair_factor` is exact only for SPLIT_RECORDED (31 rows, factor k). For spin-offs and mergers a split-style rebase is a total-return approximation and would mis-scale volume.
3. **Upstream.** The 2007-06-13 close and the 2022-01-03 basis seams sit in the grouped-daily hist store and the hist→prod join. A store-level fix belongs with the hist build, not with Book21.
