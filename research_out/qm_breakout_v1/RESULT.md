# QM_BREAKOUT_V1 — 0/2 NULL (seal 618728f8e79bd09d, run 2026-12-14)

## მოკლედ (ქართულად)
**კითხვა.** Qullamaggie-ს გარღვევის სისტემა ზუსტად მექანიკური წესებით 2004-21-ზე ხარჯების შემდეგ ფულს აკეთებს თუ არა, და სჯობს თუ არა იმავე მექანიკას ჩვეულებრივ გარღვევაზე?

| | ვაჭრობა | საშუალო R (ხარჯების შემდეგ) | 2004-12 | 2013-21 | კონტროლზე მეტი | ბლოკის ზღვარი | წლები + | ვერდიქტი |
|---|---|---|---|---|---|---|---|---|
| H1 ზუსტი წესები | 1,273 | **+0.04** | +0.04 | +0.03 | **+0.002** | −0.13 | 12/18 | NULL |
| H2 ფართო წესები | 4,299 | **−0.005** | −0.03 | +0.01 | +0.03 | −0.04 | 8/18 | NULL (პირველივე შემოწმებაზე გაჩერდა) |

R აქ = ანგარიშის % ერთ ვაჭრობაზე 1 %-იანი რისკით და 25 %-იანი ჭერით.

- **სისტემა ნულთან არის.** ზუსტი წესებით ერთი ვაჭრობა საშუალოდ +0.04 R-ს იძლევა (95 %: −0.05…+0.13), ფართო წესებით −0.005 R-ს. იმავე მექანიკას ჩვეულებრივ გარღვევაზე არ სჯობს (+0.002 R).
- **ვიდეოს არითმეტიკა არ დასტურდება.** იქ 10-დან 3 ვაჭრობა რისკის ათმაგს იღებს. სინამდვილეში მოგებიანია 32 %, საშუალო მოგება +2.4 R-ია, საშუალო ზარალი −1.16 R; 5 R-ს აღწევს ვაჭრობების 4.3 %, 10 R-ს 1.4 %.
- **ვაჭრობები მოკლეა:** საშუალოდ 3.6 დღე; 29 % იმავე დღეს stop-ით იხურება; მე-4 დღემდე მოგებაში მხოლოდ 33 % აღწევს.
- **ანგარიში (1 % რისკი, 25 % ჭერი):** ზუსტი წესებით +1.9 %/წელი, ვარდნა −27 %; ფართო წესებით −3.0 %/წელი, ვარდნა −70 %. SPY იმავე პერიოდში +8.4 %/წელი (დივიდენდის გარეშე), ვარდნა −56 %.
- **2022-26:** ზუსტი +0.01 R (ანგარიში +3.4 %/წელი, SPY +10.5 %), ფართო −0.12 R (ანგარიში −20.6 %/წელი).
- **ბაზრის ფილტრი არ შველის:** ფილტრით −0.004 R, მის გარეშე +0.09 R (H1).
- **ერთი რეალური რამ:** მჭიდრო პაუზა ლიდერის გარღვევას აუმჯობესებს პაუზის გარეშე ლიდერთან შედარებით: +0.15 R (95 %: +0.06…+0.25) H1-ზე, +0.09 R H2-ზე. მაგრამ ეს მხოლოდ −0.09-დან დაახლოებით ნულამდე აწევს.
- **იგივე setup ჩვენი Book გასვლით** (ყველა setup ბარი, გარღვევის პირობის გარეშე; post-hoc): ბაზართან −0.07 % (H1) და −0.22 % (H2). იმავე ვოლატილობის აქციებთან +1.4 / +0.7, მაგრამ მხოლოდ 2013-21-ის ხარჯზე (ეპოქები −1.4 / +4.2 / −1.0).

**დასკვნა.** მექანიკურად გადატანილი Qullamaggie-ს სისტემა ჩვენს 20-წლიან მონაცემზე უპირატესობას არ იძლევა. ეს არ ამტკიცებს, რომ თვითონ ფული ვერ გააკეთა: მისი ხელით შერჩევა (სუფთა ჩარტი, კატალიზატორი, ძალაში გაყიდვა) წესებში არ ჩაიწერება. ამტკიცებს იმას, რომ ვიდეოში აღწერილი წესები თავისთავად საკმარისი არ არის.

---

## Details (English)
**Data contract.** 57,124 candidates (SETUP 8,827, H1 2,566; CTRL 30,695; LNB 17,602). 1m file for 98.4 / 99.7 / 98.9 % by era; thin sessions dropped 2.5 %, open guard 2.2 % (SETUP). Valid entries after the stop-distance rule: SETUP 7,118 · CTRL 23,142 · LNB 13,711; inside the purged windows 6,711 / 21,461 / 12,893. Control coverage (≥ 3 valid controls in the cell): H1 74.9 %, H2 79.9 %.

**Deviations, both before any result existed.** (1) Thin-session floor 150 minutes instead of 300, set before sealing (300 would drop 26 % of setup days). (2) test.py crashed on its first start on a date bug (`D.max()` on a string array) before computing anything; one-line fix, spec untouched.

| | H1_LITERAL | H2_WIDE |
|---|---|---|
| first test: MINE mean R_eff | +0.041 (n 470) | **−0.032 (n 1,644) → STOP** |
| pooled 2004-21 raw R_eff [day CI] | +0.036 [−0.054, +0.130] | −0.005 [−0.055, +0.045] |
| pooled x vs control (block / day bound) | +0.002 (−0.126 / −0.114) | +0.034 (−0.042 / −0.035) |
| MINE x / VERIFY x | +0.031 / −0.015 | +0.014 / +0.046 |
| years x > 0 · max year share · days · tickers | 12/18 · 0.16 · 587 · 704 | 8/18 · 0.32 · 1,474 · 1,836 |
| win % · mean win R · mean loss R (raw R) | 32.1 · +2.43 · −1.16 | 31.1 · +2.38 · −1.18 |
| share ≥ 5 R / ≥ 10 R (raw R) | 4.32 % / 1.41 % | 4.05 % / 1.26 % |
| median R_eff · mean return per trade | −0.48 · +0.20 % | −0.44 · +0.03 % |
| stop distance · bars held · same-day stops · half sold | 3.2 % · 3.6 · 29.4 % · 32.8 % | 2.8 % · 3.8 · 25.5 % · 32.2 % |
| HOLDOUT 2022-26 raw R_eff (n) · x | +0.009 (354) · +0.138 [−0.11, +0.41] | −0.124 (1,264) · −0.003 |
| SPY filter on / off (raw R_eff) | −0.004 / +0.093 | −0.023 / +0.028 |
| SMA20 trail (raw R_eff) | +0.094 | +0.005 |
| account 2004-21: CAGR / maxDD (SPY +8.4 % / −56.5 %) | +1.9 % / −26.6 % (926 taken, 347 no room) | −3.0 % / −69.9 % (2,146 taken, 2,153 no room) |
| account 2022-26 (SPY +10.5 % / −25.4 %) | +3.4 % / −16.8 % | −20.6 % / −69.3 % |

- Groups, same mechanics, 2004-21: CTRL −0.059 R (n 15,796, win 28.9 %), LNB −0.089 R (n 9,929, win 26.3 %).
- Pause adds over leaders without it (same entry day): H1 +0.151 R [+0.057, +0.250], H2 +0.091 R [+0.038, +0.146].
- Sealed descriptive line "same decision bars with the Book exit" (+3.14 % / +2.09 % market excess) is **biased**: those bars are selected on the next day trading above the level while the Book entry is the next open. Clean post-hoc version ([posthoc_setup_book.py](posthoc_setup_book.py)), every setup bar: H1 M −0.07 % [−0.84, +0.72], A2 +1.39 [+0.65, +2.16], eras A2 −1.37 / +4.16 / −0.99, 5/23 years M > 0, median M −9.8 %; H2 M −0.22 %, A2 +0.67; leaders without the pause M −0.10 %, A2 +0.87. Next day above the level vs not: +2.55 vs −1.32 (H1) — the selection effect itself.
- Yearly H1 R_eff: best 2013 +0.50, 2014 +0.26, 2007 +0.23; 2020 +0.06, 2021 −0.05.

Files: [spec.json](spec.json) · [SPEC.md](SPEC.md) · [features.py](features.py) · [test.py](test.py) → [RESULT.json](RESULT.json), [test.out](test.out).
