# IGNITION_MAP_V1 — ძირის შემდეგ პირველი 3 დღე და ვაჭრობა stop-loss-ით (აღწერითი, რეალურ დროში; 2026-12-13)

## მოკლედ (ქართულად)

**რას ვუყურე.** 529,147 დადასტურებული ძირი, 8,968 აქცია, 2004-26.
- **ძირი:** close ≥ 10 დღის ყველაზე დაბალია, და შემდეგ 3 დღე ფასი მის ქვემოთ არ დაიხურა.
- **ვაჭრობა:** ყიდვა მე-4 დღის open-ზე, stop ამ 4 დღის ყველაზე დაბალი low-ის ქვემოთ, გასვლა 20 დღეში ან stop-ზე.
- **ფარგლები:** ყველაფერი ჩანს მე-3 დღის close-ზე. hindsight არ არის.

**თვითონ ვაჭრობა ≈ ნული.**
- საშუალოდ +0.08R, მოგებიანი 34 %, 59 % stop-ზე გავიდა.
- Book გასვლით ბაზართან +0.10.
- სამივე ეპოქაში ერთნაირია.

**ანთება ზრდის დიდი მოძრაობის შანსს, მაგრამ ვაჭრობას არ აუმჯობესებს.**
- **3-დღიანი აწევა რაც უფრო დიდია, მით მეტია დიდი ზრდა (1.8 → 4.6 %) და მოგებიანი წილი (20 → 44 %).** მაგრამ R ეცემა (+0.07 → −0.05) და Book-ის შედეგი ბაზართან ზედა 10 %-ში −0.49-ია: stop შორს დგას, ანუ ეს chase-ია. RKLB-ის −32 %-იანი ვაჭრობა ზუსტად ასეთი იყო.
- **„ხმამაღალი“ ანთება არ ეხმარება.** VB, BC, M6 მოცულობა, 3G და gap-ები R-ს −0.03…−0.05-ით ამცირებს. დიდი ზრდის შანსი ან იგივე რჩება, ან ეცემა (3 დღის მოცულობა: 3.1 → 2.35 %).
- **წყნარი ანთება ოდნავ უკეთესია** (NS +0.07R) და RKLB-ის სურათს ემთხვევა. ეფექტი პატარაა.
- **R-ში სამივე ეპოქაში მომატება (+0.08…+0.23R)** ცოტა ნიშანს აქვს, ყველას მცირე წილით:
  - T11 / T12 კოდები;
  - CCI blue turn;
  - L43;
  - ZRT-L46 edge;
  - SHAPE ფსკერის ფეხები;
  - RS 21-60 დღე შენარჩუნებული.
  
  ბაზართან Book-ის შედეგს **სამივე ეპოქაში არცერთი** არ აუმჯობესებს.
- **stop-ის მანძილი R-ს მექანიკურად განსაზღვრავს.** ყველაზე ახლო stop-ით მოგებიანი წილი 16 %-ია, საშუალო კი +0.14R: ლატარიაა.

**დასკვნა.** პირველი 3 დღე, ისევე როგორც 2 კვირა მანამდე, დიდი ზრდის **შანსს** აღწერს, მაგრამ **შემოსავლის** წესს არ იძლევა. დიდი მოძრაობის შანსის გაზრდა ყოველთვის მეტ ზარალთან ერთად მოდის.

---

## Details (English)
- **Script:** [ignition.py](ignition.py).
- **Outputs:** [RESULT.json](RESULT.json), [features_map.json](features_map.json) (deciles of every feature: R, R_adj, win, ret_dm_adj, M2_adj, big20), [marks_map.csv](marks_map.csv) (1,327 marks present in t+1 … t+3), [map_chart.png](map_chart.png).
- **Case scripts:** [case_ign.py](case_ign.py), [case_ign_chart.py](case_ign_chart.py), and [rklb_ignition.png](rklb_ignition.png) (RKLB: 24 trades, 38 % win, +0.53R mean, +12.7R total; the 4 big winners all had quiet ignitions).

### Base (all events, 2004-26)
| | value |
|---|---|
| R mean | +0.081 |
| win | 34.1 % |
| ret mean / median | +0.20 % / −1.89 % |
| stopped | 59.2 % |
| risk median | 4.1 % |
| Book M2 | +0.097 |
| big20 | 2.66 % |

Eras: R +0.085 / +0.093 / +0.054; M2 +0.11 / +0.10 / +0.07.

### Feature deciles (adjusted = minus the ATR-quintile × era mean)
- **ign_ret3_%:**
  - big20 1.76 → 4.60 %, win 20 → 44 %;
  - R_adj +0.071 → −0.049;
  - M2_adj top decile −0.49;
  - top − bottom R_adj by era −0.19 / −0.04 / −0.17.
- **ign_vol3_x:** big20 3.14 → 2.35 %, R_adj flat (top −0.04); top − bottom by era −0.17 / +0.03 / +0.05 → no consistent effect.
- **ign_gap_up_n (0 → 3):** big20 2.8 → 1.5 %, M2_adj −0.37.
- **risk_%:**
  - lowest decile R_adj +0.14 (win 16 %), highest −0.05;
  - big20 1.2 → 4.6 %;
  - M2_adj −0.4 at the top.
- **ctx_off_52w_high_%:** big20 6.2 % (deepest) → 0.5 % (near the high); M2_adj −0.77 → +0.16 … +0.30.
- **ctx_atr_chg20:** big20 3.5 → 1.8 % (calming → more big moves); R_adj +0.04 → −0.07, not consistent across eras.
- **ctx_price:** big20 4.7 % (cheapest) → 2.2 %; M2_adj +0.41 → −1.15 (2004-21; ≈ 0 in 2022-26).

### Marks in the ignition days (stable = same-side R_adj in all eras beyond ±0.03)
40 up and 24 down; **0** are also stable in M2.

**Up:**
| mark | dR_adj (by era) | share |
|---|---|---|
| T12 | +0.23 (0.22 / 0.16 / 0.37) | 1.2 % |
| SHAPE 🧱🏆🎯🔁 | +0.17 | |
| T11 | +0.16 | |
| CCI blue turn | +0.14-0.15 | |
| ZRT-L46 edge | +0.14 | |
| L43 | +0.13 (0.13 / 0.11 / 0.17), M2 +0.39 | 4.2 % |
| 🏛 TR B ~→L | +0.12 | |
| SHAPE 📍🧱🏆 | +0.10 | 10.6 % |
| 🏆 RS held 21-60 d | +0.08, M2 +0.59 (0.06 / 0.90 / 0.92) | |
| anat rev RS | +0.07 | 25 % |

**Down:**
| mark | dR_adj |
|---|---|
| EB bear | −0.11 |
| 1W WPR↑ | −0.10 |
| G1-V | −0.09 |
| V4 < −10 | −0.09 |
| W2 SOS | −0.08 |
| PARA retest | −0.08 |
| MA21 down | −0.08 |
| 🏛 BC / UT | −0.07 |
| VOL7 M5·σ5 | −0.06 |

**Loud-ignition marks:**
| mark | dR_adj | dM2 |
|---|---|---|
| VB | −0.03 | −0.10 |
| BC | −0.05 | |
| M6·σ6 | −0.05 | |
| 3G | −0.02 | |
| NS (quiet) | +0.07 (0.12 / 0.03 / 0.06) | |

### Caveats
- **Descriptive.** All periods have been seen. Marks were screened over 1,327 candidates.
- **Raw returns.** The stop trade's % is not market-adjusted; Book M2 is.
- **Candidates for a sealed or forward test** (post-hoc; a sealed test would use unseen ranks 501-2000 or forward):
  - "confirmed low + RS held 21-60 days";
  - "confirmed low + T11/T12 / L43 / CCI blue turn in the 3 days".
