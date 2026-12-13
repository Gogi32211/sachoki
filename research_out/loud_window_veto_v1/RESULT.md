# LOUD_WINDOW_VETO_V1 — 0/2 SUPPORTED: H1 NULL · H2 WEAK (2018-21 only, reversed in 2022-26) (seal e83dcdb66e698413)

## მოკლედ (ქართულად)
**კითხვა.** Brain-ის ცოცხალი edge-ები უარესად მუშაობს, როცა სიგნალამდე 10 დღეში „ხმაურიანი“ მოვლენა იყო? მოვლენები: SC, VB2, M4-M6 მოცულობა, G3-V, BC, ანგარიში. შედარება იმავე ოჯახის წყნარ სიგნალებთან, იმავე წელს, ATR-სა და ფასის ზოლში; ოჯახებს თანაბარი წონა აქვს.

| | 2004-12 | 2013-21 | ერთად | block bound | 2022-26 | ვერდიქტი |
|---|---|---|---|---|---|---|
| H1 ყველა ოჯახი | −0.28 | −0.17 | −0.22 | +0.06 | **+0.21** | **NULL** |
| H2 ძირის ოჯახები | −0.42 | −0.47 | −0.46 | +0.07 | **+1.48** | **WEAK** (მხოლოდ 2018-21) |

- **veto არ დადასტურდა.**
  - ეფექტი პატარა ოჯახებზეა (T1-CapBounce, Spring, RSI-Div, H1-bottom, Sandwich).
  - დიდ ოჯახებზე ≈ 0-ია (Cluster, QZ-Capit, Coil-Floor, Washout, Zone-Retest). ოჯახების წონის გარეშე: −0.02 / −0.03.
  - 2022-26-ში შებრუნდა.
- **ხმაურიანი მოვლენის კომპონენტები საპირისპიროდ მოქმედებს:**
  - VB2, M6 და BC უარყოფითია (−0.23…−0.62);
  - SC, G3-V და ანგარიში ნულოვანი ან დადებითია.
  
  M6/VB2-ის veto ადრეც NULL იყო (VOL7_SPIKE_VETO_V1).
- **ფასის მიხედვით:** იაფ (< $21) აქციებზე −0.21 / −0.37, ძვირზე (≥ $89) +0.09 / +0.22. ეს პოსტ-ფაქტუმ დაკვირვებაა.

**დასკვნა.** K2, რომლის მიხედვითაც კლიმაქსიანი ძირი ნაკლებად ფეთქდება, დიდი მოძრაობის **შანსის** კანონად რჩება (RESEARCH_MAP §7). Brain-ის edge-ების საშუალო შედეგს veto-დ ის **არ აუმჯობესებს**.

---

## Details (English)
- **Fires:** 3,892,222 with an outcome (after the live vol-extreme gate and the seam guard). Loud-window share: 41 / 42 / 40 % (MINE / VERIFY / PROD).
- **Loud fires with ≥ 3 same-family controls:** 1,603,548.

**H1** (28 families, family-balanced):
- MINE −0.275 (first test passed), VERIFY −0.173.
- verdict_v3: mkt −0.219, block bound +0.059, day bound +0.018, 10/18 years, max year share 0.31.
- Era states: works 2004-07 only. **NULL.**
- PROD (EDGEP) +0.213.

**H2** (13 bottom families):
- MINE −0.415, VERIFY −0.471.
- mkt −0.457, block bound +0.067, day bound −0.037, 10/18 years.
- Era states: works 2018-21 only. **WEAK.**
- PROD +1.479.

**Per family (MINE / VERIFY / PROD):**
| family | MINE | VERIFY | PROD |
|---|---|---|---|
| T1-CapBounce (n 211) | −3.80 | −3.15 | +1.31 |
| Spring | −0.83 | −0.84 | +0.09 |
| RSI-Div | −0.77 | −2.10 | — |
| H1-bottom | −0.44 | −0.50 | +0.32 |
| Sandwich | −2.71 | −1.34 | — |
| L34→L34 | −1.52 | −1.29 | +0.98 |
| Cluster/Confluence | +0.23 | +0.15 | −0.44 |
| QZ-Capit | −0.01 | −0.08 | −0.28 |
| Coil-Floor | −0.15 | +0.05 | −1.21 |
| Washout | −0.26 | +0.19 | −0.82 |
| Zone-Retest | −0.23 | +0.03 | −0.09 |

**Components** (xM when present, H1 / H2):
| component | H1 | H2 |
|---|---|---|
| VB2 | −0.23 | −0.44 |
| M6·σ6 | −0.28 | −0.48 |
| BC | −0.27 | −0.62 |
| SC | +0.01 | +0.02 |
| G3-V | +0.20 | +0.24 |
| E1 ER | +0.14 | +0.07 |

**Loud-by-design group** (descriptive): +0.34 / +0.10 / −0.38.
