# BIG_MOVE_ANATOMY_V1 — რა ხდება დიდი ზრდის წინ (აღწერითი რუკა, ვერდიქტის გარეშე; 2026-12-13)

## მოკლედ (ქართულად)

**რას ვუყურე.** 44,802 დიდი ზრდა: 20 დღეში +25 % და ≥ 6 ATR. ეს არის 7,530 აქცია, 2004-26, ყველა ლიკვიდური. თითოეული შევადარე 10 „მსგავს“ მომენტს, რომელიც არ აფეთქდა. მსგავსები ემთხვევა თვეში, ფასის ზოლში, ATR-ში, 20-დღიანი high-იდან სიღრმეში და იმაში, რამდენ დღიან ძირზეა ფასი.

**მთავარი სურათი: ზრდამდე წყნარად, ანთებისას ხმამაღლა.**

*ორ კვირაში ზრდამდე (ჩანს t0-ის close-ზე):*
- **ცვალებადობა მშვიდდება.** ATR 20 დღის წინანდელთან შედარებით ეცემა; ბოლო 10 %-ში დიდი ზრდა 1.35×-ით ხშირია. ATR-ის ყველა ჯგუფში მუშაობს (1.2-1.35×).
- **ხმაურიანი მოვლენა არ ყოფილა.** selling climax (SC), VB2, მაღალი მოცულობის რეჟიმი (M4-M6), G3-V gap და ახლო ანგარიში დიდ ზრდამდე უფრო იშვიათია: 0.52-0.74×, სამივე ეპოქაში.
  - ეს ეწინააღმდეგება ჩვეულ რწმენას, რომ კაპიტულაცია ზრდას იწყებს. იმავე სიღრმისა და იმავე ხანგრძლივობის ძირებს შორის, კლიმაქსით გაჩენილი ძირები ნაკლებად ფეთქდება.
  - დიდი ერთდღიანი ვარდნა 2 კვირაში: 0.68×.
- **მოცულობა ოდნავ დაბალია** (0.95× vs 0.99×), და ბოლო 2 კვირაში ნაკლები სპაიკია.
- **ფასი 52-კვირიან high-ზე ღრმად დაბლაა.** ATR-ის დაბალ ჯგუფში ეს 2-5×-ია, მაღალ ჯგუფში ≈ 1×.
- **Wyckoff-ის აკუმულაციის დიაპაზონი** (ACC_TR, ACC-exit BO_LATE): 1.7×, მაგრამ მხოლოდ 2 %-ზე.

*ანთება, პირველი 3 დღე (t0-ზე ჯერ არ ჩანს):*
- მოცულობა რჩება ამაღლებული, ხოლო მსგავსებთან 3-5 დღეში ქრება;
- VB, ROCKET, CCI ≥ 200, K2U, 3G და 4BF 3-5×-ით ხშირია;
- „წყნარი“ ასვლა (NS/ND, AR, C gap) კი უფრო იშვიათია.

**გაფრთხილება: პირველი გაშვება არასწორი იყო.** t0 ზრდის რიგის ყველაზე დაბალი close-ია, ამიტომ თავიდან ჩანდა, რომ ზედიზედ წითელი დღეები, სუსტი close და დაცემული კვირა ზრდას წინ უძღვის (AUC 0.69). სინამდვილეში ეს ათვლის წესის ანარეკლი იყო, ანუ turn-zone-ის გაჟონვა. მეორე გაშვებაში მსგავსები ძირის ხანგრძლივობაზეც დავამთხვიე და ყველაფერი ეს გაქრა (AUC ≈ 0.51). პირველი გაშვება შენახულია `pass1/`-ში.

**„მთლიანი სურათის“ კიბე (4-5 ღერძი; ღერძები რუკის წაკითხვის შემდეგ ავირჩიე).**
- **რეალურ დროში, ყოველ დღეზე, hindsight-ის გარეშე:**

  | ღერძი | შანსი | მხოლოდ ATR-იდან მოსალოდნელთან |
  |---|---|---|
  | 0 | 1.5 % | 0.48× |
  | 2 | 2.8 % | 1.03× |
  | 4 | **7.1 %** | **1.31×** |

  ზოგადი შანსი 2.9 %-ია.
- **ყველგან ერთნაირად.** სამივე ეპოქაში და სამივე ფასის ზოლში იგივე მიმართულებაა.
- **ATR-ის ყველაზე მაღალი ჯგუფი გამონაკლისია.** იქ კიბე ბრტყელია: 3.9 → 7.0 %.

**რას არ ნიშნავს.**
- **ფულზე არ შეგვიმოწმებია.** დიდი ზრდის შანსი ≠ შემოსავალი: 4/4 დღეებიც კი 93 %-ში არ აფეთქდება, ხოლო ღრმად დაცემულ, ცვალებად სახელებში დიდი ვარდნაც ხშირია.
- **ღერძები ნანახ მონაცემზე ავირჩიე**, ამიტომ ფულის ტესტი მხოლოდ ნანახის გარეშე შეიძლება: აქციები 501-2000 ან forward.

---

## Details (English)

**Script** [anatomy.py](anatomy.py) (pass 2), [ladder.py](ladder.py), [charts.py](charts.py).
**Outputs** [RESULT.json](RESULT.json), [lift_features.json](lift_features.json), [lift_marks.csv](lift_marks.csv) (3,720 mark × window rows),
[LADDER.json](LADDER.json), [events.csv](events.csv), [picture.png](picture.png), [examples.png](examples.png), `pass1/` (the leaky first pass).

### Definitions
- **Big-move day t:** max(high t+1 … t+20) ≥ 1.25 × close(t) and ≥ close(t) + 6 × ATR14(t), on a Book21 ok row.
- **Event t0:** the lowest close of a run of consecutive big-move days; ≥ 40 bars between events of one chain.
  - 44,802 events, 7,530 tickers. By era: 2004-12 14,686 · 2013-21 17,700 · 2022-26 12,416. By price: < $21 19,230 · $21-89 19,980 · ≥ $89 5,592.
  - Gain: median +33.6 %, p90 +65.7 %.
- **Look-alikes:** 10 per event from the pool of 3,071,721 rows. A pool row is an ok row that is not a big-move day, is not within ±20 bars of an event, and has its next 5 closes ≥ its close (89 % of events share this "held" property).
  - Same stratum as the event: month × price band × ATR quintile × quintile of the drop below the 20-day high × low-length (0 / 1 / 5 / 10 / 20 / 60 bars).
- **Seam guard:** windows (t−60 … t+21) holding a seam or bad print from the stitched-seam audit are dropped.
- **Lift** = share before big moves ÷ share in look-alikes (control weight 1/n per event). P_big uses Bayes with the pool prior 1.44 %.

### Pass 1 → pass 2
Pass 1 matched without low-length. Events were 11-bar closing lows 64 % of the time vs look-alikes 35 %, and 60+-bar lows 22.6 % vs 11.5 %. Every "falling into t0" feature then looked predictive:
- down_streak AUC 0.69;
- clv_t0 0.38;
- ret5 0.40.

With low-length in the strata these fall to 0.51-0.52. This is the turn-zone leak of feedback-turnzone-label-leaks-recent-low, recurring with an anchor chosen as a run minimum.

### Pass-2 features (AUC events vs look-alikes per era 2004-12 / 2013-21 / 2022-26; decile lift low → high)
- **atr_chg20** (ATR / ATR 20 bars ago): 0.42 / 0.44 / 0.44. Decile lift 1.35 → 0.70. The median is 0.96 before big moves vs 1.01.
- **off_52w_high_%:** 0.47 / 0.47 / 0.47 (deepest decile 1.33).
- **vol10_x / volmax10_x:** 0.47-0.49 (top decile 0.81-0.84).
- **range5_vs_20:** top decile 0.83.
- **worst_day10_%:** worst decile 0.68 (a crash day in the window → fewer).
- **ret10 / rsi_chg10 / ret20:** steepest decile 0.75-0.83 (violent declines into the low → fewer).
- **Earnings:** a reaction in t0−9 … t0 → lift 0.56 (0.52 / 0.63 / 0.48). A reaction in t0+1 … t0+3 (ignition) → 1.77, but only 3.75 % of events have one.
- **No residual effect:** down_streak, clv, rsi, ret5, upvol share, RS, SPY regime ≈ 0.5.

### Marks (stable = same side in all three eras, |lift| ≥ 1.1)
| window | stable more | stable fewer |
|---|---|---|
| pre-10 | 19 | 258 |
| t0 | 32 | 46 |
| ignition | 384 | 200 |

- **Pre-10, more before big moves:**
  - wyc_phase ACC_TR / PHYS W:ACC-TR / ACC-exit BO_LATE 1.66-1.68 (2.2 / 1.5 / 1.5);
  - 🏛 TR B ~↓L / ~↓M / ~→L 1.18-1.28;
  - ECHO ve_rn 7-10 1.15-1.21;
  - VOL7 M1·σ0 1.16;
  - PHYS E2 1.12.
- **Pre-10, fewer:**
  - 📈E1 ER 0.52;
  - VOL7 VB2 0.63, M5·σ5 0.67, M6·σ6 0.71, M4·σ3 0.71;
  - G3-V 0.68;
  - SC 0.71;
  - 🔄W W10 / W+10 0.71;
  - 📶 RSI↓ 0.72;
  - 1W MA50 down 0.73;
  - K2D 0.73;
  - 🏛 TR BC 0.74.
  
  Families: 📶W, VOL7, 📶, PHYS, ECHO, 🏛 TR, OVD.
- **t0:**
  - more: RSI > 70 1.88, TZ3 1.34, V3 25-39 1.31, FRI64 1.30, SVS 1.26, 🏛 B BASE? 1.25, PHYS E2 1.21, CCI 100-200 1.20, ABS 1.18, blue 1.18;
  - fewer: PV VUP 0.71, PHYS E0 0.76, Z9 0.79, ST(B) 0.79, close-suffix I 0.80, Z3 0.81, 🏛 SC… / BC… 0.81, phase A 0.83.
- **Ignition (t0+1 … t0+3, not knowable at t0):**
  - more: 4BF↓ 5.4-5.5, VOL7 M6·σ6 3.95, CCI ≥ 200 3.68, VB2 3.6, K2U 3.45, ROCKET 3.3, BC 3.05, vol 5× 2.9, 3G 2.8, VB bucket 2.6, G3-V 2.5;
  - fewer: 🏛 AR 0.60, gap-range C 0.65, VR-PS 0.67, NS 0.69, CON shape 0.71, ND 0.73.

### Ladder ([LADDER.json](LADDER.json); axes chosen after reading the map = post-hoc)
**Axes:**
- A1 calming volatility: atr_chg20 ≤ 0.911;
- A2 quiet volume: volmax10 ≤ 1.51 × avg20;
- A3 no loud event: no ER / VB2 / M4-M6 regime / SC / G3-V / BC, and no earnings in 10 bars;
- A4 deep below the high: ≤ −39.9 % off the 52-week high;
- A5 Wyckoff accumulation range.

Correlation among look-alikes is ≤ 0.29.

**A. Anchor ladder (hindsight anchor).**

| axes | lift | P_big |
|---|---|---|
| 0 | 0.68 | 0.99 % |
| 1 | 0.90 | |
| 2 | 1.08 | |
| 3 | 1.24 | |
| 4 | 1.48 | |
| 5 | 1.85 | 2.63 % (1.35 % of events) |

By era, 0 → 5: 0.70 → 2.46 / 0.70 → 1.57 / 0.64 → 1.69.

**B. Real time.** Every ok day; outcome = the day is a big-move day; axes A1, A2, A4 + no earnings in 10 bars; marks not mapped.

| axes | share of days | P(big) | vs ATR-mix expectation |
|---|---|---|---|
| 0 | 5.4 % | 1.52 % | 0.48× |
| 1 | 35.2 % | 2.56 % | 0.92× |
| 2 | 35.3 % | 2.83 % | 1.03× |
| 3 | 20.7 % | 3.30 % | 1.15× |
| 4 | 3.3 % | 7.11 % | 1.31× |

- Base 2.90 %. Rung 4 by era: 6.5 / 7.3 / 7.5 % vs bases 2.4 / 2.8 / 3.9 %.
- 61 % of 4-axis days are in the top ATR quintile. Inside ATR quintiles, rung 0 → 4:

  | ATR quintile | rung 0 | rung 4 |
  |---|---|---|
  | q0 | 0.10 % | 1.04 % |
  | q1 | 0.25 % | 2.26 % |
  | q2 | 0.79 % | 4.80 % |
  | q3 | 2.52 % | 8.78 % |
  | q4 | 3.92 % | 6.98 % |

- **Axes alone, ratio with/without by ATR quintile q0 → q4:**
  - A1: 1.35 / 1.22 / 1.34 / 1.28 / 1.19;
  - A2: 0.97 – 1.23;
  - no earnings: 1.5 – 3.3;
  - A4: 4.99 / 2.58 / 2.05 / 1.55 / 0.98.

### Caveats
- **Hindsight anchor.** t0 and the "held" property are hindsight; the real-time ladder (B) is the honest version.
- **Not a money test.** Outcome = reaching +25 % / 6 ATR within 20 bars, not the Book exit.
- **Earnings coverage.** earn_timing HIGH / MEDIUM only; 8 % of days are within 10 bars after a reaction.
- **Multiple comparisons.** Marks were screened from 3,720 mark × window rows. The stable filter (same side in all three eras) limits but does not remove chance.
- **Next step (needs a plan):** a money test of the real-time ladder on unseen ranks 501-2000 (2004-21) and/or a sealed forward.

### Trade check after the user's remark (2026-12-13, post-hoc, inline computation on data/anchors.npz + the stitched frame)
"The gray look-alikes also end in profit; add a stop." The look-alikes were selected as lows whose next 5 closes did not go lower.

| look-alikes | result |
|---|---|
| t0 close → day 25 (hindsight) | median +5.7 % |
| of which the first 5 days | **+5.2 %** (= the selection itself) |

Real trade: buy the t0+6 open, stop at the lowest low of t0 … t0+5, exit at the t0+25 close or the stop.

| | mean | median | win | mean R |
|---|---|---|---|---|
| look-alikes | **−1.04 %** | −2.68 % | 37 % | −0.08 |
| big moves | +15.9 % | | 81 % | |
| real-world mix (1.44 % big) | −0.79 % | | | −0.05 |

Look-alikes by era: −0.37 / −1.02 / −1.85 %.

By quiet-axes count (look-alike mean / win; real-world mix):

| axes | look-alike mean | win | real-world mix |
|---|---|---|---|
| 0 | −0.69 % | 39 % | −0.54 % |
| 1 | −0.76 % | 38 % | −0.55 % |
| 2 | −1.04 % | 37 % | −0.78 % |
| 3 | −1.35 % | 35 % | −1.04 % |
| 4 | −2.34 % | 32 % | −1.90 % |
| 5 | −3.53 % | 26 % | −2.96 % |

**More quiet axes = more big moves AND a worse trade.** The tail grows, the body sinks (tight stops in calm regimes, deep-below-high names keep rolling over). A lottery profile, like P55 big-growth.
