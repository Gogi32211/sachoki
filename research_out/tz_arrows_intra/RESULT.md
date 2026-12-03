# TZ_ARROWS_INTRA — result (2026-12-02; 15m added 2026-12-03), with the six-TF picture

Plan and code: `PLAN.md`, committed before running. One implementation fix was made before any outcome was read (carried price factor). Contract vs the stored hist codes: 4H 99.99 %, 1H 100 %.
Universe: the previous day's liquid-500. Outcome: 20 bars of the TF (4H ≈ 10 days, 1H ≈ 3 days). Atoms: the previous day's daily marks plus the bar of the day.

| | codes whose sign selection beat chance | ✅ passed | ⚠️ exploratory | ⚠️ weak |
|---|---|---|---|---|
| 1M | 0 / 25 | 0 | 0 | 1 |
| 1W | 3 / 25 | 0 | 4 | 5 |
| **1D** | **16 / 25** | **5** (Z6↑ Z2G↑ Z9↑ Z9↓ T1↑) | 18 | 9 |
| 4H | 11 / 25 | 0 | 15 | 9 |
| 1H | 13 / 25 | **1** (Z6↑) | 11 | 16 |
| 15m (liquid-150) | 25 / 25 | **2** (Z1G↑ T12↑) | 39 | 3 |

**Arrows**
- **Where they work:** the daily context marks carry information for bars of one day or less (1D, 4H, 1H) and lose it on longer bars (1W, 1M). 1D stays the strongest timeframe.
- **Z6 ↑ is the only side that passes on two TFs (1D and 1H).** On 1H: +0.20 (median +0.12, n 1,218) in 2013-21 and +0.30 (median +0.03, n 870) in 2022-26, positive in 12 of 14 years. The medians are thin.
- **Z2G and Z2 are the most consistent codes:**
  - both sides are exploratory on 1D, 4H and 1H, and Z2G ↓ also on 1W;
  - 1H Z2G ↑: +0.17 / +0.21, 12 of 14 years (just misses PASSED on 2013-21);
  - 4H Z2 ↓: −0.17 / −0.35, 13 of 14 years.
- **Effects are small on intraday TFs.** Typical Δ is 0.05-0.2 pp, but on large n (tens of thousands of bars).

**Move phase** (`4h/move_phase.json`, `1h/move_phase.json`, `COMPARE5.json`)
- Every code sits in the same place on every TF: T2G / T2 / T1G / T6 in the upper part of the range, Z2G / Z2 / Z1G / Z6 / Z10 in the lower part.
- The longer the bar, the more extreme the place: 1W / 1M T2G at pos 86-88, Z2G at 13-14; 1H / 4H T2G at 73-76, Z2G at 39-41.
- The code alone predicts next to nothing. The one consistent echo of "fade strength / buy weakness" is on 4H / 1H:
  - Z2G / Z2 beat their TF's market in 16-19 of 23 years, by +0.03 to +0.12 median;
  - rising codes lose: 4H T2 beats it in only 3 of 23 years, T2G in 6 of 23; 1H T1 / T4 / T1G in 4-5 of 23.
- On the shown arrows: 4H / 1H Z2G ↑ and Z2 ↑ sit at the very bottom of the 60-bar range (median pos 0-12).

**Status.** Descriptive. Nothing changes in the app or the Brain. Displaying 4H / 1H arrows, or sealing a forward test for 1H Z6 ↑, is the user's decision.

## 15m (2026-12-03, `PLAN_15M.md`)

Contract vs the stored hist codes: 100 % (first bin of the day 99.98 %). Universe: the previous day's liquid-150. 21.0 M events, last day 2026-11-16. Outcome: 20 bars ≈ 5 hours. Files: `15m/decisions.json`, `15m/move_phase.json`, `COMPARE6.json`.

**Arrows**
- **Sign selection beat chance for all 25 codes.** This is power, not a stronger effect: 15m has 26 bars a day. The typical Δ is +0.05 to +0.15 pp over 5 hours, consistent in 12-14 of 14 years.
- **Two sides passed:**
  - Z1G ↑: +0.20 (median +0.15, n 22,147) in 2013-21 and +0.27 (median +0.18, n 16,915) in 2022-26, 13 of 14 years;
  - T12 ↑: +0.21 (median +0.16, n 7,532) and +0.20 (median +0.17, n 5,285), 13 of 14 years.
- **The 15m arrows are yesterday's daily state, not the 15m code** (post-hoc read of the selected families):
  - The ↑ families are the same atoms for almost every code: V4 < −10 (23 of 25 codes), EB↓ / eb_bear (19-20), VR-PS-R2L (19), 🎬✗ (19), Z1 (18), 4BF↓ (17), RSI < 30 (17), VBO↓ (17).
  - The ↓ families likewise: close_suffix A (17), fresh fly (16-17), 📶 RSI↑ (17), 4BF buy (13-14), U2 (14).
  - So the read is "a bearish daily bar yesterday → today's 15m bars drift up; a strong daily bar yesterday → they drift down". This is the classic one-day reversal, projected onto every 15m code.
- **Z6 ↑ keeps its direction on 15m** (exploratory: +0.15 / +0.14, 11 of 14 years). It is ↑ on 1D (passed), 1H (passed) and 15m.
- **Economics:** +0.1 to +0.2 pp over 5 hours is about the size of a round-trip cost in liquid names. It is statistically real but not tradable alone.

**Move phase.** Same picture as on 4H / 1H, only weaker:
- T2G / T2 / T1G sit at pos 69-73 and Z2G / Z2 / Z1G at pos 32-38.
- Z2 beats the 15m market in 19 of 23 years and Z2G in 14 of 23, both by +0.02 median.
- T4, Z5, Z7 and Z11 beat it in only 3 of 23 years.

**Six-TF conclusion (closes the arrows track).**
- Daily context marks carry information for bars of one day or shorter, and the 1D TF remains the one where the code itself matters. On intraday TFs the arrows mostly repeat yesterday's daily state.
- On 1W / 1M the information is gone.
- Z6 ↑ is the only side that points the same way on 1D, 1H and 15m.
- Status: descriptive; nothing changes in the app or the Brain.
