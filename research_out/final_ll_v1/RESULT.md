# FINAL_LL_V1 — what marks the FINAL lower low of a decline? (descriptive, 2026-12-09)

**Answer: only 1 in 5 lower lows is the final one, and two app conditions separate it after controls — a volume event at the low
(any L-signal in the 4 bars, +7-9 pp in 2004-21, +2-3 pp in 2022-26) and a reclaim of the weekly MA200 (+6 / +6.5 / +14.5 pp, rare).
Everything else is the bounce after the low or noise.** 12 of 3,210 atoms passed the pre-registered rule; 5 of them are one condition
under five names.

Events: 609,568 typed LL pivots (app swing chips, known on pivot + 3) with Book21 ok at the confirmation bar and 120 bars after.
FINAL = no lower price in 120 bars and a rise of ≥ 4 ATR: 20.0 / 21.4 / 17.4 % (MINE / VERIFY / HOLDOUT). INTERMEDIATE = a lower
price within 120 bars: the next lower low comes a median **11 bars** later after a **2.7 ATR (9.1 %)** pullback. A final LL is followed
by a median **12 ATR** rise. Controls = 27 cells (bounce in the 3 bars to the confirmation × close location of the LL bar × LL number).

| control (descriptive, 2004-21) | | | |
|---|---|---|---|
| LL number | LL1 19.7 % | LL2 22.0 % | LL3+ 22.2 % |
| bounce to the confirmation (ATR terciles) | 10.0 % | 19.9 % | **32.6 %** (partly distance: the label needs +4 ATR) |
| close location of the LL bar | 19.5 % | 19.9 % | 23.0 % |

| passed (matched Δ in pp; n events) | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | inside bounce terciles | liquid-500 |
|---|---|---|---|---|---|
| **any L-signal / volume event in the 4 bars** (v4:_l5_any = _wl_any = _not_ext = UDN★ lbal_mode=V = lbal_colour_src=1d; 41 % of all bars, ~80 % of LLs) | +7.1-7.2 (206k) | +8.7-9.1 (238k) | +1.8-3.2 (102-106k) | +5 / +11 / +9 | +16.9 |
| **📶W MA200↑** (weekly close back over the 200-week MA) | +6.0 (991) | +6.5 (1,110) | **+14.5** (179) | +5 / +4 / +7 | +6.8 |
| C:spy = 2 (SPY under trend, low volatility) | +8.5 (11,287) | +29.4 (**289**) | +3.7 (8,590) | +7 / +9 / +8 | +10.6 — few episodes |
| 〰 FURIE·128 〰90↑ / 〰91↑ | +4.3 / +3.8 | +10.4 / +7.9 | +0.7 / +1.3 | | fades |
| VOL7 M6·σ3 | +14.0 (295) | +8.2 (523) | **−4.9** (451) | | reversed |
| intermediate side: 〰 FURIE·128 〰99 | −4.8 | −3.2 | −0.2 | | fades |

Reading:
- A LL printed **without any volume event** (no L-signal in 4 bars — a quiet low) is more often an intermediate low that another LL
  follows; consistent with QUIET_BOTTOM_V1 ("a quiet bottom after a deep fall keeps bleeding") and LOWVOL_BARS_V1.
- A LL that **reclaims the 200-week MA** is a dip inside a long-term uptrend and ends more often; rare (≈ 1,000 events per decade).
- The ⚖️ evidence count could not be read here: its lake atoms exist only from 2021 (no 20-year history).
- Descriptive: the label sits 120 bars ahead, the rule screened 3,210 atoms; nothing changes in the app. The two conditions above
  are the candidates for a sealed test (k = 2), as "this LL is more likely the last one", not as entries.
