# BOTTOM_FINGERPRINT_V1 — which app signals go with deep-low bottoms that hold? (descriptive mining, 2026-12-09)

**Verdict: the big "fingerprints" are price position, not signals. After a position control only small effects remain (+3-6 pp), WATCH.**
The pre-registered rule passed 381 single atoms and 830 of 886 pairs. Almost all of them say "price had already bounced well by the
HL1": far above EMA20/50, RSI high, top of the 20-day range (raw lifts +25-43 pp). That is the same distance arithmetic as in
V_VS_RETEST_V1, and the HL1-height control in the plan did not catch it. A position control was added before reporting: it can
only remove claims.

Data: 46,084 deep-low → HL1 events (research_out/v_vs_retest_v1 definitions; V/RETEST = success, FAIL; NONE and PRE_BROKEN
dropped), full eligible universe, 100 % joined to the Analytics lake by (ticker, date); 3,036 atoms with a 2004+ history (sparse
marks present anywhere from the low to the HL1 confirmation bar, dense P:/C: values at that bar). Base success 45.0 / 47.7 / 46.6 %
(MINE 2004-12 / VERIFY 2013-21 / HOLDOUT 2022-26).

**Position control (control_position.py).** u = (HL1-confirmation close − low) / (target − low) is the driftless random-walk chance of
reaching the target first. Actual success vs u by tercile: 21.0 vs 20.5 % · 45.5 vs 41.5 % · 72.2 vs 68.0 %. A deep-low bounce is
close to a random walk between the low and the target, tilted up by ~1-4 pp. An atom SURVIVES if its residual lift (success − u,
present − absent) is ≥ 3 pp with its sign in MINE and VERIFY and its lift is ≥ 3 pp inside every u-tercile.
1,211 passing atoms / pairs checked → **29 survive** (15 singles, 14 pairs; many are near-duplicates).

| survivor (residual lift, pp) | MINE | VERIFY | HOLDOUT | inside u-terciles | raw MINE / VERIFY |
|---|---|---|---|---|---|
| ⚛ PHYS M1 (momentum class 1) | +6.0 | +5.1 | +3.9 | +5.4 / +8.8 / +5.6 | +21.8 / +18.0 |
| ⚛ PHYS K0 (close back near EMA20) | +5.4 | +4.1 | +3.0 | +8.3 / +7.8 / +3.6 | +31.2 / +26.3 |
| 🔄 turn echo 1 | +3.5 | +4.0 | +4.0 | +3.5 / +5.7 / +4.1 | +13.6 / +13.4 |
| 📶 WPR↑ | +3.2 | +3.1 | +2.9 | +4.5 / +4.7 / +3.8 | +23.2 / +22.0 |
| bar_line5 PB-R2H | +3.1 | +3.6 | +2.6 | +4.4 / +5.5 / +8.1 | +23.1 / +22.9 |
| 📶 MA21↑ | +5.9 | +4.0 | +2.0 | +5.1 / +10.0 / +7.8 | +29.0 / +27.2 |
| VOL7 M2·σ1 | +4.7 | +8.4 | +0.6 | +4.7 / +9.2 / +7.1 | +10.2 / +14.3 |
| **failure:** 〰 FURIE 〰97↓ | −5.8 | −7.6 | −4.1 | −3.5 / −9.5 / −11.1 | −13.9 / −12.3 |
| **failure:** RSI lowest quintile at the HL1 | −5.4 | −3.5 | −2.4 | −10.3 / −7.4 / −5.3 | −34.8 / −32.5 |
| **failure:** close below EMA20 (P:e20 = 0) | −7.4 | −3.1 | −2.2 | −11.1 / −9.5 / −9.7 | −37.2 / −32.4 |

Reading: beyond how far price has already moved, bottoms hold a little more often when the recovery is orderly — price back near
EMA20 with moderate momentum, a turn echo, Williams %R crossing up — and fail a little more often when momentum is still dead at
the HL1 (RSI in its lowest fifth, close under EMA20) or the FURIE wave fit points down. Pairs add nothing over their singles.

No returns measured; nothing changes in the app. These are WATCH-level descriptions found by mining ~4,000 tests: any use needs
candidate-audit and its own sealed test. Files: run.py / run.out / RESULT.json (pre-registered pass), control_position.py /
control_position.out / CONTROL_POSITION.json.
