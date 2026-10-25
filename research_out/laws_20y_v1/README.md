# LAWS_20Y_V1 (seal adb1c66e6d137184) — 0/4 PASS on the 18 new years 2004-2021

Hist frame 2004-01..2021-09 (10.79 M eligible bars, same Book exit / liquidity / control as common.py).

| law | 20-year result | verdict |
|---|---|---|
| L1 SEASON (Dec-Mar bad, Apr-Jun+Sep-Nov good), universe raw Book.ret | GOOD − BAD **+0.01 pp**, 9/18 years; RSI<35 subset **−1.03** (7/18) — oversold bars did BETTER in Dec-Mar | **FAIL** |
| L2 PRICE ZONE ($21-89 vs $8-21, ATR-matched) | mean **−0.65 pp** (5/18) — $8-21 has the higher MEAN; but the distribution law holds: median −1.50 vs −0.05, win 46.9 vs 49.9 %, stop-outs 36.9 vs 29.1 % | **FAIL** (mean), shape holds |
| L3 ATR×12 vs fixed 25 % trail (RSI<35 entries, paired) | **+0.16 pp**, 13/18 years (all-sample +0.09, 11/18); 2008 −0.72, 2009 +1.16, 2020 +2.88 | **FAIL** (size; direction holds) |
| L4 I1 SPY<EMA200 → buy dips (2004-01..2016-10) | T **+0.91** [lb +0.09], 553 DIP days in 22 episodes, F in DIP **+1.17** vs MOM −0.85 → separation **+2.02** | **FAIL** (T < +1.0 by 0.09) |

Monthly mean raw Book.ret 2004-21: Jan +1.27 · Feb +0.23 · Mar +1.44 · Apr +0.63 · May +0.16 · Jun −0.66 · Jul −0.77 · Aug +1.24 ·
Sep +1.42 · Oct +3.00 · Nov +2.93 · Dec +1.53 → no Dec-Mar hole; Jun-Jul is the weak stretch.

F (oversold − strength, Book.adj) by year: 2004 +1.8 · 05 −0.8 · 06 +1.8 · 07 −8.0 · 08 +0.6 · 09 +3.8 · 10 +0.2 · 11 +0.2 · 12 −0.1 ·
13 −2.3 · 14 −1.4 · 15 +0.1 · 16 +1.2 · 17 −1.7 · 18 −0.9 · 19 +1.0 · 20 −2.5 · 21 −0.3.

Reading:
- **The Dec-Mar season law is a 2021-26 artefact at universe level** (and the oversold proxy is opposite). The Brain's
  `gate_season_decmar` is a hard VETO from Dec 1 — its evidence base is 5 seasons; 20 years do not support it universe-wide.
  Whether it holds for the Edge setups themselves needs level B (setups on the hist frame).
- Price zone: $8-21 is a casino (lowest median, most stop-outs), not a loser in mean — the "quality" reading survives,
  the "dead zone" reading does not.
- ATR×12 is a small, mostly-positive improvement (13/18), much less than the 2021-26 +1.24.
- The SPY-trend regime switch SEPARATES on 2004-16 (+2.0: 2008/2011/2015-16 dips paid in bear regimes) but not on
  2017-21 (+0.23) or 2024-26 (−0.37); T just under the bar. Mixed — not a rule.
Nothing changed in the Brain by this run.
