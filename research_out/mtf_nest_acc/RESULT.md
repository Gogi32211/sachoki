# MTF_NEST_ACC_DESC — 1W/2W Z→T turn × 1D accumulation, liquid-500 2004-26 (descriptive, not sealed), 2026-11-28

build_codes.py: app engine on 1W / 2W for 4540 chains ever in the liquid-500 (AMD parity vs build_amd 100 %).
ACC1D (fixed first, the Coil-Floor base) = 25-bar range ≤ 35 % and ≥ 2 Z-absorption days at the floor → covers 77 % of rows.
ACC2 (post-hoc, tighter) = range ≤ 20 % and ≥ 3 → still 57 %. E0 = 1W Z→T ; E1 = E0 and the 2W bar ending that day is T.

2004-21, M20 / day-mean / Book60 A2 / BIG(+40 % in 63 d) / years +:
| arm | n | M20 | day-mean [95 %] | A2 | BIG | yrs |
|---|---|---|---|---|---|---|
| all weeks | 459k | 0.00 | 0.00 | +0.18 | 4.7 % | 9/18 |
| ACC (any week) | 360k | +0.07 | 0.00 | +0.09 | 2.5 % | 12/18 |
| E1 1W Z→T ∧ 2W T | 31k | +0.12 | −0.23 [−0.56, +0.11] | +0.29 | 5.1 % | 11/18 |
| E1 ∧ ACC | 25k | +0.16 | +0.06 [−0.17, +0.36] | +0.07 | 2.6 % | 12/18 |
| E1 ∧ ¬ACC | 6.4k | −0.04 | −0.78 [−1.43, −0.13] | +1.13 | 15.1 % | 8/18 |
| E0 ∧ ACC2 | 71k | +0.17 | +0.11 [−0.08, +0.28] | +0.06 | 1.3 % | 15/18 |
| ACC2 ∧ ¬E0 | 200k | +0.10 | −0.04 | +0.10 | 1.3 % | 11/18 |
| E1 ∧ ACC2 | 19k | +0.18 | +0.11 [−0.19, +0.41] | −0.02 | 1.3 % | 14/18 |
2022-26: every ACC arm negative (E1∧ACC −0.04, E1∧ACC2 −0.20, 2/5 yrs).
Reading: the accumulation filter removes the volatile cases. Those are the worst by day-mean (−0.78) but also hold the big moves
(BIG 15 % vs 2.6 %) and the best ATR-matched Book60 (+1.13). With accumulation the turn adds ≈ +0.1 over accumulation alone,
below the +0.19 bar, CI spans 0, and it is gone in 2022-26. No edge; the filter trades big moves for calm.

## MTF_W2_DESC — 🕯 W2 ↑↓▲ on 1W / 2W (w2_desc.py, descriptive, 2026-11-28)
App wick2.compute on 1W / 2W bars of the same 4540 chains. Liquid-500 2004-21 M20 (day-mean [95 %]) · A2 · years:
1W ↑↓▲ −0.01 (−0.31) · +0.23 · 7/18 ; strict +0.22 (−0.09) · +0.46 · 12/18 ; 2W ↑↓▲ −0.05 (−0.06) · +0.33 · 10/18 ;
mirror 1W ↓↑▼ −0.03 ; 1W T ∧ 2W T without W2 −0.04.
BOTH 1W and 2W ↑↓▲ the same day (the AMD 04-02 case): n 202 / 117 days, +0.75 (+0.59 [−1.06, +2.70]), A2 +0.20, 11/18;
median +0.42, top-10 tickers removed −0.56 → tail of a few names. 2022-26: n 73 on 29 days, mean +2.99 but day-mean −2.20.
Reading: W2 on 1W / 2W ≈ 0 like on 1D; the double pattern is too rare and tail-driven to read.

## MTF_W2_ACC_DESC — W2 on 1W / 2W only inside 1D accumulation (w2_acc.py, descriptive, 2026-11-28)
Liquid-500 2004-21 M20 (day-mean) · A2 · BIG · years:
- BOTH 1W+2W ↑↓▲ (AMD type): all +0.75 · A2 +0.20 ; ∧ ACC +0.22 (+0.60) · A2 −0.80 · 3.1 % · 10/18 ; ∧ ACC2 −0.31 · A2 −1.11 · 0 % ;
  ∧ ¬ACC (n 41) +2.84 · A2 +4.14 · 14.6 %. Inside ACC: median +0.29, top-10 tickers removed −1.26.
- 1W ↑↓▲ ∧ ACC +0.09, strict ∧ ACC +0.32 (day-mean −0.03), 2W ↑↓▲ ∧ ACC −0.01.
- Side note (one of ~40 cells, ACC2 post-hoc): mirror 1W ↓↑▼ ∧ ACC2 +0.27, day-mean +0.42 [+0.03, +0.82], 13/18; 2022-26 −0.36.
Reading: accumulation makes the W2 pattern worse, not better — the few big winners were the volatile, non-accumulation cases.

## MTF_W2_ACC_SP_DESC — same, today's S&P 500 list (w2_acc_sp.py, SURVIVOR-BIASED), 2026-11-28
All S&P weeks 2004-21 +0.54 (day-mean +0.52, 17/18) = the survivor premium; read every arm against it.
1W ↑↓▲ +0.50 · strict +0.69 · 2W ↑↓▲ +0.61 · BOTH +1.43 (day-mean +1.00 [−0.11, +2.18], 16/18) · BOTH ∧ ACC +1.11 (vs ACC base
+0.51; median +0.39, top-10 tickers removed −0.06) · BOTH ∧ ¬ACC (n 31) +3.11 · 1W T ∧ 2W T without W2 +0.43.
Reading: over the survivor base the double W2 is +0.5..+0.9, tail-driven (top-10 removed falls below the base); ACC lowers it again.

## WICKFLIP_DESC — upper-wick run → lower-wick flip (wickflip.py, descriptive), 2026-11-28
U = up wick ≥ 30 % of range and ≥ 1.5 × down wick; RUN = ≥ 3 U in the previous 4 bars; FLIP = down wick ≥ 35 %, up ≤ 10 %,
down wick ≥ 0.25 ATR14w; E = RUN ∧ FLIP (AMD 2026-03-30 week; AMD E dates also 2004-07, 06-10, 09-04, 10-08, 12-03, 17-03, 23-03, 25-10).
Liquid-500 2004-21 M20 (day-mean) · median · top-10 tickers out · years:
- 1W: E −0.21 (−0.14) · 10/18 ; E ∧ ACC +0.14 (+0.43) ; E ∧ ACC2 +0.15 ; E ∧ ¬ACC −1.66 (4/18) ; RUN without FLIP −0.34 (day-mean −0.38 [−0.71, −0.03], 4/18).
- 2W: E +0.03 ; E ∧ ACC +0.33 ; **E ∧ ACC2 +0.80 (+0.55 [−0.22, +1.35]) · median +0.96 · top-10 out +0.43 · 12/18**, A2 +0.93, BIG 0.9 %;
  2022-26 +0.44 (day-mean +0.09, median −1.32). RUN without FLIP −0.42 (−0.52 [−0.91, −0.15]).
- Today's S&P (survivor base +0.54): 2W E ∧ ACC2 +1.10, E ∧ white +1.10.
Reading: 1W ≈ 0. 2W inside tight accumulation is the best cell of today (+0.8, not concentration-driven), but it is one of ~64 cells,
ACC2 was chosen post-hoc and 2022-26 is flat → a candidate for an untouched-universe / forward check, not a finding.
Side: an upper-wick run that does NOT flip leans negative on both TFs (−0.34 / −0.42).

## WICKFLIP_1M_DESC — same definitions on 1M (wickflip_1m.py), 2026-11-28
Liquid-500 2004-21: E −0.17 (day-mean −0.96, 8/17) ; ∧ ACC −0.24 ; ∧ ACC2 −0.39 (A2 −0.94) ; FLIP without RUN −0.23 (5/18).
AMD 2026 does not fire on 1M: Mar up 54 % / dn 17 % (U), Apr up 0 % / dn 5 % (the 1W flip is a tiny lower wick inside the April bar).
Reading: the pattern does not carry to 1M; 2W ∧ ACC2 stays the only positive cell.
