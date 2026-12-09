# PULLBACK_ENTRY_V1 — sealed spec (human version of spec.json)

After a lower low (LL) whose first rally reaches ≥ 4 ATR, buy the pullback — each variant with its own trade, against a same-day
placebo with the same stop / target distances. k = 10, α = 0.005. All thresholds were looked at on structural outcomes in
research_out/ll_hl1_path_v1 → at most IN-SAMPLE SUPPORTED.

| variant | entry | stop | target |
|---|---|---|---|
| A1 | HL1 confirmed (app pivot), pullback never touched 50 % of the rally → next open | 0.1 ATR under the HL1 | the rally high |
| A2 | first bar closing above the previous bar's high while the pullback stays above 50 % → next open | 0.1 ATR under the pullback low | the rally high |
| B3 / B5 / B7 / BATR | limit buy at the 50 % level of the rally | 3 / 5 / 7 % or 1 ATR under the fill | the rally high |
| Bp3 … BpATR | B, only if the rally took ≥ 6 bars, the LL had a volume event (any L-signal) and the 50 % touch came on the 3rd pullback bar or later | same | same |

60 bars, costs 0.15 % per side, stop first on a bar that hits both, a B fill bar cannot count its target. Per variant: SUPPORTED
(IN-SAMPLE) = MINE (2004-12) and VERIFY (2013-21) each R − placebo R ≥ +0.10 with the block bound above 0, and ≥ 12 of 18 years
positive; WEAK = ≥ +0.05 with bounds; HOLDOUT 2022-26 reported.
