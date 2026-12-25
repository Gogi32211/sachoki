# RS_DIP_WAIT_V1 — spec (plan approved by the user 2026-12-26 "ki, daluqe da gaushvi")

**Question.** For a stock with held RS: wait for a dip, or buy at once? spec.json is binding.

## Data contract
- Universe 10,025,349 rows, lake match 100 %, `check_frame.py --features` PASS. No outcome is read by features.py.
- Outcome-free counts: H1 69,106 dips on 4,962 dates (control coverage 99.98 %); H2 39,697 decision days on 5,392 dates; the dip with RS intact
  comes within 20 bars in 23.0 % of them (33 % if RS may be broken), median wait 10 bars. Basket: 28 to about 570 (median) stocks a day.
- Everything is known at the close; entries are the next open. The RS sector map is today's map (known limitation, same as every RS study).

## Prior knowledge
- DIP_FLOOR20_V1: the dip works on all stocks (2/2), so H1 asks whether that survives inside held RS. The dip and RS were each seen on these dates;
  the combination was not looked at.
- PB_RS_V1 (−0.07) and LOW_RS_AGE_V1 (−0.08) both stopped on neighbouring rules → expectation is low.
- H2 placebo: waits shuffled among the decision days of the same year show what "waiting" gives without the dip information.
