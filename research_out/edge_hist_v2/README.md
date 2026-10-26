# EDGE_HIST_V2 (seal 535503eb34805d30) — the 31 intraday-dependent setups on 2004-2021: 0 HOLDS · 11 WEAK · 20 FAILS

Hist 1H / 15m feature DBs (production engines on raw API RTH bars; overlap contract T/Z/L/vol 100 %), causal DR + OB,
same engine / windows / Book.adj / A1 bad-print rule as EDGE_HIST_V1.

| setup | n | Book.adj | years + | verdict |
|---|---|---|---|---|
| L43-TRIPLE🕐DR | 879 | +1.41 (lb < 0) | 11/17 | WEAK |
| Washout🕐DR | 12,157 | +0.68 | 15/18 | WEAK |
| L43-TRIPLE🔇QUIET | 4,549 | +0.59 | 11/18 | WEAK |
| RTB-Base🕐DR | 20,878 | +0.56 (lb +0.15) | 15/18 | WEAK |
| G3→G3🕐DR | 11,957 | +0.56 | 9/18 | WEAK |
| QZ-Capit🏆RS | 59,584 | +0.50 (lb +0.16) | 13/18 | WEAK |
| Zone-Retest🕐DR | 98,057 | +0.45 (lb +0.19) | 14/18 | WEAK |
| QZ-Capit🕐DR | 23,384 | +0.38 | 12/18 | WEAK |
| 🎯Cluster🏆RS | 57,977 | +0.30 | 12/18 | WEAK |
| HighBase-15mDip | 140,444 | +0.21 | 12/18 | WEAK |
| QZ-Capit🔵dwell | 160,886 | +0.17 | 11/18 | WEAK |
| QZ-Capit-Rev / 🔑 / 🎋TLS / 🏛️BOS | 7-200 k | +0.08..+0.10 | 9/18 | FAILS |
| 🎯Confluence≥3 / ≥4 | 94-231 k | +0.10 / +0.16 | 10/18 | FAILS |
| H1-bottom | 39,635 | +0.25 | 11/18 | FAILS |
| Washout💥vol / 🔎iv | 45-120 k | +0.13 / +0.12 | 9/18 | FAILS |
| 🎯Cluster🧱OB | 11,292 | **−0.16** | 10/18 | FAILS (held +3.24 on 2024-26 causal) |
| QZ-Capit🧱OB | 3,405 | +0.26 | 10/18 | FAILS |
| Engulf-Abs / -Lⁿ / -L46 / 🏆RS | 0.5-2.6 k | −0.22 .. −1.77 | 4-9/18 | FAILS |

Season (descriptive): Dec-Mar raw +1.73 vs Apr-Jun+Sep-Nov +0.73 (Dec-Mar worse in 7/18 years) — same direction as V1.
Reading: the 🕐 1H dual-reclaim is the durable intraday ingredient (5 of the top 8), like 🏆RS among the 1D setups;
QZ-Capit's raw family and the 15m volume/line gates are ≈ 0 over 20 years.
