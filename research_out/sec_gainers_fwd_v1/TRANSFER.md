# SEC_GAINERS_FWD_V1 — first test (transfer), seal d76cc4d9d98f8d34

**Verdict: neither hypothesis stopped. Both go to the forward read.** A pass here does not confirm anything, because it is
the same era. It is a replication on days that were never examined (+10-20 %, 2004-01-02 .. 2026-12-03).

- 275,196 events · 5,766 days · 13,771 chains · 89.9 % mapped · shares known 52.9 %.
- Knowability check: 100 % / 100 % (300 + 300).

| | events | days | tickers | mean PC | median PC | block bound (α .025) | years on side | arm raw mean / median | base raw mean / median |
|---|---|---|---|---|---|---|---|---|---|
| H1 filing on t (+) | 35,037 | 5,397 | 8,991 | **+0.43** | −0.23 | +0.24 | 19/23 | −0.03 / −0.68 | −0.56 / −1.96 |
| — control (no 424B / 3.02 on t) | 33,218 | | | +0.46 | −0.19 | +0.27 | 17/23 | | |
| H2 rotation ≥ 3 (−) | 1,193 | 786 | 563 | **−4.72** | −6.77 | −3.27 | 13/16 | −4.57 / −8.90 | −0.25 / −1.65 |
| — control (cap ≥ $10M, no RS 6-365 d) | 213 | | | −2.56 | −6.87 | −0.28 | 7/11 | | |

## Notes
- **H1 is much smaller on +10-20 % days** than on +20 % days (+0.43 vs +2.0 historically). The median PC is negative, so the
  effect sits in the right tail: a filing raises the chance of a further run, not the typical outcome.
  - By band: <$1 −0.44; $1-5 +0.68; $5-20 +0.34; ≥$20 +0.55.
- **H2 transfers at full size** (−4.7). It holds in every price band, including ≥ $20 (n 33).
  - Outside micro-caps and reverse splits it is about half as large (−2.6) and barely clears 0.
  - Rotation ≥ 3 is mostly a micro-cap state (213 of 1,193 events survive the control).
- The forward read decides: interim 2028-01-03 (α 0.005), final 2029-01-02 (α 0.022).
