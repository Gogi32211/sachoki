# MTF_CONF0_PERSIST_V1 — 0/2, both STOP (seal 93fc0b01f63baa36, k = 2)

**Universe.** Intraday-covered bars, with conf defined on t-2..t, ATR ≤ 10 % and no ended series: 228 k bars.
- P3 (conf 0 for 3 bars): 14,179 bars, 1,113 days, 2,096 tickers.
- x = A2w minus the base arm in the same window × dollar-volume quintile × ATR decile cell.

| test | mean | median | MINE (first test) | VERIFY | block / day bound | years − 2022-26 | verdict |
|---|---|---|---|---|---|---|---|
| H1 P3 vs fresh single conf 0 | −0.75 | −3.80 | **−0.25** | −1.17 | +0.03 / −0.42 | 4 | STOP |
| H2 P3 vs confirmed state (conf ≥ 1) | −0.78 | −3.91 | **−0.25** | −1.23 | −0.00 / −0.45 | 4 | STOP |

- Once thin names are controlled, persistence is worth −0.25 in 2021-23 (the first test needs −0.5). The pooled −0.75 is a
  2024-26 effect, and the block bound does not clear 0.
- The audit's −2.4 / −3.4 was mostly the uncovered, thin names.
- No forward read is scheduled. The sealed rule allows one only for a FORWARD_CANDIDATE.

**Descriptive: what the V4 key x_mtf_conf_0 (−5) mostly measures.**
- In history, a ticker without intraday data is coded conf 0. All 604 k uncovered conf-defined bars are conf 0.
- On the eligible universe, uncovered conf 0 against covered conf 1-3 in the same dollar-volume × ATR cells: **−5.10**
  (MINE −4.73, VERIFY −6.90).
- ⚠️ This is NOT evidence for a veto. The intraday universe (3,203 tickers) was chosen from today's membership, so "covered"
  carries survivorship information from the future. It is the same pathology as the MTF_ZERO audit ("missing ≠ False").
- Raw A2w:
  - covered: conf 1-3 −0.01, Q3 −0.11, S1 −0.31, P3 −1.23;
  - uncovered conf 0: −4.74 (dollar volume $6.5 M against $35 M, ATR 6.7 % against 4.8 %).
