# CLUSTER_RS_V1 — RESULT: 0/2 (both first-test STOP) — the sector ETF stays the better RS benchmark   seal 9eb0902a793fb52a

| test | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | 2004-21 | verdict |
|---|---|---|---|---|---|
| H1 rs_peer Fama-MacBeth coef (with sector RS + 8 controls) | −0.17 (t −0.9) → STOP | **−0.48 (t −2.6)** | +0.19 (t 0.9) | −0.34 (t −2.5) | NULL |
| H2 inside sector-RS intact: peer intact − broken | −0.03 → STOP | +0.03 | −0.78 | +0.00 (block −0.30, 6/17) | NULL |

- RS against the 20 most-correlated peers adds nothing to sector RS — with controls it is slightly NEGATIVE (2004-21 t −2.5): a stock
  that has outrun its close statistical peers tends to give some of it back (pairs-style convergence), while sector-relative strength
  carries momentum. With the peer flag in the regression the sector-RS coefficient rises (VERIFY +0.46 → +0.69).
- Same picture for K = 10 / 40 and a 60-day correlation window (H1 −0.31..+0.14, H2 −1.04..+0.16). Without the sector-RS control:
  −0.11 / −0.18 / +0.60.
- Agreement with sector RS 0.831 — the two flags differ on 17 % of rows, and on those the peer version is the worse guide.
- POST-HOC: "outran its peers → reverts" (within-peer reversal) is a candidate only.
