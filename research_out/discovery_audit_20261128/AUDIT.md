# Candidate audit — discovery batch 20261128_0532 (A5, 2026-11-30)

The batch had 2087 candidates and 3 survivors (all three are vetoes, from miner B). SPA p is 0.012 and PBO 0.043.

**Mechanical checks** (`analytics.cli audit`): all 3 PASS. Each one survived every check:
- the top-20 tickers removed (share of events about 2 %);
- +50 bp cost;
- idio;
- a 1/99 trim;
- all 3 price bands.

**Components:** combo-query, 2004-26, about 20 trials added to the ledger. Book60 is the day-mean A2.

| # | candidate | Book60 | yrs + (h10) | 4 eras h10 | reading |
|---|---|---|---|---|---|
| C1 | ¬MARKUP ∧ T\|v2\|BUY ∧ ¬S3D | −1.25 | 3/23 | −0.48 / −0.61 / −0.35 / −0.50 | **new.** v2 BUY in MARKUP is +0.58 (16/23 yrs). v2 BUY outside MARKUP is −0.67. Excluding S3D (buy-weakness bars) doubles the effect. The BUY interaction is −0.26 and the MARKUP interaction is −0.48. |
| C2 | MKDN ∧ ATR q4-5 ∧ ¬S3D | −0.86 | 4/23 | — | **rediscovery.** MKDN alone is −0.43, already known from VETO_HOLDOUT_V1 H3 (WEAK). ATR adds nothing (interaction +0.05). Redundant, so not taken further. |
| C3 | close < EMA200 ∧ RSI q4-5 | −1.15 | 3/23 | −0.34 / −0.42 / −0.19 / −0.58 | **rediscovery** of the sub-200 bear-rally suppressor and S2D. Outside PHYS:S2D it still gives −1.12 on 371k events, so it is broader than the live gate_s2d_rally. |

**Caveats**
- wyc_phase, _ph_s3d and _lt_ema200 are two-era marks: the hist and prod frequencies differ.
- The audit printed the **2022-26 era**, so a HOLDOUT 2023-26 read is no longer clean for C1 or C3. The honest confirmation is a FORWARD seal.
- Not a verdict. Nothing live changed.
