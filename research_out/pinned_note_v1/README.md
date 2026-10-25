# PINNED_NOTE_V1 — descriptive. "ZRT extended" is not a sell signal; it is acquisition-pinned stocks.

**Prompt.** The user asked whether ZRT extended above EMA50 is a SELL signal, since many signals fire at both tops and bottoms. EMA50_DIST_GATE_V1 had found ZRT more than 2 ATR above EMA50 at −5.0 (MINE) / −4.2 (VERIFY) within setup.

## Absolute direction of ZRT extended (> 2 ATR above EMA50)

| | MINE | VERIFY |
|---|---|---|
| adj vs control | −4.6 [−11.1, +2.3] (n 389) | −3.9 [−5.1, −2.9] (n 1,315) |
| Raw forward close, 20 days | +0.2 % | −0.3 % |
| Share down after 20 days | 55 % | 41 % |

So prices do NOT fall. The loss comes from the book path on flat prices plus the ATR-cell control.

## The cause

The top tickers are GTLS, K (Kellanova, bought by Mars), DBRG, ROG, EA (take-private), BHVN, BALY, TXNM, MTAL. These are deal-pending stocks. After the announcement the price jumps and then sits pinned, ATR collapses, so the distance in ATR units explodes and ZRT keeps firing on a flat line.

**Pinned proxy, known at t:** the 20-bar close range is ≤ 3 % of price AND ATR% ≤ 1.5 %.

| | MINE | VERIFY |
|---|---|---|
| ZRT extended, pinned | −10.3 (n 190) | −9.2 [−11.1, −7.5] (n 604) |
| ZRT extended, not pinned | −0.6 | +0.3 |
| All Edge fires, pinned (0.5 % of fires) | −3.8 [−7.5, +0.0] (n 789) | −3.5 [−4.3, −2.7] (n 2,274) |
| All Edge fires, not pinned | +0.35 | +0.29 |

**By setup, pinned fires in VERIFY:**

| Setup | Pinned VERIFY mean | n |
|---|---|---|
| ZRT | −3.8 | 1,659 |
| 🕐DR | −4.3 | 150 |
| PAR | −1.5 | 174 |
| G3L46 | −2.0 | 39 |
| QZC | −1.8 | 44 |
| ATM | −1.1 | 72 |

## Reading

Not a sell signal. It is a "dead stock" filter: a stock pinned by a pending deal has no edge to give, and the book loses on it. The proxy was defined AFTER seeing the tickers (post hoc), so it is a candidate only. Per the user's rule, a veto needs a forward read. It could also be cross-checked with the news MERGER tag of the dossier.
