# EMA50_DIST_GATE_V1 — NULL as a general gate. One setup-specific candidate (ZRT).

| | |
|---|---|
| Hypothesis | An Edge fire extended ABOVE its EMA50 (dist > +2 or > +4 ATR) is worse than a fire near EMA50, inside the same setup. |
| Test | Seal `cdd3acb383d1b8c7`. 588k fires, 2021-10 → 2026-07, signed distance. MINE (unseen) is the primary gate. k = 2. |
| Shares | near (\|dist\| ≤ 2) 55.5 % · EXT2 13.3 % · EXT4 2.5 % · DEEP (< −2) 31.1 % |
| Gate | ✗ Within setup, extension costs only −0.17 in MINE (upper bound +0.18) and −0.32 in VERIFY, far from −1 pp. 2025 is positive. |
| Verdict | **NULL** as a general Brain gate. |

| Test | MINE diff [95 % CI] (raw ext / near) | VERIFY diff (raw) | 2024 / 2025 / 2026 |
|---|---|---|---|
| G1 EXT2 vs near | −0.17 [−0.51, +0.18] (−0.14 / +0.36) | −0.32 [−0.70, +0.05] (0.29 / 0.57) | −0.31 / +0.55 / −1.44 |
| G2 EXT4 vs near | −0.16 [−0.91, +0.55] | −0.47 [−1.03, +0.12] | +0.41 / +0.39 / −3.21 |
| DEEP vs near (descriptive) | −0.01 | −0.36 | +0.20 / −0.45 / −1.11 |

## Why the earlier absolute ladder looked strong

The RITA_EMA50_V1 Edge ladder (4+ ATR at −0.68) mixed setups. Extended fires are dominated by setups that are weak in general, e.g. PAR, the parabola ride, with 22-35k extended fires. Inside each setup the extension effect mostly vanishes. Raw contrasts across setups were the setup mix, not the distance.

## Per setup (EXT2 − near within the setup; MINE / VERIFY, with n extended)

| Setup | MINE (n) | VERIFY (n) |
|---|---|---|
| **ZRT** | **−5.03** (331) | **−4.22** (1,266) |
| P55 | −2.00 (129) | −1.73 (163) — small n |
| ATM | −0.44 (3,115) | −0.83 (5,321) |
| HB15 | −0.52 (522) | −0.77 (984) |
| G3² | −1.87 | +0.14 |
| G3L46 | −0.30 | −0.02 |
| PAR | 0.00 | −0.23 |
| 🕐DR | +3.31 | +0.62 |

**ZRT extended more than 2 ATR above EMA50 is strongly negative in both periods.** It is a reversal setup firing when price is already stretched up, which is a plausible contradiction. ZRT fires are 36 % of all Edge fires. Only about 1-2 % of them are extended this way, but those lose about 4-5 pp each.

This was found post hoc among about 10 setups, so it is a candidate for a setup-specific veto and needs a forward seal. Per the user's rule, no veto before a forward read.

## Price bands (EXT2 − near, MINE / VERIFY)

| $8-21 | $21-89 | $89+ |
|---|---|---|
| +0.60 / +0.09 | −0.33 / −0.41 | −1.14 / −0.19 |
