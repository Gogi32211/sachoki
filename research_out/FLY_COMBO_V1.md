# FLY_COMBO_V1 — FLY + PAR, FLY + G3², HB15 then FLY next bar (2026-10-24)

Spec sealed `80a7d620f23ca6c9`, k = 3, CI level 98.33 %. Research only.
- **Method:** book exit against the ATR-matched control.
- **Second look:** T1 / T2 are a second look at VERIFY (FLY_ZRT_V1 printed them descriptively). MINE is fresh.

| test (registered > 0) | MINE | VERIFY (98.33 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| T1 PAR with FLY vs without | −0.21 | +0.04 [−0.49, +0.53] | −0.19 / −0.01 / +0.43 | FAIL (null) |
| T2 G3² with FLY vs without | −0.20 | +1.82 [−0.09, +3.55] | +0.47 / +2.30 / +3.16 | FAIL (VERIFY-only; MINE ≈ 0) |
| T3 HB15 at t, FLY at t+1, entry at t+1 in both groups | +0.08 | −0.15 [−1.43, +1.16] | −0.68 / +0.35 / −0.00 | FAIL (null) |

## Reading
- **PAR + FLY:** nothing. 47 % of PAR fires carry a FLY anyway.
- **G3² + FLY:** +2.42 vs +0.60 in 2024-26, positive in all three years, but **zero in 2021-23** (−0.20) and not significant at the registered level. This is a 2024-26 effect on one look; it would need a forward read before it counts.
- **HB15 → FLY next day — the trap:**
  - Entering at the HB15 close, the trades whose *next* bar printed a FLY earned +2.55 against +0.00 for the rest. But that uses tomorrow's information: a FLY ends on a strong bullish T bar, so "FLY next day" partly means "it went up next day".
  - Waiting for the FLY and entering a day later (the only tradable version): +1.13 vs +1.28. **No difference.**
  - The second bar confirms nothing; it only shows, after the fact, which day went up.

Nothing built. Registry: `null_fly_combos`.
