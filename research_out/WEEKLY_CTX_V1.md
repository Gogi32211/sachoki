# WEEKLY_CTX_V1 — does last week's context change a daily EDGE fire? (2026-10-24)

Spec sealed `aef893466f9bfea2`, k = 3, CI level 98.33 %.
- **Fires:** 588,515 daily Edge-board fire-days. Liquid names, 2021-10..2026-07.
- **Exit and control:** the book exit against the ATR-matched control (harness `udn_confirm_v1/common.py`).
- **Context:** the last complete ISO week before the fire's own week, so nothing from the fire's week is used.

| test | MINE | VERIFY (98.33 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A 🔄+W rank ≥ 8 (MINE-only TURN_W fit) | +0.28 | +0.15 [−0.21, +0.52] | +0.03 / +0.11 / +0.36 | FAIL |
| **B ⚖️W ≥ 5** | +0.65 | **+0.51 [+0.16, +0.84]** | +0.61 / +0.51 / +0.39 | **PASS (+)** |
| **C same Edge code on last week's weekly bar** | −0.25 | **−0.67 [−1.19, −0.15]** | −0.11 / −1.25 / −0.52 | **PASS (−)** |

## B ladder (VERIFY, adj mean by previous-week ⚖️W)

| ⚖️W | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|---|---|
| adj mean | −2.56 | −2.59 | −0.60 | +0.06 | +0.29 | +0.32 | +0.79 | +1.31 | +1.17 |

**Independence check** (descriptive, run after the result was read):
- ⚖️W correlates 0.43 with the daily ev_n.
- Inside the daily ev_n buckets, ⚖️W ≥ 5 still adds:

| daily ev_n | ≤ 2 | 3 | 4 | 5 | 6+ |
|---|---|---|---|---|---|
| ⚖️W ≥ 5 adds | +0.43 | −0.02 | +0.28 | +0.70 | +0.52 |

- It also adds +0.28 / +0.23 inside the Q regime split (below / above EMA200 + RS).
- So part of B is independent of the daily count and of the regime.

**Caveat:** B uses the stored 3-bar-window letters, so the previous week's union can include up to 2 sessions before that week. This was stated in the spec.

## C detail (VERIFY)
- The same code fires on last week's weekly bar for only about 3 % of fires.
- Fires with that repeat average −0.35 vs control, against +0.32 without it.
- By setup: ZRT −0.91, ZRT🟢 −1.56, ⚡G3A −3.05, 🎯4 −2.09.
- Inside the daily ev_n buckets: −0.77 at ≤ 3, −0.45 at 4-5.
- **Reading:** when the setup already printed on the weekly bar, the daily fire comes late.

## Action
- **Brain:** `gate_wk_evidence` (×1.1 when the previous week's ⚖️W ≥ 5) and `gate_wk_repeat` (×0.8 haircut). C is a −1 pp-class effect, so it gets a haircut rather than a veto, under the gate conventions.
- **Inputs:** a nightly store, `backend/weekly_ctx_build.py` → `data/weekly_ctx.parquet`, run after the ⚖️ EVIDENCE store.
- **Registry:** `law_weekly_ctx_evidence`, `law_weekly_ctx_repeat`, `null_weekly_turn_ctx`.
- **A:** the 🔄W / 🔄+W rows stay display-only.
