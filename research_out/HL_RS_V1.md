# HL_RS_V1 — higher low held with relative strength (HL💪🏆)

Sealed 2026-10-22, seal `8c547b4bed523d13`, k = 2. This is a second look at ▽△ bottoms. Code, spec and `out.txt` are in `research_out/hl_rs_v1/`.

**Event.** A ▽△ 🔻/🌀 bar with 💪 (SPY-RS) and 🏆 (sector-RS) whose low is above the lowest 💪🏆 bottom of 10-30 bars earlier. It is identical to the Superchart chip (backend/anat_hl.py); the sanity check on SNDK 2026-03-30 gives HL +8.04 %.

**Census.** 197,728 💪🏆 bottom bars ($8+, liquid):

| type | bars |
|---|---:|
| HL | 84,472 |
| lower low | 48,696 |
| no prior 💪🏆 bottom in the window | 64,560 |

## Verdict

| | MINE | VERIFY | VERIFY years | verdict |
|---|---:|---|---|---|
| A — HL vs matched control | +0.45 [+0.02, +0.87] | **+1.03 [+0.55, +1.54]** | +0.83 / +0.85 / +1.52 | **PASS** |
| B — HL − other 💪🏆 bottoms | −0.13 | **−0.59 [−1.04, −0.09]** | −0.34 / −1.22 / −0.06 | NULL (and the sign is the opposite of the registered direction) |

## What it says

**A HL💪🏆 bottom is a good bottom**, like any 💪🏆 bottom (A passes), but the higher-low structure does not add to it. It subtracts:

| 💪🏆 bottom type | MINE adj | VERIFY adj |
|---|---:|---:|
| **lower low** (undercut the earlier 💪🏆 bottom) | **+1.00** | **+1.92** |
| no prior bottom in the window | +0.18 | +1.43 |
| HL (higher low) | +0.45 | +1.03 |

- **The undercut beats the higher low** in both windows, by about 0.5-0.9 pp. This is the book's spring / shakeout law again: buying a bottom that dips under the previous one, while relative strength holds, beats buying a bottom that stays above it.
- **The higher the higher low, the worse it gets** (VERIFY): HL +0-3 % gives +1.33, +3-8 % gives +1.02, +8 % and more gives +0.22.
- **The pattern holds in every price band** (VERIFY Δ HL − NONHL): $8-21 −1.21, $21-89 −0.58, $89+ −0.30.
- **SNDK 03-30 sits in the weakest HL bucket (+8 %).** That trade worked, but the population says the 03-09-type undercut would have been the better class.

## Expectation check

- **A positive:** ✔
- **B NULL or small positive:** ✘. It came out significantly negative in VERIFY: the opposite structure, the lower low, is the stronger one.

## Consequence

- **The HL chip stays as display.** Its tooltip now carries the measured numbers.
- **New lead, not built and needs its own sealed or forward test.** "LL💪🏆", an undercut of the earlier 💪🏆 bottom with RS intact, was +1.92 VERIFY / +1.00 MINE.
