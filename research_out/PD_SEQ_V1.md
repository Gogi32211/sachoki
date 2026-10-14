# PD_SEQ_V1 — DU / PU / PUP / PUU / DUU / DUP, long and short (2026-10-14)

**Question (user).** The six P/D sequence codes from his Pine (ported in `backend/pd_seq.py`, store `data/pd_seq.parquet`): do they carry direction — long for PU/PUP/PUU, short for DU/DUU/DUP — beyond location, the candle body, volatility and year? Spec sealed `c05bbf26d28dc49f`, k = 12 (6 codes × {path-first lift, r20/ATR diff}), α = 0.05/24, VERIFY read once. Universe-wide, close ≥ $21, 2021-10..2026-09-10, 2.56M bars; VERIFY fires PU 102.5k · PUP 46.3k · PUU 23.6k · DU 148.8k · DUU 67.4k · DUP 34.2k. Strata pos20 quintile × body (close−open)/ATR quartile × ATR% tercile × year.

## Result: 1 / 12 — and that one is economically empty
| code | expected | P(UP first) lift [CI] | r20/ATR diff [CI] | years r20 (22-26) | xbook LONG pp |
|---|---|---|---|---|---|
| PU  | up | 1.015 [0.97, 1.07] | **+0.104 [+0.01, +0.19] PASS** | +.17 +.12 +.16 +.02 +.14 | −0.03 |
| PUP | up | 1.016 [0.96, 1.08] | +0.099 [−0.03, +0.21] | +.20 +.08 +.12 −.00 +.20 | −0.05 |
| PUU | up | 1.015 [0.97, 1.07] | +0.132 [+0.03, +0.24], 2022/23 negative → FAIL | −.01 −.04 +.27 +.04 +.07 | +0.32 |
| DU  | down | 0.998 [0.94, 1.04] | +0.047 [−0.03, +0.13] | −.15 +.01 +.08 −.04 +.12 | −0.20 |
| DUU | down | 0.988 [0.94, 1.05] | +0.006 [−0.10, +0.12] | −.20 +.03 +.05 −.02 −.02 | −0.21 |
| DUP | down | 1.002 [0.95, 1.05] | −0.018 [−0.13, +0.08] | −.18 +.05 +.02 −.04 −.04 | −0.18 |

- **Path-first (±2 ATR, stop-first):** every code within ±0.02 of 1.0 at 24k–149k fires — no direction, long or short.
- **r20/ATR:** PU +0.10 ATR over 20 bars passes the registered rule (5/5 years), but that is ≈ +0.3 % in 20 bars and the book's own long path-sim on the same bars is −0.03 pp — identification of "price now above the EMAs", not a trade. PUU's +0.13 is 2024-only.
- **Short side:** the bear codes do not push price down (r20 ≈ 0, P(UP) ≈ 1). The mirrored SHORT path-sim printed +2.0–2.2 pp for ALL six codes, bull ones included — a volatility artifact of the short sim's day-mean baseline (not ATR-matched), not a short edge; it is reported as such and carries no claim.
- **The only consistent signal is the long VETO the bear codes already imply:** xbook −0.20 / −0.21 / −0.18 pp on DU / DUU / DUP (descriptive), the same size as the sub-200-rally suppressor family.

## Cuts (VERIFY, descriptive)
- Stack context (down / up-intact / pullback): flat for every code (0.98–1.04).
- RSI: PU with RSI < 35 ×0.79 (n = 128) — the knife law; DU with RSI 50–65 ×1.04; nothing else moves.
- ⚖️ evidence: **ev_n 0–1 → ×0.80–0.86 on every code, 4+ → ×1.06 on the bull codes** — the count outranks the code, as in BOTTOM_EVIDENCE_V1.
- **Confirmation costs:** PU prints a median **3 bars** after its DU (q25–q75 2–7), by which time price is already **1.85 ATR** above the lowest low since the DU (1.28–2.69). The bottom the user reads on the chart is ~2 ATR behind the PU label.

## Verdict
- None of the six codes is a direction signal after the candle and location are held fixed; the bull codes are the EMA-cross candle itself (the TURN%/BOTTOM_FINGERPRINT lesson), the bear codes carry a small long-veto and no short edge.
- Keep them as what they are: a readable grammar of the P/D family (where price sits vs the EMA stack and whether the cross followed through), displayed in the U/DN row. Not an entry, not a ranker, not a short trigger. Nothing built from this.
