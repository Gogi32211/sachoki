# HUMP_DN_V1 — fast vs slow fall: buy after a −30 % decline? (2026-10-24)

The mirror of HUMP_V1.
- Spec sealed `c770f499ec61a125`, k = 2, CI level 97.5 %. Research only.
- **Sample:** one row per v < 0 decline, at its first close −30 % below where it began. 2,597 declines, liquid names ≥ $8.
- **Trade:** a **long** book trade from that close.
- **Groups:** FAST ≤ 12 days, SLOW ≥ 19 days (MINE terciles).
- *(The out.txt ladder keeps the HUMP_V1 printout labels: "days-to-+30%" means days to −30 %, and "round_trip" means recovery back to the decline's start.)*

| test (registered side) | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| H1 long adj FAST − SLOW (> 0) | −0.90 | **−6.77 [−11.79, −1.59]** | −9.35 / −3.84 / −9.50 | FAIL, *significantly the other way* |
| H2 recovery to the decline's start within 120 sessions, FAST − SLOW (> 0) | −0.3 pp | +7.2 pp [−0.2, +15.0] | +10.1 / +7.4 / +5.4 | FAIL (CI just spans 0) |

**Long adj (VERIFY):** FAST **−6.05 [−8.87, −3.36]**, SLOW +0.72. The median raw trade is the −15 % stop in every decile.

| days to −30 % | 2-6 | 7-9 | 10-11 | 12-13 | 14 | 15-16 | 17-19 | 20-21 | 22-25 | 26-50 |
|---|---|---|---|---|---|---|---|---|---|---|
| long adj | −6.5 | −5.5 | −5.9 | −6.8 | −3.0 | −2.5 | +1.5 | +2.5 | +0.4 | −0.7 |
| recovery ≤ 120 s | 26 % | 37 % | 39 % | 40 % | 42 % | 33 % | 37 % | 30 % | 29 % | 19 % |

**FAST by capitulation volume (VERIFY):**

| | n | long adj | recovery | reading |
|---|---|---|---|---|
| any day ≥ 3× its 20-day volume | 464 | **−7.25** | 30 % | the crash carried news |
| no such day | 114 | −1.36 | 53 % | |

## Reading
- **The falling side is not a mirror. Speed is bad in BOTH directions** for a long entry:
  - a +30 % rise in ≤ 10 days → −5.8 pp from there (HUMP_V1);
  - a −30 % fall in ≤ 12 days → **−6.8 pp** (this study).
- A fast, high-volume crash is usually news (results, guidance, a deal breaking). The stock keeps falling or stays down. Catching that knife is the worst entry here.
- A *slow* −30 % decline, 17-21 days, is mildly positive (+1.5..+2.5), not significant.
- **This does not contradict GEM1 / Washout / QZC.** Those need their own structure (gap type, RSI extremes, the 1H turn) on smaller drops. A plain "it fell 30 % fast" is not that.
- **Caveat:** the harness needs ≥ 61 future bars, so names delisted soon after the crash are missing. The true FAST result is if anything worse.

## Status
Research only. Registry entry `watch_fast_crash_knife` (research status).
