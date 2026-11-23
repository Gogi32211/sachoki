# ZONE_LAST_P89 — descriptive anatomy, MINE 2004-12 only (2026-11-23)

Question (user): which signals co-occur with the LAST in-zone P89 before an UP exit (TZL, any Superchart signal, new 🏛 TR Wyckoff)?
Label (hindsight, never a feature): last_up = last in-zone P89 of the zone, exit UP, ≤ 10 bars to the exit. 50,099 in-zone P89 events,
26,867 zones; base P(last_up) 26.3 %. Money if you KNEW it was the last: M +3.33 vs −0.93 for the others.

Files: features.py → data/events.parquet; describe.py (pass 1, incl. lookahead columns) → describe.out;
describe2.py (pivot/swing columns dropped, geometry-controlled lift_geo, money cell year×band×position) → describe2.out / DESCRIBE2.json.

Findings (cell = year × band × position decile × k89 × zone age):
- Pass 1 top lifts (+11..+17 pp) were studio LOOKAHEAD columns (next_pivot_is_hh/hl, is_pivot_low/high, swing_type) → dropped.
- Breakout-in-progress family (close above box top +9.4, TR SOS +8.3 / BC +11.6, BB_BRK +7.6, BO↑ +3.0, w2/wt SOS): marks "exit is starting";
  mostly geometry (close above top → 0 after geometry control); money +0.1..+0.9, medians negative.
- Volume on the P89 bar: 1.5-2.5× +5.2 pp (9/9, M +0.45), <1× −4.6, ≥2.5× +4.0 but also lifts DOWN exits +3.3 (M −0.69) = inverted U.
- VSA effort: SVS +5.2 (9/9, M +0.22), ABS +3.2, CLM liquid +5.8 (M +0.51).
- TZL: T10 −7.3, T11 −4.6, T9 −4.2 on the P89 bar = NOT the last; L3 +3.4, L12 −2.4; previous bar T12 +7.6 (n 399, M +1.03, median +0.38 — the only positive median).
- 🏛 TR phase C/D, SPRING, LPS, ST(B), UT(B), LPSY: |lift| ≤ 1.5 pp — Wyckoff structure does NOT identify the last P89; only SOS/BC (= the TR break itself) do.
- Multiplicity: 629 features, ~16 CI>0 expected by chance; 28 'interesting' (all), 7 (liquid-500), no feature interesting in both.
- Ceiling: +10 pp P(last) ≈ +0.45 M at most (0.10 × 4.3) — co-occurrence cannot monetise much unless the lift is huge.
VERIFY 2013-21 / HOLDOUT untouched.
