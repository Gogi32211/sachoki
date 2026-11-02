# COOCCUR_V2 — which signals fire together on one bar (2026-11-02, descriptive, no k)

**Scope**
- Bars: 14,063,451 liquid daily bars (≥ $8 and ≥ $3 M daily dollar volume).
- Sources: hist 2003-21 and prod 2022-26, deduped, no ETFs.
- Marks: 277 (149 `sig_*` plus tokens of l_sig, combo, ult, vol_bucket, suffixes, body-wick, gap-range, L5, RSI2 and Wyckoff phase).
- Pairs: 24,354 with ≥ 21 co-occurrences (user threshold).

**Adjusted lift** = n_AB / Σ_s n_A,s·n_B,s / N_s, over strata s = day × price band × ATR quintile.

This is a successor to the 2026-09-10 map (`backend/signal_cooccurrence_map.py`). That map covered display layers, 2021-26 only, with raw lift on pairs.

| finding | numbers |
|---|---|
| Engine signals are **not** independent | Cross-family pairs with n ≥ 500: 20,286. Of these, 20 % sit in 0.9–1.1, 30 % at ≥ 1.5 and 20 % at ≤ 0.67. Families are mostly re-readings of one candle (TZ ↔ body-wick ↔ L5 ↔ RSI2). |
| Day effect is small | raw/adjusted lift: median 1.03, p95 1.59, p99 2.15. Exception: Wyckoff phases are strongly period-driven (SPRING ×6–10, NEUTRAL ×70). |
| Twins (Jaccard ≥ 0.8): 27 | HILO↑ = R2X 99.8 %; HILO↓ = R2D; F6 ≈ T6 98.5 %; sig_l1 = L12; sig_l6 = L46; the four FLY variants overlap 86–97 %; PARA_START ≈ PARA_PLUS |
| Nested (P > 0.98): 170 | FRI34, FRI43 and FRI64 always sit inside BLUE (and inside L4 / L46 / L34) |
| Strongest stable pairs (all eras and bands ≥ 1.5) | BC + ROCKET ×35 (n 14,490); VOL20× + 3G ×34; VOL20× + VB ×20; G4 + B10 ×18 (n 41,746); G1 + B10 ×17 |
| Triples add little | 60,315 triples with every era ≥ 21. Synergy (P(C\|AB) / best single) has median 0.92. Only 77 triples reach ≥ 2× and 5 reach ≥ 3×. |
| Era stability (cross, n ≥ 500) | 28 % up in all three eras, 19 % down in all three, 53 % mixed |
| **Data drift** | `sig_fri64` never co-occurs in 2003-21 with FRI43, SVS, T5, FBO↑, T10–12 or L88 (0 bars against thousands expected), but does in 2022-26 → hist and prod compute FRI64 differently. CISD +struct runs 3.7× more often in prod. |

Files:
- Tables: `pairs.parquet`, `triples.parquet`, `families.csv`, `base_rates.csv`, `exclusive_low_n.parquet`.
- Page: `page/index.html` + `page_data.json`, published at https://claude.ai/artifact/Am7NMfKCvxQogmYTdPRWEr.
- `data/` holds the regenerable sparse bar×mark chunks (508 MB). It is not committed.
