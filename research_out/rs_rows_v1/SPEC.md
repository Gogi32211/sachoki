# RS_ROWS_V1 — does RS-intact help every Superchart row? (sealed 2026-11-04)

User: "ეს წესი ყველა ჩვენი Superchart-ის სიგნალზე რომ შევამოწმოთ?" — after the 🏆🕐 RS/DR default went live for six edge families.
Universe: all 2,098 COOCCUR_V3 marks on liquid prod bars 2021-07..2026 (row history exists only for these years).
Same mark, same date: RS-intact bars − non-RS bars (Book21 A2). MINE 2021-23, VERIFY 2024-26 (purged).

H1 pooled mean over marks ≥ +0.5 in both halves + placebo (RS shuffled within the day) p < α; H2 ≥ 70 % of marks positive in both
halves above the placebo. k = 2. First test (MINE): pooled < +0.25 or < 60 % positive → STOP. Label capped at FORWARD_CANDIDATE
(RS was found on 2021-26). Practical output: per-mark BH-q table — rows where RS helps and rows where it hurts. Build note: the V3
matrices had no stable row order, so build.py rebuilds them with an explicit (ticker, d) key (no outcomes).
