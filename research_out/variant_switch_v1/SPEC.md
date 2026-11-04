# VARIANT_SWITCH_V1 — switch to the variant that has been working, when the parent works badly? (sealed 2026-11-04)

User 2026-11-04: "როცა ცუდად მუშაობს სიგნალი, მინდა შეცვალო სიგნალის პირობები და ეძებო, სადაც კარგად იმუშავებდა".
No new signals: the edge book already has families of variants of the same setup (Zone-Retest / -E / -DiT / 🕐DR / ZRT🟢…,
Washout / 🔎iv / 🧊CONSO / 💥vol …). 10 families, frozen in spec.json before any outcome; 🧱OB variants excluded.

Walk-forward, no hindsight: at the start of each month, score every option of a family on the 12 fire months m-15..m-4 (all
60-bar outcomes matured by then), then trade the chosen option in month m.

| hyp | rule | measured on |
|---|---|---|
| H1_ALWAYS_BEST | always the trailing-best option | every family-month: choice − parent |
| H2_SWITCH_WHEN_BAD | parent unless its trailing score < 0, then the trailing-best | switched family-months |

Controls: fixed parent (the baseline), random eligible option (placebo, 1000 draws), equal weight of all options, hindsight best
(ceiling, unreachable). k = 2. First test: MINE delta < +0.25 → STOP. Bar: pooled ≥ +0.5, month-block bound > 0, MINE and VERIFY
> 0, ≥ 12/17 years, placebo p < α. By-year table required.
