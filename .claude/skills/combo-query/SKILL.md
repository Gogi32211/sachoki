---
name: combo-query
description: Evaluate ANY combination of Sachoki Superchart signals on the Analytics Center lake (2004-26) — marks, Edge fires, lags, windows, sequences ("A then B within N bars"), path features (P:) and context (C: RS, SPY regime, price band, ATR) — and report it in Georgian in the standard form (h5/h10/h20/Book60, years, eras, regime, components + interaction, placebo). Use whenever the user asks "what happens after X", "check X + Y", "does X work with RS / in a downtrend", "შეამოწმე", "რა ხდება როცა", "проверь комбинацию", or wants a quick look at any Superchart row before a sealed study. Descriptive only — for a verdict hand over to sealed-study.
---

# combo-query — the Analytics Center console from chat

The engine is `backend/analytics/engine.py` (docs/analytics_brain_architecture.html, N2.3). Every evaluation is written to
the trial ledger (`analytics_lake/ledger/trials.jsonl`) — that is intended: the ledger is how multiple testing is counted later.

## 1. Translate the request into atoms

Find exact atom names first — never guess:
```bash
curl -s "http://127.0.0.1:8080/api/analytics/atoms?q=<word>&limit=40"
```
Atom families: Superchart marks (`sig_*`, `T|<row>|<token>`, `v4:*`, `CTX:*`, `GOG:*`, `U/DN:*` …), Edge fires (`EDGE:<setup>` = hist
2004-21, `EDGEP:<code>` = prod 2021→), dense `P:ret5|ret20|ret60|dd60|pos20|volr|atrchg|e20|e50|e200|rsi` (quintiles 0-4, cut on
2004-12) and `C:rs` (1 intact) · `C:spy` (0 SPY↑ quiet · 1 SPY↑ volatile · 2 SPY↓ quiet · 3 SPY↓ volatile) · `C:band` (0 <$21 · 1
$21-89 · 2 ≥$89) · `C:atrq` (0-4). Check `hist` in the search result: a mark without it exists only from 2021-07.

Lower / higher-timeframe T/Z rows (in the lake since 2026-12-14, all with 2004+ history): `T|TZ 4H|…` and `T|TZ 1H|…` (`↑`, `↓` = any
arrow bar of the day; `Z2↑`, `Z2G↓` … = code + arrow), `T|TZ W|…` and `T|TZ M|…` (the completed week's / month's code on its LAST
trading day: `Z1G`, `T3` …, plus `<code>↑/↓`), `T|TZ 1D|…` (the daily chip's arrow: `↑`, `↓`, `T12↑` …). To say "an ↑ on 4H in the
last three days" use `{"atom": "T|TZ 4H|↑", "lag": 0, "window": 2}`. The newest day's TZ rows arrive one night late (the arrow
stores are built from the lake itself).

Term shapes: `{"atom": A}` · `{"atom": A, "lag": k}` (on t−k) · `{"atom": A, "lag": k, "window": w}` (any of t−k..t−k−w) ·
`{"atom": "C:rs", "in": [1]}` · `{"seq": [A, B, C], "within": w}` (each next 1..w bars after the previous, last on t) · `"not": true`.

## 2. Evaluate

```bash
curl -s -X POST http://127.0.0.1:8080/api/analytics/eval -H 'Content-Type: application/json' \
  -d '{"terms":[...], "from":"2004-01-01", "to":"2026-12-31", "who":"claude:<short reason>"}'
```
(or `from analytics.engine import evaluate` inside `backend/.venv/bin/python` when the backend is down).

## 3. Report (Georgian, plain words)

1. One sentence: what was asked, how many events / days / tickers.
2. Table: 5 / 10 / 20 days / Book60 — day-mean with 95 % CI, median, win %, placebo z.
3. Years: positive years, same sign next year, the 4 eras, SPY regime cells, price bands — say plainly if it works only in one
   era or one regime.
4. Components: what each condition does alone and the **interaction** (what it adds to THIS combination beyond its own effect).
   A combination whose interaction ≈ 0 is just its strongest component.
5. Every warning the report carries (small sample, two-era mark, prod-only mark).
6. Close with the status: "აღწერა, არა ვერდიქტი". If it looks interesting (|day-mean| ≥ +0.5, CI clear of 0, ≥ 12/18 years,
   interaction > 0), offer a sealed study (sealed-study skill) — never call it an edge yourself.

## Guards
- Never pick a combination after seeing many results and present it as found — say how many trials this session added
  (ledger) and that the replication gate (phase 5) / a sealed study decides.
- Book60 = Book21 A2 exactly (acceptance-tested); h5/h10/h20 are the fixed-horizon excess (same cell control).
- The lake is rebuilt nightly; as_of defaults to today and only matured outcomes are used.
