# 🤖 Autoresearch — journal

4 studies · {'NULL': 3, 'STOP': 1} · queue {'done': 4, 'rejected_by_critic': 5, 'queued': 3} · alpha wealth 0.012761 (start 0.025) · VERIFY tests 3

| when | study | question | verdict | MINE Δ / p | VERIFY Δ / p (α_j) |
|---|---|---|---|---|---|
| 2026-11-12 22:25 | ar_004_return_seasonality | Do liquid stocks whose returns in the same calendar month were highest over the previous 1 | STOP | H1_SEAS_HI -0.269/0.89782; H2_SEAS_LO 0.282/0.95141 |  |
| 2026-11-07 22:15 | ar_003_industry_lead_lag | Do small (bottom-half dollar-volume) stocks of an industry whose large firms led the cross | NULL | H1_LAG_UP 0.455/0.0034; H2_LAG_DOWN -0.131/0.22016 | H1_LAG_UP 0.245/0.12817 (0.003193) |
| 2026-11-05 22:46 | ar_002_max_lottery | Do stocks in the day's top decile of MAX21 (largest single-day return of the last 21 days) | NULL | H1_MAX_TOP -0.688/0.0002 | H1_MAX_TOP -0.151/0.22775 (0.003995) |
| 2026-11-05 22:22 | ar_001_overnight_intraday_tug | Does the 20-day overnight-minus-intraday return split (tug of war) rank next-60-bar Book e | NULL | H1_TUG_TOP -0.361/0.0152; H2_TUG_BOTTOM -0.207/0.93361 | H1_TUG_TOP -0.49/0.009 (0.005) |

## Queue

| id | status | title | priority |
|---|---|---|---|
| I001 | done | Tug of war: 20-day overnight minus intraday return (retail-at-open vs institutions-in-sess | 1 |
| I002 | done | MAX effect: largest single-day return of the last 21 days, top decile = lottery stock (vet | 3 |
| I003 | rejected_by_critic | Insider cluster buying: ≥3 distinct insiders open-market purchases (Form 4 code P) within  | 2 |
| I004 | rejected_by_critic | Gross profitability (GP / assets) top quintile among liquid stocks, from the 10-K/10-Q fil | 2 |
| I005 | rejected_by_critic | Idiosyncratic volatility: residual σ vs SPY over 21 days, top decile (veto) | 4 |
| I006 | done | Industry lead-lag: a stock whose sector's large caps rose over the last 5 days while it di | 1 |
| I007 | rejected_by_critic | Dividend initiation: first declared dividend in the XBRL history, from the filing date → b | 3 |
| I008 | rejected_by_critic | Net share issuance: year-over-year change in shares outstanding, top decile (dilution) → v | 2 |
| I009 | done | Same-calendar-month return seasonality: stocks whose returns in calendar month M were high | 1 |
| I010 | queued | Return-correlation peers lead-lag: a stock whose 50 most-correlated peers (past 3-year mon | 3 |
| I011 | queued | Dividend-month premium: stocks expected to go ex-dividend in the coming weeks (based on la | 3 |
| I012 | queued | Post-split drift: after a forward split (ex-date detected from unadjusted raw-symbol bars) | 4 |
