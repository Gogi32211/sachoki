# Earnings × STATE_ENGINE_V1 — the three information times (fixed 2026-10-28, before any earnings outcome)

STATE_ENGINE_V1 is frozen (research_out/state_engine_v1/FREEZE.json). For every earnings event with a known reaction session R:

| state | bar it is computed on | AMC event (release after day t close) | BMO event (release before day t open) |
|---|---|---|---|
| PRE-EVENT | last bar fully known before the earnings information | close of t | close of t-1 |
| REACTION | close of the reaction session | close of t+1 | close of t |
| POST-1 | close of the session after the reaction | close of t+2 | close of t+1 |

- MEDIUM-timing events (release date known, hour not): PRE = close of release_date − 1 session, REACTION = the 2-session window
  (release_date and the next session), POST-1 = the session after that window. They form the separate robustness sample.
- LOW-timing events are excluded.
- No reaction-session information may enter the PRE state; the engine reads bars p-3 .. p only, so PRE uses p = the PRE bar.
- First tests use the high-level dimensions only (LL/HL-likeness, stress, regime, participation, volatility, reclaim, trend damage),
  each sealed as an interaction with an earnings reaction that is itself tested first; no fingerprint mining.
- UI: none until a sealed interaction test shows a state dimension changes expectancy; any later card shows the categorical
  state first and probabilities as a secondary detail.
