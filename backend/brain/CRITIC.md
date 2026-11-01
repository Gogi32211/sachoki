# 📗 FULL critic — playbook (2026-11-01)

A second, adversarial pass on every FULL **take** before `fullbook apply`. Its only job is to find the rule a take breaks.

1. After writing `reports/brain_daily/full_decisions_today.json`: `cd backend && .venv/bin/python -m brain.critic_pack`.
2. Spawn ONE critic sub-agent (Agent tool) with: the path `reports/brain_daily/critic_pack.json`, this file, and the
   instruction "for each pack return JSON {ticker, verdict: keep|downsize|veto, rule_id, why (one sentence)}".
   The critic must cite a `rules[].id` (law / null / discriminator) or a concrete fact in the pack (drift, gate trace,
   headline, next report inside the hold). No rule, no fact → `keep`. It never invents data and never reads outside the pack.
3. Apply in the decisions file: `veto` → action "skip", `downsize` → size × 0.5 (min 0.5); append flag `critic_<verdict>`
   and add "critic: <rule_id> — <why>" to the reason. Then `fullbook apply` as usual.
4. The decision audit scores the critic too (flags `critic_keep / critic_downsize / critic_veto`): if vetoed names
   out-perform kept ones over ≥ 20 decision-days, the loop closer proposes dropping the critic.

Strict limits: the critic touches FULL only; never STRICT, policy, registry or research.
