"""TURN_W_V1 shipping as RANKS (user 2026-10-24: 'rangi 1-10' after both models missed only the calibration bar).
Reuses run.py (same rows, same design). Writes backend/data/turn_w_model.json:
  - coefficients refitted on 2021-10..2026-09 (FULL), as the daily 🔄 / 🔄+ are;
  - w1/w2_rank_edges = deciles of the FULL model's own predictions on FULL rows → rank 1..10;
  - verify_rate_w1/w2 = observed pivot-week rate per rank on VERIFY 2024-26 under the MINE-only fit (out of sample)."""
import runpy, sys, json, numpy as np, pandas as pd
sys.argv = ["run.py", "0f555ee59c7a9208"]
g = runpy.run_path(__file__.replace("ship_rank.py", "run.py"))
R, D, V, y = g["R"], g["D"], g["V"], g["y"]
rates = {}
for nm, p in (("w1", g["p_w1"]), ("w2", g["p_w2"])):
    e = np.quantile(p, np.arange(0.1, 1.0, 0.1)); r = np.digitize(p, e) + 1
    rates[nm] = {int(k): round(float(y[r == k].mean()) * 100, 1) for k in range(1, 11)}
full, ctrl = g["fit_all"](D)
_, f1, _, f2 = g["predict"](full, ctrl, D)
full.update(name="TURN_W_V1 (ranks)", fitted="2021-10-01..2026-09-30", rows=len(D), spec_sha16="0f555ee59c7a9208",
            w1_rank_edges=[float(x) for x in np.quantile(f1, np.arange(0.1, 1.0, 0.1))],
            w2_rank_edges=[float(x) for x in np.quantile(f2, np.arange(0.1, 1.0, 0.1))],
            verify_rate_w1=rates["w1"], verify_rate_w2=rates["w2"], base_verify=round(float(y.mean()) * 100, 1),
            verify_2024_26={k: g["res"][k] for k in ("W1", "W2")},
            note="RANK 1-10 of the chance that this WEEK is a 3-3 Williams pivot week (high or low), at the week's close. "
                 "Not a probability: both models beat their controls on Brier every year 2024-26 but missed the 2 pp "
                 "calibration bar (sealed FAIL), so only the ordering is shown (user choice). Never a direction.")
json.dump(full, open(f"{R}/backend/data/turn_w_model.json", "w"))
json.dump({"verify_rate_w1": rates["w1"], "verify_rate_w2": rates["w2"], "base": full["base_verify"]}, open(__file__.replace("ship_rank.py", "RANKS.json"), "w"), indent=1)
print("rates w1", rates["w1"]); print("rates w2", rates["w2"])
