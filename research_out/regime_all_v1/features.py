"""REGIME_ALL_V1 — day-level regime labels 2004-26 (no outcomes). Same rules as REGIME_ANALOG_V1 / REGIME_SPLIT_V1 applied to every
day: 20-day smoothed regime vector; ANALOG = distance to 2026-10-28 ≤ the 2004-21 20 % cut; else STRESS = spy_dist < 0 or spy_vol >
2004-21 70th pct (smoothed); else BROAD. Writes data/regime_labels.parquet (d, regime)."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(H, "..", "regime_analog_v1"))
import pandas as pd
from analogs import analogs
R = pd.read_parquet(os.path.join(H, "..", "regime_analog_v1", "data", "regime.parquet"))
S, Z, dist, A, cut = analogs(R, "2026-10-28")
v70 = S[S.index <= "2021-12-31"].spy_vol.quantile(0.7)
lab = pd.Series("BROAD", index=S.index)
lab[(S.spy_dist < 0) | (S.spy_vol > v70)] = "STRESS"
lab[dist <= cut] = "ANALOG"
out = lab.rename("regime").reset_index(); out.to_parquet(os.path.join(H, "data", "regime_labels.parquet"), index=False)
h = lab[lab.index <= "2021-12-31"]
print("2004-21", h.value_counts().to_dict(), "| 2022-26", lab[lab.index >= "2022-01-01"].value_counts().to_dict())
