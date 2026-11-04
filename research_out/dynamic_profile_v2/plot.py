"""Heatmap for DYNAMIC_PROFILE_V2: one row per setup (sorted by the static 20-year mean), one column per month, colour = Kalman-smoothed
edge (A2, pp), diverging red ← gray → blue, clipped ±3; right margin: static mean and type (static / variable)."""
import json, os
import numpy as np, pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
H = os.path.dirname(os.path.abspath(__file__))
R = json.load(open(f"{H}/RESULT.json"))
SURF, INK, INK2, GRID = "#1a1a19", "#f0efec", "#c3c2b7", "#2c2c2a"
cmap = LinearSegmentedColormap.from_list("div", ["#e66767", "#383835", "#3987e5"])
names = sorted(R, key=lambda k: R[k]["static"]["mean"])
months = pd.period_range("2004-01", "2021-09", freq="M").astype(str)
M = np.full((len(names), len(months)), np.nan)
for i, k in enumerate(names):
    s = pd.Series(R[k]["_series"]["k"], index=R[k]["_series"]["month"]).reindex(months).ffill(limit=2)
    M[i] = s.to_numpy()
clean = lambda s: "".join(ch for ch in s if ord(ch) < 0x2190 or ch in "→↑↓≥ⁿ·").strip()
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "text.color": INK, "xtick.color": INK2, "ytick.color": INK2})
fig, ax = plt.subplots(figsize=(14, 0.28 * len(names) + 1.6), facecolor=SURF)
ax.set_facecolor(SURF)
im = ax.imshow(np.clip(M, -3, 3), aspect="auto", cmap=cmap, norm=TwoSlopeNorm(0, -3, 3), interpolation="nearest")
ax.set_yticks(range(len(names)))
ax.set_yticklabels([f"{clean(k)}  {R[k]['static']['mean']:+.2f} {'· static' if R[k]['kalman']['shuffle_p'] >= 0.05 else ''}" for k in names], fontsize=8.5)
yt = [i for i, m in enumerate(months) if m.endswith("-01")]
ax.set_xticks(yt); ax.set_xticklabels([months[i][:4] for i in yt], fontsize=8.5)
for s in ax.spines.values():
    s.set_visible(False)
ax.set_title("Kalman-smoothed edge per setup (A2, pp; red < 0 < blue, clipped ±3) — rows sorted by the 20-year mean; '· static' = no drift beyond shuffled months",
             loc="left", color=INK, fontsize=10, pad=8)
cb = fig.colorbar(im, ax=ax, fraction=0.02, pad=0.01); cb.ax.yaxis.set_tick_params(color=INK2); cb.outline.set_visible(False)
plt.setp(cb.ax.get_yticklabels(), color=INK2)
fig.tight_layout(); fig.savefig(f"{H}/dynamic_heatmap.png", dpi=130, facecolor=SURF)
print("ok")
