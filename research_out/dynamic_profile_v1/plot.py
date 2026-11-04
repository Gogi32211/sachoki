"""Chart for DYNAMIC_PROFILE_V1: one panel per signal — monthly day-mean A2 (dots, size = days), Kalman smoothed edge ± 95 %
(line + band), changepoint segment means (steps), the static 20-year mean (dashed). Dark surface (the app is dark)."""
import json, os
import numpy as np, pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
H = os.path.dirname(os.path.abspath(__file__))
R = json.load(open(f"{H}/RESULT.json"))
SURF, INK, INK2, MUTED, GRID = "#1a1a19", "#f0efec", "#c3c2b7", "#6f6e69", "#2c2c2a"
S1, S2 = "#3987e5", "#d95926"                        # series 1 Kalman (blue), series 2 segments (orange)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "axes.labelcolor": INK2,
                     "xtick.color": INK2, "ytick.color": INK2, "axes.edgecolor": GRID})
fig, axs = plt.subplots(len(R), 1, figsize=(12, 3.1 * len(R)), facecolor=SURF, sharex=True)
YL = 8
for ax, (name, v) in zip(axs, R.items()):
    ax.set_facecolor(SURF); ax.grid(axis="y", color=GRID, lw=0.8); ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    s = v["_series"]; x = pd.PeriodIndex(s["month"], freq="M").to_timestamp() + pd.Timedelta(days=14)
    y = np.clip(s["y"], -YL, YL); k = np.array(s["k"]); sd = np.array(s["ksd"])
    ax.scatter(x, y, s=np.clip(np.array(s["days"]) * 1.2, 8, 40), color=MUTED, alpha=0.7, lw=0, zorder=2)
    ax.fill_between(x, k - 1.96 * sd, k + 1.96 * sd, color=S1, alpha=0.18, lw=0, zorder=3)
    ax.plot(x, k, color=S1, lw=2, zorder=4)
    for sg in v["changepoints"]["segments"]:
        if "mean" not in sg:
            continue
        a = pd.Period(sg["from"], "M").to_timestamp(); b = (pd.Period(sg["to"], "M") + 1).to_timestamp()
        ax.plot([a, b], [np.clip(sg["mean"], -YL, YL)] * 2, color=S2, lw=2, solid_capstyle="round", zorder=5)
    st = v["static_20y"]["mean"]
    ax.axhline(st, color=INK2, lw=1, ls=(0, (4, 3)), zorder=1); ax.axhline(0, color=GRID, lw=1.2, zorder=1)
    kk = v["kalman"]
    ax.set_title(f"{name.replace('🧊 ', '')}   ·   static {st:+.2f}   ·   Kalman drift {kk['drift_sd_per_year_pp']:.1f} pp/yr, shuffle p {kk['shuffle_p']:.3f}"
                 f"   ·   segments {v['changepoints']['n_segments']} (noise p95 {v['changepoints']['noise_segments_p95']:.0f})",
                 loc="left", color=INK, fontsize=10.5, pad=6)
    ax.set_ylim(-YL - 0.5, YL + 0.5); ax.set_ylabel("A2, pp")
from matplotlib.lines import Line2D
h = [Line2D([], [], marker="o", ls="", color=MUTED, label="month (day-mean A2, size = days; clipped ±8)"),
     Line2D([], [], color=S1, lw=2, label="Kalman smoothed edge ± 95 %"),
     Line2D([], [], color=S2, lw=2, label="changepoint segment mean"),
     Line2D([], [], color=INK2, lw=1, ls=(0, (4, 3)), label="static 20-year mean")]
fig.legend(handles=h, loc="upper center", ncol=4, frameon=False, fontsize=9.5, labelcolor=INK2, bbox_to_anchor=(0.5, 1.0))
fig.tight_layout(rect=(0, 0, 1, 0.975))
fig.savefig(f"{H}/dynamic_profile.png", dpi=130, facecolor=SURF)
print("ok")
