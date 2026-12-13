"""IGNITION_MAP_V1 summary chart: by the size of the 3-day rise after a confirmed low — chance of a big move vs trade quality."""
import json, numpy as np
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
H = "research_out/ignition_map_v1"
F = {r["feature"]: r for r in json.load(open(f"{H}/features_map.json"))}
BLUE, ORNG, TXT, TXT2, GRID = "#257de0", "#f47230", "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "xtick.color": TXT2, "ytick.color": TXT2, "axes.labelcolor": TXT2})
fig, axs = plt.subplots(3, 2, figsize=(13, 9), sharex="col")
for col, (feat, lab) in enumerate([("ign_ret3_%", "3-დღიანი აწევა ძირიდან (დეცილები; მედიანა %)"), ("ign_vol3_x", "3 დღის მოცულობა × საშუალო (დეცილები)")]):
    d = F[feat]["deciles"]; x = np.arange(len(d)); xl = [f"{q['x_med']:.1f}" for q in d]
    for row, (key, ttl, unit) in enumerate([("big20_%", "დიდი ზრდის შანსი 20 დღეში", "%"), ("R_adj", "ვაჭრობა stop-ით: R (ATR/ეპოქა გამორიცხული)", "R"),
                                            ("M2_adj", "Book გასვლა ბაზართან (ATR/ეპოქა გამორიცხული)", "pp")]):
        ax = axs[row, col]; y = [q[key] for q in d]
        ax.bar(x, y, color=[BLUE if v >= 0 else ORNG for v in y] if key != "big20_%" else BLUE, width=0.7)
        ax.axhline(0, color=TXT2, lw=0.8); ax.set_title(ttl, fontsize=11, color=TXT, loc="left"); ax.set_ylabel(unit)
        ax.grid(axis="y", color=GRID, lw=0.7); ax.spines[["top", "right"]].set_visible(False)
    axs[2, col].set_xticks(x); axs[2, col].set_xticklabels(xl, fontsize=9); axs[2, col].set_xlabel(lab)
fig.suptitle("529,147 დადასტურებული ძირი (2004-26): ანთება ზრდის დიდი მოძრაობის შანსს, მაგრამ არა ვაჭრობის შედეგს", fontsize=12, color=TXT, x=0.01, ha="left")
fig.tight_layout(rect=(0, 0, 1, 0.96)); fig.savefig(f"{H}/map_chart.png", dpi=120); print("ok")
