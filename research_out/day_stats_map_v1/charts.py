"""DAY_STATS_MAP_V1 charts: (1) when the day's high / low is made; (2) gap fill vs the same-day mirror vs plain geometry."""
import json
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
H = "research_out/day_stats_map_v1"; O = json.load(open(f"{H}/RESULT.json"))
BLUE, ORNG, GRAY, TXT, TXT2, GRID = "#257de0", "#f47230", "#9a9a9a", "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "xtick.color": TXT2, "ytick.color": TXT2, "axes.labelcolor": TXT2})
fig, axs = plt.subplots(1, 2, figsize=(14, 5.2))
hi = O["S1_time_of_day_high_%"]; lo = O["S1_time_of_day_low_%"]; lab = list(hi); x = range(len(lab))
ax = axs[0]
ax.bar([i - 0.2 for i in x], [hi[k] for k in lab], width=0.38, color=BLUE, label="დღის high", edgecolor="white", linewidth=1)
ax.bar([i + 0.2 for i in x], [lo[k] for k in lab], width=0.38, color=GRAY, label="დღის low", edgecolor="white", linewidth=1)
ax.set_xticks(list(x)); ax.set_xticklabels(lab, rotation=35, ha="right", fontsize=9.5); ax.set_ylabel("% დღეებიდან")
ax.set_title("როდის კეთდება დღის high / low (2.7 მლნ დღე, 2004-26)", fontsize=12, color=TXT, loc="left")
ax.legend(frameon=False); ax.grid(axis="y", color=GRID); ax.spines[["top", "right"]].set_visible(False)
G = O["S4_gap_fill_by_gap_ATR"]; ks = list(G); xs = range(len(ks))
ax = axs[1]
ax.plot(xs, [G[k]["fill_%"] for k in ks], color=BLUE, lw=2.2, marker="o", label="gap შეივსო (წინა close-ს შეეხო)")
ax.plot(xs, [G[k]["mirror_continue_%"] for k in ks], color=ORNG, lw=2.2, marker="o", label="სარკე: იმავე მანძილით გააგრძელა")
ax.plot(xs, [G[k]["geometry_%"] for k in ks], color=GRAY, lw=1.6, ls=(0, (3, 2)), label="ჩვეულებრივი დღის გეომეტრია")
ax.set_xticks(list(xs)); ax.set_xticklabels([k.replace("[", "").replace(")", "").replace(", ", "–").replace("–99.0", "+") for k in ks], fontsize=9.5)
ax.set_xlabel("gap-ის ზომა, ATR"); ax.set_ylabel("% დღეებიდან")
ax.set_title("gap-ის შევსება: ფაქტი vs სარკე იმავე დღეებზე", fontsize=12, color=TXT, loc="left")
ax.legend(frameon=False, fontsize=9.5); ax.grid(axis="y", color=GRID); ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout(); fig.savefig(f"{H}/charts.png", dpi=120); print("ok")
