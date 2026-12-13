import duckdb, pandas as pd, numpy as np, sys
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt, matplotlib.dates as mdates
TK = sys.argv[1]; OUT = sys.argv[2]
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
B = con.execute(f"""select date, any_value("open") o, any_value("high") h, any_value("low") l, any_value("close") c, any_value("volume") v
                   from bars where ticker='{TK}' group by date order by date""").df()
B["date"] = pd.to_datetime(B.date); B = B[B.date >= "2024-07-01"].reset_index(drop=True)
o, h, l, c, v = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "v")); Dt = B.date.to_numpy(); n = len(c)
ev, li = [], -99
for t in range(31, n - 4):
    if c[t] <= c[t - 10:t + 1].min() and c[t + 1:t + 4].min() >= c[t] and t - li >= 10:
        ev.append(t); li = t
T = []
for t in ev:
    e = o[t + 4]; stop = l[t:t + 4].min(); risk = e - stop; end = min(t + 24, n); r = np.nan; q_exit = end - 1; px = c[end - 1]
    for q in range(t + 4, end):
        if q > t + 4 and o[q] <= stop: r = o[q] - e; q_exit = q; px = o[q]; break
        if l[q] <= stop: r = stop - e; q_exit = q; px = stop; break
    if r != r: r = c[end - 1] - e
    T.append(dict(t=t, e=e, stop=stop, R=r / risk, ret=r / e * 100, qx=q_exit, px=px, openpos=end < t + 24))
BLUE, ORNG, GRAY, TXT, TXT2, GRID = "#257de0", "#f47230", "#9a9a9a", "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "xtick.color": TXT2, "ytick.color": TXT2, "axes.labelcolor": TXT2})
fig, (ax, ax2) = plt.subplots(2, 1, figsize=(14, 9), sharex=True, gridspec_kw={"height_ratios": [3, 1.3]})
ax.plot(Dt, c, color="#b8b8b8", lw=1.3, zorder=1)
ax.set_yscale("log"); ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: f"${x:.0f}"))
for k in T:
    col = BLUE if k["ret"] > 0 else ORNG
    ax.scatter(Dt[k["t"]], c[k["t"]], marker="v", s=28, color=TXT2, zorder=3)                       # the low
    ax.plot([Dt[k["t"] + 4], Dt[k["qx"]]], [k["e"], k["px"]], color=col, lw=2.4, zorder=4, solid_capstyle="round")
    ax.scatter(Dt[k["t"] + 4], k["e"], marker="o", s=26, color=col, zorder=5)
    if abs(k["ret"]) >= 25:
        ax.annotate(f"{k['ret']:+.0f}%", (Dt[k["qx"]], k["px"]), xytext=(4, 6 if k["ret"] > 0 else -14), textcoords="offset points",
                    fontsize=10, color=TXT)
ax.set_title(f"{TK} — დადასტურებული ძირები (▼), ყიდვა მე-4 დღეს (●) და ვაჭრობის ხაზი გასვლამდე · ლურჯი = მოგება, ნარინჯისფერი = ზარალი",
             fontsize=12, color=TXT, loc="left")
ax.grid(axis="y", color=GRID, lw=0.7); ax.spines[["top", "right"]].set_visible(False)
x = [mdates.date2num(pd.Timestamp(Dt[k["t"] + 4])) for k in T]; y = [k["R"] for k in T]
ax2.bar(x, y, width=5, edgecolor="white", linewidth=0.5, color=[BLUE if k["ret"] > 0 else ORNG for k in T])
ax2.axhline(0, color=TXT2, lw=0.8)
ax2.set_ylabel("შედეგი, R")
for xi, k in zip(x, T):
    if abs(k["R"]) >= 2: ax2.annotate(f"{k['R']:+.1f}R", (xi, k["R"]), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=9.5, color=TXT)
ax2.grid(axis="y", color=GRID, lw=0.7); ax2.spines[["top", "right"]].set_visible(False)
ax2.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
tot = sum(y); wins = sum(1 for k in T if k["ret"] > 0)
ax2.set_title(f"{len(T)} ვაჭრობა · მოგებიანი {wins} ({100*wins/len(T):.0f}%) · საშუალო {np.mean(y):+.2f}R · ჯამი {tot:+.1f}R", fontsize=11, color=TXT, loc="left")
fig.tight_layout(); fig.savefig(OUT, dpi=120); print("saved", OUT, len(T))
