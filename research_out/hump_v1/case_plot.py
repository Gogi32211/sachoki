import sys, numpy as np, pandas as pd, matplotlib
matplotlib.use("Agg"); import matplotlib.pyplot as plt, matplotlib.dates as mdates, matplotlib.ticker
SP=sys.argv[1]; D=pd.read_pickle(f"{SP}/calc.pkl")
INK, MUTED, GRID = "#1f2328", "#6b7280", "#e5e7eb"
PRICE, VEL, ACC = "#2563eb", "#0f766e", "#b45309"
EV = {"velocity peak": "#7c3aed", "price peak": "#dc2626", "velocity < 0": "#111827"}
fig, ax = plt.subplots(3, 3, figsize=(16, 10), sharex="col", gridspec_kw={"height_ratios": [1.4, 1, 1]})
fig.patch.set_facecolor("white")
for j, (T, P) in enumerate(D.items()):
    tp = P.c.idxmax(); vp = P.v[:tp].idxmax(); after = P[tp:]
    z = after.index[after.v < 0][0] if (after.v < 0).any() else None
    ev = {"velocity peak": vp, "price peak": tp}
    if z is not None: ev["velocity < 0"] = z
    print(f"{T}: velocity turned negative {z:%Y-%m-%d} — {int(((P.index>tp)&(P.index<=z)).sum())} sessions after the peak, price {(P.c[z]/P.c[tp]-1)*100:+.0f}% from the top" if z is not None else T)
    rows = [("log price  A(x)", P.c, PRICE, True), ("velocity  f(x) = A′(x)   %/day", P.v, VEL, False), ("acceleration  f′(x)   %/day²", P.a, ACC, False)]
    for i, (lab, s, col, logy) in enumerate(rows):
        a = ax[i, j]
        a.plot(s.index, s.values, color=col, lw=2)
        if i > 0:
            a.axhline(0, color=MUTED, lw=1)
            a.fill_between(s.index, 0, s.values, where=s.values > 0, color=col, alpha=0.15, lw=0)
        if logy:
            a.set_yscale("log"); a.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: f"{x:,.0f}")); a.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        for name, dte in ev.items():
            a.axvline(dte, color=EV[name], lw=1.2, ls="--")
        a.grid(axis="y", color=GRID, lw=0.8); a.set_axisbelow(True)
        for sp in ("top", "right"): a.spines[sp].set_visible(False)
        for sp in ("left", "bottom"): a.spines[sp].set_color(GRID)
        a.tick_params(colors=MUTED, labelsize=9)
        if j == 0: a.set_ylabel(lab, color=INK, fontsize=10)
        if i == 0:
            gain = (P.c[tp] / P.c.iloc[0] - 1) * 100
            a.set_title(f"{T}   +{gain:,.0f}% to the peak", color=INK, fontsize=13, loc="left", fontweight="bold")
            for name, dte in ev.items():
                a.annotate(f"{name}\n{dte:%m-%d}", xy=(dte, P.c[dte]), xytext=(6, {"velocity peak": -28, "price peak": -48, "velocity < 0": -82}[name]), textcoords="offset points",
                           fontsize=8.5, color=INK, arrowprops=None)
    ax[2, j].xaxis.set_major_formatter(mdates.DateFormatter("%y-%m"))
handles = [plt.Line2D([], [], color=c, ls="--", lw=1.2, label=n) for n, c in EV.items()]
fig.legend(handles=handles, loc="upper right", frameon=False, fontsize=10, ncol=3)
fig.suptitle("Price as an area: the top is where velocity f(x) returns to 0 — its maximum (acceleration = 0) comes earlier",
             x=0.01, ha="left", fontsize=14, color=INK)
fig.tight_layout(rect=(0, 0, 1, 0.95))
fig.savefig(f"{SP}/calculus_CAR_MXL_SNDK.png", dpi=130)
