import sys, duckdb, numpy as np, matplotlib
matplotlib.use("Agg"); import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/tr_proto_v1")
from tr import run
SURF, INK, INK2, UPC, DNC, FLC = "#fcfcfb", "#0b0b0b", "#52514e", "#2a78d6", "#eb6834", "#8a8984"
BULL = {"SPRING", "SOS", "LPS", "ST(B)"}; BEAR = {"UT", "SOW", "LPSY", "UT(B)"}; SHOW = BULL | BEAR | {"ATTACK↑", "ATTACK↓"}
CASES = [("AXTI", "2024-10-01", "2025-11-15"), ("AMD", "2025-01-15", "2026-04-30"), ("CAR", "2024-02-01", "2025-11-15"), ("MXL", "2024-06-01", "2025-11-15")]
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
fig, axes = plt.subplots(len(CASES), 1, figsize=(16, 5.2 * len(CASES)), facecolor=SURF)
for ax, (tk, v0, v1) in zip(axes, CASES):
    df = con.execute(f"select date, any_value(open) AS open, any_value(high) AS high, any_value(low) AS low, any_value(close) AS close from bars where ticker='{tk}' and date <= '{v1}' group by date order by date").fetchdf()
    TRs, _ = run(df); df["d"] = df.date.astype(str).str[:10]
    V = df[df.d >= v0].reset_index(drop=True); ix = {d: i for i, d in enumerate(V.d)}; ax.set_facecolor(SURF)
    for i, r in V.iterrows():
        col = "#9a9890" if r.close >= r.open else "#3d3c39"
        ax.vlines(i, r.low, r.high, color=col, lw=0.7)
        ax.add_patch(Rectangle((i - 0.3, min(r.open, r.close)), 0.6, max(abs(r.close - r.open), 1e-4), facecolor=SURF if r.close >= r.open else col, edgecolor=col, lw=0.7))
    for r in TRs:
        e = r["exit"] or V.d.iloc[-1]
        if e < V.d.iloc[0] or r["box_start"] > V.d.iloc[-1]:
            continue
        a0 = ix.get(r["box_start"], 0 if r["box_start"] < V.d.iloc[0] else None); a1 = ix.get(e, len(V) - 1)
        if a0 is None:
            continue
        c = {"UP": UPC, "DOWN": DNC, "FLAT": FLC}[r["dir"]]
        ax.add_patch(Rectangle((a0, r["lo"]), a1 - a0, r["hi"] - r["lo"], facecolor=c, alpha=0.10, edgecolor=c, lw=1.4, ls="--" if r["kind"] == "DRIFT" else "-"))
        for key, lab in (("ceil", "ჭერი"), ("floor", "ძირი")):
            if r[key]:
                ax.hlines(r[key], a0, a1, color=c, lw=1.2, ls=":")
        hs = r["hindsight"] if not r["hindsight"].startswith("—") else ("ახალი ახტომა" if "new" in r["hindsight"] else r["hindsight"])
        ax.text(a0 + 0.5, r["hi"], f" {'↑' if r['dir']=='UP' else '↓' if r['dir']=='DOWN' else '→'} {hs}", va="bottom", fontsize=8.5, color=INK, fontweight="bold")
        seen = set()
        for d, ev in r["events"]:
            k = ev if ev in ("ST(B)", "UT(B)") else ev.split("(")[0]
            if k.startswith(("CEIL", "FLOOR")):
                continue
            if k not in SHOW or d not in ix or (d, k) in seen:
                continue
            seen.add((d, k)); i = ix[d]
            if k in BULL or k == "ATTACK↑":
                y = V.low[i]; ax.plot(i, y, marker="^", ms=7, color=UPC, mec=SURF, mew=1.2, transform=ax.transData)
                ax.annotate(k, (i, y), xytext=(0, -11), textcoords="offset points", ha="center", va="top", fontsize=7, color=INK)
            else:
                y = V.high[i]; ax.plot(i, y, marker="v", ms=7, color=DNC, mec=SURF, mew=1.2)
                ax.annotate(k, (i, y), xytext=(0, 9), textcoords="offset points", ha="center", va="bottom", fontsize=7, color=INK)
    t = np.linspace(0, len(V) - 1, 9).astype(int); ax.set_xticks(t); ax.set_xticklabels([V.d[i] for i in t], fontsize=8, color=INK2)
    ax.tick_params(colors=INK2, labelsize=8); ax.grid(axis="y", color="#e6e5e0", lw=0.6); [s.set_visible(False) for k, s in ax.spines.items() if k in ("top", "right")]
    ax.set_title(f"{tk} 1D — TR v2", loc="left", fontsize=12, color=INK, fontweight="bold"); ax.set_xlim(-2, len(V) + 3)
H = [Rectangle((0, 0), 1, 1, facecolor=UPC, alpha=0.25, edgecolor=UPC), Rectangle((0, 0), 1, 1, facecolor=DNC, alpha=0.25, edgecolor=DNC),
     Rectangle((0, 0), 1, 1, facecolor=FLC, alpha=0.25, edgecolor=FLC, ls="--"), plt.Line2D([], [], color=INK2, ls=":"),
     plt.Line2D([], [], marker="^", ls="", color=UPC, ms=7), plt.Line2D([], [], marker="v", ls="", color=DNC, ms=7)]
fig.legend(H, ["↑ ზრდის შემდეგ (RA ან D)", "↓ ვარდნის შემდეგ (A ან RD)", "→ გვერდითი (წყვეტილი = უკლიმაქსო ბაზა)", "შეხებებით ჭერი / ძირი",
               "Spring / ST(B) / LPS / SOS / ATTACK↑", "UT / LPSY / SOW"], loc="lower center", ncol=3, frameon=False, fontsize=9, labelcolor=INK)
fig.tight_layout(rect=(0, 0.03, 1, 1)); out = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tr_proto_v1/tr_v2_axti_amd_car_mxl.png"
fig.savefig(out, dpi=115, facecolor=SURF); print(out)
