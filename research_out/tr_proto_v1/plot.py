import sys, duckdb, numpy as np, pandas as pd, matplotlib
matplotlib.use("Agg"); import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/tr_proto_v1")
from tr import run
SURF, INK, INK2, UPC, DNC = "#fcfcfb", "#0b0b0b", "#52514e", "#2a78d6", "#eb6834"
BULL = {"SPRING", "SOS"}; BEAR = {"UT", "SOW"}
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
cases = (("RGTI", "2024-06-01", "2025-05-15", "2025-10-10"), ("AXTI", "2023-06-01", "2024-10-01", "2025-11-15"))
fig, axes = plt.subplots(2, 1, figsize=(15, 11), facecolor=SURF)
for ax, (tk, lo, v0, v1) in zip(axes, cases):
    df = con.execute(f"select date, any_value(open) AS open, any_value(high) AS high, any_value(low) AS low, any_value(close) AS close from bars where ticker='{tk}' and date between '{lo}' and '{v1}' group by date order by date").fetchdf()
    TRs, _ = run(df); df["d"] = df.date.astype(str).str[:10]
    V = df[df.d >= v0].reset_index(drop=True); ix = {d: i for i, d in enumerate(V.d)}
    ax.set_facecolor(SURF)
    for i, r in V.iterrows():
        col = "#9a9890" if r.close >= r.open else "#3d3c39"
        ax.vlines(i, r.low, r.high, color=col, lw=0.8)
        ax.add_patch(Rectangle((i - 0.3, min(r.open, r.close)), 0.6, max(abs(r.close - r.open), 1e-3), facecolor=SURF if r.close >= r.open else col, edgecolor=col, lw=0.8))
    for r in TRs:
        if "lo" not in r:
            continue
        a0 = ix.get(r["ar"]) if r["ar"] in ix else (0 if r["ar"] < V.d.iloc[0] else None)
        e = r["exit"] or V.d.iloc[-1]; a1 = ix.get(e, len(V) - 1 if e > V.d.iloc[-1] else None)
        if a0 is None or a1 is None or a1 <= 0:
            continue
        c = UPC if r["dir"] == "UP" else DNC
        an = ix.get(r["anchor"]); 
        ax.add_patch(Rectangle((a0, r["lo"]), a1 - a0, r["hi"] - r["lo"], facecolor=c, alpha=0.10, edgecolor=c, lw=1.5))
        if an is not None:
            ax.annotate("BC / ახტომა" if r["dir"] == "UP" else "SC", (an, r["ext"] if r["dir"] == "DOWN" else V.high[an]), xytext=(0, 14 if r["dir"] == "UP" else -18),
                        textcoords="offset points", ha="center", fontsize=8, color=INK2)
        hs = r["hindsight"] if not r["hindsight"].startswith("—") else "ახალი ახტომა"
        ax.text(a0 + 0.5, r["hi"], f" {'↑' if r['dir']=='UP' else '↓'} {hs}", va="bottom", fontsize=9, color=INK, fontweight="bold")
        ax.annotate("AR", (a0, r["lo"] if r["dir"] == "UP" else r["hi"]), xytext=(-4, -14 if r["dir"] == "UP" else 6), textcoords="offset points", fontsize=8, color=INK2)
        seen = set()
        for d, ev in r["events"]:
            k = ev if ev == "ST(B)" else ev.split("(")[0]
            if (k.startswith("ST") and k != "ST(B)") or d not in ix or (d, k) in seen:
                continue
            seen.add((d, k)); i = ix[d]
            if k in BULL or k in ("LPS", "ST(B)"):
                y = V.low[i]; ax.plot(i, y * 0.985, marker="^", ms=8, color=UPC, mec=SURF, mew=1.5); ax.text(i, y * 0.955, k, ha="center", va="top", fontsize=8, color=INK)
            else:
                y = V.high[i]; ax.plot(i, y * 1.015, marker="v", ms=8, color=DNC, mec=SURF, mew=1.5); ax.text(i, y * 1.045, k, ha="center", va="bottom", fontsize=8, color=INK)
    t = np.linspace(0, len(V) - 1, 9).astype(int); ax.set_xticks(t); ax.set_xticklabels([V.d[i] for i in t], fontsize=8, color=INK2)
    ax.tick_params(colors=INK2, labelsize=8); ax.grid(axis="y", color="#e6e5e0", lw=0.6); [s.set_visible(False) for k, s in ax.spines.items() if k in ("top", "right")]
    ax.set_title(f"{tk} 1D — TR პროტოტიპი (Wyckoff, სიმეტრიული)", loc="left", fontsize=12, color=INK, fontweight="bold"); ax.set_xlim(-2, len(V) + 2)
handles = [Rectangle((0, 0), 1, 1, facecolor=UPC, alpha=0.25, edgecolor=UPC), Rectangle((0, 0), 1, 1, facecolor=DNC, alpha=0.25, edgecolor=DNC),
           plt.Line2D([], [], marker="^", ls="", color=UPC, ms=8), plt.Line2D([], [], marker="v", ls="", color=DNC, ms=8)]
fig.legend(handles, ["↑ დიაპაზონი ზრდის შემდეგ (RA ან D)", "↓ დიაპაზონი ვარდნის შემდეგ (A ან RD)", "Spring / ST(B) / LPS / SOS", "UT / LPSY / SOW"],
           loc="lower center", ncol=4, frameon=False, fontsize=9, labelcolor=INK)
fig.tight_layout(rect=(0, 0.03, 1, 1)); out = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tr_proto_v1/tr_rgti_axti.png"
fig.savefig(out, dpi=130, facecolor=SURF); print(out)
