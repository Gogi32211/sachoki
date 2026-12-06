"""Summary of events.parquet (desc.py) → RESULT.md + RESULT.json. DESCRIPTIVE ONLY — 2021-26 = the detectors' own era."""
import os, json
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
D = pd.read_parquet(os.path.join(H, "events.parquet"))
D = D[D.liq].copy()
D["year"] = D.date.str[:4]
out, md = {}, []


def stats(x):
    f = x.dropna(subset=["fwd"])
    if len(f) == 0:
        return {"n": int(len(x))}
    return {"n": int(len(x)), "n_fwd": int(len(f)), "days": int(f.date.nunique()), "tickers": int(f.ticker.nunique()),
            "raw_mean": round(f.fwd.mean(), 2), "raw_med": round(f.fwd.median(), 2), "win": round((f.fwd > 0).mean() * 100, 1),
            "xs_mean": round(f["xs"].mean(), 2), "xs_med": round(f["xs"].median(), 2),
            # day-clustered: mean of daily means (one vote per day)
            "xs_daymean": round(f.groupby("date")["xs"].mean().mean(), 2)}


def row(name, s):
    if "n_fwd" not in s:
        return f"| {name} | {s['n']} | – | – | – | – | – | – |"
    return (f"| {name} | {s['n']:,} | {s['days']:,} | {s['raw_mean']:+.2f} / {s['raw_med']:+.2f} | {s['win']:.0f} % | "
            f"{s['xs_mean']:+.2f} / {s['xs_med']:+.2f} | {s['xs_daymean']:+.2f} |")


HDR = "| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |\n|---|---|---|---|---|---|---|"

for dr in ("up", "down"):
    B = D[(D.kind == "box") & (D.dir == dr)]
    T = D[(D.kind == "tri") & (D.dir == dr)]
    L = D[(D.kind == "tl") & (D.dir == dr)]
    sym = "╲" if dr == "up" else "╱"
    r = {"box_n": int(len(B)), "tri_n": int(len(T)), "tl_n": int(len(L))}
    # how often a box exit has a same-direction tl / tri break in the bars before it
    for w in (0, 3, 5, 10, 20):
        r[f"box_with_tl_{w}"] = round((B.lag_tl.notna() & (B.lag_tl <= w)).mean() * 100, 1)
        r[f"box_with_tri_{w}"] = round((B.lag_tri.notna() & (B.lag_tri <= w)).mean() * 100, 1)
        r[f"tri_with_tl_{w}"] = round((T.lag_tl.notna() & (T.lag_tl <= w)).mean() * 100, 1)
    lag = B.lag_tl.dropna()
    r["lag_tl_quartiles"] = [float(q) for q in lag.quantile([0.25, 0.5, 0.75])] if len(lag) else None
    r["lag_tl_hist"] = {int(k): int(v) for k, v in lag.value_counts().sort_index().items()}
    # base rate the other way: a tl break followed by a same-direction box exit within 10 bars
    r["tl_followed_by_box_10"] = round(L.box_after.notna().mean() * 100, 2)
    # outcome groups at window 10
    w = 10
    has_tl = B.lag_tl.notna() & (B.lag_tl <= w)
    has_tri = B.lag_tri.notna() & (B.lag_tri <= w)
    groups = {f"▭ alone": B[~has_tl & ~has_tri], f"▭ + {sym}": B[has_tl & ~has_tri], "▭ + △": B[~has_tl & has_tri],
              f"▭ + △ + {sym}": B[has_tl & has_tri], "▭ all box exits": B, f"{sym} alone (every line break)": L,
              "△ all triangle breaks": T}
    r["groups_w10"] = {k: stats(v) for k, v in groups.items()}
    yrs = {}
    for y, g in B.groupby("year"):
        ht = g.lag_tl.notna() & (g.lag_tl <= w)
        a, b = g[ht].dropna(subset=["xs"]), g[~ht].dropna(subset=["xs"])
        yrs[y] = {"with": [int(len(a)), round(a["xs"].mean(), 2) if len(a) else None], "without": [int(len(b)), round(b["xs"].mean(), 2) if len(b) else None]}
    r["years_box_with_vs_without_tl_w10"] = yrs
    out[dr] = r

    md.append(f"\n## {'⬆ up' if dr == 'up' else '⬇ down'} breaks\n")
    md.append(f"Box exits {r['box_n']:,} · triangle breaks {r['tri_n']:,} · {sym} line breaks {r['tl_n']:,}.\n")
    md.append(f"| a same-direction … broke within N bars before the box exit (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |\n|---|---|---|---|---|---|")
    md.append(f"| {sym} line | " + " | ".join(f"{r[f'box_with_tl_{w}']:.0f} %" for w in (0, 3, 5, 10, 20)) + " |")
    md.append(f"| △ triangle | " + " | ".join(f"{r[f'box_with_tri_{w}']:.0f} %" for w in (0, 3, 5, 10, 20)) + " |")
    md.append(f"| ({sym} before a triangle break) | " + " | ".join(f"{r[f'tri_with_tl_{w}']:.0f} %" for w in (0, 3, 5, 10, 20)) + " |")
    if r["lag_tl_quartiles"]:
        q = r["lag_tl_quartiles"]
        md.append(f"\nBars from the {sym} break to the box exit (when within 20): quartiles {q[0]:.0f} / **{q[1]:.0f}** / {q[2]:.0f}.")
    md.append(f"The other way: only **{r['tl_followed_by_box_10']:.1f} %** of {sym} line breaks are followed by a box exit within 10 bars.\n")
    md.append("Next 20 bars after the break bar (entry next open), window 10:\n")
    md.append(HDR)
    for k, s in r["groups_w10"].items():
        md.append(row(k, s))
    md.append("\nBy year, box exits with vs without the line (excess mean, n):\n")
    md.append("| year | with " + sym + " | without |\n|---|---|---|")
    for y, v in yrs.items():
        md.append(f"| {y} | {v['with'][1] if v['with'][1] is not None else '–'} ({v['with'][0]}) | {v['without'][1] if v['without'][1] is not None else '–'} ({v['without'][0]}) |")

head = ("# STRUCTURE_CONFLUENCE_DESC — descriptive count, NOT a verdict\n\n"
        "Studio 1D bars 2021-05 → 2026-12, tickers with median $vol ≥ $5M, events only when close ≥ $5 and $vol ≥ $5M on the bar. "
        "Detectors = exactly the Superchart 🧩 Struct layer (bases / triangles / LuxAlgo-style ╲ lines, ai_journal/structure.py). "
        "These years are the detectors' own era (in-sample), outcomes are fixed 20-bar returns, nothing was sealed — any "
        "difference below is a lead for a sealed 20-year test, not an edge.\n")
open(os.path.join(H, "RESULT.md"), "w").write(head + "\n".join(md) + "\n")
json.dump(out, open(os.path.join(H, "RESULT.json"), "w"), indent=1, default=str)
print(head + "\n".join(md))
