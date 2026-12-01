"""Full TZ × L matrix of P(A ≥ 20) (user 2026-12-01 "yvela TZL chamowere, ishviatebic"). Frequency only, no outcomes."""
import os
import numpy as np, pandas as pd
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
rs = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A"]); rs["sym"] = rs.sym.astype(str); rs["d"] = rs.d.astype(str).str[:10]
z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz", "lsig"], filters=[("d", ">=", "2018-01-01")])
z["sym"] = z.sym.astype(str); z["d"] = z.d.astype(str).str[:10]
m = rs.merge(z, on=["sym", "d"], how="inner")
m["tz"] = m.tz.astype(str).replace({"None": "—", "nan": "—"}); m["L"] = m.lsig.astype(str).replace({"None": "no L", "nan": "no L"})
m["hi"] = m.A >= 20; m["per"] = np.where(m.d < "2022-01-01", "18-21", "22-26")
g = m.groupby(["tz", "L"]).agg(n=("A", "size"), pA20=("hi", "mean"), A_mean=("A", "mean")).reset_index()
p = m.groupby(["tz", "L", "per"]).hi.mean().unstack()
g = g.merge(p.reset_index(), on=["tz", "L"], how="left")
g["pA20"] = (g.pA20 * 100).round(1); g["A_mean"] = g.A_mean.round(1); g["18-21"] = (g["18-21"] * 100).round(1); g["22-26"] = (g["22-26"] * 100).round(1)
g = g.sort_values("pA20", ascending=False); g.to_csv(f"{H}/tzl_all.csv", index=False)
order_tz = m.groupby("tz").hi.mean().sort_values(ascending=False).index.tolist()
main_L = ["L46", "L5", "L34", "L12", "L4", "L25", "L2", "L3", "no L"]
cell = lambda r: f"{r.pA20:.0f}" + ("" if r.n >= 1000 else f" ({r.n})")
M = g[g.L.isin(main_L)].set_index(["tz", "L"])
lines = ["| TZ \\ L | " + " | ".join(main_L) + " | TZ total |", "|" + "---|" * (len(main_L) + 2)]
tot = m.groupby("tz").hi.mean() * 100
for t in order_tz:
    row = [cell(M.loc[(t, L)]) if (t, L) in M.index else "·" for L in main_L]
    lines.append(f"| {t} | " + " | ".join(row) + f" | {tot[t]:.0f} |")
Ltot = m.groupby("L").hi.mean() * 100
lines.append("| L total | " + " | ".join(f"{Ltot.get(L, np.nan):.0f}" for L in main_L) + f" | {m.hi.mean()*100:.1f} |")
rare = g[~g.L.isin(main_L)].sort_values(["L", "pA20"], ascending=[True, False])
open(f"{H}/MATRIX.md", "w").write("# P(A ≥ 20) % by TZ × L (2018-01 … 2026-11, liquid scored bars; (n) shown when n < 1000; · = never)\n\n" + "\n".join(lines)
    + "\n\n## Rare L signals\n\n" + rare[["L", "tz", "n", "pA20", "A_mean"]].to_markdown(index=False) + "\n\nFull list with 2018-21 / 2022-26: tzl_all.csv\n")
print("\n".join(lines)); print(); print(rare[["L", "tz", "n", "pA20", "A_mean"]].to_string(index=False)); print("combos", len(g), "rare rows", len(rare))
print(g[g.n < 1000][["tz", "L", "n", "pA20", "18-21", "22-26"]].to_string(index=False))
