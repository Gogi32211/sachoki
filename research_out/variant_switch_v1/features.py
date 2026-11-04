"""VARIANT_SWITCH_V1 — fires of the frozen families (spec.json) with family / option labels. NO outcomes are read."""
import os, json, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SP = json.load(open(f"{H}/spec.json"))["families"]
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
F["d"] = F.d.astype(str).str[:10]
rows = []
for fam, opts in SP.items():
    if fam == "note":
        continue
    g = F[F.setup.isin(opts)].copy(); g["family"] = fam; g["parent"] = g.setup == opts[0]; rows.append(g)
    print(fam, {o: int((g.setup == o).sum()) for o in opts})
X = pd.concat(rows, ignore_index=True).drop_duplicates(["setup", "ticker", "d"])
X.to_parquet(f"{H}/data/fam.parquet", index=False)
print("rows", len(X))
