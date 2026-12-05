"""Z_GREEN_A_V1 — features only (reads NO outcome: no R2 / M2 / A2, no forward bar). usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/z_green_a_v1/features.py
Freezes the two nightly-rebuilt inputs into one snapshot keyed by (sym, d), 2017-12-01 .. 2026-10-28:
  A, A_dec   data/row_score.parquet (N6.1, frozen points v3 sha 780d9b955008b173; liquid mask close ≥ 8 & $vol ≥ 3 M; same-day decile)
  tz         zone_pcross daily store (t_sig else z_sig of the Superchart TZ row; candle geometry of bar t vs t−1)
  n_scored   how many scored rows the symbol had BEFORE this bar in row_score (warm-up guard; WARN 'A zeros on first bars')
Everything is known at the close of bar t. Output data/feat.parquet + data/features_meta.json (sha256[:16])."""
import os, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
LO, HI = "2017-12-01", "2026-10-28"
TZP = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]

rs = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A", "A_dec"])
rs["sym"] = rs.sym.astype(str); rs["d"] = rs.d.astype(str).str[:10]
rs = rs.sort_values(["sym", "d"]); rs["n_scored"] = rs.groupby("sym").cumcount().astype(np.int32)
rs = rs[(rs.d >= LO) & (rs.d <= HI)]
z = pd.read_parquet(TZP, columns=["sym", "d", "tz"], filters=[("d", ">=", LO)])
z["sym"] = z.sym.astype(str); z["d"] = z.d.astype(str).str[:10]; z = z[z.d <= HI]
z["tz"] = z.tz.astype(str).where(z.tz.notna(), "")
z.loc[z.tz.isin(["None", "nan"]), "tz"] = ""
log("row_score", len(rs), "tz rows", len(z))
F = z.merge(rs, on=["sym", "d"], how="outer").sort_values(["sym", "d"]).reset_index(drop=True)
F["tz"] = F.tz.fillna("")
F["A"] = F.A.astype("float32"); F["A_dec"] = F.A_dec.astype("float32"); F["n_scored"] = F.n_scored.astype("float32")
assert not F.duplicated(["sym", "d"]).any()
out = f"{H}/data/feat.parquet"; F.to_parquet(out, index=False)
meta = {"rows": int(len(F)), "first": F.d.min(), "last": F.d.max(), "feat_sha16": sha(out),
        "row_score_sha16": sha(f"{ROOT}/data/row_score.parquet"), "tz_store_sha16": sha(TZP),
        "tz_codes": F.tz.value_counts().to_dict(), "A_known": int(F.A.notna().sum()), "tz_known": int((F.tz != "").sum())}
json.dump(meta, open(f"{H}/data/features_meta.json", "w"), indent=1)
log({k: v for k, v in meta.items() if k != "tz_codes"}); log("tz codes", meta["tz_codes"])
