"""TZZT_RECLAIM_V1 — features only (reads NO outcome: no R2 / A2, no forward bar). usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/tzzt_reclaim_v1/features.py
Snapshot of the Superchart TZ code per (sym, d) from the zone_pcross daily store (causal: candle geometry of bar t vs t−1,
known at the close of t), 2004-01-02 .. 2026-12-18. Output data/feat.parquet + data/features_meta.json (sha256[:16])."""
import os, json, hashlib, time
import pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
TZP = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
z = pd.read_parquet(TZP, columns=["sym", "d", "tz"])
z["sym"] = z.sym.astype(str); z["d"] = z.d.astype(str).str[:10]
z = z[z.tz.notna() & ~z.tz.astype(str).isin(["", "None", "nan"])].copy(); z["tz"] = z.tz.astype(str)
assert not z.duplicated(["sym", "d"]).any()
z = z.sort_values(["sym", "d"]).reset_index(drop=True)
out = f"{H}/data/feat.parquet"; z.to_parquet(out, index=False)
meta = {"rows": int(len(z)), "first": z.d.min(), "last": z.d.max(), "feat_sha16": sha(out), "tz_store_sha16": sha(TZP),
        "tz_codes": z.tz.value_counts().to_dict()}
json.dump(meta, open(f"{H}/data/features_meta.json", "w"), indent=1)
log({k: v for k, v in meta.items() if k != "tz_codes"}); log("codes", meta["tz_codes"])
