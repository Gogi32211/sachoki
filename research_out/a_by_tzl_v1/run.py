"""A_BY_TZL_V1 — DESCRIPTIVE frequency (user 2026-12-01 "magali A ufro xshirad romel TZL barebzea"). No outcomes.
Scored bars (row_score.parquet, liquid mask, 2018-01 … 2026-11) joined to the daily TZ / L codes (zone_pcross daily store) on (sym, d).
Per TZ code, per L code and per TZ×L pair: P(A ≥ 20 | code), mean A, lift = share among A ≥ 20 bars / share among all bars, and the same
in 2018-21 vs 2022-26 (stability)."""
import os, sys, json
import numpy as np, pandas as pd
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
rs = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A"]); rs["sym"] = rs.sym.astype(str); rs["d"] = rs.d.astype(str).str[:10]
z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz", "lsig"], filters=[("d", ">=", "2018-01-01")])
z["sym"] = z.sym.astype(str); z["d"] = z.d.astype(str).str[:10]; z["tz"] = z.tz.astype(str); z["lsig"] = z.lsig.astype(str)
m = rs.merge(z, on=["sym", "d"], how="inner"); print("joined", len(m), "of", len(rs), flush=True)
m["hi"] = m.A >= 20; m["per"] = np.where(m.d < "2022-01-01", "2018-21", "2022-26")
m["tzl"] = m.tz.where(m.tz != "None", "—") + " · " + m.lsig.where(m.lsig != "None", "—")
base = m.hi.mean(); res = {"bars": int(len(m)), "share_A>=20": round(float(base), 4), "tables": {}}
def table(col, min_n=2000):
    g = m.groupby(col).agg(n=("A", "size"), A_mean=("A", "mean"), pA20=("hi", "mean"))
    g["lift"] = g.pA20 / base
    for p in ("2018-21", "2022-26"):
        s = m[m.per == p]; b = s.hi.mean(); gp = s.groupby(col).hi.mean() / b; g[f"lift_{p}"] = gp
    g = g[g.n >= min_n].sort_values("lift", ascending=False)
    return g.round(3)
for col in ("tz", "lsig", "tzl"):
    t = table(col); res["tables"][col] = t.reset_index().to_dict("records")
    print(f"\n=== {col} (A≥20 base {base*100:.1f} %)"); print(t.head(14).to_string()); print("..."); print(t.tail(6).to_string())
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
