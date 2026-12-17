"""CORE_SAT_V1 features — the satellite's signal list (no outcomes are read here).
Arm = the three edge families that survived the 20-year retest (2026-10, project_hist_retest_20y) and the as-traded universe fix
(2026-12-17): every Edge setup whose name contains 'Coil-Floor' (CF), '🏆RS' (RS) or '🕐DR' (DR).
  hist 2004-21 : research_out/edge_hist_v1 + edge_hist_v2 fires + edge_fires_traded/fires_added_v* (bars under the old adjusted $5)
  prod 2021-26 : data/brain_edge_fires.parquet codes 🧊CF, 🕐DR, 🔄DR, 🎯T1RS, 🎯T3RS and any code containing 🏆 (HOLDOUT, descriptive)
Output data/fires.parquet: key (raw sym or hist series id), d, fam, src."""
import os, glob, json
import pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")]
              + [pd.read_parquet(f, columns=["setup", "ticker", "d"]) for f in sorted(glob.glob(f"{RO}/edge_fires_traded/fires_added_v*.parquet"))])
F["d"] = F.d.astype(str).str[:10]
def fam(s):
    return "CF" if "Coil-Floor" in s else ("RS" if "🏆RS" in s else ("DR" if "🕐DR" in s else None))
F["fam"] = F.setup.map(fam); F = F[F.fam.notna() & (F.d <= "2021-09-30")]
Hh = F.groupby(["ticker", "d"]).fam.agg(lambda x: "+".join(sorted(set(x)))).reset_index().rename(columns={"ticker": "key"}); Hh["src"] = "hist"
P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]
P = P.assign(code=P.codes.str.split(" ")).explode("code"); P = P[P.code.fillna("") != ""]
pf = {"🧊CF": "CF", "🕐DR": "DR", "🔄DR": "DR", "🎯T1RS": "RS", "🎯T3RS": "RS"}
P["fam"] = P.code.map(lambda c: pf.get(c, "RS" if "🏆" in c else None)); P = P[P.fam.notna() & (P.d >= "2021-10-01")]
Pp = P.groupby(["ticker", "d"]).fam.agg(lambda x: "+".join(sorted(set(x)))).reset_index().rename(columns={"ticker": "key"}); Pp["src"] = "prod"
OUT = pd.concat([Hh, Pp], ignore_index=True).sort_values(["d", "key"]).reset_index(drop=True)
assert not OUT.duplicated(["key", "d"]).any()
OUT.to_parquet(f"{H}/data/fires.parquet", index=False)
meta = {"rows": len(OUT), "by_src": OUT.src.value_counts().to_dict(), "by_year": OUT.d.str[:4].value_counts().sort_index().to_dict(),
        "fam": OUT.fam.value_counts().to_dict(), "hist_setups": sorted(F.setup.unique().tolist())}
json.dump(meta, open(f"{H}/data/fires_meta.json", "w"), ensure_ascii=False, indent=1); print(json.dumps(meta, ensure_ascii=False)[:1500])
