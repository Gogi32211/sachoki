"""HLRS_HIST_V1 data contract (spec 'data_contract'). No outcome is read. Writes CONTRACT.json."""
import os, sys, json
import numpy as np, pandas as pd, pyarrow.parquet as pq
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, os.path.join(ROOT, "backend"))
res = {}
# (a) verdict 2021-08..12
O = pd.read_parquet(f"{H}/data/anat_A.parquet"); O = O[(O.d >= "2021-08-01") & (O.d <= "2021-12-31")]
A = pq.read_table(os.path.join(ROOT, "data", "anatomy_signals.parquet"), columns=["ticker", "date", "v"]).to_pandas()
A["d"] = A.date.astype(str).str[:10]; A = A[(A.d >= "2021-08-01") & (A.d <= "2021-12-31")]
J = O.merge(A.rename(columns={"ticker": "sym", "v": "v_app"}), on=["sym", "d"])
bo, ba = J.v.isin(["rev", "shake"]), J.v_app.isin(["rev", "shake"])
res["a_verdict"] = {"matched": int(len(J)), "share_equal": round(float((J.v.fillna("") == J.v_app.fillna("")).mean()), 4),
                    "bottom_jaccard": round(float((bo & ba).sum() / max((bo | ba).sum(), 1)), 4), "ours": J.v.value_counts().to_dict(), "app": J.v_app.value_counts().to_dict()}
# (b) HL 2022-03..08 on the B22 sample
from analytics.engine import Store
st = Store.get(); days = np.asarray(st.days)
sam = set(pd.read_parquet(f"{H}/data/sessions_B22.parquet").series.unique())
sym = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet", columns=["sym"]).sym.to_numpy()
app = set()
for nm in ("T|▽△|HL💪🏆 +10%+", "T|▽△|HL💪🏆 <10%"):
    r = st.atom_rows(nm); d = days[np.asarray(st.day[r])]; s = sym[r]
    app |= {(a, b) for a, b in zip(s, d) if a in sam and "2022-03-01" <= b <= "2022-08-31"}
HL = pd.read_parquet(f"{H}/data/hl_B22.parquet"); HL = HL[HL.hl & (HL.d >= "2022-03-01") & (HL.d <= "2022-08-31")]
ours = set(zip(HL.sym, HL.d))
res["b_hl"] = {"tickers": len(sam), "ours": len(ours), "app": len(app), "both": len(ours & app), "jaccard": round(len(ours & app) / max(len(ours | app), 1), 4)}
a, b = res["a_verdict"], res["b_hl"]
res["pass"] = bool(a["matched"] >= 50000 and a["share_equal"] >= 0.90 and a["bottom_jaccard"] >= 0.70 and b["jaccard"] >= 0.60)
res["verdict"] = "PASS" if res["pass"] else "FAIL -> study STOPPED (spec data_contract)"
json.dump(res, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(res, indent=1, ensure_ascii=False))
