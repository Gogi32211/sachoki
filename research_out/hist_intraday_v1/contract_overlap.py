"""Contract on the true overlap: features from the RAW API 15m history (hist_intraday_fetch, 2003→2021-12) vs the
production 15m / 1h DB columns on 2021-10-01..2021-12-31 (production warm-up starts 2021-07-02)."""
import sys, json, os
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging, warnings; logging.disable(logging.WARNING); warnings.filterwarnings("ignore")
import duckdb, pandas as pd, numpy as np
from studio.db import tf_db_path
import hist_intraday_features as F
TK = ["AAPL", "AMD", "CAR", "SMCI", "KO", "XOM", "MRNA", "F", "JPM", "NVDA", "TSLA", "MSFT"]
res = {}; c15 = duckdb.connect(tf_db_path("15m"), read_only=True); c1 = duckdb.connect(tf_db_path("1h"), read_only=True)
for tk in TK:
    import glob as _g
    cand = sorted(_g.glob(f"{F.SRC}/{tk}.parquet") + _g.glob(f"{F.SRC}/{tk}~*.parquet"), key=lambda x: (len(x), x))
    if not cand: continue
    raw = pd.read_parquet(cand[-1]); d15 = F.rth_15m(raw)          # the latest series of the symbol (reaches 2021-12)
    f15 = F.features(d15, tk, "15m"); f1 = F.features(F.to_1h(d15), tk, "1h")
    q = "date BETWEEN TIMESTAMP '2021-10-01' AND TIMESTAMP '2021-12-31 23:59'"
    p15 = c15.execute(f"SELECT date, coalesce(t_sig,'') t_sig, coalesce(z_sig,'') z_sig, coalesce(l_sig,'') l_sig, coalesce(vol_bucket,'') vol_bucket, rsi_14, cci_20, volume FROM bars WHERE ticker='{tk}' AND {q}").fetchdf().drop_duplicates("date")
    p1 = c1.execute(f"SELECT date, coalesce(t_sig,'') t_sig, coalesce(z_sig,'') z_sig, coalesce(bar_line5,'') bar_line5, coalesce(vol_bucket,'') vol_bucket, rsi_14, cci_20, volume FROM bars WHERE ticker='{tk}' AND {q}").fetchdf().drop_duplicates("date")
    for tf, mine, prod, cols in (("15m", f15, p15, ["t_sig", "z_sig", "l_sig", "vol_bucket", "rsi_14", "cci_20", "volume"]),
                                 ("1h", f1, p1, ["t_sig", "z_sig", "bar_line5", "vol_bucket", "rsi_14", "cci_20", "volume"])):
        J = mine.merge(prod, on="date", suffixes=("_m", "_p")); r = res.setdefault(tf, {"rows": 0, "prod_rows": 0, "match": {c: 0 for c in cols}})
        r["rows"] += len(J); r["prod_rows"] += len(prod)
        for col in cols:
            a, b = J[f"{col}_m"], J[f"{col}_p"]
            ok = (np.isclose(pd.to_numeric(a, errors="coerce"), pd.to_numeric(b, errors="coerce"), rtol=2e-2, atol=0.6) if col in ("rsi_14", "cci_20", "volume") else (a.astype(str) == b.astype(str)))
            r["match"][col] += int(np.sum(ok))
out = {tf: {"rows_matched_on_date": r["rows"], "prod_rows": r["prod_rows"], **{c: round(100 * v / max(r["rows"], 1), 2) for c, v in r["match"].items()}} for tf, r in res.items()}
json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "contract_overlap.json"), "w"), indent=1); print(json.dumps(out, indent=1))
