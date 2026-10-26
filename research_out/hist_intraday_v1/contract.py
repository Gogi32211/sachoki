"""Contract: hist_intraday_features on the PRODUCTION 15m bars (RTH) vs the production 15m / 1h DB columns, 2025+ rows."""
import sys, json, os
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging, warnings; logging.disable(logging.WARNING); warnings.filterwarnings("ignore")
import duckdb, pandas as pd, numpy as np
from studio.db import tf_db_path
import hist_intraday_features as F
TK = ["AAPL", "AMD", "CAR", "SMCI", "RGTI", "KO", "XOM", "MRNA", "PLTR", "F"]
res = {}
c15 = duckdb.connect(tf_db_path("15m"), read_only=True); c1 = duckdb.connect(tf_db_path("1h"), read_only=True)
for tk in TK:
    p15 = c15.execute(f"SELECT date, open, high, low, close, volume, coalesce(t_sig,'') t_sig, coalesce(z_sig,'') z_sig, coalesce(l_sig,'') l_sig, coalesce(vol_bucket,'') vol_bucket, rsi_14, cci_20 FROM bars WHERE ticker='{tk}' ORDER BY date").fetchdf().drop_duplicates("date")
    p1 = c1.execute(f"SELECT date, open, close, volume, coalesce(t_sig,'') t_sig, coalesce(z_sig,'') z_sig, coalesce(bar_line5,'') bar_line5, coalesce(vol_bucket,'') vol_bucket, rsi_14, cci_20 FROM bars WHERE ticker='{tk}' ORDER BY date").fetchdf().drop_duplicates("date")
    df = p15[["open", "high", "low", "close", "volume"]].copy(); df.index = pd.to_datetime(p15.date).dt.tz_localize("UTC")
    df["_et"] = df.index.tz_convert("America/New_York")
    f15 = F.features(df, tk, "15m"); f1 = F.features(F.to_1h(df), tk, "1h")
    for tf, mine, prod, cols in (("15m", f15, p15, ["t_sig", "z_sig", "l_sig", "vol_bucket", "rsi_14", "cci_20"]),
                                 ("1h", f1, p1, ["open", "close", "volume", "t_sig", "z_sig", "bar_line5", "vol_bucket", "rsi_14", "cci_20"])):
        J = mine.merge(prod, on="date", suffixes=("_m", "_p")); J = J[J.date >= "2025-01-01"]
        r = res.setdefault(tf, {"rows": 0, "match": {c: 0 for c in cols}})
        r["rows"] += len(J)
        for col in cols:
            a, b = J[f"{col}_m"], J[f"{col}_p"]
            if col in ("rsi_14", "cci_20", "open", "close", "volume"):
                ok = np.isclose(pd.to_numeric(a, errors="coerce"), pd.to_numeric(b, errors="coerce"), rtol=1e-3, atol=0.15)
            else:
                ok = a.astype(str) == b.astype(str)
            r["match"][col] += int(np.sum(ok))
out = {tf: {"rows": r["rows"], **{c: round(100 * v / max(r["rows"], 1), 2) for c, v in r["match"].items()}} for tf, r in res.items()}
json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "contract.json"), "w"), indent=1)
print(json.dumps(out, indent=1))
