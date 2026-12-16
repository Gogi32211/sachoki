"""RESID_DELTA_SHORT_V1 features — NO outcomes. Liquid-500 EVAL rows (up_combo_mine_v1 rows: row, sym, d) joined on (sym, d) to
resid_delta_v1/data/l500_daily.parquet (built by resid_delta_v1/build.py --l500; residual = 1m-polarity delta share minus a causal
250-day OLS fit on the day's candle; all known at the close of t). Columns: row, sym, d, resid_z, dpct, cand_dpct.
-> data/rows.parquet, data/meta.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
E = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); E["d"] = E.d.astype(str)
L = pd.read_parquet(f"{RO}/resid_delta_v1/data/l500_daily.parquet", columns=["sym", "d", "resid_z", "dpct", "cand_dpct"])
L["d"] = L.d.dt.strftime("%Y-%m-%d")
E = E.merge(L, on=["sym", "d"], how="inner"); E = E[np.isfinite(E.resid_z)].reset_index(drop=True)
bk = Book21(first="2004-01-02", last="2026-12-31")
assert (bk.D.astype(str)[E.row.to_numpy()] == E.d.to_numpy()).all(), "row/date misaligned"
assert (np.asarray(bk.B["sym"]).astype(str)[E.row.to_numpy()] == E.sym.to_numpy()).all(), "row/sym misaligned"
E.to_parquet(f"{H}/data/rows.parquet", index=False)
meta = {"rows": len(E), "dup_row": int(E.row.duplicated().sum()), "syms": int(E.sym.nunique()), "d_min": E.d.min(), "d_max": E.d.max(),
        "names_per_day_median": int(E.groupby("d").size().median()), "rows_by_year": E.groupby(E.d.str[:4]).size().to_dict()}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(meta))
