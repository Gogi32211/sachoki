"""Reader for the N0.3 mark store — the only way nodes should load marks.

  X, rows, names = marks.load(year, era)      X: CSR (bars × marks, padded to the CURRENT registry width)
                                              rows: lake bar index of each X row (−1 = no lake bar), names: mark names
Keys: hist DB rows carry the series id (e.g. 'IN~1'), prod rows the raw symbol — both are resolved against the lake bars here."""
import os, json
import numpy as np, pandas as pd
from scipy import sparse
from . import paths

_LAKE = {}


def _lake_index():
    if "idx" not in _LAKE:
        lb = pd.read_parquet(paths.BARS, columns=["sym", "series", "d"])
        n = np.arange(len(lb))
        _LAKE["sym"] = pd.Series(n, index=pd.MultiIndex.from_arrays([lb.sym, lb.d])).groupby(level=[0, 1]).first()
        _LAKE["ser"] = pd.Series(n, index=pd.MultiIndex.from_arrays([lb.series, lb.d])).groupby(level=[0, 1]).first()
        _LAKE["idx"] = True
    return _LAKE


def registry():
    return json.load(open(os.path.join(paths.MARKS_DIR, "registry.json")))


def load(year: int, era: str):
    reg = registry(); W = len(reg["marks"])
    X = sparse.load_npz(os.path.join(paths.MARKS_DIR, f"X_{era}_{year}.npz")).tocsr()
    if X.shape[1] < W:                                                       # marks added after this file was built → zero columns
        X = sparse.hstack([X, sparse.csr_matrix((X.shape[0], W - X.shape[1]))]).tocsr()
    K = pd.read_parquet(os.path.join(paths.MARKS_DIR, f"keys_{era}_{year}.parquet"))
    L = _lake_index(); k = pd.MultiIndex.from_arrays([K.ticker, K.d])
    rows = L["sym"].reindex(k).to_numpy()
    if era == "hist":
        r2 = L["ser"].reindex(k).to_numpy(); rows = np.where(np.isfinite(rows), rows, r2)
    rows = np.where(np.isfinite(rows), rows, -1).astype(np.int64)
    return X, rows, reg["marks"]
