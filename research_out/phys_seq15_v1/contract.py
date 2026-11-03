"""PHYS_SEQ15_V1 data contract (no outcomes): the 20-year production-physics store (phys_vol7_ladders_v1/features.parquet)
joined to the Book21 frame by (series, d). Prints duplicates, join rate, state shares, invalid (warm-up) shares, and how often
the previous frame row is the same series."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401,E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
F = pd.read_parquet(f"{RO}/phys_vol7_ladders_v1/features.parquet", columns=["ticker", "d", "r", "c", "h", "m", "e", "estar", "k", "s", "reg", "ad", "gap"])
print("rows", len(F), "dup (ticker,d)", int(F.duplicated(["ticker", "d"]).sum()), "range", F.d.min(), F.d.max())
for col, bad in (("r", -1), ("c", -1), ("h", -1), ("m", -1), ("e", -1), ("k", -9), ("s", -9), ("reg", -1)):
    print(col, "invalid share", round(float((F[col] == bad).mean()), 4), F[col].value_counts(normalize=True).round(3).sort_index().to_dict())
print("estar", round(float(F.estar.mean()), 4), "ad", round(float(F.ad.mean()), 4), "gap", F.gap.value_counts(normalize=True).round(3).sort_index().to_dict())
bk = Book21(first="2004-01-02", last="2021-09-30")
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.to_numpy())
print("joined to Book21 by series", round(float((r >= 0).mean()), 4))
ok = bk.ok & np.isfinite(bk.A2) & (bk.atrp <= 0.10)
has = np.zeros(bk.n, bool); has[r[r >= 0]] = True
print("eligible Book21 rows (ATR<=10 %)", int(ok.sum()), "with physics", round(float(has[ok].mean()), 4))
ser = bk.B.series.to_numpy(); same = np.r_[False, ser[1:] == ser[:-1]]
print("prev frame row same series (eligible w/ physics)", round(float(same[ok & has].mean()), 4))
