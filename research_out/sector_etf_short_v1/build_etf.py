"""SECTOR_ETF_SHORT_V1 — ETF daily OHLCV from Massive grouped daily files (no outcomes). usage: python build_etf.py
Raw (unadjusted) bars; split seams are detected (|overnight log ratio| matching a k:1 split) and back-adjusted."""
import glob, gzip, json, os
import multiprocessing as mp
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
SECT = ["XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC"]
IND = ["SMH", "SOXX", "IBB", "XBI", "KRE", "KBE", "XHB", "ITB", "XME", "XOP", "OIH", "XRT", "IYR", "IYT", "GDX", "XPH", "KIE", "IGV",
       "IHI", "XES", "IYZ"]
WANT = set(SECT + IND + ["SPY"])
FILES = sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz"))


def one(p):
    d = os.path.basename(p)[:10]
    try:
        return [(r["T"], d, r.get("o"), r.get("h"), r.get("l"), r.get("c"), r.get("v")) for r in json.load(gzip.open(p)) if r.get("T") in WANT]
    except Exception as ex:
        print("ERR", p, repr(ex)[:100], flush=True); return []


if __name__ == "__main__":
    with mp.get_context("fork").Pool(6) as pool:
        res = pool.map(one, FILES, chunksize=40)
    X = pd.DataFrame([x for r in res for x in r], columns=["sym", "d", "o", "h", "l", "c", "v"]).dropna(subset=["o", "h", "l", "c"])
    X = X.drop_duplicates(["sym", "d"]).sort_values(["sym", "d"]).reset_index(drop=True)
    # split seams: overnight open/prev close ratio near k or 1/k (k = 2,3,4,5,10) with |log| > 0.5
    seams = []
    for s, g in X.groupby("sym"):
        r = (g.o / g.c.shift()).to_numpy()
        for i in np.flatnonzero(np.abs(np.log(r)) > 0.5):
            k = 1 / r[i]
            seams.append((s, g.d.iloc[i], round(float(r[i]), 4)))
            for kk in (2, 3, 4, 5, 10, 0.5, 1 / 3, 0.25, 0.2, 0.1):
                if abs(k / kk - 1) < 0.08:
                    m = (X.sym == s) & (X.d < g.d.iloc[i])
                    X.loc[m, ["o", "h", "l", "c"]] /= kk; X.loc[m, "v"] *= kk
                    break
    print("seams", seams)
    X.to_parquet(f"{H}/data/etf_1d.parquet", index=False)
    print(X.groupby("sym").d.agg(["min", "max", "size"]).to_string())
