"""ZONE_ACCUM_V1 — SEC XBRL shares outstanding (dei:EntityCommonStockSharesOutstanding) per mapped ticker. No outcomes.
writes data/shares_xbrl.parquet: sym, cik, end, filed, form, val"""
import json, os, zipfile, sys
from multiprocessing import Pool
import pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ZIP = "/Volumes/QUANT_RESEARCH/source_data/sec/companyfacts.zip"
MAP = json.load(open("/Volumes/QUANT_RESEARCH/source_data/massive/cik_ticker.json"))


def work(ciks):
    out = []; z = zipfile.ZipFile(ZIP); names = set(z.namelist())
    for cik in ciks:
        fn = f"CIK{int(cik):010d}.json"
        if fn not in names:
            continue
        try:
            j = json.loads(z.read(fn))
        except Exception:
            continue
        d = j.get("facts", {}).get("dei", {}).get("EntityCommonStockSharesOutstanding", {}).get("units", {}).get("shares", [])
        for x in d:
            out.append((MAP[cik], int(cik), x.get("end"), x.get("filed"), x.get("form"), float(x.get("val") or 0)))
    return out


if __name__ == "__main__":
    ciks = list(MAP); chunks = [ciks[i::24] for i in range(24)]; rows = []
    with Pool(4) as p:
        for r in p.imap_unordered(work, chunks):
            rows += r; print(len(rows), flush=True)
    df = pd.DataFrame(rows, columns=["sym", "cik", "end", "filed", "form", "val"]).drop_duplicates()
    df = df[df.val > 0].sort_values(["sym", "end", "filed"])
    df.to_parquet(f"{H}/data/shares_xbrl.parquet", index=False)
    print("rows", len(df), "syms", df.sym.nunique(), "filed range", df.filed.min(), df.filed.max())
