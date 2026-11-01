"""N1 data — SEC Insider Transactions Data Sets 2006Q1..2026Q1 → one parquet of non-derivative transactions (P and S) with owner
relationship / title and the filing's issuer symbol. Resumable (zips cached)."""
import os, io, time, zipfile, requests
import pandas as pd
UA = {"User-Agent": "sachoki-desktop research demetrashviligoga@gmail.com"}
OUT = "/Volumes/QUANT_RESEARCH/source_data/sec/form345"; os.makedirs(OUT, exist_ok=True)
qs = [f"{y}q{q}" for y in range(2006, 2027) for q in range(1, 5)]
qs = [x for x in qs if x <= "2026q1"]
rows = []
for q in qs:
    zf = f"{OUT}/{q}_form345.zip"
    if not os.path.exists(zf):
        r = requests.get(f"https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/{q}_form345.zip", headers=UA, timeout=300)
        if r.status_code != 200:
            print(q, "http", r.status_code, flush=True); continue
        open(zf, "wb").write(r.content); time.sleep(0.3)
    z = zipfile.ZipFile(zf)
    rd = lambda name, cols: pd.read_csv(io.BytesIO(z.read(name)), sep="\t", usecols=lambda c: c in cols, dtype=str, low_memory=False)
    sub = rd("SUBMISSION.tsv", {"ACCESSION_NUMBER", "FILING_DATE", "DOCUMENT_TYPE", "ISSUERCIK", "ISSUERTRADINGSYMBOL"})
    own = rd("REPORTINGOWNER.tsv", {"ACCESSION_NUMBER", "RPTOWNERCIK", "RPTOWNER_RELATIONSHIP", "RPTOWNER_TITLE"})
    tr = rd("NONDERIV_TRANS.tsv", {"ACCESSION_NUMBER", "TRANS_DATE", "TRANS_CODE", "TRANS_SHARES", "TRANS_PRICEPERSHARE",
                                   "TRANS_ACQUIRED_DISP_CD", "SHRS_OWND_FOLWNG_TRANS"})
    tr = tr[tr.TRANS_CODE.isin(["P", "S"])]
    own = own.drop_duplicates("ACCESSION_NUMBER")       # first reporting owner per filing
    m = tr.merge(sub, on="ACCESSION_NUMBER").merge(own, on="ACCESSION_NUMBER", how="left")
    m["q"] = q; rows.append(m); print(q, len(m), flush=True)
df = pd.concat(rows, ignore_index=True)
df["filing_date"] = pd.to_datetime(df.FILING_DATE, format="%d-%b-%Y", errors="coerce").dt.strftime("%Y-%m-%d")
for c in ("TRANS_SHARES", "TRANS_PRICEPERSHARE", "SHRS_OWND_FOLWNG_TRANS"):
    df[c] = pd.to_numeric(df[c], errors="coerce")
df["value"] = df.TRANS_SHARES * df.TRANS_PRICEPERSHARE
df.to_parquet(f"{OUT}/form345_ps.parquet", index=False)
print("done", len(df), df.filing_date.min(), df.filing_date.max(), df.TRANS_CODE.value_counts().to_dict(), flush=True)
