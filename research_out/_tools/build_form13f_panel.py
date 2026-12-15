"""13F stage 1: every SEC 13F zip → one row per (report period, CUSIP): holders (distinct filer CIKs), shares held, issuer name.
Kept: 13F-HR holdings reports that are NOT amendments (one per filer CIK x period: the latest filing), common-share lines only (SSHPRNAMTTYPE = SH, no PUT/CALL).
Only filings dated on or before the event day (first business day after period + 45 d) count; one filing per (CIK, period) across all zips. → panel/holdings_q.parquet"""
import os, io, glob, zipfile, time
import pandas as pd, numpy as np
D = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f"; t0 = time.time()
from pandas.tseries.holiday import USFederalHolidayCalendar
from pandas.tseries.offsets import CustomBusinessDay
BD = CustomBusinessDay(calendar=USFederalHolidayCalendar())
ZS = sorted(glob.glob(f"{D}/*.zip"))
def opener(zf):
    z = zipfile.ZipFile(zf); nm = {i.filename.rsplit("/", 1)[-1]: i.filename for i in z.infolist()}   # one zip keeps its tables in a sub-folder
    return lambda n, cols: pd.read_csv(io.BytesIO(z.read(nm[n])), sep="\t", usecols=lambda c: c in cols, dtype=str, low_memory=False, quoting=3, on_bad_lines="skip")
# pass 1: every filing, globally → one per (CIK, period): the latest non-amended 13F-HR filed ON OR BEFORE the event day
# (event day = first business day strictly after period + 45 d; review fix: late filings were not public at t)
SS = []
for zf in ZS:
    rd = opener(zf)
    sub = rd("SUBMISSION.tsv", {"ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"})
    cov = rd("COVERPAGE.tsv", {"ACCESSION_NUMBER", "ISAMENDMENT", "REPORTTYPE"})
    s = sub.merge(cov, on="ACCESSION_NUMBER", how="left")
    s = s[s.SUBMISSIONTYPE.isin(["13F-HR"]) & (s.ISAMENDMENT.fillna("N").str.upper() != "Y")].copy(); s["zip"] = os.path.basename(zf); SS.append(s)
S = pd.concat(SS, ignore_index=True)
S["fd"] = pd.to_datetime(S.FILING_DATE, format="%d-%b-%Y", errors="coerce"); S["per"] = pd.to_datetime(S.PERIODOFREPORT, format="%d-%b-%Y", errors="coerce")
S = S.dropna(subset=["fd", "per"]); S["t"] = (S.per + pd.Timedelta(days=45)) + BD
late = S.fd > S.t; print("filings", len(S), "late (after t) dropped", int(late.sum()), flush=True)
S = S[~late].sort_values("fd").drop_duplicates(["CIK", "per"], keep="last")          # global dedupe across zips
F = S.groupby("per").CIK.nunique().rename("filers").reset_index()
keep = set(S.ACCESSION_NUMBER)
out = []
for zf in ZS:
    rd = opener(zf)
    it = rd("INFOTABLE.tsv", {"ACCESSION_NUMBER", "NAMEOFISSUER", "CUSIP", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL"})
    it = it[it.ACCESSION_NUMBER.isin(keep) & (it.SSHPRNAMTTYPE == "SH") & it.PUTCALL.isna()]
    it["sh"] = pd.to_numeric(it.SSHPRNAMT, errors="coerce"); it["CUSIP"] = it.CUSIP.str.upper().str.strip().str[:9]
    m = it.merge(S[["ACCESSION_NUMBER", "CIK", "per", "fd"]], on="ACCESSION_NUMBER")
    out.append(m[["per", "CUSIP", "CIK", "sh", "fd", "NAMEOFISSUER"]])
    print(f"[{time.time()-t0:4.0f}s]", os.path.basename(zf), "lines", len(m), flush=True)
M = pd.concat(out, ignore_index=True)
G = M.groupby(["per", "CUSIP"]).agg(holders=("CIK", "nunique"), shares=("sh", "sum"), fd_med=("fd", "median"), name=("NAMEOFISSUER", "first")).reset_index()
G = G.merge(F, on="per", how="left"); G["knowable"] = G.per + pd.Timedelta(days=45)
G.to_parquet(f"{D}/panel/holdings_q.parquet", index=False)
print("done", len(G), "periods", G.per.nunique(), G.per.min(), G.per.max(), "| cusips", G.CUSIP.nunique(), "| >=10 holders", G[G.holders >= 10].CUSIP.nunique(), flush=True)
print(G.groupby("per").agg(cusips=("CUSIP", "size"), filers=("filers", "first")).tail(8).to_string())
