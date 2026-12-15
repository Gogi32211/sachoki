"""Point-in-time CUSIP → trading symbol for the 13F panel, via issuer names.

Form 3/4/5 SUBMISSION tables (sec/form345/*.zip) carry ISSUERCIK, ISSUERNAME and the ISSUERTRADINGSYMBOL in use on each filing
date — including issuers that were later acquired or delisted (OpenFIGI no longer knows those).
1. issuer names → normalised key; 13F NAMEOFISSUER → same key.
2. CUSIP → CIK by vote: for every 13F period, issuers whose key matches and that filed within [per−365 d, per+120 d];
   the CIK with the most matching periods wins (ties / no unique match → unmapped).
3. symbol as of a date = the CIK's most frequent symbol among its filings in the 365 d up to that date (helper table written).
Outputs panel/cusip_cik.parquet (CUSIP, cik, votes, periods, share) and panel/cik_sym_q.parquet (cik, q_end, sym, n).
No price or return data is read."""
import glob, os, re, zipfile, io, sys
import numpy as np, pandas as pd

P = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f/panel"; F345 = "/Volumes/QUANT_RESEARCH/source_data/sec/form345"
STOP = set("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC NEW THE COM CL CLASS A B C SHS SH SHARES ORD ORDINARY "
           "NV N V SA AG SE LP L P LLC DE DEL MD PA NY NJ TX CA NV OH ADR ADS SPONSORED SPON REP REG COMMON STOCK STK PAR "
           "USD US IRELAND F CAP HLDG HLDGS HOLDING HOLDINGS GROUP GRP".split())
ABBR = {"INTL": "INTERNATIONAL", "INTERNATL": "INTERNATIONAL", "TECHNOLOGIES": "TECH", "TECHNOLOGY": "TECH", "TECHS": "TECH",
        "SYS": "SYSTEMS", "FINL": "FINANCIAL", "PHARMACEUTICALS": "PHARMA", "PHARMACEUTICAL": "PHARMA", "PHARMS": "PHARMA",
        "COMMUNICATIONS": "COMM", "COMMUNICATION": "COMM", "COMMUNICATNS": "COMM", "SVCS": "SERVICES", "SVC": "SERVICES",
        "MGMT": "MANAGEMENT", "BANCORPORATION": "BANCORP", "ENTMT": "ENTERTAINMENT", "PPTYS": "PROPERTIES", "PROPERTIES": "PROPERTIES",
        "RES": "RESOURCES", "ENERGY": "ENERGY", "INDS": "INDUSTRIES", "LABS": "LABORATORIES", "MFG": "MANUFACTURING",
        "AMER": "AMERICA", "AMERN": "AMERICAN", "NATL": "NATIONAL", "SOLUTIONS": "SOLUTIONS", "THERAPEUTICS": "THERAPEUTICS",
        "THERAPEUTIC": "THERAPEUTICS", "ELEC": "ELECTRIC", "ELECTR": "ELECTRIC", "INVT": "INVESTMENT", "RLTY": "REALTY"}


def norm(s):
    s = str(s).upper().replace("&", " AND ")
    s = re.sub(r"/[A-Z]{2,3}/?", " ", s)                       # /DE/, /MD/ state tags
    toks = [ABBR.get(t, t) for t in re.sub(r"[^A-Z0-9 ]", " ", s).split()]
    toks = [t for t in toks if t not in STOP]
    return " ".join(toks)


def clean_sym(s):
    s = str(s).upper().strip()
    s = re.split(r"[;,]| AND ", s)[0]
    s = s.split(":")[-1].strip()
    s = re.sub(r"[^A-Z0-9.\-]", "", s.split(" ")[-1] if " " in s else s).replace("-", ".")
    return s if 1 <= len(s) <= 6 else ""


def load_345():
    out = []
    for z in sorted(glob.glob(f"{F345}/*_form345.zip")):
        with zipfile.ZipFile(z) as zf:
            nm = [n for n in zf.namelist() if os.path.basename(n) == "SUBMISSION.tsv"][0]
            d = pd.read_csv(io.BytesIO(zf.read(nm)), sep="\t", dtype=str, usecols=["FILING_DATE", "ISSUERCIK", "ISSUERNAME", "ISSUERTRADINGSYMBOL"],
                            on_bad_lines="skip", quoting=3)
        d["fd"] = pd.to_datetime(d.FILING_DATE, format="%d-%b-%Y", errors="coerce")
        out.append(d.dropna(subset=["fd", "ISSUERCIK"]))
        print(os.path.basename(z), len(d), flush=True)
    S = pd.concat(out, ignore_index=True)
    S["cik"] = S.ISSUERCIK.str.lstrip("0"); S["key"] = S.ISSUERNAME.map(norm); S["sym"] = S.ISSUERTRADINGSYMBOL.fillna("").map(clean_sym)
    S["q"] = S.fd.dt.to_period("Q").dt.end_time.dt.normalize()
    return S


if __name__ == "__main__":
    S = load_345()
    # issuer key presence per quarter
    IK = S[S.key != ""].groupby(["key", "q", "cik"]).size().rename("n").reset_index()
    CS = S[S.sym != ""].groupby(["cik", "q", "sym"]).size().rename("n").reset_index()
    CS.to_parquet(f"{P}/cik_sym_q.parquet", index=False)
    G = pd.read_parquet(f"{P}/holdings_q.parquet", columns=["per", "CUSIP", "name", "holders"])
    G = G[G.holders >= 10].copy(); G["key"] = G.name.map(norm); G = G[G.key != ""]
    qs = np.sort(IK.q.unique())
    votes = []
    for p, g in G.groupby("per"):
        lo, hi = p - pd.Timedelta(days=365), p + pd.Timedelta(days=120)
        ik = IK[(IK.q >= lo) & (IK.q <= hi)].groupby(["key", "cik"]).n.sum().reset_index()
        ku = ik.groupby("key").cik.nunique(); ik = ik[ik.key.map(ku) == 1]          # key must point to ONE issuer in the window
        m = g.merge(ik[["key", "cik"]], on="key", how="inner")
        votes.append(m[["CUSIP", "per", "cik"]])
        print(p.date(), len(g), "matched", len(m), flush=True)
    V = pd.concat(votes, ignore_index=True)
    per_n = G.groupby("CUSIP").per.nunique().rename("periods")
    vc = V.groupby(["CUSIP", "cik"]).size().rename("votes").reset_index().sort_values("votes")
    tot = vc.groupby("CUSIP").votes.transform("sum"); vc["share"] = vc.votes / tot
    best = vc.drop_duplicates("CUSIP", keep="last").merge(per_n, on="CUSIP")
    best = best[best.share >= 0.8]
    best.to_parquet(f"{P}/cusip_cik.parquet", index=False)
    print("cusips", G.CUSIP.nunique(), "mapped_to_cik", len(best))
