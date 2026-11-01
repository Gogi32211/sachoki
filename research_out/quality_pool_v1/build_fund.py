"""N2 data — annual fundamentals per CIK from companyfacts.zip → one row per (cik, filed) 10-K with the five raw quantities."""
import json, zipfile, time
from datetime import date
import pandas as pd
Z = zipfile.ZipFile("/Volumes/QUANT_RESEARCH/source_data/sec/companyfacts.zip")
OUT = "/Volumes/QUANT_RESEARCH/source_data/sec/fund_annual.parquet"
DUR = {"GrossProfit", "Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "CostOfRevenue", "CostOfGoodsAndServicesSold",
       "OperatingIncomeLoss", "NetIncomeLoss", "NetCashProvidedByUsedInOperatingActivities"}
INST = {"Assets", "Liabilities", "LiabilitiesAndStockholdersEquity", "StockholdersEquity"}
t0 = time.time(); rows = []
names = [n for n in Z.namelist() if n.endswith(".json")]
for k, nm in enumerate(names):
    try:
        d = json.loads(Z.read(nm))
    except Exception:
        continue
    g = (d.get("facts") or {}).get("us-gaap") or {}
    cik = int(d.get("cik") or 0)
    per = {}          # (accn) -> {tag: value at the filing's fiscal period end}
    for tag in DUR | INST:
        for u in (g.get(tag, {}).get("units", {}).get("USD", [])):
            if u.get("form") not in ("10-K", "10-K/A") or not u.get("filed") or u.get("end") is None:
                continue
            if tag in DUR:
                if not u.get("start"): continue
                dd = (date.fromisoformat(u["end"]) - date.fromisoformat(u["start"])).days
                if not 350 <= dd <= 380: continue
            key = u["accn"]
            rec = per.setdefault(key, {"cik": cik, "accn": key, "filed": u["filed"], "fy_end": None})
            # keep the value for the LATEST period end reported in this filing (the current year)
            cur = rec.get(tag + "_end")
            if cur is None or u["end"] > cur:
                rec[tag] = u["val"]; rec[tag + "_end"] = u["end"]
                if tag == "Assets":
                    rec["fy_end"] = u["end"]
            # prior-year assets for growth: the instant one year before the latest
            if tag == "Assets":
                rec.setdefault("_assets_all", {})[u["end"]] = u["val"]
    for rec in per.values():
        aa = rec.pop("_assets_all", {})
        if rec.get("fy_end"):
            prev = [e for e in aa if 330 <= (date.fromisoformat(rec["fy_end"]) - date.fromisoformat(e)).days <= 400]
            rec["Assets_prev"] = aa[max(prev)] if prev else None
        rows.append({k_: v for k_, v in rec.items() if not k_.endswith("_end") or k_ == "fy_end"})
    if k % 2000 == 0:
        print(k, len(names), len(rows), round(time.time() - t0), flush=True)
df = pd.DataFrame(rows)
rev = df.get("Revenues").fillna(df.get("RevenueFromContractWithCustomerExcludingAssessedTax"))
cogs = df.get("CostOfRevenue").fillna(df.get("CostOfGoodsAndServicesSold"))
df["GP"] = df.get("GrossProfit").fillna(rev - cogs)
df["LIAB"] = df.get("Liabilities").fillna(df.get("LiabilitiesAndStockholdersEquity") - df.get("StockholdersEquity"))
df = df[df.Assets.notna() & (df.Assets > 0)].sort_values(["cik", "filed"])
df.to_parquet(OUT, index=False)
print("done", len(df), df.cik.nunique(), df.filed.min(), df.filed.max(), flush=True)
