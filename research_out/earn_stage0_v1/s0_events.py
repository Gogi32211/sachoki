"""EARN stage 0 · step 2 — canonical earnings-event table from the SEC bulk submissions archive (no prices, no outcomes).
Input : data/security_master.parquet (step 1) + /Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip
Output: data/sec_filings_raw.parquet (8-K / 6-K filings of the mapped CIKs) + data/earn_events.parquet (one row per series × event).
Rules (frozen before any outcome is looked at):
  · earnings filing = 8-K(/A) whose items contain 2.02 (or 12 before 2004-08-23, the pre-2.02 'Results of Operations' item);
    6-K(/A) only when primaryDocDescription mentions earnings / results / quarter / interim / financial statements (MEDIUM)
  · acceptanceDateTime is UTC → America/New_York; exact midnight ET = a date-only stamp → UNCERTAIN
  · BMO  (< 09:30 ET) → reaction = the same session (or the next session if the date is not a trading day)
    AMC  (>= 16:00 ET) → reaction = the next session;  09:30-16:00 → INTRADAY (UNCERTAIN, kept, flagged)
  · amendments flagged; filings of one CIK within 5 calendar days of an earlier earnings filing = one duplicate_group (first kept as primary)
  · series ↔ CIK: the event's CIK must equal the point-in-time lookup nearest to the event date (first / mid / last)
  · volume is never used to place or move an event"""
import os, io, re, json, zipfile, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; ZIP = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
M = pd.read_parquet(f"{OUT}/security_master.parquet")
ciks = sorted(set(pd.read_parquet(f"{OUT}/cik_intervals.parquet").cik.astype(str).str.zfill(10)))
log("mapped CIKs", len(ciks))
FORMS = {"8-K", "8-K/A", "6-K", "6-K/A"}; COLS = ["form", "filingDate", "acceptanceDateTime", "items", "accessionNumber", "reportDate", "primaryDocument", "primaryDocDescription"]
rows = []
with zipfile.ZipFile(ZIP) as z:
    names = set(z.namelist())
    for k, c in enumerate(ciks):
        main = f"CIK{c}.json"
        if main not in names: continue
        j = json.loads(z.read(main)); blocks = [j["filings"]["recent"]] + [json.loads(z.read(f["name"])) for f in j["filings"].get("files", []) if f["name"] in names]
        for b in blocks:
            n_ = len(b.get("form", []))
            for i in range(n_):
                if b["form"][i] in FORMS:
                    rows.append((c, j.get("name"), j.get("sicDescription"), *[(b.get(col) or [""] * n_)[i] for col in COLS]))
        if (k + 1) % 2000 == 0: log("CIKs read", k + 1, "filings", len(rows))
F = pd.DataFrame(rows, columns=["cik", "company", "sic_desc", *COLS]); F.to_parquet(f"{OUT}/sec_filings_raw.parquet", index=False)
log("8-K/6-K filings", len(F), F.form.value_counts().to_dict())

it = F["items"].fillna("").astype(str)
is202 = it.str.contains(r"(?:^|,)\s*2\.02") | (it.str.contains(r"(?:^|,)\s*12(?:,|$)") & (F.filingDate < "2004-08-23"))
desc = F.primaryDocDescription.fillna("").str.lower()
is6k = F.form.str.startswith("6-K") & desc.str.contains(r"earning|result|quarter|interim|financial statement")
E = F[(F.form.str.startswith("8-K") & is202) | is6k].copy()
E["form_class"] = np.where(E.form.str.startswith("8-K"), "8-K", "6-K"); E["is_amendment"] = E.form.str.endswith("/A")
acc = pd.to_datetime(E.acceptanceDateTime, utc=True, errors="coerce").dt.tz_convert("America/New_York")
E["accept_et"] = acc.dt.strftime("%Y-%m-%d %H:%M"); hm = acc.dt.hour * 60 + acc.dt.minute
E["accept_date"] = acc.dt.strftime("%Y-%m-%d").fillna(E.filingDate)
E["session"] = np.select([acc.isna() | (hm == 0), hm < 570, hm >= 960], ["DATE_ONLY", "BMO", "AMC"], "INTRADAY")
E["timing_quality"] = np.select([E.session.isin(["BMO", "AMC"]) & (E.form_class == "8-K"), E.session.isin(["BMO", "AMC"])], ["HIGH", "MEDIUM"], "UNCERTAIN")

# trading calendar = union of DB dates
cal = sorted(set(duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars").fetchdf().iloc[:, 0])
             | set(duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars").fetchdf().iloc[:, 0]))
cal = np.array(cal)
same_or_next = lambda d: cal[np.minimum(np.searchsorted(cal, d, side="left"), len(cal) - 1)]
next_after = lambda d: cal[np.minimum(np.searchsorted(cal, d, side="right"), len(cal) - 1)]
ad = E.accept_date.to_numpy().astype(str)
E["reaction_date"] = np.where(E.session == "AMC", next_after(ad), same_or_next(ad))
E = E.sort_values(["cik", "acceptanceDateTime"]).reset_index(drop=True)
gap = pd.to_datetime(E.accept_date).groupby(E.cik).diff().dt.days
E["duplicate_group"] = ((gap.isna()) | (gap > 5)).groupby(E.cik).cumsum().astype(int)
E["is_primary"] = ~E.duplicate_group.duplicated(keep="first") | (E.cik != E.cik.shift())
E["is_primary"] = E.groupby(["cik", "duplicate_group"]).cumcount() == 0

# attach to series through the canonical ticker–CIK intervals (step 1b): reaction_date inside [valid_from, valid_to]
I = pd.read_parquet(f"{OUT}/cik_intervals.parquet"); I["cik"] = I.cik.astype(str).str.zfill(10)
conf = M.set_index(["db", "series"]).mapping_confidence
EV = I.merge(E, on="cik", how="inner")
EV = EV[(EV.reaction_date >= EV.valid_from) & (EV.reaction_date <= EV.valid_to)].copy()
EV["ticker_asof_event"] = EV.sym; EV["mapping_confidence"] = conf.reindex(pd.MultiIndex.from_arrays([EV.db, EV.series])).to_numpy()
EV = EV[["series", "db", "ticker_asof_event", "cik", "company", "form", "form_class", "items", "accessionNumber", "reportDate", "primaryDocDescription",
         "accept_et", "session", "timing_quality", "reaction_date", "is_amendment", "duplicate_group", "is_primary", "mapping_confidence"]]
EV.to_parquet(f"{OUT}/earn_events.parquet", index=False)
log("events attached", len(EV), "primary", int(EV.is_primary.sum()), "series with events", EV.series.nunique())
