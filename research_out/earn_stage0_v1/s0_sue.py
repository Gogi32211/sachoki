"""EARN stage 0 · step 4 — SUE (standardized unexpected earnings) per earnings event from SEC XBRL companyfacts (no prices, no outcomes).
Input : /Volumes/QUANT_RESEARCH/source_data/sec/companyfacts.zip (bulk XBRL, downloaded 2026-10-29) + data/earn_timing.parquet
Output: data/eps_quarters.parquet (one row per CIK × fiscal quarter, first-reported) · data/earn_sue.parquet (one row per event) · SUE_QC.json
Rules (frozen 2026-10-29, before any earnings outcome is looked at):
  · EPS concept per filing: us-gaap EarningsPerShareDiluted → EarningsPerShareBasicAndDiluted → EarningsPerShareBasic (USD/shares);
    forms 10-Q / 10-K / 10-QT / 10-KT only (amendments excluded → first-reported values)
  · surprise is measured INSIDE ONE FILING: d = this quarter − the same quarter a year earlier as printed in the same filing
    (the comparative is restated on the filing's own share basis, so splits cannot create fake surprises)
  · quarter = duration 70-115 days; Q4 = the 10-K's own quarter if printed, else (FY − 9M) of the 10-K minus (FY − 9M) of the prior
    year, with the 9M values taken from the same fiscal year's Q3 10-Q (flagged q4_derived)
  · per CIK × quarter end the EARLIEST filing wins; SUE = d / sd(d of the previous 8 quarters, ≥ 4, ddof 1), seasonal random walk, no drift
  · event → quarter: latest quarter end with end < release date ≤ end + 100 days; the first event per quarter is primary
  · no price, volume or return is read here"""
import os, json, zipfile, time
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); D = f"{H}/data"; ZIP = "/Volumes/QUANT_RESEARCH/source_data/sec/companyfacts.zip"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
CONCEPTS = ["EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted", "EarningsPerShareBasic"]
FORMS = {"10-Q", "10-K", "10-QT", "10-KT"}
E = pd.read_parquet(f"{D}/earn_timing.parquet")
ciks = sorted(set(E.cik.astype(str).str.zfill(10)))
log("event CIKs", len(ciks))


def dur(a, b):
    return (pd.Timestamp(b) - pd.Timestamp(a)).days


def kind(dd):
    return "Q" if 70 <= dd <= 115 else "6M" if 160 <= dd <= 200 else "9M" if 250 <= dd <= 295 else "FY" if 340 <= dd <= 380 else None


def near(ends, target, lo=350, hi=380):
    """value key whose end is lo..hi days before target"""
    c = [e for e in ends if lo <= (pd.Timestamp(target) - pd.Timestamp(e)).days <= hi]
    return max(c) if c else None


def per_cik(j):
    g = j.get("facts", {}).get("us-gaap", {})
    acc = {}                                                           # accn → {concept: [facts]}
    for con in CONCEPTS:
        for f in g.get(con, {}).get("units", {}).get("USD/shares", []):
            if f.get("form") not in FORMS or not f.get("start") or not f.get("end") or f.get("val") is None: continue
            acc.setdefault(f["accn"], {}).setdefault(con, []).append(f)
    rows, nine = [], {}                                                # nine[(fy_end_guess)] for Q4 derivation
    for a, cons in acc.items():
        con = next(c for c in CONCEPTS if c in cons); fs = cons[con]
        filed = min(f["filed"] for f in fs); form = fs[0]["form"]
        v = {}
        for f in fs:
            k = kind(dur(f["start"], f["end"]))
            if k: v.setdefault(k, {})[f["end"]] = float(f["val"])
        if "9M" in v:                                                  # remember 9M current + comparative for Q4 derivation
            e9 = max(v["9M"]); p9 = near(v["9M"], e9)
            nine[a] = (e9, v["9M"][e9], v["9M"].get(p9) if p9 else None, filed)
        if "Q" in v:
            e = max(v["Q"]); p = near(v["Q"], e)
            if p is not None:
                rows.append((e, v["Q"][e], v["Q"][p], filed, form, con, False, a))
                continue
        if form.startswith("10-K") and "FY" in v:
            e = max(v["FY"]); p = near(v["FY"], e)
            if p is None: continue
            rows.append(("PENDING_Q4", e, v["FY"][e], v["FY"][p], filed, form, con, a))
    out = [r for r in rows if r[0] != "PENDING_Q4"]
    for r in rows:                                                     # Q4 derivation once all 10-Q 9M values are known
        if r[0] != "PENDING_Q4": continue
        _, e, fy, fyp, filed, form, con, a = r
        c = [x for x in nine.values() if 70 <= dur(x[0], e) <= 115 and x[2] is not None and x[3] <= filed]
        if not c: continue
        e9, n9, n9p, _ = max(c, key=lambda x: x[0])
        out.append((e, fy - n9, fyp - n9p, filed, form, con, True, a))
    return out


Q = []
with zipfile.ZipFile(ZIP) as z:
    names = set(z.namelist())
    for k, c in enumerate(ciks):
        nm = f"CIK{c}.json"
        if nm not in names: continue
        for r in per_cik(json.loads(z.read(nm))):
            Q.append((c, *r))
        if (k + 1) % 1000 == 0: log("CIKs", k + 1, "quarters", len(Q))
Q = pd.DataFrame(Q, columns=["cik", "end", "eps", "eps_comp", "filed", "form", "concept", "q4_derived", "accn"])
Q = Q.sort_values(["cik", "end", "filed", "q4_derived"]).drop_duplicates(["cik", "end"], keep="first").reset_index(drop=True)
Q["d"] = Q.eps - Q.eps_comp
sd = []
for c, g in Q.groupby("cik", sort=False):
    dd = g.d.to_numpy(); ends = pd.to_datetime(g.end).to_numpy()
    for i in range(len(g)):
        prev = dd[max(0, i - 8):i]; prev = prev[np.isfinite(prev)]
        sd.append(np.std(prev, ddof=1) if len(prev) >= 4 else np.nan)
Q["sd8"] = sd; Q["sue"] = np.where(Q.sd8 > 0, Q.d / Q.sd8, np.nan)
Q.to_parquet(f"{D}/eps_quarters.parquet", index=False)
log("quarters", len(Q), "with SUE", int(Q.sue.notna().sum()), "q4 derived", int(Q.q4_derived.sum()))

# event → quarter
ev = E[["series", "db", "cik", "accessionNumber", "rel_date", "timing_class", "reaction_session"]].copy()
ev["cik"] = ev.cik.astype(str).str.zfill(10); ev["rel"] = pd.to_datetime(ev.rel_date)
Qm = Q.assign(end_ts=pd.to_datetime(Q.end)).sort_values("end_ts")
ev = ev.sort_values("rel")
m = pd.merge_asof(ev[ev.rel.notna()], Qm[["cik", "end", "end_ts", "eps", "eps_comp", "d", "sd8", "sue", "filed", "concept", "q4_derived"]],
                  left_on="rel", right_on="end_ts", by="cik", direction="backward", allow_exact_matches=False)
m.loc[(m.rel - m.end_ts).dt.days > 100, ["end", "eps", "eps_comp", "d", "sd8", "sue", "filed", "concept", "q4_derived"]] = np.nan
m = m.sort_values(["series", "rel"])
m["sue_primary"] = m.end.notna() & ~m.duplicated(["series", "end"], keep="first")
m["filed_after_release_days"] = (pd.to_datetime(m.filed) - m.rel).dt.days
m.drop(columns=["end_ts"]).to_parquet(f"{D}/earn_sue.parquet", index=False)

# QC — coverage, distribution, lag (no outcomes)
m["year"] = m.rel.dt.year; p = m[m.sue_primary]
qc = {"rules_fixed": "2026-10-29 (before outcomes)", "events": int(len(m)), "events_with_quarter": int(m.end.notna().sum()),
      "events_with_sue_primary": int(p.sue.notna().sum()),
      "coverage_by_year": {int(y): round(float(g.sue_primary.mul(g.sue.notna()).mean()), 3) for y, g in m.groupby("year")},
      "coverage_by_class": {k: round(float(g.sue_primary.mul(g.sue.notna()).mean()), 3) for k, g in m.groupby("timing_class")},
      "sue_quantiles": {str(q): round(float(p.sue.quantile(q)), 2) for q in (.01, .05, .25, .5, .75, .95, .99)},
      "sue_median_by_year": {int(y): round(float(g.sue.median()), 2) for y, g in p.groupby("year") if g.sue.notna().sum() > 50},
      "share_abs_sue_gt10": round(float((p.sue.abs() > 10).mean()), 4),
      "concept_share": p.concept.value_counts(normalize=True).round(3).to_dict(), "q4_derived_share": round(float(p.q4_derived.mean()), 3),
      "filed_after_release_days_quantiles": {str(q): float(p.filed_after_release_days.quantile(q)) for q in (.05, .25, .5, .75, .95)},
      "share_filed_before_release": round(float((p.filed_after_release_days < 0).mean()), 4)}
json.dump(qc, open(f"{H}/SUE_QC.json", "w"), indent=1); log("QC", json.dumps({k: qc[k] for k in ("events", "events_with_quarter", "events_with_sue_primary", "share_abs_sue_gt10", "q4_derived_share", "share_filed_before_release")}))
