"""EARN stage 0 · step 4 — final timing class per event (HIGH / MEDIUM / LOW) from the acceptance clock + the release text,
and the stage-0 QC report. No outcomes: the volume / |return| check measures WHERE the information lands, never its direction,
and is reported only (volume is never used to place or move an event).
Rules fixed 2026-10-28, while the release fetch was still running and before any outcome:
  release date  = text release_date (s0_release.py), else the 8-K reportDate if within [acceptance − 45 d, acceptance]; else none
  lag           = trading sessions from the release session (release date, or the next session if it is not a trading day)
                  to the acceptance session; lag < 0 or lag > 4 (Item 2.02 must be filed within 4 business days) → LOW
  with a time cue (text 'after the close' / 'before the open', or the conference-call hour) and a release date:
      BMO → reaction = release session · AMC → reaction = the session after the release date
      contradiction (cue AMC, lag 0, accepted before the open) → LOW;   else HIGH (8-K) / MEDIUM (6-K)
  no cue, lag 0: accepted BMO → HIGH, reaction = acceptance session
                 accepted AMC → HIGH, reaction = next session, UNLESS among cued 8-K lag-0 AMC-accepted events more than 10 % carry a
                                BMO cue (release in the morning, 8-K filed after the close) → then these become MEDIUM
                 accepted intraday / date-only → MEDIUM
  no cue, lag ≥ 1 → MEDIUM;  no release date at all → LOW;  6-K never above MEDIUM
  HIGH:   PRE = reaction − 1 session, REACTION = reaction, POST-1 = reaction + 1
  MEDIUM: PRE = release session − 1, REACTION = the window (release session, + 1), POST-1 = release session + 2
  cadence flag (not a filter): an event within 45 days of the previous or next event of the same series
Outputs: data/earn_timing.parquet, TIMING_QC.json, TIMING_QC.md"""
import os, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; PROD = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
NO_QC = os.environ.get("NO_QC") == "1"

EV = pd.read_parquet(f"{OUT}/earn_events.parquet"); EV = EV[EV.is_primary].reset_index(drop=True)
RR = pd.read_parquet(f"{OUT}/release_raw.parquet").drop_duplicates("accessionNumber", keep="last")
E = EV.merge(RR[["accessionNumber", "release_date", "date_source", "time_cue", "cue_source", "fetched"]], on="accessionNumber", how="left")
log("primary events", len(E), "with fetched release text", int(E.fetched.fillna(False).sum()))

cal = np.array(sorted(set(duckdb.connect(HIST, read_only=True).execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars").fetchdf().iloc[:, 0])
                      | set(duckdb.connect(PROD, read_only=True).execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars").fetchdf().iloc[:, 0])))
sidx = lambda d: np.searchsorted(cal, d, side="left")                  # index of the same or next session
nidx = lambda d: np.searchsorted(cal, d, side="right")                 # index of the next session after d
at = lambda i: np.where((i >= 0) & (i < len(cal)), cal[np.clip(i, 0, len(cal) - 1)], None)

# release date
acc_date = E.accept_et.str[:10].fillna("")
rd = E.release_date.copy(); src = E.date_source.copy()
rep = E.reportDate.fillna("")
lo45 = (pd.to_datetime(acc_date, errors="coerce") - pd.Timedelta(days=45)).dt.strftime("%Y-%m-%d").fillna("")
use_rep = rd.isna() & (E.form_class == "8-K") & (rep != "") & (rep >= lo45) & (rep <= acc_date)
rd[use_rep] = rep[use_rep]; src[use_rep] = "reportDate"
E["rel_date"], E["rel_source"] = rd, src.where(rd.notna(), "none")
has_rd = rd.notna().to_numpy()
rsess = np.where(has_rd, sidx(rd.fillna("0000").to_numpy().astype(str)), -1)
asess = sidx(acc_date.to_numpy().astype(str))
E["lag"] = np.where(has_rd, asess - rsess, np.nan)
lag = E.lag.to_numpy()
cue = E.time_cue.fillna("").to_numpy(); acc_s = E.session.to_numpy(); is8 = (E.form_class == "8-K").to_numpy()

# cue-subset calibration for AMC-accepted, uncued lag-0 events
cal_m = is8 & has_rd & (lag == 0) & (acc_s == "AMC") & (cue != "")
amc_bmo_rate = float((cue[cal_m] == "BMO").mean()) if cal_m.any() else float("nan")
amc_ok = bool(cal_m.sum() >= 200 and amc_bmo_rate <= 0.10)
log("calibration: cued 8-K lag-0 AMC-accepted", int(cal_m.sum()), "BMO-cued share", round(amc_bmo_rate * 100, 1), "% → uncued AMC", "HIGH" if amc_ok else "MEDIUM")

cls = np.full(len(E), "LOW", object); why = np.full(len(E), "", object); react = np.full(len(E), -1, np.int64); anchor = np.full(len(E), -1, np.int64)
bad_lag = has_rd & ((lag < 0) | (lag > 4))
c_ok = has_rd & ~bad_lag & (cue != "")
contra = c_ok & (cue == "AMC") & (lag == 0) & (acc_s == "BMO")
m = c_ok & ~contra
rel_raw = rd.fillna("0000").to_numpy().astype(str)
react[m & (cue == "BMO")] = rsess[m & (cue == "BMO")]
react[m & (cue == "AMC")] = nidx(rel_raw)[m & (cue == "AMC")]
cls[m] = np.where(is8[m], "HIGH", "MEDIUM"); why[m] = "cue_" + E.cue_source.fillna("").to_numpy()[m]
cls[contra] = "LOW"; why[contra] = "cue_contradicts_acceptance"
n0 = has_rd & ~bad_lag & (cue == "") & (lag == 0)
b = n0 & (acc_s == "BMO"); react[b] = asess[b]; cls[b] = np.where(is8[b], "HIGH", "MEDIUM"); why[b] = "accept_BMO_lag0"
a = n0 & (acc_s == "AMC"); react[a] = nidx(acc_date.to_numpy().astype(str))[a]
cls[a] = np.where(is8[a] & amc_ok, "HIGH", "MEDIUM"); why[a] = "accept_AMC_lag0"
i_ = n0 & ~np.isin(acc_s, ["BMO", "AMC"]); cls[i_] = "MEDIUM"; why[i_] = "accept_" + acc_s[i_] + "_lag0"
l1 = has_rd & ~bad_lag & (cue == "") & (lag >= 1); cls[l1] = "MEDIUM"; why[l1] = "lag_ge1"
cls[bad_lag] = "LOW"; why[bad_lag] = "lag_out_of_range"
cls[~has_rd] = "LOW"; why[~has_rd] = "no_release_date"
# a MEDIUM produced by the cue / acceptance path keeps its reaction only for reference; the window is anchored on the release session
med = cls == "MEDIUM"; anchor[med] = rsess[med]
hi = cls == "HIGH"
E["timing_class"], E["timing_rule"] = cls, why
E["reaction_session"] = np.where(hi, at(react), None)
E["pre_session"] = np.where(hi, at(react - 1), np.where(med, at(anchor - 1), None))
E["reaction_window_end"] = np.where(hi, at(react), np.where(med, at(anchor + 1), None))
E["reaction_window_start"] = np.where(hi, at(react), np.where(med, at(anchor), None))
E["post1_session"] = np.where(hi, at(react + 1), np.where(med, at(anchor + 2), None))
E["acc_session_old"] = E.session; E["old_quality"] = E.timing_quality

# cadence flag
key = E.reaction_window_start.fillna(E.rel_date).fillna(acc_date)
E["_k"] = pd.to_datetime(key, errors="coerce"); E = E.sort_values(["db", "series", "_k"]).reset_index(drop=True)
gp = E.groupby(["db", "series"])._k.diff().dt.days; gn = -E.groupby(["db", "series"])._k.diff(-1).dt.days
E["gap_prev_d"], E["gap_next_d"] = gp, gn; E["cadence_short"] = (gp < 45) | (gn < 45); E = E.drop(columns="_k")
keep = ["series", "db", "ticker_asof_event", "cik", "company", "form_class", "accessionNumber", "accept_et", "acc_session_old", "old_quality",
        "rel_date", "rel_source", "time_cue", "cue_source", "lag", "timing_class", "timing_rule", "pre_session", "reaction_window_start",
        "reaction_window_end", "reaction_session", "post1_session", "gap_prev_d", "gap_next_d", "cadence_short", "mapping_confidence"]
E[keep].to_parquet(f"{OUT}/earn_timing.parquet", index=False); log("timing table", len(E), pd.Series(cls).value_counts().to_dict())

# ── QC ──
R = {"rules_fixed": "2026-10-28 (before outcomes)", "events_primary": int(len(E)), "fetched_release_text": int(E.fetched.fillna(False).sum()),
     "calibration_AMC_uncued": {"cued_lag0_AMC_accepted": int(cal_m.sum()), "BMO_cued_share": round(amc_bmo_rate, 4), "uncued_AMC_lag0_is_HIGH": amc_ok}}
R["class_counts"] = E.timing_class.value_counts().to_dict(); R["rule_counts"] = E.timing_rule.value_counts().to_dict()
R["old_vs_new"] = pd.crosstab(E.old_quality, E.timing_class).to_dict()
yr = E.reaction_window_start.fillna(E.accept_et).str[:4]
R["Q1_class_by_year"] = pd.crosstab(yr, E.timing_class).to_dict()
R["cadence_short_share"] = round(float(E.cadence_short.mean()), 4)
# Q2 delisted coverage: series that end before their DB's last date (hist series that never continue into prod)
M = pd.read_parquet(f"{OUT}/security_master.parquet")
end_db = M.groupby("db")["last"].max(); M["delisted"] = M["last"] < M.db.map(end_db).astype(str).str[:10].map(lambda d: (pd.Timestamp(d) - pd.Timedelta(days=30)).strftime("%Y-%m-%d"))
cnt = E[E.timing_class != "LOW"].groupby(["db", "series"]).size()
M["n_ev"] = cnt.reindex(pd.MultiIndex.from_arrays([M.db, M.series])).fillna(0).to_numpy()
M["years"] = ((pd.to_datetime(M["last"]) - pd.to_datetime(M["first"])).dt.days / 365.25).clip(lower=0.25)
M["ev_per_year"] = M.n_ev / M.years
R["Q2_delisted_coverage"] = {str(k): {"series": int(len(g)), "with_events": round(float((g.n_ev > 0).mean()), 4),
                                      "median_ev_per_year": round(float(g.ev_per_year.median()), 2)} for k, g in M.groupby(["db", "delisted"])}
R["Q2_by_type"] = {str(k): {"series": int(len(g)), "with_events": round(float((g.n_ev > 0).mean()), 4)} for k, g in M.groupby("type") if len(g) >= 50}
# Q4 release vs acceptance
R["Q4_lag_dist"] = E.lag.value_counts(dropna=False).sort_index().head(12).rename(index=str).to_dict()
t = E[E.release_date.notna() & (E.form_class == "8-K") & E.reportDate.notna()]
R["Q4_text_vs_reportDate_agree"] = round(float((t.release_date == t.reportDate).mean()), 4)
R["Q4_cue_x_acceptance"] = pd.crosstab(E.time_cue.fillna("none"), E.acc_session_old).to_dict()
R["Q4_rel_source"] = E.rel_source.value_counts().to_dict()

if not NO_QC:
    # Q3 where the information lands: volume and |return| on days −1, 0, +1 around the reaction session, relative to the
    # median of sessions −25..−6 (reported only; never used to place an event)
    rows = []
    for db, path in (("hist", HIST), ("prod", PROD)):
        sub = E[(E.db == db) & (E.timing_class != "LOW")]
        if sub.empty: continue
        c = duckdb.connect(path, read_only=True); c.execute("SET memory_limit='4GB'")
        # data contract: prod repeats a ticker-day once per universe (~40 % dup rows) → one row per ticker-day, as the atlas builds
        B = c.execute("SELECT ticker, CAST(date AS VARCHAR)[:10] d, close, volume FROM bars WHERE ticker IN (SELECT UNNEST(?)) "
                      "QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date",
                      [sorted(set(sub.series))]).fetchdf()
        log("bars", db, len(B))
        for tk, g in B.groupby("ticker", sort=False):
            ev = sub[sub.series == tk]
            if ev.empty: continue
            d = g.d.to_numpy(); v = g.volume.to_numpy(float); cl = g.close.to_numpy(float)
            ar = np.abs(np.r_[np.nan, cl[1:] / cl[:-1] - 1])
            for r_ in ev[["timing_class", "timing_rule", "reaction_window_start", "reaction_window_end", "rel_date"]].itertuples(index=False):
                j = np.searchsorted(d, r_.reaction_window_start)
                if j < 26 or j + 2 >= len(d) or d[j] != r_.reaction_window_start: continue
                bv = np.nanmedian(v[j - 25:j - 5]); ba = np.nanmedian(ar[j - 25:j - 5])
                if not (bv > 0 and ba > 0): continue
                rows.append((r_.timing_class, r_.timing_rule, r_.reaction_window_start[:4], *(v[j - 1:j + 3] / bv), *(ar[j - 1:j + 3] / ba)))
        del B
    Q = pd.DataFrame(rows, columns=["cls", "rule", "year", "v_m1", "v_0", "v_p1", "v_p2", "a_m1", "a_0", "a_p1", "a_p2"])
    agg = lambda g: {"n": int(len(g)), **{k: round(float(g[k].median()), 2) for k in ("v_m1", "v_0", "v_p1", "v_p2", "a_m1", "a_0", "a_p1", "a_p2")},
                     "share_vol_peak_day0": round(float((g.v_0 >= g[["v_m1", "v_p1"]].max(1)).mean()), 3),
                     "share_vol_peak_day1": round(float((g.v_p1 > g[["v_m1", "v_0"]].max(1)).mean()), 3)}
    R["Q3_by_class"] = {k: agg(g) for k, g in Q.groupby("cls")}
    R["Q3_by_rule"] = {k: agg(g) for k, g in Q.groupby("rule") if len(g) >= 200}
    R["Q3_HIGH_by_year"] = {k: agg(g) for k, g in Q[Q.cls == "HIGH"].groupby("year")}
json.dump(R, open(f"{H}/TIMING_QC.json", "w"), indent=1, default=str); log("QC written")
