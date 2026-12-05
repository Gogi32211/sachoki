"""BRAIN2_HIST_V1 — data contract on the inputs, BEFORE the spec is sealed. Reads no outcome (no R2 / M2 / adj / next6 / y).
usage (repo root): backend/.venv/bin/python research_out/brain2_hist_v1/contract.py > research_out/brain2_hist_v1/contract.out"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from analytics import paths
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
C = {}

# 1. the hist fire frame (PHASE2_HIST_V1 gates_hist) — identity, range
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
C["fires"] = {"rows": len(GF), "dup_setup_ticker_d": int(GF.duplicated(["setup", "ticker", "d"]).sum()),
              "d_min": str(GF.d.min()), "d_max": str(GF.d.max()), "setups": int(GF.setup.nunique())}
log("fires", C["fires"])

# 2. label map gates → beliefs (strip the ' 🟡watch' display suffix)
B = pd.read_parquet(os.path.join(paths.LAKE, "beliefs.parquet"), columns=["as_of", "signal", "cls", "days", "longrun_idio"])
B = B[B.signal.str.startswith("EDGE:")].copy(); B["label"] = B.signal.str[5:]
norm = lambda s: s.replace(" 🟡watch", "")
S = sorted(GF.setup.unique()); E = set(B.label.unique())
mapped = {s: (s if s in E else norm(s)) for s in S if (s in E or norm(s) in E)}
fire_share = float(GF.setup.isin(list(mapped)).mean())
C["labels"] = {"gates_setups": len(S), "belief_EDGE_signals": len(E), "mapped": len(mapped), "fire_share_mapped": round(fire_share, 4),
               "unmapped": [s for s in S if s not in mapped]}
log("labels", {k: v for k, v in C["labels"].items() if k != "unmapped"})

# 3. beliefs are point-in-time: monthly snapshots, settled-day count never decreases, cls ∈ {static, variable}
B = B.sort_values(["signal", "as_of"])
dd = B.groupby("signal").days.diff()
C["beliefs"] = {"snap_first": str(B.as_of.min()), "snap_last": str(B.as_of.max()), "snapshots": int(B.as_of.nunique()),
                "days_decreasing_rows": int((dd < 0).sum()), "cls_values": sorted(B.cls.dropna().unique().tolist()),
                "dup_asof_signal": int(B.duplicated(["as_of", "signal"]).sum()),
                "longrun_idio_nan_share": round(float(B.longrun_idio.isna().mean()), 4)}
log("beliefs", C["beliefs"])

# 4. settled-only check on the lake itself: at snapshot S a signal's settled fire days ≤ its lake fire days with day ≤ S − 61 sessions
from analytics.engine import Store
stx = Store.get(); cal = stx.days; dayx = np.asarray(stx.day)
bad = []; checked = 0
for snap in ("2010-12-31", "2013-12-31", "2017-12-29", "2021-06-30"):
    s_ = B[B.as_of == snap]; k = int(np.searchsorted(cal, snap, side="right")) - 1
    for lab_, dys in zip(s_.label, s_.days):
        if lab_ not in set(mapped.values()):
            continue
        fd = np.unique(dayx[stx.atom_rows("EDGE:" + lab_)]); checked += 1
        if dys > int((fd <= k - 61).sum()):
            bad.append((snap, lab_, int(dys), int((fd <= k - 61).sum())))
C["settled_check"] = {"checked": checked, "violations": bad[:20], "n_violations": len(bad),
                      "note": "gates_hist and the lake are different builds of the hist book; the check is against the lake atoms the beliefs read"}
log("settled", {"checked": checked, "violations": len(bad)})

# 5. tournament F6 coverage on the mapped EDGE signals (mu / sd only — y is never read)
T = pd.read_parquet(os.path.join(paths.LAKE, "tournament.parquet"), columns=["as_of", "signal", "F", "mu", "sd"])
T = T[(T.F == "F6_ensemble") & T.signal.str.startswith("EDGE:")]
j = B[["as_of", "signal"]].merge(T, on=["as_of", "signal"], how="left")
C["tournament"] = {"F6_rows": len(T), "belief_rows": len(j), "F6_cover": round(float(np.isfinite(j.mu).mean()), 4),
                   "F6_cover_2013plus": round(float(np.isfinite(j.mu[j.as_of >= "2012-12-31"]).mean()), 4),
                   "sd_nonpos": int((T.sd <= 0).sum()), "first_F6": str(T.as_of.min())}
log("tournament", C["tournament"])

# 6. join of fires to the Book21 stitched frame (VERIFY window) — rows only, no outcome
from book2 import Book21
bk = Book21(first="2012-06-01", last="2021-09-30")
V = GF[(GF.d >= "2013-01-02") & (GF.d <= "2021-09-30")].drop_duplicates(["ticker", "d"])
pos = pd.Series(np.arange(bk.n), index=pd.MultiIndex.from_arrays([bk.B.series.astype(str).to_numpy(), bk.D.astype(str)])); pos = pos[~pos.index.duplicated()]
r = pos.reindex(pd.MultiIndex.from_arrays([V.ticker.astype(str).to_numpy(), V.d.astype(str).to_numpy()])).to_numpy()
C["book21_join"] = {"verify_ticker_days": len(V), "key": "series (the original series id = gates_hist ticker)", "match_series": round(float(np.isfinite(r).mean()), 4)}
log("book21", C["book21_join"])

C["pass"] = bool(C["fires"]["dup_setup_ticker_d"] == 0 and C["beliefs"]["days_decreasing_rows"] == 0 and C["beliefs"]["dup_asof_signal"] == 0
                 and C["settled_check"]["n_violations"] == 0 and C["tournament"]["F6_cover_2013plus"] >= 0.95
                 and C["book21_join"]["match_series"] >= 0.99)
json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("PASS" if C["pass"] else "FAIL", round(time.time() - t0))
