"""MAXHIGH_FWD_V1 — the forward read (ONCE). usage (repo root):
    backend/.venv/bin/python research_out/maxhigh_fwd_v1/read.py <seal16> [--interim]   (refuses before the date; writes READ_LEDGER.json / INTERIM.json)
    backend/.venv/bin/python research_out/maxhigh_fwd_v1/read.py --dry LO HI             (pre-seal dry run on a PAST lake window)
Fama-MacBeth on the Analytics lake: EVERY trading day of the window, cross-sectional OLS of Book60 market excess (lake Akind book60 with
PROTOCOL_V3=1, matured) on max21 and dd60 plus the other controls of research_out/protocol_v2/fm.py (same definitions, same per-day
winsorise / z-score via FM._prep / FM._run); Newey-West t with 60 lags (daily rows, 60-bar outcomes)."""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
DRY = sys.argv[1] == "--dry"
if DRY:
    LO, HI = sys.argv[2], sys.argv[3]; HALVES = []
else:
    SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
    SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]; LO, HI = W["FORWARD"]; HALVES = W["halves"]
    interim = "--interim" in sys.argv
    assert time.strftime("%Y-%m-%d") >= (W["interim_descriptive_on_or_after"] if interim else W["read_on_or_after"]), "too early"
    assert interim or not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
    if interim:
        HI = HALVES[0][1]; HALVES = HALVES[:1]
os.environ["PROTOCOL_V3"] = "1"
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from analytics import paths
from fm import FM, CONTROLS, BINARY, newey_west_t
st = Store.get(); N = st.N; days = np.asarray(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
lo, hi = np.searchsorted(days, LO), np.searchsorted(days, HI, side="right")
rows = np.flatnonzero(ok & (day >= lo) & (day < hi))
B = pd.read_parquet(paths.BARS, columns=["ticker", "close", "atr_14", "avg_vol_20d"]); assert len(B) == N
c = B.close.to_numpy(float); tk = B.ticker.to_numpy(); idx = np.arange(N)
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; stt = np.repeat(start, np.diff(np.r_[start, N]))
def lag(k):
    j = rows - k; o = np.full(len(rows), np.nan); g = j >= stt[rows]; o[g] = c[j[g]]; return o
C = pd.DataFrame(index=rows)
C["mom12_1"] = lag(21) / lag(252) - 1; C["ret60"] = c[rows] / lag(60) - 1; C["rev5"] = c[rows] / lag(5) - 1
need = np.unique(np.concatenate([rows - k for k in range(0, 61)])); need = need[need >= 0]
mx = np.full(len(rows), -np.inf); m21 = np.full(len(rows), -np.inf)
for k in range(0, 60):
    j = rows - k; g = j >= stt[rows]
    mx[g] = np.maximum(mx[g], c[j[g]])
    if k < 21:
        jj = j - 1; g2 = g & (jj >= stt[rows])
        m21[g2] = np.maximum(m21[g2], c[j[g2]] / c[jj[g2]] - 1)
cnt60 = rows - stt[rows] + 1
C["dd60"] = np.where(cnt60 >= 60, c[rows] / mx - 1, np.nan)
C["max21"] = np.where(cnt60 >= 22, m21, np.nan)
C["atrp"] = np.log(np.maximum(B.atr_14.to_numpy(float)[rows] / c[rows] * 100, 1e-6)); C["price"] = np.log(np.maximum(c[rows], 1e-6))
C["dvol"] = np.log(np.maximum(c[rows] * B.avg_vol_20d.to_numpy(float)[rows], 1.0))
rsv = np.asarray(st.dense_arr("C:rs"))[rows].astype(float); rsv[rsv < 0] = np.nan; C["rs"] = rsv
C["day"] = days[day[rows]]; C["y"] = A[rows]
cols = list(CONTROLS)
P = FM._run(FM._prep(C[["day", "y"] + cols], cols), cols)
out = {"window": [LO, HI], "lake_built": st.built, "rows": int(len(rows)), "days": int(len(P)), "tests": {}}
for h, k, side in (("H1", "max21", -1), ("H2", "dd60", +1)):
    m, t = newey_west_t(P[k].to_numpy(), 60)
    hv = []
    for a, b in HALVES:
        p = P[(P.index >= a) & (P.index <= b)][k].to_numpy(); hv.append(round(float(p.mean()), 3) if len(p) else None)
    v = None if DRY else ("NULL" if not side * m > 0 else
                          "CONFIRMED" if side * m >= 0.19 and side * t >= 1.96 and len(P) >= 400 and all(x is not None and side * x > 0 for x in hv) else
                          "WEAK" if all(x is not None and side * x > 0 for x in hv) else "NULL")
    out["tests"][h] = {"factor": k, "coef_per_sd": round(float(m), 3), "nw_t": round(float(t), 2), "halves": hv, "verdict": v}
out["other_controls"] = {k: [round(float(x), 3) for x in newey_west_t(P[k].to_numpy(), 60)] for k in cols if k not in ("max21", "dd60")}
print(json.dumps(out, indent=1))
if not DRY:
    out["seal"] = SEAL; out["read"] = time.strftime("%FT%T")
    json.dump(out, open(f"{H_}/{'INTERIM.json' if interim else 'READ_LEDGER.json'}", "w"), indent=1)
