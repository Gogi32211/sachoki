"""S_SIGNALS_FWD_V1 — forward read of the 196 frozen ⭐ signals (spec.json / SPEC.md).
usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/s_signals_fwd_v1/test.py <seal16> --dryrun    # pipeline check on 2024-26 (in-sample, no evidence)
    nice -n 15 backend/.venv/bin/python research_out/s_signals_fwd_v1/test.py <seal16> --interim   # ≥ 2027-05-10, descriptive
    nice -n 15 backend/.venv/bin/python research_out/s_signals_fwd_v1/test.py <seal16> --final     # ≥ 2028-02-07, decides"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 2 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
MODE = sys.argv[2].lstrip("-"); assert MODE in ("dryrun", "interim", "final"), MODE
assert hashlib.sha256(open(f"{H}/frozen_signals.json", "rb").read()).hexdigest()[:16] == "ba4c53d7cb37eabd", "frozen signals changed"
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from book2 import block_bound, day_bound  # noqa: E402
from analytics.engine import Store, rows_for  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
today = time.strftime("%Y-%m-%d")
if MODE == "dryrun":
    LO, HI = W["dryrun_pipeline_check"]
else:
    assert today >= W["interim_read_on_or_after" if MODE == "interim" else "final_read_on_or_after"], f"{MODE} read not open yet"
    LO, HI = W["FWD"]
SIG = json.load(open(f"{H}/frozen_signals.json"))["signals"]

st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); days = st.days
el = np.asarray(st.elig).astype(bool)
aod = int(np.searchsorted(days, today, side="right") - 1)
R = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
mk = np.asarray(st.Mkind["book60"])
okr = el & np.isfinite(R); nd = len(days)
mu = np.bincount(day[okr], R[okr], minlength=nd) / np.maximum(np.bincount(day[okr], minlength=nd), 1)
A = R - mu[day]
dlo, dhi = int(np.searchsorted(days, LO)), int(np.searchsorted(days, HI, side="right") - 1)
inwin = (day >= dlo) & (day <= dhi) & okr & (mk >= 0) & (mk <= aod)
log("mode", MODE, "window", LO, HI, "lake last day", days[-1], "matured rows in window", int(inwin.sum()))

# second control cell: day × band × ATR quintile
B = pq.read_table(paths.BARS, columns=["close", "atr_14"]).to_pandas(); c = B.close.to_numpy(float); atr = B.atr_14.to_numpy(float); del B
with np.errstate(invalid="ignore", divide="ignore"):
    band = np.digitize(c, [21, 89]); ap = np.where(c > 0, atr / c, np.nan)
cand = np.flatnonzero(inwin & np.isfinite(ap))
q = pd.Series(ap[cand]).groupby(day[cand]).rank(pct=True).to_numpy(); cellv = (day[cand] * 3 + band[cand]) * 5 + np.minimum((q * 5).astype(int), 4)
cmean = pd.Series(A[cand]).groupby(cellv).mean(); CELL = np.full(N, -1, np.int64); CELL[cand] = cellv

fires, per = {}, []
for s in SIG:
    r = np.asarray(rows_for(st, s["terms"]), np.int64); r = r[inwin[r]]
    fires[s["code"]] = r
    per.append({"code": s["code"], "fires": int(len(r)), "A_mean": round(float(A[r].mean()), 3) if len(r) else None,
                "tercile": s["tercile"], "phase": s["phase"]})
log("signals read", len(SIG), "total fires", sum(len(v) for v in fires.values()))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def arm(codes):
    return np.unique(np.concatenate([fires[c] for c in codes])) if codes else np.zeros(0, np.int64)


def desc(r):
    if len(r) < 20:
        return {"n": int(len(r))}
    dm = pd.Series(A[r]).groupby(day[r]).mean()
    return {"n": int(len(r)), "days": int(len(dm)), "tickers": int(len(np.unique(tid[r]))), "A_mean": r3(A[r].mean()), "A_daymean": r3(dm.mean()),
            "A_median": r3(np.median(A[r])), "R_mean": r3(np.nanmean(R[r])), "R_median": r3(np.nanmedian(R[r])), "up_pct": r3((R[r] > 0).mean() * 100)}


res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [LO, HI], "read_on": today, "tests": {}}
U = arm([s["code"] for s in SIG])
x = A[U]; d = days[day[U]]
T = {"arm": desc(U)}
if len(U) >= 20:
    T.update({"delta": r3(x.mean()), "block_bound": r3(block_bound(x, d, ALPHA, +1)), "day_bound": r3(day_bound(x, d, ALPHA, +1))})
    k = CELL[U] >= 0; xc = A[U[k]] - cmean.reindex(CELL[U[k]]).to_numpy()
    T["vs_band_atr_cell"] = r3(np.nanmean(xc))
    top = pd.Series(tid[U]).value_counts().index[:20]; T["top20_removed"] = desc(U[~np.isin(tid[U], top)])
    T["bands"] = {bn: desc(U[band[U] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["months"] = pd.Series(x).groupby(pd.Series(d).str[:7].to_numpy()).mean().round(3).to_dict()
res["tests"]["H1"] = T


def paired(ca, cb):
    a, b = arm(ca), arm(cb)
    da = pd.Series(A[a]).groupby(day[a]).mean(); db = pd.Series(A[b]).groupby(day[b]).mean()
    both = da.index.intersection(db.index); diff = (da[both] - db[both]).to_numpy()
    out = {"arm_a": desc(a), "arm_b": desc(b), "paired_days": int(len(both))}
    if len(both) >= 20:
        dd = days[both.to_numpy()]
        out.update({"delta": r3(diff.mean()), "block_bound": r3(block_bound(diff, dd, ALPHA, +1)), "day_bound": r3(day_bound(diff, dd, ALPHA, +1))})
    return out


bycode = lambda key, val: [s["code"] for s in SIG if s[key] == val]
res["tests"]["H2"] = paired(bycode("tercile", "top"), bycode("tercile", "bottom"))
res["tests"]["H3"] = paired(bycode("phase", "turn"), bycode("phase", "late"))
res["phase_arms"] = {p: desc(arm(bycode("phase", p))) for p in ("pre-turn", "turn", "rise", "late")}
for h, T in res["tests"].items():
    if MODE != "final":
        T["verdict"] = "DESCRIPTIVE (" + MODE + ")"; continue
    if h == "H1":
        ok = (T.get("delta") or -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and T["arm"].get("days", 0) >= 150 and T["arm"].get("tickers", 0) >= 100
    else:
        ok = ((T.get("delta") or -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and T.get("paired_days", 0) >= 150
              and T["arm_a"].get("tickers", 0) >= 100 and T["arm_b"].get("tickers", 0) >= 100)
    T["verdict"] = "CONFIRMED" if ok else "NOT_CONFIRMED"
P = [p for p in per if p["fires"] >= 30]
res["per_signal_top15"] = sorted(P, key=lambda p: -(p["A_mean"] or -99))[:15]
res["per_signal_bottom15"] = sorted(P, key=lambda p: (p["A_mean"] or 99))[:15]
res["signals_with_fires"] = int(sum(1 for p in per if p["fires"]))
out = f"{H}/{ {'dryrun': 'DRYRUN', 'interim': 'RESULT_INTERIM', 'final': 'RESULT'}[MODE] }.json"
json.dump(res, open(out, "w"), indent=1, ensure_ascii=False, default=str)
log("done →", out, {h: (t.get("delta"), t.get("block_bound"), t.get("verdict")) for h, t in res["tests"].items()})
