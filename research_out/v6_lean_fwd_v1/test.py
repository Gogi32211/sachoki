"""V6_LEAN_FWD_V1 — forward read of V6-lean pool ranking (spec.json). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/v6_lean_fwd_v1/test.py <seal16> --dryrun    # 2022-01..2026-08 pipeline check (not evidence)
    nice -n 15 backend/.venv/bin/python research_out/v6_lean_fwd_v1/test.py <seal16> --interim   # >= 2027-05-11, descriptive
    nice -n 15 backend/.venv/bin/python research_out/v6_lean_fwd_v1/test.py <seal16> --final     # >= 2028-02-08, decides"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 2 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
MODE = sys.argv[2].lstrip("-"); assert MODE in ("dryrun", "interim", "final"), MODE
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from book2 import block_bound, day_bound  # noqa: E402
from analytics.engine import Store  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
today = time.strftime("%Y-%m-%d")
if MODE == "dryrun":
    LO, HI = W["dryrun_pipeline_check"]
else:
    assert today >= W["interim_read_on_or_after" if MODE == "interim" else "final_read_on_or_after"], f"{MODE} read not open yet"
    LO, HI = W["FWD"]
st = Store.get(); N = st.N; days = st.days; ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
mk = np.asarray(st.Mkind["book60"]); aod = int(np.searchsorted(days, today, side="right") - 1)
dlo, dhi = int(np.searchsorted(days, LO)), int(np.searchsorted(days, HI, side="right") - 1)
ok = np.asarray(st.elig).astype(bool) & np.isfinite(A) & (mk >= 0) & (mk <= aod) & (day >= dlo) & (day <= dhi)
rs = np.asarray(st.dense_arr("C:rs")); on = rs == 1; cstart = np.r_[True, tid[1:] != tid[:-1]]
start = on & (cstart | ~np.r_[False, on[:-1]]); idx = np.arange(N)
AGE = np.where(on, idx - np.maximum.accumulate(np.where(start, idx, 0)) + 1, 0); RS21 = AGE >= 21
names = [n for n in st.idx if n.startswith("EDGE:")]
CF = np.zeros(N, bool); DR = np.zeros(N, bool); POOL = np.zeros(N, bool)
for nm in names:
    r = np.asarray(st.atom_rows(nm), np.int64); POOL[r] = True
    if nm == "EDGE:🧊Coil-Floor":
        CF[r] = True
    if nm.endswith("🕐DR"):
        DR[r] = True
log("mode", MODE, "window", LO, HI, "lake", st.built, "edge atoms", len(names), "DR atoms", sum(n.endswith("🕐DR") for n in names),
    "rows ok", int(ok.sum()), "pool rows", int((POOL & ok).sum()))
assert "EDGE:🧊Coil-Floor" in names and sum(n.endswith("🕐DR") for n in names) >= 1, "edge atoms missing"
pr = np.flatnonzero(POOL & ok)


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def h(cf, dr, rows=pr):
    v6 = RS21[rows].astype(np.int8) + cf[rows] + dr[rows]; top = v6 >= 2; dd = day[rows]
    s1 = np.bincount(dd[top], A[rows][top], ND); n1 = np.bincount(dd[top], minlength=ND)
    s0 = np.bincount(dd[~top], A[rows][~top], ND); n0 = np.bincount(dd[~top], minlength=ND)
    both = (n1 > 0) & (n0 > 0)
    return np.flatnonzero(both), s1[both] / np.maximum(n1[both], 1) - s0[both] / np.maximum(n0[both], 1), rows[top]


dI, diff, toprows = h(CF, DR)
T = {"paired_days": int(len(diff)), "top_tickers": int(len(np.unique(tid[toprows]))), "delta": r3(diff.mean()) if len(diff) else None}
if len(diff) >= 20:
    d = days[dI]
    T.update({"block_bound": r3(block_bound(diff, d, ALPHA, +1)), "day_bound": r3(day_bound(diff, d, ALPHA, +1)),
              "months": pd.Series(diff).groupby(d.astype("U7")).mean().round(3).to_dict()})
rng = np.random.default_rng(SPEC["seed"])


def perm_within(mask, rows):
    dd = day[rows]; r = rng.random(len(rows)); o = np.lexsort((r, dd)); dso = dd[o]
    first = np.r_[0, np.flatnonzero(dso[1:] != dso[:-1]) + 1]; cnt = np.bincount(dd[mask[rows]], minlength=ND)
    rank = np.arange(len(rows)) - np.repeat(first, np.diff(np.r_[first, len(rows)]))
    out = np.zeros(N, bool); out[rows[o[rank < cnt[dso]]]] = True
    return out


if len(diff) >= 20:
    P = [float(h(perm_within(CF, pr), perm_within(DR, pr))[1].mean()) for _ in range(200)]
    T["placebo"] = {"p50": r3(np.percentile(P, 50)), "p95": r3(np.percentile(P, 95)), "share_ge_real": r3(np.mean(np.array(P) >= T["delta"]))}
R = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
u = np.flatnonzero(ok)
V6 = RS21.astype(np.int8) + CF + DR


def lev(m):
    r = u[m[u]]
    if len(r) < 20:
        return {"n": int(len(r))}
    return {"n": int(len(r)), "days": int(len(np.unique(day[r]))), "A": r3(A[r].mean()), "A_median": r3(np.median(A[r])),
            "raw": r3(np.nanmean(R[r])), "raw_median": r3(np.nanmedian(R[r])), "up": r3(np.nanmean(R[r] > 0) * 100)}


res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [LO, HI], "read_on": today, "lake": st.built, "H": T,
       "levels_all": {str(k): lev(V6 == k) for k in range(4)}, "levels_pool": {str(k): lev(POOL & (V6 == k)) for k in range(4)},
       "components": {"RS21 only": lev(RS21 & ~CF & ~DR), "RS21+CF": lev(RS21 & CF), "RS21+DR": lev(RS21 & DR), "CF only": lev(CF & ~RS21 & ~DR),
                      "DR only": lev(DR & ~RS21 & ~CF), "V6>=2": lev(V6 >= 2)}}
if MODE == "final":
    ok_ = ((T.get("delta") or -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and (T.get("delta") or -9) > T.get("placebo", {}).get("p95", 9)
           and T["paired_days"] >= 150 and T["top_tickers"] >= 100)
    T["verdict"] = "CONFIRMED" if ok_ else "NOT_CONFIRMED"
else:
    T["verdict"] = f"DESCRIPTIVE ({MODE})"
out = f"{H}/{ {'dryrun': 'DRYRUN', 'interim': 'RESULT_INTERIM', 'final': 'RESULT'}[MODE] }.json"
json.dump(res, open(out, "w"), indent=1, ensure_ascii=False, default=str)
log("done →", out, {k: T.get(k) for k in ("delta", "block_bound", "paired_days", "top_tickers", "placebo", "verdict")})
log("levels pool", {k: (v.get("A"), v.get("n")) for k, v in res["levels_pool"].items()})
