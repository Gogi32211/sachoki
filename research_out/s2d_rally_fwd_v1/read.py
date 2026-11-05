"""S2D_RALLY_FWD_V1 — the forward read. usage: backend/.venv/bin/python research_out/s2d_rally_fwd_v1/read.py <seal16>
Refuses to run before the sealed read date."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], f"forward read not before {W['read_on_or_after']}"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np
from analytics.engine import Store
st = Store.get(); days = st.days; D = len(days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], float); AI = np.asarray(st.AI["book60"], float); M = np.asarray(st.Mkind["book60"])
ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)
r = st.atom_rows("PHYS:S2D"); r = r[np.asarray(st.dense_arr("P:ret20"))[r] == 4]
lo, hi = np.searchsorted(days, W["FORWARD"][0]), np.searchsorted(days, W["FORWARD"][1], side="right")
r = r[ok[r] & (day[r] >= lo) & (day[r] < hi)]
def dm(rr, y=A):
    d = day[rr]; n = np.bincount(d, minlength=D); s = np.bincount(d, y[rr], D); v = n > 0; return s[v] / n[v]
x = dm(r); junk = np.asarray(st.dense_arr("C:junk")); xj = dm(r[junk[r] == 0])
rng = np.random.default_rng(SPEC["seed"]); T = len(x); bs = []
for _ in range(2000):
    idx = np.empty(T, int); j = rng.integers(T)
    for k in range(T):
        j = rng.integers(T) if (k == 0 or rng.random() < 1 / 20) else (j + 1) % T; idx[k] = j
    bs.append(x[idx].mean())
m = float(x.mean()); se = float(x.std(ddof=1) / np.sqrt(T)); ub = float(np.quantile(bs, 0.95))
v = ("STOP" if m >= 0 else "CONFIRMED" if (m <= -0.5 and ub < 0 and T >= 80 and xj.mean() < 0)
     else "WEAK" if (m + 1.645 * se) < 0 else "NULL")
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "days": T, "events": int(len(r)), "mean": round(m, 3),
       "se": round(se, 3), "block_upper": round(ub, 3), "J0": round(float(xj.mean()), 3), "idio": round(float(dm(r, AI).mean()), 3),
       "median": round(float(np.median(A[r])), 3), "win_pct": round(float((A[r] > 0).mean() * 100), 1), "verdict": v}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1); print(out)
