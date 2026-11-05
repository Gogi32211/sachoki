"""RTB_EXT_FWD_V1 — the forward read. usage: backend/.venv/bin/python research_out/rtb_ext_fwd_v1/read.py <seal16>
Refuses to run before the sealed read date."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], f"forward read not before {W['read_on_or_after']}"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np
from analytics.engine import Store
st = Store.get(); D = len(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], float); M = np.asarray(st.Mkind["book60"]); ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)
e50 = np.asarray(st.dense_arr("P:e50")); junk = np.asarray(st.dense_arr("C:junk"))
lo, hi = np.searchsorted(st.days, W["FORWARD"][0]), np.searchsorted(st.days, W["FORWARD"][1], side="right")
r = st.atom_rows("EDGEP:RTB🟡"); r = r[ok[r] & (day[r] >= lo) & (day[r] < hi) & (e50[r] >= 0)]
def dm(rr):
    d = day[rr]; n = np.bincount(d, minlength=D); s = np.bincount(d, A[rr], D); out = np.full(D, np.nan); v = n > 0; out[v] = s[v] / n[v]; return out
def paired(arm, base):
    a, b = dm(arm), dm(base); v = np.isfinite(a) & np.isfinite(b); return (a - b)[v]
arm, base = r[e50[r] >= 2], r[e50[r] <= 1]
x = paired(arm, base); xj = paired(arm[junk[arm] == 0], base[junk[base] == 0]); T = len(x)
rng = np.random.default_rng(SPEC["seed"]); bs = []
ar = np.arange(T)
for _ in range(2000):
    s0 = rng.random(T) < 1 / 20; s0[0] = True; j = rng.integers(T, size=T); last = np.maximum.accumulate(np.where(s0, ar, 0))
    bs.append(x[(j[last] + ar - last) % T].mean())
m = float(x.mean()) if T else float("nan"); se = float(x.std(ddof=1) / np.sqrt(T)) if T > 1 else float("nan"); ub = float(np.quantile(bs, 0.95)) if T else float("nan")
v = ("STOP" if not (m < 0) else "CONFIRMED" if (m <= -1.0 and ub < 0 and T >= 40 and xj.size and xj.mean() < 0)
     else "WEAK" if (m + 1.645 * se) < 0 else "NULL")
q = {f"q{k + 1}": round(float(np.nanmean(paired(r[e50[r] == k], base))), 3) for k in (2, 3, 4)}
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "paired_days": T, "arm_fires": int(len(arm)), "base_fires": int(len(base)),
       "paired_diff": round(m, 3), "se": round(se, 3), "block_upper": round(ub, 3), "J0_diff": round(float(xj.mean()), 3) if xj.size else None,
       "per_quintile": q, "verdict": v}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1); print(out)
