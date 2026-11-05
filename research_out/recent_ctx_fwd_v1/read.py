"""RECENT_CTX_FWD_V1 — the forward read. usage: backend/.venv/bin/python research_out/recent_ctx_fwd_v1/read.py <seal16>
Refuses to run before the sealed read date."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], f"forward read not before {W['read_on_or_after']}"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np
from scipy.stats import norm
from analytics.engine import Store
st = Store.get(); D = len(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], float); M = np.asarray(st.Mkind["book60"]); ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)
lo, hi = np.searchsorted(st.days, W["FORWARD"][0]), np.searchsorted(st.days, W["FORWARD"][1], side="right")
dense = {}
def dv(v):
    if v not in dense:
        dense[v] = np.asarray(st.dense_arr(v))
    return dense[v]
def sig_rows(sd):
    R = st.atom_rows(sd["atoms"][0])
    for a in sd["atoms"][1:]:
        R = np.intersect1d(R, st.atom_rows(a))
    for v, b in sd["dense"]:
        R = R[np.isin(dv(v)[R], b)]
    return R[ok[R] & (day[R] >= lo) & (day[R] < hi)]
def dm(rr):
    d = day[rr]; n = np.bincount(d, minlength=D); s = np.bincount(d, A[rr], D); out = np.full(D, np.nan); v = n > 0; out[v] = s[v] / n[v]; return out
res = []
for h in SPEC["tests"]["hypotheses"]:
    R = sig_rows(h["signal_def"]); c = h["context"]
    m = np.isin(dv(c[1])[R], c[2]) if c[0] == "d" else np.isin(R, st.atom_rows(c[1]))
    a, b = dm(R[m]), dm(R[~m]); v = np.isfinite(a) & np.isfinite(b); x = (a - b)[v]; T = len(x)
    sgn = 1 if h["direction"] == "+" else -1
    mean = float(x.mean()) if T else float("nan"); se = float(x.std(ddof=1) / np.sqrt(T)) if T > 1 else float("nan")
    p = float(norm.sf(sgn * mean / se)) if T > 1 and se > 0 else 1.0
    res.append({**{k: h[k] for k in ("id", "signal", "label", "direction")}, "days": T, "diff": round(mean, 3), "se": round(se, 3), "p": p})
ps = np.array([r["p"] for r in res]); o = np.argsort(ps); n = len(ps); q = np.empty(n)
q[o] = np.minimum.accumulate((ps[o] * n / np.arange(1, n + 1))[::-1])[::-1]
for r, qq in zip(res, np.minimum(q, 1)):
    sgn = 1 if r["direction"] == "+" else -1; right = np.isfinite(r["diff"]) and sgn * r["diff"] > 0
    r["q"] = round(float(qq), 4)
    r["verdict"] = ("STOP" if not right else "CONFIRMED" if (qq < 0.10 and abs(r["diff"]) >= 0.5 and r["days"] >= 40) else "WEAK" if r["p"] < 0.05 else "NULL")
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "k": n, "confirmed": sum(r["verdict"] == "CONFIRMED" for r in res),
       "weak": sum(r["verdict"] == "WEAK" for r in res), "results": res, "verdict": {r["id"]: r["verdict"] for r in res}}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print({k: out[k] for k in ("k", "confirmed", "weak")})
