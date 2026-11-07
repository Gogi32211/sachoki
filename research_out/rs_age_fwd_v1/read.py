"""RS_AGE_FWD_V1 — the forward read (once). usage: backend/.venv/bin/python research_out/rs_age_fwd_v1/read.py <seal16>"""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H_))
SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]
assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], "too early"
assert not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics.engine import Store
st = Store.get(); N = st.N; days = np.asarray(st.days); ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
rs = np.asarray(st.dense_arr("C:rs")); q60 = np.asarray(st.dense_arr("P:ret60")).astype(np.int64)
on = rs == 1; cstart = np.r_[True, tid[1:] != tid[:-1]]; start = on & (cstart | ~np.r_[False, on[:-1]])
idx = np.arange(N); AGE = np.where(on, idx - np.maximum.accumulate(np.where(start, idx, 0)) + 1, 0)
lo, hi = np.searchsorted(days, W["FORWARD"][0]), np.searchsorted(days, W["FORWARD"][1], side="right")
inw = (day >= lo) & (day < hi)
U = ok & on & (q60 >= 0) & inw; key = day * 5 + q60
YNG = U & (AGE <= 20); OLD = U & (AGE >= 21)
cm2 = pd.Series(A[YNG]).groupby(key[YNG]).mean()
X2 = np.full(N, np.nan); X2[OLD] = A[OLD] - cm2.reindex(key[OLD]).to_numpy()
m = OLD & np.isfinite(X2); s = pd.Series(X2[m]).groupby(day[m]).agg(["sum", "count"])
mean = float(X2[m].mean()) if m.any() else float("nan")
rng = np.random.default_rng(20261124); T = len(s); sv, cv = s["sum"].to_numpy(), s["count"].to_numpy(float); bs = []
for _ in range(2000):
    ix = np.empty(T, np.int64); i = 0
    while i < T:
        a = rng.integers(T); L = rng.geometric(1 / 20); k = min(L, T - i); ix[i:i + k] = (a + np.arange(k)) % T; i += k
    bs.append(sv[ix].sum() / cv[ix].sum())
lb = float(np.percentile(bs, 5))
halves = []
for h in W["halves"]:
    a_, b_ = np.searchsorted(days, h[0]), np.searchsorted(days, h[1], side="right"); mm = m & (day >= a_) & (day < b_)
    halves.append(float(X2[mm].mean()) if mm.any() else float("nan"))
v = ("NULL" if not mean > 0 else "CONFIRMED" if (mean >= 0.3 and lb > 0 and T >= 200 and all(x > 0 for x in halves))
     else "WEAK" if all(x > 0 for x in halves) else "NULL")
R = {"seal": SEAL, "read": time.strftime("%FT%T"), "lake_built": st.built, "mean_X2": round(mean, 3), "block_lb": round(lb, 3), "days": T,
     "halves": [round(x, 3) for x in halves], "verdict": v}
json.dump(R, open(f"{H_}/READ_LEDGER.json", "w"), indent=1)
print(json.dumps(R, indent=1))
