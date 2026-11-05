"""MOM60_FWD_V1 — the forward read. usage: backend/.venv/bin/python research_out/mom60_fwd_v1/read.py <seal16> [--interim]
--interim: first 12 months only, numbers printed, NO verdict (allowed on or after the interim date). Final read refuses before its date."""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H_))
SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]; INTERIM = "--interim" in sys.argv
assert time.strftime("%Y-%m-%d") >= (W["interim_descriptive_on_or_after"] if INTERIM else W["read_on_or_after"]), "too early"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics import paths
from analytics.engine import Store
from analytics.n82_persist import _grank
st = Store.get(); days = np.asarray(st.days); D = len(days); N = st.N
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); elig = np.asarray(st.elig)
c = pd.read_parquet(paths.BARS, columns=["close"]).close.to_numpy(float)
first = np.r_[True, tid[1:] != tid[:-1]]; age = np.arange(N) - np.maximum.accumulate(np.where(first, np.arange(N), 0))
r60 = np.full(N, np.nan); r60[60:] = c[60:] / c[:-60] - 1; r60[age < 60] = np.nan
win = W["halves"][0] if INTERIM else W["FORWARD"]
lo, hi = np.searchsorted(days, win[0]), np.searchsorted(days, win[1], side="right")


def per_day(H, seg=None):
    A = np.asarray(st.Akind[H], np.float64); M = np.asarray(st.Mkind[H])
    ok = elig & np.isfinite(A) & (M >= 0) & (M <= D - 1) & np.isfinite(r60) & (day >= lo) & (day < hi)
    s = np.zeros(N, np.int64) if seg is None else np.asarray(seg).astype(np.int64)
    ok &= s >= 0; i = np.flatnonzero(ok); key = day[i] * 8 + s[i]; K = D * 8
    xr, yr = _grank(key, r60[i]), _grank(key, A[i]); y = A[i]
    n = np.bincount(key, minlength=K).astype(float); m_ = lambda v: np.bincount(key, v, K) / np.maximum(n, 1)
    cov = m_(xr * yr) - m_(xr) * m_(yr); vx = m_(xr * xr) - m_(xr) ** 2; vy = m_(yr * yr) - m_(yr) ** 2
    ic = np.where((n >= 30) & (vx > 0) & (vy > 0), cov / np.sqrt(np.maximum(vx * vy, 1e-12)), np.nan)
    q5, q1 = xr > 0.8, xr <= 0.2
    n5, n1 = np.bincount(key[q5], minlength=K), np.bincount(key[q1], minlength=K)
    sp = np.where((n5 >= 5) & (n1 >= 5) & (n >= 30), np.bincount(key[q5], y[q5], K) / np.maximum(n5, 1) - np.bincount(key[q1], y[q1], K) / np.maximum(n1, 1), np.nan)
    return ic.reshape(D, 8), sp.reshape(D, 8)


def boot_lo(x, seed):
    x = x[np.isfinite(x)]; T = len(x)
    if T < 2:
        return float("nan")
    rng = np.random.default_rng(seed); ar = np.arange(T); bs = []
    for _ in range(2000):
        s0 = rng.random(T) < 1 / 20; s0[0] = True; j = rng.integers(T, size=T); last = np.maximum.accumulate(np.where(s0, ar, 0))
        bs.append(x[(j[last] + ar - last) % T].mean())
    return float(np.quantile(bs, 0.05))


ic, sp = per_day("h20"); ic, sp = ic[:, 0], sp[:, 0]; v = np.isfinite(ic) & np.isfinite(sp); dd = np.flatnonzero(v)
T = int(v.sum()); m_ic = float(np.mean(ic[v])) if T else float("nan"); m_sp = float(np.mean(sp[v])) if T else float("nan")
lb = boot_lo(sp[v], SPEC["seed"])
h1 = np.searchsorted(days, W["halves"][1][0])
halves = [float(np.mean(sp[dd[dd < h1]])) if (dd < h1).any() else None, float(np.mean(sp[dd[dd >= h1]])) if (dd >= h1).any() else None]
if INTERIM:
    verdict = "INTERIM (descriptive, no verdict)"
elif not (m_ic > 0):
    verdict = "STOP"
elif m_sp >= 0.5 and lb > 0 and T >= 400 and all(h is not None and h > 0 for h in halves):
    verdict = "CONFIRMED"
elif m_sp > 0 and all(h is not None and h > 0 for h in halves):
    verdict = "WEAK"
else:
    verdict = "NULL"
desc = {}
for H in ("h5", "h10", "book60"):
    a, b = per_day(H); desc[H] = {"ic": round(float(np.nanmean(a[:, 0])), 4), "spread": round(float(np.nanmean(b[:, 0])), 3)}
for fam, lab in (("C:rs", ["RS broken", "RS intact"]), ("C:band", ["<$21", "$21-89", ">=$89"])):
    a, b = per_day("h20", st.dense_arr(fam))
    desc[fam] = {lab[k]: {"ic": round(float(np.nanmean(a[:, k])), 4), "spread": round(float(np.nanmean(b[:, k])), 3)} for k in range(len(lab))}
spy = pd.Series(np.asarray(st.dense_arr("C:spy"))).groupby(day).first().reindex(range(D)).fillna(-1).astype(int).to_numpy()
desc["spy"] = {str(k): round(float(np.mean(sp[dd[spy[dd] == k]])), 3) for k in range(4) if (spy[dd] == k).sum() >= 20}
desc["monthly"] = pd.Series(sp[dd]).groupby(pd.Series(days[dd]).str[:7].to_numpy()).mean().round(3).to_dict()
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "window": win, "days": T, "ic_mean": round(m_ic, 4),
       "spread_mean_pp": round(m_sp, 3), "spread_median_pp": round(float(np.median(sp[v])), 3) if T else None, "block_lower": round(lb, 3),
       "halves_spread": [None if h is None else round(h, 3) for h in halves], "verdict": verdict, "descriptive": desc}
json.dump(out, open(f"{H_}/{'INTERIM' if INTERIM else 'RESULT'}.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(out, ensure_ascii=False)[:2000])
