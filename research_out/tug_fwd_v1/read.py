"""TUG_FWD_V1 — the forward read of AR_001 H1 (TUG top decile = veto) on live data after the seal.
usage: backend/.venv/bin/python research_out/tug_fwd_v1/read.py <seal16> [--interim | --dry]
--interim: first 12 months, numbers, NO verdict (on or after the interim date). Final read refuses before its date.
--dry:     code check on 2016-17 (VERIFY years, already seen by AR_001) — numbers only, never a verdict.
The event definition is AR_001's sealed features.py byte for byte (sha256 asserted); the only change is the input file:
the nightly lake bars (same schema, same chains) instead of the frozen stitched frame, so new days exist."""
import os, sys, json, hashlib, time, subprocess, tempfile
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]; INTERIM = "--interim" in sys.argv; DRY = "--dry" in sys.argv
if not DRY:
    assert time.strftime("%Y-%m-%d") >= (W["interim_on_or_after"] if INTERIM else W["read_on_or_after"]), "too early"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd, duckdb
from analytics import paths
from analytics.engine import Store
FEAT = os.path.join(RO, SPEC["definition"]["features_file"]); src = open(FEAT, "rb").read()
assert hashlib.sha256(src).hexdigest() == SPEC["definition"]["features_sha256"], "AR_001 features.py changed"
OLD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"; assert src.decode().count(OLD) == 1
tmp = tempfile.mkdtemp(); fp = os.path.join(tmp, "features_live.py"); ev = os.path.join(tmp, "events.parquet")
open(fp, "w").write(src.decode().replace(OLD, paths.BARS))
r = subprocess.run([sys.executable, fp, "--out", ev], capture_output=True, text=True); assert r.returncode == 0, r.stderr[-1500:]
E = pd.read_parquet(ev); E = E[E.arm == SPEC["definition"]["arm"]]
st = Store.get(); days = np.asarray(st.days); D = len(days); N = st.N; elig = np.asarray(st.elig)
B = duckdb.sql(f"select sym, cast(d as varchar) as d from '{paths.BARS}'").df(); assert len(B) == N, (len(B), N)
key = pd.Series(np.arange(N), index=pd.MultiIndex.from_arrays([B.sym.astype(str).to_numpy(), B.d.str[:10].to_numpy()]))
key = key[~key.index.duplicated()]
ix = key.reindex(pd.MultiIndex.from_arrays([E.sym.astype(str).to_numpy(), E.d.astype(str).str[:10].to_numpy()])).to_numpy()
ARM = np.zeros(N, bool); ARM[ix[np.isfinite(ix)].astype(np.int64)] = True
win = W["DRY"] if DRY else (W["halves"][0] if INTERIM else W["FORWARD"])
day = np.asarray(st.day).astype(np.int64); lo, hi = np.searchsorted(days, win[0]), np.searchsorted(days, win[1], side="right")
A = np.asarray(st.Akind["book60"], np.float64); M = np.asarray(st.Mkind["book60"])
ok = elig & np.isfinite(A) & (M >= 0) & (M <= D - 1) & (day >= lo) & (day < hi)
a, b = ok & ARM, ok & ~ARM
dd = np.unique(day[ok]); ia, ib = np.searchsorted(dd, day[a]), np.searchsorted(dd, day[b]); T = len(dd)
sa, wa = np.bincount(ia, A[a], T), np.bincount(ia, None, T).astype(float); sb, wb = np.bincount(ib, A[b], T), np.bincount(ib, None, T).astype(float)
delta = float(sa.sum() / max(wa.sum(), 1) - sb.sum() / max(wb.sum(), 1))
rng = np.random.default_rng(SPEC["seed"]); bs = np.empty(5000)
for k in range(5000):
    L = rng.geometric(1 / 20, size=T // 8 + 64); s0 = rng.integers(T, size=len(L)); cs = np.cumsum(L)
    while cs[-1] < T:
        L = np.r_[L, rng.geometric(1 / 20, size=64)]; s0 = np.r_[s0, rng.integers(T, size=64)]; cs = np.cumsum(L)
    j = np.searchsorted(cs, T) + 1; L, s0, cs = L[:j], s0[:j], cs[:j]; q = ((np.repeat(s0, L) + np.arange(cs[-1]) - np.repeat(cs - L, L)) % T)[:T]
    bs[k] = sa[q].sum() / max(wa[q].sum(), 1) - sb[q].sum() / max(wb[q].sum(), 1)
p = float((1 + (bs >= 0).sum()) / (1 + len(bs)))                                   # claimed side −1
h1 = np.searchsorted(days, W["halves"][1][0]); half = []
for m_ in (dd < h1, dd >= h1):
    half.append(round(float(sa[m_].sum() / max(wa[m_].sum(), 1) - sb[m_].sum() / max(wb[m_].sum(), 1)), 3) if m_.any() and wa[m_].sum() else None)
mon = pd.Series(days[dd]).str[:7].to_numpy()
monthly = (pd.Series(sa).groupby(mon).sum() / pd.Series(wa).groupby(mon).sum() - pd.Series(sb).groupby(mon).sum() / pd.Series(wb).groupby(mon).sum()).round(3)
band = np.asarray(st.dense_arr("C:band"))
bands = {lab: round(float(np.nanmean(A[a & (band == k)]) - np.nanmean(A[b & (band == k)])), 3) for k, lab in enumerate(["<$21", "$21-89", ">=$89"]) if (a & (band == k)).sum() >= 20}
bar = SPEC["bar"]
if DRY or INTERIM:
    verdict = "DRY (code check, no verdict)" if DRY else "INTERIM (descriptive, no verdict)"
elif delta >= 0.25:
    verdict = "REFUTED"
elif delta <= -0.25 and p <= 0.10 and T >= 400 and all(h is not None and h < 0 for h in half):
    verdict = "CONFIRMED"
elif delta < 0 and all(h is not None and h < 0 for h in half):
    verdict = "WEAK"
else:
    verdict = "NULL"
out = {"name": SPEC["name"], "seal": SEAL, "run": time.strftime("%FT%T"), "window": win, "days": T, "n_arm": int(a.sum()), "n_base": int(b.sum()),
       "arm_A": round(float(A[a].mean()), 3) if a.any() else None, "base_A": round(float(A[b].mean()), 3) if b.any() else None,
       "delta_pp": round(delta, 3), "median_arm": round(float(np.median(A[a])), 3) if a.any() else None, "median_base": round(float(np.median(A[b])), 3) if b.any() else None,
       "p_block_one_sided": round(p, 4), "halves": half, "bands": bands, "monthly": monthly.to_dict(), "verdict": verdict}
fn = "DRY" if DRY else ("INTERIM" if INTERIM else "RESULT")
json.dump(out, open(f"{H_}/{fn}.json", "w"), indent=1, ensure_ascii=False); print(json.dumps({k: v for k, v in out.items() if k != "monthly"}, ensure_ascii=False))
