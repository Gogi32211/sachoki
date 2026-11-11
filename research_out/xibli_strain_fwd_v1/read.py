"""XIBLI_STRAIN_FWD_V1 — the forward read (ONCE). usage (repo root):
    backend/.venv/bin/python research_out/xibli_strain_fwd_v1/read.py <seal16>            (refuses before read_on_or_after; writes READ_LEDGER.json)
    backend/.venv/bin/python research_out/xibli_strain_fwd_v1/read.py --dry LO HI          (pre-seal dry run on a PAST window: power / code check, no ledger)"""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
SPEC = json.load(open(f"{H_}/spec.json")) if os.path.exists(f"{H_}/spec.json") else None
DRY = sys.argv[1] == "--dry"
if DRY:
    LO, HI = sys.argv[2], sys.argv[3]; halves = [[LO, HI]]
else:
    SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
    W = SPEC["windows"]; LO, HI = W["FORWARD"]; halves = W["halves"]
    interim = "--interim" in sys.argv
    gate = W["interim_descriptive_on_or_after"] if interim else W["read_on_or_after"]
    assert time.strftime("%Y-%m-%d") >= gate, "too early"
    assert interim or not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
    if interim:
        HI = halves[0][1]; halves = halves[:1]
os.environ["PROTOCOL_V3"] = "1"                         # Akind = Book60 raw − same-day mean of eligible bars (the sealed M)
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "xibli_strain_v1"))
import numpy as np, pandas as pd
from analytics.engine import Store
from analytics import paths
from features import strain                             # identical U code as the 2004-26 study (seal 0e95d2fab778f424)
st = Store.get(); N = st.N; days = np.asarray(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
B = pd.read_parquet(paths.BARS, columns=["ticker", "d", "close"]); O = pd.read_parquet(paths.OUTCOMES, columns=["ticker", "d", "band", "atr_q"])
assert len(B) == N == len(O) and (B.ticker.to_numpy() == O.ticker.to_numpy()).all(), "lake rows not aligned"
lo, hi = np.searchsorted(days, LO), np.searchsorted(days, HI, side="right")
inw = (day >= lo) & (day < hi)
U60 = np.full(N, np.nan); R60 = np.full(N, np.nan)
c = B.close.to_numpy(float); tkr = B.ticker.to_numpy()
starts = np.r_[0, np.flatnonzero(tkr[1:] != tkr[:-1]) + 1, N]
for a, b in zip(starts[:-1], starts[1:]):
    if not inw[a:b].any() or b - a < 130:
        continue
    cc = np.where(c[a:b] > 0, c[a:b], np.nan)
    if np.isnan(cc).any():
        continue
    U60[a:b] = strain(np.log(cc), 60); R60[a + 60:b] = cc[60:] / cc[:-60] - 1
E = ok & inw & np.isfinite(U60) & np.isfinite(R60)
ix = np.flatnonzero(E)
df = pd.DataFrame({"i": ix, "day": day[ix], "u": U60[ix], "r": R60[ix], "band": O.band.to_numpy()[ix], "aq": O.atr_q.to_numpy()[ix], "A": A[ix]})
df["pr"] = df.groupby("day").r.rank(pct=True); df["rq"] = np.minimum((df.pr * 5).astype(int), 4)
df["grp"] = np.where(df.pr >= 0.70, 1, np.where(df.pr <= 0.30, -1, 0))
df = df[df.grp != 0].copy()
df["ut"] = df.groupby(["day", "grp"]).u.rank(pct=True).pipe(lambda s: np.minimum((s * 3).astype(int), 2))
df["cell"] = ((df.day.astype(np.int64) * 3 + df.band.astype(np.int64)) * 5 + df.aq.astype(np.int64)) * 5 + df.rq
rng_seed = 20261124; out = {}
for h, g, side in (("H1", 1, +1), ("H2", -1, -1)):
    q = df[df.grp == g]; hiU, loU = q[q.ut == 2], q[q.ut == 0]
    cm = loU.groupby("cell").A.mean(); x = hiU.A.to_numpy() - cm.reindex(hiU.cell).to_numpy(); k = np.isfinite(x)
    s = pd.DataFrame({"day": hiU.day.to_numpy()[k], "x": x[k]}).groupby("day").x.agg(["sum", "count"])
    mean = float(s["sum"].sum() / s["count"].sum()) if len(s) else float("nan")
    rng = np.random.default_rng(rng_seed); T = len(s); sv, cv = s["sum"].to_numpy(), s["count"].to_numpy(float); bs = []
    for _ in range(2000):
        ixx = np.empty(T, np.int64); j = 0
        while j < T:
            a_ = rng.integers(T); L = rng.geometric(1 / 20); kk = min(L, T - j); ixx[j:j + kk] = (a_ + np.arange(kk)) % T; j += kk
        bs.append(sv[ixx].sum() / cv[ixx].sum())
    alpha = 0.025
    bound = float(np.percentile(bs, 100 * alpha)) if side > 0 else float(np.percentile(bs, 100 * (1 - alpha)))
    hv = []
    for hh in halves:
        a_, b_ = np.searchsorted(days, hh[0]), np.searchsorted(days, hh[1], side="right"); m_ = (s.index >= a_) & (s.index < b_)
        hv.append(float(s["sum"][m_].sum() / s["count"][m_].sum()) if m_.any() else float("nan"))
    se = float(np.std(bs))
    v = ("NULL (wrong side)" if not side * mean > 0 else
         "CONFIRMED" if side * mean >= 0.19 and side * bound > 0 and T >= 400 and all(side * y > 0 for y in hv) else
         "WEAK" if all(side * y > 0 for y in hv) else "NULL")
    out[h] = {"delta_highU_minus_lowU": round(mean, 3), "bound": round(bound, 3), "boot_se": round(se, 3), "days": T, "events": int(s["count"].sum()),
              "halves": [round(y, 3) for y in hv], "highU_M": round(float(hiU.A.mean()), 3), "lowU_M": round(float(loU.A.mean()), 3),
              "verdict": None if DRY else v, "mde_80pct": round(se * (1.96 + 0.84), 3)}
R = {"window": [LO, HI], "lake_built": st.built, "dry": DRY, "tests": out}
print(json.dumps(R, indent=1))
if not DRY:
    R["seal"] = SEAL; R["read"] = time.strftime("%FT%T")
    json.dump(R, open(f"{H_}/{'INTERIM.json' if interim else 'READ_LEDGER.json'}", "w"), indent=1)
