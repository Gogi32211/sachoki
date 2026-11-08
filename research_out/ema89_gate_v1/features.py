"""EMA89_GATE_V1 — features only (NO outcomes are read). Writes data/ aligned to analytics-lake rows (row i == bars_1d.parquet row i).
usage: backend/.venv/bin/python research_out/ema89_gate_v1/features.py
  data/st89.npy   int8   1 = close > EMA89 · 0 = close <= EMA89 · -1 = not computable (first 178 bars of a chain, as n21 e_N)
  data/dist89.npy float32 close / EMA89 - 1 (NaN when st89 = -1)
  data/age89.npy  int16  consecutive bars with st89 == 1 up to and including t (0 when st89 != 1), capped 32000
  data/signals.json      the signal list chosen by the spec rule (counts use elig + maturity flags and st89 only)"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
B = pd.read_parquet(paths.BARS, columns=["ticker", "d", "close"])
assert len(B) == st.N
tid = np.asarray(st.tid); assert (pd.factorize(B.ticker)[0] == tid).all()
c = B.close.to_numpy(np.float64); del B


@njit(cache=True)
def ema_state(c, tid, span, warm):
    n = len(c); a = 2.0 / (span + 1.0)
    st = np.full(n, -1, np.int8); dist = np.full(n, np.nan, np.float32); age = np.zeros(n, np.int16)
    e = 0.0; cnt = 0; run = 0
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]:
            e = c[i]; cnt = 0; run = 0
        else:
            e = a * c[i] + (1 - a) * e
        cnt += 1
        if cnt > warm and np.isfinite(c[i]) and e > 0:
            dist[i] = c[i] / e - 1
            if c[i] > e:
                st[i] = 1; run = min(run + 1, 32000)
            else:
                st[i] = 0; run = 0
            age[i] = run if st[i] == 1 else 0
        else:
            run = 0
    return st, dist, age


s89, d89, a89 = ema_state(c, tid.astype(np.int64), 89, 178)
np.save(f"{H}/data/st89.npy", s89); np.save(f"{H}/data/dist89.npy", d89); np.save(f"{H}/data/age89.npy", a89)
log("st89 share above", round(float((s89 == 1).sum() / max((s89 >= 0).sum(), 1)), 3), "computable", round(float((s89 >= 0).mean()), 3))

# ── signal list (spec rule) ──
SPEC = json.load(open(f"{H}/spec.json")) if os.path.exists(f"{H}/spec.json") else None
FAM = {"TZ", "L", "VABS", "ULT", "FRI", "B", "F", "G", "CCI", "PARA", "CISD", "RLH", "VOL", "DCOL", "GOG", "L34G", "LBRK"}
m = st.meta; day = np.asarray(st.day); days = st.days
mine_hi = int(np.searchsorted(days, "2012-12-31", side="right")) - 1 - 61; mine_lo = int(np.searchsorted(days, "2004-01-02"))
elig = np.asarray(st.elig) & (np.asarray(st.Mkind["book60"]) >= 0) & (s89 >= 0)
inM = (day >= mine_lo) & (day <= mine_hi); nM = int((elig & inM).sum())
out = []
for nm, kind, fam in zip(m["names"], m["kind"], m["family"]):
    take = (kind == "mark" and (fam in FAM or nm.startswith("combo_sig:"))) or (kind == "edge" and fam == "EDGE")
    if not take:
        continue
    r = np.asarray(st.atom_rows(nm)); r = r[elig[r] & inM[r]]
    if not len(r):
        continue
    share = len(r) / nM
    up = r[s89[r] == 1]; dn = r[s89[r] == 0]
    both = len(np.intersect1d(np.unique(day[up]), np.unique(day[dn])))
    ok = share <= 0.35 and len(np.unique(day[r])) >= 300 and both >= 100
    out.append({"atom": nm, "family": fam, "mine_rows": int(len(r)), "share": round(share, 4), "mine_days": int(len(np.unique(day[r]))),
                "both_days": int(both), "above_share": round(len(up) / len(r), 3), "selected": bool(ok)})
sel = [o["atom"] for o in out if o["selected"]]
json.dump({"selected": sel, "all": out}, open(f"{H}/data/signals.json", "w"), ensure_ascii=False, indent=1)
log("candidates", len(out), "selected", len(sel), "sha", hashlib.sha256(json.dumps(sel, ensure_ascii=False).encode()).hexdigest()[:16])
