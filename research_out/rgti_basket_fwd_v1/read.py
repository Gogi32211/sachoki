"""RGTI_BASKET_FWD_V1 — forward reads (interim once, final once).
usage: backend/.venv/bin/python research_out/rgti_basket_fwd_v1/read.py <seal16> interim|final"""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H_))
SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
MODE = sys.argv[2]; assert MODE in ("interim", "final")
SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]
ROWS = W["interim"]["rows"] if MODE == "interim" else W["FORWARD"]
DUE = W["interim"]["read_on_or_after"] if MODE == "interim" else W["read_on_or_after"]
OUT = f"{H_}/{'INTERIM_LEDGER' if MODE == 'interim' else 'READ_LEDGER'}.json"
assert time.strftime("%Y-%m-%d") >= DUE, "too early"
assert not os.path.exists(OUT), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics.engine import Store
st = Store.get(); N = st.N; days = np.asarray(st.days)
day = np.asarray(st.day).astype(np.int64); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
names = set(st.meta["names"])
for a in ("sig_t2g", "combo_sig:ROCKET", "vol_bucket:VB"):
    assert a in names, f"atom {a} missing — definition changed, do not read"


def atom(a):
    x = np.zeros(N, bool); x[st.atom_rows(a)] = True; return x


band = np.asarray(st.dense_arr("C:band")); rs = np.asarray(st.dense_arr("C:rs"))
lo, hi = np.searchsorted(days, ROWS[0]), np.searchsorted(days, ROWS[1], side="right")
inw = (day >= lo) & (day < hi)
U = ok & inw & (band == 0) & (rs == 1)
ARM = U & atom("sig_t2g") & atom("combo_sig:ROCKET") & atom("vol_bucket:VB"); BASE = U & ~ARM
cm = pd.Series(A[BASE]).groupby(day[BASE]).mean()
X2 = np.full(N, np.nan); X2[ARM] = A[ARM] - cm.reindex(day[ARM]).to_numpy()


def day_series(x, m):
    m = m & np.isfinite(x); return pd.Series(x[m]).groupby(day[m]).mean()


def block_lb(s, q=2.5):
    v = s.to_numpy(); T = len(v)
    if T < 5:
        return float("nan")
    rng = np.random.default_rng(20261124); bs = []
    for _ in range(2000):
        ix = np.empty(T, np.int64); i = 0
        while i < T:
            a = rng.integers(T); L = rng.geometric(1 / 20); k = min(L, T - i); ix[i:i + k] = (a + np.arange(k)) % T; i += k
        bs.append(v[ix].mean())
    return float(np.percentile(bs, q))


R = {"seal": SEAL, "mode": MODE, "read": time.strftime("%FT%T"), "lake_built": getattr(st, "built", None), "rows": ROWS,
     "arm_rows": int(ARM.sum()), "arm_tickers": int(len(np.unique(np.asarray(st.tid)[ARM])))}
for H, x in (("H1", A), ("H2", X2)):
    s = day_series(x, ARM); mean = float(s.mean()) if len(s) else float("nan")
    halves = []
    for h in W["halves"]:
        a_, b_ = np.searchsorted(days, h[0]), np.searchsorted(days, h[1], side="right")
        hs = s[(s.index >= a_) & (s.index < b_)]; halves.append(float(hs.mean()) if len(hs) else float("nan"))
    rec = {"day_mean": round(mean, 3), "days": int(len(s)), "median_row": round(float(np.nanmedian(x[ARM])), 3) if ARM.any() else None}
    if MODE == "interim":
        rec["verdict"] = "STOP" if not mean > 0 else "CONTINUE"
    else:
        lb = block_lb(s); rec.update({"block_lb_0.025": round(lb, 3), "halves": [round(v, 3) for v in halves]})
        rec["verdict"] = ("NULL" if not mean > 0 else "CONFIRMED" if (mean >= 0.5 and lb > 0 and len(s) >= 100 and all(v > 0 for v in halves))
                          else "WEAK" if all(v > 0 for v in halves) else "NULL")
    R[H] = rec
a = A[ARM]
R["descriptive"] = {"win": round(float((a > 0).mean()), 3) if len(a) else None,
                    "top1pct_profit_share": round(float(np.sort(a)[-max(1, len(a) // 100):].sum() / a.sum()), 3) if len(a) and a.sum() > 0 else None,
                    "share_gt30": round(float((a > 30).mean()), 3) if len(a) else None,
                    "base_share_gt30": round(float((A[BASE] > 30).mean()), 3) if BASE.any() else None}
json.dump(R, open(OUT, "w"), indent=1)
print(json.dumps(R, indent=1, ensure_ascii=False))
