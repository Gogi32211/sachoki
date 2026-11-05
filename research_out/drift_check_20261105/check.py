import sys, json, numpy as np, pandas as pd
sys.path.insert(0, 'backend')
from analytics.engine import Store
st = Store.get(); days = np.asarray(st.days); D = len(days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["h20"], float); M = np.asarray(st.Mkind["h20"]); ok = np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & (M <= D - 1)
dr = {r["setup"]: r for r in json.load(open("reports/brain_daily/drift.json"))}
SET = {"coil_floor": ("EDGE:🧊Coil-Floor", "EDGEP:🧊CF"), "d_l1_reversal": ("EDGE:D+L1", "EDGEP:D+L1"), "engulf_absorb_rev": ("EDGE:🌀Engulf-AbsRev🟡", "EDGEP:🌀EAR"),
       "gem1_capbounce": (None, "EDGEP:CAP"), "l34cont": ("EDGE:🏆L34→L34", "EDGEP:🏆L34C")}
cut = np.searchsorted(days, "2021-10-01")
rng = np.random.default_rng(1)
for k, (h, p) in SET.items():
    r = []
    if h: x = st.atom_rows(h); r.append(x[day[x] < cut])
    x = st.atom_rows(p); r.append(x[day[x] >= cut]); r = np.unique(np.concatenate(r)); r = r[ok[r]]
    a0 = np.searchsorted(days, dr[k]["anchor"]); r = r[day[r] < a0]
    dm = pd.Series(A[r]).groupby(day[r]).mean(); v = dm.to_numpy(); n = int(dr[k]["post_days"]); post = dr[k]["post_mean"]
    blocks = np.array([v[i:i + n].mean() for i in range(0, len(v) - n + 1)])          # consecutive fire-day blocks (regime-aware)
    rand = np.array([rng.choice(v, n, replace=False).mean() for _ in range(5000)])   # i.i.d. days
    print(f"{k:18s} hist fire-days {len(v):5d} ({days[dm.index[0]]}..) mean {v.mean():+.2f} · post {post:+.2f} on {n} days "
          f"· percentile: consecutive-block {100*(blocks <= post).mean():5.1f} % · random-days {100*(rand <= post).mean():5.1f} % "
          f"· worst block {blocks.min():+.2f} · blocks below post {int((blocks <= post).sum())}/{len(blocks)}")
