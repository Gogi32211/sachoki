"""S_DRAMATURGY_V1 · part C — the 196 saved SIGNALS (S{n}-{k} combinations) — user 2026-11-09: "da konkretuli signalebi arafers
amboben?". Descriptive, same rise / fall starts and matched control as run.py.
  C1 phase map: rate of each combination's fire bars in the phases around rise starts vs control (lift), and vs fall starts.
  C2 out-of-selection level: every combination was mined in mode "2021" (selected on 2021+ data). Book60 market-excess
     (protocol v3) day-mean on 2004-20 (never seen by the miner) vs 2021-23 vs 2024-26; ρ between the eras.
usage: nice -n 15 backend/.venv/bin/python research_out/s_dramaturgy_v1/combos.py > research_out/s_dramaturgy_v1/combos.out 2>&1
"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from numpy.lib.stride_tricks import sliding_window_view as swv  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
from analytics.engine import Store, rows_for  # noqa: E402
from analytics.saved import favourites, code  # noqa: E402
from analytics import paths  # noqa: E402

st = Store.get(); N = st.N
tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); days = st.days; yr = np.asarray(st.year)[day]
el = np.asarray(st.elig).astype(bool)
CB = [f for f in favourites() if f["kind"] == "combo" and f.get("terms")]
log("combinations", len(CB))

B = pq.read_table(paths.BARS, columns=["high", "low", "close", "atr_14"]).to_pandas()
h, l, c, atr = (B[x].to_numpy(np.float64) for x in ("high", "low", "close", "atr_14")); del B
P, F = 10, 20
ok = np.zeros(N, bool); ok[P:N - F] = (tid[:N - F - P] == tid[P:N - F]) & (tid[P + F:] == tid[P:N - F])
piv_lo = np.zeros(N, bool); piv_hi = np.zeros(N, bool)
piv_lo[P:N - P] = l[P:N - P] <= swv(l, 2 * P + 1).min(1); piv_hi[P:N - P] = h[P:N - P] >= swv(h, 2 * P + 1).max(1)
fmax = np.full(N, np.nan); fmin = np.full(N, np.nan)
fmax[:N - F] = swv(h[1:], F).max(1)[:N - F]; fmin[:N - F] = swv(l[1:], F).min(1)[:N - F]
with np.errstate(invalid="ignore", divide="ignore"):
    good = ok & el & np.isfinite(atr) & (atr > 0) & (c > 0)
    rise = good & piv_lo & (fmax >= l + 3 * atr); fall = good & piv_hi & (fmin <= h - 3 * atr)
    band = np.digitize(c, [21, 89]); atrp = np.where(c > 0, atr / c, np.nan)
pool = np.flatnonzero(good & np.isfinite(atrp))
q = pd.Series(atrp[pool]).groupby(day[pool]).rank(pct=True).to_numpy(); aq = np.minimum((q * 5).astype(int), 4)
cp = (day[pool] * 3 + band[pool]) * 5 + aq; o = np.argsort(cp, kind="stable"); pool, cp = pool[o], cp[o]
uc, us, un = np.unique(cp, return_index=True, return_counts=True)
CELL = np.full(N, -1, np.int64); CELL[pool] = cp
rng = np.random.default_rng(20261124)


def control(ev):
    ev = ev[CELL[ev] >= 0]; j = np.searchsorted(uc, CELL[ev])
    return pool[us[j] + (rng.random(len(ev)) * un[j]).astype(np.int64)]


evr, evf = np.flatnonzero(rise), np.flatnonzero(fall); cr, cf = control(evr), control(evf)
R60 = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
okr = el & np.isfinite(R60); nd = len(days)
mu = np.bincount(day[okr], R60[okr], minlength=nd) / np.maximum(np.bincount(day[okr], minlength=nd), 1)
A60 = R60 - mu[day]; del R60
PH = {"pre-turn −5..−1": (-5, -1), "turn 0..+2": (0, 2), "rise +3..+10": (3, 10), "late +11..+20": (11, 20)}


def rate(ev, fire, lo, hi):
    """share (%) of events with a fire bar in [ev+lo, ev+hi], same chain"""
    hit = np.zeros(len(ev), bool)
    for k in range(lo, hi + 1):
        r = ev + k; okk = (r >= 0) & (r < N); okk[okk] &= tid[r[okk]] == tid[ev[okk]]
        hit[okk] |= fire[r[okk]]
    return hit.mean() * 100


def lvl(r, lo, hi):
    r = r[(yr[r] >= lo) & (yr[r] <= hi) & el[r] & np.isfinite(A60[r])]
    if len(r) < 30:
        return None, int(len(r))
    return round(float(pd.Series(A60[r]).groupby(day[r]).mean().mean()), 3), int(len(r))


out = []
fire = np.zeros(N, bool)
for i, f in enumerate(CB):
    R = np.asarray(rows_for(st, f["terms"]), np.int64)
    fire[:] = False; fire[R] = True
    row = {"code": code(f), "labels": f.get("labels"), "fires": int(len(R)), "phases": {}}
    for p, (lo, hi) in PH.items():
        a, b, x = rate(evr, fire, lo, hi), rate(cr, fire, lo, hi), rate(evf, fire, lo, hi)
        y = rate(cf, fire, lo, hi)
        row["phases"][p] = {"rise_pct": round(a, 3), "ctrl_pct": round(b, 3), "rise_lift": round(a / b, 2) if b > 0 else None,
                            "fall_lift": round(x / y, 2) if y > 0 else None}
    for w, (lo, hi) in {"y2004_20": (2004, 2020), "y2021_23": (2021, 2023), "y2024_26": (2024, 2026)}.items():
        row[w], row[w + "_n"] = lvl(R, lo, hi)
    out.append(row)
    if i % 20 == 0:
        log(i, row["code"], row["fires"], row["y2004_20"], row["y2021_23"], row["y2024_26"])
df = pd.DataFrame([{"code": r["code"], "fires": r["fires"], "M_2004_20": r["y2004_20"], "n_2004_20": r["y2004_20_n"], "M_2021_23": r["y2021_23"],
                    "M_2024_26": r["y2024_26"], **{f"lift_{p.split()[0]}": r["phases"][p]["rise_lift"] for p in PH},
                    **{f"fall_{p.split()[0]}": r["phases"][p]["fall_lift"] for p in PH}} for r in out])
summ = {"n": len(df), "with_2004_20": int(df.M_2004_20.notna().sum()),
        "pos_2004_20": int((df.M_2004_20 > 0).sum()), "ge019_2004_20": int((df.M_2004_20 >= 0.19).sum()),
        "median_M": {c_: round(float(df[c_].median()), 3) for c_ in ("M_2004_20", "M_2021_23", "M_2024_26")},
        "rho_2021_23_vs_2004_20": round(float(df[["M_2021_23", "M_2004_20"]].corr("spearman").iloc[0, 1]), 3),
        "rho_2021_23_vs_2024_26": round(float(df[["M_2021_23", "M_2024_26"]].corr("spearman").iloc[0, 1]), 3)}
log("summary", json.dumps(summ, ensure_ascii=False))
json.dump({"label": "descriptive — part C of S_DRAMATURGY_V1 (saved combinations)", "summary": summ, "combos": out},
          open(os.path.join(H, "RESULT_COMBOS.json"), "w"), indent=1, ensure_ascii=False)
df.to_csv(os.path.join(H, "combos_table.csv"), index=False)
log("done")
