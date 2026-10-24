"""PORTFOLIO_RISK_V1 — Phase B, sealed (k=4). See spec.json. Research only.
usage: nice -n 15 backend/.venv/bin/python research_out/portfolio_risk_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
assert SEAL == open(f"{H}/seal.txt").read().strip(), "seal.txt mismatch"
import numpy as np, pandas as pd
from sim import load, Sim, sector_map
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json"))

T, P, DAYS = load(); S = Sim(T, P, DAYS, sector_map())
SEEDS = [None if s == "orig" else int(s) for s in SP["runs"]["tie_break_seeds"]]
OFFS = SP["runs"]["start_offsets_grid_days"]
ARMS = {"BASE": {}, "V1_sector_cap": dict(sector_cap=2), "V2_corr_filter": dict(corr_max=0.7),
        "V3_regime_exposure": dict(bear_slots=5), "V4_dd_governor": dict(dd_gov=0.15, dd_size=0.5)}
M = ("cagr", "maxdd", "sharpe", "ret2022", "taken")
rows = []
for eng, mtm in (("PRIMARY", True), ("SECONDARY", False)):
    for arm, kw in ARMS.items():
        for sd in SEEDS:
            for off in OFFS:
                r = S.run(10, seed=sd, offset=off, mtm=mtm, **kw)
                rows.append(dict(engine=eng, arm=arm, seed=("orig" if sd is None else sd), offset=off,
                                 **{m: r[m] for m in M}, **{f"skip_{k}": v for k, v in r["skips"].items()}))
        g = pd.DataFrame([x for x in rows if x["engine"] == eng and x["arm"] == arm])
        log(f"{eng:9s} {arm:20s} CAGR {g.cagr.mean():+6.1f}±{g.cagr.std():4.1f}  maxDD {g.maxdd.mean():6.1f}±{g.maxdd.std():4.1f}  "
            f"Sharpe {g.sharpe.mean():.2f}  2022 {g.ret2022.mean():+6.1f}  trades {g.taken.mean():.0f}")
R = pd.DataFrame(rows); R.to_csv(f"{H}/runs.csv", index=False)

OUT = {"seal": SEAL, "spec": "spec.json", "n_runs_per_arm": len(SEEDS) * len(OFFS), "engines": {}}
for eng in ("PRIMARY", "SECONDARY"):
    E = R[R.engine == eng]; base = E[E.arm == "BASE"].set_index(["seed", "offset"])
    res = {"BASE": {m: dict(mean=round(float(base[m].mean()), 2), sd=round(float(base[m].std()), 2),
                            min=round(float(base[m].min()), 2), max=round(float(base[m].max()), 2)) for m in M}}
    for arm in list(ARMS)[1:]:
        V = E[E.arm == arm].set_index(["seed", "offset"]).loc[base.index]
        d = V[list(M)] - base[list(M)]
        a = d.maxdd >= 5.0; b = d.cagr >= -2.0; c = d.ret2022 > 0; nr = len(d); need = int(np.ceil(0.8 * nr))
        crit = dict(maxdd=dict(mean_delta=round(float(d.maxdd.mean()), 2), runs_ok=int(a.sum()),
                               ok=bool(d.maxdd.mean() >= 5.0 and a.sum() >= need)),
                    cagr=dict(mean_delta=round(float(d.cagr.mean()), 2), runs_ok=int(b.sum()),
                              ok=bool(d.cagr.mean() >= -2.0 and b.sum() >= need)),
                    ret2022=dict(mean_delta=round(float(d.ret2022.mean()), 2), runs_ok=int(c.sum()),
                                 ok=bool(d.ret2022.mean() > 0 and c.sum() >= need)))
        res[arm] = {"metrics": {m: dict(mean=round(float(V[m].mean()), 2), sd=round(float(V[m].std()), 2)) for m in M},
                    "delta": {m: dict(mean=round(float(d[m].mean()), 2), min=round(float(d[m].min()), 2),
                                      max=round(float(d[m].max()), 2)) for m in M},
                    "criteria": crit, "runs_all_three": int((a & b & c).sum()),
                    "verdict": ("PASS" if all(v["ok"] for v in crit.values()) else "FAIL") if eng == "PRIMARY" else "n/a (secondary)",
                    "skips_mean": {k: round(float(V[f"skip_{k}"].mean()), 1) for k in ("sector", "corr", "bear", "dd_half")}}
    OUT["engines"][eng] = res
for arm in list(ARMS)[1:]:
    log(arm, OUT["engines"]["PRIMARY"][arm]["verdict"], OUT["engines"]["PRIMARY"][arm]["criteria"])
json.dump(OUT, open(f"{H}/phase_b.json", "w"), indent=1)
log("DONE")
