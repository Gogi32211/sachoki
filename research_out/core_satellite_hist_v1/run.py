"""CORE_SATELLITE_HIST_V1 — SPY core + Brain 10-slot satellite on 2004-2021 (spec.json).
usage: backend/.venv/bin/python research_out/core_satellite_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); CA = f"{RO}/core_account_hist_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
# the CORE_ACCOUNT_HIST_V1 machinery (data, vetoes, simulate) — its own sealed code, run up to its evaluation loop
src = open(f"{CA}/run.py").read(); cut = src.index('OUT = {"seal": SEAL}; rng_seeds')
sys.argv = [f"{CA}/run.py", "c97625bee289b135"]; g = {"__file__": f"{CA}/run.py", "__name__": "core_account"}
exec(compile(src[:cut], f"{CA}/run.py", "exec"), g)
np, pd, log, GV, sig, cand, simulate, spy, HALVES = (g[k] for k in ("np", "pd", "log", "GV", "sig", "cand", "simulate", "spy", "HALVES"))

DROP = {"z11t11", "z_absorb_turn", "z1gt36", "z1gcrown", "g3abs_lead", "engulfabs"}
import edge_replay as er
from brain import registry
col_of = {e["id"]: e.get("col") for e in json.load(open("/Users/sachoki/Desktop/sachoki-desktop/backend/brain/findings.pre_hist_cleanup_2026-10-26.json"))["findings"]}; lab = {col: nm for nm, col in er.SETUPS}
drop_labels = {lab[col_of[i]] for i in DROP if col_of.get(i) in lab}; log("dropped labels", drop_labels)
# the live registry was cleaned today, so the P2-4 signal set is rebuilt from the pre-cleanup backup (same rule as
# live.er_registry_cols: live long edges, tier core|watch, action signal, with a col)
BK = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/backend/brain/findings.pre_hist_cleanup_2026-10-26.json"))["findings"]
sig = {}
for e in BK:
    if (e.get("type") == "edge" and e.get("status") == "live" and e.get("direction") == "long" and e.get("tier") in ("core", "watch")
            and e.get("col") and e.get("action") == "signal"):
        nm = lab.get(e["col"])
        if nm and nm not in sig: sig[nm] = (0 if e.get("tier") == "core" else 1, -float((e.get("stats") or {}).get("median") or -99))
log("signal setups (pre-cleanup)", len(sig))
A = GV[GV.setup.isin(sig)].copy(); A["negev"] = -A.ev_n.fillna(0)
A["tier"] = A.setup.map(lambda s: sig[s][0]); A["negmed"] = A.setup.map(lambda s: sig[s][1])
lo, hi = "2004-01-02", "2021-09-30"; SAT = {}
for name, sub in (("ALL", A), ("ALL_CLEAN", A[~A.setup.isin(drop_labels)])):
    eqc, _ = simulate(cand(sub, ["tier", "negmed", "negev"]), lo, hi); SAT[name] = eqc.set_index("d")["eq"]; log(name, "simulated")
ea = pd.read_parquet(f"{CA}/equity_A_OOS_SEL.parquet").set_index("d")["eq"]; eb = pd.read_parquet(f"{CA}/equity_B_OOS_SEL.parquet").set_index("d")["eq"]
SAT["OOS_SEL"] = pd.concat([ea, eb / eb.iloc[0] * ea.iloc[-1]])     # B starts at 100k; chained from A's end value
SATH = {"A": {"OOS_SEL": ea}, "B": {"OOS_SEL": eb}}


def mix(sat, sp, w):
    """value path of w in SPY / 1-w in the satellite, rebalanced on the first trading day of each year."""
    idx = sat.index.intersection(sp.index); s = sat.loc[idx].to_numpy(float); p = sp.loc[idx].to_numpy(float); yr = idx.str[:4]
    v = np.empty(len(idx)); us = w / p[0]; ut = (1 - w) / s[0]
    for k in range(len(idx)):
        if k > 0 and yr[k] != yr[k - 1]:
            V = us * p[k] + ut * s[k]; us = w * V / p[k]; ut = (1 - w) * V / s[k]
        v[k] = us * p[k] + ut * s[k]
    return pd.Series(v, index=idx)


def stats(v):
    r = v.pct_change().dropna()
    return {"cagr": round(float(((v.iloc[-1] / v.iloc[0]) ** (252 / len(v)) - 1) * 100), 2),
            "max_dd": round(float((v / v.cummax() - 1).min() * 100), 2), "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 3)}


W = [1.0, 0.9, 0.8, 0.7, 0.0]; OUT = {"seal": SEAL, "full": {}, "halves": {}}
for name, sat in SAT.items():
    sp = spy[(spy.index >= lo) & (spy.index <= hi)]; idx = sat.index.intersection(sp.index)
    corr = float(sat.loc[idx].pct_change().corr(sp.loc[idx].pct_change()))
    OUT["full"][name] = {"corr_with_spy": round(corr, 3), **{f"{int(w*100)}/{int(round((1-w)*100))}": stats(mix(sat, sp, w)) for w in W}}
    log("full", name, OUT["full"][name])
for hv, (a, b) in HALVES.items():
    sp = spy[(spy.index >= a) & (spy.index <= b)]; sat = SATH[hv]["OOS_SEL"]
    OUT["halves"][hv] = {f"{int(w*100)}/{int(round((1-w)*100))}": stats(mix(sat, sp, w)) for w in W}; log(hv, OUT["halves"][hv])
T = {"T1_sharpe": all(OUT["halves"][h]["80/20"]["sharpe"] > OUT["halves"][h]["100/0"]["sharpe"] for h in HALVES),
     "T2_drawdown": all(OUT["halves"][h]["80/20"]["max_dd"] >= OUT["halves"][h]["100/0"]["max_dd"] - 2.0 for h in HALVES)}
OUT["tests"] = {k: "PASS" if v else "FAIL" for k, v in T.items()}; log("tests", OUT["tests"])
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1)
