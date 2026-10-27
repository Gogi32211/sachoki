"""LL_DEPTH_V1 — does the fall from the previous HH sort a 3-3 LL's payoff? Protocol v2 (spec.json).
evaluate() is taken verbatim from ll_hl_wave2_v1/run.py (two-sample contrast, stationary block bootstrap over days).
usage: backend/.venv/bin/python research_out/ll_depth_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from scipy.stats import spearmanr
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 2; AF, AC = 0.05 / K, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K); NB, MB = 5000, 20
SRC = open(f"{RO}/ll_hl_wave2_v1/run.py").read(); exec(SRC[SRC.index("def block_W"):SRC.index("F = CA[CA[")])

X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, high h, low l, atr_14 atr, coalesce(swing_type_3,'') sw
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); D = X.d.to_numpy(); xh, xl, xatr = (X[k].to_numpy(float) for k in ("h", "l", "atr")); sw = X.sw.to_numpy()
idx = np.arange(n); last_hh = pd.Series(np.where(sw == "HH", idx, np.nan)).groupby(tk).ffill().to_numpy()
a = np.flatnonzero((sw == "LL") & np.isfinite(last_hh)); a = a[(a + 3 < n)]; a = a[tk[a + 3] == tk[a]]
j = last_hh[a].astype(np.int64)
E = pd.DataFrame({"a": a, "ev": a + 3, "tk": tk[a + 3], "d": D[a + 3], "dd_pct": (1 - xl[a] / xh[j]) * 100, "dd_atr": (xh[j] - xl[a]) / xatr[a], "bars": a - j})

Bk = Book2(seed=20261209, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
E["ii"] = pos.reindex(pd.MultiIndex.from_arrays([E.tk, E.d])).to_numpy(); E = E[E.ii.notna() & np.isfinite(E.dd_atr)].copy(); E["ii"] = E.ii.astype(np.int64)
E = E[Bk.ok[E.ii.to_numpy()]].copy(); ii = E.ii.to_numpy(); E["A"] = Bk.A2[ii]; E = E[np.isfinite(E.A)]; ii = E.ii.to_numpy()
E["win"] = np.where(Bk.in_window(ii, *W["MINE"]), "M", np.where(Bk.in_window(ii, *W["VERIFY"]), "V", ""))
E = E[E.win != ""].reset_index(drop=True); E["y"] = E.d.str[:4]; E["band"] = np.array(["$8-21", "$21-89", "$89+"])[Bk.band[E.ii.to_numpy()]]
log("LL events", E.win.value_counts().to_dict())

cuts = E.loc[E.win == "M", "dd_atr"].quantile([.2, .4, .6, .8]).to_numpy(); E["qd"] = np.searchsorted(cuts, E.dd_atr.to_numpy()) + 1
R = {"seal": SEAL, "dd_atr_cuts_MINE": cuts.round(3).tolist(), "tests": {}}
qv = E[E.win == "V"].groupby("qd").A.mean(); rho = float(spearmanr(qv.index, qv.values).statistic)
t1 = evaluate("T1 Q5 - Q1", E[E.qd == 5], E[E.qd == 1], 20261209); t1["spearman_verify_quintiles"] = round(rho, 3)
t1["quintile_means"] = {w: E[E.win == w].groupby("qd").A.mean().round(3).to_dict() for w in ("M", "V")}
if t1["verdict"] == "PASS" and rho < 0.8: t1["verdict"] = "FAIL (not monotone)"
R["tests"]["T1"] = t1

TH = [10, 15, 20, 25, 30]; mm = {x: float(E[(E.win == "M") & (E.dd_pct >= x)].A.mean()) for x in TH}
X_ = next((x for x in TH if all(mm[y] >= 0.5 for y in TH if y >= x)), None)
R["T2_mine_means"] = {str(k): round(v, 3) for k, v in mm.items()}; R["T2_threshold"] = X_
R["tests"]["T2"] = evaluate(f"T2 dd >= {X_} %", E[E.dd_pct >= X_], None, 20261219) if X_ is not None else {"verdict": "NULL (no MINE threshold reaches +0.5)"}
log("T2 MINE means by threshold", R["T2_mine_means"], "→", X_)

E["dpb"] = pd.cut(E.dd_pct, [0, 10, 20, 30, 50, 100], labels=["0-10%", "10-20%", "20-30%", "30-50%", "50%+"])
E["spd"] = np.select([E.bars <= 8, E.bars > 23], ["fast<=8", "slow>23"], "mid")
tab = lambda col: {w: E[E.win == w].pivot_table(index=col, columns="band", values="A", aggfunc="mean", observed=True).round(3).to_dict() for w in ("M", "V")}
cnt = lambda col: {w: E[E.win == w].groupby(col, observed=True).size().to_dict() for w in ("M", "V")}
R["descriptive"] = {"all_LL": {w: round(float(E[E.win == w].A.mean()), 3) for w in ("M", "V")}, "dd_pct_by_band": tab("dpb"), "dd_pct_n": cnt("dpb"),
                    "dd_atr_q_by_band": tab("qd"), "speed_by_band": tab("spd"), "dd_pct_all": {w: E[E.win == w].groupby("dpb", observed=True).A.mean().round(3).to_dict() for w in ("M", "V")},
                    "speed_all": {w: E[E.win == w].groupby("spd").A.mean().round(3).to_dict() for w in ("M", "V")}}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k_, v in R["descriptive"].items(): print(f"\n{k_}:", json.dumps(v, default=str))
print("\nquintile means", t1["quintile_means"], "spearman V", round(rho, 3))
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
