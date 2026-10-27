"""Z2G_T5_V1 — the Z2G/Z2 → T5/T3 code transition at the close of p, Protocol v2 (spec.json).
evaluate() is taken verbatim from ll_hl_wave2_v1/run.py.
usage: backend/.venv/bin/python research_out/z2g_t5_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 3; AF, AC = 0.05 / K, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K); NB, MB = 5000, 20
SRC = open(f"{RO}/ll_hl_wave2_v1/run.py").read(); exec(SRC[SRC.index("def block_W"):SRC.index("F = CA[CA[")])

X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, coalesce(swing_type_3,'') sw, rsi_14 r
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); code = X.code.fillna("").to_numpy()
prev = np.r_[[""], code[:-1]]; prev[np.r_[True, tk[1:] != tk[:-1]]] = ""
pre = np.isin(prev, ["Z2G", "Z2"]); tr = np.isin(code, ["T5", "T3"]); valid = (prev != "") & (code != "")
G = np.select([pre & tr, ~pre & tr & valid, pre & ~tr & valid], ["EV", "NO_PRE", "NO_TRANS"], "")
E = pd.DataFrame({"tk": tk, "d": X.d.to_numpy(), "g": G, "pair": np.char.add(np.char.add(prev.astype(str), "→"), code.astype(str)), "LL": X.sw.to_numpy() == "LL", "rsi": X.r.to_numpy(float)})
E = E[E.g != ""]

Bk = Book2(seed=20261210, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
E["ii"] = pos.reindex(pd.MultiIndex.from_arrays([E.tk, E.d])).to_numpy(); E = E[E.ii.notna()].copy(); E["ii"] = E.ii.astype(np.int64)
E = E[Bk.ok[E.ii.to_numpy()]].copy(); ii = E.ii.to_numpy(); E["A"] = Bk.A2[ii]; E = E[np.isfinite(E.A)]; ii = E.ii.to_numpy()
E["win"] = np.where(Bk.in_window(ii, *W["MINE"]), "M", np.where(Bk.in_window(ii, *W["VERIFY"]), "V", ""))
E = E[E.win != ""].reset_index(drop=True); E["y"] = E.d.str[:4]; E["band"] = np.array(["$8-21", "$21-89", "$89+"])[Bk.band[E.ii.to_numpy()]]
log("events", E.groupby(["g", "win"]).size().to_dict())

R = {"seal": SEAL, "tests": {}}
R["tests"]["A"] = evaluate("A EV", E[E.g == "EV"], None, 20261210)
R["tests"]["B"] = evaluate("B EV - NO_PRE", E[E.g == "EV"], E[E.g == "NO_PRE"], 20261220)
R["tests"]["C"] = evaluate("C EV - NO_TRANS", E[E.g == "EV"], E[E.g == "NO_TRANS"], 20261230)
E["rb"] = pd.cut(E.rsi, [-1, 30, 40, 50, 101], labels=["<30", "30-40", "40-50", ">=50"], right=False)
agg = lambda df, by: {w: df[df.win == w].groupby(by, observed=True).agg(n=("A", "size"), A2=("A", "mean"), LL_pct=("LL", "mean")).assign(LL_pct=lambda x: x.LL_pct * 100).round(3).to_dict("index") for w in ("M", "V")}
R["descriptive"] = {"groups": agg(E, "g"), "pairs": agg(E[E.g == "EV"], "pair"), "bands": agg(E[E.g == "EV"], "band"), "rsi": agg(E[E.g == "EV"], "rb")}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k_, v in R["descriptive"].items():
    for w in ("M", "V"): print(f"\n{k_} {w}\n", pd.DataFrame(v[w]).T.to_string())
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
