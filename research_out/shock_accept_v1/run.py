"""SHOCK_ACCEPT_V1 — positive daily shock accepted / failed the next day, Protocol v2 (spec.json).
evaluate() is taken verbatim from ll_hl_wave2_v1/run.py; the short claim D is evaluated on -A2.
usage: backend/.venv/bin/python research_out/shock_accept_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 4; AF, AC = 0.05 / K, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K); NB, MB = 5000, 20
SRC = open(f"{RO}/ll_hl_wave2_v1/run.py").read(); exec(SRC[SRC.index("def block_W"):SRC.index("F = CA[CA[")])

Bk = Book2(seed=20261211, first="2004-01-02", last="2020-12-31"); n = Bk.n; tk = Bk.tk
o, h, l, c = Bk.o, Bk.h, Bk.l, Bk.c; vol = Bk.B.volume.to_numpy(float); av = Bk.B.avg_vol_20d.to_numpy(float); atr = Bk.B.atr_14.to_numpy(float)
def sh(a, k):                                   # a[i+k] within the ticker, NaN outside
    out = np.full(n, np.nan)
    if k > 0: out[:n-k] = a[k:]; bad = np.r_[tk[k:] != tk[:-k], np.ones(k, bool)]
    else: k_ = -k; out[k_:] = a[:n-k_]; bad = np.r_[np.ones(k_, bool), tk[k_:] != tk[:-k_]]
    out[bad] = np.nan; return out
pc, patr, pav, nc = sh(c, -1), sh(atr, -1), sh(av, -1), sh(c, 1)
rng_ = h - l
with np.errstate(invalid="ignore", divide="ignore"):
    shock = ((c - pc) >= 1.5 * patr) & (rng_ > 0) & ((c - l) / rng_ >= 0.75) & (vol >= 2 * pav) & np.isfinite(nc)
mid = (h + l) / 2
hi20 = pd.Series(h).groupby(tk).transform(lambda s: s.shift(1).rolling(20).max()).to_numpy()
lo20 = pd.Series(l).groupby(tk).transform(lambda s: s.shift(1).rolling(20).min()).to_numpy()
ratio = (hi20 - lo20) / patr
t = np.flatnonzero(shock); ev = t + 1
E = pd.DataFrame({"t": t, "ev": ev, "acc": nc[t] >= mid[t], "fail": nc[t] <= l[t] + 0.25 * rng_[t], "ratio": ratio[t], "size": (c[t] - pc[t]) / patr[t]})
E = E[Bk.ok[E.ev.to_numpy()]].copy(); ii = E.ev.to_numpy(); E["A"] = Bk.A2[ii]; E = E[np.isfinite(E.A)]; ii = E.ev.to_numpy()
E["win"] = np.where(Bk.in_window(ii, *W["MINE"]), "M", np.where(Bk.in_window(ii, *W["VERIFY"]), "V", ""))
E = E[E.win != ""].reset_index(drop=True); ii = E.ev.to_numpy()
E["d"] = Bk.D[ii]; E["tk"] = tk[ii]; E["y"] = E.d.str[:4]; E["ret"] = Bk.R2[ii]; E["band"] = np.array(["$8-21", "$21-89", "$89+"])[Bk.band[ii]]
log("shock events", E.win.value_counts().to_dict(), "acc share", round(E.acc.mean() * 100, 1), "fail share", round(E.fail.mean() * 100, 1))

cut = float(E.loc[(E.win == "M") & E.acc, "ratio"].quantile(0.2)); E["comp"] = E.ratio <= cut
ACC, NOACC, FAIL = E[E.acc], E[~E.acc], E[E.fail]
R = {"seal": SEAL, "compression_cut_MINE": round(cut, 3), "tests": {}}
R["tests"]["A"] = evaluate("A accepted shock", ACC, None, 20261211)
R["tests"]["B"] = evaluate("B ACC - NOACC", ACC, NOACC, 20261221)
R["tests"]["C"] = evaluate("C ACC&COMP - ACC&~COMP", ACC[ACC.comp & ACC.ratio.notna()], ACC[~ACC.comp & ACC.ratio.notna()], 20261231)
d = evaluate("D failed shock (on -A2)", FAIL.assign(A=-FAIL.A), None, 20261241); d["note"] = "values are for -A2: verify +x means FAIL events under-perform by x"
R["tests"]["D"] = d
E["sb"] = pd.cut(E["size"], [1.5, 2, 3, 1e9], labels=["1.5-2", "2-3", ">=3"], right=False)
E["grp"] = np.select([E.fail, E.acc], ["FAIL", "ACC"], "NOACC_notfail")
agg = lambda by: {w: E[E.win == w].groupby(by, observed=True).agg(n=("A", "size"), A2=("A", "mean"), ret=("ret", "mean"), med=("ret", "median"), win=("ret", lambda s: (s > 0).mean() * 100)).round(3).pipe(lambda g: {(" / ".join(map(str, k)) if isinstance(k, tuple) else str(k)): v for k, v in g.to_dict("index").items()}) for w in ("M", "V")}
R["descriptive"] = {"groups": agg("grp"), "grp_x_size": agg(["grp", "sb"]), "grp_x_band": agg(["grp", "band"]),
                    "acc_comp": {w: {str(k): v for k, v in E[(E.win == w) & E.acc].groupby("comp").A.mean().round(3).to_dict().items()} for w in ("M", "V")}}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k_ in ("groups", "grp_x_size", "grp_x_band"):
    for w in ("M", "V"): print(f"\n{k_} {w}\n", pd.DataFrame(R["descriptive"][k_][w]).T.to_string())
print("\nacc_comp", R["descriptive"]["acc_comp"])
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
