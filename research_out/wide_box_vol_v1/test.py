"""WIDE_BOX_VOL_V1 — the sealed test. usage: backend/.venv/bin/python research_out/wide_box_vol_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2, block_bound                               # noqa: E402
from stats2 import fmb, dummies, power                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
assert hashlib.sha256(open(f"{H}/data/events.parquet", "rb").read()).hexdigest()[:16] == SPEC["data"]["events"].split("sha256[:16] ")[1].split(" ")[0]
BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
bk = Book21(first="2004-01-02", last="2026-11-06"); log("frame", bk.n)
E = pd.read_parquet(f"{H}/data/events.parquet")
r = E.row.to_numpy()
assert (bk.tk[r] == E.ticker.to_numpy()).all() and (bk.D[r] == E.d.to_numpy()).all(), "row alignment"
E["A"] = bk.A2[r]; E["ok"] = bk.ok[r] & np.isfinite(E.A.to_numpy())
E["band"] = bk.band[r]; E["aq"] = bk.aq(r); E["rsi"] = bk.rsi[r]
same60 = (r - 60 >= 0) & (bk.tk[np.maximum(r - 60, 0)] == bk.tk[r]); E["ret60"] = np.where(same60, bk.c[r] / bk.c[np.maximum(r - 60, 0)] - 1, np.nan)
E["W"] = "OUT"
for w in ("MINE", "VERIFY"):
    E.loc[bk.in_window(r, *WIN[w]), "W"] = w
E.loc[bk.in_window(r, *WIN["HOLDOUT_descriptive"]) & (E.W == "OUT"), "W"] = "HOLDOUT"
E = E[E.ok & (E.W != "OUT")].reset_index(drop=True); E["m"] = E.d.str[:7]; E["yr"] = E.d.str[:4].astype(int)
log("events in windows", len(E), E.groupby(["L", "kind", "W"]).size().to_dict())
# SPY regime
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) AS close FROM bars WHERE universe='index' AND ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf(); _a.close()
SP = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True); sc = SP.close.astype(float)
upm = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy(); vol = sc.pct_change().rolling(20).std().to_numpy()
vmed = np.nanmedian(vol[(SP.d >= "2004-01-01") & (SP.d <= "2021-12-31")]); reg = np.where(upm, 0, 2) + (vol > vmed).astype(int)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}
E["reg"] = pd.Series(reg, index=SP.d.to_numpy()).reindex(E.d.to_numpy()).fillna(-1).astype(int).to_numpy()


def adjust(G, arm, base):
    cm = G[base].groupby("m").A.mean(); x = G[arm].A - G[arm].m.map(cm); return x.dropna()


def win_stats(G, x):
    g = G.loc[x.index]; out = {}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        s = x[g.W == w]; out[w] = {"n": int(len(s)), "mean": round(float(s.mean()), 3) if len(s) else None, "median": round(float(s.median()), 3) if len(s) else None}
    return out


def raw(G, m):
    return {w: {"n": int((m & (G.W == w)).sum()), "mean": round(float(G.A[m & (G.W == w)].mean()), 3), "median": round(float(G.A[m & (G.W == w)].median()), 3)} for w in ("MINE", "VERIFY", "HOLDOUT")}


RES = {"seal": SEAL}
for hk, kind in (("H1", "LOWER"), ("H2", "BREAKOUT")):
    G = E[(E.L == 40) & (E.kind == kind)]; S = G.sig.to_numpy(bool)
    x = adjust(G, S, ~S); g = G.loc[x.index]; ws = win_stats(G, x)
    share = float(S[G.W.isin(["MINE", "VERIFY"])].mean())
    stop = (ws["MINE"]["mean"] is None) or ws["MINE"]["mean"] < 0.25 or share > 0.70
    mv = g.W.isin(["MINE", "VERIFY"])
    v = verdict_v2(x[mv].to_numpy(), g.d[mv].to_numpy(), g.ticker[mv].to_numpy(), ALPHA)
    final = "NULL (first-test STOP)" if stop else (v["verdict"] if v["verdict"] != "SUPPORTED" or (ws["MINE"]["mean"] > 0 and ws["VERIFY"]["mean"] > 0) else "NULL")
    R = {"kind": kind, "sig_share": round(share, 3), "first_test_MINE": ws["MINE"]["mean"], "STOP": bool(stop), "X": ws, "verdict_v2": v, "verdict": final,
         "raw": {"ALL": raw(G, np.ones(len(G), bool)), "SIG": raw(G, S), "NOSIG": raw(G, ~S)}}
    # years / regime / bands
    yy = x.groupby(g.yr).mean(); R["years"] = {int(k): {"X": round(float(val), 3), "n": int((g.yr == k).sum()), "bear": int(k) in BEAR} for k, val in yy.items()}
    R["regime"] = {RN[k]: {"X": round(float(x[g.reg == k].mean()), 3) if (g.reg == k).any() else None, "n": int((g.reg == k).sum())} for k in RN}
    R["bands"] = {b: win_stats(G, adjust(G, S & (G.band == i).to_numpy(), ~S & (G.band == i).to_numpy())) for i, b in enumerate(("<21", "21-89", ">=89"))}
    # components
    U = (G.udv >= 1.4).to_numpy(); P = G.poc_up.to_numpy(bool)
    R["components"] = {"udv_only": win_stats(G, adjust(G, U, ~U)), "poc_only": win_stats(G, adjust(G, P, ~P)), "both_vs_neither": win_stats(G, adjust(G, U & P, ~U & ~P))}
    A_ = G.sig_age.to_numpy(); Dr = (G.dry < 0.85).to_numpy()
    R["dynamics"] = {"age1-9": win_stats(G, adjust(G, S & (A_ < 10), ~S)), "age>=10": win_stats(G, adjust(G, S & (A_ >= 10), ~S)),
                     "SIG&dry": win_stats(G, adjust(G, S & Dr, ~S)), "SIG&notdry": win_stats(G, adjust(G, S & ~Dr, ~S)), "dry_alone": win_stats(G, adjust(G, Dr, ~Dr))}
    R["plateau"] = {}
    for L in (30, 50):
        G2 = E[(E.L == L) & (E.kind == kind)]; S2 = G2.sig.to_numpy(bool); R["plateau"][L] = win_stats(G2, adjust(G2, S2, ~S2))
    # FMB on monthly cross-sections
    mid = pd.factorize(G.m, sort=True)[0]; ctrl = np.hstack([dummies(pd.qcut(G.ret60, 5, labels=False).fillna(-1).astype(int).to_numpy()),
                                                              dummies(pd.qcut(G.rsi, 5, labels=False).fillna(-1).astype(int).to_numpy()),
                                                              dummies(G.band.to_numpy()), dummies(G.aq.to_numpy())])
    mm = sorted(G.m.unique()); Wm = {w: (mm.index(G.m[G.W == w].min()), mm.index(G.m[G.W == w].max())) for w in ("MINE", "VERIFY", "HOLDOUT") if (G.W == w).any()}
    f, _, _ = fmb(G.A.to_numpy(float), mid, S.astype(float), ctrl, (G.W != "OUT").to_numpy(), min_rows=30, lag=3, windows=Wm); R["fmb"] = f
    # power
    xm = x[g.W == "MINE"].groupby(g.d[g.W == "MINE"]).mean(); nv = int(g.d[g.W == "VERIFY"].nunique())
    R["power"] = power(xm.to_numpy(), nv, alpha=ALPHA, bar_mean=0.5, true_effects=(0.5, 1.0), halves=False, lag=20)
    RES[hk] = R
    log(hk, kind, "SIG share", round(share, 3), "X", {w: ws[w]["mean"] for w in ws}, "verdict_v2", {k: v[k] for k in ("mean", "block_bound", "day_bound", "years_sign", "unique_days", "tickers", "verdict")}, "→", final)
    log("  raw A2", {k: {w: R["raw"][k][w]["mean"] for w in ("MINE", "VERIFY", "HOLDOUT")} for k in ("ALL", "SIG", "NOSIG")})
    log("  medians", {k: {w: R["raw"][k][w]["median"] for w in ("MINE", "VERIFY", "HOLDOUT")} for k in ("SIG", "NOSIG")})
    log("  components", {k: {w: c[w]["mean"] for w in c} for k, c in R["components"].items()})
    log("  dynamics", {k: {w: c[w]["mean"] for w in c} for k, c in R["dynamics"].items()})
    log("  plateau", {k: {w: c[w]["mean"] for w in c} for k, c in R["plateau"].items()})
    log("  bands", {k: {w: c[w]["mean"] for w in c} for k, c in R["bands"].items()})
    log("  regime", R["regime"]); log("  years", {k: v_["X"] for k, v_ in R["years"].items()})
    log("  FMB", {k: f[k] for k in ("all", "MINE", "VERIFY", "HOLDOUT") if k in f}, "| MDE", R["power"]["MDE"])
json.dump(RES, open(f"{H}/RESULT.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done")
