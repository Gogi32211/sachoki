"""TURN_W_V1 — 🔄W / 🔄+W: the TURN% / 🔄+ design on weekly bars (k=2). See spec.json."""
import os, sys, json, hashlib, time, warnings; warnings.filterwarnings("ignore")
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb
from scipy import sparse
from sklearn.linear_model import LogisticRegression
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
import turn_pct as TP
from tc_events import weekly_bars
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
K = 200; MINE = ("2021-10-01", "2023-12-31"); VERIFY = ("2024-01-01", "2026-09-30"); FULL = (MINE[0], VERIFY[1])
rng = np.random.default_rng(20261024)

# ── weekly rows ────────────────────────────────────────────────────────────────────────────────────────────
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v FROM bars
    WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
log("daily rows", len(B))
rows = []
for tk, g in B.groupby("ticker", sort=False):
    if len(g) < 150: continue
    d = g.d.to_numpy(); c = g.c.to_numpy(float); v = g.v.to_numpy(float)
    w = weekly_bars(d, g.o.to_numpy(float), g.h.to_numpy(float), g.l.to_numpy(float), c, v)
    if len(w) < 30: continue
    iso = pd.to_datetime(pd.Series(d)).dt.isocalendar(); key = (iso.year * 100 + iso.week).to_numpy()
    dv = pd.Series(c * v).groupby(key).mean()
    X = TP.weekly_inputs(w)
    wi = pd.to_datetime(X.d).dt.isocalendar(); X["dv"] = dv.reindex((wi.year * 100 + wi.week).to_numpy()).to_numpy()
    h, l = X.h.to_numpy(), X.l.to_numpy(); n = len(X); y = np.full(n, np.nan)
    for i in range(3, n - 3):
        y[i] = float((h[i] > h[i-3:i].max() and h[i] > h[i+1:i+4].max()) or (l[i] < l[i-3:i].min() and l[i] < l[i+1:i+4].min()))
    hs, ls = pd.Series(h), pd.Series(l)
    hi20 = hs.rolling(20, min_periods=20).max(); lo20 = ls.rolling(20, min_periods=20).min()
    X["pos"] = ((X.c - lo20) / (hi20 - lo20)).to_numpy()
    X["nl"] = (ls <= ls.rolling(10, min_periods=10).min()).astype(int).to_numpy()
    X["nh"] = (hs >= hs.rolling(10, min_periods=10).max()).astype(int).to_numpy()
    X["y"] = y; X["ticker"] = tk; X["state"] = TP.w_state_codes(X.vrel, X.v, X.vprev)
    F = TP.w_features(X); F.index = X.index
    rows.append(pd.concat([X, F], axis=1))
D = pd.concat(rows, ignore_index=True); del B, rows
D = D[(D.c >= 5) & (D.dv >= 5e6) & D.y.notna() & np.isfinite(D.pos) & (D.d >= FULL[0]) & (D.d <= FULL[1])].reset_index(drop=True)
D["yr"] = D.d.str[:4]
log("weekly rows", len(D), "· tickers", D.ticker.nunique(), "· base", round(D.y.mean(), 4))


# ── models ─────────────────────────────────────────────────────────────────────────────────────────────────
def st_codes(Z, edges):
    return np.digitize(Z.pos.to_numpy(), edges) * 4 + Z.nl.to_numpy() * 2 + Z.nh.to_numpy()


def shrink_table(keys, y, prior):
    g = pd.DataFrame({"k": keys, "y": y, "p": prior}).groupby("k").agg(s=("y", "sum"), n=("y", "size"), p=("p", "first"))
    return ((g.s + K * g.p) / (g.n + K)).to_dict()


def design(st, p0, F):
    side, pq = st % 4, st // 4
    q = np.clip(p0, 1e-4, 1 - 1e-4)
    cols = {"lp0": np.log(q / (1 - q))}
    for s in range(4): cols[f"side|{s}"] = (side == s).astype(float)
    for s in range(5): cols[f"pq|{s}"] = (pq == s).astype(float)
    base = pd.DataFrame(cols)
    keys = TP.plus_keys(F, side)
    return base, keys


def onehot(keys_dict, n, vocab=None):
    names, mats = [], []
    if vocab is None:
        vocab = {f: sorted(set(k)) for f, k in keys_dict.items()}
    for f, k in keys_dict.items():
        idx = {v: j for j, v in enumerate(vocab[f])}
        jj = np.array([idx.get(x, -1) for x in k]); ok = jj >= 0
        mats.append(sparse.csr_matrix((np.ones(ok.sum()), (np.flatnonzero(ok), jj[ok])), shape=(n, len(vocab[f]))))
        names += [(f, v) for v in vocab[f]]
    return sparse.hstack(mats).tocsr(), names, vocab


def fit_all(M):
    edges = list(map(float, np.quantile(M.pos, [0.2, 0.4, 0.6, 0.8])))
    base = float(M.y.mean()); st = st_codes(M, edges)
    loc = shrink_table(st, M.y.to_numpy(), np.full(len(M), base))
    p_loc = np.array([loc[s] for s in st])
    cells = shrink_table(np.char.add(np.char.add(st.astype(str), "#"), M.state.to_numpy().astype(str)), M.y.to_numpy(), p_loc)
    p_w1 = np.array([cells[f"{s}#{z}"] for s, z in zip(st, M.state)])
    Fm = M[TP.PLUS_FEATS]
    b0, keys = design(st, p_w1, Fm)
    ctrl = LogisticRegression(C=1.0, max_iter=2000).fit(b0.to_numpy(), M.y.to_numpy())
    Xo, names, vocab = onehot(keys, len(M))
    Xf = sparse.hstack([sparse.csr_matrix(b0.to_numpy()), Xo]).tocsr()
    w2 = LogisticRegression(C=1.0, max_iter=3000).fit(Xf, M.y.to_numpy())
    co = w2.coef_[0]; bn = list(b0.columns)
    plus = {"intercept": float(w2.intercept_[0]), "lp0": float(co[0]),
            "side": {k.split("|")[1]: float(c) for k, c in zip(bn, co[:len(bn)]) if k.startswith("side")},
            "pq": {k.split("|")[1]: float(c) for k, c in zip(bn, co[:len(bn)]) if k.startswith("pq")},
            "cells": {}}
    for (f, v), c in zip(names, co[len(bn):]):
        plus["cells"].setdefault(f, {})[v] = float(c)
    return dict(name="TURN_W_V1", pos20_edges=edges, base=base, loc={str(int(k)): round(float(v), 5) for k, v in loc.items()},
                cells={k: round(float(v), 5) for k, v in cells.items()}, plus=plus), ctrl


def predict(model, ctrl, Z):
    st = st_codes(Z, model["pos20_edges"])
    p_loc = np.array([model["loc"].get(str(int(s)), model["base"]) for s in st])
    p_w1 = TP.w_turn_p(st, Z.state.to_numpy(), model)
    p_w1 = np.where(np.isfinite(p_w1), p_w1, p_loc)
    b0, _ = design(st, p_w1, Z[TP.PLUS_FEATS])
    p_ctrl = ctrl.predict_proba(b0.to_numpy())[:, 1]
    q = np.clip(p_w1, 1e-4, 1 - 1e-4)        # unrounded 🔄+W for scoring
    side, pq = st % 4, st // 4; P = model["plus"]
    z = P["intercept"] + P["lp0"] * np.log(q / (1 - q)) + np.array([P["side"].get(str(s), 0) for s in side]) + np.array([P["pq"].get(str(s), 0) for s in pq])
    for f, keys in TP.plus_keys(Z[TP.PLUS_FEATS].reset_index(drop=True), side).items():
        cf = P["cells"].get(f, {}); z = z + np.array([cf.get(k, 0.0) for k in keys])
    p_w2 = 1 / (1 + np.exp(-z))
    return p_loc, p_w1, p_ctrl, p_w2


def dbrier(y, pa, pb, wk, lvl=97.5, nb=2000):
    """Brier(pa) − Brier(pb) (positive = pb better), week-clustered bootstrap CI."""
    diff = (pa - y) ** 2 - (pb - y) ** 2
    u, ix = np.unique(wk, return_inverse=True); s = np.bincount(ix, diff); n = np.bincount(ix)
    I = rng.integers(0, len(u), (nb, len(u))); a_ = (100 - lvl) / 2
    return float(diff.mean()), *[float(x) for x in np.percentile(s[I].sum(1) / n[I].sum(1), [a_, 100 - a_])]


def calib(y, p):
    q = pd.qcut(p, 10, labels=False, duplicates="drop")
    g = pd.DataFrame({"q": q, "y": y, "p": p}).groupby("q").agg(y=("y", "mean"), p=("p", "mean"))
    return float((g.y - g.p).abs().max() * 100), float(g.y.iloc[-1])


Mn = D[D.d <= MINE[1]].reset_index(drop=True); V = D[D.d >= VERIFY[0]].reset_index(drop=True)
log("MINE", len(Mn), "· VERIFY", len(V))
model, ctrl = fit_all(Mn)
p_loc, p_w1, p_ctrl, p_w2 = predict(model, ctrl, V)
y = V.y.to_numpy(); wk = V.d.to_numpy()
res = {"seal": SEAL, "rows": {"MINE": len(Mn), "VERIFY": len(V)}, "base_verify": float(y.mean())}
res["descr"] = {"loc_vs_const": dbrier(y, np.full(len(y), model["base"]), p_loc, wk, 95)}
for name, pa, pb in (("W1", p_loc, p_w1), ("W2", p_ctrl, p_w2)):
    r = {"dBrier_ci": dbrier(y, pa, pb, wk)}
    r["years"] = {yy: float(np.mean(((pa - y) ** 2 - (pb - y) ** 2)[V.yr.to_numpy() == yy])) for yy in ("2024", "2025", "2026")}
    r["cal_err_pp"], r["top_decile_obs"] = calib(y, pb)
    r["bands"] = {lab: float(np.mean(((pa - y) ** 2 - (pb - y) ** 2)[(V.c >= lo) & (V.c < hi)])) for lab, lo, hi in (("$5-21", 5, 21), ("$21-89", 21, 89), ("$89+", 89, 1e9))}
    r["PASS"] = bool(r["dBrier_ci"][1] > 0 and all(v > 0 for v in r["years"].values()) and r["cal_err_pp"] <= 2.0)
    res[name] = r
res["descr"]["loc_cal_err_pp"], res["descr"]["loc_top_decile"] = calib(y, p_loc)
log(json.dumps(res, indent=1))

# ── ship: refit on FULL with the same design ─────────────────────────────────────────────────────────────
if res["W1"]["PASS"] or res["W2"]["PASS"]:
    shipped, _ = fit_all(D)
    if not res["W1"]["PASS"]:
        shipped["cells"] = {}                      # 🔄W = LOC only
    shipped.update(fitted=f"{FULL[0]}..{FULL[1]}", rows=len(D), spec_sha16=SEAL,
                   verify_2024_26={k: res[k] for k in ("W1", "W2")}, plus_shipped=res["W2"]["PASS"],
                   note="P(3-3 Williams pivot WEEK, high or low) at the week's close; 🔄W = location × weekly volume state, 🔄+W = + weekly anatomy / RSI14w / CCI20w. Turn chance only, never a direction.")
    json.dump(shipped, open(f"{R}/backend/data/turn_w_model.json", "w"))
    log("shipped backend/data/turn_w_model.json")
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1)
