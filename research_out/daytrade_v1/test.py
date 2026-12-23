"""DAYTRADE_V1 — sealed test. usage: test.py <seal16>"""
import os, sys, json, hashlib, time, subprocess, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H); import sim
SP = json.loads(open(f"{H}/spec.json", "rb").read()); SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert sys.argv[1] == SEAL, "seal mismatch"
assert not subprocess.run(["git", "-C", H, "status", "--porcelain", "--", "spec.json", "sim.py", "test.py", "extract.py"], capture_output=True, text=True).stdout.strip(), "sealed files changed"
t0 = time.time(); rng = np.random.default_rng(SP["seed"]); AL = SP["tests"]["alpha"]; W = SP["windows"]; R = {"name": SP["name"], "seal": SEAL}
win = lambda d: np.where((d >= W["MINE"][0]) & (d <= W["MINE"][1]), "MINE", np.where((d >= W["VERIFY"][0]) & (d <= W["VERIFY"][1]), "VERIFY", ""))

def bound(x, nb=10000, mb=5):
    """stationary block bootstrap of a day series, one-sided lower bound"""
    x = np.asarray(x, float); n = len(x); r = np.random.default_rng(SP["seed"]); idx = np.empty((nb, n), np.int32); idx[:, 0] = r.integers(n, size=nb)
    new = r.random((nb, n)) < 1 / mb; st = r.integers(n, size=(nb, n))
    for j in range(1, n): idx[:, j] = np.where(new[:, j], st[:, j], (idx[:, j - 1] + 1) % n)
    return float(np.percentile(x[idx].mean(1), 100 * AL))

def judge(day, ctl):
    """day, ctl: Series by date in % -> verdict block"""
    out = {}; w = pd.Series(win(day.index.values.astype(str)), index=day.index); diff = (day - ctl.reindex(day.index)).dropna()
    for k in ("MINE", "VERIFY"):
        x = day[w == k]; df = diff[w.reindex(diff.index) == k]
        out[k] = {"days": len(x), "net": x.mean(), "bound": bound(x), "median_day": x.median(), "pos_days": (x > 0).mean() * 100, "ctl": ctl.reindex(x.index).mean(), "diff": df.mean(), "diff_bound": bound(df),
                  "ex_best10": x.sort_values().iloc[:-10].mean()}
    m, v = out["MINE"], out["VERIFY"]; out["first_test"] = "PASS" if m["net"] > 0 else "STOP"
    if m["net"] <= 0: vd = "STOP"
    elif v["net"] > 0 and v["bound"] > 0 and v["diff"] > 0 and v["diff_bound"] > 0 and v["ex_best10"] > 0 and v["days"] >= 200: vd = "SUPPORTED"
    elif v["net"] > 0 and v["diff"] > 0: vd = "WEAK"
    else: vd = "NULL"
    out["verdict"] = vd; out["years"] = {y: round(float(g.mean()), 4) for y, g in day.groupby(day.index.str[:4])}
    return out

C = pd.read_parquet(f"{H}/data/cand.parquet"); B = pd.read_parquet(f"{H}/data/bars.parquet"); G = {k: g for k, g in B.groupby(["key", "d"], sort=False)}
T = {"H1": [], "H2": []}; EL = {"H1": [], "H2": []}
for r in C.itertuples():
    g = G.get((r.key, r.d))
    if g is None or len(g) < 60: continue
    mi, o, h, l, c, v, vw = (g[x].to_numpy(float) for x in ("mi", "o", "h", "l", "c", "v", "vw")); mi = mi.astype(int); b = (mi, o, l, c)
    def add(H_, i, stop):
        net, gr, s = sim.run_long(*b, i, stop); n2, _, _ = sim.run_long(*b, i, stop, 2 * sim.CS, 2 * sim.CX); rk = (o[i] - stop) / o[i]
        T[H_].append((r.d, r.sym, int(mi[i]), (o[i] - stop) / r.atr, net * 100, gr * 100, n2 * 100, s, net / rk, r.px))
    if r.c5 > r.o5:
        EL["H1"].append((r, b)); i = sim.orb_signal(mi, h, r.h5)
        if i is not None: add("H1", i, o[i] - .10 * r.atr)
    F = sim.five(mi, h, l, c, v, vw)
    if sim.first_hour_ok(F):
        EL["H2"].append((r, b)); s = sim.vwap_signal(F, len(mi))
        if s is not None and o[s[0]] > s[1] - .10 * r.atr: add("H2", s[0], s[1] - .10 * r.atr)
print(f"[{time.time()-t0:.0f}s] trades", {k: len(v) for k, v in T.items()}, "eligible", {k: len(v) for k, v in EL.items()}, flush=True)
acct = {}
for H_ in ("H1", "H2"):
    t = pd.DataFrame(T[H_], columns=["d", "sym", "mi", "sd", "net", "gross", "net2", "stopped", "R", "px"]); t.to_parquet(f"{H}/data/trades_{H_}.parquet")
    pool = {y: g[["mi", "sd"]].to_numpy() for y, g in t.groupby(t.d.str[:4])}; rows = []
    for r, b in EL[H_]:
        p = pool.get(r.d[:4])
        if p is None: continue
        for m, sd in p[rng.integers(len(p), size=20)]:
            i = np.searchsorted(b[0], m)
            if i < len(b[0]): rows.append((r.d, sim.run_long(*b, i, b[1][i] - sd * r.atr)[0] * 100))
    ctl = pd.DataFrame(rows, columns=["d", "x"]).groupby("d").x.mean(); day = t.groupby("d").net.mean(); J = judge(day, ctl)
    for k in ("MINE", "VERIFY"):
        x = t[win(t.d.values.astype(str)) == k]
        J[k].update(trades=len(x), syms=x.sym.nunique(), trade_mean=x.net.mean(), trade_median=x.net.median(), win=(x.net > 0).mean() * 100, stopped=x.stopped.mean() * 100, R=x.R.mean(),
                    gross_day=x.groupby("d").gross.mean().mean(), net2_day=x.groupby("d").net2.mean().mean(), stop_dist_pct=float((x.sd).median()),
                    bands={n: round(float(x.net[m].mean()), 3) for n, m in (("<21", x.px < 21), ("21-89", (x.px >= 21) & (x.px < 89)), (">=89", x.px >= 89))}, best5=x.nlargest(5, "net")[["d", "sym", "net"]].values.tolist())
    R[H_] = J; acct[H_] = t.groupby("d").net.sum() / 100 / 20

X = pd.read_parquet(f"{H}/data/etf.parquet"); HALF = {"2022-11-25", "2023-07-03", "2023-11-24", "2024-07-03", "2024-11-29", "2024-12-24", "2025-07-03", "2025-11-28", "2025-12-24", "2026-11-27", "2026-12-24"}
NET, NET2, GR, CT, LS = {}, {}, {}, {}, []; spy = None
for key, g in X.groupby("key"):
    g = g.assign(pv=g.vw * g.v); days = np.array(sorted(g.d.unique())); half = np.isin(days, list(HALF)); pv = lambda c: g.pivot(index="d", columns="mi", values=c).reindex(columns=range(570, 960))
    O, Cc = pv("o"), pv("c"); Cf = Cc.ffill(axis=1); Of = O.fillna(Cf.shift(1, axis=1)).bfill(axis=1); VW = (pv("pv").fillna(0).cumsum(axis=1) / pv("v").fillna(0).cumsum(axis=1)); Cf = Cf.bfill(axis=1)
    for hd in days[half]:
        Cf.loc[hd] = Cf.loc[hd].where(Cf.columns < 780).ffill()
    O_, C_, V_ = Of.to_numpy(), Cf.to_numpy(), VW.to_numpy(); P = sim.band_paths(O_, C_, V_, half); w = win(days.astype(str)); s = key[2:]
    if s == "SPY": spy = pd.Series(C_[:, -1], index=days)
    NET[s] = pd.Series([sim.path_ret(P[t], O_, C_, t) * 100 if P[t] else np.nan for t in range(len(days))], index=days); NET2[s] = pd.Series([sim.path_ret(P[t], O_, C_, t, 2 * sim.CE) * 100 if P[t] else np.nan for t in range(len(days))], index=days)
    GR[s] = pd.Series([sim.path_ret(P[t], O_, C_, t, 0) * 100 if P[t] else np.nan for t in range(len(days))], index=days); z = {}
    for k in ("MINE", "VERIFY"):
        pool = np.flatnonzero((w == k) & ~half)
        for t in np.flatnonzero(w == k):
            if P[t]: z[days[t]] = np.mean([sim.path_ret(P[t], O_, C_, u) for u in rng.choice(pool, 200)]) * 100
    CT[s] = pd.Series(z)
    for t in range(len(days)):
        for d, a, b in P[t]: LS.append((s, days[t], d, a, b, sim.path_ret([(d, a, b)], O_, C_, t) * 100))
mk = lambda Z: pd.DataFrame(Z).mean(axis=1).dropna(); day = mk(NET); J = judge(day, mk(CT)); L = pd.DataFrame(LS, columns=["s", "d", "dir", "a", "b", "net"]); L.to_parquet(f"{H}/data/trades_H3.parquet")
for k in ("MINE", "VERIFY"):
    x = L[win(L.d.values.astype(str)) == k]; f = lambda Z: float(mk(Z)[win(mk(Z).index.values.astype(str)) == k].mean())
    J[k].update(trades=len(x), win=(x.net > 0).mean() * 100, trade_mean=x.net.mean(), trade_median=x.net.median(), gross_day=f(GR), net2_day=f(NET2), long=x[x.dir > 0].net.mean(), short=x[x.dir < 0].net.mean(), n_long=int((x.dir > 0).sum()),
                per_etf={s: float(NET[s][w_ := (win(NET[s].index.values.astype(str)) == k)].mean()) for s in NET})
R["H3"] = J; acct["H3"] = pd.DataFrame(NET).fillna(0).mean(axis=1) / 100
A = {}
allr = pd.DataFrame(acct).reindex(spy.index).fillna(0); allr["SPY (price)"] = spy.pct_change().fillna(0)
for k, (a, b) in {**W, "ALL": ["2022-01-24", "2026-12-22"]}.items():
    for n in allr:
        r = allr[n][(allr.index >= max(a, "2022-01-24")) & (allr.index <= b)]; e = (1 + r).cumprod()
        A.setdefault(k, {})[n] = {"cagr": round((e.iloc[-1] ** (252 / len(r)) - 1) * 100, 2), "sharpe0": round(float(r.mean() / r.std() * 252 ** .5), 2), "maxdd": round(float((e / e.cummax() - 1).min() * 100), 1), "end_10k": round(float(10000 * e.iloc[-1]))}
R["account"] = A; R["corr_SPY"] = {n: round(float(allr[n].corr(allr["SPY (price)"])), 2) for n in acct}; R["final"] = {h: {"verdict": R[h]["verdict"]} for h in ("H1", "H2", "H3")}
rd = lambda o: {k: rd(v) for k, v in o.items()} if isinstance(o, dict) else [rd(v) for v in o] if isinstance(o, list) else round(float(o), 4) if isinstance(o, (float, np.floating)) else int(o) if isinstance(o, np.integer) else o
json.dump(rd(R), open(f"{H}/RESULT.json", "w"), indent=1); print(json.dumps(rd(R), indent=1)); print(f"[{time.time()-t0:.0f}s]")
