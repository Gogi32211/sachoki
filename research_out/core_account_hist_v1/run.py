"""CORE_ACCOUNT_HIST_V1 — 10-slot book_equal account on the durable edges, half-split out of sample (spec.json).
usage: backend/.venv/bin/python research_out/core_account_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); P2 = f"{RO}/phase2_hist_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
import edge_replay as er
from brain import live
from hbook import HBook, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
HALVES = {"A": ("2004-01-02", "2012-12-31"), "B": ("2013-01-01", "2021-09-30")}; OTHER = {"A": "B", "B": "A"}

Bk = HBook(seed=20261113, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{P2}/gates_hist.parquet")
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
GF["ev_n"] = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])).reindex(
    pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); del EV
M = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); R15 = pd.read_parquet(f"{HDATA}/rev_15m.parquet"); revset = set(); cov = set()
for df, cols in ((M, ("rev_4h", "rev_1h")), (R15, ("rev_15m",))):
    ds = df.date.astype(str).str[:10].to_numpy(); tk = df.ticker.to_numpy(); cov |= set(tk)
    for col in cols:
        m = df[col].fillna(False).astype(bool).to_numpy(); revset |= set(zip(tk[m], ds[m]))
del M, R15
prevd = pd.Series(Bk.D).groupby(Bk.tk).shift(1).to_numpy(); GF["prev"] = prevd[GF.i.to_numpy()]
GF["echo"] = [((t, d) in revset) or ((t, p) in revset) for t, d, p in zip(GF.ticker, GF.d, GF.prev)]
GF["covered"] = GF.ticker.isin(cov)
veto = (GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
        | (GF.covered & ~GF.echo) | (GF.ev_n <= 1))
GF["half"] = np.where(GF.d <= HALVES["A"][1], "A", "B")
# per-setup half means use ALL fires (before vetoes) — the selection statistic of the spec is the setup's mean Book.adj
HM = GF.groupby(["half", "setup"]).adj.agg(["mean", "size"])
GV = GF[~veto].copy(); log("fires", len(GF), "after vetoes", len(GV))

lab = {col: nm for nm, col in er.SETUPS}; sig = {}
for e in live.er_registry_cols():
    nm = lab.get(e["col"])
    if nm and nm not in sig: sig[nm] = (0 if e.get("tier") == "core" else 1, -float((e.get("stats") or {}).get("median") or -99))

o, h, l, c, atrp = Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp; ends_of = Bk.ends_of


def exit_path(q0, b):
    e = c[q0] * (1 + S_); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, ends_of[b])
    for q in range(q0 + 1, end):
        if o[q] <= hd: return q, o[q] / e - 1 - S_
        if l[q] <= hd: return q, -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if o[q] <= ts: return q, o[q] / e - 1 - S_
        if l[q] <= ts: return q, ts / e - 1 - S_
    return end - 1, c[end - 1] / e - 1 - S_


CALALL = np.unique(Bk.D[(Bk.D >= "2004-01-02") & (Bk.D <= "2021-09-30")])


def simulate(CAND, lo, hi):
    cash = 100_000.0; openp = {}; pend = []; eq_curve = []; trades = []
    for t in CALALL[(CALALL >= lo) & (CALALL <= hi)]:
        keep = []
        for od in pend:
            tk, b, k = od
            if tk in openp or b + k >= ends_of[b]: continue
            q = b + k
            if Bk.D[q] != t: keep.append(od); continue
            if l[q] <= l[b] and c[q] > o[q]:
                if len(openp) < 10:
                    eq = cash + sum(p["sh"] * c[p["j"]] for p in openp.values()); val = min(eq / 10, cash); e = c[q] * (1 + S_)
                    if val > 0:
                        xq, r = exit_path(q, b); cash -= val
                        openp[tk] = {"sh": val / e, "xq": xq, "xd": Bk.D[xq], "r": r, "val": val, "j": q}
                continue
            if k < 5: keep.append((tk, b, k + 1))
        pend = keep
        for tk in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(tk); cash += p["val"] * (1 + p["r"]); trades.append(p["r"] * 100)
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xq"] and Bk.D[j + 1] <= t: j += 1
            p["j"] = j
        eq_curve.append((t, cash + sum(p["sh"] * c[p["j"]] for p in openp.values()), len(openp)))
        if t in CAND:
            held = set(openp) | {x[0] for x in pend}; room = 20 - len(pend)
            for tk, b in CAND[t]:
                if room <= 0: break
                if tk in held: continue
                pend.append((tk, int(b), 1)); held.add(tk); room -= 1
    return pd.DataFrame(eq_curve, columns=["d", "eq", "n_open"]), np.array(trades)


spy = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf().set_index("d").c


def cagr(s): return float(((s.iloc[-1] / s.iloc[0]) ** (252 / len(s)) - 1) * 100)


def summary(eqc, tr, lo, hi, full=True):
    s = eqc.set_index("d")["eq"]; out = {"cagr": round(cagr(s), 2)}
    if not full: return out
    r = s.pct_change().dropna(); sp = spy[(spy.index >= lo) & (spy.index <= hi)]
    yr = s.groupby(s.index.str[:4]).agg(lambda x: x.iloc[-1]); yr = (yr / yr.shift(1).fillna(s.iloc[0]) - 1) * 100
    sy = sp.groupby(sp.index.str[:4]).agg(lambda x: x.iloc[-1]); sy = (sy / sy.shift(1).fillna(sp.iloc[0]) - 1) * 100
    out.update({"max_dd": round(float((s / s.cummax() - 1).min() * 100), 2), "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2),
                "n_trades": int(len(tr)), "mean_trade": round(float(tr.mean()), 2) if len(tr) else None,
                "win": round(float((tr > 0).mean() * 100), 1) if len(tr) else None, "avg_open": round(float(eqc.n_open.mean()), 2),
                "years": {y: [round(float(yr[y]), 1), round(float(sy.get(y, np.nan)), 1)] for y in yr.index},
                "spy_cagr": round(cagr(sp), 2), "spy_max_dd": round(float((sp / sp.cummax() - 1).min() * 100), 2)})
    return out


def cand(sub, keys):
    sub = sub.sort_values(["d", *keys]).drop_duplicates(["ticker", "d"])
    return {d: g[["ticker", "i"]].to_numpy() for d, g in sub.groupby("d", sort=False)}


OUT = {"seal": SEAL}; rng_seeds = range(1, 51)
for hv, (lo, hi) in HALVES.items():
    G = GV[GV.half == hv].copy(); G["negev"] = -G.ev_n.fillna(0)
    oth = HM.loc[OTHER[hv]]; selset = set(oth.index[(oth["size"] >= 200) & (oth["mean"] >= 0.30)])
    G["oth"] = -G.setup.map(oth["mean"]).fillna(-99).astype(float)
    core = {s for s in G.setup.unique() if ("🏆RS" in s) or ("🕐DR" in s) or s == "🧊Coil-Floor"}
    A = G[G.setup.isin(sig)].copy(); A["tier"] = A.setup.map(lambda s: sig[s][0]); A["negmed"] = A.setup.map(lambda s: sig[s][1])
    res = {}
    for name, sub, keys in (("ALL", A, ["tier", "negmed", "negev"]), ("OOS_SEL", G[G.setup.isin(selset)], ["oth", "negev"]),
                            ("CORE_NAMED", G[G.setup.isin(core)], ["oth", "negev"])):
        eqc, tr = simulate(cand(sub, keys), lo, hi); res[name] = summary(eqc, tr, lo, hi)
        eqc.to_parquet(f"{H}/equity_{hv}_{name}.parquet", index=False)
        log(hv, name, {k: v for k, v in res[name].items() if k != "years"})
    S = G[G.setup.isin(selset)]; pl = []
    for sd in rng_seeds:
        S2 = S.assign(rk=np.random.default_rng(sd).random(len(S)))
        eqc, tr = simulate(cand(S2, ["rk"]), lo, hi); pl.append(summary(eqc, tr, lo, hi, full=False)["cagr"])
    pl = np.array(pl); res["OOS_SEL_placebo"] = {"p10": round(float(np.percentile(pl, 10)), 2), "median": round(float(np.median(pl)), 2),
                                                "p90": round(float(np.percentile(pl, 90)), 2)}
    res["selected_setups"] = sorted(selset); res["n_selected"] = len(selset); res["core_named"] = sorted(core)
    log(hv, "placebo", res["OOS_SEL_placebo"]); OUT[hv] = res

T = {"T1_oos_vs_all": all(OUT[h]["OOS_SEL"]["cagr"] >= OUT[h]["ALL"]["cagr"] + 3.0 for h in HALVES),
     "T2_oos_vs_spy": all(OUT[h]["OOS_SEL"]["cagr"] > OUT[h]["OOS_SEL"]["spy_cagr"] for h in HALVES),
     "T3_ordering": all(OUT[h]["OOS_SEL"]["cagr"] > OUT[h]["OOS_SEL_placebo"]["p90"] for h in HALVES)}
OUT["tests"] = {k: "PASS" if v else "FAIL" for k, v in T.items()}; log("tests", OUT["tests"])
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
