"""SLOTS_V1 — the sealed run (SPEC.md, 0e25170). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, trail_v2, S_                                            # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-09-30")}
NS = (5, 10, 20, 40, 80); SEEDS = 20; FEE = 1.0; START = 10000.0
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); D = b.D; o, h, l, c = b.o, b.h, b.l, b.c
# ---- pool (identical to RANK_POOL_V1)
lab = {col: nm for nm, col in er.SETUPS}; reg = {}
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if col in lab and med is not None and lab[col] not in reg:
        reg[lab[col]] = (float(med), e.get("tier") == "core")
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
FI = FI[FI.setup.isin(reg)].copy()
FI["med"] = FI.setup.map(lambda s: reg[s][0]); FI["core"] = FI.setup.map(lambda s: reg[s][1])
FI = FI.sort_values(["ticker", "d", "med", "core"], ascending=[True, True, False, False]).drop_duplicates(["ticker", "d"]).reset_index(drop=True)
FI["i"] = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.to_numpy()); FI = FI[FI.i >= 0].copy(); i = FI.i.to_numpy()
FI = FI[b.ok[i]].copy(); i = FI.i.to_numpy().astype(np.int64)
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
EV = EV.drop_duplicates(["ticker", "d"])
FI["ev"] = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])).reindex(
    pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(); del EV
FI["key"] = FI.core.astype(float) * 1000 + FI.med * 10 + FI.ev.fillna(0) / 10
r, xb = trail_v2(o, h, l, c, b.atrp, i, b.ends_of, S_)
FI["r"] = r; FI["xb"] = xb; FI["e"] = i + 1
FI = FI[np.isfinite(FI.r) & (FI.xb > 0)].copy()
FI["edate"] = D[FI.e.to_numpy()]; FI["tk"] = b.tk[FI.i.to_numpy()]
log("pool rows", len(FI))

con = duckdb.connect(); con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
BM = {t: con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='{t}'
                         QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf().set_index("d").close for t in ("SPY", "IWM")}
con.close()


def metrics(eq: pd.Series) -> dict:
    rr = eq.pct_change().dropna()
    yrs = (pd.to_datetime(eq.index[-1]) - pd.to_datetime(eq.index[0])).days / 365.25
    dd = float((eq / eq.cummax() - 1).min())
    ye = eq.groupby(eq.index.str[:4]).last(); yb = eq.groupby(eq.index.str[:4]).first()
    prev = ye.shift(1).fillna(yb.iloc[0])
    return {"CAGR": round(float((eq.iloc[-1] / eq.iloc[0]) ** (1 / yrs) - 1) * 100, 2), "Sharpe": round(float(rr.mean() / rr.std() * np.sqrt(252)), 3),
            "maxDD": round(dd * 100, 1), "end": round(float(eq.iloc[-1]), 0), "years": ((ye / prev - 1) * 100).round(2).to_dict()}


def sim(w, N, seed=None):
    lo, hi = W[w]
    cal = np.unique(D[(D >= lo) & (D <= hi)])
    P = FI[(FI.edate >= lo) & (FI.edate <= hi)]
    if seed is None:
        P = P.sort_values(["edate", "key"], ascending=[True, False])
    else:
        P = P.assign(k=np.random.default_rng(seed).random(len(P))).sort_values(["edate", "k"])
    by = {d: g for d, g in P.groupby("edate", sort=False)}
    cash, pos, eq, prev_eq, inv_share = START, [], [], START, []
    for d in cal:
        keep = []
        for p in pos:                                   # exits at the Book exit bar
            if D[p["xb"]] <= d:
                cash += p["inv"] * (1 + p["r"]) - FEE
            else:
                keep.append(p)
        pos = keep
        free = N - len(pos)
        if free > 0 and d in by:
            held = {p["tk"] for p in pos}
            for row in by[d].itertuples():
                if free <= 0: break
                if row.tk in held: continue
                inv = min(prev_eq / N, cash) - FEE
                if inv < 20: break
                cash -= inv + FEE
                ent = o[row.e] * (1 + S_)
                pos.append({"tk": row.tk, "e": int(row.e), "xb": int(row.xb), "r": float(row.r), "inv": inv, "ent": ent, "ptr": int(row.e)})
                held.add(row.tk); free -= 1
        val = 0.0
        for p in pos:                                   # mark at today's close
            while p["ptr"] < p["xb"] and D[p["ptr"] + 1] <= d:
                p["ptr"] += 1
            val += p["inv"] * c[p["ptr"]] / p["ent"]
        prev_eq = cash + val; eq.append(prev_eq); inv_share.append(val / prev_eq if prev_eq > 0 else 0)
    s = pd.Series(eq, index=cal)
    m = metrics(s); m["invested_pct"] = round(float(np.mean(inv_share)) * 100, 1)
    return m


res = {"spec": "SPEC.md (0e25170)", "pool_rows": int(len(FI)), "live": {}, "random": {}, "bench": {}}
for w in W:
    lo, hi = W[w]
    for t, s in BM.items():
        s = s[(s.index >= lo) & (s.index <= hi)]; res["bench"].setdefault(w, {})[t] = metrics(s / s.iloc[0] * START)
    for N in NS:
        res["live"].setdefault(w, {})[N] = sim(w, N)
        log(w, "N", N, "live", {k: v for k, v in res["live"][w][N].items() if k != "years"})
        sh = [sim(w, N, seed=1000 + k)["Sharpe"] for k in range(SEEDS)]
        res["random"].setdefault(w, {})[N] = {"median_Sharpe": round(float(np.median(sh)), 3), "p05": round(float(np.percentile(sh, 5)), 3),
                                               "p95": round(float(np.percentile(sh, 95)), 3)}
        log(w, "N", N, "random", res["random"][w][N])
L = res["live"]; Rm = res["random"]
d40 = L["MINE"][40]["Sharpe"] - L["MINE"][10]["Sharpe"]
res["T0"] = {"dSharpe_40_10_MINE": round(d40, 3), "STOP": bool(d40 < 0.15)}
star = max((20, 40, 80), key=lambda N: L["MINE"][N]["Sharpe"])
ds = {w: round(L[w][star]["Sharpe"] - L[w][10]["Sharpe"], 3) for w in W}
dsr = {w: round(Rm[w][star]["median_Sharpe"] - Rm[w][10]["median_Sharpe"], 3) for w in W}
yrs = {**L["MINE"][star]["years"], **L["VERIFY"][star]["years"]}; y10 = {**L["MINE"][10]["years"], **L["VERIFY"][10]["years"]}
better = sum(1 for y in yrs if y in y10 and yrs[y] > y10[y])
ddok = all(L[w][star]["maxDD"] >= L[w][10]["maxDD"] - 5 for w in W)
sup = (not res["T0"]["STOP"]) and all(v >= 0.2 for v in ds.values()) and better >= 12 and ddok and all(v >= 0.2 for v in dsr.values())
res["main"] = {"N_star": star, "dSharpe_vs_10": ds, "dSharpe_random_median": dsr, "years_better": f"{better}/{len(yrs)}", "dd_ok": ddok,
               "verdict": "NOT JUDGED (T0 STOP)" if res["T0"]["STOP"] else ("SUPPORTED" if sup else ("WEAK" if all(v >= 0.1 for v in ds.values()) else "NULL"))}
log("T0", res["T0"], "main", res["main"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
