"""SECTOR_CYCLE_SPY_V5 — sealed. usage: run.py <seal16>  (RA_DRY=1 → stock/index returns replaced by noise for a rehearsal)
Identical rules to SECTOR_CYCLE_V3 (accumulation → breakout, ≤ 3 sectors × 5 biggest names, exit EMA50 / box low) with ONE change:
money that is not in a sector earns SPY total return (SPY close + Massive dividends) instead of 0 %; every move cash↔SPY costs 5 bp.
Timing simplification: idle money is marked close→close on SPY TR; sector buys/sells at the open use the idle value of the previous close.
Benchmark: SPY total return. H1 = A_big5, H2 = B_big5 (k = 2, α 0.025).
First test, each H: MINE CAGR − SPY TR CAGR < +1.0 %/yr → STOP.
SUPPORTED = MINE and VERIFY excess CAGR > 0 & block bootstrap (monthly excess, 6-month blocks, 5000) lower bound over MINE+VERIFY > 0.
WEAK = both > 0, bound ≤ 0. Else NULL. HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
import hashlib
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); RO = os.path.dirname(H)
for f_, h_ in SP["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
SECT = sorted(["Technology", "Financials", "Energy", "Healthcare", "Industrials", "Consumer Discretionary", "Consumer Staples", "Utilities", "Materials", "Real Estate", "Communication Services"])
ETF = pd.read_parquet(f"{H}/data/etf_closes.parquet")
from analytics import paths
from analytics.engine import Store
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64)
dstr = np.asarray([str(x)[:10] for x in st.days]); ND = len(dstr)
B = pd.read_parquet(paths.BARS, columns=["sym", "open", "close", "avg_vol_20d"])
sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); o = B.open.to_numpy(np.float32); c = B.close.to_numpy(np.float32); dv = (B.close * B.avg_vol_20d).to_numpy(np.float32); del B
NS = int(tid.max()) + 1
O = np.full((ND, NS), np.nan, np.float32); C = np.full((ND, NS), np.nan, np.float32); DV = np.full((ND, NS), np.nan, np.float32)
O[day, tid] = o; C[day, tid] = c; DV[day, tid] = dv; del o, c, dv
ser_sym = pd.Series(sym).groupby(tid).last().reindex(range(NS)).fillna("").to_numpy()
smap = {}
for f in ("sector_map_delisted.json", "sector_map_ext.json", "sector_map.json"):
    m = json.load(open(f"{ROOT}/data/{f}")); smap.update({k: v for k, v in m.items() if isinstance(v, str) and v})
sec = np.array([SECT.index(smap[s]) if smap.get(s) in SECT else -1 for s in ser_sym])
CF = pd.DataFrame(C).ffill().to_numpy(np.float32)                                    # last close carried (delisted / halted)
mon = pd.Series(dstr).str[:7].to_numpy()
me = np.flatnonzero((mon[:-1] != mon[1:]) & (dstr[:-1] >= "2003-12-01")); me = me[me + 1 < ND]
log("matrices", O.shape, "month-ends", len(me))
if DRY:
    rg_ = np.random.default_rng(3); _m = np.isfinite(C)                       # review blocker: pure synthetic random walk, no real trend
    C = np.where(_m, 20 * np.exp(np.cumsum(rg_.normal(0, 0.02, C.shape), axis=0)), np.nan).astype(np.float32); O = C.copy(); CF = pd.DataFrame(C).ffill().to_numpy(np.float32)
_spy = ETF["SPY"].dropna(); _dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet"); _dv["d"] = pd.to_datetime(_dv.ex_dividend_date).dt.strftime("%Y-%m-%d")
_dv = _dv.groupby("d").cash_amount.sum().reindex(_spy.index).fillna(0.0)
SPYTR = ((_spy + _dv) / _spy.shift(1) - 1).reindex(dstr).fillna(0.0).to_numpy()   # daily SPY total return on each lake session (0 if missing)
if DRY: SPYTR = np.random.default_rng(4).normal(0.0003, 0.01, len(dstr))
log("ETF SPY days 2004-01..2026-11 missing from the lake calendar:", int((~pd.Index(_spy.index[(_spy.index >= "2004-01-02") & (_spy.index <= "2026-11-30")]).isin(dstr)).sum()))
SPY_TR_LEVEL = pd.Series(np.cumprod(1 + SPYTR), index=dstr)


def liquid(t):
    v = DV[t].copy(); v[~(C[t] >= 5)] = np.nan
    k = np.flatnonzero(np.isfinite(v))
    return k[np.argsort(-v[k])[:1000]]


# ── sector indices (equal-weight daily return of the month-start liquid members) ──
IDX = np.full((ND, len(SECT)), np.nan)
lvl = np.ones(len(SECT))
for i in range(len(me) - 1):
    t, tn = me[i], me[i + 1]; L = liquid(t)
    if i == 0: IDX[t] = 1.0
    R = C[t + 1:tn + 1] / C[t:tn] - 1
    for s in range(len(SECT)):
        J = L[sec[L] == s]
        if len(J) < 5:
            r = np.zeros(tn - t)
        else:
            r = np.nanmean(np.clip(R[:, J], -0.5, 0.5), axis=1); r = np.nan_to_num(r)
        IDX[t + 1:tn + 1, s] = lvl[s] * np.cumprod(1 + r); lvl[s] = IDX[tn, s]
start = me[0]; log("sector indices from", dstr[start])


def signals(box, q):
    I = pd.DataFrame(IDX[start:], columns=SECT)
    rng = (I.rolling(box).max() - I.rolling(box).min()) / I.rolling(box).min()
    thr = rng.rolling(756, min_periods=252).quantile(q).shift(1)
    acc = (rng <= thr)
    hi = I.rolling(box).max().shift(1); lo = I.rolling(box).min().shift(1)
    recent_acc = acc.astype(float).rolling(10).max().shift(1) > 0
    brk = (I > hi) & recent_acc
    ema = I.ewm(span=50, adjust=False).mean()
    pad = lambda X: np.vstack([np.full((start, len(SECT)), np.nan), X.to_numpy(float)])
    return pad(acc.astype(float)) > 0, pad(brk.astype(float)) > 0, pad(lo), pad(ema)


def big5(d, s):
    L = liquid(d); J = L[sec[L] == s]
    J = J[np.isfinite(O[min(d + 1, ND - 1), J])]
    return J[:5]


def simulate(mode, box=40, q=0.25, hold="big5"):
    acc, brk, lo, ema = signals(box, q)
    cash = 1.0; pos = {}                          # sector -> {units: {j: u}, box_lo, broke, first, last_add, tranches, entry_val}
    eq = np.full(ND, np.nan); trades = []; invested = []
    pending = []                                  # actions to execute at the next open: (kind, s, capital)
    for d in range(start, ND - 1):
        # 1) execute yesterday's decisions at today's open
        for kind, s, cap in pending:
            if kind == "exit" and s in pos:
                P = pos.pop(s)
                if hold == "big5":
                    val = sum(u * (O[d, j] if np.isfinite(O[d, j]) else CF[d - 1, j]) for j, u in P["units"].items())
                else:
                    val = P["units"] * IDX[d - 1, s]
                cash += val * (1 - 0.001) * (1 - 0.0005); trades.append((dstr[P["first"]], dstr[d], SECT[s], round(val / P["cost"] - 1, 4), round(float(SPY_TR_LEVEL.iloc[d - 1] / SPY_TR_LEVEL.iloc[P["first"] - 1] - 1), 4)))
            elif kind in ("buy", "add"):
                cap = min(cap, cash / 1.0005)
                if cap <= 1e-9: continue
                P = pos.setdefault(s, {"units": {} if hold == "big5" else 0.0, "box_lo": lo[d - 1, s], "broke": kind == "buy", "first": d, "last_add": d, "tranches": 0, "cost": 0.0})
                if hold == "big5":
                    J = P.get("names")
                    if J is None:
                        J = big5(d - 1, s); P["names"] = J
                    J = [j for j in J if np.isfinite(O[d, j]) and O[d, j] > 0]
                    if not J: continue
                    for j in J: P["units"][j] = P["units"].get(j, 0.0) + cap * (1 - 0.001) / len(J) / O[d, j]
                else:
                    P["units"] += cap * (1 - 0.001) / IDX[d, s]
                cash -= cap * (1 + 0.0005); P["cost"] += cap; P["tranches"] += 1; P["last_add"] = d
        pending = []
        # 2) mark to market at today's close — idle money earned SPY TR today
        cash *= (1 + SPYTR[d])
        if hold == "big5":
            pv = sum(sum(u * CF[d, j] for j, u in P["units"].items()) for P in pos.values())
        else:
            pv = sum(P["units"] * IDX[d, s] for s, P in pos.items())
        E = cash + pv; eq[d] = E; invested.append(pv / E if E > 0 else 0)
        # 3) decisions at today's close (executed tomorrow at the open)
        for s, P in list(pos.items()):
            I = IDX[d, s]
            if brk[d, s]: P["broke"] = True
            if (I < P["box_lo"]) or (P["broke"] and I < ema[d, s]) or (mode == "B" and not P["broke"] and d - P["first"] >= 60):
                pending.append(("exit", s, 0))
        held = len(pos)
        if mode == "A":
            for s in np.flatnonzero(brk[d]):
                if s in pos or held >= 3: continue
                pending.append(("buy", s, E / 3)); held += 1
        else:
            for s in range(len(SECT)):
                P = pos.get(s)
                if P is None:
                    if acc[d, s] and held < 3:
                        pending.append(("add", s, E / 12)); held += 1
                else:
                    if any(a[1] == s and a[0] == "exit" for a in pending): continue
                    if not P["broke"] and acc[d, s] and P["tranches"] < 4 and d - P["last_add"] >= 5:
                        pending.append(("add", s, E / 12))
                    if brk[d, s] and P["tranches"] < 4:
                        pending.append(("add", s, E / 12 * (4 - P["tranches"]))); P["tranches"] = 4
    s = pd.Series(eq, index=dstr).dropna()
    return s, trades, float(np.mean(invested))


def metrics(s):
    out = {}
    for w, (lo_, hi_) in list(SP["windows"].items()) + [("ALL", ("2004-01-02", "2026-11-30"))]:
        x = s[(s.index >= lo_) & (s.index <= hi_)]
        if len(x) < 50: continue
        r = x.pct_change().dropna(); yrs = len(r) / 252
        out[w] = {"cagr": round(float((x.iloc[-1] / x.iloc[0]) ** (1 / yrs) - 1) * 100, 2), "vol": round(float(r.std() * np.sqrt(252) * 100), 1),
                  "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2) if r.std() > 0 else None, "maxdd": round(float((x / x.cummax() - 1).min() * 100), 1)}
    yr = s.groupby(s.index.str[:4]).last() / s.groupby(s.index.str[:4]).first() - 1; out["years"] = (yr * 100).round(1).to_dict()
    for nm, (a, b) in {"2008": ("2008-01-02", "2008-12-31"), "covid": ("2020-02-19", "2020-03-23"), "2022": ("2022-01-03", "2022-12-30")}.items():
        x = s[(s.index >= a) & (s.index <= b)]
        if len(x) > 2: out[f"crisis_{nm}"] = round(float(x.iloc[-1] / x.iloc[0] - 1) * 100, 1)
    return out


def bbound(x, nb=5000, mb=6):
    x = np.asarray(x); n = len(x); rng = np.random.default_rng(SP["seed"]); I = np.empty((nb, n), np.int32)
    for b_ in range(nb):
        i = 0
        while i < n:
            s_ = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); I[b_, i:i + k] = (s_ + np.arange(k)) % n; i += k
    return round(float(np.percentile(x[I].mean(1), 100 * SP["tests"]["alpha"]) * 100), 3)


RES = {"name": SP["name"], "seal": SEAL, "dry": DRY, "runs": {}}
spy = SPY_TR_LEVEL[SPY_TR_LEVEL.index >= "2004-01-02"]
RES["runs"]["SPY_TR"] = metrics(spy)
for hn, (mode, hold) in {"H1_A_big5": ("A", "big5"), "H2_B_big5": ("B", "big5"), "D_A_index": ("A", "index")}.items():
    s_, tr, inv = simulate(mode, hold=hold); m = metrics(s_); m["time_in_sector"] = round(inv * 100, 1); m["n_trades"] = len(tr)
    for w in ("MINE", "VERIFY", "HOLDOUT", "ALL"): m[w]["excess_cagr"] = round(m[w]["cagr"] - RES["runs"]["SPY_TR"][w]["cagr"], 2)
    rets = np.array([t_[3] for t_ in tr]); spyr = np.array([t_[4] for t_ in tr])
    if len(tr):
        m["trade_mean%"] = round(float(rets.mean() * 100), 2); m["trade_spy_same_days_mean%"] = round(float(spyr.mean() * 100), 2)
        m["trade_beats_spy%"] = round(float((rets > spyr).mean() * 100), 1)
        bysec = pd.DataFrame({"s": [t_[2] for t_ in tr], "x": (rets - spyr) * 100}).groupby("s").x.agg(["mean", "size"]).round(2)
        m["trade_minus_spy_by_sector"] = {k: [float(v["mean"]), int(v["size"])] for k, v in bysec.iterrows()}
    ms = s_.groupby(s_.index.str[:7]).last(); sm = spy.groupby(spy.index.str[:7]).last()
    ex = (ms.pct_change() - sm.reindex(ms.index).pct_change()).dropna()
    mv = ex[(ex.index >= SP["windows"]["MINE"][0][:7]) & (ex.index <= SP["windows"]["VERIFY"][1][:7])]
    m["bound_monthly_excess_pp"] = bbound(mv.to_numpy())
    if hn.startswith("H"):
        ft = LOOSE or m["MINE"]["excess_cagr"] >= SP["bar_numbers"]["first_test"]; m["first_test_pass"] = bool(ft)
        if not ft: m["verdict"] = "STOP"
        else:
            pos = m["MINE"]["excess_cagr"] > 0 and m["VERIFY"]["excess_cagr"] > 0
            m["verdict"] = "SUPPORTED" if pos and m["bound_monthly_excess_pp"] > 0 else ("WEAK" if pos else "NULL")
    RES["runs"][hn] = m; log(hn, {w: m[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, m.get("verdict"))
RES["final"] = {h: RES["runs"][h]["verdict"] for h in ("H1_A_big5", "H2_B_big5")}
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str); log("done", RES["final"])
