"""DECAY_V1 — the sealed test (spec.json / SPEC.md). usage: backend/.venv/bin/python research_out/decay_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from scipy.stats import spearmanr
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = 0.05 / 2
bk = Book21(first="2004-01-02", last="2026-10-28"); EL = bk.ok & np.isfinite(bk.A2)
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
F["d"] = F.d.astype(str).str[:10]
cnt = F.setup.value_counts(); SET = [s for s in cnt.index if cnt[s] >= 15000 and "🧱OB" not in s]
F = F[F.setup.isin(SET)]
r = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F = F[r >= 0].copy(); F["r"] = r[r >= 0]
F = F[EL[F.r.to_numpy()]]; F["a"] = bk.A2[F.r.to_numpy()]
DM = F.groupby(["setup", "d"]).a.mean().reset_index(); DM["y"] = DM.d.str[:4].astype(int); DM["mo"] = DM.d.str[5:7].astype(int)
log("setups", len(SET), "setup-days", len(DM))


def ymean(g, y, upto_sep=False):
    x = g[(g.y == y) & ((g.mo <= 9) if upto_sep else True)]
    return x.a.mean() if len(x) >= 20 else np.nan


rows = []
for s, g in DM.groupby("setup"):
    for Y in range(2008, 2020):                       # decision at the start of Y+1
        tr = [ymean(g, y, upto_sep=(y == Y)) for y in range(Y - 4, Y + 1)]
        if any(np.isnan(tr)):
            continue
        slope = np.polyfit(np.arange(5), tr, 1)[0]
        tg = g[g.y.isin([Y + 1, Y + 2])]
        if len(tg) < 20:
            continue
        rows.append({"setup": s, "dec": Y + 1, "slope": slope, "level": float(np.mean(tr)), "target": tg.a.mean()})
T = pd.DataFrame(rows)
win = lambda d, w: (d >= SPEC["decision_years"][w][0]) & (d <= SPEC["decision_years"][w][1])
T = T[win(T.dec, "MINE") | win(T.dec, "VERIFY")]
log("setup-decisions", len(T), T.groupby("dec").size().to_dict())


def ic_by_year(t, col="slope"):
    return t.groupby("dec").apply(lambda g: spearmanr(g[col], g.target).statistic if len(g) >= 8 else np.nan).dropna()


def spread_by_year(t, col="slope"):
    def f(g):
        if len(g) < 9:
            return np.nan
        lo = g[col] <= g[col].quantile(1 / 3)
        return g.target[lo].mean() - g.target[~lo].mean()
    return t.groupby("dec").apply(f).dropna()


ic = ic_by_year(T); sp = spread_by_year(T)
icM, icV = ic[win(ic.index, "MINE")].mean(), ic[win(ic.index, "VERIFY")].mean()
spM, spV = sp[win(sp.index, "MINE")].mean(), sp[win(sp.index, "VERIFY")].mean()
pl_ic, pl_sp = [], []
for _ in range(2000):
    t2 = T.copy(); t2["slope"] = t2.groupby("dec").slope.transform(lambda s: rng.permutation(s.to_numpy()))
    pl_ic.append(ic_by_year(t2).mean()); pl_sp.append(spread_by_year(t2).mean())
p_ic = float(np.mean(np.array(pl_ic) >= ic.mean())); p_sp = float(np.mean(np.array(pl_sp) <= sp.mean()))
stop = icM < 0.05
h1 = (ic.mean() >= 0.10 and icM > 0 and icV > 0 and p_ic < ALPHA and (ic > 0).sum() >= 7)
h2 = (sp.mean() <= -0.30 and spM < 0 and spV < 0 and p_sp < ALPHA)
R = {"seal": SEAL, "setup_decisions": int(len(T)),
     "H1_IC": {"MINE": round(float(icM), 3), "VERIFY": round(float(icV), 3), "pooled": round(float(ic.mean()), 3), "placebo_p": round(p_ic, 4),
               "years_pos": f"{int((ic > 0).sum())}/{len(ic)}", "by_year": {int(k): round(float(v), 3) for k, v in ic.items()},
               "verdict": "STOP" if stop else ("SUPPORTED" if h1 else ("WEAK" if (icM > 0 and icV > 0 and p_ic < 0.10) else "NULL"))},
     "H2_DECAY_TERCILE": {"MINE": round(float(spM), 3), "VERIFY": round(float(spV), 3), "pooled": round(float(sp.mean()), 3), "placebo_p": round(p_sp, 4),
                          "by_year": {int(k): round(float(v), 3) for k, v in sp.items()},
                          "verdict": "STOP" if stop else ("SUPPORTED" if h2 else ("WEAK" if (spM < 0 and spV < 0 and p_sp < 0.10) else "NULL"))}}
# descriptive: level alone, slope residualised on level
T["slope_res"] = T.groupby("dec", group_keys=False).apply(lambda g: g.slope - np.polyval(np.polyfit(g.level, g.slope, 1), g.level))
R["descriptive"] = {"IC_level": round(float(ic_by_year(T, "level").mean()), 3), "IC_slope_resid_on_level": round(float(ic_by_year(T, "slope_res").mean()), 3)}
# OOS case: zrt_l46 / g3abs, trailing 2017-21 (2021 to Sep) vs 2022-26 prod fires
P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]; P = P[P.d >= "2022-01-01"]
case = {}
for hist_name, code in (("ZRT🟢L46", "ZRT🟢"), ("⚡G3-Abs", "⚡G3A")):
    g = DM[DM.setup == hist_name]
    tr = [ymean(g, y, upto_sep=(y == 2021)) for y in range(2017, 2022)]
    pp = P[P.codes.str.split(" ").apply(lambda xs: code in xs)]
    rr = bk.rows_of("sym", pp.ticker.to_numpy(), pp.d.to_numpy()); pp = pp[rr >= 0].copy(); pp["r"] = rr[rr >= 0]
    pp = pp[EL[pp.r.to_numpy()]]; pp["a"] = bk.A2[pp.r.to_numpy()]
    dm = pp.groupby("d").a.mean()
    case[hist_name] = {"trailing_2017_21": [round(float(x), 2) for x in tr], "slope": round(float(np.polyfit(np.arange(5), tr, 1)[0]), 3),
                       "prod_2022_26_day_mean": round(float(dm.mean()), 3) if len(dm) else None, "prod_days": int(len(dm)),
                       "by_year": {k: round(float(v), 2) for k, v in dm.groupby(dm.index.str[:4]).mean().items()}}
R["descriptive"]["oos_case"] = case
log("H1", R["H1_IC"]); log("H2", R["H2_DECAY_TERCILE"]); log("desc", R["descriptive"])
R["k_pass"] = int(R["H1_IC"]["verdict"] == "SUPPORTED") + int(R["H2_DECAY_TERCILE"]["verdict"] == "SUPPORTED")
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done", R["H1_IC"]["verdict"], R["H2_DECAY_TERCILE"]["verdict"])
