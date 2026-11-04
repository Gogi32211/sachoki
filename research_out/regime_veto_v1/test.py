"""REGIME_VETO_V1 — the sealed test (spec.json / SPEC.md). Needs data/book.parquet + data/regime.parquet (features.py).
usage: backend/.venv/bin/python research_out/regime_veto_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
bk = Book21(first="2004-01-02", last="2026-10-28")
B = pd.read_parquet(f"{H}/data/book.parquet")
r = bk.rows_of("sym", B.ticker.to_numpy(), B.d.to_numpy())
log("book bars", len(B), "on frame", round(float((r >= 0).mean()), 4))
B = B[r >= 0].copy(); B["r"] = r[r >= 0]
B = B[bk.ok[B.r] & np.isfinite(bk.A2[B.r])].drop_duplicates("r")
B["a"] = bk.A2[B.r]; B["raw"] = bk.R2[B.r]; B["band"] = bk.band[B.r]
RG = pd.read_parquet(f"{H}/data/regime.parquet").set_index("d")
log("eligible book bars", len(B), B.groupby("src").size().to_dict())


def day_series(df, col="a"):
    s = df.groupby("d")[col].mean()
    g = RG.reindex(s.index)
    return pd.DataFrame({"y": s, "reg": g.regime.fillna(False).astype(bool).to_numpy(), "ep": g.episode.fillna(-1).astype(int).to_numpy(),
                         "trend": g.trend.to_numpy(), "vol": g.vol.to_numpy()}, index=s.index)


def period(ds, w):
    lo, hi = WIN[w]; return ds[(ds.index >= lo) & (ds.index <= hi)]


def delta(y, reg):
    return float(y[reg].mean() - y[~reg].mean()) if reg.any() and (~reg).any() else np.nan


ALL = day_series(B)
DIS, CON = period(ALL, "DISCOVERY"), period(ALL, "CONFIRM")
d_dis, d_con = delta(DIS.y.to_numpy(), DIS.reg.to_numpy()), delta(CON.y.to_numpy(), CON.reg.to_numpy())
log("DISCOVERY delta", round(d_dis, 3), "regime days", int(DIS.reg.sum()), "| CONFIRM delta", round(d_con, 3), "regime days", int(CON.reg.sum()))
R = {"seal": SEAL, "book_bars": int(len(B)), "DISCOVERY": {"delta": round(d_dis, 3), "regime_days": int(DIS.reg.sum()),
     "regime_mean": round(float(DIS.y[DIS.reg].mean()), 3), "other_mean": round(float(DIS.y[~DIS.reg].mean()), 3)},
     "CONFIRM": {"delta": round(d_con, 3), "regime_days": int(CON.reg.sum()),
     "regime_mean": round(float(CON.y[CON.reg].mean()), 3), "other_mean": round(float(CON.y[~CON.reg].mean()), 3)}}
STOP = not (d_dis <= -0.25)
R["first_test"] = {"DISCOVERY_delta": round(d_dis, 3), "STOP": bool(STOP)}

# ---- CONFIRM inference
y, reg, ep = CON.y.to_numpy(), CON.reg.to_numpy(), CON.ep.to_numpy()
eps = sorted(set(ep[reg])); other = y[~reg]
ep_means = {int(e): round(float(y[ep == e].mean()), 3) for e in eps}
ep_dates = {int(e): (CON.index[ep == e][0], CON.index[ep == e][-1], int((ep == e).sum())) for e in eps}
below = sum(1 for v in ep_means.values() if v < other.mean())
boot = []
nb = int(np.ceil(len(other) / 20))
for _ in range(5000):
    pick = rng.choice(eps, len(eps), replace=True)
    rv = np.concatenate([y[ep == e] for e in pick])
    st = rng.integers(0, max(1, len(other) - 20), nb)
    ov = np.concatenate([other[s: s + 20] for s in st])
    boot.append(rv.mean() - ov.mean())
ub = float(np.percentile(boot, 97.5))
L = len(y); shifts = rng.integers(60, L - 60, 2000)
plac = np.array([delta(y, np.roll(reg, s)) for s in shifts])
p_plac = float(np.mean(plac <= d_con))
h1 = (d_con <= -0.5) and (ub < 0) and (p_plac < 0.025) and (below >= 3) and (d_dis < 0)
weak = (d_con <= -0.3) and (p_plac < 0.10)
R["H1_BOOK_VETO"] = {"delta_CONFIRM": round(d_con, 3), "episode_boot_upper97_5": round(ub, 3), "placebo_p": round(p_plac, 4),
                     "placebo_p05_p50": [round(float(np.percentile(plac, 5)), 3), round(float(np.median(plac)), 3)],
                     "episodes_below": f"{below}/{len(eps)}", "episode_means": ep_means, "episode_dates": ep_dates,
                     "verdict": "STOP" if STOP else ("SUPPORTED" if h1 else ("WEAK" if weak else "NULL"))}
log("H1", R["H1_BOOK_VETO"])

# ---- H2 breadth over prod codes
P = B[(B.src == "prod") & (B.d >= WIN["CONFIRM"][0])].copy()
P["code"] = P.codes.str.split(" "); P = P.explode("code")
dates = CON.index.to_numpy(); regset = pd.Series(reg, index=dates)
codes = {}
for c, g in P.groupby("code"):
    s = g.groupby("d").a.mean(); rr = regset.reindex(s.index).fillna(False).to_numpy().astype(bool)
    nreg = int(g.d.isin(dates[reg]).sum())
    if nreg >= 30 and (~rr).any():
        codes[c] = (s, nreg)
cd = {c: delta(s.to_numpy(), regset.reindex(s.index).fillna(False).to_numpy().astype(bool)) for c, (s, _) in codes.items()}
share = float(np.mean([v < 0 for v in cd.values()])) if cd else np.nan
pl2 = []
for s_ in shifts[:500]:
    rs = pd.Series(np.roll(reg, s_), index=dates)
    vals = [delta(s.to_numpy(), rs.reindex(s.index).fillna(False).to_numpy().astype(bool)) for s, _ in codes.values()]
    pl2.append(np.mean([v < 0 for v in vals]))
p2 = float(np.mean(np.array(pl2) >= share))
R["H2_BREADTH"] = {"codes": len(cd), "share_negative": round(share, 3), "placebo_p": round(p2, 4),
                   "per_code": {c: {"delta": round(v, 3), "regime_fires": codes[c][1]} for c, v in sorted(cd.items(), key=lambda kv: kv[1])},
                   "verdict": "STOP" if STOP else ("SUPPORTED" if (share >= 0.70 and p2 < 0.025) else "NULL")}
log("H2", {k: v for k, v in R["H2_BREADTH"].items() if k != "per_code"})

# ---- descriptive
def cells(ds):
    out = {}
    for t in ("SPY↑", "SPY↓"):
        for v in ("vol low", "vol high"):
            m = (ds.trend == t) & (ds.vol == v)
            out[f"{t} · {v}"] = {"days": int(m.sum()), "mean": round(float(ds.y[m].mean()), 3) if m.any() else None}
    return out
R["descriptive"] = {"cells_DISCOVERY": cells(DIS), "cells_CONFIRM": cells(CON)}
ALLR = day_series(B, "raw")
R["descriptive"]["raw_R2_delta"] = {w: round(delta(period(ALLR, w).y.to_numpy(), period(ALLR, w).reg.to_numpy()), 3) for w in ("DISCOVERY", "CONFIRM")}
disc_eps = {}
for e in sorted(set(DIS.ep[DIS.reg])):
    m = DIS.ep == e
    disc_eps[int(e)] = {"from": DIS.index[m][0], "to": DIS.index[m][-1], "days": int(m.sum()), "mean": round(float(DIS.y[m].mean()), 3)}
R["descriptive"]["episodes_DISCOVERY"] = disc_eps
R["descriptive"]["bands"] = {w: {b: round(delta(period(day_series(B[B.band == j]), w).y.to_numpy(), period(day_series(B[B.band == j]), w).reg.to_numpy()), 3)
                                 for j, b in enumerate(("<21", "21-89", ">=89"))} for w in ("DISCOVERY", "CONFIRM")}
yr = ALL[ALL.reg].groupby(ALL[ALL.reg].index.str[:4]).y.mean() - ALL[~ALL.reg].groupby(ALL[~ALL.reg].index.str[:4]).y.mean().reindex(ALL[ALL.reg].index.str[:4].unique())
R["descriptive"]["delta_by_year"] = {k: round(float(v), 3) for k, v in yr.dropna().items()}
log("desc", R["descriptive"])
R["k_pass"] = int(R["H1_BOOK_VETO"]["verdict"] == "SUPPORTED") + int(R["H2_BREADTH"]["verdict"] == "SUPPORTED")
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", R["H1_BOOK_VETO"]["verdict"], R["H2_BREADTH"]["verdict"])
