"""ZONE_PCROSS — DESCRIPTIVE (not sealed): inside a daily zone (zones.py), does the 1st / 2nd / 3rd / 4th+ P50 or P89
EMA cross-up tell the break side? User 2026-11-21 after AMD Feb-Apr 2026 (P89 ×4: 02-09, 02-24, 04-01, 04-02 → UP 04-08).
P-signals = backend/combo_engine.py: cxN = open < EMA_N < close (EMA span N, adjust=False, per series close);
P50 = cx50 & ~cx9 & ~cx20; P89 = cx89; ANY = P50 | P89.
Event = a cross on a day j with tm <= j < break day (the zone is known to exist at j: it formed at t0 and held through tm).
k = number of crosses of that type from the box start (t0−19) through j (this one included).
Label = the zone's first break side (UP / DOWN, ± 0.5 ATR, within 60 sessions of tm). Reads labels 2004-01..2012-09 ONLY.
Base = every zone-day (tm <= j < break) in the same cell: year × $-vol quintile × ATR quintile × close-position tercile at j.
lift = P(UP | event) − mean cell P(UP) of the events (pp), day-cluster bootstrap CI. No returns are read.
usage: backend/.venv/bin/python research_out/zone_1m_anatomy/pcross.py"""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21  # noqa: E402
rng = np.random.default_rng(20261124)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; o = bk.o; D = bk.D
sid = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n]))
E = {s: pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (9, 20, 50, 89)}
cx = {s: (o < E[s]) & (c > E[s]) for s in E}
SIG = {"P50": cx[50] & ~cx[9] & ~cx[20], "P89": cx[89]}; SIG["ANY"] = SIG["P50"] | SIG["P89"]
cum = {k: np.r_[0, np.cumsum(v)] for k, v in SIG.items()}                       # cum[k][j+1] = count through j
Z = pd.read_parquet(f"{H}/data/zones.parquet", columns=["zid", "t0", "tm", "lo", "hi", "lab", "bk", "sym", "ticker", "d_tm", "dvol_tm", "aq"])
q = Z[(Z.sym == "AMD") & (Z.d_tm >= "2026-03-01") & (Z.d_tm <= "2026-03-31")]
amd = []
for r in q.itertuples():
    for j in range(r.tm, r.bk if r.bk > 0 else r.tm + 60):
        if SIG["ANY"][j]:
            amd.append({"d": D[j], "P50": bool(SIG["P50"][j]), "P89": bool(SIG["P89"][j]), "k_any": int(cum["ANY"][j + 1] - cum["ANY"][r.t0 - 19]),
                        "k_p89": int(cum["P89"][j + 1] - cum["P89"][r.t0 - 19]), "pos": round((c[j] - r.lo) / (r.hi - r.lo), 2)})
print("AMD zone", q[["d_tm", "lo", "hi"]].round(2).to_dict("records"), "events", amd)
Z = Z[(Z.lab != 0) & (Z.d_tm >= "2004-01-02") & (Z.d_tm <= "2012-09-28") & (Z.bk > 0)].copy()
Z["yr"] = Z.d_tm.str[:4]; Z["dvq"] = Z.groupby("yr").dvol_tm.transform(lambda x: pd.qcut(x.rank(method="first"), 5, labels=False))
R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
    from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
    where close >= 8 and close*avg_vol_20d >= 3e6 and d between '2004-01-01' and '2012-12-31'""").df()
R["d"] = R.d.astype(str); L500 = set(zip(R.sym[R.rk <= 500], R.d[R.rk <= 500]))
Z["liq500"] = [(s, d) in L500 for s, d in zip(Z.sym, Z.d_tm)]
# zone-days
zz = Z.loc[Z.index.repeat((Z.bk - Z.tm).to_numpy())].copy()
zz["j"] = zz.tm.to_numpy() + zz.groupby(level=0).cumcount().to_numpy()
j = zz.j.to_numpy(); t0 = zz.t0.to_numpy()
zz["d"] = D[j]; NB = int(os.environ.get("POSBINS", "3")); zz["pt"] = np.clip(((c[j] - zz.lo) / (zz.hi - zz.lo) * NB).astype(int), 0, NB - 1); zz["up"] = (zz.lab == 1).astype(float)
zz["days_to_break"] = zz.bk.to_numpy() - j
for k in SIG:
    zz[k] = SIG[k][j]; zz[f"k_{k}"] = cum[k][j + 1] - cum[k][t0 - 19]
zz["cell"] = zz.d.str[:4] + "_" + zz.dvq.astype(str) + "_" + zz.aq.astype(str) + "_" + zz.pt.astype(str)
zz["cellp"] = zz.up.groupby(zz.cell).transform("mean")
out = {"note": "descriptive, 2004-01..2012-09 labels only", "AMD_2026": amd, "tables": {}}


def table(df, name):
    rows = []
    base = {"n": len(df), "days": df.d.nunique(), "pUP": round(df.up.mean() * 100, 2), "med_days_to_break": float(df.days_to_break.median())}
    for sig in ("ANY", "P89", "P50"):
        ev = df[df[sig]]
        for kk, m in (("1", ev[f"k_{sig}"] == 1), ("2", ev[f"k_{sig}"] == 2), ("3", ev[f"k_{sig}"] == 3), ("4+", ev[f"k_{sig}"] >= 4), ("all", ev[f"k_{sig}"] >= 1)):
            x = ev[m]
            if len(x) < 30:
                rows.append({"sig": sig, "k": kk, "n": len(x)}); continue
            res = (x.up - x.cellp).to_numpy(); ud, di = np.unique(x.d, return_inverse=True)
            s_ = np.bincount(di, res); w_ = np.bincount(di).astype(float)
            bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(500)]
            yr = (x.up - x.cellp).groupby(x.d.str[:4]).mean()
            rows.append({"sig": sig, "k": kk, "n": len(x), "days": len(ud), "tickers": x.ticker.nunique(), "pUP": round(x.up.mean() * 100, 1),
                         "cell_pUP": round(x.cellp.mean() * 100, 1), "lift_pp": round(res.mean() * 100, 2),
                         "ci95": f"[{np.percentile(bs, 2.5) * 100:.2f}, {np.percentile(bs, 97.5) * 100:.2f}]",
                         "years_pos": f"{int((yr > 0).sum())}/{len(yr)}", "pos_tercile_mix": x.pt.value_counts(normalize=True).sort_index().round(2).tolist(),
                         "med_days_to_break": float(x.days_to_break.median()), "break_le10d%": round((x.days_to_break <= 10).mean() * 100, 1)})
    T = pd.DataFrame(rows); out["tables"][name] = {"base": base, "rows": T.to_dict("records")}
    print(f"\n=== {name}  base {base}"); print(T.to_string(index=False))


pd.set_option("display.width", 250)
table(zz[zz.liq500], "liquid500"); table(zz, "all")
# zone-level at tm: crosses in t0-19..tm
Zt = zz[zz.j == zz.tm]
for nm, df in (("liquid500", Zt[Zt.liq500]), ("all", Zt)):
    g = df.groupby(np.minimum(df.k_ANY, 4)).apply(lambda x: pd.Series({"n": len(x), "pUP": round(x.up.mean() * 100, 1), "lift_pp": round((x.up - x.cellp).mean() * 100, 2)}))
    out[f"zone_level_at_tm_{nm}"] = g.reset_index().to_dict("records"); print(f"\nzone-level crosses t0-19..tm ({nm})"); print(g.to_string())
json.dump(out, open(f"{H}/PCROSS{os.environ.get('POSBINS', '3')}.json", "w"), indent=1, default=str)
