"""CASE_BREAKS_A_V1 — read the 6 pre-registered hypotheses (PREREG.md) from breaks.parquet."""
import json, sys, numpy as np, pandas as pd
ALL = len(sys.argv) > 1 and sys.argv[1] == "all"
OUT = "/Users/sachoki/Desktop/sachoki-desktop/research_out/case_breaks_a_v1"
R = pd.read_parquet(f"{OUT}/breaks.parquet").drop_duplicates(["tk", "d"])
R = R[R.st != "pending"].copy()
if not ALL: R = R[~R.jump].copy()
R = R.reset_index(drop=True); R["m"] = R.d.str[:7]; R["y"] = R.d.str[:4]
rng = np.random.default_rng(20261213)
months = R.m.unique(); MI = {m: np.where(R.m.to_numpy() == m)[0] for m in months}
REPS = [np.concatenate([MI[m] for m in rng.choice(months, len(months))]) for _ in range(2000)]

def diff(mask, col, side):
    x = R[col].to_numpy(float); g = mask.to_numpy(bool); ok = np.isfinite(x)
    def d(ix):
        ix = ix[ok[ix]]; a, b = x[ix][g[ix]], x[ix][~g[ix]]
        return a.mean() - b.mean() if len(a) and len(b) else np.nan
    pt = d(np.arange(len(R))); bs = np.array([d(ix) for ix in REPS]); lo, hi = np.nanpercentile(bs, [2.5, 97.5])
    n = int((g & ok).sum())
    verdict = ("HOLDS" if (side * pt > 0 and (lo > 0 if side > 0 else hi < 0) and n >= 30) else
               "DIRECTION" if side * pt > 0 else "REVERSED")
    return dict(n=n, n_rest=int((~g & ok).sum()), diff=round(pt, 2), lo=round(lo, 2), hi=round(hi, 2), verdict=verdict)

def desc(mask):
    G = R[mask]
    return dict(n=len(G), tickers=G.tk.nunique(), none=round((G.st == "NONE").mean() * 100, 1), fail=round((G.st == "FAIL").mean() * 100, 1),
                r20_med=round(G.r20.median(), 1), r20_pos=round((G.r20 > 0).mean() * 100, 1), r20x_mean=round(G.r20x.mean(), 2),
                r60_med=round(G.r60.median(), 1), r60x_mean=round(G.r60x.mean(), 2), giveback=round((G.max20 - G.r60).median(), 1))

def years(mask, col):
    out = {}
    for y, G in R.groupby("y"):
        g = mask[G.index]; a, b = G[col][g].mean(), G[col][~g].mean()
        out[y] = (round(a - b, 2) if g.sum() >= 5 else None, int(g.sum()))
    return out

drop4 = R["drop"] <= -4; ev4 = R.ev >= 4; ev3 = R.ev <= 3
H = {
    "H1 drop<=-4% & ev>=4 (veto, r20x)": (drop4 & ev4, "r20x", -1),
    "H1b ATR-scaled drop & ev>=4 (secondary)": ((R["drop"] <= -2 * R.atrp) & ev4, "r20x", -1),
    "H2 drop<=-4% & ev<=3 (booster, r20x)": (drop4 & ev3, "r20x", +1),
    "H3 ext>=4.5 (veto, r60x)": (R.ext >= 4.5, "r60x", -1),
    "H3' ext>=4.5 (r20x, reported)": (R.ext >= 4.5, "r20x", -1),
    "H4 explosive|event (veto, r60x)": (((R.dist >= 1.4) & (R.vol_x >= 1.5)) | R.event, "r60x", -1),
    "H6 uptrend (booster, r20x)": (R.up, "r20x", +1),
    "H6 uptrend (booster, r60x)": (R.up, "r60x", +1),
}
res = {"events": len(R), "tickers": int(R.tk.nunique()), "dates": [R.d.min(), R.d.max()],
       "ev_coverage": round((R.ev_cov > 0).mean() * 100, 1), "all": desc(R.tk == R.tk)}
pd.set_option("display.width", 250)
print("events", len(R), "tickers", R.tk.nunique(), R.d.min(), R.d.max(), "ev coverage %", res["ev_coverage"])
print("ALL", res["all"])
for name, (mask, col, side) in H.items():
    res[name] = dict(test=diff(mask, col, side), group=desc(mask), rest=desc(~mask))
    print(f"\n{name}\n  test {res[name]['test']}\n  group {res[name]['group']}\n  rest  {res[name]['rest']}")
for name, (mask, col) in {"H1": (drop4 & ev4, "r20x"), "H3": (R.ext >= 4.5, "r60x"), "H6": (R.up, "r20x")}.items():
    res[name + "_years"] = years(mask, col); print(name, "by year (diff, n):", res[name + "_years"])
# H5: FAIL rate quiet vs loud
q, L = R.vol_x < 1, R.vol_x >= 1.4
f = (R.st == "FAIL").astype(float); R["_f"] = f
sub = q | L; Rs = R[sub]
def fdiff(ix):
    ix = ix[sub.to_numpy()[ix]]; a = f.to_numpy()[ix][q.to_numpy()[ix]]; b = f.to_numpy()[ix][L.to_numpy()[ix]]
    return (a.mean() - b.mean()) * 100
pt = fdiff(np.arange(len(R))); bs = np.array([fdiff(ix) for ix in REPS]); lo, hi = np.percentile(bs, [2.5, 97.5])
res["H5 quiet FAIL - loud FAIL (pp)"] = dict(diff=round(pt, 1), lo=round(lo, 1), hi=round(hi, 1), quiet=desc(q), loud=desc(L),
                                             verdict="HOLDS" if hi < 0 else "DIRECTION" if pt < 0 else "REVERSED")
print("\nH5", res["H5 quiet FAIL - loud FAIL (pp)"])
# price bands (descriptive): <$21 · $21-89 · >=$89
import duckdb
px = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    """select ticker tk, cast(date as varchar) d, any_value("close") c from bars where ticker like 'A%' group by 1,2""").df()
R = R.merge(px, on=["tk", "d"], how="left"); R["band"] = pd.cut(R.c, [0, 21, 89, 1e9], labels=["<21", "21-89", ">=89"])
for name, mfn, col in [("H1", lambda X: (X["drop"] <= -4) & (X.ev >= 4), "r20x"), ("H3", lambda X: X.ext >= 4.5, "r60x"), ("H6", lambda X: X.up, "r20x")]:
    out = {}
    for b, G in R.groupby("band", observed=True):
        g = mfn(G); out[str(b)] = (round(G[col][g].mean() - G[col][~g].mean(), 2), int(g.sum()), len(G))
    res[name + "_bands"] = out; print(name, "by price band (diff, n_group, n):", out)
json.dump(res, open(f"{OUT}/RESULT{'_all' if ALL else ''}.json", "w"), indent=1, default=str)
