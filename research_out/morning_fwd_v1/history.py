"""MORNING_FWD_V1 — origin numbers (DESCRIPTIVE, all windows already seen): next-session first-hour tercile (within cell) vs
10:30-entry 20-session excess in the break direction, on ▭ box exits (FAKE_BREAK_LTF_V2 frame) and swing breaks (PIVOT_LTF_V2 frame).
usage (repo root): backend/.venv/bin/python research_out/morning_fwd_v1/history.py box|swing"""
import os, sys, json
HERE = os.path.dirname(os.path.abspath(__file__)); kind = sys.argv[1]
__file__ = os.path.join(HERE, f"_frame_{kind}.py")
exec(open(__file__).read())
def boot2(av, ad, bv, bd, block=False, B=2000):
    days = np.unique(np.r_[ad, bd]); nd = len(days); ia, ib = np.searchsorted(days, ad), np.searchsorted(days, bd)
    Sa, Na = np.bincount(ia, av, nd), np.bincount(ia, None, nd); Sb, Nb = np.bincount(ib, bv, nd), np.bincount(ib, None, nd)
    out = np.empty(B)
    for k in range(B):
        w = np.bincount(rng.integers(nd, size=nd), minlength=nd); out[k] = (w @ Sa) / max(w @ Na, 1) - (w @ Sb) / max(w @ Nb, 1)
    return float(np.percentile(out, 2.5))


WINS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "PROD": ("2022-01-03", "2026-09-30")}
res = {}
for w, (lo_, hi_) in WINS.items():
    Z = X[(X.d >= lo_) & (X.end <= hi_)].dropna(subset=["NEXT_first_hour", "S1030"]).copy()
    Z["nq"] = Z.groupby("cell").NEXT_first_hour.transform(lambda x: pd.qcut(x.rank(method="first"), 3, labels=False) if len(x) >= 9 else np.nan)
    Z = Z[Z.nq.notna()]; Z["adj"] = Z.S1030 - Z.groupby("cell").S1030.transform("mean")
    for dn, upv in (("up", True), ("down", False)):
        G = Z[Z.up == upv]; a, b = G[G.nq == 0], G[G.nq == 2]
        yrs = {}
        for y in sorted(set(G.d.str[:4])):
            A_, B_ = a[a.d.str[:4] == y], b[b.d.str[:4] == y]
            if len(A_) > 20 and len(B_) > 20: yrs[y] = round(float(A_.adj.mean() - B_.adj.mean()), 2)
        r = {"n": int(len(G)), "days": int(G.d.nunique()), "adj_by_tercile": {int(k): round(float(v), 3) for k, v in G.groupby("nq").adj.mean().items()},
             "weak_minus_strong": round(float(a.adj.mean() - b.adj.mean()), 3),
             "weak_S1030_raw_excess": round(float(a.S1030.mean()), 3), "strong_S1030_raw_excess": round(float(b.S1030.mean()), 3),
             "years_pos": f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}", "yearly": yrs,
             "day_bound": round(boot2(a.adj.to_numpy(), a.d.to_numpy(), b.adj.to_numpy(), b.d.to_numpy(), False, B=2000), 3)}
        res[f"{w}_{dn}"] = r; log(kind, w, dn, json.dumps({k: v for k, v in r.items() if k != "yearly"}, ensure_ascii=False))
json.dump(res, open(f"{HERE}/history_{kind}.json", "w"), indent=1)
