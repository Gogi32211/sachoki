"""MDRY_RALLY_V1 post-seal DESCRIPTIVE check (no new verdict): is H3's 1m dry% a liquidity proxy?
Recomputes the frozen m1 dry% (m1.py) plus zero-minute share for every DRY event, saves data/dp.parquet, then
re-measures top − bottom dry% tercile inside year × dollar-volume quintile cells, and dry% net of zero minutes."""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from multiprocessing import Pool
from book2 import Book21, block_bound, day_bound
import detect as DT, m1 as M1

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def feat(G, sessions):
    sub = G[G.d.isin(sessions)]
    if sub.d.nunique() < 20:
        return (np.nan,) * 4
    di = {d: i for i, d in enumerate(sessions)}
    V = np.zeros((25, 390)); V[sub.d.map(di).to_numpy(), sub.s.to_numpy()] = sub.v.to_numpy()
    base = V[:20].mean(0); ok = base > 0
    if ok.sum() < 100:
        return (np.nan,) * 4
    L = V[20:][:, ok]; b = base[ok]
    dry = (L < 0.5 * b).mean() * 100; zero = (L == 0).mean() * 100
    nz = L > 0; drynz = ((L < 0.5 * b) & nz).sum() / max(nz.sum(), 1) * 100       # dry share among traded minutes
    basezero = (V[:20] == 0).mean() * 100                                            # how thin the name normally is
    return dry, zero, drynz, basezero


def task(args):
    sym, evs = args
    yrs = sorted({int(s[:4]) for _, ss in evs for s in (ss[0], ss[-1])})
    G = M1.load(sym, yrs)
    if G is None:
        return [(r, (np.nan,) * 4) for r, _ in evs]
    return [(r, feat(G, ss)) for r, ss in evs]


def main():
    SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); D = bk.D; n = bk.n; tk = bk.tk
    EL = bk.ok & np.isfinite(M); v = bk.B["volume"].to_numpy(float); sym = bk.B["sym"].to_numpy()
    av = bk.B["avg_vol_20d"].to_numpy(float); starts = np.r_[bk.starts, n]
    DRY = np.zeros(n, bool)
    for s, e in zip(starts[:-1], starts[1:]):
        if e - s >= 30:
            DRY[s:e] = DT.run(bk.h[s:e].astype(float), bk.c[s:e].astype(float), v[s:e])[0]
    idx = np.arange(n); dr = idx[DRY & EL]
    f = f"{H}/data/dp.parquet"
    if os.path.exists(f):
        F = pd.read_parquet(f)
    else:
        tasks = {}
        for r in dr:
            tasks.setdefault(sym[r], []).append((int(r), [str(x) for x in D[r - 24:r + 1]]))
        out = []
        with Pool(6) as pool:
            for k, o in enumerate(pool.imap_unordered(task, list(tasks.items()), chunksize=4)):
                out += [(r,) + tuple(x) for r, x in o]
                if k % 1000 == 0:
                    log("1m", k, "/", len(tasks))
        F = pd.DataFrame(out, columns=["row", "dry", "zero", "drynz", "basezero"]); os.makedirs(f"{H}/data", exist_ok=True); F.to_parquet(f)
    F = F.set_index("row").reindex(dr)
    E = pd.DataFrame({"row": dr, "d": D[dr], "y": pd.Series(D[dr]).str[:4].to_numpy(), "tk": tk[dr], "M": M[dr], "band": bk.band[dr],
                      "dv": np.log10(bk.c[dr] * av[dr]), "px": bk.c[dr]}).join(F.reset_index(drop=True))
    E = E[np.isfinite(E.dry)].copy()
    W = {w: (E.d >= a) & (E.d <= b) for w, (a, b) in WIN.items()}
    E["win"] = np.select([W["MINE"], W["VERIFY"], W["HOLDOUT"]], ["MINE", "VERIFY", "HOLDOUT"], "x")
    E["dvq"] = E.groupby("y").dv.transform(lambda x: pd.qcut(x.rank(method="first"), 5, labels=False))
    R = {"n": len(E)}
    R["spearman_dry_vs"] = {c: round(E[["dry", c]].corr("spearman").iloc[0, 1], 3) for c in ("dv", "px", "zero", "basezero", "drynz")}
    E["ter"] = E.groupby("y").dry.transform(lambda x: pd.qcut(x.rank(method="first"), 3, labels=False))
    R["by_tercile"] = E.groupby("ter").agg(dry=("dry", "median"), zero=("zero", "median"), basezero=("basezero", "median"),
                                           log_dollar_vol=("dv", "median"), price=("px", "median")).round(2).to_dict("index")
    R["dvq_share_in_top_tercile"] = (E[E.ter == 2].dvq.value_counts(normalize=True).sort_index() * 100).round(1).to_dict()

    def contrast(feat_col, cell_cols, sub=None, name=""):
        X = E if sub is None else E[sub]
        X = X.copy(); X["t"] = X.groupby(cell_cols)[feat_col].transform(lambda x: pd.qcut(x.rank(method="first"), 3, labels=False) if len(x) >= 9 else np.nan)
        out = {}
        for w in ("MINE", "VERIFY", "HOLDOUT", "MV"):
            Y = X[X.win.isin(["MINE", "VERIFY"])] if w == "MV" else X[X.win == w]
            bot = Y[Y.t == 0].groupby(cell_cols).M.mean(); top = Y[Y.t == 2]
            ref = bot.reindex(pd.MultiIndex.from_frame(top[cell_cols])).to_numpy(); k = np.isfinite(ref)
            x = top.M.to_numpy()[k] - ref[k]; dd = top.d.to_numpy()[k]
            o = {"delta": round(float(x.mean()), 3), "n": int(k.sum()), "T0": round(float(Y[Y.t == 0].M.mean()), 3), "T2": round(float(Y[Y.t == 2].M.mean()), 3)}
            if w == "MV":
                yd = pd.Series(x).groupby(pd.Series(dd).str[:4].to_numpy()).mean()
                o.update(block_bound=round(block_bound(x, dd, 0.016667, -1), 3), day_bound=round(day_bound(x, dd, 0.016667, -1), 3), years_neg=f"{int((yd < 0).sum())}/{len(yd)}")
            out[w] = o
        log(name, out); return out

    C = R["contrasts"] = {}
    C["orig_year_band"] = contrast("dry", ["y", "band"], name="orig (year × band)")
    C["year_dvq"] = contrast("dry", ["y", "dvq"], name="dry within year × $vol quintile")
    C["liquid_dvq34"] = contrast("dry", ["y"], sub=E.dvq >= 3, name="dry, only top-2 $vol quintiles")
    C["thin_dvq01"] = contrast("dry", ["y"], sub=E.dvq <= 1, name="dry, only bottom-2 $vol quintiles")
    C["drynz_year_dvq"] = contrast("drynz", ["y", "dvq"], name="dry among TRADED minutes, year × $vol q")
    C["zero_year_dvq"] = contrast("zero", ["y", "dvq"], name="zero-minute share, year × $vol q")
    C["basezero_year_dvq"] = contrast("basezero", ["y", "dvq"], name="baseline thinness, year × $vol q")
    json.dump(R, open(f"{H}/LIQ_CHECK.json", "w"), indent=1, default=str)
    log("spearman", R["spearman_dry_vs"]); log("terciles", R["by_tercile"]); log("top-tercile $vol q share", R["dvq_share_in_top_tercile"])


if __name__ == "__main__":
    main()
