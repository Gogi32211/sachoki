"""PIVOT_LTF_V1 stage 1 — descriptive screen on MINE 2004-12 ONLY (2013-21 is kept untouched for the sealed stage).
FAKE = a close back on the other side of the broken swing level P within 5 sessions (up: close ≤ P; down: close ≥ P).
Cells: direction × dist quintile × pullback-depth tercile × back_bars (arrival speed) tercile — the geometry the user asked about.
Also: the arrival-speed effect itself on REAL vs a shuffled-bar NULL (daily, same break detector) — is speed market or geometry?
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/pivot_ltf_v1/screen.py > research_out/pivot_ltf_v1/screen.out"""
import json, os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/swing_laws_mtf"); sys.path.insert(0, H)
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
FE = {"vol_last_hour": 1, "vol_first_hour": -1, "last_hour": 1, "first_hour": -1, "t_extreme": 1, "max_beyond": -1}
ALLF = list(FE) + ["giveback", "retest_hold", "gap_open", "bins_beyond", "vol_cross_bin", "NEXT_first_hour", "NEXT_back_in_box_1h", "NEXT_gap"]


def label(c, E_, rows, P, up):
    k = np.full(len(rows), 99)
    for i in range(len(rows)):
        t = rows[i]
        for j in range(1, 6):
            if t + j >= E_[t]: break
            if (c[t + j] <= P[i]) if up[i] else (c[t + j] >= P[i]):
                k[i] = j; break
    return k


def main():
    from book2 import Book21
    import run_null as RN
    from events import breaks
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; E_ = bk.ends_of
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c))
    idx = np.arange(n); g = idx + 20 < E_
    h20 = np.full(n, np.nan); h20[g] = (c[idx[g] + 20] / o[idx[g] + 1] - 1) * 100; h20[~bk.ok] = np.nan
    dv = c * bk.B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    m_ = L500 & np.isfinite(h20); MK = pd.Series(h20[m_]).groupby(D[m_]).mean().reindex(D).to_numpy()
    X = pd.read_parquet(f"{H}/data/events.parquet")
    X = X[(X.d <= "2012-12-31")].reset_index(drop=True)                    # MINE only
    r = X.row.to_numpy(np.int64)
    X["k"] = label(c, E_, r, X.P.to_numpy(), X.up.to_numpy()); X["fake"] = (X.k <= 5).astype(float)
    X["SM"] = np.where(X.up, 1, -1) * (h20[r] - MK[r])
    cuts = {"dist": np.nanpercentile(X.dist, [20, 40, 60, 80]), "depth": np.nanpercentile(X.depth, [33.3, 66.7]), "back": np.nanpercentile(X.back_bars, [33.3, 66.7])}
    X["cell"] = (X.up.astype(int) * 1000 + np.digitize(X.dist, cuts["dist"]) * 100 + np.digitize(X.depth, cuts["depth"]) * 10 + np.digitize(X.back_bars, cuts["back"]))
    log("MINE breaks", len(X), "| fake % up / down", round(X[X.up].fake.mean() * 100, 1), round(X[~X.up].fake.mean() * 100, 1), "| cuts", {k: v.round(2).tolist() for k, v in cuts.items()})
    # ── the speed / geometry question: REAL vs shuffled NULL (daily, same detector) ──
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    oN, hN, lN, cN, _ = RN.shuffle_series(o, h, l, c, bk.B.volume.to_numpy(float), starts, ends, 20261210)
    t_, up_, P_, p_, x_ = breaks(hN, lN, cN, starts, ends)
    N = pd.DataFrame({"row": t_, "up": up_.astype(bool), "P": P_, "piv": p_, "ext": x_})
    N = N[L500[N.row.to_numpy()] & (D[N.row.to_numpy()] <= "2012-12-31")].reset_index(drop=True)
    N["back_bars"] = N.row - N.ext; N["k"] = label(cN, E_, N.row.to_numpy(np.int64), N.P.to_numpy(), N.up.to_numpy()); N["fake"] = (N.k <= 5).astype(float)
    out = {"n": int(len(X)), "speed_real_vs_null": {}}
    for side, u in (("up", True), ("down", False)):
        R_ = X[X.up == u]; N_ = N[N.up == u]
        qb = np.nanpercentile(R_.back_bars, [33.3, 66.7])
        rr = R_.groupby(np.digitize(R_.back_bars, qb)).fake.mean().mul(100).round(1).to_dict()
        nn = N_.groupby(np.digitize(N_.back_bars, qb)).fake.mean().mul(100).round(1).to_dict()
        out["speed_real_vs_null"][side] = {"back_bars_cuts": qb.tolist(), "real_fake_%_by_tercile(fast→slow)": rr, "null_fake_%": nn}
        log(f"speed {side}: fake % by arrival tercile (fast→slow) real {rr} | null {nn} | cuts {qb.round(1).tolist()}")
    # ── 15m features within geometry cells ──
    Z0 = X[(X.nbins >= 20) & (np.abs(np.log(X.basis)) < 0.02)].copy()
    log("MINE breaks with 15m", len(Z0))
    def wdiff(Z, q, hi, lo, y="fake"):
        g = Z[Z[q].isin([hi, lo])].groupby(["cell", q])[y].agg(["mean", "size"]).unstack(q).dropna()
        if g.empty: return np.nan
        w = np.minimum(g[("size", hi)], g[("size", lo)]); return float(((g[("mean", hi)] - g[("mean", lo)]) * w).sum() / w.sum())
    res = {}
    for side, u in (("up (HH)", True), ("down (LL)", False)):
        S = Z0[Z0.up == u]; res[side] = {}
        for f in ALLF:
            Z = S[np.isfinite(S[f])].copy()
            if Z[f].nunique() <= 2: Z["q"] = Z[f].astype(int); lo, hi = 0, 1
            else:
                Z["q"] = Z.groupby("cell")[f].transform(lambda x: pd.qcut(x.rank(method="first"), 3, labels=False) if len(x) >= 9 else np.nan); lo, hi = 0, 2
            Z = Z[Z.q.isin([lo, hi])]
            d = wdiff(Z, "q", hi, lo); eras = {e: wdiff(Z[(Z.d >= a) & (Z.d <= b)], "q", hi, lo) for e, (a, b) in {"04-08": ("2004", "2008-12-31"), "09-12": ("2009", "2012-12-31")}.items()}
            res[side][f] = {"pp": round(d * 100, 1), "eras": {k: round(v * 100, 1) for k, v in eras.items()}, "n": int(len(Z))}
            log(f"{side:9s} {f:20s} hi−lo fake {d*100:+6.1f} pp | eras {res[side][f]['eras']} | n {len(Z)}")
        z = sum(sg * S.groupby("cell")[f].transform(lambda x: (x - x.mean()) / (x.std() + 1e-12)) for f, sg in FE.items())
        S = S.assign(late=z); S = S[S.late.notna()]
        S["q5"] = S.groupby("cell").late.transform(lambda x: pd.qcut(x.rank(method="first"), 5, labels=False) if len(x) >= 15 else np.nan)
        t5 = S.groupby("q5").agg(fake=("fake", "mean"), SM=("SM", "mean"), n=("fake", "size"))
        eras5 = {e: (S[(S.d >= a) & (S.d <= b)].groupby("q5").fake.mean() * 100).round(1).to_dict() for e, (a, b) in {"04-08": ("2004", "2008-12-31"), "09-12": ("2009", "2012-12-31")}.items()}
        res[side]["late_score"] = {"fake_%": (t5.fake * 100).round(1).to_dict(), "SM": t5.SM.round(3).to_dict(), "n": t5.n.astype(int).to_dict(), "eras": eras5}
        log(f"{side} late_score Q1→Q5 fake % {res[side]['late_score']['fake_%']} | eras {eras5} | exit-direction excess {res[side]['late_score']['SM']}")
    out["features"] = res
    json.dump(out, open(f"{H}/screen_MINE.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
