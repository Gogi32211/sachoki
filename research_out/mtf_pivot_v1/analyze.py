"""MTF_PIVOT_V1 step 4 — the laws (descriptive; no seal — the user asked for statistical regularities, not predictions).
Outcome HOLD = the 🛤 law: low side the LL low is not broken in the 120 bars after the event's confirmation bar; high side the HH is
not exceeded. Liquid-500 events (point-in-time top-500 $ volume on the confirmation day), matured only (120 bars available).
(1) GEOMETRY vs MARKET: each event's expected HOLD from the shuffled-bar NULL in the same geometry cell
    (quality × distance-of-conf-close tercile × leg-size tercile, cuts on real MINE) → real − expected by era = the market trace.
(2) LOWER TIMEFRAME at the event: state / turn / extreme-count / extreme-bin categories — share, HOLD %, matched Δ vs the rest inside
    the same geometry cells (real data), by era.
(3) SIGNALS @P (pivot ±) and @C (pivot → confirmation): frequency, HOLD with / without, matched Δ by era; V4 quintiles on the conf day.
Tangible = matched Δ ≥ 3 pp with one sign in MINE 2004-12, VERIFY 2013-21 and 2022-26, BH q ≤ 0.10 (CMH p on MINE), ≥ 100 tickers.
Book60 A2 (market-excess) of every tangible item is reported beside it — description, not a verdict.
usage (repo root): backend/.venv/bin/python research_out/mtf_pivot_v1/analyze.py"""
import json
import os
import time
from math import erf, sqrt

import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__))
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
EVS = ["LL", "HL1", "HL2", "HH", "LH1", "LH2"]
SN = {4: "UP", 8: "DOWN", 5: "EXPAND", 7: "CONTRACT"}
r1 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 1)


def cmh(a, n1, m1, N):
    ok = N > 1
    a, n1, m1, N = a[ok], n1[ok], m1[ok], N[ok]
    E = n1 * m1 / N; V = n1 * (N - n1) * m1 * (N - m1) / (N * N * (N - 1)); v = V.sum()
    if v <= 0:
        return 1.0
    z = (a.sum() - E.sum()) / sqrt(v)
    return 2 * (1 - 0.5 * (1 + erf(abs(z) / sqrt(2))))


def bh(p):
    p = np.asarray(p, float); n = len(p)
    if not n:
        return p
    o = np.argsort(p); qq = np.empty(n)
    r = p[o] * n / (np.arange(n) + 1); qq[o] = np.minimum.accumulate(r[::-1])[::-1]
    return np.minimum(qq, 1.0)


def quality(X):
    e = X.ev.to_numpy(); q = np.zeros(len(X), np.int64)
    m = np.isin(e, ["LL", "HH"]); q[m] = np.minimum(X.num.to_numpy()[m], 3) - 1
    m = np.isin(e, ["HL1", "LH1"]); q[m] = X.s1.to_numpy()[m]
    m = np.isin(e, ["HL2", "LH2"]); q[m] = X.s1.to_numpy()[m] * 2 + X.s2.to_numpy()[m]
    return q


class Cells:
    """geometry cells of one event type: quality (≤ 4) × distance tercile × size tercile × REF distance (fine: MINE 5 % quantiles +
    fixed tail cuts 6…30 ATR); cuts from real MINE. REF distance = conf close to the extreme whose HOLD is measured, in ATR —
    added 2026-12-10: without it LH1/LH2 cells ignored the main geometric driver and 1H-arrow / bottom-Edge effects of
    +10…+30 pp were mostly 'the price is already far below the old high'."""
    def __init__(self, X, mine):
        self.dc = np.nanpercentile(X.dist.to_numpy()[mine], [33.33, 66.67]); self.sc = np.nanpercentile(X["size"].to_numpy()[mine], [33.33, 66.67])
        self.rc = np.unique(np.r_[np.nanpercentile(X.refd.to_numpy()[mine], np.arange(5, 100, 5)), [6, 7, 8, 9, 10, 12, 15, 20, 30]])
        self.nr = len(self.rc) + 1
        self.ns = 4 * 9 * self.nr

    def of(self, X):
        g = quality(X) * 9 + np.digitize(X.dist.to_numpy(), self.dc) * 3 + np.digitize(X["size"].to_numpy(), self.sc)
        return g * self.nr + np.digitize(X.refd.to_numpy(), self.rc)


def window(d):
    return {w: (d >= a) & (d <= b) for w, (a, b) in WIN.items()}


def mtest(strat, ns, y, pres, msk, A2=None):
    """matched Δ (pp) of pres vs not-pres inside the cells, the CMH p, with-n, and the matched A2 difference."""
    a = np.bincount(strat[msk & pres & y], minlength=ns).astype(float); n1 = np.bincount(strat[msk & pres], minlength=ns).astype(float)
    m1 = np.bincount(strat[msk & y], minlength=ns).astype(float); N = np.bincount(strat[msk], minlength=ns).astype(float)
    n0 = N - n1; b0 = m1 - a; okk = (n1 > 0) & (n0 > 0)
    if n1[okk].sum() < 30:
        return None, 1.0, int(n1.sum()), None
    w = n1[okk] / n1[okk].sum()
    d = float((w * (a[okk] / n1[okk] - b0[okk] / n0[okk])).sum() * 100)
    da = None
    if A2 is not None:
        fa = np.isfinite(A2)
        s1 = np.bincount(strat[msk & pres & fa], weights=A2[msk & pres & fa], minlength=ns); c1 = np.bincount(strat[msk & pres & fa], minlength=ns)
        s0 = np.bincount(strat[msk & ~pres & fa], weights=A2[msk & ~pres & fa], minlength=ns); c0 = np.bincount(strat[msk & ~pres & fa], minlength=ns)
        ok2 = (c1 > 0) & (c0 > 0)
        if c1[ok2].sum() >= 30:
            w2 = c1[ok2] / c1[ok2].sum(); da = float((w2 * (s1[ok2] / c1[ok2] - s0[ok2] / c0[ok2])).sum())
    return d, cmh(a, n1, m1, N), int(n1[okk].sum()), da


def test_block(X, y, strat, ns, W, feats, tk):
    """feats: {name: bool array} → list of result dicts (BH across the block)."""
    out = []
    A2 = X.A2.to_numpy(float); dec = W["MINE"] | W["VERIFY"]
    for nm, pres in feats.items():
        if int((pres & W["MINE"]).sum()) < 100:
            continue
        o = {"name": nm, "share_%": r1(pres[dec].mean() * 100), "hold_with_%": r1(y[pres & dec].mean() * 100),
             "hold_without_%": r1(y[~pres & dec].mean() * 100), "tickers": int(len(np.unique(tk[pres & dec])))}
        for w in WIN:
            d, p, n, da = mtest(strat, ns, y, pres, W[w], A2)
            o[w] = r1(d); o[w + "_n"] = n; o[w + "_A2"] = None if da is None else round(da, 2)
            if w == "MINE":
                o["p"] = p
        out.append(o)
    q = bh([o["p"] for o in out])
    for o, qq in zip(out, q):
        o["q"] = round(float(qq), 4); v = [o[w] for w in WIN]
        o["tangible"] = bool(qq <= 0.10 and o["tickers"] >= 100 and
                             (all(x is not None and x >= 3 for x in v) or all(x is not None and x <= -3 for x in v)))
    return out


def ltf_feats(L, pre):
    """categorical LTF features → {name: bool array}."""
    f = {}
    for col in ("st_piv", "st_conf", "st_leg"):
        s = L[f"{pre}_{col}"].to_numpy()
        for code, nm in SN.items():
            f[f"{pre}:{col}={nm}"] = s == code
    t = L[f"{pre}_turn"].to_numpy()
    f[f"{pre}:turn=0"] = t == 0; f[f"{pre}:turn=1"] = t == 1; f[f"{pre}:turn≥2"] = t >= 2
    x = L[f"{pre}_ext_leg"].to_numpy()
    f[f"{pre}:ext_leg=0"] = x == 0; f[f"{pre}:ext_leg=1"] = x == 1; f[f"{pre}:ext_leg=2"] = x == 2; f[f"{pre}:ext_leg≥3"] = x >= 3
    b = L[f"{pre}_ext_bin"].to_numpy(); nb = L[f"{pre}_nb"].to_numpy()
    f[f"{pre}:ext_bin=first"] = (b == 0) & (nb >= 2); f[f"{pre}:ext_bin=last"] = (b == nb - 1) & (nb >= 2)
    tb = L[f"{pre}_turn_bars"].to_numpy()
    if pre in ("1h", "15m", "4h"):
        f[f"{pre}:turn_fast(≤median)"] = (tb >= 0) & (tb <= np.nanmedian(np.where(tb >= 0, tb, np.nan)))
    return f


def geometry_vs_null(R, Nl, W):
    out = {}
    for ev in EVS:
        x = R[R.ev == ev].reset_index(drop=True); z = Nl[Nl.ev == ev].reset_index(drop=True)
        if not len(x) or not len(z):
            continue
        Wx = window(x.d_conf.to_numpy())
        cl = Cells(x, Wx["MINE"]); sx = cl.of(x); sz = cl.of(z)
        ny = np.bincount(sz, weights=z.hold.to_numpy(float), minlength=cl.ns); nn = np.bincount(sz, minlength=cl.ns)
        rate = np.where(nn >= 20, ny / np.maximum(nn, 1), np.nan)
        exp_ = rate[sx]; y = x.hold.to_numpy(float)
        o = {"n_real": int(len(x)), "n_null": int(len(z)), "null_hold_%": r1(z.hold.mean() * 100)}
        for w in WIN:
            m = Wx[w] & np.isfinite(exp_)
            o[w] = {"n": int(m.sum()), "hold_%": r1(y[m].mean() * 100), "geometry_expected_%": r1(exp_[m].mean() * 100),
                    "market_trace_pp": r1((y[m] - exp_[m]).mean() * 100), "A2_mean": r1(x.A2.to_numpy()[m & np.isfinite(x.A2.to_numpy())].mean())}
        # by quality class
        q = quality(x); qz = quality(z); oq = {}
        for k in np.unique(q):
            m = (q == k) & np.isfinite(exp_)
            oq[int(k)] = {w: [r1(y[m & Wx[w]].mean() * 100), r1(exp_[m & Wx[w]].mean() * 100)] for w in WIN}
            oq[int(k)]["null_raw_%"] = r1(z.hold.to_numpy()[qz == k].mean() * 100)
        o["by_quality_[real,geometry]"] = oq
        out[ev] = o
    return out


def main():
    R = {}
    for tf in ("1d", "1w"):
        X = pd.read_parquet(f"{H_}/data/ev_{tf}_real.parquet"); Nl = pd.read_parquet(f"{H_}/data/ev_{tf}_null.parquet")
        L = pd.read_parquet(f"{H_}/data/ltf_{tf}.parquet"); S = pd.read_parquet(f"{H_}/data/sig_{tf}.parquet")
        assert len(L) == len(X) == len(S)
        keep = X.hold.to_numpy() >= 0
        X, L, S = X[keep].reset_index(drop=True), L[keep].reset_index(drop=True), S[keep].reset_index(drop=True)
        Nl = Nl[Nl.hold >= 0].reset_index(drop=True)
        log(tf, "matured liquid events", len(X), X.ev.value_counts().to_dict(), "| null", len(Nl))
        RT = {"geometry_vs_market": geometry_vs_null(X, Nl, None)}
        for ev, o in RT["geometry_vs_market"].items():
            log(tf, ev, "hold real / geometry / trace:", {w: (o[w]["hold_%"], o[w]["geometry_expected_%"], o[w]["market_trace_pp"]) for w in WIN})
        pres_ltf = ["4h", "1h", "15m"] if tf == "1d" else ["d1", "h4"]
        sigcols = [c for c in S.columns if c.endswith(("@P", "@C"))]
        RT["events"] = {}
        for ev in EVS:
            m = (X.ev == ev).to_numpy()
            x = X[m].reset_index(drop=True); l_ = L[m].reset_index(drop=True); s_ = S[m].reset_index(drop=True)
            if len(x) < 500:
                continue
            Wx = window(x.d_conf.to_numpy()); cl = Cells(x, Wx["MINE"]); strat = cl.of(x); y = x.hold.to_numpy() == 1
            tk = x.tk.to_numpy()
            E = {"n": int(len(x)), "hold_%": {w: r1(y[Wx[w]].mean() * 100) for w in WIN}}
            # LTF
            lt = {}
            for pre in pres_ltf:
                if f"{pre}_st_conf" not in l_.columns:
                    continue
                cov = l_[f"{pre}_st_conf"].to_numpy() >= 0
                f = {k: v & cov for k, v in ltf_feats(l_, pre).items()}
                res = test_block(x, y, strat, cl.ns, {w: Wx[w] & cov for w in WIN}, f, tk)
                lt[pre] = {"coverage_%": r1(cov.mean() * 100), "tests": res}
                for o in res:
                    if o["tangible"]:
                        log(tf, ev, "LTF TANGIBLE", o["name"], "share", o["share_%"], "hold", o["hold_with_%"], "vs", o["hold_without_%"],
                            "Δ", o["MINE"], o["VERIFY"], o["HOLDOUT"], "A2", o["MINE_A2"], o["VERIFY_A2"], o["HOLDOUT_A2"])
            E["ltf"] = lt
            # signals
            f = {c: s_[c].to_numpy(bool) for c in sigcols}
            v4 = s_.v4_score.to_numpy(float); fin = np.isfinite(v4)
            if fin[Wx["MINE"]].sum() > 1000:
                cuts = np.nanpercentile(v4[Wx["MINE"] & fin], [20, 40, 60, 80]); qv = np.where(fin, np.digitize(v4, cuts), -1)
                for k in range(5):
                    f[f"V4_score_q{k + 1}"] = qv == k
            res = test_block(x, y, strat, cl.ns, Wx, f, tk)
            E["signals"] = res
            E["signal_frequency_@P_top"] = sorted([(c[:-2], r1(s_[c].mean() * 100)) for c in sigcols if c.endswith("@P")], key=lambda z: -(z[1] or 0))[:20]
            tang = [o for o in res if o["tangible"]]
            for o in sorted(tang, key=lambda o: -min(abs(o[w]) for w in WIN))[:25]:
                log(tf, ev, "SIGNAL TANGIBLE", o["name"], "share", o["share_%"], "hold", o["hold_with_%"], "vs", o["hold_without_%"],
                    "Δ", o["MINE"], o["VERIFY"], o["HOLDOUT"], "A2", o["MINE_A2"], o["VERIFY_A2"], o["HOLDOUT_A2"], "q", o["q"])
            log(tf, ev, "n", len(x), "| LTF tests", sum(len(v["tests"]) for v in lt.values()), "tangible", sum(o["tangible"] for v in lt.values() for o in v["tests"]),
                "| signal tests", len(res), "tangible", len(tang))
            RT["events"][ev] = E
        R[tf] = RT
    json.dump(R, open(f"{H_}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
