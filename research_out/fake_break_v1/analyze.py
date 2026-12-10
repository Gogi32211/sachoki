"""FAKE_BREAK_V1 — analysis (descriptive). Reads data/exits_real.parquet + data/exits_null.parquet (features.py).
(1) how often a ▭ break is FAKE (close back inside in 1 · 2-3 · 4-5 bars), real vs the shuffled-bar null, by era and direction;
(2) after the re-entry: OPP (opposite edge before the fake's extreme), OPPX (an opposite exit), MFE20 / MAE20 (ATR), RET20 (% toward the
    opposite side) — real vs null in the same geometry cell (k class × box height tercile × break-distance tercile × re-entry
    position tercile) = the market trace beyond random-walk geometry;
(3) the same clock for all breaks (from bar t+5): OPP5 / OPPX5, fake vs held;
(4) what separates big opposite moves among fakes: k, distance, how far the fake went, break / re-entry volume, box height / length,
    re-entry position, marked, price band — top vs bottom tercile inside k × direction cells, by era (MINE 2004-12, VERIFY 2013-21,
    2022-26); "tangible" = ≥ 3 pp same sign in all three;
(5) Book60 A2 (market-excess, long) at the re-entry bar — failed breakdowns (→ up?) and failed breakouts (→ down?) vs held breaks.
usage (repo root): backend/.venv/bin/python research_out/fake_break_v1/analyze.py"""
import json
import os

import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__))
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
r1 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 1)
r2 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 2)


def kclass(k):
    return np.select([k == 1, (k >= 2) & (k <= 3), (k >= 4) & (k <= 5)], [1, 2, 3], 0)        # 0 = held


def win(d):
    return {w: (d >= a) & (d <= b) for w, (a, b) in WIN.items()}


def rate(x, m):
    v = x[m]; v = v[v >= -1]
    return r1((v == 1).mean() * 100) if len(v) >= 30 else None


class Cells:
    def __init__(self, X, mine):
        self.c = {f: np.nanpercentile(X[f].to_numpy()[mine], [33.33, 66.67]) for f in ("hpct", "dist", "pos_r")}

    def of(self, X):
        kc = kclass(X.k.to_numpy())
        return (((kc * 2 + X.up.to_numpy().astype(int)) * 3 + np.digitize(X.hpct.to_numpy(), self.c["hpct"])) * 3
                + np.digitize(X.dist.to_numpy(), self.c["dist"])) * 3 + np.digitize(np.nan_to_num(X.pos_r.to_numpy(), nan=0.5), self.c["pos_r"])


def expected(Xr, Xn, cells, col, mature):
    """null rate of col == 1 (or the null mean for continuous col) in the same cell → per real event."""
    sn = cells.of(Xn); vn = Xn[col].to_numpy(float); okn = mature(vn)
    ns = int(max(sn.max(), cells.of(Xr).max()) + 1)
    if col in ("opp", "oppx", "opp5", "oppx5"):
        num = np.bincount(sn[okn], weights=(vn[okn] == 1).astype(float), minlength=ns)
    else:
        num = np.bincount(sn[okn], weights=vn[okn], minlength=ns)
    den = np.bincount(sn[okn], minlength=ns)
    r = np.where(den >= 20, num / np.maximum(den, 1), np.nan)
    return r[cells.of(Xr)]


def main():
    R = {}
    sfx = os.environ.get("SFX", "")
    X = pd.read_parquet(f"{H}/data/exits_real{sfx}.parquet"); N = pd.read_parquet(f"{H}/data/exits_null{sfx}.parquet")
    for D in (X, N):
        D["kc"] = kclass(D.k.to_numpy())
    W = win(X.d.to_numpy()); Wn = win(N.d.to_numpy())
    R["n"] = {"real": int(len(X)), "null": int(len(N)), "real_marked_share": r1(X.marked.mean() * 100)}
    # (1) frequency of fakes
    fr = {}
    for nm, D, WW in (("real", X, W), ("null", N, Wn)):
        o = {}
        for w in WIN:
            for up in (True, False):
                m = WW[w] & (D.up.to_numpy() == up)
                o[f"{w}_{'up' if up else 'down'}"] = {"n": int(m.sum()), **{lab: r1((D.kc.to_numpy()[m] == c).mean() * 100)
                                                                         for c, lab in ((1, "k1_%"), (2, "k2-3_%"), (3, "k4-5_%"), (0, "held_%"))}}
        fr[nm] = o
    R["fake_frequency"] = fr
    print("FAKE FREQUENCY real:", json.dumps(fr["real"], ensure_ascii=False)); print("FAKE FREQUENCY null:", json.dumps(fr["null"], ensure_ascii=False))
    # (2) after re-entry, real vs null, geometry-matched
    F = X[X.kc > 0].reset_index(drop=True); Fn = N[N.kc > 0].reset_index(drop=True)
    Wf = win(F.d.to_numpy())
    cells = Cells(F, Wf["MINE"])
    out2 = {}
    for col in ("opp", "oppx", "mfe20", "mae20", "ret20"):
        is_bin = col in ("opp", "oppx")
        mature = (lambda v: v >= -1) if is_bin else (lambda v: np.isfinite(v))
        ex = expected(F, Fn, cells, col, mature)
        v = F[col].to_numpy(float); ok = mature(v) & np.isfinite(ex)
        yv = (v == 1).astype(float) if is_bin else v
        o = {}
        for w in WIN:
            for up in (True, False):
                for kc in (0, 1, 2, 3):
                    m = Wf[w] & ok & (F.up.to_numpy() == up) & ((F.kc.to_numpy() == kc) if kc else True)
                    if m.sum() < 30:
                        continue
                    sc = 100 if is_bin else 1
                    o[f"{w}_{'up' if up else 'down'}_k{['all', '1', '2-3', '4-5'][kc]}"] = {
                        "n": int(m.sum()), "real": r2(yv[m].mean() * sc), "geometry": r2(ex[m].mean() * sc),
                        "trace": r2((yv[m] - ex[m]).mean() * sc), **({"median": r2(np.median(v[m]))} if not is_bin else {})}
        out2[col] = o
        print(col, {k: (z["real"], z["geometry"], z["trace"], z["n"]) for k, z in o.items() if k.endswith("_kall")})
    R["after_reentry_real_vs_geometry"] = out2
    # (3) same clock t+5: fake vs held
    o3 = {}
    for nm, D, WW in (("real", X, W), ("null", N, Wn)):
        o = {}
        for w in WIN:
            for up in (True, False):
                m = WW[w] & (D.up.to_numpy() == up)
                o[f"{w}_{'up' if up else 'down'}"] = {"fake_opp5_%": rate(D.opp5.to_numpy(), m & (D.kc.to_numpy() > 0)),
                                                     "held_opp5_%": rate(D.opp5.to_numpy(), m & (D.kc.to_numpy() == 0)),
                                                     "fake_oppx5_%": rate(D.oppx5.to_numpy(), m & (D.kc.to_numpy() > 0)),
                                                     "held_oppx5_%": rate(D.oppx5.to_numpy(), m & (D.kc.to_numpy() == 0))}
        o3[nm] = o
    R["same_clock_fake_vs_held"] = o3
    print("SAME CLOCK real:", json.dumps(o3["real"], ensure_ascii=False)); print("SAME CLOCK null:", json.dumps(o3["null"], ensure_ascii=False))
    # (4) separators among real fakes (OPP and MFE20), inside k × direction cells
    F["band"] = np.select([F.close < 21, F.close < 89], [0, 1], 2)
    base_cell = F.kc.to_numpy() * 2 + F.up.to_numpy().astype(int)
    feats = ["dist", "ext", "volr_t", "volr_r", "hpct", "blen", "pos_r"]
    sep = {}
    oppv = F.opp.to_numpy(); okb = oppv >= -1; y = (oppv == 1).astype(float); mfe = F.mfe20.to_numpy(float)
    for f in feats + ["marked", "band", "kc"]:
        xv = F[f].to_numpy(float)
        if f in ("marked",):
            grp = xv.astype(int); hi, lo = 1, 0
        elif f == "band":
            grp = xv.astype(int); hi, lo = 2, 0
        elif f == "kc":
            grp = xv.astype(int); hi, lo = 3, 1
        else:
            cut = np.nanpercentile(xv[Wf["MINE"] & np.isfinite(xv)], [33.33, 66.67]); grp = np.where(np.isfinite(xv), np.digitize(xv, cut), -1); hi, lo = 2, 0
        o = {"cuts": None if f in ("marked", "band", "kc") else [r2(z) for z in cut]}
        for w in WIN:
            res = {}
            for up in (True, False):
                m = Wf[w] & (F.up.to_numpy() == up)
                res["up" if up else "down"] = {"opp_%_by_group": {int(g): r1(y[m & okb & (grp == g)].mean() * 100) for g in sorted(set(grp[m].tolist()) - {-1})},
                                               "mfe20_median_by_group": {int(g): r2(np.nanmedian(mfe[m & (grp == g)])) for g in sorted(set(grp[m].tolist()) - {-1})}}
            # matched Δ hi vs lo inside the k × direction cells (OPP)
            m = Wf[w] & okb & np.isin(grp, (hi, lo))
            d_ = 0.0; wt = 0
            if f != "kc":
                for cval in np.unique(base_cell[m]):
                    mm = m & (base_cell == cval); a = mm & (grp == hi); b = mm & (grp == lo)
                    if a.sum() >= 20 and b.sum() >= 20:
                        d_ += a.sum() * (y[a].mean() - y[b].mean()); wt += a.sum()
                res["matched_hi_minus_lo_pp"] = r1(d_ / wt * 100) if wt else None
            o[w] = res
        if f != "kc":
            v = [o[w].get("matched_hi_minus_lo_pp") for w in WIN]
            o["tangible"] = bool(all(z is not None and z >= 3 for z in v) or all(z is not None and z <= -3 for z in v))
        sep[f] = o
        print("SEPARATOR", f, {w: o[w].get("matched_hi_minus_lo_pp") for w in WIN}, "tangible", o.get("tangible"))
    R["separators_opp"] = sep
    # (4b) the same separators on the NULL fakes (same real-MINE cuts): a separator is a market trace only beyond geometry
    Fn = N[N.kc > 0].reset_index(drop=True); Wfn = win(Fn.d.to_numpy())
    yn = (Fn.opp.to_numpy() == 1).astype(float); okn = Fn.opp.to_numpy() >= -1; base_n = Fn.kc.to_numpy() * 2 + Fn.up.to_numpy().astype(int)
    for f in feats:
        if sep[f]["cuts"] is None or f == "pos_r":
            continue
        cut = np.asarray(sep[f]["cuts"], float); xv = Fn[f].to_numpy(float); grp = np.where(np.isfinite(xv), np.digitize(xv, cut), -1)
        o = {}
        for w in WIN:
            m = Wfn[w] & okn & np.isin(grp, (0, 2)); d_ = 0.0; wt = 0
            for cval in np.unique(base_n[m]):
                mm = m & (base_n == cval); a = mm & (grp == 2); b = mm & (grp == 0)
                if a.sum() >= 20 and b.sum() >= 20:
                    d_ += a.sum() * (yn[a].mean() - yn[b].mean()); wt += a.sum()
            o[w] = r1(d_ / wt * 100) if wt else None
        tr = {w: (None if sep[f][w].get("matched_hi_minus_lo_pp") is None or o[w] is None else r1(sep[f][w]["matched_hi_minus_lo_pp"] - o[w])) for w in WIN}
        sep[f]["null_matched_hi_minus_lo_pp"] = o; sep[f]["trace_pp"] = tr
        sep[f]["trace_tangible"] = bool(all(z is not None and z >= 3 for z in tr.values()) or all(z is not None and z <= -3 for z in tr.values()))
        print("SEPARATOR vs NULL", f, "real", {w: sep[f][w].get("matched_hi_minus_lo_pp") for w in WIN}, "null", o, "trace", tr, "tangible", sep[f]["trace_tangible"])
    # (4c) break-bar volume (volr_t) by direction: OPP real vs null (top vs bottom tercile) and A2 at re-entry
    cut = np.asarray(sep["volr_t"]["cuts"], float); o4 = {}
    for nm, D_, WW in (("real", F, Wf), ("null", Fn, Wfn)):
        g = np.digitize(D_.volr_t.to_numpy(float), cut); yy = D_.opp.to_numpy(); ok_ = yy >= -1
        for up in (True, False):
            for w in WIN:
                m = WW[w] & (D_.up.to_numpy() == up)
                k_ = f"{nm}_{w}_{'up' if up else 'down'}"
                o4[k_] = {"opp_hi_%": r1((yy[m & ok_ & (g == 2)] == 1).mean() * 100), "opp_lo_%": r1((yy[m & ok_ & (g == 0)] == 1).mean() * 100), "n_hi": int((m & ok_ & (g == 2)).sum())}
                if nm == "real":
                    a = D_.A2_r.to_numpy(float); o4[k_].update({"A2_hi": r2(np.nanmean(a[m & (g == 2)])), "A2_lo": r2(np.nanmean(a[m & (g == 0)]))})
    R["break_volume_by_direction"] = o4
    print("BREAK VOLUME:", json.dumps(o4, ensure_ascii=False))
    # (5) A2 at the re-entry bar vs held breaks (A2 at t+5)
    o5 = {}
    for w in WIN:
        for up in (True, False):
            m = W[w] & (X.up.to_numpy() == up)
            fk = m & (X.kc.to_numpy() > 0); hd = m & (X.kc.to_numpy() == 0)
            a_f = X.A2_r.to_numpy(float)[fk]; a_h = X.A2_t5.to_numpy(float)[hd]
            o5[f"{w}_{'up' if up else 'down'}"] = {"fake_A2_mean": r2(np.nanmean(a_f)), "fake_A2_median": r2(np.nanmedian(a_f)), "fake_n": int(np.isfinite(a_f).sum()),
                                                  "held_A2_mean": r2(np.nanmean(a_h)), "held_A2_median": r2(np.nanmedian(a_h)), "held_n": int(np.isfinite(a_h).sum()),
                                                  "fake_by_k": {lab: r2(np.nanmean(X.A2_r.to_numpy(float)[m & (X.kc.to_numpy() == c)])) for c, lab in ((1, "k1"), (2, "k2-3"), (3, "k4-5"))}}
    R["A2"] = o5
    print("A2:", json.dumps(o5, ensure_ascii=False))
    json.dump(R, open(f"{H}/RESULT{sfx}.json", "w"), indent=1, ensure_ascii=False, default=str)
    print("done")


if __name__ == "__main__":
    main()
