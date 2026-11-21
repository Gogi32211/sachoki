"""ZONE_P89_REPEAT_V1 — sealed test (spec.json / SPEC.md). Needs research_out/zone_1m_anatomy/data/zones.parquet (zones.py @ 1da67ded).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/zone_p89_repeat_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold_pp"]; BARS = {"H1": 2.0, "H2": 0.19}; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); n = bk.n; c = bk.c; o = bk.o; D = bk.D; tk = bk.tk
    EL = bk.ok & np.isfinite(M); idx = np.arange(n); sym = bk.B["sym"].to_numpy()
    sid = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n]))
    E = {s: pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (9, 20, 50, 89)}
    cx = {s: (o < E[s]) & (c > E[s]) for s in E}
    P89 = cx[89]; P50 = cx[50] & ~cx[9] & ~cx[20]; cum89 = np.r_[0, np.cumsum(P89)]
    R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
        where close >= 8 and close*avg_vol_20d >= 3e6""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]
    L5 = np.zeros(n, bool); rr = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[rr[rr >= 0]] = True
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * bk.B["avg_vol_20d"].to_numpy(float); dvq = np.full(n, -1)
    for y in np.unique(yrs[EL]):
        g = np.flatnonzero(EL & (yrs == y)); qs = np.quantile(dv[g], [.2, .4, .6, .8]); dvq[g] = np.searchsorted(qs, dv[g], side="right")
    aq = np.full(n, -1); aq[EL] = np.asarray(bk.aq(idx[EL]))
    Z = pd.read_parquet(f"{RO}/zone_1m_anatomy/data/zones.parquet", columns=["zid", "t0", "tm", "lo", "hi", "lab", "bk"])
    end = np.where(Z.bk > 0, Z.bk, Z.tm + 60).to_numpy(); ln = np.maximum(end - Z.tm.to_numpy(), 0)
    rep = np.repeat(np.arange(len(Z)), ln); j = np.repeat(Z.tm.to_numpy(), ln) + (np.arange(ln.sum()) - np.repeat(np.cumsum(ln) - ln, ln))
    zz = pd.DataFrame({"z": rep, "j": j}); zz = zz[zz.j < n]
    j = zz.j.to_numpy(); zr = Z.iloc[zz.z.to_numpy()]
    lo, hi, t0, lab = zr.lo.to_numpy(), zr.hi.to_numpy(), zr.t0.to_numpy(), zr.lab.to_numpy()
    zz["pd"] = np.clip(np.floor((c[j] - lo) / (hi - lo) * 10), 0, 9).astype(int); zz["lab"] = lab
    zz["k"] = cum89[j + 1] - cum89[t0 - 19]; zz["p89"] = P89[j]; zz["p50"] = P50[j]; zz["el"] = EL[j]; zz["l5"] = L5[j]
    zz["cell"] = pd.Series(yrs[j]).str.cat([pd.Series(dvq[j]).astype(str), pd.Series(aq[j]).astype(str), zz.pd.astype(str).reset_index(drop=True)], sep="_").to_numpy()
    zz["up"] = (lab == 1).astype(float) * 100; zz["M"] = M[j]
    zz = zz[zz.el].copy(); log("zone days (eligible)", len(zz), "liquid500", int(zz.l5.sum()))
    q = zz[(sym[zz.j] == "AMD") & (D[zz.j] >= "2026-03-18") & (D[zz.j] <= "2026-04-07") & zz.p89]
    res = {"spec": f"seal {SEAL}", "AMD_parity": [{"d": D[r.j], "k": int(r.k), "pos_decile": int(r.pd), "lab": int(r.lab)} for r in q.itertuples()], "tests": {}, "descriptive": {}}
    log("AMD", res["AMD_parity"])
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(ev, base, col, decide=None):
        """ev/base: frames of zone days; per event: col − mean col of base in the same cell."""
        cm = base.groupby("cell")[col].mean(); ref = ev.cell.map(cm).to_numpy(); keep = np.isfinite(ref) & np.isfinite(ev[col].to_numpy())
        e = ev[keep]; X = e[col].to_numpy() - ref[keep]; jj = e.j.to_numpy()
        T = {"n_events": int(len(ev)), "dropped_no_cell": int((~keep).sum())}
        for w in WIN:
            m = W[w][jj]; x = X[m]; dd = D[jj][m]
            if m.sum() < 20:
                T[w] = {"n": int(m.sum())}; continue
            yd = pd.Series(x).groupby(dd.astype("U4")).mean()
            T[w] = {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(m.sum()), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[jj][m]))),
                    "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)),
                    "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(), "raw_mean": r3(np.nanmean(e[col].to_numpy()[m])),
                    "raw_book60": r3(np.nanmean(bk.R2[jj][m]))}
        return T

    def first_event(df, mask):
        x = df[mask]; return x.loc[x.groupby("z").j.idxmin()] if len(x) else x

    L = zz[zz.l5]; Lab = L[L.lab != 0]
    ev = first_event(L, L.p89 & (L.k >= 3)); evl = ev[ev.lab != 0]
    T1 = contrast(evl, Lab, "up"); T2 = contrast(ev, L[~L.p89], "M")
    v1 = T1["VERIFY"].get("mean"); stop = v1 is None or v1 < FT
    for h, T in (("H1", T1), ("H2", T2)):
        V = T["VERIFY"]; ho = T["HOLDOUT"].get("mean"); bar = BARS[h]
        T["first_test"] = {"VERIFY_H1_lift_pp": v1, "STOP": bool(stop)}
        if stop:
            T["verdict"] = "NULL (first-test STOP)"
        elif V.get("mean") is not None and V["mean"] >= bar and V["block_bound"] > 0 and int(V["years_pos"].split("/")[0]) >= 6 and V["days"] >= 200 \
                and V["tickers"] >= 100 and ho is not None and ho > 0:
            T["verdict"] = "SUPPORTED"
        elif V.get("mean") is not None and V["mean"] >= bar / 2 and V["day_bound"] > 0:
            T["verdict"] = "WEAK"
        else:
            T["verdict"] = "NULL"
        res["tests"][h] = T; save()
        log(h, T["verdict"], {w: {k_: T[w].get(k_) for k_ in ("mean", "median", "n", "days", "block_bound", "day_bound", "years_pos")} for w in WIN})
    DS = res["descriptive"]

    def brief(T):
        return {w: {k_: T[w].get(k_) for k_ in ("mean", "median", "n", "days", "block_bound", "years_pos")} for w in WIN}
    for nm, df, mk in (("P89_k1", L, L.p89 & (L.k == 1)), ("P50_first", L, L.p50), ("P89_k3plus_all_days", L, None)):
        e = (df[df.p89 & (df.k >= 3)] if mk is None else first_event(df, mk))
        DS[nm] = {"H1": brief(contrast(e[e.lab != 0], Lab, "up")), "H2": brief(contrast(e, L[~L.p89], "M"))}; log(nm, DS[nm]); save()
    A = zz; Alab = A[A.lab != 0]; ea = first_event(A, A.p89 & (A.k >= 3))
    DS["full_universe"] = {"H1": brief(contrast(ea[ea.lab != 0], Alab, "up")), "H2": brief(contrast(ea, A[~A.p89], "M"))}; log("full", DS["full_universe"])
    for b, bn in enumerate(("<21", "21-89", ">=89")):
        e = ev[bk.band[ev.j] == b]; DS[f"band_{bn}"] = {"H1": brief(contrast(e[e.lab != 0], Lab, "up")), "H2": brief(contrast(e, L[~L.p89], "M"))}
    save(); log("done", {h: t["verdict"] for h, t in res["tests"].items()})


if __name__ == "__main__":
    main()
