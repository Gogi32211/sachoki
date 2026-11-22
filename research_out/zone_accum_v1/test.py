"""ZONE_ACCUM_V1 — sealed test (spec.json / SPEC.md). Features from features.py (data/events.parquet, data/zones_type.parquet), contract CONTRACT.json.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/zone_accum_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; CON = json.load(open(f"{H}/CONTRACT.json"))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first="2003-09-10", last=WIN["HOLDOUT"][1]); n = bk.n; c = bk.c; h = bk.h; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); av = bk.B["avg_vol_20d"].to_numpy(float); tk = np.asarray(bk.tk)
    E = pd.read_parquet(f"{H}/data/events.parquet")
    j = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D])).reindex(pd.MultiIndex.from_arrays([E.tk.to_numpy(), E.d.to_numpy()])).to_numpy()
    E["j"] = j; E = E[np.isfinite(E.j)].copy(); E["j"] = E.j.astype(np.int64); E = E[EL[E.j.to_numpy()]].copy(); j = E.j.to_numpy()
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; anyw = W["MINE"][j] | W["VERIFY"][j] | W["HOLDOUT"][j]; E = E[anyw].copy(); j = E.j.to_numpy()
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL]):
        g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    Lc = np.quantile(E.L, [1 / 3, 2 / 3]); Lt = np.searchsorted(Lc, E.L.to_numpy(), side="right")
    E["yr"] = yrs[j]; E["M"] = M[j]; E["raw60"] = bk.R2[j]; E["band"] = np.asarray(bk.band)[j]
    E["cell"] = pd.Series(yrs[j]).str.cat([pd.Series(np.asarray(bk.band)[j]).astype(str), pd.Series(np.asarray(bk.aq(j))).astype(str),
                                           pd.Series(dvq[j]).astype(str), pd.Series(Lt).astype(str)], sep="_").to_numpy()
    E["x"] = E.M - E.groupby("cell").M.transform("mean")
    # move size: max high within 60 bars after entry (next open)
    ends = bk.ends_of; o = bk.o; mr = np.full(len(j), np.nan)
    for i, t in enumerate(j):
        e_ = min(t + 61, ends[t])
        if t + 1 < e_:
            mr[i] = (h[t + 1:e_].max() / o[t + 1] - 1) * 100
    E["runup60"] = mr
    rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False).to_numpy(); E["l500"] = rk[j] <= 500
    for f in ("RELVOL", "NETACC", "TURN"):
        E[f"q_{f}"] = E.groupby("yr")[f].transform(lambda s: pd.qcut(s.rank(method="first"), 5, labels=False) if s.notna().sum() >= 5 else np.nan)
    res = {"spec": f"seal {SEAL}", "L_terciles": Lc.tolist(), "n_events": int(len(E)), "type_counts": E.TYPE.value_counts().to_dict(), "contract": {k: v for k, v in CON.items() if k != "split_misses_sample"}, "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def contrast(G1, G0, side, alpha):
        T = {}
        for w in WIN:
            a = G1 & W[w][E.j.to_numpy()]; b = G0 & W[w][E.j.to_numpy()]
            if a.sum() < 20 or b.sum() < 20:
                T[w] = {"n1": int(a.sum()), "n0": int(b.sum())}; continue
            x1 = E.x[a].to_numpy(); x0 = E.x[b].to_numpy(); N = len(x1) + len(x0)
            z = np.r_[x1 * N / len(x1), -x0 * N / len(x0)]; dd = np.r_[E.d[a].to_numpy(), E.d[b].to_numpy()]
            Dm = x1.mean() - x0.mean(); s = side if side else (1 if Dm >= 0 else -1); al = alpha if side else alpha / 2
            o_ = np.argsort(-np.abs(E.M[a].to_numpy())); x1d = x1[o_[3:]]
            yd = {y: float(E.x[a & (E.yr == y)].mean() - E.x[b & (E.yr == y)].mean()) for y in sorted(set(E.yr[a]))}
            T[w] = {"D": r3(Dm), "side": s, "median1": r3(np.median(x1)), "median0": r3(np.median(x0)), "n1": int(len(x1)), "n0": int(len(x0)),
                    "days1": int(E.d[a].nunique()), "tickers1": int(E.tk[a].nunique()),
                    "block_bound": r3(block_bound(z, dd, al, s)), "day_bound": r3(day_bound(z, dd, al, s)), "drop_top3_D": r3(x1d.mean() - x0.mean()),
                    "years_sign": f"{sum(1 for v in yd.values() if np.isfinite(v) and np.sign(v) == s)}/{len(yd)}", "years": {k: r3(v) for k, v in yd.items()},
                    "raw60_1": r3(np.nanmean(E.raw60[a])), "raw60_0": r3(np.nanmean(E.raw60[b])), "runup60_med_1": r3(np.nanmedian(E.runup60[a])),
                    "runup60_med_0": r3(np.nanmedian(E.runup60[b])), "P_raw60_ge30_1": r3((E.raw60[a] >= 30).mean() * 100), "P_raw60_ge30_0": r3((E.raw60[b] >= 30).mean() * 100)}
        return T

    def quint(f):
        out = {}
        for w in WIN:
            m = W[w][E.j.to_numpy()] & E[f"q_{f}"].notna()
            out[w] = {int(q): {"n": int(len(g)), "x": r3(g.x.mean()), "x_med": r3(g.x.median()), "raw60": r3(g.raw60.mean()), "runup60_med": r3(g.runup60.median()),
                               "P30": r3((g.raw60 >= 30).mean() * 100)} for q, g in E[m].groupby(f"q_{f}")}
        return out

    def verdict(T, mono=None):
        V = T["VERIFY"]
        if "D" not in V:
            return "NULL (too few)"
        s = V["side"]; yp = int(V["years_sign"].split("/")[0])
        sup = (s * V["D"] >= 0.5 and s * V["block_bound"] > 0 and s * (V["median1"] - V["median0"]) > 0 and s * V["drop_top3_D"] > 0 and yp >= 6
               and V["days1"] >= 60 and V["tickers1"] >= 50 and (mono is None or mono))
        return "SUPPORTED" if sup else "WEAK" if s * V["D"] >= 0.19 and s * V["day_bound"] > 0 else "NULL"

    gate = bool(CON["gate_split_ge_0.90"] is True or CON["gate_split_ge_0.90"] == "True") and bool(CON["gate_TURN_cov_ge_0.80"])
    for hh in ("H1", "H5"):
        if not gate:
            res["tests"][hh] = {"verdict": "NULL (data contract FAIL — not read)", "split_agree_rate": CON["split_agree_rate"], "TURN_cov_VERIFY": CON["TURN_coverage_VERIFY_all_events"]}
    vm = W["VERIFY"][E.j.to_numpy()]
    rho = float(E[vm][["TURN", "RELVOL"]].corr(method="spearman").iloc[0, 1]) if gate else None; res["rho_TURN_RELVOL_VERIFY"] = r3(rho) if rho is not None else None
    hyps = [("H2", "RELVOL"), ("H3", "NETACC")] + ([("H1", "TURN")] if gate else [])
    for hh, f in hyps:
        q = E[f"q_{f}"]; T = contrast((q == 4).to_numpy(), (q == 0).to_numpy(), +1, ALPHA); Q = quint(f); T["quintiles"] = Q
        mono = all(Q["VERIFY"].get(k, {}).get("x") is not None for k in (0, 2, 4)) and Q["VERIFY"][0]["x"] < Q["VERIFY"][2]["x"] < Q["VERIFY"][4]["x"]
        v = T["VERIFY"].get("D"); stop = v is None or v < FT
        if hh == "H2" and rho is not None and rho > 0.8:
            T["verdict"] = "REDUNDANT with H1 (rho > 0.8) — not read"
        else:
            T["verdict"] = "NULL (first-test STOP)" if stop else verdict(T, mono)
        T["monotone_VERIFY"] = mono; res["tests"][hh] = T; save(); log(hh, T["verdict"], {w: {k: T[w].get(k) for k in ("D", "n1", "block_bound", "day_bound", "years_sign")} for w in WIN})
    ty = E.TYPE.to_numpy(); T4 = contrast(ty == "ACC", ty == "REACC", 0, ALPHA); v = T4["VERIFY"].get("D")
    T4["verdict"] = "NULL (first-test STOP)" if v is None or abs(v) < FT else verdict(T4); res["tests"]["H4"] = T4; save()
    log("H4", T4["verdict"], {w: {k: T4[w].get(k) for k in ("D", "n1", "n0", "block_bound", "day_bound", "years_sign")} for w in WIN})
    DS = res["descriptive"]
    for t in ("ACC", "REACC", "OTHER", "NA"):
        DS[f"type_{t}_vs_all"] = {w: {k: v for k, v in contrast(ty == t, ty != t, +1, 0.05)[w].items() if k in ("D", "n1", "median1", "years_sign", "raw60_1", "runup60_med_1", "P_raw60_ge30_1")} for w in WIN}
    for f in ("RELVOL", "NETACC"):
        for t in ("ACC", "REACC"):
            q = E[f"q_{f}"]; DS[f"{f}_Q5-Q1_within_{t}"] = {w: {k: v for k, v in contrast(((q == 4) & (ty == t)).to_numpy(), ((q == 0) & (ty == t)).to_numpy(), +1, 0.05)[w].items()
                                                              if k in ("D", "n1", "n0", "block_bound", "years_sign")} for w in WIN}
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        bb = (E.band == b).to_numpy(); DS[f"H4_band_{bn}"] = {w: {k: v for k, v in contrast((ty == "ACC") & bb, (ty == "REACC") & bb, 0, 0.05)[w].items() if k in ("D", "n1", "n0", "block_bound", "years_sign")} for w in WIN}
    l5 = E.l500.to_numpy(); DS["H4_liquid500"] = {w: {k: v for k, v in contrast((ty == "ACC") & l5, (ty == "REACC") & l5, 0, 0.05)[w].items() if k in ("D", "n1", "n0", "block_bound", "years_sign")} for w in WIN}
    acc = ty == "ACC"
    for lo_, hi_ in ((0.2, 0.4), (0.4, 0.6), (0.6, 1.01)):
        m = (E.dd >= lo_) & (E.dd < hi_) & (E.TYPE != "NA"); DS[f"depth_{lo_}-{hi_}_vs_all"] = {w: {k: v for k, v in contrast(m.to_numpy(), ~m.to_numpy(), +1, 0.05)[w].items() if k in ("D", "n1", "years_sign", "runup60_med_1")} for w in WIN}
    for lo_, hi_ in ((60, 120), (120, 250)):
        m = acc & (E.dlen >= lo_).to_numpy() & (E.dlen < hi_).to_numpy(); DS[f"ACC_declinelen_{lo_}-{hi_}_vs_REACC"] = {w: {k: v for k, v in contrast(m, ty == "REACC", 0, 0.05)[w].items() if k in ("D", "n1", "years_sign")} for w in WIN}
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
