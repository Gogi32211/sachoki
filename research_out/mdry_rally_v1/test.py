"""MDRY_RALLY_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/mdry_rally_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from multiprocessing import Pool  # noqa: E402
from book2 import Book21, verdict_v3, block_bound, day_bound  # noqa: E402
import detect as DT, m1 as M1  # noqa: E401,E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = -0.19; SIDE = -1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D; n = bk.n
    EL = bk.ok & np.isfinite(M)
    v = bk.B["volume"].to_numpy(float); sym = bk.B["sym"].to_numpy()
    starts = np.r_[bk.starts, n]

    def scan(**kw):
        de = np.zeros(n, bool); we = np.zeros(n, bool); rv = np.full(n, np.nan)
        for s, e in zip(starts[:-1], starts[1:]):
            if e - s < 30:
                continue
            a, b, r, _ = DT.run(bk.h[s:e].astype(float), bk.c[s:e].astype(float), v[s:e], **kw)
            de[s:e] = a; we[s:e] = b; rv[s:e] = r
        return de, we, rv

    DRY, WET, RV5 = scan(); ALLR, _, _ = scan(dry_x=1e18)
    log("detected (all bars)", {"DRY": int(DRY.sum()), "WET": int(WET.sum()), "RALLY_EP": int(ALLR.sum())})
    idx = np.arange(n); W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; MV = W["MINE"] | W["VERIFY"]

    def wstat(rr):
        rr = np.asarray(rr, np.int64)
        if len(rr) < 20:
            return {"n": int(len(rr))}
        x = M[rr]
        return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(x.mean()), "M_median": r3(np.median(x)),
                "raw": r3(bk.R2[rr].mean()), "raw_median": r3(np.median(bk.R2[rr])), "up": r3((bk.R2[rr] > 0).mean() * 100), "A2": r3(np.nanmean(bk.A2[rr]))}

    res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    # ---------------- H1
    T = {"arm": "DRY", "side": SIDE}
    for w in WIN:
        T[w] = wstat(idx[DRY & EL & W[w]])
    ev = idx[DRY & EL & MV]; V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, SIDE, a2=bk.A2[ev]); T["v3_2004_21"] = V
    yr = pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean(); T["years_neg"] = f"{int((yr < 0).sum())}/{len(yr)}"; T["years"] = yr.round(3).to_dict()
    mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm > FT)}
    halves = all(T[w].get("M") is not None and T[w]["M"] < 0 for w in ("MINE", "VERIFY")); bv = V["verdict"].split(" ")[0]
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and (yr < 0).sum() >= 12 else
                    "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    res["tests"]["H1"] = T; save()
    log("H1", T["verdict"], {w: T[w].get("M") for w in WIN}, "pooled", V.get("mkt_mean"), "bb", V.get("block_bound"), T["years_neg"], "n", V.get("n"))

    def diff_test(name, arm_rows, ref_rows, key_fn):
        """per arm event: M − mean M of ref events in the same cell; side −."""
        ck = pd.Series(M[ref_rows]).groupby(key_fn(ref_rows)).mean()
        ref = ck.reindex(pd.MultiIndex.from_arrays(key_fn(arm_rows))).to_numpy()
        keep = np.isfinite(ref); ar = arm_rows[keep]; X = M[ar] - ref[keep]
        T = {"arm": name, "side": SIDE, "dropped_no_cell": int((~keep).sum()), "kept": int(keep.sum())}
        for w in WIN:
            m_ = W[w][ar]; T[w] = {"delta": r3(X[m_].mean()) if m_.sum() >= 20 else None, "n": int(m_.sum())}
        m_ = MV[ar]; x, dd = X[m_], D[ar][m_]
        if len(x) < 20:
            T["verdict"] = "NULL (too few)"; return T
        dl = float(x.mean()); bb = block_bound(x, dd, ALPHA, SIDE); db = day_bound(x, dd, ALPHA, SIDE)
        yd = pd.Series(x).groupby(dd.astype("U4")).mean()
        T["pooled_2004_21"] = P = {"delta": r3(dl), "delta_median": r3(np.median(x)), "block_bound": r3(bb), "day_bound": r3(db),
                                   "years_neg": f"{int((yd < 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                                   "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[ar][m_]))), "n": int(m_.sum())}
        mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi > FT)}
        halves = all(T[w]["delta"] is not None and T[w]["delta"] < 0 for w in ("MINE", "VERIFY"))
        T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                        "SUPPORTED" if dl <= BAR and bb < 0 and halves and (yd < 0).sum() >= 12 and P["days"] >= 200 and P["tickers"] >= 100 else
                        "WEAK" if dl <= BAR / 2 and db < 0 else "NULL")
        return T

    # ---------------- H2: DRY − WET, month × ATR quintile
    mon = pd.Series(D).str[:7].to_numpy(); yrs = pd.Series(D).str[:4].to_numpy()
    dr = idx[DRY & EL]; wr = idx[WET & EL]
    T = diff_test("DRY − WET (month × ATR quintile)", dr, wr, lambda r: [mon[r], np.asarray(bk.aq(r))])
    T["WET"] = {w: wstat(idx[WET & EL & W[w]]) for w in WIN}
    res["tests"]["H2"] = T; save(); log("H2", T["verdict"], {w: T[w]["delta"] for w in WIN}, {k: v_ for k, v_ in T.get("pooled_2004_21", {}).items() if k != "years"})

    # ---------------- H3: 1m dry% among DRY events
    tasks = {}
    for r in dr:
        tasks.setdefault(sym[r], []).append((int(r), [str(x) for x in D[r - 24:r + 1]]))
    log("H3 1m tasks", len(dr), "events", len(tasks), "symbols")
    DP = np.full(n, np.nan); done = 0
    with Pool(6) as pool:
        for out in pool.imap_unordered(M1.task, list(tasks.items()), chunksize=4):
            for r, x in out:
                DP[r] = x
            done += 1
            if done % 500 == 0:
                log("1m", done, "/", len(tasks))
    cov = np.isfinite(DP[dr]); T3 = {}
    res["descriptive"]["m1_coverage"] = {w: r3(np.isfinite(DP[idx[DRY & EL & W[w]]]).mean() * 100) for w in WIN}
    dc = dr[cov]; ter = np.full(n, -1)
    for y in np.unique(yrs[dc]):
        g = dc[yrs[dc] == y]
        if len(g) >= 30:
            q1, q2 = np.quantile(DP[g], [1 / 3, 2 / 3]); ter[g] = np.where(DP[g] <= q1, 0, np.where(DP[g] > q2, 2, 1))
    top = dc[ter[dc] == 2]; bot = dc[ter[dc] == 0]
    T3 = diff_test("DRY top 1m dry% tercile − bottom (year × price band)", top, bot, lambda r: [yrs[r], bk.band[r]])
    T3["terciles"] = {f"T{t}": {w: wstat(dc[(ter[dc] == t) & W[w][dc]]) for w in WIN} for t in range(3)}
    T3["dry_pct_quantiles"] = {w: [r3(q) for q in np.nanquantile(DP[dc[W[w][dc]]], [.1, .33, .5, .67, .9])] if W[w][dc].sum() > 20 else None for w in WIN}
    res["tests"]["H3"] = T3; save(); log("H3", T3["verdict"], {w: T3[w]["delta"] for w in WIN}, {k: v_ for k, v_ in T3.get("pooled_2004_21", {}).items() if k != "years"}, "cov", res["descriptive"]["m1_coverage"])

    # ---------------- descriptive
    DS = res["descriptive"]
    ent = bk.o[np.minimum(idx + 1, n - 1)].astype(float); en = np.repeat(starts[1:], np.diff(starts))

    def hz(rr, h_):
        j = rr + h_; g = j < en[rr]; x = np.full(len(rr), np.nan); x[g] = (bk.c[j[g]] / ent[rr[g]] - 1) * 100; return x

    def full(mask):
        ev = idx[mask & EL & MV]
        if len(ev) < 20:
            return {"n": int(len(ev))}
        top = pd.Series(tk[ev]).value_counts().index[:20]
        V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, SIDE, a2=bk.A2[ev])
        return {"2004_21": wstat(ev), "HOLDOUT": wstat(idx[mask & EL & W["HOLDOUT"]]), "eras": V["eras"], "years_neg": V["years_sign"],
                "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
                "top20_removed": wstat(ev[~np.isin(tk[ev], top)]), "raw_h": {f"h{h_}": r3(np.nanmean(hz(ev, h_))) for h_ in (5, 10, 20)}}

    cells = {"DRY": DRY, "WET": WET, "RALLY_EP": ALLR}
    for nm, lo, hi in (("rv<=0.5", 0, 0.5), ("rv0.5-0.6", 0.5, 0.6), ("rv0.6-0.8", 0.6, 0.8), ("rv0.8-1.0", 0.8, 1.0), ("rv>1.0", 1.0, 1e18)):
        cells[f"RALLY_EP_{nm}"] = ALLR & (RV5 > lo) & (RV5 <= hi) if lo > 0 else ALLR & (RV5 <= hi)
    for k, m in cells.items():
        DS[k] = full(m); log(k, DS[k].get("2004_21"), "HOLD", DS[k].get("HOLDOUT", {}).get("M"), "h", DS[k].get("raw_h"),
                             "bands", {b: x.get("M") for b, x in DS.get(k, {}).get("bands", {}).items()}, "top20-", DS[k].get("top20_removed", {}).get("M"))
        save()
    q = np.flatnonzero((sym == "AMD") & (D == "2025-11-03"))
    DS["AMD_2025-11-03"] = None if not len(q) else {"dry": bool(DRY[q[0]]), "rv5": r3(RV5[q[0]]), "eligible": bool(EL[q[0]]), "dry_pct_1m": r3(DP[q[0]]),
                                                     "raw_R2": r3(bk.R2[q[0]]), "M": r3(M[q[0]])}
    log("AMD", DS["AMD_2025-11-03"]); save()
    log("done", {h: t["verdict"] for h, t in res["tests"].items()})


if __name__ == "__main__":
    main()
