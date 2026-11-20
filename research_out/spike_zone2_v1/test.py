"""SPIKE_ZONE2_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/spike_zone2_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, block_bound, day_bound  # noqa: E402
import detect as DT  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D; n = bk.n
EL = bk.ok & np.isfinite(M)
v = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float)
starts = np.r_[bk.starts, n]


def scan(vol_x=DT.VOL_X, anybar=False):
    keys = ("z2", "oth", "floor", "nep", "pos", "mult", "pmult", "width")
    out = {k: (np.zeros(n, bool) if k in ("z2", "oth", "floor") else np.zeros(n, np.int64) if k in ("nep", "pos") else np.full(n, np.nan)) for k in keys}
    for s, e in zip(starts[:-1], starts[1:]):
        if e - s < 30:
            continue
        o = DT.run(bk.o[s:e], bk.h[s:e], bk.l[s:e], bk.c[s:e], v[s:e], av[s:e], vol_x, anybar)
        for k in keys:
            out[k][s:e] = o[k]
    return out


Z = scan(); log("detected (all bars)", {k: int(Z[k].sum()) for k in ("z2", "oth", "floor")})
idx = np.arange(n); W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; MV = W["MINE"] | W["VERIFY"]


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(rr):
    rr = np.asarray(rr, np.int64)
    if len(rr) < 20:
        return {"n": int(len(rr))}
    x = M[rr]
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(x.mean()), "M_median": r3(np.median(x)),
            "raw": r3(bk.R2[rr].mean()), "raw_median": r3(np.median(bk.R2[rr])), "up": r3((bk.R2[rr] > 0).mean() * 100), "A2": r3(np.nanmean(bk.A2[rr]))}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}


def arm_test(name, mask):
    T = {"arm": name, "side": 1}
    for w in WIN:
        T[w] = wstat(idx[mask & EL & W[w]])
    ev = idx[mask & EL & MV]; V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]); T["v3_2004_21"] = V
    yr = pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean(); T["years_pos"] = f"{int((yr > 0).sum())}/{len(yr)}"; T["years"] = yr.round(3).to_dict()
    mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm < FT)}
    halves = all(T[w].get("M") is not None and T[w]["M"] > 0 for w in ("MINE", "VERIFY")); bv = V["verdict"].split(" ")[0]
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and (yr > 0).sum() >= 12 else
                    "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    log(name, T["verdict"], {w: T[w].get("M") for w in WIN}, "pooled", V.get("mkt_mean"), "bb", V.get("block_bound"), T["years_pos"], "n", V.get("n"))
    return T


res["tests"]["H1"] = arm_test("ZONE2", Z["z2"])
res["tests"]["H2"] = arm_test("FLOOR", Z["floor"])

# ---- H3: ZONE2 minus OTHER in the same month × price band
mon = pd.Series(D).str[:7].to_numpy(); band = bk.band
oth = idx[Z["oth"] & EL]; cell_o = pd.Series(M[oth]).groupby([mon[oth], band[oth]]).mean()
z = idx[Z["z2"] & EL]; key = pd.MultiIndex.from_arrays([mon[z], band[z]]); ref = cell_o.reindex(key).to_numpy()
keep = np.isfinite(ref); zr = z[keep]; X = M[zr] - ref[keep]
T = {"arm": "ZONE2 − OTHER (month × band)", "side": 1, "dropped_no_cell": int((~keep).sum()), "kept": int(keep.sum())}
for w in WIN:
    m_ = W[w][zr]; T[w] = {"delta": r3(X[m_].mean()) if m_.sum() >= 20 else None, "n": int(m_.sum()), "OTHER": wstat(idx[Z["oth"] & EL & W[w]])}
m_ = MV[zr]; x, dd = X[m_], D[zr][m_]; dl = float(x.mean()); bb = block_bound(x, dd, ALPHA, 1); db = day_bound(x, dd, ALPHA, 1)
yd = pd.Series(x).groupby(dd.astype("U4")).mean()
T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                       "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[zr][m_]))), "n": int(m_.sum())}
mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
P = T["pooled_2004_21"]; halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                "SUPPORTED" if dl >= BAR and bb > 0 and halves and (yd > 0).sum() >= 12 and P["days"] >= 200 and P["tickers"] >= 100 else
                "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
res["tests"]["H3"] = T; log("H3", T["verdict"], {w: T[w]["delta"] for w in WIN}, {k: v_ for k, v_ in P.items() if k != "years"})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

# ---- descriptive
DS = res["descriptive"]
ent = bk.o[np.minimum(idx + 1, n - 1)].astype(float); en = np.repeat(starts[1:], np.diff(starts))


def hz(rr, h_):
    j = rr + h_; g = j < en[rr]; x = np.full(len(rr), np.nan); x[g] = (bk.c[j[g]] / ent[rr[g]] - 1) * 100; return x


def full(mask):
    ev = idx[mask & EL & MV]
    if len(ev) < 20:
        return {"n": int(len(ev))}
    top = pd.Series(tk[ev]).value_counts().index[:20]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev])
    return {"2004_21": wstat(ev), "HOLDOUT": wstat(idx[mask & EL & W["HOLDOUT"]]), "eras": V["eras"], "years_pos": V["years_sign"],
            "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
            "top20_removed": wstat(ev[~np.isin(tk[ev], top)]), "raw_h": {f"h{h_}": r3(np.nanmean(hz(ev, h_))) for h_ in (5, 10, 20)}}


cells = {"ZONE2": Z["z2"], "FLOOR": Z["floor"], "OTHER": Z["oth"], "ZONE2_upday": Z["z2"] & (bk.c > bk.o),
         "ZONE2_downday_not_floor": Z["z2"] & (bk.c < bk.o) & ~Z["floor"],
         "close_below_band": Z["z2"] & (Z["pos"] == -1), "close_inside_band": Z["z2"] & (Z["pos"] == 0), "close_above_band": Z["z2"] & (Z["pos"] == 1),
         "eps2_only": Z["z2"] & (Z["nep"] == 1), "eps3plus": Z["z2"] & (Z["nep"] >= 2), "partner_x3": Z["z2"] & (Z["pmult"] >= 3),
         "FLOOR_eps3plus": Z["floor"] & (Z["nep"] >= 2)}
for k, m in cells.items():
    DS[k] = full(m); log(k, DS[k].get("2004_21"), "HOLD", DS[k].get("HOLDOUT", {}).get("M"), "h", DS[k].get("raw_h"),
                         "bands", {b: x.get("M") for b, x in DS.get(k, {}).get("bands", {}).items()}, "top20-", DS[k].get("top20_removed", {}).get("M"))
for nm, kw in (("x3", dict(vol_x=3.0)), ("anybar", dict(anybar=True))):
    Zv = scan(**kw); DS[f"{nm}_ZONE2"] = full(Zv["z2"]); DS[f"{nm}_FLOOR"] = full(Zv["floor"])
    log(nm, "ZONE2", DS[f"{nm}_ZONE2"].get("2004_21"), "FLOOR", DS[f"{nm}_FLOOR"].get("2004_21"))
sym = bk.B["sym"].to_numpy(); q = np.flatnonzero((sym == "MCK") & (D == "2026-06-18"))
DS["MCK_2026-06-18"] = None if not len(q) else {"z2": bool(Z["z2"][q[0]]), "floor": bool(Z["floor"][q[0]]), "eligible": bool(EL[q[0]]),
                                                 "raw_R2": r3(bk.R2[q[0]]), "M": r3(M[q[0]])}
log("MCK", DS["MCK_2026-06-18"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
