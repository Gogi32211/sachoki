"""XIBLI_LEVEL_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/xibli_level_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test"]
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
R = pd.read_parquet(f"{H}/data/revisits.parquet")
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low"]).sort_values(["ticker", "d"]).reset_index(drop=True); B["d"] = B.d.astype(str)
key = pd.MultiIndex.from_frame(B[["ticker", "d"]]); ri = key.get_indexer(pd.MultiIndex.from_frame(R[["ticker", "d"]]))
hh, ll = B.high.to_numpy(float), B.low.to_numpy(float); bt = B.ticker.to_numpy(); nb = len(hh)
L = R.L.to_numpy(float); A_ = R.atr.to_numpy(float); sup = (R.side == "sup").to_numpy()
held = np.full(len(R), np.nan)
for j, i in enumerate(ri):
    if i < 0 or not np.isfinite(A_[j]) or A_[j] <= 0:
        continue
    up, dn = L[j] + 2 * A_[j], L[j] - 2 * A_[j]
    for k in range(i + 1, min(i + 60, nb - 1) + 1):
        if bt[k] != bt[i]:
            break
        hu, hd = hh[k] >= up, ll[k] <= dn
        if hu or hd:
            held[j] = 0.0 if (hu and hd) else (100.0 if (hu if sup[j] else hd) else 0.0)
            break
R["held"] = held; del B, key, hh, ll, bt
log("revisits", len(R), "decided", int(np.isfinite(held).sum()))
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
R["r"] = bk.rows_of("ticker", R.ticker.to_numpy(), R.d.astype(str).to_numpy())
R = R[R.r >= 0]; R = R[EL[R.r.to_numpy()]].drop_duplicates(["r", "kind", "side"]).reset_index(drop=True)
r = R.r.to_numpy(); ME = M[r]; DE = D[r]; TE = tk[r]; HE = R.held.to_numpy()
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
gb = np.select([R.gap <= 30, R.gap <= 90], [0, 1], 2)
SUP = (R.side == "sup").to_numpy()
CELL = (((YR.astype(np.int64) * 3 + bk.band) * 5 + AQ)[r] * 2 + SUP.astype(np.int64)) * 3 + gb
EW = {}
for w, (a, b) in WIN.items():
    m = np.zeros(n, bool); m[ix[bk.in_window(ix, a, b)]] = True; EW[w] = m[r]
EDES = EW["MINE"] | EW["VERIFY"]
HOLD, BASE = (R.kind == "hold").to_numpy(), (R.kind == "base").to_numpy()
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)


def contrast(val, ev, ctl):
    ok_c = ctl & np.isfinite(val); ok_e = ev & np.isfinite(val)
    cm = pd.Series(val[ok_c]).groupby(CELL[ok_c]).mean()
    mu = cm.reindex(CELL[ok_e]).to_numpy(); k = np.isfinite(mu)
    idx = np.flatnonzero(ok_e)[k]
    return idx, val[idx] - mu[k], int((~k).sum())


def wstat(k):
    k = np.asarray(k, bool); x = ME[k]
    if k.sum() < 20:
        return {"n": int(k.sum())}
    return {"n": int(k.sum()), "days": int(len(np.unique(DE[k]))), "tickers": int(len(np.unique(TE[k]))), "M": r3(x.mean()), "M_median": r3(np.median(x)),
            "raw": r3(bk.R2[r][k].mean()), "up": r3((bk.R2[r][k] > 0).mean() * 100), "held_pct": r3(np.nanmean(HE[k])),
            "undecided_pct": r3(np.isnan(HE[k]).mean() * 100)}


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
# H1 held share
T = {}
for w in WIN:
    _, x, dr = contrast(HE, HOLD & EW[w], BASE & EW[w]); T[w] = {"delta_pp": r3(x.mean()) if len(x) else None, "n": int(len(x)), "dropped": dr}
i2, x2, dr = contrast(HE, HOLD & EDES, BASE & EDES)
T["pooled"] = {"delta_pp": r3(x2.mean()), "n": int(len(x2)), "days": int(len(np.unique(DE[i2]))), "dropped": dr,
               "block_bound": r3(block_bound(x2, DE[i2], ALPHA, +1)), "day_bound": r3(day_bound(x2, DE[i2], ALPHA, +1)),
               "years_pos": f"{int((pd.Series(x2).groupby(DE[i2].astype('U4')).mean() > 0).sum())}/{len(np.unique(DE[i2].astype('U4')))}"}
for sd, sm in (("sup", SUP), ("res", ~SUP)):
    T[f"side_{sd}"] = {w: r3(contrast(HE, HOLD & sm & EW[w], BASE & sm & EW[w])[1].mean()) for w in WIN}
for gn, gv in (("gap10-30", 0), ("gap31-90", 1), ("gap91-250", 2)):
    T[gn] = {w: r3(contrast(HE, HOLD & (gb == gv) & EW[w], BASE & (gb == gv) & EW[w])[1].mean()) for w in WIN}
p = T["pooled"]; mine = T["MINE"]["delta_pp"]; stop = mine is None or mine < FT["h1_mine_min_pp"]
T["first_test"] = {"MINE_delta_pp": mine, "STOP": bool(stop)}
T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if p["delta_pp"] >= 3.0 and p["block_bound"] > 0 and all((T[w]["delta_pp"] or -9) > 0 for w in WIN)
                else "WEAK" if p["delta_pp"] > 0 and p["day_bound"] > 0 else "NULL")
res["tests"]["H1"] = T
log("H1", T["verdict"], {w: T[w]["delta_pp"] for w in WIN}, p, "sup", T["side_sup"], "res", T["side_res"])
# H2 support-side buy
EV = HOLD & SUP; CT = BASE & SUP
T2 = {w: wstat(EV & EW[w]) for w in WIN}
T2["control_base_sup"] = {w: wstat(CT & EW[w]) for w in WIN}
ev = EV & EDES
V = verdict_v3(bk.R2[r][ev], ME[ev], DE[ev], TE[ev], ALPHA, +1, a2=bk.A2[r][ev]); T2["v3_2004_21"] = V
dd = {w: r3(contrast(ME, EV & EW[w], CT & EW[w])[1].mean()) for w in WIN}; T2["delta_vs_base"] = dd
bv = V["verdict"].split(" ")[0]; mm = T2["MINE"].get("M"); stop2 = mm is None or mm < FT["h2_mine_min"]
allw = all((T2[w].get("M") or -9) > 0 for w in WIN); adds = all((dd[w] if dd[w] is not None else -9) >= 0.10 for w in ("MINE", "VERIFY"))
T2["first_test"] = {"MINE_M": mm, "STOP": bool(stop2)}
T2["verdict"] = ("NULL (first-test STOP)" if stop2 else "SUPPORTED" if bv == "SUPPORTED" and allw and adds else
                 "LEVEL_NOT_HOLD" if bv == "SUPPORTED" and allw else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
T2["bands"] = {bn: wstat(ev & (bk.band[r] == b)) for b, bn in enumerate(("<21", "21-89", ">=89"))}
res["tests"]["H2"] = T2
log("H2", T2["verdict"], {w: (T2[w].get("M"), T2[w].get("n")) for w in WIN}, "ctl", {w: T2["control_base_sup"][w].get("M") for w in WIN}, "Δ", dd, "bb", V.get("block_bound"), V.get("years_sign"))
res["descriptive"]["held_pct"] = {f"{k}|{s}": {w: wstat((R.kind == k).to_numpy() & (R.side == s).to_numpy() & EW[w]).get("held_pct") for w in WIN}
                                  for k in ("hold", "base") for s in ("sup", "res")}
log("held %", res["descriptive"]["held_pct"])
log("H1 gaps", {g: T[g] for g in ("gap10-30", "gap31-90", "gap91-250")})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
