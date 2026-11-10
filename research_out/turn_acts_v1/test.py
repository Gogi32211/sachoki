"""TURN_ACTS_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/turn_acts_v1/test.py <seal16> > research_out/turn_acts_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E = pd.read_parquet(f"{H}/data/events.parquet")
E["r"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.astype(str).to_numpy())
log("events", len(E), "on frame", round(float((E.r >= 0).mean()), 4))
E = E[E.r >= 0]; E = E[EL[E.r.to_numpy()]].drop_duplicates(["r", "kind"])
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
CELL = (YR.astype(np.int64) * 3 + bk.band) * 5 + AQ
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]

S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
spu = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(spu, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
REG = pd.Series(reg, index=sd).reindex(D).fillna(-1).to_numpy().astype(np.int8)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def rows(q):
    return np.sort(q.r.to_numpy())


SP = E[E.kind == "spring"]
ARMS = {"H1": (rows(SP[SP.star == 1]), rows(SP[(SP.star == 0) & (SP.vol == 0)])),
        "H2": (rows(SP[SP.vol == 1]), rows(SP[(SP.star == 0) & (SP.vol == 0)])),
        "H3": (rows(E[E.kind == "answer"]), rows(E[E.kind == "held_noans"]))}


def wstat(ev):
    x = M[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    dm = pd.Series(x).groupby(D[ev]).mean()
    return {"n": int(len(x)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[ev]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])), "up": r3((bk.R2[ev] > 0).mean() * 100),
            "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def contrast(ev, ctl):
    cm = pd.Series(M[ctl]).groupby(CELL[ctl]).mean()
    mu = cm.reindex(CELL[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k], int((~k).sum())


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
sp_des = rows(SP)[DES[rows(SP)]]
star_share = float(np.isin(sp_des, ARMS["H1"][0]).mean()) if len(sp_des) else 1.0
for h, (arm, ctl) in ARMS.items():
    T = {"arm": SPEC["tests"][h]}
    for w in WIN:
        T[w] = wstat(arm[win[w][arm]]); T[f"control_{w}"] = wstat(ctl[win[w][ctl]])
    ev = arm[DES[arm]]; cv = ctl[DES[ctl]]
    T["v3_arm_2004_21"] = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, +1, a2=bk.A2[ev])
    e2, x2, dr = contrast(ev, cv)
    C = {"delta": r3(x2.mean()) if len(x2) else None, "dropped": dr, "n": int(len(x2)), "days": int(len(np.unique(D[e2]))), "tickers": int(len(np.unique(tk[e2]))),
         "block_bound": r3(block_bound(x2, D[e2], ALPHA, +1)) if len(x2) > 20 else None,
         "day_bound": r3(day_bound(x2, D[e2], ALPHA, +1)) if len(x2) > 20 else None}
    for w in WIN:
        ew = arm[win[w][arm]]; cw = ctl[win[w][ctl]]
        _, x3, _ = contrast(ew, cw) if len(ew) and len(cw) else (None, np.array([]), 0)
        C[w] = r3(x3.mean()) if len(x3) else None
    T["contrast"] = C
    T["years_contrast"] = pd.Series(x2).groupby(D[e2].astype("U4")).agg(["mean", "size"]).round(3).to_dict("index")
    yp = [v["mean"] for v in T["years_contrast"].values() if v["size"] >= 10]
    T["years_positive"] = f"{sum(1 for y in yp if y > 0)}/{len(yp)}"
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["spy_regime"] = {RN[g]: wstat(ev[REG[ev] == g]) for g in RN}
    top = pd.Series(tk[ev]).value_counts().index[:20]; k2 = ~np.isin(tk[e2], top)
    T["top20_removed_contrast"] = r3(x2[k2].mean()) if k2.sum() else None
    res["tests"][h] = T

FT = {"H1_MINE_delta": res["tests"]["H1"]["contrast"]["MINE"], "star_share_2004_21": r3(star_share)}
FT["STOP"] = bool(FT["H1_MINE_delta"] is None or FT["H1_MINE_delta"] < SPEC["first_test_threshold"] or star_share > 0.80)
res["first_test"] = FT
for h, T in res["tests"].items():
    C = T["contrast"]; d = C["delta"] or -9
    ok = (d >= 0.19 and (C["block_bound"] or -9) > 0 and (C["MINE"] or -9) > 0 and (C["VERIFY"] or -9) > 0
          and C["days"] >= 200 and C["tickers"] >= 100)
    T["verdict"] = ("NULL (first-test STOP)" if FT["STOP"] else "SUPPORTED" if ok else
                    "WEAK" if d >= 0.095 and (C["day_bound"] or -9) > 0 else "NULL")
    log(h, T["arm"], T["verdict"], "Δ", json.dumps(C), "arm M", json.dumps({w: T[w].get("M") for w in WIN}),
        "ctl M", json.dumps({w: T[f"control_{w}"].get("M") for w in WIN}), "yrs", T["years_positive"])

SPd = SP[DES[SP.r.to_numpy()]]
res["descriptive"]["plain_spring"] = {w: wstat(ARMS["H1"][1][win[w][ARMS["H1"][1]]]) for w in WIN}
both = rows(SP[(SP.star == 1) & (SP.vol == 1)]); res["descriptive"]["star_and_vol"] = {w: wstat(both[win[w][both]]) for w in WIN}
for kd in ("repoke", "held_noans", "answer"):
    q = rows(E[E.kind == kd]); res["descriptive"][kd] = {w: wstat(q[win[w][q]]) for w in WIN}
res["descriptive"]["counts"] = {f"{k}": int(v) for k, v in E.kind.value_counts().items()}
res["descriptive"]["spring_star_share_2004_21"] = r3(star_share); res["descriptive"]["spring_vol_share_2004_21"] = r3(float(SPd.vol.mean()))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("first test", FT)
log("descriptive", json.dumps({k: ({w: v[w].get("M") for w in WIN} if isinstance(v, dict) and "MINE" in v else v) for k, v in res["descriptive"].items()}, ensure_ascii=False))
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
