"""SPRING_BO_RETEST_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/spring_bo_retest_v1/test.py <seal16>"""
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
E = E[E.r >= 0]; E = E[EL[E.r.to_numpy()]].drop_duplicates(["r", "kind", "spring"])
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


def rows(kind, spring, extra=None):
    q = E[(E.kind == kind) & (E.spring == spring)]
    if extra is not None:
        q = q[extra(q)]
    return np.sort(q.r.to_numpy())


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
for h, kind in (("H1", "retest"), ("H2", "exit")):
    ev_all = rows(kind, 1); ctl_all = rows(kind, 0)
    T = {"kind": kind}
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
        T[f"control_no_spring_{w}"] = wstat(ctl_all[win[w][ctl_all]])
    ev = ev_all[DES[ev_all]]; ctl = ctl_all[DES[ctl_all]]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, +1, a2=bk.A2[ev]); T["v3_2004_21"] = V
    e2, x2, dr = contrast(ev, ctl)
    T["spring_delta"] = {"delta": r3(x2.mean()), "dropped": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, +1)) if len(x2) > 20 else None,
                         "day_bound": r3(day_bound(x2, D[e2], ALPHA, +1)) if len(x2) > 20 else None}
    for w in WIN:
        ew = ev_all[win[w][ev_all]]; cw = ctl_all[win[w][ctl_all]]
        _, x3, _ = contrast(ew, cw) if len(ew) and len(cw) else (None, np.array([]), 0)
        T["spring_delta"][w] = r3(x3.mean()) if len(x3) else None
    mm = T["MINE"].get("M")
    T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm < SPEC["first_test_threshold"])}
    adds = all((T["spring_delta"][w] or -9) >= 0.10 for w in ("MINE", "VERIFY"))
    halves = all((T[w].get("M") or -9) > 0 for w in ("MINE", "VERIFY"))
    bv = V["verdict"].split(" ")[0]
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and adds else
                    "BREAKOUT_NOT_SPRING" if bv == "SUPPORTED" and halves else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).agg(["mean", "size"]).round(3).to_dict("index")
    T["spy_regime"] = {RN[g]: wstat(ev_all[REG[ev_all] == g]) for g in RN}
    top = pd.Series(tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    T["nshake_1"] = wstat(np.intersect1d(ev, rows(kind, 1, lambda q: q.nshake == 1)))
    T["nshake_2plus"] = wstat(np.intersect1d(ev, rows(kind, 1, lambda q: q.nshake >= 2)))
    res["tests"][h] = T
    log(h, kind, T["verdict"], json.dumps({w: T[w].get("M") for w in WIN}), "ctl", json.dumps({w: T[f"control_no_spring_{w}"].get("M") for w in WIN}),
        "Δ", json.dumps(T["spring_delta"]), "bb", V.get("block_bound"), V.get("years_sign"))
sr = rows("spring_ret", 1); res["descriptive"]["spring_ret"] = {w: wstat(sr[win[w][sr]]) for w in WIN}
ex = E[E.kind == "exit"]; bi = E[E.kind == "back_in"]
for sp in (0, 1):
    res["descriptive"][f"back_in_share_spring{sp}"] = r3(len(bi[bi.spring == sp]) / max(len(ex[ex.spring == sp]), 1))
res["descriptive"]["counts"] = E.groupby(["kind", "spring"]).size().rename(lambda x: str(x)).to_dict() if False else {f"{k}|{s}": int(v) for (k, s), v in E.groupby(["kind", "spring"]).size().items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("descriptive", json.dumps({k: v for k, v in res["descriptive"].items() if k != "spring_ret"}), "spring_ret", json.dumps({w: res["descriptive"]["spring_ret"][w].get("M") for w in WIN}))
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
