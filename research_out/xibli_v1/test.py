"""XIBLI_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/xibli_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
T = SPEC["tests"]; A1 = T["alpha_one_sided"]; A3 = T["alpha_H3_each_side"]; BAR = SPEC["bar_mkt"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E = pd.read_parquet(f"{H}/data/events.parquet")
E["r"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.astype(str).to_numpy())
log("events", E.kind.value_counts().to_dict(), "on frame", round(float((E.r >= 0).mean()), 4))
E = E[E.r >= 0]; E = E[EL[E.r.to_numpy()]].drop_duplicates(["r", "kind"])
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
CELL = (YR.astype(np.int64) * 3 + bk.band) * 5 + AQ
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]

# named-edge overlap: 🧊Coil-Floor or Spring (any variant) fire on the same chain within ±5 bars (edge_hist_v1 fires, raw symbols)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
F = F[F.setup.str.contains("Coil-Floor|Spring", regex=True)]
fr = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); fr = fr[fr >= 0]
FIRE = np.zeros(n, bool); FIRE[fr] = True
NEAR = FIRE.copy()
for o in range(1, 6):
    NEAR[o:] |= FIRE[:-o] & (tk[o:] == tk[:-o]); NEAR[:-o] |= FIRE[o:] & (tk[:-o] == tk[o:])
log("named fires on frame", int(FIRE.sum()))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def rows(kind, q=None):
    s = E[E.kind == kind]
    if q is not None:
        s = s[q(s)]
    return np.sort(s.r.to_numpy())


def wstat(ev):
    x = M[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    dm = pd.Series(x).groupby(D[ev]).mean()
    return {"n": int(len(x)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[ev]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])),
            "up": r3((bk.R2[ev] > 0).mean() * 100), "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def contrast(ev, ctl):
    cm = pd.Series(M[ctl]).groupby(CELL[ctl]).mean()
    mu = cm.reindex(CELL[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k], int((~k).sum())


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
CTL_ALL = rows("base")
for h, kind in (("H1", "brk"), ("H2", "hold")):
    ev_all = rows(kind); Tt = {"kind": kind}
    for w in WIN:
        Tt[w] = wstat(ev_all[win[w][ev_all]])
    Tt["control_base_days"] = {w: wstat(CTL_ALL[win[w][CTL_ALL]]) for w in WIN}
    ev = ev_all[DES[ev_all]]
    ov = float(NEAR[ev].mean()) if len(ev) else None
    mm = Tt["MINE"].get("M")
    Tt["first_test"] = {"overlap_named": r3(ov), "MINE_M": mm,
                        "STOP": bool(ov is None or ov > SPEC["first_test"]["overlap_max"] or mm is None or mm < SPEC["first_test"]["mine_min"])}
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], A1, +1, a2=bk.A2[ev]) if len(ev) >= 20 else {"n": int(len(ev)), "verdict": "NULL"}
    Tt["v3_2004_21"] = V
    d = {}
    for w in WIN:
        ew = ev_all[win[w][ev_all]]; cw = CTL_ALL[win[w][CTL_ALL]]
        e2, x2, dr = contrast(ew, cw) if len(ew) and len(cw) else (ew, np.array([]), 0)
        d[w] = {"delta": r3(x2.mean()) if len(x2) else None, "n": int(len(x2)), "dropped": dr}
    e2, x2, dr = contrast(ev, CTL_ALL[DES[CTL_ALL]])
    d["MINE+VERIFY"] = {"delta": r3(x2.mean()) if len(x2) else None, "dropped": dr,
                        "block_bound": r3(block_bound(x2, D[e2], A1, +1)) if len(x2) > 20 else None,
                        "day_bound": r3(day_bound(x2, D[e2], A1, +1)) if len(x2) > 20 else None}
    Tt["delta_vs_base_days"] = d
    bv = V["verdict"].split(" ")[0]
    halves = all((Tt[w].get("M") or -9) > 0 for w in ("MINE", "VERIFY"))
    adds = all((d[w]["delta"] if d[w]["delta"] is not None else -9) >= SPEC["delta_min"] for w in ("MINE", "VERIFY"))
    hold_ok = Tt["HOLDOUT"].get("n", 0) >= 100 and (Tt["HOLDOUT"].get("M") or -9) > 0
    Tt["verdict"] = ("NULL (first-test STOP)" if Tt["first_test"]["STOP"] else
                     "SUPPORTED" if bv == "SUPPORTED" and halves and adds and hold_ok else
                     "BASE_NOT_SIGNAL" if bv == "SUPPORTED" and halves and not adds else
                     "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    Tt["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    Tt["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).agg(["mean", "size"]).round(3).to_dict("index")
    top = pd.Series(tk[ev]).value_counts().index[:20]; Tt["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    Tt["near_named"] = wstat(ev[NEAR[ev]]); Tt["not_near_named"] = wstat(ev[~NEAR[ev]])
    for nm, q in (("trig_gap", lambda s: s.trig == "G"), ("trig_climax", lambda s: s.trig == "C"),
                  ("spring1", lambda s: s.spring == 1), ("spring0", lambda s: s.spring == 0),
                  ("score>=50", lambda s: s.score >= 50), ("score<25", lambda s: s.score < 25)):
        Tt[nm] = wstat(np.intersect1d(ev, rows(kind, q)))
    res["tests"][h] = Tt
    log(h, kind, Tt["verdict"], "first", Tt["first_test"], json.dumps({w: Tt[w].get("M") for w in WIN}),
        "Δ", json.dumps({w: d[w]["delta"] for w in d}), "bb", V.get("block_bound"), V.get("years_sign"))

# H3 — Euler vs energy: HOLD events on LONG bases (age >= 30) minus HOLD events on SHORT bases (age 6-15), same cell; two-sided
lo3, hi3 = SPEC["H3"]["short"], SPEC["H3"]["long"]
L_all = rows("hold", lambda s: s.age >= hi3); S_all = rows("hold", lambda s: (s.age >= lo3[0]) & (s.age <= lo3[1]))
T3 = {"long": {w: wstat(L_all[win[w][L_all]]) for w in WIN}, "short": {w: wstat(S_all[win[w][S_all]]) for w in WIN}}
for w in WIN:
    lw, sw = L_all[win[w][L_all]], S_all[win[w][S_all]]
    _, x, dr = contrast(lw, sw) if len(lw) and len(sw) else (lw, np.array([]), 0)
    T3[w] = {"delta": r3(x.mean()) if len(x) else None, "n": int(len(x)), "dropped": dr}
e3, x3, dr3 = contrast(L_all[DES[L_all]], S_all[DES[S_all]])
dm = T3["MINE"]["delta"]
T3["first_test"] = {"MINE_delta": dm, "STOP": bool(dm is None or abs(dm) < SPEC["H3"]["first_test_abs"])}
if len(x3) > 20:
    T3["pooled"] = {"delta": r3(x3.mean()), "n": int(len(x3)), "days": int(len(np.unique(D[e3]))), "dropped": dr3,
                    "bb_energy": r3(block_bound(x3, D[e3], A3, +1)), "bb_euler": r3(block_bound(x3, D[e3], A3, -1)),
                    "years_pos": f"{int((pd.Series(x3).groupby(D[e3].astype('U4')).mean() > 0).sum())}/{len(np.unique(D[e3].astype('U4')))}"}
    p = T3["pooled"]; same = lambda s: all(T3[w]["delta"] is not None and s * T3[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
    T3["verdict"] = ("NULL (first-test STOP)" if T3["first_test"]["STOP"] else
                     "ENERGY" if p["delta"] >= BAR and p["bb_energy"] > 0 and same(+1) else
                     "EULER" if p["delta"] <= -BAR and p["bb_euler"] < 0 and same(-1) else "NULL")
else:
    T3["verdict"] = "NULL (too few)"
res["tests"]["H3"] = T3
log("H3", T3["verdict"], json.dumps({w: T3[w]["delta"] for w in WIN}), T3.get("pooled"))

# descriptive: failure hazard by base age (pure price, no returns) — Euler says breakdown risk rises with age
BS = pd.read_parquet(f"{H}/data/bases.parquet")
BS = BS[(BS.d0 >= WIN["MINE"][0]) & (BS.d0 <= WIN["VERIFY"][1])]
haz = {}
for a0, a1 in ((1, 10), (11, 20), (21, 30), (31, 45), (46, 60)):
    alive = int((BS.end_age >= a0).sum()); fail = int(((BS.end == "failed") & BS.end_age.between(a0, a1)).sum())
    haz[f"{a0}-{a1}"] = {"alive": alive, "failed": fail, "rate": r3(fail / max(alive, 1) * 100)}
res["descriptive"]["fail_hazard_by_age_2004_21"] = haz
res["descriptive"]["base_ends_2004_21"] = BS.end.value_counts().to_dict()
res["descriptive"]["counts"] = E.kind.value_counts().to_dict()
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("hazard", haz)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
