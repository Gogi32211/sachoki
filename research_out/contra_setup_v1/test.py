"""CONTRA_SETUP_V1 — sealed test of 'trade a setup only after its bad trailing year'. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/contra_setup_v1/test.py <seal16> > research_out/contra_setup_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{H}/data/fires_book21.parquet") == "7d429be3f8c14a95" and sha(f"{H}/features.py") == "8caf350e94728a1a", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
FT = SPEC["first_test_threshold"]; BAR = 0.19; ALPHA = SPEC["tests"]["alpha"]; MINEV = 20
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float)
idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
j20 = idx + 20; g = j20 < bk.ends_of
h20 = np.full(n, np.nan); h20[g] = (c[j20[g]] / ent[g] - 1) * 100; h20[~bk.ok] = np.nan
def dmean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M20 = h20 - dmean(h20, bk.ok & np.isfinite(h20))
R60 = np.where(bk.ok, bk.R2, np.nan); M60 = R60 - dmean(R60, bk.ok & np.isfinite(R60))
dv = c * bk.B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
M20L = h20 - dmean(h20, L500 & np.isfinite(h20))
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
log("frame ready")

F = pd.read_parquet(f"{H}/data/fires_book21.parquet")
r = F.row.to_numpy(np.int64); SEAM = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
F = F[F.ok.to_numpy() & np.isfinite(M20[r]) & ~SEAM].reset_index(drop=True); r = F.row.to_numpy(np.int64)
days = np.unique(D)
YM0 = 2004 * 12; NM = (2021 - 2004 + 1) * 12
M_D0 = np.array([np.searchsorted(days, f"{(YM0 + k) // 12}-{(YM0 + k) % 12 + 1:02d}-01") for k in range(NM + 1)])
log("fires (ok, guarded)", len(F), "| setups", F.setup.nunique(), "| families", F.family.nunique())

def arm_arrays(rows):
    rows = np.unique(rows)
    di = np.searchsorted(days, D[rows]); ma = np.searchsorted(days, D[np.minimum(rows + 20, n - 1)])
    ym = np.array([int(x[:4]) * 12 + int(x[5:7]) - 1 for x in D[rows]]) - YM0
    W = {w: bk.in_window(rows, *WIN[w]) for w in WIN}
    return {"rows": rows, "di": di, "ma": ma, "mi": ym, "W": W}

SET = {s: arm_arrays(F.row.to_numpy(np.int64)[F.setup.to_numpy() == s]) for s in sorted(F.setup.unique())}
FAM = {f: arm_arrays(F.row.to_numpy(np.int64)[F.family.to_numpy() == f]) for f in sorted(F.family.unique())}
FL = F[F.L500.to_numpy()]
SETL = {s: arm_arrays(FL.row.to_numpy(np.int64)[FL.setup.to_numpy() == s]) for s in sorted(FL.setup.unique())}
log("arm arrays ready")

def states(A, y, L):
    """S[m]: 1 ON (trailing ≤ 0) / 0 OFF (trailing > 0) / −1 none."""
    v = y[A["rows"]]; S = np.full(NM, -1, np.int8)
    order = np.argsort(A["di"], kind="stable"); di = A["di"][order]; ma = A["ma"][order]; vv = v[order]
    for m in range(L, NM):
        a0 = np.searchsorted(di, M_D0[m - L]); a1 = np.searchsorted(di, M_D0[m])
        sel = ma[a0:a1] < M_D0[m]
        if sel.sum() >= MINEV:
            S[m] = 1 if vv[a0:a1][sel].mean() <= 0 else 0
    return S

def agg(ARMS, y, w):
    """per arm × month: sum and count of y for fires in window w."""
    names = list(ARMS); Sm = np.zeros((len(names), NM)); Cm = np.zeros((len(names), NM))
    for i, a in enumerate(names):
        A = ARMS[a]; k = A["W"][w] & np.isfinite(y[A["rows"]])
        np.add.at(Sm[i], A["mi"][k], y[A["rows"]][k]); np.add.at(Cm[i], A["mi"][k], 1)
    return names, Sm, Cm

def delta_from(Sm, Cm, ST, months=None):
    on = (ST == 1); off = (ST == 0)
    if months is not None: on = on & months; off = off & months
    so, co, sf, cf = (Sm * on).sum(1), (Cm * on).sum(1), (Sm * off).sum(1), (Cm * off).sum(1)
    ok = (co > 0) & (cf > 0)
    d = np.where(ok, so / np.maximum(co, 1) - sf / np.maximum(cf, 1), np.nan)
    return (float(np.nanmean(d)) if ok.any() else np.nan), d, ok, so, co, sf, cf

def run(ARMS, y, L, label, full=False):
    ST = np.vstack([states(ARMS[a], y, L) for a in ARMS]); out = {"states": ST}
    for w in WIN:
        names, Sm, Cm = agg(ARMS, y, w); dl, d, ok, so, co, sf, cf = delta_from(Sm, Cm, ST)
        always = np.where(ok, (so + sf) / np.maximum(co + cf, 1), np.nan); onm = np.where(ok, so / np.maximum(co, 1), np.nan)
        out[w] = {"delta": round(dl, 3), "arms_pos": f"{int((d[ok] > 0).sum())}/{int(ok.sum())}",
                  "trader_on_mean": round(float(np.nanmean(onm)), 3), "trader_always_mean": round(float(np.nanmean(always)), 3),
                  "on_share_fires": round(float(co.sum() / max((co + cf).sum(), 1)), 3)}
        if full:
            yrs = {}
            for yy in range(int(WIN[w][0][:4]), int(WIN[w][1][:4]) + 1):
                mm = np.zeros(NM, bool); mm[(yy - 2004) * 12:(yy - 2004) * 12 + 12] = True
                yrs[str(yy)] = round(delta_from(Sm, Cm, ST, mm[None, :])[0], 3)
            out[w]["yearly"] = yrs
            out[w]["per_arm"] = {nm: {"on_minus_off": round(float(d[i]), 3), "n_on": int(co[i]), "n_off": int(cf[i])} for i, nm in enumerate(names) if ok[i]}
            out[w]["_agg"] = (Sm, Cm)
        log(f"{label} L={L} {w:6s} Δ {out[w]['delta']:+.3f} | arms + {out[w]['arms_pos']} | ON {out[w]['trader_on_mean']:+.3f} vs always {out[w]['trader_always_mean']:+.3f} | ON share {out[w]['on_share_fires']}"
            + (f" | years {out[w]['yearly']}" if full else ""))
    return out

def boot(ARMS, y, ST, w, block=True, B=5000):
    names = list(ARMS); allrows = []
    for i, a in enumerate(names):
        A = ARMS[a]; k = A["W"][w] & np.isfinite(y[A["rows"]]); allrows.append(A["di"][k])
    ud = np.unique(np.concatenate(allrows)); nd = len(ud)
    So, Co, Sf, Cf = (np.zeros((nd, len(names))) for _ in range(4))
    for i, a in enumerate(names):
        A = ARMS[a]; k = A["W"][w] & np.isfinite(y[A["rows"]]); s = ST[i][A["mi"][k]]; ii = np.searchsorted(ud, A["di"][k]); vv = y[A["rows"]][k]
        np.add.at(So[:, i], ii[s == 1], vv[s == 1]); np.add.at(Co[:, i], ii[s == 1], 1)
        np.add.at(Sf[:, i], ii[s == 0], vv[s == 0]); np.add.at(Cf[:, i], ii[s == 0], 1)
    out = np.empty(B)
    for b0 in range(0, B, 500):
        bb = min(500, B - b0); Wm = np.zeros((bb, nd), np.float32)
        for k in range(bb):
            if block:
                st0 = rng.integers(nd, size=nd); new = rng.random(nd) < 1 / 20; new[0] = True
                grp = np.cumsum(new) - 1; first = np.flatnonzero(new); ii = (st0[first][grp] + (np.arange(nd) - first[grp])) % nd
            else:
                ii = rng.integers(nd, size=nd)
            Wm[k] = np.bincount(ii, minlength=nd)
        so, co, sf, cf = Wm @ So, Wm @ Co, Wm @ Sf, Wm @ Cf
        with np.errstate(invalid="ignore", divide="ignore"):
            dd = np.where((co > 0) & (cf > 0), so / co - sf / cf, np.nan)
        out[b0:b0 + bb] = np.nanmean(dd, axis=1)
    return float(np.nanpercentile(out, 100 * ALPHA)), int(nd)

res = {"seal": SEAL, "main": {}, "descriptive": {}}
MAIN = run(SET, M20, 12, "SETUPS", full=True)
stop = MAIN["MINE"]["delta"] < FT
for w in WIN:
    MAIN[w]["block_bound"], MAIN[w]["days"] = boot(SET, M20, MAIN["states"], w, True)
    MAIN[w]["day_bound"], _ = boot(SET, M20, MAIN["states"], w, False)
    log(w, "block bound", round(MAIN[w]["block_bound"], 3), "day bound", round(MAIN[w]["day_bound"], 3), "days", MAIN[w]["days"])
v = MAIN["VERIFY"]; npos, nok = (int(x) for x in v["arms_pos"].split("/"))
if stop: verdict = "STOP (first test)"
elif v["delta"] >= BAR and v["block_bound"] > 0 and v["days"] >= 200 and npos >= 2 * nok / 3: verdict = "SUPPORTED"
elif v["delta"] >= BAR / 2 and v["day_bound"] > 0: verdict = "WEAK"
else: verdict = "NULL"
log("VERDICT", verdict)
# placebo
pl = {w: [] for w in WIN}; ST = MAIN["states"]
for _ in range(1000):
    k = int(rng.integers(12, NM - 12)); SS = np.roll(ST, k, axis=1)
    for w in WIN:
        Sm, Cm = MAIN[w]["_agg"]; pl[w].append(delta_from(Sm, Cm, SS)[0])
PL = {w: {"p95": round(float(np.nanpercentile(pl[w], 95)), 3), "p5": round(float(np.nanpercentile(pl[w], 5)), 3), "mean": round(float(np.nanmean(pl[w])), 3),
          "observed_pct": round(float((np.array(pl[w]) < MAIN[w]["delta"]).mean() * 100), 1)} for w in WIN}
log("placebo", PL)
res["main"] = {w: {k_: v_ for k_, v_ in MAIN[w].items() if k_ != "_agg"} for w in WIN}
res["main"]["first_test_STOP"] = bool(stop); res["main"]["VERDICT"] = verdict
DS = res["descriptive"]; DS["placebo (circular shift, 1000)"] = PL
for L in (6, 24):
    o_ = run(SET, M20, L, "SETUPS"); DS[f"L={L}"] = {w: o_[w] for w in WIN}
o_ = run(FAM, M20, 12, "FAMILIES", full=True); DS["families (31)"] = {w: {k_: v_ for k_, v_ in o_[w].items() if k_ != "_agg"} for w in WIN}
# Book60 outcome under the h20 states
b60 = {}
for w in WIN:
    names, Sm, Cm = agg(SET, M60, w); b60[w] = round(delta_from(Sm, Cm, MAIN["states"])[0], 3)
DS["Book60 outcome under the h20 states"] = b60; log("Book60 under h20 states", b60)
o_ = run(SETL, M20L, 12, "LIQUID-500"); DS["liquid-500 (states + outcome on liquid fires)"] = {w: o_[w] for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
