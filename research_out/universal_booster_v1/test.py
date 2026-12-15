"""UNIVERSAL_BOOSTER_V1 — the sealed test (one stage). usage: test.py <seal16>   (RA_DRY=1 → every outcome replaced by seeded noise; files get _DRY)
Outcome: Book21 market excess M of the fire (entry next open, Book exit), percent. Pairs (fire, setup) from edge_booster_v1.
Residual per PAIR: M minus additive effects of (a) its (setup, day) group — singleton groups dropped — and (b) year x ATR quintile x price band x window.
For the day-constant B8 the group is (setup, calendar quarter) instead of (setup, day).
Booster b, setup s, window w: Δ_s = mean residual of pairs with b on − with b off (setup eligible when >= 30 pairs on and >= 30 off in the window).
Read: share of eligible setups with Δ_s > 0, median Δ_s, pooled Δ (all pairs on − off) with day-block bootstrap bounds.
twoway / blocks copied from the reviewed edge_booster_v1/test.py."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; T = SPEC["tests"]; ALPHA = T["alpha"]; SEED = SPEC["seed"]; BAR = SPEC["bar_numbers"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
BOOST = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8"]; CTRL = ["C1", "C2"]; CHAR = ["hurst", "atrp", "ac20", "tail"]
MIN_PAIRS = SPEC["min_pairs_per_arm"]; NPL = SPEC["n_placebo"]
if DRY and os.environ.get("RA_DRY_LOOSE") == "1": BAR = {**BAR, "mine_share": 0.0, "mine_median": -9.0}; NPL = 5   # rehearsal of the VERIFY / placebo path only

bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); D = bk.D.astype(str); tk = bk.tk
EB = f"{RO}/edge_booster_v1/data"
F = pd.read_parquet(f"{EB}/fires.parquet"); nF = len(F); row = F.row.to_numpy(np.int64)
assert (D[row] == F.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == F.sym.to_numpy()).all(), "fires do not match the frame"
FX = pd.read_parquet(f"{H}/data/fx.parquet"); assert (FX.sym.to_numpy() == F.sym.to_numpy()).all() and (FX.d.to_numpy() == F.d.to_numpy()).all()
MF = np.where(bk.ok[row], M2[row], np.nan)
if DRY: MF = np.where(np.isfinite(MF), np.random.default_rng(3).normal(0.3, 12.0, nF), np.nan)
# plain % change from the close of t (descriptive only — the user's request 2026-12-15; Book M decides)
PLAIN = {}
for h in (1, 5, 10, 20):
    j = row + h; okh = j < bk.ends_of[row]; v = np.full(nF, np.nan); v[okh] = 100 * (bk.c[j[okh]] / bk.c[row[okh]] - 1); PLAIN[h] = v
    if DRY: PLAIN[h] = np.where(np.isfinite(v), np.random.default_rng(h).normal(0.2, 6.0, nF), np.nan)
dstr = F.d.to_numpy(); dcode = pd.factorize(pd.Series(dstr), sort=True)[0].astype(np.int64); ND = int(dcode.max()) + 1
yr = pd.Series(dstr).str[:4].astype(int).to_numpy(); qtr = (yr - 2000) * 4 + (pd.Series(dstr).str[5:7].astype(int).to_numpy() - 1) // 3
aq = np.searchsorted(bk.qs, bk.atrp[row]).astype(np.int64); bd = bk.band[row].astype(np.int64); tcode = pd.factorize(pd.Series(tk[row]))[0]
win = np.full(nF, "", dtype=object); wix = np.zeros(nF, np.int64)
for k_, name in enumerate(("MINE", "VERIFY", "HOLDOUT")): m_ = bk.in_window(row, *W[name]); win[m_] = name; wix[m_] = k_ + 1
cellb = (((yr - 2000) * 6 + aq) * 3 + bd) * 4 + wix
PRS = pd.read_parquet(f"{EB}/pairs.parquet"); pf = PRS.fire.to_numpy(np.int64); psu = PRS.setup.to_numpy(np.int64); SETUPS = json.load(open(f"{EB}/setups.json")); NS = len(SETUPS)
BV = {b: FX[b].to_numpy(bool) for b in BOOST + CTRL}
del bk, M2, D; gc.collect()
log("fires", nF, "| outcome known", int(np.isfinite(MF).sum()), "| windows", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")}, "| DRY" if DRY else "")


def twoway(y, a, b):
    r = y - y.mean(); ca = np.maximum(np.bincount(a), 1); cb = np.maximum(np.bincount(b), 1); gap = np.inf; k = 0
    while k < 500 and gap > 1e-9:
        r = r - (np.bincount(a, r) / ca)[a]
        r = r - (np.bincount(b, r) / cb)[b]
        gap = float(np.abs(np.bincount(a, r) / ca).max()); k += 1
    return r


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (st + np.arange(k)) % nd; i += k
    return I


def pair_resid(y, gkey):
    """→ (pair index into PRS, group id, residual) for pairs with a known outcome in a window and a group of >= 2 pairs."""
    lv = (win != "") & np.isfinite(y); pm = np.flatnonzero(lv[pf]); f_ = pf[pm]
    _, a = np.unique(psu[pm] * 100000 + gkey[f_], return_inverse=True); k2 = np.bincount(a)[a] >= 2
    pm, f_, a = pm[k2], f_[k2], a[k2]; _, a = np.unique(a, return_inverse=True); _, b = np.unique(cellb[f_], return_inverse=True)
    return pm, a, twoway(y[f_], a, b)


RD = pair_resid(MF, dcode); RQ = pair_resid(np.where(FX.B8_known.to_numpy(bool), MF, np.nan), qtr)   # B8 read only where SPY/breadth are known (pre-seal review)
log("pairs with residual: day groups", len(RD[0]), "| quarter groups", len(RQ[0]))


def read(bvec, R_, wn, char=None, lohi=None):
    """booster vector per fire → share / median Δ_s / pooled Δ in one window (optionally inside a character bin)."""
    pm, a, r = R_; f_ = pf[pm]; m = win[f_] == wn
    if char is not None: m &= (char[f_] >= lohi[0]) & (char[f_] < lohi[1])
    f_, r, s_ = f_[m], r[m], psu[pm][m]; on = bvec[f_]
    k = s_ * 2 + on; S = np.bincount(k, r, 2 * NS); C = np.bincount(k, minlength=2 * NS)
    non, noff = C[1::2], C[0::2]; el = (non >= MIN_PAIRS) & (noff >= MIN_PAIRS)
    dl = S[1::2][el] / non[el] - S[0::2][el] / noff[el]
    pooled = float(r[on].mean() - r[~on].mean()) if on.any() and (~on).any() else float("nan")
    return {"setups": int(el.sum()), "share_pos": round(float((dl > 0).mean()), 4) if el.any() else float("nan"),
            "median_d": round(float(np.median(dl)), 4) if el.any() else float("nan"), "pooled_d": round(pooled, 4),
            "n_on": int(on.sum()), "n_off": int((~on).sum()), "per_setup": {SETUPS[i]: round(float(x), 3) for i, x in zip(np.flatnonzero(el), dl)}}


def pooled_bounds(bvec, R_, wn, nb=3000, mb=20):
    pm, a, r = R_; f_ = pf[pm]; m = win[f_] == wn; f_, r = f_[m], r[m]; on = bvec[f_]
    days, di = np.unique(dcode[f_], return_inverse=True); nd = len(days)
    St = np.bincount(di, np.where(on, r, 0.0), nd); nt = np.bincount(di, on.astype(float), nd); Sb = np.bincount(di, np.where(~on, r, 0.0), nd); nb_ = np.bincount(di, (~on).astype(float), nd)
    rng = np.random.default_rng(SEED); out = {"days": int(nd)}
    for nm, K in (("block", blocks(nd, nb, mb, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        with np.errstate(invalid="ignore", divide="ignore"):
            bs = St[K].sum(1) / nt[K].sum(1) - Sb[K].sum(1) / nb_[K].sum(1)
        bs = bs[np.isfinite(bs)]; out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
    return out


def shuffle_within(bvec, gid_fire, rng):
    """permute the booster among fires of the same group (setup-free: fire level, groups = day or quarter)."""
    o = np.lexsort((rng.random(nF), gid_fire)); base = np.lexsort((np.arange(nF), gid_fire)); out = np.empty(nF, bool); out[base] = bvec[o]; return out


B8_DAY = np.zeros(ND, bool); B8_DAY[dcode] = FX.B8.to_numpy(bool); QD = np.zeros(ND, np.int64); QD[dcode] = qtr


def shuffle_days_in_quarter(rng):
    """pre-seal review: B8 is day-constant → permute whole DAYS within their quarter, then map back to fires (keeps its day clustering)."""
    o = np.lexsort((rng.random(ND), QD)); base = np.lexsort((np.arange(ND), QD)); d2 = np.empty(ND, bool); d2[base] = B8_DAY[o]; return d2[dcode]


RES = {"seal": SEAL, "dry": DRY, "boosters": {}, "controls": {}}
for b in BOOST + CTRL:
    R_ = RQ if b == "B8" else RD; gfire = qtr if b == "B8" else dcode
    rec = {w_: read(BV[b], R_, w_) for w_ in ("MINE", "VERIFY", "HOLDOUT")}
    mi = rec["MINE"]; rec["first_test_pass"] = bool(mi["share_pos"] >= BAR["mine_share"] and mi["median_d"] >= BAR["mine_median"])
    if b in BOOST and rec["first_test_pass"]:
        rec["VERIFY_bounds"] = pooled_bounds(BV[b], R_, "VERIFY", mb=63 if b == "B8" else 20)   # B8 regimes last months (pre-seal review)
        rng = np.random.default_rng(SEED + 7); pl = []
        for _ in range(NPL):
            pl.append(read(shuffle_days_in_quarter(rng) if b == "B8" else shuffle_within(BV[b], gfire, rng), R_, "VERIFY")["median_d"])
        pl = np.asarray(pl); rec["placebo_VERIFY_median"] = {"mean": round(float(np.nanmean(pl)), 4), "sd": round(float(np.nanstd(pl)), 4), "p95": round(float(np.nanpercentile(pl, 95)), 4)}
        v = rec["VERIFY"]; bb = rec["VERIFY_bounds"]
        if v["median_d"] >= BAR["supported_median"] and v["share_pos"] >= BAR["mine_share"] and bb["block_bound"] > 0 and v["median_d"] > rec["placebo_VERIFY_median"]["p95"]:
            rec["verdict"] = "SUPPORTED"
        elif v["median_d"] > 0 and v["share_pos"] >= BAR["weak_share"] and bb["day_bound"] > 0:
            rec["verdict"] = "WEAK"
        else:
            rec["verdict"] = "NULL"
    elif b in BOOST:
        rec["verdict"] = "STOP"
    (RES["boosters"] if b in BOOST else RES["controls"])[b] = rec
    log(b, "MINE", {k: mi[k] for k in ("setups", "share_pos", "median_d", "pooled_d")}, "| VERIFY", {k: rec["VERIFY"][k] for k in ("share_pos", "median_d", "pooled_d")}, "|", rec.get("verdict", "control"))
RES["harness_suspect"] = bool(max(RES["controls"]["C1"]["MINE"]["share_pos"], RES["controls"]["C2"]["MINE"]["share_pos"]) < 0.55)   # spec check (weak: noise reaches 0.66)
json.dump(RES, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1, ensure_ascii=False)

# ── H9: booster gain in the ROUGH vs the SMOOTH Hurst tercile (cuts from MINE fires) ──
hu = FX.hurst.to_numpy(float); cut = np.nanquantile(hu[win == "MINE"], [1 / 3, 2 / 3]); RES["H9_cuts"] = [round(float(x), 4) for x in cut]
lo_, hi_ = (-np.inf, cut[0]), (cut[1], np.inf)


def h9(wn):
    xs = []
    for b in BOOST:
        R_ = RQ if b == "B8" else RD
        xs.append(read(BV[b], R_, wn, hu, lo_)["pooled_d"] - read(BV[b], R_, wn, hu, hi_)["pooled_d"])
    return float(np.nanmean(xs)), [round(x, 4) for x in xs]


def h9_bound(wn, nb=2000):
    """day-block bootstrap of the H9 statistic: per day sums of residual for booster x tercile x on/off."""
    sums = []
    for b in BOOST:
        pm, a, r = RQ if b == "B8" else RD; f_ = pf[pm]; m = (win[f_] == wn); f_, r = f_[m], r[m]; on = BV[b][f_]
        lo = hu[f_] < cut[0]; hi = hu[f_] >= cut[1]
        parts = []
        for grp in (lo & on, lo & ~on, hi & on, hi & ~on):
            parts.append((np.bincount(dcode[f_], np.where(grp, r, 0.0), ND), np.bincount(dcode[f_], grp.astype(float), ND)))
        sums.append(parts)
    used = np.zeros(ND, bool); used[np.unique(dcode[win == wn])] = True; days = np.flatnonzero(used); nd = len(days)
    rng = np.random.default_rng(SEED + 9); K = days[blocks(nd, nb, 20, rng)]; vals = np.zeros(nb)
    for parts in sums:
        mm = [p[0][K].sum(1) / p[1][K].sum(1) for p in parts]
        vals += (mm[0] - mm[1]) - (mm[2] - mm[3])
    vals /= len(BOOST); vals = vals[np.isfinite(vals)]
    return {"block_bound": round(float(np.percentile(vals, 100 * ALPHA)), 4), "day_note": "block bootstrap over event days, mean block 20"}


h_m, hx_m = h9("MINE"); RES["H9"] = {"MINE": round(h_m, 4), "MINE_per_booster": hx_m, "first_test_pass": bool(h_m > 0)}
if h_m > 0:
    h_v, hx_v = h9("VERIFY"); bb = h9_bound("VERIFY"); h_h, _ = h9("HOLDOUT")
    RES["H9"].update({"VERIFY": round(h_v, 4), "VERIFY_per_booster": hx_v, "HOLDOUT": round(h_h, 4), **bb,
                      "verdict": "SUPPORTED" if (h_v >= BAR["supported_median"] and bb["block_bound"] > 0) else ("WEAK" if h_v > 0 else "NULL")})
else:
    RES["H9"]["verdict"] = "STOP"
log("H9", RES["H9"])

# ── descriptive (no verdict) ──
DESC = {"map": {}, "plain_pct_2004_21": {}, "corr_boosters": None}
for v in CHAR:
    x = FX[v].to_numpy(float); q = np.nanquantile(x[win == "MINE"], [1 / 3, 2 / 3]); bins = {"low": (-np.inf, q[0]), "mid": (q[0], q[1]), "high": (q[1], np.inf)}
    DESC["map"][v] = {"cuts": [round(float(z), 4) for z in q]}
    for b in BOOST + CTRL:
        R_ = RQ if b == "B8" else RD
        DESC["map"][v][b] = {k: {w_: read(BV[b], R_, w_, x, lh)["pooled_d"] for w_ in ("MINE", "VERIFY", "HOLDOUT")} for k, lh in bins.items()}
hist = (win == "MINE") | (win == "VERIFY")
for b in BOOST + CTRL:
    DESC["plain_pct_2004_21"][b] = {f"{h}d": {"on": round(float(np.nanmean(PLAIN[h][hist & BV[b]])), 3), "off": round(float(np.nanmean(PLAIN[h][hist & ~BV[b]])), 3),
                                              "up%_on": round(float(np.nanmean(PLAIN[h][hist & BV[b]] > 0) * 100), 1), "up%_off": round(float(np.nanmean(PLAIN[h][hist & ~BV[b]] > 0) * 100), 1)} for h in PLAIN}
cm = pd.DataFrame({b: BV[b].astype(float) for b in BOOST + CTRL}).corr().round(3); DESC["corr_boosters"] = cm.to_dict()
DESC["by_year_pooled"] = {b: {int(y): round(float(np.nanmean(MF[(yr == y) & BV[b]]) - np.nanmean(MF[(yr == y) & ~BV[b]])), 3) for y in np.unique(yr)} for b in BOOST + CTRL}
RES["descriptive"] = DESC; RES["persistence_step0"] = json.load(open(f"{H}/data/persist.json"))
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False); log("done")
