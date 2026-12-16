"""RESID_DELTA_SHORT_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise returns; RA_DRY_LOOSE=1 also opens the first test)
Signal = resid_z at the close of t (features.py). Outcomes from the Book21 stitched frame, same chain, entry next open:
  H1 r3 = c[t+3] / o[t+1] − 1 (3 sessions), H2 r1 = c[t+1] / o[t+1] − 1 (1 session). Claimed side +.
Statistic: daily cross-sectional Spearman rank IC(resid_z, r) over the day's rows (≥ 50 names). Row valid if liquid (bk.liq), t+3 inside
the chain, no Book21 bad-print window on t, |log r| ≤ 0.7, and t+3 date inside the window (purged).
First test, each H on its own: MINE mean IC < +0.01 → STOP.
SUPPORTED = VERIFY mean IC ≥ 0.01 & MINE > 0 & block bound (daily IC, mean block 20, α 0.025) > 0 & ≥ 12 of the MINE+VERIFY years positive.
WEAK = VERIFY ≥ 0.005 & day bound > 0. Else NULL.
Descriptive: HOLDOUT; IC of raw 1m delta share and of the candle delta; overnight c[t]→o[t+1] (not executable); top − bottom decile
spread (bp/day, before a ~10 bp round-trip cost); years; price bands; IC of resid_z on r3 inside rows with |resid_z| ≥ 2."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]; BAR = SPEC["bar_numbers"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"

bk = Book21(first="2004-01-02", last="2026-12-31")
E = pd.read_parquet(f"{H}/data/rows.parquet"); row = E.row.to_numpy(np.int64); n = len(E); Dd = bk.D.astype(str)
assert (Dd[row] == E.d.to_numpy()).all()
o, c, ends = bk.o, bk.c, bk.ends_of
inside = row + 3 < ends[row]; r1i = np.where(inside, row + 1, row); r3i = np.where(inside, row + 3, row)
with np.errstate(all="ignore"):
    R3 = c[r3i] / o[r1i] - 1; R1 = c[r1i] / o[r1i] - 1; ON = o[r1i] / c[row] - 1
valid = inside & bk.liq[row] & ~bk.bad_window[row] & np.isfinite(R3) & (np.abs(np.log1p(R3)) <= 0.7) & (np.abs(np.log1p(ON)) <= 0.7) & (o[r1i] > 0)
win = np.full(n, "", dtype=object); d3 = Dd[r3i]
for k, (lo, hi) in W.items(): win[(E.d.to_numpy() >= lo) & (d3 <= hi) & valid] = k
if DRY:
    rg = np.random.default_rng(3); R3 = rg.normal(0, 0.04, n); R1 = rg.normal(0, 0.02, n); ON = rg.normal(0, 0.01, n)
dd = pd.factorize(E.d, sort=True)[0]; ND = dd.max() + 1; yr = np.asarray([int(x[:4]) for x in pd.unique(E.d.sort_values())])
day_year = np.zeros(ND, int); day_year[dd] = E.d.str[:4].astype(int).to_numpy(); day_win = np.full(ND, "", dtype=object)
for k in W: day_win[np.unique(dd[win == k])] = k
band = bk.band[row].astype(np.int64)
log("rows", n, "valid", int((win != "").sum()), "| DRY" if DRY else "")


def daily_ic(sig, ret, m):
    """Spearman IC per day over rows m (≥ 50 names); returns array of length ND (nan if absent)."""
    df = pd.DataFrame({"d": dd[m], "s": sig[m], "r": ret[m]})
    df = df[np.isfinite(df.s) & np.isfinite(df.r)]
    g = df.groupby("d"); cnt = g.size()
    df["rs"] = g.s.rank(); df["rr"] = g.r.rank()
    cm = df.groupby("d")[["rs", "rr"]].corr().unstack(); ic = cm[("rs", "rr")]   # review fix 1: explicit label
    out = np.full(ND, np.nan); keep = cnt[cnt >= 50].index; out[keep] = ic.reindex(keep).to_numpy(); return out


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bnd(x, nb=5000):
    x = x[np.isfinite(x)]; rng = np.random.default_rng(SEED); nd = len(x)
    return {"days": int(nd), "block_bound": round(float(np.percentile(x[blocks(nd, nb, 20, rng)].mean(1), 100 * ALPHA)), 5),
            "day_bound": round(float(np.percentile(x[rng.integers(0, nd, (nb, nd))].mean(1), 100 * ALPHA)), 5)}


def mean_in(ic, w): v = ic[day_win == w]; v = v[np.isfinite(v)]; return round(float(v.mean()), 5) if len(v) else None


def spread_bp(sig, ret, m):
    df = pd.DataFrame({"d": dd[m], "s": sig[m], "r": ret[m]}).dropna()
    q = df.groupby("d").s.rank(pct=True); top = df[q >= 0.9].groupby("d").r.mean(); bot = df[q <= 0.1].groupby("d").r.mean()
    return round(float((top - bot).mean() * 1e4), 2)


rz = E.resid_z.to_numpy(float); R = {"seal": SEAL, "dry": DRY}; IC = {}
for hn, Y in (("H1", R3), ("H2", R1)):
    ic = daily_ic(rz, Y, win != ""); IC[hn] = ic
    r = {"MINE": mean_in(ic, "MINE")}; r["first_test_pass"] = bool(LOOSE or (r["MINE"] or -1) >= BAR["first_test"])
    v = mean_in(ic, "VERIFY")
    yrs = {int(y): round(float(np.nanmean(ic[(day_year == y) & np.isfinite(ic)])), 4) for y in np.unique(day_year[np.isfinite(ic)])}
    mvy = [y for y in yrs if (day_win[(day_year == y)] != "HOLDOUT").any() and int(y) < 2022]
    r["years_pos_MV"] = f"{sum(yrs[y] > 0 for y in mvy)}/{len(mvy)}"
    if r["first_test_pass"]:
        r["VERIFY"] = v; r.update(bnd(ic[day_win == "VERIFY"]))
        npos = sum(yrs[y] > 0 for y in mvy)
        if v >= BAR["supported"] and r["MINE"] > 0 and r["block_bound"] > 0 and npos >= 12: r["verdict"] = "SUPPORTED"
        elif v >= BAR["weak"] and r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = v
    r["HOLDOUT_descriptive"] = mean_in(ic, "HOLDOUT"); r["by_year"] = yrs
    r["spread_top_bottom_decile_bp"] = {w: spread_bp(rz, Y, win == w) for w in W}
    r["IC_by_band_MV"] = {int(b): round(float(np.nanmean(daily_ic(rz, Y, (win != "") & (win != "HOLDOUT") & (band == b)))), 5) for b in range(3)}
    for nm, s_ in (("raw_dpct", E.dpct.to_numpy(float)), ("candle_dpct", E.cand_dpct.to_numpy(float))):
        ic2 = daily_ic(s_, Y, win != ""); r[f"{nm}_IC"] = {w: mean_in(ic2, w) for w in W}
    R[hn] = r; log(hn, {k: r[k] for k in r if k != "by_year"})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
ic_on = daily_ic(rz, ON, win != ""); R["overnight_IC_descriptive"] = {w: mean_in(ic_on, w) for w in W}
R["overnight_spread_bp"] = {w: spread_bp(rz, ON, win == w) for w in W}
ext = (win != "") & (np.abs(rz) >= 2)
R["extreme_rows_r3_mean_%"] = {f"{nm}_{w}": round(float(np.nanmean(R3[m_ & (win == w)]) * 100), 3) for nm, m_ in (("hidden_buy_z>=2", ext & (rz >= 2)), ("hidden_sell_z<=-2", ext & (rz <= -2)), ("all", win != "")) for w in W}
R["final"] = {"H1": R["H1"]["verdict"], "H2": R["H2"]["verdict"]}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done", R["final"], R["overnight_IC_descriptive"])
