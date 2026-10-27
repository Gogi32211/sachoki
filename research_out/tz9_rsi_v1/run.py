"""TZ9_RSI_V1 — T-Z-Z-T-Z-T-Z-Z-T from RSI<40 with a higher last RSI, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/tz9_rsi_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC = 0.05 / 2, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 2); NB, MB = 5000, 20; PAT = "TZZTZTZZT"; L = 9

X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(t_sig,'') t, coalesce(z_sig,'') z, rsi_14 r FROM bars WHERE universe <> 'index'
  QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); dirn = np.where(X.t.to_numpy() != "", "T", np.where(X.z.to_numpy() != "", "Z", "-")); r = X.r.to_numpy(float)
code = np.zeros(n, np.int64); full = np.ones(n, bool); allr40 = np.ones(n, bool)
for k in range(L):                                  # k bars back; code = the 9-bar string as a base-3 number
    sh = np.r_[np.full(k, "-", dtype=object), dirn[:n - k]] if k else dirn
    same = np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]] if k else np.ones(n, bool)
    full &= same & (sh != "-"); code += np.where(sh == "T", 1, 0) * (2 ** k)
    rk = np.r_[np.full(k, np.nan), r[:n - k]] if k else r; allr40 &= np.nan_to_num(rk, nan=99) < 40
target = sum((1 if PAT[L - 1 - k] == "T" else 0) * (2 ** k) for k in range(L))
r0 = np.r_[np.full(L - 1, np.nan), r[:n - L + 1]]; rpath = full & (r0 < 40) & (r > r0)
pat = full & (code == target)


def dedup(m):
    m = m.copy(); last_t, last_i = None, -10**9
    for i in np.flatnonzero(m):
        if tk[i] == last_t and i - last_i <= 8: m[i] = False
        else: last_t, last_i = tk[i], i
    return m


EV = dedup(pat & rpath); CTRL = rpath & ~pat; STRICT = dedup(pat & rpath & allr40); PONLY = dedup(pat)
Bk = Book2(seed=20261204, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy()
okh = np.isfinite(hi); ii = np.where(okh, hi, 0).astype(np.int64)
elig = okh & Bk.ok[ii]; A = np.where(elig, Bk.A2[ii], np.nan); he = np.where(okh, Bk.horizon_end[ii], ""); D = X.d.to_numpy(); band = np.where(okh, Bk.band[ii], -1)
inM = (D >= W["MINE"][0]) & (he <= W["MINE"][1]) & np.isfinite(A); inV = (D >= W["VERIFY"][0]) & (he <= W["VERIFY"][1]) & np.isfinite(A)
Y = D.astype("U4"); log("events", {k: int((m & (inM | inV)).sum()) for k, m in (("EV", EV), ("CTRL", CTRL), ("STRICT", STRICT), ("PATTERN_ONLY", PONLY))})


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); Lb = rng.geometric(1 / MB); kk = min(Lb, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


def evaluate(name, hi_m, lo_m, thr, seed):
    hv = hi_m & inV; days = np.unique(D[hv | (lo_m & inV if lo_m is not None else False)]); di = np.searchsorted(days, D)
    S1 = np.bincount(di[hv], A[hv], len(days)); N1 = np.bincount(di[hv], None, len(days)).astype(float)
    BW = block_W(len(days), seed)
    if lo_m is None:
        est = S1.sum() / N1.sum(); bb = (BW @ S1) / (BW @ N1); mine = float(A[hi_m & inM].mean())
        yy = pd.Series(A[hi_m & (inM | inV)]).groupby(Y[hi_m & (inM | inV)]).mean()
    else:
        lv = lo_m & inV; S0 = np.bincount(di[lv], A[lv], len(days)); N0 = np.bincount(di[lv], None, len(days)).astype(float)
        est = S1.sum() / N1.sum() - S0.sum() / N0.sum()
        with np.errstate(invalid="ignore", divide="ignore"):
            bb = (BW @ S1) / (BW @ N1) - (BW @ S0) / (BW @ N0)
        mine = float(A[hi_m & inM].mean() - A[lo_m & inM].mean())
        a = pd.Series(A[hi_m & (inM | inV)]).groupby(Y[hi_m & (inM | inV)]).mean(); b = pd.Series(A[lo_m & (inM | inV)]).groupby(Y[lo_m & (inM | inV)]).mean()
        yy = (a - b).dropna()
    vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    rec = {"n_verify": int(hv.sum()), "n_mine": int((hi_m & inM).sum()), "verify": round(float(est), 3), "mine": round(mine, 3),
           "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3), "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3),
           "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0), "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}",
           "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3), "verify_days": int(len(np.unique(D[hv]))),
           "verify_tickers": int(len(np.unique(tk[hv]))), "years": yy.round(2).to_dict()}
    ok = (est >= thr and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["verify_days"] >= 200
          and rec["verify_tickers"] >= 100 and share <= 0.25)
    rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= thr / 2 and rec["block_bound_95"] > 0) else "FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


R = {"seal": SEAL, "tests": {"T1": evaluate("T1", EV, None, 0.5, 20261204), "T2": evaluate("T2", EV, CTRL, 0.5, 20261214)}}
R["descriptive"] = {nm: {"mine": round(float(A[m & inM].mean()), 3), "verify": round(float(A[m & inV].mean()), 3), "n": int((m & (inM | inV)).sum())}
                    for nm, m in (("control_same_rsi_path", CTRL), ("strict_all9_rsi_lt40", STRICT), ("pattern_only", PONLY))}
R["descriptive"]["bands_verify"] = {lab: round(float(A[EV & inV & (band == b)].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (EV & inV & (band == b)).sum() >= 20}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("descriptive", R["descriptive"]); log("done", {k: v["verdict"] for k, v in R["tests"].items()})
