"""ZZTT_PIVOT_V1 — Z [Z] T T and Z Z [T] T with entry after the 3-3 pivot confirms, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/zztt_pivot_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC = 0.05 / 2, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 2); NB, MB = 5000, 20
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(is_pivot_low_3,0) pl, coalesce(swing_type_3,'') sw, rsi_14 r
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); isT = X.t.to_numpy() != ""; isZ = (~isT) & (X.z.to_numpy() != "")
pl = X.pl.to_numpy().astype(bool); sw = X.sw.to_numpy(); r = X.r.to_numpy(float)
def lag(a, k, fill):
    out = np.r_[np.full(k, fill), a[:n - k]]; out[~np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]] = fill; return out
def lead(a, k, fill):
    out = np.r_[a[k:], np.full(k, fill)]; out[~np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)]] = fill; return out
ZZTT = lag(isZ, 3, False) & lag(isZ, 2, False) & lag(isT, 1, False) & isT          # at bar e
V1e = ZZTT & lag(pl, 2, False); V2e = ZZTT & lag(pl, 1, False)
V1 = lag(V1e, 1, False); V2 = lag(V2e, 2, False)                                    # move the event to its confirmation bar
lab1 = lag(lag(sw, 2, ""), 1, ""); lab2 = lag(lag(sw, 1, ""), 2, ""); rp1 = lag(lag(r, 2, np.nan), 1, np.nan); rp2 = lag(lag(r, 1, np.nan), 2, np.nan)
Bk = Book2(seed=20261206, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy()
okh = np.isfinite(hi); ii = np.where(okh, hi, 0).astype(np.int64); elig = okh & Bk.ok[ii]
A = np.where(elig, Bk.A2[ii], np.nan); he = np.where(okh, Bk.horizon_end[ii], ""); D = X.d.to_numpy(); band = np.where(okh, Bk.band[ii], -1); Y = D.astype("U4")
inM = (D >= W["MINE"][0]) & (he <= W["MINE"][1]) & np.isfinite(A); inV = (D >= W["VERIFY"][0]) & (he <= W["VERIFY"][1]) & np.isfinite(A)
log("events", {k: int((m & (inM | inV)).sum()) for k, m in (("V1", V1), ("V2", V2), ("ZZTT", ZZTT))})


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); Lb = rng.geometric(1 / MB); kk = min(Lb, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


def evaluate(name, h, seed):
    hv = h & inV; days = np.unique(D[hv]); di = np.searchsorted(days, D[hv])
    S1 = np.bincount(di, A[hv], len(days)); N1 = np.bincount(di, None, len(days)).astype(float); BW = block_W(len(days), seed)
    est = S1.sum() / N1.sum(); bb = (BW @ S1) / (BW @ N1); mine = float(A[h & inM].mean())
    yy = pd.Series(A[h & (inM | inV)]).groupby(Y[h & (inM | inV)]).mean(); vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]
    pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    rec = {"n_verify": int(hv.sum()), "n_mine": int((h & inM).sum()), "verify": round(float(est), 3), "mine": round(mine, 3),
           "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3), "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3),
           "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0), "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}",
           "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3), "verify_days": int(len(days)),
           "verify_tickers": int(len(np.unique(tk[hv]))), "years": yy.round(2).to_dict()}
    ok = (est >= 0.5 and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
    rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= 0.25 and rec["block_bound_95"] > 0) else "FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


R = {"seal": SEAL, "tests": {"T1_V1": evaluate("T1 V1 Z[Z]TT", V1, 20261206), "T2_V2": evaluate("T2 V2 ZZ[T]T", V2, 20261216)}}
mv = lambda m: [round(float(A[m & inM].mean()), 3), round(float(A[m & inV].mean()), 3), int((m & (inM | inV)).sum())]
rbin = lambda x: np.select([x < 30, x < 40, x < 50], ["<30", "30-40", "40-50"], ">=50")
R["descriptive [MINE, VERIFY, n]"] = {"ZZTT_plain": mv(ZZTT), "V1_LL": mv(V1 & (lab1 == "LL")), "V1_HL": mv(V1 & (lab1 == "HL")),
                                       "V2_LL": mv(V2 & (lab2 == "LL")), "V2_HL": mv(V2 & (lab2 == "HL")),
                                       **{f"V1_rsi{b}": mv(V1 & (rbin(rp1) == b)) for b in ("<30", "30-40", "40-50", ">=50")},
                                       **{f"V2_rsi{b}": mv(V2 & (rbin(rp2) == b)) for b in ("<30", "30-40", "40-50", ">=50")},
                                       **{f"V1_band{b}": mv(V1 & (band == b)) for b in (0, 1, 2)}, **{f"V2_band{b}": mv(V2 & (band == b)) for b in (0, 1, 2)}}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in R["descriptive [MINE, VERIFY, n]"].items(): print(f"  {k:14s} {v}")
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
