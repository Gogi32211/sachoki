"""ZZZ_FIRST_T_V1 — the first T after a run of Z bars, Protocol v2 (spec.json).
usage: backend/.venv/bin/python research_out/zzz_first_t_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from book2 import Book2

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC = 0.05 / 3, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 3); NB, MB = 5000, 20
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(is_pivot_low_3,0) pl, coalesce(swing_type_3,'') sw, rsi_14 r
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); isT = X.t.to_numpy() != ""; isZ = (~isT) & (X.z.to_numpy() != "")
def lag(a, k, fill):
    out = np.r_[np.full(k, fill), a[:n - k]]; out[~np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]] = fill; return out
zrun = lambda L: np.all([lag(isZ, k, False) for k in range(1, L + 1)], axis=0)
E3 = isT & zrun(3); E5 = isT & zrun(5); OT = isT & ~E3
pl = X.pl.to_numpy().astype(bool); sw = X.sw.to_numpy()
piv_any = np.any([lag(pl, k, False) for k in (1, 2, 3)], axis=0)
piv_LL = np.any([lag(pl & (sw == "LL"), k, False) for k in (1, 2, 3)], axis=0); piv_HL = np.any([lag(pl & (sw == "HL"), k, False) for k in (1, 2, 3)], axis=0)
Bk = Book2(seed=20261205, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy()
okh = np.isfinite(hi); ii = np.where(okh, hi, 0).astype(np.int64); elig = okh & Bk.ok[ii]
A = np.where(elig, Bk.A2[ii], np.nan); he = np.where(okh, Bk.horizon_end[ii], ""); D = X.d.to_numpy(); band = np.where(okh, Bk.band[ii], -1); Y = D.astype("U4")
inM = (D >= W["MINE"][0]) & (he <= W["MINE"][1]) & np.isfinite(A); inV = (D >= W["VERIFY"][0]) & (he <= W["VERIFY"][1]) & np.isfinite(A)
log("events", {k: int((m & (inM | inV)).sum()) for k, m in (("E3", E3), ("E5", E5), ("other_T", OT))})


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); Lb = rng.geometric(1 / MB); kk = min(Lb, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


def evaluate(name, h, lo, seed):
    hv = h & inV; lv = (lo & inV) if lo is not None else np.zeros(n, bool); days = np.unique(D[hv | lv]); di = np.searchsorted(days, D)
    S1 = np.bincount(di[hv], A[hv], len(days)); N1 = np.bincount(di[hv], None, len(days)).astype(float); BW = block_W(len(days), seed)
    if lo is None:
        est = S1.sum() / N1.sum(); bb = (BW @ S1) / (BW @ N1); mine = float(A[h & inM].mean()); yy = pd.Series(A[h & (inM | inV)]).groupby(Y[h & (inM | inV)]).mean()
    else:
        S0 = np.bincount(di[lv], A[lv], len(days)); N0 = np.bincount(di[lv], None, len(days)).astype(float)
        est = S1.sum() / N1.sum() - S0.sum() / N0.sum()
        with np.errstate(invalid="ignore", divide="ignore"):
            bb = (BW @ S1) / (BW @ N1) - (BW @ S0) / (BW @ N0)
        mine = float(A[h & inM].mean() - A[lo & inM].mean())
        yy = (pd.Series(A[h & (inM | inV)]).groupby(Y[h & (inM | inV)]).mean() - pd.Series(A[lo & (inM | inV)]).groupby(Y[lo & (inM | inV)]).mean()).dropna()
    vy = yy[(yy.index >= "2013") & (yy.index <= "2020")]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    rec = {"n_verify": int(hv.sum()), "verify": round(float(est), 3), "mine": round(mine, 3), "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3),
           "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3), "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0),
           "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}", "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3),
           "verify_days": int(len(np.unique(D[hv]))), "verify_tickers": int(len(np.unique(tk[hv]))), "years": yy.round(2).to_dict()}
    ok = (est >= 0.5 and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
    rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= 0.25 and rec["block_bound_95"] > 0) else "FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


R = {"seal": SEAL, "tests": {"T1": evaluate("T1", E3, None, 20261205), "T2": evaluate("T2", E5, None, 20261215), "T3": evaluate("T3", E3, OT, 20261225)}}
el = inM | inV; basepl = float(np.mean(pl[el]))
R["identification"] = {nm: {"pivot_low_in_e-3..e-1_%": round(float(piv_any[m & el].mean() * 100), 1), "LL_%": round(float(piv_LL[m & el].mean() * 100), 1),
                            "HL_%": round(float(piv_HL[m & el].mean() * 100), 1), "base_bar_is_pivot_low_%": round(basepl * 100, 1),
                            "HINDSIGHT_A2_verify_proved_pivot": round(float(A[m & inV & piv_any].mean()), 3), "HINDSIGHT_A2_verify_no_pivot": round(float(A[m & inV & ~piv_any].mean()), 3)}
                       for nm, m in (("E3", E3), ("E5", E5))}
r = X.r.to_numpy(float); rb = np.select([r < 30, r < 40, r < 50], ["<30", "30-40", "40-50"], ">=50")
R["E3_rsi_verify"] = {b: [round(float(A[E3 & inV & (rb == b)].mean()), 3), int((E3 & inV & (rb == b)).sum())] for b in ("<30", "30-40", "40-50", ">=50")}
R["E3_bands_verify"] = {lab: round(float(A[E3 & inV & (band == b)].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("identification", R["identification"]); log("rsi", R["E3_rsi_verify"], "bands", R["E3_bands_verify"]); log("done", {k: v["verdict"] for k, v in R["tests"].items()})
