"""LPS_FAKE_FWD_V1 — the frozen forward read of LPS_AFTER_FAKE_V1 (user 2026-12-11 "ki, orive forward daბeჭde").
H2 (booster): a 🏛 TR LPS within 40 sessions after a FAKE ▭ box exit DOWN (spring → LPS, the AMD 2026 path).
H1 (veto):    a 🏛 TR LPS within 40 sessions after a FAKE ▭ box exit UP (upthrust → LPS).
Measured on the nightly analytics lake (bars_1d.parquet + atom 'T|🏛 TR|LPS'), events dated EVENT_LO … EVENT_HI, liquid-500 days.
Read ONCE on the read date with the sealed spec; --dry runs the same code on a past window (code check only, no verdict).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/lps_fake_fwd_v1/read.py <seal16> [--dry 2023-01-02 2025-06-30]"""
import hashlib, json, os, sys, time
import numpy as np, pandas as pd, pyarrow.parquet as pq
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/fake_break_v1"); sys.path.insert(0, f"{RO}/swing_laws_mtf")
import logging; logging.disable(logging.WARNING)
from book2 import block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json"))
DRY = "--dry" in sys.argv
LO, HI = (sys.argv[sys.argv.index("--dry") + 1], sys.argv[sys.argv.index("--dry") + 2]) if DRY else (SPEC["events"]["from"], SPEC["events"]["to"])
QS = np.array(SPEC["cells"]["atr_quintile_cuts"]); ALPHA = SPEC["tests"]["alpha"]; WINB = 40
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def main():
    from features import exits_of                                  # research_out/fake_break_v1/features.py — the ▭ box exit detector
    from analytics import paths
    from analytics.engine import Store
    start = (pd.Timestamp(LO) - pd.Timedelta(days=700)).strftime("%Y-%m-%d")
    end_needed = (pd.Timestamp(HI) + pd.Timedelta(days=120)).strftime("%Y-%m-%d")
    pf = pq.ParquetFile(paths.BARS); off = 0; parts = []
    for g in range(pf.metadata.num_row_groups):
        T = pf.read_row_group(g, columns=["ticker", "d", "open", "high", "low", "close", "volume", "atr_14", "avg_vol_20d"]).to_pandas()
        T["abs"] = np.arange(off, off + len(T)); off += len(T)
        parts.append(T[(T.d >= start) & (T.d <= end_needed)])
    B = pd.concat(parts, ignore_index=True); del parts
    log("lake rows in range", len(B), "| lake last day", B.d.max())
    tk = B.ticker.to_numpy(); n = len(B)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    o, h, l, c, v = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))
    dv = c * B.avg_vol_20d.to_numpy(float); liq = (c >= 8) & (dv >= 3e6) & np.isfinite(dv)
    rk = pd.Series(np.where(liq, dv, np.nan)).groupby(B.d.to_numpy()).rank(ascending=False, method="first").to_numpy()
    L500 = liq & (rk <= 500)
    ends_of = np.repeat(ends, ends - starts); pos_in = np.arange(n) - np.repeat(starts, ends - starts)
    # ▭ box exits (same detector as FAKE_BREAK_V1) on every series with a liquid-500 day in the event window
    inwin = (B.d >= LO).to_numpy() & (B.d <= HI).to_numpy()
    want = set(np.unique(tk[L500 & inwin]))
    FU = np.zeros(n, bool); FD = np.zeros(n, bool); nexit = 0
    for s, e in zip(starts, ends):
        if tk[s] not in want or e - s < 60: continue
        for x in exits_of(h[s:e], l[s:e], c[s:e], v[s:e]):
            t, up, k = s + x[0], x[1], x[12]
            if not L500[t]: continue
            nexit += 1
            if k <= 5 and t + k < ends_of[t]:
                (FU if up else FD)[t + k] = True
    log("box exits on liquid-500 days", nexit, "| fake re-entries up / down", int(FU.sum()), int(FD.sum()))
    def win_any(f):
        cs = np.r_[0, np.cumsum(f)]; j = np.arange(n); lo = np.maximum(j - WINB, j - pos_in)
        return (cs[np.maximum(j, lo)] - cs[lo]) > 0
    WU, WD = win_any(FU), win_any(FD)
    st = Store.get(); LPS = np.zeros(n, bool)
    lr = np.asarray(st.atom_rows("T|🏛 TR|LPS")); pos = pd.Series(np.arange(n), index=B["abs"].to_numpy())
    hit = pos.reindex(lr).dropna().astype(int).to_numpy(); LPS[hit] = True
    # outcomes: h20 next open → close t+20 (same series), market = same-day mean of liquid-500 h20
    idx = np.arange(n); ok20 = idx + 20 < ends_of
    h20 = np.full(n, np.nan); h20[ok20] = (c[idx[ok20] + 20] / o[idx[ok20] + 1] - 1) * 100
    m_ = L500 & np.isfinite(h20); MK = pd.Series(h20[m_]).groupby(B.d.to_numpy()[m_]).mean().reindex(B.d.to_numpy()).to_numpy()
    M = h20 - MK
    st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[starts] = np.nan
    cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
    seam = (cb[np.minimum(idx + 22, n)] - cb[np.maximum(idx - 20, 0)]) > 0
    ev = np.flatnonzero(LPS & L500 & inwin & np.isfinite(M) & ~seam)
    atrp = B.atr_14.to_numpy(float) / c
    cell = np.where(c >= 89, 2, np.where(c >= 21, 1, 0)) * 5 + np.searchsorted(QS, atrp)
    E = pd.DataFrame({"d": B.d.to_numpy()[ev], "tk": tk[ev], "M": M[ev], "raw": h20[ev], "cell": cell[ev], "fu": WU[ev], "fd": WD[ev]})
    base = ~E.fu & ~E.fd
    bm = E[base].groupby("cell").M.agg(["mean", "size"]); bm = bm[bm["size"] >= 20]["mean"]
    E["PC"] = E.M - E.cell.map(bm)
    res = {"seal": SEAL, "dry": DRY, "window": [LO, HI], "lake_last_day": B.d.max(), "n_lps": int(len(E)), "n_base": int(base.sum()), "tests": {}}
    for hh, col, side in (("H2_booster_spring_LPS", "fd", 1), ("H1_veto_upthrust_LPS", "fu", -1)):
        A = E[E[col] & E.PC.notna()]
        if len(A) < 20:
            res["tests"][hh] = {"n": int(len(A)), "verdict": "NOT_SHOWN (fewer than 20 events)"}; continue
        x = A.PC.to_numpy(); d = A.d.to_numpy(); mean = float(x.mean())
        bb = block_bound(x, d, ALPHA, side); db = day_bound(x, d, ALPHA, side); days = int(len(np.unique(d)))
        if side > 0:
            v_ = "SUPPORTED" if mean >= 0.19 and bb > 0 and days >= 100 else ("WEAK" if mean >= 0.095 and db > 0 else "NULL")
        else:
            v_ = "SUPPORTED" if mean <= -0.19 and bb < 0 and days >= 100 else ("WEAK" if mean <= -0.095 and db < 0 else "NULL")
        yrs = {y: round(float(g.PC.mean()), 3) for y, g in A.groupby(A.d.str[:4])}
        res["tests"][hh] = {"n": int(len(A)), "days": days, "tickers": int(A.tk.nunique()), "mean_PC": round(mean, 3), "median_PC": round(float(np.median(x)), 3),
                            "raw_mean": round(float(A.raw.mean()), 3), "M_vs_market": round(float(A.M.mean()), 3), "bound": round(bb, 3), "day_bound": round(db, 3),
                            "yearly": yrs, "verdict": ("DRY (no verdict) — would be " + v_) if DRY else v_}
        log(hh, res["tests"][hh])
    res["base_M_vs_market"] = round(float(E[base].M.mean()), 3)
    json.dump(res, open(f"{H}/{'DRY' if DRY else 'RESULT'}.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("end")


if __name__ == "__main__":
    main()
