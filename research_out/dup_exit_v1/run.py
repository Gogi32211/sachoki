"""DUP_EXIT_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015

@njit(cache=True)
def sim(o, h, l, c, atrp, ends_of, idx, flag, use_flag):
    """idx = signal-bar row indices; entry at open[idx+1]. Returns (ret, exit_bar_offset, exited_by_flag)."""
    n = len(idx); ret = np.full(n, np.nan); xoff = np.zeros(n, np.int64); byflag = np.zeros(n, np.bool_)
    for t in range(n):
        b = idx[t]; j = ends_of[b] - 1
        if b + 1 > j: continue
        e = o[b + 1] * (1 + S_); pk = e; hd = e * 0.85
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); end = min(b + 61, j + 1); r = np.nan; done = False; q = b + 1
        for q in range(b + 1, end):
            if use_flag and q > b + 1 and flag[q - 1]:
                r = o[q] / e - 1 - S_; done = True; byflag[t] = True; break
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S_; done = True; break
            if l[q] <= hd: r = -0.15 - S_; done = True; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S_; done = True; break
            if l[q] <= ts: r = ts / e - 1 - S_; done = True; break
        if not done:
            r = c[end - 1] / e - 1 - S_; q = end - 1
        ret[t] = r; xoff[t] = q - b
    return ret, xoff, byflag

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts)
o, h, l, c = (B[x].to_numpy(float) for x in "ohlc"); atrp = B.atr.to_numpy(float) / c
P = pd.read_parquet(f"{R}/data/pd_seq.parquet"); P["key"] = P.ticker + "|" + P.date
key = pd.Series(tk + "|" + B.d.to_numpy()); pos = pd.Series(np.arange(n), index=key.to_numpy())
pm = pd.Series(P.pd_bear.to_numpy(), index=P.key.to_numpy())
bear = key.map(pm).fillna("").to_numpy()
fDUP = np.array([("DUP" in s) for s in bear]); fDUU = np.array([("DUU" in s) for s in bear]); fANY = fDUP | fDUU
O = pd.read_parquet(f"{R}/data/opportunities_pprtv_fixed_2026-10-11.parquet", columns=["ticker", "sig_date", "sig_close", "family"])
O = O[(O.sig_close >= 21) & (O.sig_date >= "2021-10-01") & (O.sig_date <= "2026-09-10")].drop_duplicates(["ticker", "sig_date"])
O["key"] = O.ticker + "|" + O.sig_date.astype(str).str[:10]; O["idx"] = O.key.map(pos); O = O[O.idx.notna()].reset_index(drop=True)
idx = O.idx.to_numpy(int); log("trades", len(O), "| flags on DB rows: DUP", int(fDUP.sum()), "DUU", int(fDUU.sum()))
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); E["key"] = E.ticker + "|" + E.date
O["ev_n"] = O.key.map(pd.Series(E.ev_n.to_numpy(), index=E.key.to_numpy())).to_numpy()
gg = B.groupby("ticker", sort=False); up = (gg.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()) > gg.c.transform(lambda s: s.ewm(span=200, adjust=False).mean())).to_numpy()
O["up"] = up[idx]
retA, offA, _ = sim(o, h, l, c, atrp, ends_of, idx, fANY, False)
d = O.sig_date.astype(str).str[:10].to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
days, dix = np.unique(d, return_inverse=True); K = 3; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(1021)
rows = []
for name, fl in (("DUP", fDUP), ("DUU", fDUU), ("DUP|DUU", fANY)):
    retB, offB, byf = sim(o, h, l, c, atrp, ends_of, idx, fl, True)
    delta = retB - retA; aff = byf & np.isfinite(delta)
    def mean_ci(mask):
        s = mask & np.isfinite(delta); ys = np.bincount(dix[s], weights=delta[s], minlength=len(days)); ns = np.bincount(dix[s], minlength=len(days))
        keep = ns > 0; ys, ns = ys[keep], ns[keep]; I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1)
        return float(delta[s].mean()), *np.percentile(bs, [Q, 100 - Q])
    allV = mean_ci(VER); affV = mean_ci(VER & aff); affM = mean_ci(MINE & aff)
    yrs = {yy: float(np.nanmean(delta[aff & (yr == yy)])) if (aff & (yr == yy)).sum() >= 50 else np.nan for yy in ("2022", "2023", "2024", "2025", "2026")}
    nAff = int((VER & aff).sum()); flood = pd.Series(O.ticker.to_numpy()[VER & aff]).value_counts(normalize=True).iloc[0] if nAff else np.nan
    pf = lambda r: float(r[r > 0].sum() / max(-r[r < 0].sum(), 1e-9))
    rA, rB = retA[VER & aff], retB[VER & aff]
    r = {"exit": name, "affected_V": nAff, "share_V_%": nAff / VER.sum() * 100, "MINE_aff_pp": affM[0] * 100,
         "VERIFY_all_pp": allV[0] * 100, "VERIFY_aff_pp": affV[0] * 100, "lo": affV[1] * 100, "hi": affV[2] * 100,
         **{k_: v * 100 for k_, v in yrs.items()}, "medA": np.nanmedian(rA) * 100, "medB": np.nanmedian(rB) * 100, "pfA": pf(rA), "pfB": pf(rB),
         "bars_to_exit_med": float(np.median(offB[VER & aff])), "flood": flood,
         "PASS": bool(affV[1] > 0 and sum(v > 0 for v in yrs.values() if np.isfinite(v)) >= 4 and nAff >= 500 and flood <= 0.2)}
    rows.append(r)
    # cuts (VERIFY, affected): by evidence count at signal and by regime
    ev = O.ev_n.to_numpy(float); upv = O.up.to_numpy(bool)
    cut = {f"ev{lab}": float(np.nanmean(delta[VER & aff & m]) * 100) for lab, m in (("0-1", ev <= 1), ("2-3", (ev >= 2) & (ev <= 3)), ("4+", ev >= 4))}
    cut.update({"UP": float(np.nanmean(delta[VER & aff & upv]) * 100), "DOWN": float(np.nanmean(delta[VER & aff & ~upv]) * 100)})
    print(name, "cuts (pp):", {k_: round(v, 2) for k_, v in cut.items()}, flush=True)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 260); print(T.round(3).to_string(index=False)); print("PASS", int(T.PASS.sum()), "/", K)
print("book arm A (VERIFY, all trades): mean %.2f pp median %.2f win %.1f%% n %d" % (np.nanmean(retA[VER]) * 100, np.nanmedian(retA[VER]) * 100, (retA[VER] > 0).mean() * 100, int(VER.sum())))
