"""OPTIONS_FLOW_V1 — per-underlying daily option features (no outcomes): call/put volume, PCR, PCR_z, CALL_X, parity spot,
ATM call IV, XZZ skew. Definitions in spec.json. → data/features.parquet
usage: backend/.venv/bin/python research_out/options_flow_v1/features.py"""
import os, time
from multiprocessing import Pool
import numpy as np, pandas as pd
from scipy.special import ndtr

H = os.path.dirname(os.path.abspath(__file__)); SRC = "/Volumes/QUANT_RESEARCH/source_data/options_daily"; R = 0.043
os.makedirs(f"{H}/data", exist_ok=True)


def bs(S, K, T, sig, call):
    v = sig * np.sqrt(T); d1 = (np.log(S / K) + (R + 0.5 * sig * sig) * T) / v; d2 = d1 - v; dk = K * np.exp(-R * T)
    return np.where(call, S * ndtr(d1) - dk * ndtr(d2), dk * ndtr(-d2) - S * ndtr(-d1))


def iv(price, S, K, T, call):
    dk = K * np.exp(-R * T); lo_b = np.where(call, np.maximum(S - dk, 0), np.maximum(dk - S, 0)); hi_b = np.where(call, S, dk)
    ok = (price > lo_b) & (price < hi_b) & (T > 0)
    a = np.full(len(price), 0.01); b = np.full(len(price), 5.0)
    for _ in range(60):
        m = 0.5 * (a + b); p = bs(S, K, T, m, call); up = p > price; b = np.where(up, m, b); a = np.where(up, a, m)
    return np.where(ok, 0.5 * (a + b), np.nan)


def one(u):
    f = f"{SRC}/{u}.parquet"
    if not os.path.exists(f):
        return None
    X = pd.read_parquet(f, columns=["contract", "type", "strike", "expiration", "date", "c", "v"])
    X = X[X.contract.str[2:-15] == u]
    if X.empty:
        return None
    vol = X.groupby(["date", "type"]).v.sum().unstack(fill_value=0).reindex(columns=["c", "p"], fill_value=0)
    out = pd.DataFrame({"u": u, "d": vol.index.astype(str), "cv": vol["c"].to_numpy(), "pv": vol["p"].to_numpy()})
    # IV block: expiry with DTE in [20, 60] nearest 30, traded contracts only
    X = X[(X.v > 0) & (X.c > 0)].copy()
    X["dte"] = (pd.to_datetime(X.expiration) - pd.to_datetime(X.date)).dt.days
    E = X[(X.dte >= 20) & (X.dte <= 60)]
    if not E.empty:
        ex = E[["date", "expiration", "dte"]].drop_duplicates(); ex["k"] = (ex.dte - 30).abs()
        ex = ex.sort_values(["date", "k", "dte"]).drop_duplicates("date")
        E = E.merge(ex[["date", "expiration"]], on=["date", "expiration"])
        C = E[E.type == "c"][["date", "strike", "c", "dte"]]; P = E[E.type == "p"][["date", "strike", "c"]]
        PR = C.merge(P, on=["date", "strike"], suffixes=("_c", "_p"))
        if not PR.empty:
            PR["T"] = PR.dte / 365.0; PR["S"] = PR.c_c - PR.c_p + PR.strike * np.exp(-R * PR["T"]); PR["g"] = (PR.c_c - PR.c_p).abs()
            SP = PR.sort_values(["date", "g"]).drop_duplicates("date")[["date", "S", "T"]]
            C2 = C.merge(SP, on="date"); C2["dist"] = (C2.strike - C2.S).abs()
            A = C2.sort_values(["date", "dist"]).drop_duplicates("date")
            A = A.assign(iv_atm=iv(A.c.to_numpy(), A.S.to_numpy(), A.strike.to_numpy(), A["T"].to_numpy(), np.ones(len(A), bool)))
            P2 = P.merge(SP, on="date"); P2["m"] = P2.strike / P2.S; P2 = P2[(P2.m >= 0.85) & (P2.m <= 0.95)]; P2["dist"] = (P2.m - 0.90).abs()
            Q = P2.sort_values(["date", "dist"]).drop_duplicates("date")
            Q = Q.assign(iv_otm_put=iv(Q.c.to_numpy(), Q.S.to_numpy(), Q.strike.to_numpy(), Q["T"].to_numpy(), np.zeros(len(Q), bool)))
            F = SP.merge(A[["date", "iv_atm"]], on="date", how="left").merge(Q[["date", "iv_otm_put"]], on="date", how="left")
            F["skew"] = F.iv_otm_put - F.iv_atm
            out = out.merge(F.rename(columns={"date": "d"})[["d", "S", "T", "iv_atm", "skew"]], on="d", how="left")
    for k in ("S", "T", "iv_atm", "skew"):
        if k not in out:
            out[k] = np.nan
    out = out.sort_values("d").reset_index(drop=True)
    tot = (out.cv + out.pv).astype(float); out["pcr"] = np.where(tot > 0, out.pv / tot.where(tot > 0, 1), np.nan)
    pm = out.pcr.shift(1).rolling(60, min_periods=40).mean(); ps = out.pcr.shift(1).rolling(60, min_periods=40).std()
    out["pcr_z"] = (out.pcr - pm) / ps.where(ps > 0)
    cm = out.cv.astype(float).shift(1).rolling(20, min_periods=15).mean()
    out["call_x"] = np.where(cm >= 100, out.cv / cm.where(cm > 0, 1), np.nan)
    return out


if __name__ == "__main__":
    t0 = time.time()
    U = pd.read_csv("/Users/sachoki/Desktop/sachoki-desktop/research_out/options_hist_v1/universe.csv").ticker.tolist()
    with Pool(6) as p:
        parts = [x for x in p.imap_unordered(one, U, chunksize=4) if x is not None]
    F = pd.concat(parts, ignore_index=True); F.to_parquet(f"{H}/data/features.parquet", index=False)
    print(f"[{time.time()-t0:.0f}s] underlyings {F.u.nunique()} rows {len(F)} iv_atm {F.iv_atm.notna().mean():.3f} skew {F["skew"].notna().mean():.3f} "
          f"pcr_z {F.pcr_z.notna().mean():.3f} call_x {F.call_x.notna().mean():.3f}")
    print(F.describe().T.to_string())
