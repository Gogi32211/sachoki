"""STRUCTURAL_KNN_V1 forward log (sealed 8478fc6cb015d6c8, 2026-10-24) — writes the frozen model's predictions for the
session's Edge-board fires, ONCE per session, before any outcome exists. Nothing reads these files until the forward read
(not before 2027-10-01, research_out/structural_knn_v1/spec.json "forward_log"). Not a signal, not used by the app/Brain.

  data/knn_fwd/preds_<date>.parquet   one row per Edge-board fire of <date>: features, neighbours, predictions or
                                      NO_PREDICTION, seal + frozen-pool hash. Never overwritten.
usage: .venv/bin/python knn_fwd_log.py            (latest session; nightly in update_all.sh)
       .venv/bin/python knn_fwd_log.py --selftest (recomputes an OLD pool date and checks parity with pool_frozen; writes nothing)
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
ROOT = os.path.dirname(HERE)
STUDY = os.path.join(ROOT, "research_out", "structural_knn_v1")
OUT = os.path.join(ROOT, "data", "knn_fwd")
SEAL = "8478fc6cb015d6c8"
EVENTS_FROM = "2026-10-26"
F8 = ["rsi", "ret5", "ret20", "dist_hi", "close_pos", "lvrel", "atrp", "ext200"]
t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def raw_features(df: pd.DataFrame) -> pd.DataFrame:
    """VERBATIM copy of research_out/structural_knn_v1/run.py::raw_features (the --selftest checks parity)."""
    g = df.groupby("ticker", sort=False); c = df.c
    pos = g.cumcount().to_numpy()
    out = pd.DataFrame(index=df.index)
    out["rsi"] = df.rsi
    out["ret5"] = c / g.c.shift(5) - 1
    out["ret20"] = c / g.c.shift(20) - 1
    out["dist_hi"] = c / g.h.transform(lambda s: s.rolling(252, min_periods=120).max()) - 1
    rng_ = (df.h - df.l)
    out["close_pos"] = np.where(rng_ > 0, (c - df.l) / rng_.where(rng_ > 0), 0.5)
    vm = g.v.transform(lambda s: s.shift(1).rolling(20, min_periods=10).mean())
    out["lvrel"] = np.log((df.v / vm).where((df.v > 0) & (vm > 0)))
    out["atrp"] = df.atr / c
    ema = g.c.transform(lambda s: s.ewm(span=200, adjust=False).mean())
    out["ext200"] = np.where(pos >= 149, np.log(c / ema), np.nan)
    return out


def _sealed() -> tuple[dict, pd.DataFrame]:
    spec = open(os.path.join(STUDY, "spec.json"), "rb").read()
    assert hashlib.sha256(spec).hexdigest()[:16] == SEAL, "spec.json changed — forward log refuses"
    man = json.load(open(os.path.join(STUDY, "FORWARD_MANIFEST.json")))
    pp = os.path.join(STUDY, "pool_frozen.parquet")
    assert hashlib.sha256(open(pp, "rb").read()).hexdigest()[:16] == man["pool_sha256_16"], "pool_frozen changed"
    return man, pd.read_parquet(pp)


def _bars():
    import duckdb
    from studio.paths import db_path
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        X = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr,
                rsi_14 rsi, avg_vol_20d av
            FROM bars WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1
            ORDER BY ticker, date""").fetchdf()
        spy = a.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE ticker='SPY'
            QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY date""").fetchdf()
    finally:
        a.close()
    return X, spy


def _percentiles(X: pd.DataFrame, day: str) -> pd.DataFrame:
    """Raw features for all rows, percentile among the day's liquid rows (Book.liq: close>=8, close*avg_vol_20d>=3e6)."""
    R = raw_features(X)
    m = (X.d == day).to_numpy()
    S = X[m]; Rm = R[m]
    liq = (S.c >= 8) & (S.c * S.av >= 3e6) & np.isfinite(S.atr / S.c)
    P = pd.DataFrame(index=S.index)
    for f in F8:
        P["p_" + f] = Rm[f].where(liq).rank(pct=True, method="average")
    return pd.concat([S[["ticker", "d", "c"]], Rm[F8], P], axis=1).assign(liquid=liq.to_numpy())


def _fires(day: str) -> pd.DataFrame:
    import edge_replay as ER
    grp, as_of = ER._frame(60, 3_000_000)
    rows = []
    for tk, g in grp.items():
        codes = ER._edges_from_group(g).get(day)
        if codes:
            rows.append((tk, " ".join(codes)))
    ER._CACHE.clear()
    log("edge frame as_of", as_of, "fires on", day, len(rows))
    return pd.DataFrame(rows, columns=["ticker", "codes"])


def _knn(pool: pd.DataFrame, q: np.ndarray, k: int = 100):
    if len(pool) < k:
        return np.nan, np.nan, len(pool)
    X = pool[["p_" + f for f in F8]].to_numpy(np.float64)
    d2 = ((X - q[None, :]) ** 2).sum(1)
    nn = np.argpartition(d2, k - 1)[:k]
    return float(pool.adj.to_numpy()[nn].mean()), float(pool.stop.to_numpy()[nn].mean()), len(pool)


def run(day: str | None = None, selftest: bool = False) -> dict:
    man, pool = _sealed()
    X, spy = _bars()
    day = day or X.d.max()
    if not selftest:
        if day < EVENTS_FROM:
            log("session", day, "is before the forward window", EVENTS_FROM, "— nothing logged"); return {"skipped": day}
        dst = os.path.join(OUT, f"preds_{day}.parquet")
        if os.path.exists(dst):
            log("already logged", dst); return {"exists": dst}
    feats = _percentiles(X, day)
    if selftest:
        ref = pool[pool.d == day].set_index("ticker")
        got = feats.set_index("ticker").reindex(ref.index)
        diff = np.nanmax(np.abs(got[["p_" + f for f in F8]].to_numpy() - ref[["p_" + f for f in F8]].to_numpy()))
        log("selftest", day, "fires in pool", len(ref), "max |percentile diff|", diff)
        return {"selftest": day, "n": len(ref), "max_abs_diff": float(diff)}
    fires = _fires(day).merge(feats, on="ticker", how="left")
    fires["setup"] = fires.codes.str.split().str[0]
    from earnings_feed import load as eload
    ed = eload(); d0 = np.datetime64(day)
    fires["earn"] = [int(any(0 <= (d0 - np.datetime64(x)).astype(int) <= 3 for x in (ed.get(t) or [])[-12:])) for t in fires.ticker]
    s = spy.set_index("d").c; reg = bool((s > s.ewm(span=200, adjust=False).mean()).reindex([day]).ffill().iloc[0])
    fires["reg"] = int(reg)
    try:
        ev = pd.read_parquet(os.path.join(ROOT, "data", "evidence.parquet"), columns=["ticker", "date", "ev_n"],
                             filters=[("date", "==", day)])
        fires = fires.merge(ev.rename(columns={"date": "d"})[["ticker", "ev_n"]], on="ticker", how="left")
    except Exception:
        fires["ev_n"] = np.nan
    rcoef = {e: (np.array(v["coef"]), v["intercept"]) for e, v in man["ridge"].items()}
    out = []
    for r in fires.itertuples():
        q = np.array([getattr(r, "p_" + f) for f in F8], float)
        row = {"pred_B_adj": np.nan, "pred_B_stop": np.nan, "pred_C_adj": np.nan, "pred_ridge": np.nan, "n_adm_B": 0, "n_adm_C": 0,
               "status": "NO_PREDICTION"}
        if bool(r.liquid) and np.isfinite(q).all():
            pb = pool[pool.earn == r.earn]
            row["pred_B_adj"], row["pred_B_stop"], row["n_adm_B"] = _knn(pb, q)
            row["pred_C_adj"], _, row["n_adm_C"] = _knn(pb[pb.reg == r.reg], q)
            co, ic = rcoef[str(int(r.earn))]; row["pred_ridge"] = float(q @ co + ic)
            if np.isfinite(row["pred_B_adj"]):
                row["status"] = "OK"
        out.append(row)
    res = pd.concat([fires.reset_index(drop=True), pd.DataFrame(out)], axis=1)
    res["seal"] = SEAL; res["pool_sha"] = man["pool_sha256_16"]; res["logged_at"] = pd.Timestamp.now().isoformat(timespec="seconds")
    os.makedirs(OUT, exist_ok=True)
    tmp = dst + ".tmp"; res.to_parquet(tmp, index=False); os.replace(tmp, dst)
    log("logged", len(res), "fires,", int((res.status == "OK").sum()), "predicted →", dst)
    return {"day": day, "n": len(res), "ok": int((res.status == "OK").sum())}


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        print(run(day=sys.argv[sys.argv.index("--selftest") + 1] if len(sys.argv) > sys.argv.index("--selftest") + 1 else "2025-03-14",
                  selftest=True))
    else:
        print(run())
