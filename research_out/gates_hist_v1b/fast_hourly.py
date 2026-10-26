"""Vectorised, ticker-chunked drop-in for anatomy_build._hourly (identical output columns and rules; the production
version loops per (ticker, session) in Python — fine for 26 M rows, ~10 h for the 125 M-row 20-year 1H DB).
Parity is checked against the original on a production sample (parity_check below)."""
import numpy as np, pandas as pd, duckdb


def hourly_frame(df, ABSZ):
    df = df.sort_values(["ticker", "date"], kind="mergesort").reset_index(drop=True)
    v = df["volume"].astype(float)
    g = v.groupby(df["ticker"], sort=False)
    basis = g.rolling(20, min_periods=20).mean().reset_index(level=0, drop=True)
    sd = g.rolling(20, min_periods=20).std(ddof=0).reset_index(level=0, drop=True)
    vb, vs = basis.to_numpy(float), sd.to_numpy(float)
    hv = np.where(np.isnan(vb), False, v.to_numpy(float) >= (vb + vs))
    isT = df["t"].astype(str).str.startswith("T").to_numpy(); isZ = df["z"].isin(ABSZ).to_numpy()
    key = df["ticker"] + "|" + df["session"]
    gs = df.groupby(key, sort=False)
    pos = gs.cumcount().to_numpy(); m = gs["close"].transform("size").to_numpy()
    third = np.maximum(1, m // 3)
    first = pos < third; last = pos >= (m - third)
    lo = df["low"].to_numpy(float)
    lo_min = gs["low"].transform("min").to_numpy()
    # argmin = FIRST position of the minimum (numpy argmin semantics)
    is_min = lo == lo_min
    amin_pos = pd.Series(np.where(is_min, pos, 10 ** 9)).groupby(key.to_numpy(), sort=False).transform("min").to_numpy()
    T = pd.DataFrame({"k": key.to_numpy(), "ticker": df["ticker"].to_numpy(), "session": df["session"].to_numpy(),
                      "m": m, "amin": amin_pos, "hi": df["high"].to_numpy(float), "lo": lo, "c": df["close"].to_numpy(float),
                      "o": df["open"].to_numpy(float), "zf": isZ & first, "tl": isT & last, "z": isZ, "t": isT, "thv": isT & last & hv})
    a = T.groupby("k", sort=False).agg(ticker=("ticker", "first"), session=("session", "first"), m=("m", "first"),
                                        amin=("amin", "first"), dhi=("hi", "max"), dlo=("lo", "min"), dc=("c", "last"),
                                        o0=("o", "first"), zf=("zf", "any"), tl=("tl", "any"), z=("z", "sum"), t=("t", "sum"),
                                        thv=("thv", "any"))
    rng = a.dhi - a.dlo
    out = pd.DataFrame({"ticker": a.ticker.to_numpy(), "session": a.session.to_numpy(), "m1h": a.m.to_numpy(),
                        "low_early": (a.amin <= (a.m - 1) / 2.0).to_numpy(),
                        "close_upper": np.where(rng > 0, (a.dc - a.dlo) / rng.where(rng > 0, 1) >= 0.5, False),
                        "close_weak": np.where(rng > 0, (a.dc - a.dlo) / rng.where(rng > 0, 1) <= 0.40, False),
                        "z_first_t_last": (a.zf & a.tl).to_numpy(), "z1h": a.z.astype(int).to_numpy(), "t1h": a.t.astype(int).to_numpy(),
                        "down_day": (a.dc < a.o0).to_numpy(), "t_close_hv_1h": a.thv.to_numpy()})
    return out


def make_hourly(db_path, ABSZ, chunk=500):
    def _hourly(log=print):
        con = duckdb.connect(db_path, read_only=True)
        tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
        parts = []
        for i in range(0, len(tks), chunk):
            sub = tks[i:i + chunk]; ph = ",".join("?" * len(sub))
            df = con.execute(f"""SELECT ticker, substr(CAST(date AS VARCHAR),1,10) AS session, date, open, high, low, close, volume,
                                 coalesce(t_sig,'') t, coalesce(z_sig,'') z FROM bars WHERE ticker IN ({ph}) ORDER BY ticker, date""", sub).fetchdf()
            parts.append(hourly_frame(df, ABSZ))
            if (i // chunk) % 4 == 0: log(f"  1h chunk {i // chunk + 1}/{(len(tks) + chunk - 1) // chunk}")
        con.close()
        return pd.concat(parts, ignore_index=True)
    return _hourly


def parity_check(n_tickers=60):
    """Original anatomy_build._hourly logic vs hourly_frame on production 1h rows for a ticker sample."""
    import sys; sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
    import anatomy_build as ab
    from studio.db import tf_db_path
    con = duckdb.connect(tf_db_path("1h"), read_only=True)
    tks = [r[0] for r in con.execute(f"SELECT DISTINCT ticker FROM bars ORDER BY hash(ticker) LIMIT {n_tickers}").fetchall()]
    ph = ",".join("?" * len(tks))
    df = con.execute(f"""SELECT ticker, substr(CAST(date AS VARCHAR),1,10) AS session, date, open, high, low, close, volume,
                         coalesce(t_sig,'') t, coalesce(z_sig,'') z FROM bars WHERE ticker IN ({ph}) ORDER BY ticker, date""", tks).fetchdf(); con.close()
    new = hourly_frame(df.copy(), ab.ABSZ).sort_values(["ticker", "session"]).reset_index(drop=True)
    # original per-group logic, verbatim from anatomy_build._hourly
    v = df["volume"].astype(float)
    basis = v.groupby(df["ticker"], sort=False).rolling(20, min_periods=20).mean().reset_index(level=0, drop=True)
    sd = v.groupby(df["ticker"], sort=False).rolling(20, min_periods=20).std(ddof=0).reset_index(level=0, drop=True)
    hv = np.where(np.isnan(basis.to_numpy(float)), False, v.to_numpy(float) >= (basis.to_numpy(float) + sd.to_numpy(float)))
    df["_hv"] = hv; df["_isT"] = df["t"].astype(str).str.startswith("T"); df["_isZ"] = df["z"].isin(ab.ABSZ)
    out = []
    for (tkr, ses), gg in df.groupby(["ticker", "session"], sort=False):
        m = len(gg); lows = gg["low"].to_numpy(float); highs = gg["high"].to_numpy(float)
        closes = gg["close"].to_numpy(float); opens = gg["open"].to_numpy(float); third = max(1, m // 3)
        d_hi, d_lo, d_c = float(highs.max()), float(lows.min()), float(closes[-1]); rngd = d_hi - d_lo
        isT, isZ, hvv = gg["_isT"].to_numpy(), gg["_isZ"].to_numpy(), gg["_hv"].to_numpy()
        out.append((tkr, ses, m, bool(int(lows.argmin()) <= (m - 1) / 2.0),
                    bool((d_c - d_lo) / rngd >= 0.5) if rngd > 0 else False, bool((d_c - d_lo) / rngd <= 0.40) if rngd > 0 else False,
                    bool(isZ[:third].any() and isT[-third:].any()), int(isZ.sum()), int(isT.sum()), bool(d_c < float(opens[0])),
                    bool((isT[-third:] & hvv[-third:]).any())))
    old = pd.DataFrame(out, columns=new.columns).sort_values(["ticker", "session"]).reset_index(drop=True)
    return {c: float((old[c].to_numpy() == new[c].to_numpy()).mean()) for c in new.columns}, len(old)


if __name__ == "__main__":
    print(parity_check())
