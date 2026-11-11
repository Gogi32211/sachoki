"""fm.py — Fama-MacBeth harness on the Book21 unit (2026-11-12, user "analitikis daxvewa → 1").

One question for any signal: does it carry information ABOVE the factors we already know? Each sampled day (every 5th date of the
global calendar) runs one cross-sectional OLS over the eligible bars of that day

    y_i = a + b · signal_i + Σ_k c_k · control_k,i + e_i          (y = Book60 market excess M, winsorised 0.5/99.5 % per day)

then the daily b's are averaged; the standard error is Newey-West over the daily series (Bartlett, 12 lags = the 60-bar outcome overlap
at 5-day sampling). Continuous regressors are winsorised 1/99 % and z-scored per day, so a coefficient = pp of Book60 excess per 1 SD
(a 0/1 signal is left as is: its coefficient = pp difference between firing and not firing, controls held fixed).

Default controls (all known at the close of t, causal):
  rs        sector-RS intact (lake C:rs, 0/1)                 mom12_1  close[t−21] / close[t−252] − 1
  ret60     close[t] / close[t−60] − 1                        rev5     close[t] / close[t−5] − 1 (short-term reversal)
  dd60      close / max(close, 60) − 1 (dip depth)            max21    largest daily return of the last 21 bars (lottery)
  atrp      log ATR14 %                                       price    log close
  dvol      log 20-day average dollar volume

usage:
    from fm import FM
    f = FM(bk)                                   # bk = Book21(...); builds the controls once (~1 min)
    r = f.test(signal, name="my signal")         # signal: array of length bk.n (NaN = unknown) or a row-index array (→ 0/1)
    f.table(r)                                   # printable summary per window, with / without controls
    python research_out/protocol_v2/fm.py        # self-check on known results (factor table + Coil-Floor / MAX / XIBLI HOLD)
"""
import os, sys, json
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
WINDOWS = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
CONTROLS = ("rs", "mom12_1", "ret60", "rev5", "dd60", "max21", "atrp", "price", "dvol")
BINARY = {"rs"}


def _lag(a, k, start, idx):
    out = np.full(len(a), np.nan); j = idx - k; ok = j >= start
    out[ok] = a[j[ok]]
    return out


def newey_west_t(x, lags=12):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; n = len(x)
    if n < 30:
        return np.nan, np.nan
    m = x.mean(); e = x - m; v = e @ e / n
    for L in range(1, min(lags, n - 1) + 1):
        v += 2 * (1 - L / (lags + 1)) * (e[L:] @ e[:-L]) / n
    se = np.sqrt(v / n)
    return m, m / se if se > 0 else np.nan


class FM:
    def __init__(self, bk, every=5, verbose=True):
        self.bk = bk; n = bk.n; D = bk.D
        M = bk.market_excess(); self.y = M
        idx = np.arange(n); tk = bk.tk
        start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; st = np.repeat(start, np.diff(np.r_[start, n]))
        cal = np.unique(D); keep = set(cal[::every])
        self.rows = np.flatnonzero(bk.ok & np.isfinite(M) & np.fromiter((d in keep for d in D), bool, n))
        c = bk.c.astype(float); r = self.rows
        C = pd.DataFrame(index=r)
        c21, c252, c60, c5 = (_lag(c, k, st, idx)[r] for k in (21, 252, 60, 5))
        C["mom12_1"] = c21 / c252 - 1; C["ret60"] = c[r] / c60 - 1; C["rev5"] = c[r] / c5 - 1
        mx = pd.Series(c).groupby(tk).transform(lambda s: s.rolling(60, min_periods=60).max()).to_numpy()
        C["dd60"] = c[r] / mx[r] - 1
        dr = np.r_[np.nan, c[1:] / c[:-1] - 1]; dr[start] = np.nan
        m21 = pd.Series(dr).groupby(tk).transform(lambda s: s.rolling(21, min_periods=21).max()).to_numpy()
        C["max21"] = m21[r]
        C["atrp"] = np.log(np.maximum(bk.atrp[r] * 100, 1e-6)); C["price"] = np.log(np.maximum(c[r], 1e-6))
        av = bk.B.avg_vol_20d.to_numpy(float) if "avg_vol_20d" in bk.B else np.full(n, np.nan)
        C["dvol"] = np.log(np.maximum(c[r] * av[r], 1.0))
        LB = pd.read_parquet(f"{LAKE}/bars_1d.parquet", columns=["ticker", "d"]); rs = np.load(f"{LAKE}/atoms/dense/C:rs.npy", mmap_mode="r")
        li = pd.MultiIndex.from_frame(LB.astype({"d": str})).get_indexer(pd.MultiIndex.from_arrays([tk[r], D[r].astype(str)]))
        rsv = np.where(li >= 0, np.asarray(rs)[np.maximum(li, 0)], -1).astype(float); rsv[rsv < 0] = np.nan
        C["rs"] = rsv
        C["day"] = D[r]; C["y"] = M[r]
        self.C = C
        if verbose:
            print(f"[fm] {len(r):,} rows on {C.day.nunique()} sampled days · controls non-null "
                  + json.dumps({k: round(float(C[k].notna().mean()), 3) for k in CONTROLS}), flush=True)

    @staticmethod
    def _prep(df, cols):
        out = df.copy()
        g = out.groupby("day")
        for k in cols:
            if k in BINARY or k == "signal_bin":
                continue
            lo, hi = g[k].transform(lambda s: s.quantile(0.01)), g[k].transform(lambda s: s.quantile(0.99))
            v = out[k].clip(lo, hi); mu, sd = v.groupby(out.day).transform("mean"), v.groupby(out.day).transform("std")
            out[k] = (v - mu) / sd
        lo, hi = g.y.transform(lambda s: s.quantile(0.005)), g.y.transform(lambda s: s.quantile(0.995))
        out["y"] = out.y.clip(lo, hi)
        return out

    @staticmethod
    def _run(df, cols, min_n=100):
        coefs = {}
        for d, g in df.groupby("day"):
            g = g.dropna(subset=cols + ["y"])
            if len(g) < min_n or (("signal_bin" in cols) and g.signal_bin.sum() < 3):
                continue
            X = np.c_[np.ones(len(g)), g[cols].to_numpy(float)]
            if np.linalg.matrix_rank(X) < X.shape[1]:
                continue
            b, *_ = np.linalg.lstsq(X, g.y.to_numpy(float), rcond=None)
            coefs[d] = b[1:]
        return pd.DataFrame.from_dict(coefs, orient="index", columns=cols).sort_index()

    def test(self, signal, name="signal", controls=CONTROLS, lags=12):
        """signal: float array of length bk.n (NaN = unknown) or an int array of row indices (a 0/1 fire flag)."""
        s = np.asarray(signal)
        if s.dtype.kind in "iu" and len(s) != self.bk.n:
            v = np.zeros(self.bk.n); v[s[(s >= 0) & (s < self.bk.n)]] = 1.0; s = v; binary = True
        else:
            s = s.astype(float); binary = set(np.unique(s[np.isfinite(s)])) <= {0.0, 1.0}
        col = "signal_bin" if binary else "signal"
        df = self.C.copy(); df[col] = s[self.C.index]
        res = {"name": name, "binary": binary, "controls": list(controls), "windows": {}}
        for label, cols in (("with_controls", [col] + list(controls)), ("alone", [col])):
            P = self._run(self._prep(df[["day", "y"] + cols], cols), cols)
            for w, (a, b) in WINDOWS.items():
                p = P[(P.index >= a) & (P.index <= b)]
                if not len(p):
                    continue
                m, t = newey_west_t(p[col].to_numpy(), lags)
                res["windows"].setdefault(w, {})[label] = {"coef": round(float(m), 3), "nw_t": round(float(t), 2), "days": int(len(p)),
                                                          "pos_share": round(float((p[col] > 0).mean()), 3)}
            if label == "with_controls":
                res["factor_table"] = {}
                for w, (a, b) in WINDOWS.items():
                    p = P[(P.index >= a) & (P.index <= b)]
                    res["factor_table"][w] = {k: [round(float(x), 3) for x in newey_west_t(p[k].to_numpy(), lags)] for k in controls}
        if binary:
            res["fires_on_sampled_days"] = int(np.nansum(df[col]))
        return res

    @staticmethod
    def table(res):
        lines = [f"== {res['name']} ({'0/1' if res['binary'] else 'per 1 SD'}; pp Book60 excess, NW t)"]
        for w, v in res["windows"].items():
            a, c = v.get("alone", {}), v.get("with_controls", {})
            lines.append(f"  {w:8s} alone {a.get('coef')!s:>7} (t {a.get('nw_t')!s:>5})   with controls {c.get('coef')!s:>7} (t {c.get('nw_t')!s:>5})  days {c.get('days')}")
        return "\n".join(lines)


if __name__ == "__main__":
    import time
    sys.path.insert(0, H)
    import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
    from book2 import Book21
    t0 = time.time()
    bk = Book21(first="2004-01-02", last="2026-10-28")
    f = FM(bk); print(f"[{time.time()-t0:.0f}s] controls built", flush=True)
    out = {}
    # 1) factor table (each control as the 'signal' with the others as controls)
    for k in ("rs", "mom12_1", "rev5", "max21", "dd60"):
        others = tuple(x for x in CONTROLS if x != k)
        v = f.C[k].reindex(range(bk.n)).to_numpy() if False else np.full(bk.n, np.nan)
        v[f.C.index] = f.C[k].to_numpy()
        r = f.test(v, name=f"control {k}", controls=others); out[k] = r; print(FM.table(r), flush=True)
    # 2) known signals
    F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
    cf = F[F.setup == "🧊Coil-Floor"]; rows = bk.rows_of("sym", cf.ticker.to_numpy(), cf.d.astype(str).to_numpy())
    r = f.test(rows[rows >= 0].astype(np.int64), name="🧊Coil-Floor fires (hist 2004-21)"); out["coil"] = r; print(FM.table(r), flush=True)
    X = pd.read_parquet(f"{RO}/xibli_v1/data/events.parquet"); X = X[X.kind == "hold"]
    rows = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy())
    r = f.test(rows[rows >= 0].astype(np.int64), name="XIBLI 🔵HOLD"); out["xibli_hold"] = r; print(FM.table(r), flush=True)
    json.dump(out, open(os.path.join(H, "fm_selfcheck.json"), "w"), indent=1, default=str)
    print(f"[{time.time()-t0:.0f}s] done", flush=True)
