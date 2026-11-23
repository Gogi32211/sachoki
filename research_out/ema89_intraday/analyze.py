"""Tables for EMA89_INTRADAY events. Usage: analyze.py <events parquet>"""
import sys
import numpy as np, pandas as pd  # noqa: E401
E = pd.read_parquet(sys.argv[1]); pd.set_option("display.width", 230); pd.set_option("display.max_columns", 40)
fw = sorted({int(c[1:]) for c in E.columns if c[0] == "f" and c[1:].isdigit()})
E["side"] = np.where(E.pc > E.L + E.off * E.A, "SUP(from above)", "RES(from below)")
E["lvl"] = E.off.map({-0.5: "L-0.5ATR", 0.0: "EMA89", 0.5: "L+0.5ATR"})
T = E[E.touched].copy(); T["whip"] = (T.ncross >= 2).astype(float); T["cross_hold"] = 1 - T.hold_day
print(f"events {len(E):,}  touched {len(T):,}  days {T.d.nunique()}  tickers {T.sym.nunique()}  {T.d.min()}..{T.d.max()}")
print("\n== touch rate (share of candidate days the level is touched)\n", E.groupby(["side", "lvl"]).touched.mean().unstack().round(3).to_string())


def tab(X, by):
    g = X.groupby(by)
    t = g.agg(n=("hold_day", "size"), days=("d", "nunique"), rej_bar=("rej_bar", "mean"), hold_day=("hold_day", "mean"), whip=("whip", "mean"),
              gap=("gap", "mean"), pen_med=("pen", "median"), **{f"f{k}": (f"f{k}", "mean") for k in fw}, **{f"f{k}med": (f"f{k}", "median") for k in fw[1:2]},
              **{f"h{k}": (f"h{k}", "mean") for k in fw})
    for c in ("rej_bar", "hold_day", "whip", "gap") + tuple(f"h{k}" for k in fw):
        t[c] = (t[c] * 100).round(1)
    return t.round(3)


print("\n== by side × level  (rej_bar = touch bar closes back on the original side; hold_day = day closes on the original side;"
      "\n   whip = ≥2 closes across; pen = deepest move beyond the level after the touch, ATR; f = close vs level after k bars, ATR, + = original side)")
print(tab(T, ["side", "lvl"]).to_string())


def diff(X, col="hold_day", nb=400, seed=20261124):
    """EMA89 − mean(placebo) in pp, day-cluster bootstrap 90% CI."""
    a = X[X.off == 0].groupby("d")[col].agg(["sum", "count"]); b = X[X.off != 0].groupby("d")[col].agg(["sum", "count"])
    days = a.index.union(b.index); a = a.reindex(days, fill_value=0).to_numpy(float); b = b.reindex(days, fill_value=0).to_numpy(float)
    est = a[:, 0].sum() / max(a[:, 1].sum(), 1) - b[:, 0].sum() / max(b[:, 1].sum(), 1)
    rng = np.random.default_rng(seed); bs = []
    for _ in range(nb):
        k = rng.integers(0, len(days), len(days)); aa = a[k].sum(0); bb = b[k].sum(0)
        bs.append(aa[0] / max(aa[1], 1) - bb[0] / max(bb[1], 1))
    lo, hi = np.percentile(bs, [5, 95])
    return round(est * 100, 2), round(lo * 100, 2), round(hi * 100, 2), int((X.off == 0).sum())


print("\n== FIRST TEST: hold_day(EMA89) − mean(hold_day placebo), pp [90% day-cluster CI]   STOP if < 3 pp on both sides")
for sd, X in T.groupby("side"):
    print(f"  {sd:16s} hold_day {diff(X)}   rej_bar {diff(X, 'rej_bar')}   whip {diff(X, 'whip')}")

T["slope_b"] = np.where(T.slope > 0, "EMA↑", "EMA↓")
T["e200"] = np.where(T.above200, ">EMA200", "<EMA200")
T["away_b"] = pd.cut(T.away, [-1, 0, 4, 19, 99999], labels=["0 (touched yday)", "1-4", "5-19", "20+"])
T["hour"] = T.bar if fw[0] == 4 else T.bar // 4
T["yr"] = T.d.str[:4]
T["band_b"] = T.band.map({0: "<$21", 1: "$21-89", 2: "≥$89"}).fillna(T.band.astype(str))
for by in ("slope_b", "e200", "away_b", "gap", "hour", "band_b", "yr"):
    print(f"\n== EMA89 − placebo by {by}: hold_day Δ pp [CI] n_EMA89 · plus EMA89's own hold_day / whip / f-mid")
    for sd, X in T.groupby("side"):
        rows = []
        for v, Y in X.groupby(by, observed=True):
            if (Y.off == 0).sum() < 150:
                continue
            Z = Y[Y.off == 0]
            rows.append((sd, v, *diff(Y), round(Z.hold_day.mean() * 100, 1), round(Z.whip.mean() * 100, 1), round(Z[f"f{fw[1]}"].mean(), 3)))
        print(pd.DataFrame(rows, columns=["side", by, "Δhold", "lo", "hi", "n", "hold%", "whip%", f"f{fw[1]}"]).to_string(index=False))
