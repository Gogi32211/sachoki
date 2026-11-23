"""NYY→BYY across the universe (user 2026-11-23 "NYY-BYY tanmimdevrobebi vnaxot sxva aqciebzec"). DESCRIPTIVE, all years.
backend/zone_p89_yy.signals on every Book21 chain (full history; app = last 900 bars → near-identical away from a chain start).
Sequence NYY→BYY = a BYY within 5 bars after an NYY on the same ticker. Compared with BYY without an NYY in the 5 bars before,
NYY→SYY and NYY→nothing. Outcomes from the BYY bar (or the NYY bar for NYY→nothing): zone exit side of the P89's zones_v2 box,
bars to the exit, Book60 raw % (next open, 15 % stop, ATR×12 trail) and market-excess M. Eligible = Book21.ok on the chip bar."""
import os, sys, time
import multiprocessing as mp
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21
import zone_p89_yy as Z
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
n = bk.n; starts = bk.starts; ends = np.r_[starts[1:], n]


def work(rng):
    out = []
    for s, e in zip(starts[rng[0]:rng[1]], ends[rng[0]:rng[1]]):
        if e - s < 250:
            continue
        o, h, l, c = bk.o[s:e], bk.h[s:e], bk.l[s:e], bk.c[s:e]
        sig = Z.signals(o, h, l, c)
        if not sig:
            continue
        with np.errstate(all="ignore"):
            pc = np.r_[np.nan, c[:-1]]; tr = np.nanmax(np.vstack([h - l, abs(h - pc), abs(l - pc)]), 0)
            atrp = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy() / c; atrp[:14] = np.nan
            zid = Z._zones_v2(h, l, c, atrp)
        for q, lst in sig.items():
            for chip, k, t in lst:
                z0 = zid[t]; lo = l[z0 - 19:z0 + 1].min(); hi = h[z0 - 19:z0 + 1].max()
                j = t + 1
                while j < len(c) and zid[j] == z0:
                    j += 1
                ex, side = (j, 1 if c[j] > hi else -1 if c[j] < lo else 0) if j < len(c) and j - z0 < 120 else (-1, 0)
                out.append((s + q, chip, s + t, s + ex if ex >= 0 else -1, side))
    return out


if __name__ == "__main__":
    cuts = np.linspace(0, len(starts), 97).astype(int)
    with mp.get_context("fork").Pool(6) as p:
        res = p.map(work, list(zip(cuts[:-1], cuts[1:])))
    E = pd.DataFrame([x for r in res for x in r], columns=["row", "chip", "p89", "exit_row", "exit_side"]).sort_values("row").reset_index(drop=True)
    E["tk"] = bk.tk[E.row]; E["sym"] = bk.B["sym"].to_numpy()[E.row]; E["d"] = bk.D[E.row]
    log("chips", E.chip.value_counts().to_dict())
    chain = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); E["ch"] = chain[E.row]
    # sequences
    prev_nyy = {}; seq = []; nxt = {}
    for ch, g in E.groupby("ch", sort=False):
        rr = g.row.to_numpy(); cc = g.chip.to_numpy(); ix = g.index.to_numpy()
        for i in range(len(g)):
            if cc[i] == "NYY":
                j = i + 1; f = "—"
                while j < len(g) and rr[j] - rr[i] <= 5:
                    if rr[j] > rr[i]:
                        f = cc[j]; break
                    j += 1
                nxt[ix[i]] = (f, ix[j] if f != "—" else -1)
            if cc[i] == "BYY":
                back = [cc[m] for m in range(i) if 0 < rr[i] - rr[m] <= 5]
                prev_nyy[ix[i]] = "NYY" in back
    E["nyy_next"] = pd.Series({k: v[0] for k, v in nxt.items()})
    E["after_nyy"] = pd.Series(prev_nyy)
    r = E.row.to_numpy()
    E["ok"] = bk.ok[r]; E["R60"] = bk.R2[r]; E["M"] = M[r]
    E["bte"] = np.where(E.exit_row >= 0, E.exit_row - E.row, np.nan)
    E["band"] = np.asarray(bk.band)[r]
    E.to_parquet(f"{H}/data/nyy_byy_universe.parquet", index=False)
    X = E[E.ok]
    groups = {"NYY→BYY (the BYY bar)": (X.chip == "BYY") & (X.after_nyy == True),
              "BYY without NYY before": (X.chip == "BYY") & (X.after_nyy != True),
              "NYY (all)": X.chip == "NYY",
              "NYY→SYY (the NYY bar)": (X.chip == "NYY") & (X.nyy_next == "SYY"),
              "NYY→nothing ≤5 (the NYY bar)": (X.chip == "NYY") & (X.nyy_next == "—"),
              "SYY (all)": X.chip == "SYY"}
    rows = []
    for g, m in groups.items():
        x = X[m]
        rows.append({"group": g, "n": len(x), "tickers": x.tk.nunique(), "days": x.d.nunique(),
                     "zone exit UP %": round((x.exit_side == 1).mean() * 100, 1), "exit DOWN %": round((x.exit_side == -1).mean() * 100, 1),
                     "bars to exit med": x.bte.median(), "Book60 mean": round(x.R60.mean(), 2), "Book60 median": round(x.R60.median(), 2),
                     "hit %": round((x.R60 > 0).mean() * 100, 1), "M mean": round(x.M.mean(), 2), "M median": round(x.M.median(), 2)})
    pd.set_option("display.width", 250)
    T = pd.DataFrame(rows).set_index("group"); print(T.to_string())
    print("\nNYY → next chip ≤5 bars (eligible NYY):", X[X.chip == "NYY"].nyy_next.value_counts().to_dict())
    x = X[(X.chip == "BYY") & (X.after_nyy == True)].copy()
    x["era"] = np.where(x.d < "2013", "2004-12", np.where(x.d < "2022", "2013-21", "2022-26"))
    print("\nNYY→BYY by era:"); print(x.groupby("era").agg(n=("R60", "size"), up=("exit_side", lambda s: round((s == 1).mean() * 100, 1)), R60=("R60", "mean"), R60med=("R60", "median"), M=("M", "mean")).round(2).to_string())
    print("\nby price band (0 <$21, 1 $21-89, 2 ≥$89):"); print(x.groupby("band").agg(n=("R60", "size"), up=("exit_side", lambda s: round((s == 1).mean() * 100, 1)), R60=("R60", "mean"), R60med=("R60", "median"), M=("M", "mean")).round(2).to_string())
    y = X[(X.chip == "BYY") & (X.after_nyy != True)]; y = y.assign(era=np.where(y.d < "2013", "2004-12", np.where(y.d < "2022", "2013-21", "2022-26")))
    print("\nBYY without NYY by era:"); print(y.groupby("era").agg(n=("R60", "size"), R60=("R60", "mean"), M=("M", "mean")).round(2).to_string())
    # example list for charts: 2024-26, price >= $21
    ex = x[(x.d >= "2024-01-01") & (x.band >= 1)].copy()
    ex["p89_d"] = [bk.D[int(p)] for p in E.loc[ex.index, "p89"]]
    keep = ["sym", "d", "p89_d", "bte", "exit_side", "R60", "M"]
    ex[keep].sort_values("d").to_csv(f"{H}/NYY_BYY_EXAMPLES_2024_26.csv", index=False)
    print("\nexamples 2024-26 ≥ $21:", len(ex)); print(ex[keep].sort_values("d").tail(40).round(2).to_string(index=False))
    log("done")
