"""CAPIT_RISE_V1 — descriptive (user 2026-11-03, after SEQ_BY_REGIME_V1): the F1 Bear-volatile basket (82 3-bar TZ+L sequences
picked on 2004-12 Bear-volatile days) — (1) how much it overlaps the existing capitulation setups (Washout*, T1-CapBounce*, D+L1*,
Spring*; edge_hist_v1 fires 2004-21, same ticker within ±2 bars), (2) whether the non-overlapping part still beats the regime
base, (3) the RISE after the event: close path from the next open at +1..+60 bars, MFE / MAE over 60 bars, time to the 60-bar peak,
share reaching +10 / +20 %, vs all eligible Bear-volatile bars and vs the capitulation setups themselves."""
import os, sys, json, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
spy = {}
for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            spy[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(spy).sort_index(); ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
rv = np.log(spy).diff().rolling(20).std() * np.sqrt(252); med = rv.rolling(252, min_periods=120).median()
BEARVOL = ((spy < ema) & (rv > med) & ema.notna() & med.notna())

KD = f"{RO}/rare_seq_v1b/data"
bk = Book21(first="2004-01-02", last="2026-10-28")
el = bk.ok & np.isfinite(bk.A2)
bv_bar = BEARVOL.reindex(bk.D).fillna(False).to_numpy()
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"SELECT b.row, k.id1, k.keep1 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
row = K.row.to_numpy(np.int64)
m = el[row] & bv_bar[row] & K.keep1.fillna(False).to_numpy(bool) & ~pd.isna(K.id1).to_numpy()
row = row[m]; ids = K.id1.to_numpy()[m].astype(np.int64)
A = bk.in_window(row, "2004-01-02", "2012-12-31")
g = pd.DataFrame({"id": ids[A], "d": bk.D[row[A]], "w": (bk.R2[row[A]] > 0).astype(float)}).groupby("id").agg(n=("w", "size"), days=("d", "nunique"), win=("w", "mean"))
pool = g[(g.n >= 30) & (g.days >= 15)]
k = max(5, int(round(len(pool) * 0.01)))
basket = set(pool.sort_values(["win", "n"], ascending=False).index[:k])
ev_rows = row[np.isin(ids, list(basket))]
print("basket cells", len(basket), "events (Bear-vol, all eras)", len(ev_rows))

# capitulation setups (2004-21)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
cap = F[F.setup.str.contains("Washout|T1-CapBounce|D\\+L1|Spring", regex=True)]
for by in ("sym", "series", "ticker"):
    rr = bk.rows_of(by, cap.ticker.to_numpy(), cap.d.to_numpy())
    print("fires join by", by, "match", round(float((rr >= 0).mean()), 3))
    if (rr >= 0).mean() > 0.9:
        break
cap = cap.assign(row=rr)[rr >= 0]
capmask = np.zeros(bk.n, bool); capmask[cap.row.to_numpy()] = True
near = capmask.copy()
for s in (1, 2):                                   # ±2 bars on the same series
    near[s:] |= capmask[:-s] & (bk.B["series"].to_numpy()[s:] == bk.B["series"].to_numpy()[:-s])
    near[:-s] |= capmask[s:] & (bk.B["series"].to_numpy()[:-s] == bk.B["series"].to_numpy()[s:])
setmask = {nm: np.isin(np.arange(bk.n), cap[cap.setup.str.startswith(nm)].row.to_numpy()) for nm in ("Washout", "T1-CapBounce", "D+L1", "Spring")}

o, h, l, cl, ends = bk.o, bk.h, bk.l, bk.c, bk.ends_of
HZ = (1, 3, 5, 10, 20, 40, 60)


def path(rows):
    rows = np.asarray(rows); e = rows + 1; ok = e < ends[rows]
    rows, e = rows[ok], e[ok]; ent = o[e]
    out = {}
    for k_ in HZ:
        j = rows + k_; v = j < ends[rows]
        out[f"ret_{k_}"] = np.where(v, cl[np.minimum(j, len(cl) - 1)] / ent - 1, np.nan) * 100
    mfe = np.full(len(rows), np.nan); mae = np.full(len(rows), np.nan); tpk = np.full(len(rows), np.nan)
    for q, (i, en) in enumerate(zip(rows, ent)):
        end = min(i + 61, ends[i])
        if end <= i + 1:
            continue
        hh = h[i + 1:end]; ll = l[i + 1:end]
        mfe[q] = hh.max() / en * 100 - 100; mae[q] = ll.min() / en * 100 - 100; tpk[q] = int(hh.argmax()) + 1
    out.update(mfe=mfe, mae=mae, tpk=tpk); return pd.DataFrame(out)


def summ(rows, label):
    rows = np.asarray(rows)
    if len(rows) == 0:
        return {"label": label, "n": 0}
    P = path(rows)
    r = {"label": label, "n": int(len(rows)), "days": int(len(np.unique(bk.D[rows]))), "win_book": round(float((bk.R2[rows] > 0).mean() * 100), 1),
         "A2": round(float(np.nanmean(bk.A2[rows])), 2), "book_R2_mean": round(float(np.nanmean(bk.R2[rows])), 2), "book_R2_median": round(float(np.nanmedian(bk.R2[rows])), 2)}
    for k_ in HZ:
        x = P[f"ret_{k_}"]; r[f"+{k_}d mean/med/win"] = (round(float(x.mean()), 2), round(float(x.median()), 2), round(float((x > 0).mean() * 100), 1))
    r.update({"MFE60 mean/med": (round(float(P.mfe.mean()), 1), round(float(P.mfe.median()), 1)), "MAE60 mean/med": (round(float(P.mae.mean()), 1), round(float(P.mae.median()), 1)),
              "bars_to_60d_peak med": float(P.tpk.median()), "reach +10 %": round(float((P.mfe >= 10).mean() * 100), 1), "reach +20 %": round(float((P.mfe >= 20).mean() * 100), 1),
              "dip below -10 % first?": round(float((P.mae <= -10).mean() * 100), 1)})
    return r


era = lambda rows, lo, hi: rows[bk.in_window(rows, lo, hi)]
ERAS = (("2004-12", "2004-01-02", "2012-12-31"), ("2013-21", "2013-01-02", "2021-09-30"), ("2022-26", "2022-01-03", "2026-10-28"))
base_rows = np.flatnonzero(el & bv_bar)
res = {"basket_cells": len(basket), "overlap": {}, "rise": []}
ev21 = ev_rows[bk.D[ev_rows] <= "2021-09-30"]
res["overlap"] = {"events_2004_21": int(len(ev21)), "share_near_any_capit_setup": round(float(near[ev21].mean()), 3),
                  "share_same_bar_any": round(float(capmask[ev21].mean()), 3),
                  "per_setup_same_bar": {k_: round(float(v[ev21].mean()), 3) for k_, v in setmask.items()},
                  "base_bearvol_share_near": round(float(near[base_rows[bk.D[base_rows] <= "2021-09-30"]].mean()), 3)}
print("overlap", res["overlap"])
for lab, lo, hi in ERAS:
    res["rise"].append(summ(era(ev_rows, lo, hi), f"BASKET {lab}"))
    if hi <= "2021-12-31":
        e_ = era(ev_rows, lo, hi); res["rise"].append(summ(e_[~near[e_]], f"BASKET not near capit setups {lab}"))
    res["rise"].append(summ(era(base_rows, lo, hi)[::20], f"ALL Bear-vol bars (1/20 sample) {lab}"))
for nm, mk in setmask.items():
    r_ = np.flatnonzero(mk & el & bv_bar)
    res["rise"].append(summ(r_, f"{nm} on Bear-vol days 2004-21"))
for r in res["rise"]:
    print(json.dumps(r, ensure_ascii=False))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
