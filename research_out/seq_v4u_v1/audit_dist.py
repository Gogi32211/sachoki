"""SEQ_V4U_V1 magnitude audit (POST-HOC, descriptive): the DN side is carried by _ph_dist (⚛ DIST-TR = EMA50 > EMA200 and
ATR < 0.x × EMA50(ATR) — causal, no future bars). Is "DIST-TR yesterday → an Edge fire today" (−6 / −7 pp vs the Edge fire
alone in both windows) real, or concentrated in a few days / tickers / ended series?
usage: backend/.venv/bin/python research_out/seq_v4u_v1/audit_dist.py"""
import json
import os
import sys

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"]).sort_values(["ticker", "date"]).reset_index(drop=True)
ks = S.v4_keys.fillna("")
has = lambda k: ks.str.contains(rf"(?:^| ){k}(?: |$)", regex=True).to_numpy()
DIST, EDGE, ZRT = has("_ph_dist"), has("uf_edge_any"), has("uf_edge_zrt")
tk = S.ticker.to_numpy(); dt = pd.to_datetime(S.date).to_numpy()
same = np.r_[False, (tk[1:] == tk[:-1]) & ((dt[1:] - dt[:-1]) <= np.timedelta64(7, "D"))]
prevD = np.r_[False, DIST[:-1]] & same

bk = Book21(first="2021-07-01", last="2026-10-28")
r = bk.rows_of("sym", tk, S.date.to_numpy())
el = np.zeros(len(S), bool); el[r >= 0] = bk.ok[r[r >= 0]] & np.isfinite(bk.A2[r[r >= 0]])
A2 = np.full(len(S), np.nan); A2[el] = bk.A2[r[el]]
R2 = np.full(len(S), np.nan); R2[el] = bk.R2[r[el]]
DAY = np.full(len(S), "", object); DAY[el] = bk.D[r[el]]
ended = np.zeros(len(S), bool); ended[el] = (r[el] + 61) >= bk.ends_of[r[el]]
ATRP = np.full(len(S), np.nan); ATRP[el] = bk.atrp[r[el]]
WIN = {"A 2021-23": ("2021-07-01", "2023-12-31"), "B 2024-26": ("2024-01-01", "2026-07-31")}
Wm = {w: np.zeros(len(S), bool) for w in WIN}
for w, (lo, hi) in WIN.items():
    Wm[w][el] = bk.in_window(r[el], lo, hi)


def desc(m):
    x = A2[m]; d = DAY[m]; t = tk[m]
    if len(x) == 0:
        return {"n": 0}
    ds = pd.Series(x).groupby(d).sum().sort_values()
    return {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(t))), "mean": round(float(x.mean()), 2),
            "median": round(float(np.median(x)), 2), "raw_R2_mean": round(float(np.nanmean(R2[m])), 2),
            "share_from_worst10_days": round(float(ds.head(10).sum() / x.sum()), 3) if x.sum() != 0 else None,
            "ended_series_share": round(float(ended[m].mean()), 3), "atr_pct_median": round(float(np.nanmedian(ATRP[m]) * 100), 2),
            "by_year": pd.Series(x).groupby(pd.Series(d).str[:4]).mean().round(2).to_dict()}


out = {}
for w, wm in Wm.items():
    out[w] = {"edge_after_DIST": desc(wm & EDGE & prevD), "edge_without_DIST_before": desc(wm & EDGE & ~prevD),
              "edge_same_bar_DIST": desc(wm & EDGE & DIST), "edge_after_DIST_but_not_DIST_today": desc(wm & EDGE & prevD & ~DIST),
              "zrt_after_DIST": desc(wm & ZRT & prevD), "zrt_without": desc(wm & ZRT & ~prevD),
              "DIST_any_bar": desc(wm & DIST), "all_bars": desc(wm)}
m = Wm["B 2024-26"] & EDGE & prevD
top_t = pd.Series(A2[m]).groupby(tk[m]).agg(["size", "sum"]).sort_values("sum").head(10)
out["B_edge_after_DIST_worst_tickers"] = {k: [int(v["size"]), round(float(v["sum"]), 1)] for k, v in top_t.iterrows()}
json.dump(out, open(f"{H}/AUDIT_DIST.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(out, indent=1, ensure_ascii=False, default=str))

# ── generic sequence audit (the top passing sequences of both sides) ──
def seq_mask(keys):
    m = has(keys[-1]).copy()
    p1 = np.r_[False, has(keys[-2])[:-1]] & same
    m &= p1
    if len(keys) == 3:
        p2 = np.r_[False, False, has(keys[0])[:-2]] & same & np.r_[False, same[:-1]]
        m &= p2
    return m


SEQS = [("x_mtf_conf_0", "_ph_k2", "_gr_c"), ("_ph_k2", "x_mtf_conf_0", "_ph_k2"), ("x_mtf_conf_0", "x_mtf_conf_0", "_ph_k2"),
        ("ovdmap_cd30", "vol7_mr_plus"), ("x_mtf_conf_3", "ovdmap_rc30", "vol7_m6"), ("uf_edge_cf", "x_mtf_conf_0")]
aud = {}
for sq in SEQS:
    m = seq_mask(sq)
    aud[" → ".join(sq)] = {w: desc(wm & m) for w, wm in Wm.items()}
    aud[" → ".join(sq)]["last_key_alone"] = {w: desc(wm & has(sq[-1])) for w, wm in Wm.items()}
# coverage of the dominant keys by year (share of stored bars)
yr = S.date.str[:4].to_numpy()
cov = {k: pd.Series(has(k)).groupby(yr).mean().round(4).to_dict() for k in ("x_mtf_conf_0", "x_mtf_conf_3", "_ph_k2", "_gr_c", "vol7_mr_plus", "ovdmap_cd30", "_ph_dist")}
json.dump({"sequences": aud, "coverage_by_year": cov}, open(f"{H}/AUDIT_SEQ.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps({"sequences": aud, "coverage_by_year": cov}, indent=1, ensure_ascii=False, default=str))
