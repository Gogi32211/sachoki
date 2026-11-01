"""SHORT_BOOK_V1 — the sealed run (SPEC.md, b657d0c). One run."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
ALPHA = 0.05 / 5
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28").short_book()
n = b.n; D = b.D; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c; RS2, AS2 = b.RS2, b.AS2
idx = np.arange(n); sp = np.r_[False, tk[1:] == tk[:-1]]
start = np.maximum.accumulate(np.where(~sp, idx, 0)); pos = idx - start
G = pd.Series(tk)
shift = lambda x, k: np.where(pos >= k, np.r_[np.full(k, np.nan), x[:-k]], np.nan)
U = b.ok & np.isfinite(RS2) & np.isfinite(AS2)
log("frame", n, "eligible", int(U.sum()))

# S1 explosion
up10 = c / shift(c, 10) - 1
s1raw = up10 >= 0.30
S1 = s1raw & ~np.r_[False, s1raw[:-1] & sp[1:]]
# S2 shock without a report
spy = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d").close
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1
AR = np.where(sp, (c / shift(c, 1) - 1 - spy_r) / shift(b.atrp, 1), np.nan)
E = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet")
E = E[E.timing_class.isin(["HIGH", "MEDIUM"])]
rs = np.where(E.timing_class == "HIGH", E.reaction_session, E.reaction_window_end)
r_ = b.rows_of("sym", E.ticker_asof_event.to_numpy(), pd.Series(rs).astype(str).str[:10].to_numpy()); r_ = np.unique(r_[r_ >= 0])
near = np.zeros(n, bool)
for k in range(-3, 4):
    j = r_ + k; j = j[(j >= 0) & (j < n)]; j = j[tk[j] == tk[np.clip(j - k, 0, n - 1)]]; near[j] = True
S2 = (AR >= 2.95) & ~near
log("S1", int((S1 & U).sum()), "S2", int((S2 & U).sum()), "earn reaction rows", len(r_))
# S3 sub-200 rally
def ema(L, mp):
    return pd.Series(c).groupby(G, sort=False).transform(lambda s: s.ewm(span=L, adjust=False, min_periods=mp).mean()).to_numpy()
e200, e9, e20, e50 = ema(200, 200), ema(9, 9), ema(20, 20), ema(50, 50)
s3raw = (c < e200) & (e9 > e20) & (e20 > e50)
S3 = s3raw & ~np.r_[False, s3raw[:-1] & sp[1:]]
# S4 failed breakout
hmax20 = np.where(pos >= 20, pd.Series(h).shift(1).rolling(20).max().to_numpy(), np.nan)
rng_ = np.where(h > l, (c - l) / np.where(h > l, h - l, 1), np.nan)
S4 = (h > hmax20) & (c < hmax20) & (rng_ <= 1 / 3)
# S5 post-peak
last1 = np.where(S1, idx, -10**9); last1 = np.maximum.accumulate(last1); last1 = np.where(last1 >= start, last1, -10**9)
max10 = np.where(pos >= 9, pd.Series(c).rolling(10).max().to_numpy(), np.nan)
s5raw = (idx - last1 >= 1) & (idx - last1 <= 20) & (c <= 0.9 * max10)
first5 = pd.Series(s5raw & (last1 >= 0)).groupby(np.where(s5raw, last1, -1)).cumsum().to_numpy() == 1
S5 = s5raw & (last1 >= 0) & first5
SIG = {"S1_EXPLOSION": S1, "S2_SHOCK_NO_REPORT": S2, "S3_SUB200_RALLY": S3, "S4_FAILED_BREAKOUT": S4, "S5_POST_PEAK": S5}
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}; MV = WIN["MINE"] | WIN["VERIFY"]
Y = D.astype("U4")

# short interest (descriptive, 2018+): days_to_cover known on the signal date
SI = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/short_interest/si.parquet", columns=["ticker", "known_from", "days_to_cover"])
SI = SI.dropna().sort_values("known_from")
SIx = SI.rename(columns={"known_from": "d"}).assign(d=lambda x: pd.to_datetime(x.d)).sort_values("d")
def dtc_for(m):
    ii = np.flatnonzero(m & (D >= "2018-01-15"))
    q = pd.DataFrame({"ticker": b.B["sym"].to_numpy()[ii], "d": pd.to_datetime(D[ii]), "i": ii}).sort_values("d")
    j = pd.merge_asof(q, SIx, on="d", by="ticker", direction="backward")
    out = np.full(n, np.nan); out[j.i.to_numpy()] = j.days_to_cover.to_numpy(); return out

res = {"spec": "SPEC.md (b657d0c)", "baseline_all_eligible": {w: {"RS2": round(float(RS2[U & WIN[w]].mean()), 3)} for w in W}, "T0": {}, "tests": {}}
pass_t0 = []
for nm, S in SIG.items():
    m = S & U & WIN["MINE"]
    r_m, a_m = float(RS2[m].mean()), float(AS2[m].mean())
    ok = r_m > 0 and a_m >= 0.3
    res["T0"][nm] = {"n": int(m.sum()), "RS2": round(r_m, 3), "AS2": round(a_m, 3), "passes": bool(ok)}
    if ok: pass_t0.append(nm)
    log("T0", nm, res["T0"][nm])
res["T0"]["STOP"] = not pass_t0

for nm, S in SIG.items():
    m = S & U
    a = m & MV
    x, d = AS2[a], D[a]
    yy = pd.Series(x).groupby(Y[a]).mean(); ys = pd.Series(x).groupby(Y[a]).sum()
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9))
    w = {wn: {"n": int((m & WIN[wn]).sum()), "RS2": round(float(RS2[m & WIN[wn]].mean()), 3), "AS2": round(float(AS2[m & WIN[wn]].mean()), 3)} for wn in W}
    bb = block_bound(x, d, ALPHA); db = day_bound(x, d, ALPHA)
    rec = {"windows": w, "MV": {"n": int(a.sum()), "RS2": round(float(RS2[a].mean()), 3), "AS2": round(float(x.mean()), 3),
                                "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
                                "max_year_share": round(share, 3), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(tk[a]))),
                                "hard_stop_pct": round(float((RS2[a] <= -15).mean() * 100), 1), "worst_1pct": round(float(np.percentile(RS2[a], 1)), 1),
                                "win_pct": round(float((RS2[a] > 0).mean() * 100), 1), "htb_pct": round(float(b.short_htb[a].mean() * 100), 1),
                                "yearly_AS2": yy.round(2).to_dict()},
           "bands_MV_AS2": {bl: round(float(AS2[a & (b.band == bd)].mean()), 3) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))}}
    dtc = dtc_for(m)
    k_ = m & np.isfinite(dtc)
    if k_.sum() >= 300:
        qs = np.nanquantile(dtc[k_], [1 / 3, 2 / 3]); t = np.searchsorted(qs, dtc, side="right")
        rec["dtc_terciles_2018plus"] = {"cuts": [round(float(v), 2) for v in qs],
                                        **{f"T{i+1}": {"n": int((k_ & (t == i)).sum()), "RS2": round(float(RS2[k_ & (t == i)].mean()), 3),
                                                        "hard_stop_pct": round(float((RS2[k_ & (t == i)] <= -15).mean() * 100), 1)} for i in range(3)}}
    mv = rec["MV"]
    sup = (mv["RS2"] >= 1.0 and mv["AS2"] >= 0.5 and bb > 0 and w["MINE"]["AS2"] > 0 and w["VERIFY"]["AS2"] > 0
           and int(mv["years_pos"].split("/")[0]) >= 12 and share <= 0.25 and mv["days"] >= 200 and mv["tickers"] >= 100)
    v = "SUPPORTED" if sup else ("WEAK" if (mv["AS2"] >= 0.3 and db > 0) else "NULL")
    rec["verdict"] = ("NOT JUDGED (T0 STOP) — " + v) if res["T0"]["STOP"] else v
    res["tests"][nm] = rec
    log(nm, rec["verdict"], "MV RS2/AS2", mv["RS2"], mv["AS2"], "M/V/H AS2", w["MINE"]["AS2"], w["VERIFY"]["AS2"], w["HOLDOUT"]["AS2"],
        "bb", mv["block_bound"], "yrs", mv["years_pos"], "stop%", mv["hard_stop_pct"], "n", mv["n"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
