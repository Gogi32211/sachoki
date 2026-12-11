"""SEC_GAINERS_DESC_V1 — descriptive only (no verdict, no seal). User 2026-12-11 "ki, daiwye orive".

Question: after a +20 % day (and before one), do SEC supply / catalyst / size states tell the DIRECTION?
  A. Gainer day t (close/prev close ≥ 1.20): what happens next (gap t+1, close t+1, close t+5) by state at close t.
     Contrast X vs ¬X inside cells year × raw price band × gain bucket × ATR tercile (ATR-matched), month-cluster CI.
  B. Pre-spike: any day t, P(next day ≥ +20 %) vs P(≤ −20 %) by state, band-weighted lift and UP/DN ratio.
Window: 2004-01-02 .. 2026-10-23 (SEC bulk files are from 10-28; later sessions would read 'no filing' falsely).
Universe: lake CS / CS* / ADRC, raw prev close ≥ $0.10, $-volume on t ≥ $100k, no reverse split in the last 5 days.
State is knowable at the close of t (filings accepted ≤ 16:00 ET of t; shares known at their filing's acceptance).
"""
import json, sys, time
import numpy as np, pandas as pd, pyarrow.parquet as pq

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
OUT = "/Volumes/QUANT_RESEARCH/source_data/research_features/sec_events"
LO, HI = "2004-01-02", "2026-10-23"
rng = np.random.default_rng(20261211)
t0 = time.time()

T = pq.read_table(LAKE, columns=["ticker", "d", "open", "close", "volume", "type", "atr_14"],
                  read_dictionary=["ticker", "d", "type"])
tkc = T.column("ticker").combine_chunks(); tk = tkc.indices.to_numpy().astype("int64"); names = tkc.dictionary.to_pylist()
dd = T.column("d").combine_chunks()
day = pd.to_datetime(pd.Series(dd.dictionary.to_pylist())).values.astype("datetime64[D]").astype("int64")[dd.indices.to_numpy()]
op = T.column("open").to_numpy().astype("float64"); cl = T.column("close").to_numpy().astype("float64")
vo = T.column("volume").to_numpy().astype("float64"); atr = T.column("atr_14").to_numpy(zero_copy_only=False).astype("float64")
del T
D = pq.read_table(f"{OUT}/daily.parquet").to_pandas()
assert len(D) == len(day) and (D.d.values.astype("datetime64[D]").astype("int64") == day).all(), "daily not aligned to lake"
n = len(day)
print(f"rows {n:,}  load {time.time()-t0:.0f}s", flush=True)

# chain neighbours (lake sorted by ticker, d)
same_prev = np.r_[False, (tk[1:] == tk[:-1]) & (day[1:] > day[:-1])]
assert same_prev.sum() > 0.99 * (n - len(np.unique(tk))), "lake not sorted by (ticker, d)"
def shift(a, k):          # value k rows ahead (k>0) / behind (k<0) within the chain, else nan
    out = np.full(n, np.nan)
    if k > 0:
        ok = np.ones(n - k, bool)
        for i in range(k):
            ok &= same_prev[1 + i: n - k + 1 + i]
        out[:n - k][ok] = a[k:][ok]
    else:
        k = -k; ok = np.ones(n - k, bool)
        for i in range(k):
            ok &= same_prev[1 + i: n - k + 1 + i]
        out[k:][ok] = a[:n - k][ok]
    return out

pc = shift(cl, -1); pday = shift(day.astype(float), -1)
o1, c1, c5 = shift(op, 1), shift(cl, 1), shift(cl, 5)
raw = D.raw_close.to_numpy().astype("float64")
F = np.where(cl > 0, raw / cl, np.nan)                     # raw/adj factor on t
raw_pc = pc * F                                             # prev close on t's raw basis
ret = cl / pc - 1
dvol = cl * vo
lo_d = np.datetime64(LO, "D").astype("int64"); hi_d = np.datetime64(HI, "D").astype("int64")
rs_age = D.rs_age.to_numpy()
base_ok = ((day >= lo_d) & (day <= hi_d) & np.isfinite(pc) & (day - pday <= 6) & (raw_pc >= 0.10) & (dvol >= 1e5)
           & ~((rs_age >= 0) & (rs_age <= 5)) & (pc > 0))
band = np.digitize(raw_pc, [1, 5, 20])                     # 0 <$1, 1 $1-5, 2 $5-20, 3 ≥$20 (raw, prev close)
BANDS = ["<$1", "$1-5", "$5-20", "≥$20"]
yr = (day.astype("datetime64[D]").astype("datetime64[Y]").astype(int) + 1970)
atrp = shift(atr, -1) / pc                                  # ATR% known at t−1

# ── states at the close of t ──
def rng_(a, lo, hi):
    a = D[a].to_numpy(); return (a >= lo) & (a <= hi)
shares_t = D.shares.to_numpy().astype("float64") * cl / np.where(raw > 0, raw, np.nan)   # actual count at t
mcap_prev = D.shares.to_numpy().astype("float64") * pc      # today-basis shares × adj prev close = $ cap on t−1
rot = D.rot.to_numpy().astype("float64")
fl = pq.read_table(f"{OUT}/filings.parquet", columns=["cik", "form"]).to_pandas()
fpi = set(fl.loc[fl.form.isin(["6-K", "20-F", "6-K/A", "20-F/A"]), "cik"].unique())
cik = D.cik.to_numpy()
mapped = cik >= 0
it = D.items_t.to_numpy().astype(int)
S = {
    "mapped (CIK found)": mapped,
    "foreign filer (6-K/20-F)": np.isin(cik, list(fpi)),
    "SHELF effective ≤3y": rng_("shelf_age", 0, 1095),
    "S-1/F-1 effective ≤1y": rng_("s1_age", 0, 365),
    "424B any ≤90d": rng_("b424_age", 0, 90),
    "424B5 takedown ≤90d": rng_("b5_age", 0, 90),
    "registration pending": D.pend_n.to_numpy() > 0,
    "SUPPLY any (shelf|S-1≤1y|424B≤90|pending)": None,
    "8-K 3.02 PIPE ≤180d": rng_("pipe_age", 0, 180),
    "8-K 3.01 deficiency ≤180d": rng_("defic_age", 0, 180),
    "NT late filing ≤180d": rng_("nt_age", 0, 180),
    "reverse split 6-365d": rng_("rs_age", 6, 365),
    "filing on t (8-K/6-K)": D.news_t.to_numpy() > 0,
    "  before the open of t": D.news_pre_t.to_numpy() > 0,
    "  8-K 1.01 agreement on t": (it & 1) > 0,
    "  8-K 7.01/8.01 PR on t": (it & (64 | 128)) > 0,
    "  8-K 2.02 results on t": (it & 4) > 0,
    "no 8-K/6-K in 30d": mapped & (D.news_30.to_numpy() == 0),
    "shares <5M": shares_t < 5e6, "shares 5-20M": (shares_t >= 5e6) & (shares_t < 2e7),
    "shares 20-100M": (shares_t >= 2e7) & (shares_t < 1e8), "shares ≥100M": shares_t >= 1e8,
    "mcap(t−1) <$10M": mcap_prev < 1e7, "mcap $10-50M": (mcap_prev >= 1e7) & (mcap_prev < 5e7),
    "mcap $50-300M": (mcap_prev >= 5e7) & (mcap_prev < 3e8), "mcap ≥$300M": mcap_prev >= 3e8,
    "rotation(t) <0.3": rot < 0.3, "rotation 0.3-1": (rot >= 0.3) & (rot < 1), "rotation 1-3": (rot >= 1) & (rot < 3),
    "rotation ≥3 (float traded 3×)": rot >= 3,
}
S["SUPPLY any (shelf|S-1≤1y|424B≤90|pending)"] = (S["SHELF effective ≤3y"] | S["S-1/F-1 effective ≤1y"]
                                                    | S["424B any ≤90d"] | S["registration pending"])
first_day = pd.Series(day).groupby(tk).transform("min").to_numpy()
S["listed <1y (chain age)"] = (day - first_day < 365) & (first_day > np.datetime64("2004-06-01", "D").astype("int64"))

res = {"window": [LO, HI], "universe": "lake CS/CS*/ADRC, raw prev close ≥ $0.10, $vol ≥ $100k, no RS ≤5d"}

# ── A. gainers ──
G = base_ok & (ret >= 0.20) & (ret <= 10) & np.isfinite(c5) & np.isfinite(o1) & (o1 > 0)
gi = np.nonzero(G)[0]
g = pd.DataFrame({"day": day[gi], "yr": yr[gi], "band": band[gi], "tk": tk[gi], "ret": ret[gi],
                  "gap1": o1[gi] / cl[gi] - 1, "c1": c1[gi] / cl[gi] - 1, "c5": c5[gi] / cl[gi] - 1,
                  "o1c5": c5[gi] / o1[gi] - 1, "atrp": atrp[gi]})
g["gb"] = np.digitize(g.ret, [0.4, 1.0])                  # +20-40 / +40-100 / ≥+100
g["aq"] = g.groupby("band").atrp.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).fillna(1)
g["cell"] = g.yr * 1000 + g.band * 100 + g.gb * 10 + g.aq
g["month"] = g.day.values.astype("datetime64[D]").astype("datetime64[M]").astype(int)
for k, m in S.items():
    g[k] = m[gi]
print(f"\nA. gainers ≥+20 %: {len(g):,} events · {g.day.nunique():,} days · {g.tk.nunique():,} chains · mapped {g['mapped (CIK found)'].mean():.0%}")
print("   by band:", {BANDS[b]: int(c) for b, c in g.band.value_counts().sort_index().items()})
OUTC = ["gap1", "c1", "c5", "o1c5"]
def trim(x):
    lo, hi = np.nanpercentile(x, [1, 99]); return np.clip(x, lo, hi)
for c in OUTC:
    g[c + "_t"] = trim(g[c].to_numpy())
allm = {c: (round(100 * g[c + "_t"].mean(), 2), round(100 * g[c].median(), 2)) for c in OUTC}
print("   all gainers (trimmed mean %, median %):", allm, "| P(c5<0)", round((g.c5 < 0).mean(), 3))
res["A_all"] = {"n": len(g), "days": int(g.day.nunique()), "outcomes_tmean_median": allm, "p_c5_neg": round(float((g.c5 < 0).mean()), 3)}

def contrast(df, flag, col):
    x = df[[col, "cell"]].copy(); x["f"] = df[flag].to_numpy()
    a = x.groupby(["cell", "f"])[col].agg(["mean", "size"]).unstack("f")
    a = a.dropna()
    if a.empty or (True not in a["mean"].columns) or (False not in a["mean"].columns):
        return np.nan
    m1, m0 = a["mean"][True], a["mean"][False]; n1, n0 = a["size"][True], a["size"][False]
    w = n1 * n0 / (n1 + n0)
    return float((w * (m1 - m0)).sum() / w.sum())

def boot(df, flag, col, reps=200):
    months = df.month.unique(); byM = {m: idx for m, idx in df.groupby("month").indices.items()}
    vals = []
    for _ in range(reps):
        pick = rng.choice(months, len(months))
        idx = np.concatenate([byM[m] for m in pick])
        vals.append(contrast(df.iloc[idx], flag, col))
    return np.nanpercentile(vals, [2.5, 97.5])

rowsA = []
print(f"\n   {'state at close t':44s} {'n':>7s} {'share':>6s} | {'c5 med':>7s} {'P(c5<0)':>7s} | Δ gap1  Δ c1   Δ c5 [95% CI]    Δ o1c5  (vs ¬state, same cells, trimmed %)")
for k in S:
    f = g[k].astype(bool)
    if f.sum() < 150 or (~f).sum() < 150:
        continue
    d_ = {c: contrast(g, k, c + "_t") * 100 for c in OUTC}
    ci = boot(g, k, "c5_t") * 100
    yrs = g.assign(f=f).groupby("yr").apply(lambda z: contrast(z, k, "c5_t") if (z[k].sum() >= 10 and (~z[k]).sum() >= 10) else np.nan, include_groups=False)
    yv = yrs.dropna()
    neg = int((yv < 0).sum()); pos = int((yv > 0).sum())
    print(f"   {k:44s} {int(f.sum()):7,d} {f.mean():6.1%} | {100*g.c5[f].median():7.1f} {(g.c5[f] < 0).mean():7.3f} | "
          f"{d_['gap1']:+5.1f} {d_['c1']:+5.1f} {d_['c5']:+5.1f} [{ci[0]:+.1f},{ci[1]:+.1f}] {d_['o1c5']:+5.1f}   yrs −/+ {neg}/{pos}")
    rowsA.append({"state": k.strip(), "n": int(f.sum()), "share": round(float(f.mean()), 3),
                  "c5_median": round(float(100 * g.c5[f].median()), 2), "p_c5_neg": round(float((g.c5[f] < 0).mean()), 3),
                  **{f"d_{c}": round(d_[c], 2) for c in OUTC}, "d_c5_ci": [round(float(ci[0]), 2), round(float(ci[1]), 2)],
                  "years_neg_pos": [neg, pos], "yearly_d_c5": {int(a): round(float(b) * 100, 2) for a, b in yv.items()}})
res["A_states"] = rowsA

# ── B. pre-spike direction: any day t, next-day ±20 % ──
nx = shift(cl, 1) / cl - 1
B = base_ok & np.isfinite(nx)
up, dn = B & (nx >= 0.20), B & (nx <= -0.20)
pb_up = np.array([up[B & (band == b)].mean() for b in range(4)]); pb_dn = np.array([dn[B & (band == b)].mean() for b in range(4)])
print(f"\nB. pre-spike, any day: {B.sum():,} rows · base P(+20 %) {up[B].mean():.3%} · P(−20 %) {dn[B].mean():.3%}")
print("   per band P(+20)/P(−20):", {BANDS[b]: (round(100 * pb_up[b], 3), round(100 * pb_dn[b], 3)) for b in range(4)})
rowsB = []
print(f"   {'state at close t':44s} {'n rows':>11s} | {'UP lift':>7s} {'DN lift':>7s} {'UP/DN':>6s} | P(+20) P(−20)")
for k, m in S.items():
    f = B & m
    if f.sum() < 5000:
        continue
    exp_up = sum(pb_up[b] * (f & (band == b)).sum() for b in range(4)); exp_dn = sum(pb_dn[b] * (f & (band == b)).sum() for b in range(4))
    lu, ld = up[f].sum() / exp_up, dn[f].sum() / exp_dn
    print(f"   {k:44s} {int(f.sum()):11,d} | {lu:7.2f} {ld:7.2f} {lu/ld:6.2f} | {up[f].mean():.3%} {dn[f].mean():.3%}")
    rowsB.append({"state": k.strip(), "rows": int(f.sum()), "up_lift": round(float(lu), 3), "dn_lift": round(float(ld), 3),
                  "up_dn": round(float(lu / ld), 3), "p_up": round(float(up[f].mean()), 5), "p_dn": round(float(dn[f].mean()), 5)})
res["B_states"] = rowsB
res["B_base"] = {"rows": int(B.sum()), "p_up": round(float(up[B].mean()), 5), "p_dn": round(float(dn[B].mean()), 5)}

# ── today's 28 gainers: state as of 2026-12-10 (filings only up to 10-27!) ──
tg = pd.read_csv("/Users/sachoki/Desktop/sachoki-desktop/research_out/gainers_pre_v1/today_gainers.csv")
col = "ticker" if "ticker" in tg.columns else tg.columns[0]
last = day.max()
code = {nm: i for i, nm in enumerate(names)}
print(f"\nToday's gainers on {np.datetime64(int(last), 'D')} (SEC state from filings ≤ 2026-10-27):")
for t in tg[col]:
    c = code.get(t)
    if c is None:
        print("  ", t, "not in lake"); continue
    r = np.nonzero((tk == c) & (day == last))[0]
    if not len(r):
        print("  ", t, "no row on last day"); continue
    r = r[0]
    flags = [k.strip() for k in ("SHELF effective ≤3y", "S-1/F-1 effective ≤1y", "424B any ≤90d", "registration pending",
                                 "8-K 3.02 PIPE ≤180d", "8-K 3.01 deficiency ≤180d", "reverse split 6-365d", "foreign filer (6-K/20-F)") if S[k][r]]
    print(f"   {t:8s} cik {cik[r]:>8d} shares {shares_t[r]/1e6:7.1f}M rot {rot[r]:6.2f} mcap(t−1) ${mcap_prev[r]/1e6:7.1f}M | {', '.join(flags)}")
json.dump(res, open("/Users/sachoki/Desktop/sachoki-desktop/research_out/sec_events_v1/describe.json", "w"), indent=1, default=float)
print(f"\ndone {time.time()-t0:.0f}s")
