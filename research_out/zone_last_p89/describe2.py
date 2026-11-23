"""ZONE_LAST_P89 — step 3 (describe2: stamp-suspect pivot columns DROPPED; lift2 = also controls the distance to the box top; money cell = year × band × position decile):
ZONE_LAST_P89 — step 2: which known-at-close features mark the LAST in-zone P89 before an UP exit (<= 10 bars)?
Cell = year × price band × zone-position decile × k89 bucket (1/2/3/4+) × zone age (<=10 / 11-30 / 31+); res = y − cell mean (within the universe).
lift = mean res(F) − mean res(not F); also the same for last_dn (a feature that lifts BOTH = 'exit soon', not direction).
Money: M = Book21 market-excess Book60 (purged to 2012), M − cell mean M; lift F vs not F.
Pre-set 'interesting': lift_up >= +3 pp, day-bootstrap CI > 0, >= 6/9 years, n >= 200, M lift >= +0.19."""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; LO, HI = "2004-01-02", "2012-12-31"
rng = np.random.default_rng(20261124); t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first=LO, last=HI, hist=LAKE); M = bk.market_excess(); D = bk.D; c = bk.c; av = bk.B["avg_vol_20d"].to_numpy(float)
P = pd.read_parquet(f"{H}/data/events.parquet"); j = P.j.to_numpy()
P["M"] = np.where(bk.in_window(j, LO, HI), M[j], np.nan); P["band"] = np.asarray(bk.band)[j]
dv = pd.Series(c * av).where(bk.ok); P["l500"] = (dv.groupby(D).rank(ascending=False).to_numpy() <= 500)[j]
P["pd"] = np.clip((P.zpos.fillna(0.5) * 10).astype(int), 0, 9); P["kb"] = np.minimum(P.k89, 4); P["ab"] = np.digitize(P.zage, [11, 31])
P["cell"] = P.d.str[:4] + "_" + P.band.astype(str) + "_" + P.pd.astype(str) + "_" + P.kb.astype(str) + "_" + P.ab.astype(str)
P["tb"] = np.digitize(P.top_atr.fillna(9), [0, .5, 1, 2]); P["cell2"] = P.cell + "_" + P.tb.astype(str); P["cellm"] = P.d.str[:4] + "_" + P.band.astype(str) + "_" + P.pd.astype(str)
P["yu"] = P.last_up.astype(float); P["yd"] = P.last_dn.astype(float)

# ---- binary features
F = {}
def add(name, mask, fam):
    if any(k in name for k in ("pivot", "swing")): return
    m = np.asarray(mask, bool)
    if 200 <= m.sum() <= len(m) - 200:
        F[name] = (m, fam)
for col, fam in (("tz", "TZ"), ("lsig", "L"), ("tz_prev", "TZprev")):
    for v_, k_ in P[col].value_counts().items():
        if k_ >= 200: add(f"{col}={v_}", P[col] == v_, fam)
add("gap", P.gap.fillna(False), "TZ"); add("P34 same bar", P.p34, "P34"); add("P34 1-10 bars before", P.p34_age.between(1, 10) & ~P.p34, "P34")
for t_ in ("ACC", "REACC", "OTHER"): add(f"ztype={t_}", P.ztype == t_, "zone")
for lab, lo_, hi_ in (("<1x", 0, 1), ("1-1.5x", 1, 1.5), ("1.5-2.5x", 1.5, 2.5), (">=2.5x", 2.5, 1e9)): add(f"vol {lab}", P.vx.between(lo_, hi_, inclusive="left"), "bar")
for lab, lo_, hi_ in (("low", 0, .34), ("mid", .34, .67), ("top", .67, 1.01)): add(f"CLV {lab}", P.clv.between(lo_, hi_, inclusive="left"), "bar")
for lab, lo_, hi_ in (("above top", -99, 0), ("0-0.5 ATR", 0, .5), ("0.5-1 ATR", .5, 1), ("1-2 ATR", 1, 2), (">=2 ATR", 2, 99)): add(f"to box top {lab}", P.top_atr.between(lo_, hi_, inclusive="left"), "bar")
for lab, lo_, hi_ in (("<45", 0, 45), ("45-55", 45, 55), ("55-65", 55, 65), (">=65", 65, 101)): add(f"RSI {lab}", P.rsi.between(lo_, hi_, inclusive="left"), "bar")
for lab, lo_, hi_ in (("<-3%", -9, -.03), ("-3..+3%", -.03, .03), ("+3..+8%", .03, .08), (">=+8%", .08, 9)): add(f"ret5 {lab}", P.ret5.between(lo_, hi_, inclusive="left"), "bar")
for col in ("tr_phase", "tr_pos", "tr_dir"):
    for v_ in P[col].unique(): add(f"{col}={v_}", P[col] == v_, "TR")
P["tr_root"] = P.tr_type.str.extract(r"^(A|RA|D|RD|BASE)")[0].fillna("-") + P.tr_type.str.extract(r"(✗|#1|#2|\?)$")[0].fillna("")
for v_ in P.tr_root.unique(): add(f"tr_type={v_}", P.tr_root == v_, "TR")
for ev in ("SC", "BC", "AR", "SPRING", "UT", "LPS", "LPSY", "ST(B)", "UT(B)", "ATTACK", "SOS", "SOW", "ST"):
    add(f"TR {ev} same bar", P.tr_ev.str.split("|").apply(lambda s: ev in s), "TR")
    add(f"TR {ev} in d-3..d", P.tr_ev3.str.split("|").apply(lambda s: ev in s), "TR")
SKIP = {"sig_p89", "sig_any_p", "price_gt_89", "price_lt_89"}            # P89 itself / mechanical with the event
cov = P.has_studio.to_numpy()
for col in [x for x in P.columns if x.startswith("s_") or x.startswith("w3_")]:
    base = col.split("_", 1)[1]
    if base in SKIP: continue
    add(col, (P[col].fillna(0) > 0) & cov, "studio" if col.startswith("s_") else "studio-w3")
for col in [x for x in P.columns if x.startswith("c_")]:
    for v_, k_ in P[col].value_counts().items():
        if k_ >= 200 and str(v_) not in ("", "None", "nan"): add(f"{col}={v_}", (P[col] == v_) & cov, "studio-cat")
log("features", len(F))
LOOK = ("swing", "wyc_", "pivot", "_rl", "_rh", "phys_wyc")                    # stamp-suspect: reported, flagged

def boot_diff(res, m, d):
    ud, di = np.unique(d, return_inverse=True); a = np.bincount(di, res * m, len(ud)); an = np.bincount(di, m.astype(float), len(ud))
    b = np.bincount(di, res * ~m, len(ud)); bn = np.bincount(di, (~m).astype(float), len(ud)); I = rng.integers(0, len(ud), (400, len(ud)))
    return a[I].sum(1) / an[I].sum(1) - b[I].sum(1) / bn[I].sum(1)

out = {}
for uni in ("all", "liquid500"):
    U = P if uni == "all" else P[P.l500]
    ix = U.index.to_numpy(); cm = U.groupby("cell")
    ru = (U.yu - cm.yu.transform("mean")).to_numpy(); rd = (U.yd - cm.yd.transform("mean")).to_numpy()
    ru2 = (U.yu - U.groupby("cell2").yu.transform("mean")).to_numpy()
    mm = U.M.notna().to_numpy(); rm = (U.M - U.groupby("cellm").M.transform("mean")).to_numpy(); Mraw = U.M.to_numpy()
    up_ = U.last_up.to_numpy()
    d_ = U.d.to_numpy(); yr = d_.astype("U4")
    log(uni, "events", len(U), "base P(last_up)", round(U.yu.mean() * 100, 1), "P(last_dn)", round(U.yd.mean() * 100, 1),
        "M last_up (hindsight)", round(U.M[U.last_up].mean(), 2), "M others", round(U.M[~U.last_up].mean(), 2))
    rows = []
    for name, (m_all, fam) in F.items():
        m = m_all[ix]
        if m.sum() < 200 or (~m).sum() < 200: continue
        lu = ru[m].mean() - ru[~m].mean(); ld = rd[m].mean() - rd[~m].mean()
        bs = boot_diff(ru, m, d_); ys = pd.Series(ru).groupby(yr).apply(lambda s: 0) * 0
        yl = pd.DataFrame({"r": ru, "m": m, "y": yr}).groupby("y").apply(lambda g: g.r[g.m].mean() - g.r[~g.m].mean() if g.m.sum() >= 10 else np.nan).dropna()
        mx = rm[m & mm & np.isfinite(rm)]; mo = rm[~m & mm & np.isfinite(rm)]
        r = {"feature": name, "fam": fam, "n": int(m.sum()), "in_last%": round(m[up_].mean() * 100, 1), "in_other%": round(m[~up_].mean() * 100, 1),
             "lift_up": round(lu * 100, 2), "lift_geo": round((ru2[m].mean() - ru2[~m].mean()) * 100, 2), "M_raw": round(float(np.nanmean(Mraw[m])), 2),
             "ci": [round(np.percentile(bs, 2.5) * 100, 1), round(np.percentile(bs, 97.5) * 100, 1)], "yrs": f"{int((yl > 0).sum())}/{len(yl)}",
             "lift_dn": round(ld * 100, 2), "M_lift": round(mx.mean() - mo.mean(), 3) if len(mx) > 50 else None, "M_med": round(float(np.median(mx)), 2) if len(mx) > 50 else None,
             "stamp_suspect": any(k in name for k in LOOK)}
        r["interesting"] = bool(r["lift_up"] >= 3 and r["ci"][0] > 0 and (yl > 0).sum() >= 6 and r["n"] >= 200 and (r["M_lift"] or -9) >= 0.19)
        rows.append(r)
    R = pd.DataFrame(rows).sort_values("lift_up", ascending=False); out[uni] = R.to_dict("records")
    pd.set_option("display.width", 250); pd.set_option("display.max_rows", 400)
    cols = ["feature", "fam", "n", "in_last%", "in_other%", "lift_up", "ci", "yrs", "lift_geo", "lift_dn", "M_raw", "M_lift", "M_med", "interesting"]
    print(uni, "M raw all in-zone P89", round(float(np.nanmean(Mraw)), 2))
    print(f"\n===== {uni}: TOP 45 by lift_up"); print(R[cols].head(45).to_string(index=False))
    print(f"\n===== {uni}: BOTTOM 20"); print(R[cols].tail(20).to_string(index=False))
    print(f"\n===== {uni}: TR + TZ/L + P34 + bar families (all)"); print(R[R.fam.isin(["TR", "P34", "bar", "zone", "TZ", "L", "TZprev"]) & ((R.lift_up.abs() >= 1.5) | R.fam.eq("TR"))][cols].to_string(index=False))
    print(f"\n{uni}: features {len(R)}, CI>0 & lift>=3: {int(((R.lift_up >= 3) & (R.ci.str[0] > 0)).sum())}, interesting {int(R.interesting.sum())}, "
          f"expected false CI>0 by chance ~{round(len(R) * 0.025)}")
    print(R[R.interesting][cols].to_string(index=False))
json.dump(out, open(f"{H}/DESCRIBE2.json", "w"), default=str, ensure_ascii=False)
log("done")
