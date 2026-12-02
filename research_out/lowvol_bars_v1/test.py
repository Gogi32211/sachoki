"""LOWVOL_BARS_V1 test. usage: backend/.venv/bin/python research_out/lowvol_bars_v1/test.py <seal16> → RESULT.json (+ printed summary)"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = SP["tests"]["alpha"]
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
from analytics import paths
from analytics.engine import Store
from signal_engine import compute_signals
from book2 import block_bound, day_bound
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
FAM = {"INSIDE": ["Z9", "T10", "Z10", "T9"], "ODD": ["T11", "T12", "T5", "Z5", "Z11", "Z12"]}
WIN = SP["windows"]; WN = ("MINE", "VERIFY", "HOLDOUT")
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
dstr = np.asarray([str(x)[:10] for x in st.days]); yr = np.asarray(st.year)[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
B = pd.read_parquet(paths.BARS, columns=["sym", "open", "high", "low", "close", "volume", "atr_14", "avg_vol_20d"])
sym = B.sym.astype(str).to_numpy(); o, h, l, c, v, atr, av = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "atr_14", "avg_vol_20d")); del B
rk = pd.Series(c * av).where(elig & np.isfinite(c * av)).groupby(day).rank(ascending=False, method="first").to_numpy(); L5 = elig & (rk <= 500)
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
idx = np.arange(N)
# ── rvol (previous 20 days, same chain) ──
cs = np.r_[0.0, np.cumsum(np.nan_to_num(v))]
ok20 = idx >= 20; ok20[ok20] = tid[idx[ok20] - 20] == tid[idx[ok20]]
m20 = np.full(N, np.nan); m20[ok20] = (cs[idx[ok20]] - cs[idx[ok20] - 20]) / 20
rv = np.where((m20 > 0) & (v > 0), v / np.where(m20 > 0, m20, 1), np.nan)
# ── codes on liquid-500 rows from (t−1, t) pairs ──
r = np.flatnonzero(L5 & (idx >= 1)); r = r[tid[r - 1] == tid[r]]
pair = np.empty(2 * len(r), np.int64); pair[0::2] = r - 1; pair[1::2] = r
code = np.full(N, "", dtype=object); code[r] = compute_signals(pd.DataFrame({"open": o[pair], "high": h[pair], "low": l[pair], "close": c[pair]})).sig_name.to_numpy()[1::2]
log("codes on", len(r), "liquid-500 rows")
# ── contract vs the app's zone_pcross tz (app-coded rows, 2015 + 2024) ──
Z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
Z["d"] = Z.d.astype(str).str[:10]; Z = Z[Z.d.str[:4].isin(["2015", "2024"]) & Z.tz.notna()]
Z["sym"] = Z.sym.astype(str).str.split("~").str[0]
K = pd.DataFrame({"sym": pd.Series(sym[r]).str.split("~").str[0].to_numpy(), "d": dstr[day[r]], "i": r}); K = K[K.d.str[:4].isin(["2015", "2024"])]
J = K.merge(Z, on=["sym", "d"]); mine = code[J.i.to_numpy()]; app = J.tz.astype(str).to_numpy()
CON = {"joined_app_coded": int(len(J))}
for cd in FAM["INSIDE"] + FAM["ODD"]:
    u = (mine == cd) | (app == cd); CON[cd] = round(float(((mine == cd) & (app == cd)).sum() / max(u.sum(), 1)), 4)
log("contract 1D", CON)
if min(CON[cd] for cd in FAM["INSIDE"] + FAM["ODD"]) < 0.95:
    json.dump({"seal": SEAL, "contract_1D": CON, "ABORT": "1D contract < 95 %"}, open(f"{H}/RESULT.json", "w"), indent=1); sys.exit("ABORT: 1D contract")


# ── outcomes 1D ──
@njit(cache=False)
def outs(o, h, l, c, atr, tid):
    n = len(c); s10 = np.full(n, np.nan); h20 = np.full(n, np.nan); brk = np.zeros(n, np.int8)
    for i in range(1, n - 20):
        if tid[i + 20] != tid[i] or tid[i - 1] != tid[i] or o[i + 1] <= 0:
            continue
        hi = -1e18; lo = 1e18
        for j in range(i + 1, i + 11):
            hi = max(hi, h[j]); lo = min(lo, l[j])
            if brk[i] == 0:
                if c[j] > h[i - 1]: brk[i] = 1
                elif c[j] < l[i - 1]: brk[i] = -1
        if atr[i] > 0: s10[i] = (hi - lo) / atr[i]
        h20[i] = (c[i + 20] / o[i + 1] - 1) * 100
    return s10, h20, brk


s10, h20, brk = outs(o, h, l, c, atr, tid)
ul = L5 & np.isfinite(h20)
k1 = day * 100 + band * 10 + atrq
A20 = h20 - pd.Series(h20[ul]).groupby(k1[ul]).mean().reindex(k1).to_numpy()
dsum = np.bincount(day[ul], h20[ul], minlength=len(dstr)); dcnt = np.bincount(day[ul], minlength=len(dstr))
end_ok = np.zeros(N, bool); end_ok[:-20] = tid[20:] == tid[:-20]
endidx = np.full(N, 10 ** 9, dtype=np.int64); endidx[:-20] = day[20:]
def dix(lo, hi): return int(np.searchsorted(dstr, lo, "left")), int(np.searchsorted(dstr, hi, "right")) - 1


def inwin(w):
    a_, b_ = dix(*WIN[w]); return (day >= a_) & (day <= b_) & end_ok & (endidx <= b_)


def arm_stats(arm, ctl, cellkey, size, w_rows=None):
    """size + direction stats for an arm vs its control (cell-matched)."""
    a = np.flatnonzero(arm); cmask = ctl
    out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    if len(a) < 30: return out
    cm_s = pd.Series(size[cmask]).groupby(cellkey[cmask]).mean(); es = cm_s.reindex(cellkey[a]).to_numpy(); ks = np.isfinite(es) & np.isfinite(size[a])
    cm_a = pd.Series(A20[cmask]).groupby(cellkey[cmask]).mean(); ea = cm_a.reindex(cellkey[a]).to_numpy(); ka = np.isfinite(ea) & np.isfinite(A20[a])
    # M20 = h20 − same-day mean h20 of liquid-500 rows not in the arm
    an = np.bincount(day[a], minlength=len(dstr)); asum = np.bincount(day[a], h20[a], minlength=len(dstr))
    mk = (dsum[day[a]] - asum[day[a]]) / np.maximum(dcnt[day[a]] - an[day[a]], 1); m20 = h20[a] - mk
    out |= {"size_arm": round(float(np.mean(size[a][ks])), 3), "size_ctrl_exp": round(float(np.mean(es[ks])), 3),
            "lift": round(float(np.mean(size[a][ks]) / np.mean(es[ks])), 3), "size_diff": (size[a][ks] - es[ks]), "size_days": day[a][ks],
            "M20": round(float(np.mean(m20)), 3), "M20_median": round(float(np.median(m20)), 3), "m20_vec": m20, "m20_days": day[a],
            "D_dir": round(float(np.mean(A20[a][ka] - ea[ka])), 3), "raw_h20": round(float(np.mean(h20[a])), 3),
            "raw_h20_median": round(float(np.median(h20[a])), 3), "up%": round(float((h20[a] > 0).mean() * 100), 1),
            "brk_up%": round(float((brk[a] == 1).mean() * 100), 1), "brk_dn%": round(float((brk[a] == -1).mean() * 100), 1),
            "ctrl_n": int(cmask.sum()), "ctrl_brk_up%": round(float((brk[cmask] == 1).mean() * 100), 1), "ctrl_brk_dn%": round(float((brk[cmask] == -1).mean() * 100), 1)}
    return out


def clean(d):
    return {k: v for k, v in d.items() if not isinstance(v, np.ndarray)}


RES = {"seal": SEAL, "contract_1D": CON, "tests": {}, "descriptive": {}}
valid = L5 & np.isfinite(rv) & np.isfinite(s10) & np.isfinite(h20) & (atrq >= 0) & (band >= 0)
codeidx = {cd: i for i, cd in enumerate(sorted(set(FAM["INSIDE"] + FAM["ODD"])))}
cser = pd.Series(code); cint = cser.map(codeidx).fillna(-1).astype(int).to_numpy(); del cser
cell1 = yr * 10000 + atrq * 1000 + band * 100 + np.maximum(cint, 0)
for fam, hs, hd in (("INSIDE", "H1", "H2"), ("ODD", "H4", "H5")):
    inF = np.isin(code, FAM[fam]) & valid
    S = {w: arm_stats(inF & inwin(w) & (rv <= 0.5), inF & inwin(w) & (rv >= 0.8) & (rv <= 1.25), cell1, s10) for w in WN}
    # pooled MINE+VERIFY
    P = arm_stats(inF & (inwin("MINE") | inwin("VERIFY")) & (rv <= 0.5), inF & (inwin("MINE") | inwin("VERIFY")) & (rv >= 0.8) & (rv <= 1.25), cell1, s10)
    # size verdict
    stop = S["MINE"].get("lift", 0) < 1.10
    bb = block_bound(P["size_diff"], P["size_days"], ALPHA, side=1); db = day_bound(P["size_diff"], P["size_days"], ALPHA, side=1)
    if stop: vs = "STOP (first test)"
    elif P["lift"] >= 1.20 and bb > 0 and S["VERIFY"]["lift"] > 1.0 and P["days"] >= 200 and P["tickers"] >= 100: vs = "SUPPORTED"
    elif P["lift"] >= 1.10 and db > 0: vs = "WEAK"
    else: vs = "NULL"
    RES["tests"][hs] = {"family": fam, "tf": "1D", "kind": "size", "windows": {w: clean(S[w]) for w in WN}, "pooled": clean(P) | {"block_bound": round(bb, 3), "day_bound": round(db, 3)}, "VERDICT": vs}
    # direction verdict
    m0 = S["MINE"]; side = 1 if m0.get("M20", 0) >= 0 else -1
    stopd = abs(m0.get("M20", 0)) < 0.19 and abs(m0.get("D_dir", 0)) < 0.19
    bbd = block_bound(P["m20_vec"], P["m20_days"], ALPHA / 2, side=side); dbd = day_bound(P["m20_vec"], P["m20_days"], ALPHA / 2, side=side)
    if stopd: vd = "STOP (first test)"
    elif side * P["M20"] >= 0.19 and side * bbd > 0 and side * S["VERIFY"]["M20"] > 0 and P["days"] >= 200 and P["tickers"] >= 100: vd = "SUPPORTED"
    elif side * P["M20"] >= 0.095 and side * dbd > 0: vd = "WEAK"
    else: vd = "NULL"
    lab = "adds over normal volume" if side * P["D_dir"] >= 0.19 else "≈ control"
    RES["tests"][hd] = {"family": fam, "tf": "1D", "kind": "direction", "side": side, "windows": {w: clean(S[w]) for w in WN},
                        "pooled": clean(P) | {"block_bound": round(bbd, 3), "day_bound": round(dbd, 3)}, "VERDICT": vd, "label": lab}
    log(fam, "size", vs, {w: (S[w].get("lift"), S[w].get("n")) for w in WN}, "| dir", vd, lab, {w: (S[w].get("M20"), S[w].get("D_dir")) for w in WN})
    # descriptive: plateau, per code, other-codes control, eras, years, bands
    D = {}
    both = inwin("MINE") | inwin("VERIFY")
    for thr in (0.3, 0.5, 0.7):
        x = arm_stats(inF & both & (rv <= thr), inF & both & (rv >= 0.8) & (rv <= 1.25), cell1, s10); D[f"plateau_{thr}"] = {k: x.get(k) for k in ("n", "lift", "M20", "D_dir")}
    for cd in FAM[fam]:
        x = arm_stats((code == cd) & valid & both & (rv <= 0.5), (code == cd) & valid & both & (rv >= 0.8) & (rv <= 1.25), cell1, s10)
        D[f"code_{cd}"] = {k: x.get(k) for k in ("n", "lift", "M20", "M20_median", "D_dir", "brk_up%", "brk_dn%", "ctrl_brk_up%", "ctrl_brk_dn%")}
    oth = ~np.isin(code, FAM["INSIDE"] + FAM["ODD"]) & (code != "") & (code != "NONE") & valid & both
    x = arm_stats(oth & (rv <= 0.5), oth & (rv >= 0.8) & (rv <= 1.25), cell1, s10); D["other_codes_low_vs_normal"] = {k: x.get(k) for k in ("n", "lift", "M20", "D_dir")}
    eras = [("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"), ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2026-12-31")]
    for nm, lo, hi in eras:
        a_, b_ = dix(lo, hi); m = (day >= a_) & (day <= b_) & end_ok
        x = arm_stats(inF & m & (rv <= 0.5), inF & m & (rv >= 0.8) & (rv <= 1.25), cell1, s10); D[f"era_{nm}"] = {k: x.get(k) for k in ("n", "lift", "M20", "M20_median", "D_dir")}
    yy = {}
    for y in range(2004, 2027):
        m = (yr == y) & end_ok
        x = arm_stats(inF & m & (rv <= 0.5), inF & m & (rv >= 0.8) & (rv <= 1.25), cell1, s10)
        if x["n"] >= 30: yy[y] = [x.get("lift"), x.get("M20"), x["n"]]
    D["years"] = yy
    for bi, bn_ in enumerate(("<21", "21-89", ">=89")):
        x = arm_stats(inF & both & (band == bi) & (rv <= 0.5), inF & both & (band == bi) & (rv >= 0.8) & (rv <= 1.25), cell1, s10)
        D[f"band_{bn_}"] = {k: x.get(k) for k in ("n", "lift", "M20", "D_dir")}
    RES["descriptive"][fam + "_1D"] = D
del s10, h20, A20, brk
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("1D done")

# ══ 1H part ══
K_BACK, K_FWD = 23, 4
same_next = np.r_[tid[1:] == tid[:-1], False]
uni = np.zeros(N, bool); uni[1:] = L5[:-1] & same_next[:-1]; uni &= dstr[day] >= "2004-01-01"
need = np.zeros(N, bool); u = np.flatnonzero(uni)
for k in range(-K_BACK, K_FWD + 1):
    j = u + k; okk = (j >= 0) & (j < N); j = j[okk]; need[j[tid[j] == tid[u[okk]]]] = True
NR = np.flatnonzero(need); tick = np.asarray([s.split("~")[0] for s in sym[NR]])
need_df = pd.DataFrame({"ticker": tick, "d": dstr[day[NR]], "row": NR.astype(np.int64)}); del tick
con = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb", read_only=True); con.register("need", need_df[need_df.d <= "2021-12-31"])
P0 = con.execute("""SELECT n.row, b.date AS ts, b.open, b.high, b.low, b.close, b.volume, COALESCE(NULLIF(b.t_sig, ''), NULLIF(b.z_sig, ''), 'NONE') AS app
                    FROM bars b JOIN need n ON b.ticker = n.ticker AND CAST(b.date AS DATE) = CAST(n.d AS DATE)""").fetchdf(); con.close()
P0 = P0.sort_values(["row", "ts"]); P0["bin"] = P0.groupby("row").cumcount().astype(np.int8); P0 = P0.drop(columns=["ts"])
parts = [P0]
for t, g in need_df[need_df.d >= "2022-01-01"].groupby("ticker"):
    f = f"/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/1h/{t}.parquet"
    if not os.path.exists(f): continue
    x = pd.read_parquet(f, columns=["day", "b", "open", "high", "low", "close", "volume"]); x["day"] = x.day.astype(str).str[:10]
    x = x.merge(g[["d", "row"]], left_on="day", right_on="d")
    if len(x): parts.append(pd.DataFrame({"row": x.row.to_numpy(np.int64), "open": x.open, "high": x.high, "low": x.low, "close": x.close, "volume": x.volume, "app": "NA", "bin": x.b.astype(np.int8)}))
P = pd.concat(parts, ignore_index=True).sort_values(["row", "bin"]).reset_index(drop=True); del parts, P0, need_df
log("1H bars", len(P))
rr = P.row.to_numpy(np.int64); lastc = P.groupby("row").close.transform("last").to_numpy(float)
ur, ui = np.unique(rr, return_index=True); fu = c[ur] / lastc[ui]


@njit(cache=False)
def carry(ur, fu, tid):
    fc = fu.copy()
    for k in range(1, len(ur)):
        if tid[ur[k]] == tid[ur[k - 1]] and ur[k] == ur[k - 1] + 1 and np.isfinite(fc[k - 1]) and fc[k - 1] > 0 and abs(fu[k] / fc[k - 1] - 1) < 0.03:
            fc[k] = fc[k - 1]
    return fc


fac = carry(ur, fu, tid)[np.searchsorted(ur, rr)]
for c_ in ("open", "high", "low", "close"): P[c_] = P[c_].to_numpy(float) * fac
okf = np.isfinite(fac) & (fac > 0); P = P[okf].reset_index(drop=True); rr = P.row.to_numpy(np.int64); bn = P.bin.to_numpy(np.int64)
prev_ok = np.zeros(len(P), bool)
prev_ok[1:] = ((rr[1:] == rr[:-1]) & (bn[1:] == bn[:-1] + 1)) | ((rr[1:] == rr[:-1] + 1) & (tid[rr[1:]] == tid[rr[:-1]]) & (bn[1:] == 0))
seg = np.cumsum(~prev_ok).astype(np.int64)
code1 = compute_signals(P[["open", "high", "low", "close"]]).sig_name.to_numpy().astype(object); code1[~prev_ok] = "NONE"
cm1 = (P.app.to_numpy() != "NA") & uni[rr] & prev_ok
CON1 = round(float((code1[cm1] == P.app.to_numpy()[cm1]).mean()), 4); log("contract 1H", CON1); RES["contract_1H"] = CON1
if CON1 < 0.95:
    RES["ABORT_1H"] = "1H contract < 95 %"; json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); sys.exit("ABORT 1H")
o1, h1, l1, c1, v1 = (P[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))
ur, ui = np.unique(rr, return_index=True); cnt = np.diff(np.r_[ui, len(rr)])


@njit(cache=False)
def feats1h(o, h, l, c, v, rr, bn, seg, tid, ur, ui, cnt):
    n = len(c); rv = np.full(n, np.nan); s20 = np.full(n, np.nan); atr = np.full(n, np.nan)
    # ATR14 on the segment
    tr = np.full(n, np.nan)
    for i in range(1, n):
        if seg[i] == seg[i - 1]:
            tr[i] = max(h[i], c[i - 1]) - min(l[i], c[i - 1])
    for i in range(15, n):
        if seg[i - 14] == seg[i]:
            s = 0.0
            for j in range(i - 13, i + 1): s += tr[j]
            atr[i] = s / 14
    for i in range(n):
        # same-bin volume over the previous 20 lake days
        k0 = np.searchsorted(ur, rr[i]); tot = 0.0; f = 0
        for k in range(1, 21):
            kk = k0 - k
            if kk < 0 or ur[kk] != rr[i] - k or tid[ur[kk]] != tid[rr[i]]: break
            st_ = ui[kk]
            for j in range(st_, st_ + cnt[kk]):
                if bn[j] == bn[i]:
                    tot += v[j]; f += 1; break
        if f >= 15 and tot > 0 and v[i] > 0: rv[i] = v[i] / (tot / f)
        if i + 20 < n and seg[i + 20] == seg[i] and atr[i] > 0:
            hi = -1e18; lo = 1e18
            for j in range(i + 1, i + 21):
                hi = max(hi, h[j]); lo = min(lo, l[j])
            s20[i] = (hi - lo) / atr[i]
    return rv, s20


rv1, s20 = feats1h(o1, h1, l1, c1, v1, rr, bn, seg, tid, ur, ui, cnt)
E = uni[rr] & np.isfinite(rv1) & np.isfinite(s20)
pr = rr - 1; dd1 = day[rr]; yy1 = yr[rr]
cint1 = pd.Series(code1).map(codeidx).fillna(-1).astype(int).to_numpy()
cell1h = yy1 * 1000000 + bn * 100000 + np.maximum(cint1, 0) * 1000 + np.maximum(atrq[pr], 0) * 10 + np.maximum(band[pr], 0)
log("1H features", int(E.sum()))


def arm1h(arm, ctl):
    a = np.flatnonzero(arm)
    out = {"n": int(len(a)), "days": int(len(np.unique(dd1[a]))), "tickers": int(len(np.unique(tid[rr[a]])))}
    if len(a) < 30: return out, None, None
    cm_s = pd.Series(s20[ctl]).groupby(cell1h[ctl]).mean(); es = cm_s.reindex(cell1h[a]).to_numpy(); ks = np.isfinite(es)
    out |= {"size_arm": round(float(s20[a][ks].mean()), 3), "size_ctrl_exp": round(float(es[ks].mean()), 3), "lift": round(float(s20[a][ks].mean() / es[ks].mean()), 3), "ctrl_n": int(ctl.sum())}
    return out, s20[a][ks] - es[ks], dd1[a][ks]


def win1h(w):
    a_, b_ = dix(*WIN[w]); return (dd1 >= a_) & (dd1 <= b_)


for fam, hs in (("INSIDE", "H3"), ("ODD", "H6")):
    inF = np.isin(code1, FAM[fam]) & E
    S = {w: arm1h(inF & win1h(w) & (rv1 <= 0.5), inF & win1h(w) & (rv1 >= 0.8) & (rv1 <= 1.25))[0] for w in WN}
    both = win1h("MINE") | win1h("VERIFY")
    Pp, diff, dds = arm1h(inF & both & (rv1 <= 0.5), inF & both & (rv1 >= 0.8) & (rv1 <= 1.25))
    stop = S["MINE"].get("lift", 0) < 1.10
    bb = block_bound(diff, dds, ALPHA, side=1) if diff is not None else float("nan"); db = day_bound(diff, dds, ALPHA, side=1) if diff is not None else float("nan")
    if stop: vs = "STOP (first test)"
    elif Pp.get("lift", 0) >= 1.20 and bb > 0 and S["VERIFY"].get("lift", 0) > 1.0 and Pp["days"] >= 200 and Pp["tickers"] >= 100: vs = "SUPPORTED"
    elif Pp.get("lift", 0) >= 1.10 and db > 0: vs = "WEAK"
    else: vs = "NULL"
    D = {}
    for thr in (0.3, 0.7):
        D[f"plateau_{thr}"] = arm1h(inF & both & (rv1 <= thr), inF & both & (rv1 >= 0.8) & (rv1 <= 1.25))[0]
    for cd in FAM[fam]:
        m = (code1 == cd) & E & both; D[f"code_{cd}"] = arm1h(m & (rv1 <= 0.5), m & (rv1 >= 0.8) & (rv1 <= 1.25))[0]
    oth = ~np.isin(code1, FAM["INSIDE"] + FAM["ODD"]) & (code1 != "NONE") & E & both
    D["other_codes_low_vs_normal"] = arm1h(oth & (rv1 <= 0.5), oth & (rv1 >= 0.8) & (rv1 <= 1.25))[0]
    D["bins"] = {int(b_): arm1h(inF & both & (bn == b_) & (rv1 <= 0.5), inF & both & (bn == b_) & (rv1 >= 0.8) & (rv1 <= 1.25))[0].get("lift") for b_ in range(7)}
    RES["tests"][hs] = {"family": fam, "tf": "1H", "kind": "size", "windows": S, "pooled": Pp | {"block_bound": round(bb, 3), "day_bound": round(db, 3)}, "VERDICT": vs}
    RES["descriptive"][fam + "_1H"] = D
    log(fam, "1H size", vs, {w: (S[w].get("lift"), S[w].get("n")) for w in WN})
RES["k_pass"] = sum(t["VERDICT"] == "SUPPORTED" for t in RES["tests"].values())
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {h_: RES["tests"][h_]["VERDICT"] for h_ in sorted(RES["tests"])})
