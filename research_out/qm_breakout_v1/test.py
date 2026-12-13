"""QM_BREAKOUT_V1 — the sealed test. usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/qm_breakout_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
S, CAP, RISK, WCAP = 0.0015, 120, 0.01, 0.25; SD_FLOOR = RISK / WCAP
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; o, h, l, c = bk.o, bk.h, bk.l, bk.c; D = bk.D.astype(str); ends = bk.ends_of
sma = lambda w: pd.Series(c).rolling(w, min_periods=w).mean().to_numpy()
SMA10, SMA20 = sma(10), sma(20)
days_all = np.unique(D); LAST = days_all[-1]; alive_cut = days_all[-11]                # a series whose last bar is after this is "still trading"
C = pd.read_parquet(f"{H}/data/cands.parquet")
C["valid"] = C.has_1m & C.basis_ok & C.emi.notna() & C.lod.notna()
C["entry_m"] = np.maximum(C.trig, C.eo); C["sd"] = (C.entry_m - C.lod) / C.entry_m
C["valid"] &= (C.sd > 0) & (C.sd <= C.adr)
log("candidates", C.grp.value_counts().to_dict(), "| valid entries", C[C.valid].grp.value_counts().to_dict())


def sim(r, ma):
    """One trade by the sealed rules. Returns (return net of costs, exit row, bars held, stopped on the entry day, half sold)."""
    row1 = int(r.row1); f = float(r.f); E = float(r.entry_m) * f; stop = float(r.lod) * f; e_eff = E * (1 + S)
    val = lambda px: px * (1 - S) / e_eff - 1
    if pd.notna(r.post_lo) and r.post_lo <= r.lod:                             # same-day stop (1m path)
        x = r.x_open if pd.notna(r.x_open) else r.lod
        return val(min(float(r.lod), float(x)) * f), row1, 0, True, False
    end = int(ends[row1]) - 1; last = min(row1 + CAP, end)
    w_left, acc, half = 1.0, 0.0, False
    pend = c[row1] < ma[row1]                                                   # entry day closes below the average -> out at the next open
    j = row1
    while True:
        if j == last and j == row1:                                             # no later bar at all
            return val(c[j]), j, 0, False, half
        j += 1
        if pend:
            return acc + w_left * val(o[j]), j, j - row1, False, half
        if o[j] <= stop:
            return acc + w_left * val(o[j]), j, j - row1, False, half
        if l[j] <= stop:
            return acc + w_left * val(stop), j, j - row1, False, half
        if j == row1 + 3 and not half and c[j] > E:                             # 4th session, in profit: sell half, stop of the rest -> entry
            acc += 0.5 * val(c[j]); w_left = 0.5; half = True; stop = E
        if j >= last:
            return acc + w_left * val(c[j]), j, j - row1, False, half
        pend = c[j] < ma[j]


def run(df, ma=SMA10):
    out = np.full((len(df), 5), np.nan)
    for i, r in enumerate(df.itertuples(index=False)):
        out[i] = sim(r, ma)
    return out


def window_of(row1):
    """purged membership: entry day in the window and the 120-bar cap (or the series' own end) on or before the window end."""
    row1 = np.asarray(row1, np.int64); end = ends[row1] - 1; capr = np.minimum(row1 + CAP, end); capped = row1 + CAP <= end
    lab = np.full(len(row1), "", dtype=object)
    for wn in ("MINE", "VERIFY", "HOLDOUT"):
        lo, hi = W[wn]
        inside = (D[row1] >= lo) & (D[row1] <= hi) & (D[capr] <= hi) & (capped | (D[end] <= alive_cut))
        lab[inside] = wn
    return lab


V = C[C.valid].reset_index(drop=True)
res = run(V); V["ret"], V["exit_row"], V["bars"], V["d1stop"], V["half"] = res[:, 0], res[:, 1].astype(np.int64), res[:, 2], res[:, 3] > 0, res[:, 4] > 0
V["R_eff"] = V.ret / np.maximum(V.sd, SD_FLOOR); V["R_raw"] = V.ret / V.sd
V["win_"] = window_of(V.row1.to_numpy()); V = V[V.win_ != ""].reset_index(drop=True)
V["yr"] = V.d1.str[:4].astype(int)
log("simulated", len(V), V.grp.value_counts().to_dict())

# controls: cell means (need >= 3 valid controls)
CT = V[V.grp == "CTRL"]; g = CT.groupby(["d1", "atrq", "band"]).R_eff
cell = pd.DataFrame({"cm": g.mean(), "cn": g.size()}).reset_index()


def stream(mask_col):
    """SETUP trades of one hypothesis, one position per ticker at a time (chronological skip while the previous trade is open)."""
    X = V[(V.grp == "SETUP") & mask_col(V)].sort_values(["ticker", "row1"]).reset_index(drop=True)
    keep = np.ones(len(X), bool); last_tk, last_exit = None, -1
    for i, (t, r1, ex) in enumerate(zip(X.ticker, X.row1, X.exit_row)):
        if t == last_tk and r1 <= last_exit:
            keep[i] = False; continue
        last_tk, last_exit = t, ex
    X = X[keep].merge(cell, on=["d1", "atrq", "band"], how="left")
    X["x"] = np.where(X.cn >= 3, X.R_eff - X.cm, np.nan)
    return X, int((~keep).sum())


def dist(X):
    w = X.R_raw > 0
    return {"n": int(len(X)), "days": int(X.d1.nunique()), "tickers": int(X.ticker.nunique()), "mean_R_eff": round(float(X.R_eff.mean()), 4),
            "median_R_eff": round(float(X.R_eff.median()), 4), "mean_R_raw": round(float(X.R_raw.mean()), 4), "win_%": round(100 * float(w.mean()), 1),
            "mean_win_R": round(float(X.R_raw[w].mean()), 3) if w.any() else None, "mean_loss_R": round(float(X.R_raw[~w].mean()), 3) if (~w).any() else None,
            "share_ge_5R_%": round(100 * float((X.R_raw >= 5).mean()), 2), "share_ge_10R_%": round(100 * float((X.R_raw >= 10).mean()), 2),
            "mean_win_R_eff": round(float(X.R_eff[w].mean()), 3) if w.any() else None, "mean_loss_R_eff": round(float(X.R_eff[~w].mean()), 3) if (~w).any() else None,
            "share_R_eff_ge_5_%": round(100 * float((X.R_eff >= 5).mean()), 2), "share_R_eff_ge_10_%": round(100 * float((X.R_eff >= 10).mean()), 2),
            "mean_ret_%": round(100 * float(X.ret.mean()), 3), "median_ret_%": round(100 * float(X.ret.median()), 3),
            "mean_stop_dist_%": round(100 * float(X.sd.mean()), 2), "mean_bars": round(float(X.bars.mean()), 1),
            "stopped_entry_day_%": round(100 * float(X.d1stop.mean()), 1), "half_sold_%": round(100 * float(X.half.mean()), 1)}


def bounds(x, d):
    x = np.asarray(x, float); m = np.isfinite(x); x, d = x[m], np.asarray(d)[m]
    if len(x) < 30:
        return {"n": int(len(x))}
    return {"n": int(len(x)), "mean": round(float(x.mean()), 4), "block_bound": round(block_bound(x, d, ALPHA), 4), "day_bound": round(day_bound(x, d, ALPHA), 4),
            "day_CI95": [round(day_bound(x, d, 0.025), 4), round(day_bound(x, d, 0.025, side=-1), 4)]}


def verdict(X):
    P = X[X.win_.isin(["MINE", "VERIFY"])]; M = X[X.win_ == "MINE"]; Vf = X[X.win_ == "VERIFY"]
    r = {"first_test_MINE_mean_R_eff": round(float(M.R_eff.mean()), 4) if len(M) else None, "n_MINE": int(len(M))}
    r["STOP"] = bool(not len(M) or M.R_eff.mean() <= 0)
    xs = P.dropna(subset=["x"]); yy = xs.groupby("yr").x.mean(); ys = xs.groupby("yr").x.sum(); pos = ys[ys > 0]
    r.update({"pooled_raw": bounds(P.R_eff, P.d1), "pooled_x": bounds(xs.x, xs.d1), "control_coverage_%": round(100 * float(P.x.notna().mean()), 1) if len(P) else None,
              "MINE_x": round(float(M.x.mean()), 4) if M.x.notna().any() else None, "VERIFY_x": round(float(Vf.x.mean()), 4) if Vf.x.notna().any() else None,
              "MINE_raw": round(float(M.R_eff.mean()), 4) if len(M) else None, "VERIFY_raw": round(float(Vf.R_eff.mean()), 4) if len(Vf) else None,
              "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(float(pos.max() / pos.sum()), 3) if len(pos) else None,
              "days": int(xs.d1.nunique()), "tickers": int(xs.ticker.nunique()),
              "yearly": {int(k): {"n": int(v), "R_eff": round(float(P[P.yr == k].R_eff.mean()), 3), "x": round(float(yy.get(k, np.nan)), 3)} for k, v in P.yr.value_counts().sort_index().items()}})
    px = r["pooled_x"]; ok_n = r["days"] >= 200 and r["tickers"] >= 100
    if r["STOP"]:
        v = "NULL"
    elif (px.get("mean", -9) >= 0.10 and px.get("block_bound", -9) > 0 and (r["MINE_x"] or -9) > 0 and (r["VERIFY_x"] or -9) > 0 and r["pooled_raw"].get("mean", -9) > 0
          and int(r["years_pos"].split("/")[0]) >= 12 and (r["max_year_share"] or 9) <= 0.25 and ok_n):
        v = "SUPPORTED"
    elif px.get("mean", -9) >= 0.05 and px.get("day_bound", -9) > 0:
        v = "WEAK"
    else:
        v = "NULL"
    r["verdict"] = v
    return r


# SPY filter at the decision bar t
SP = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").sort_values("d").reset_index(drop=True)
s10, s20 = SP.close.rolling(10).mean(), SP.close.rolling(20).mean()
SP["on"] = (s10 > s20) & (s10 > s10.shift(5)) & (s20 > s20.shift(5)); mkt_on = dict(zip(SP.d.astype(str), SP.on))


def account(X, lo, hi):
    """1 % risk per trade, 25 % position cap, total exposure <= 100 %; equity stepped at each exit (realised). Per day: exits of
    earlier entries are booked first, then the day's entries (a trade stopped on its entry day is booked at once)."""
    X = X[(X.d1 >= lo) & (X.d1 <= hi)].sort_values(["d1", "cid"]).reset_index(drop=True)
    if not len(X):
        return {}
    ex_day = D[X.exit_row.to_numpy()]; d1 = X.d1.to_numpy()
    w_ = np.minimum(RISK / np.maximum(X.sd.to_numpy(), 1e-9), WCAP); ret = X.ret.to_numpy()
    ev = sorted([(d, 1, i) for i, d in enumerate(d1)] + [(d, 0, i) for i, d in enumerate(ex_day) if d != d1[i]])
    eq, openw, taken, skipped, curve = 1.0, {}, 0, 0, [(d1[0], 1.0)]
    for d, kind, i in ev:
        if kind == 0:
            if i in openw:
                eq *= 1 + openw.pop(i) * ret[i]; curve.append((d, eq))
        elif sum(openw.values()) + w_[i] <= 1.0:
            taken += 1
            if ex_day[i] == d:
                eq *= 1 + w_[i] * ret[i]; curve.append((d, eq))
            else:
                openw[i] = w_[i]
        else:
            skipped += 1
    cv = pd.Series([v for _, v in curve]); peak = cv.cummax()
    yrs = max((pd.Timestamp(hi) - pd.Timestamp(lo)).days / 365.25, 1e-9)
    sp = SP[(SP.d >= lo) & (SP.d <= hi)]
    return {"trades_taken": taken, "skipped_no_room": skipped, "final_equity_x": round(float(eq), 3), "CAGR_%": round(100 * (eq ** (1 / yrs) - 1), 2),
            "maxDD_%": round(100 * float((cv / peak - 1).min()), 1), "SPY_price_CAGR_%": round(100 * ((sp.close.iloc[-1] / sp.close.iloc[0]) ** (1 / yrs) - 1), 2),
            "SPY_maxDD_%": round(100 * float((sp.close / sp.close.cummax() - 1).min()), 1)}


OUT = {"seal": SEAL, "counts": {"candidates": C.grp.value_counts().to_dict(), "valid_entries": C[C.valid].grp.value_counts().to_dict(),
                                 "simulated_in_windows": V.grp.value_counts().to_dict()}}
HYP = {"H1_LITERAL": lambda v: v.h1.astype(bool), "H2_WIDE": lambda v: pd.Series(True, index=v.index)}
STREAMS = {}
for hn, fn in HYP.items():
    X, skipped = stream(fn); STREAMS[hn] = X
    P = X[X.win_.isin(["MINE", "VERIFY"])]
    r = verdict(X); r["skipped_position_already_open"] = skipped
    r["dist_2004_21"] = dist(P); r["dist_MINE"] = dist(X[X.win_ == "MINE"]); r["dist_VERIFY"] = dist(X[X.win_ == "VERIFY"])
    Hh = X[X.win_ == "HOLDOUT"]
    r["HOLDOUT_2022_26"] = {**dist(Hh), "x": bounds(Hh.x, Hh.d1)} if len(Hh) else {}
    on = P.d_t.map(mkt_on).fillna(False).astype(bool)
    r["market_filter"] = {"on": {**dist(P[on]), "x_mean": round(float(P.x[on].mean()), 4)}, "off": {**dist(P[~on]), "x_mean": round(float(P.x[~on].mean()), 4)}} if on.any() and (~on).any() else {}
    # SMA20 trail (descriptive): same entries
    r20 = run(P, SMA20); Re20 = r20[:, 0] / np.maximum(P.sd.to_numpy(), SD_FLOOR)
    r["trail_SMA20"] = {"mean_R_eff": round(float(np.nanmean(Re20)), 4), "mean_bars": round(float(np.nanmean(r20[:, 2])), 1), "mean_ret_%": round(100 * float(np.nanmean(r20[:, 0])), 3)}
    # the same decision bars with the Book exit (market excess %)
    M2 = bk.market_excess(); rt = P.row_t.to_numpy(); okb = bk.ok[rt] & np.isfinite(M2[rt])
    r["book_exit_same_bars"] = {"n": int(okb.sum()), "M_%": round(float(M2[rt][okb].mean()), 3), "raw_%": round(float(bk.R2[rt][okb].mean()), 3),
                                "day_CI95": [round(day_bound(M2[rt][okb], D[rt][okb], 0.025), 3), round(day_bound(M2[rt][okb], D[rt][okb], 0.025, side=-1), 3)]} if okb.sum() >= 30 else {}
    r["account_2004_21"] = account(P, "2004-01-02", "2021-12-31"); r["account_2004_21_filter_on"] = account(P[on], "2004-01-02", "2021-12-31")
    r["account_2022_26"] = account(Hh, "2022-01-03", "2026-10-28") if len(Hh) else {}
    OUT[hn] = r
    log(hn, "verdict", r["verdict"], "| MINE raw", r["first_test_MINE_mean_R_eff"], "| pooled raw", r["pooled_raw"].get("mean"), "| pooled x", r["pooled_x"].get("mean"), "bb", r["pooled_x"].get("block_bound"))

# controls and leaders-without-pause, 2004-21 (descriptive)
for gname in ("CTRL", "LNB"):
    G = V[(V.grp == gname) & V.win_.isin(["MINE", "VERIFY"])]
    OUT[f"group_{gname}_2004_21"] = dist(G) if len(G) else {}
X2 = STREAMS["H2_WIDE"]; P2 = X2[X2.win_.isin(["MINE", "VERIFY"])]
L = V[(V.grp == "LNB") & V.win_.isin(["MINE", "VERIFY"])]
if len(L) and len(P2):
    lm = L.groupby("d1").R_eff.mean(); z = P2.assign(lm=P2.d1.map(lm)).dropna(subset=["lm"])
    OUT["pause_adds_over_leaders_same_day"] = {"H2_minus_LNB": bounds(z.R_eff - z.lm, z.d1)}
    z1 = z[z.h1.astype(bool)]; OUT["pause_adds_over_leaders_same_day"]["H1_minus_LNB"] = bounds(z1.R_eff - z1.lm, z1.d1)
OUT["final"] = {hn: {"verdict": OUT[hn]["verdict"]} for hn in HYP}
OUT["final"]["note"] = "; ".join(f"{hn}: " + ("first-test STOP (MINE mean R_eff <= 0)" if OUT[hn]["STOP"] else f"pooled x {OUT[hn]['pooled_x'].get('mean')} R, raw {OUT[hn]['pooled_raw'].get('mean')} R") for hn in HYP)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
