"""NAKED_POC_V1 — features only, NO outcome is read (no R2 / A2 / M / forward column is touched).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/naked_poc_v1/features.py build|summary|sample

build — per Book21 chain that has at least one liquid-500 day (point-in-time top 500 Book21-eligible names by close × avg_vol_20d):
  1. 15m bars of every raw symbol the chain used (≤ 2021-12-31: source_data/hist_1d/intraday/15m/<sym>.parquet, UTC → ET,
     regular session 09:30-16:00; ≥ 2022-01-01: source_data/massive/bars_from_1m/15m/<sym>.parquet), joined to the chain's
     frame rows by (raw sym, ET day).
  2. BASIS: every 15m bar of day d is rescaled to the daily frame's split basis by ratio = frame close / last 15m close of d
     (prices × ratio, volume ÷ ratio). The day is VALID only if it has ≥ 13 bars and the rescaled 15m high / low stay within
     1 % of the frame's high / low (else a feed / basis problem → no POC that day).
  3. DAILY PROFILE of a valid day: 50 equal price bins over the frame's [low, high]; each 15m bar's volume is spread evenly over
     the bins its [low, high] covers. POC = centre of the fullest bin (first on ties). MID = (high + low) / 2.
     WEEKLY PROFILE (Saturday..Friday week, all chain rows of the week valid): the same over the week's [low, high] from all
     its days' rescaled bars; stamped on the week's LAST session. MID = (week high + week low) / 2.
  4. A source level is DISTINCT when |POC − MID| ≥ 0.20 × its range (else the POC and the MID are the same price and the
     contrast is empty); only distinct sources produce events, for BOTH kinds.
  5. NAKED + FIRST TOUCH on the daily frame. 1D: the side is fixed by the next session s+1 (low > level → ABOVE, high <
     level → BELOW, else it was traded through at once → never naked). First touch from ABOVE = the first later session whose
     low ≤ level (a gap through counts); from BELOW = the first whose high ≥ level. age = sessions since the source.
     1W: the side is fixed by the first session after the source week; the first touch must fall ≥ 2 weeks after the source
     week (week w+1 untouched); age in weeks. Look-ahead cap 1D 250 sessions, 1W 275 sessions (≥ 52 weeks).
  An EVENT = a first touch at age 1D 5..250 sessions / 1W 2..52 weeks on a liquid-500 session (known at that session's
  close; Book21 enters at the next open). held = the touch session closes back on the original side of the level.
  → data/levels.parquet (every distinct source level incl. untouched, for the descriptive revisit rate)
  → data/events.parquet (one row per event-day × tf × side: n_poc / n_mid levels first-touched that day, youngest ages, held)
  → data/valid_days.parquet (chain rows: 15m day valid?, for the join-rate contract)
summary — feature-only counts per window and arm (honesty section).  → data/summary.json
sample — print the 15m bars + profile of a few random valid days (verify_sample: read hits from source)."""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import multiprocessing as mp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
NW = int(os.environ.get("WORKERS", 5))
FIRST, LAST = "2004-01-02", "2026-10-28"
SRC = "/Volumes/QUANT_RESEARCH/source_data"
HIST15 = f"{SRC}/hist_1d/intraday/15m"; NEW15 = f"{SRC}/massive/bars_from_1m/15m"
NBIN = 50; DISTINCT = 0.20; MINBARS = 13; TOL = 0.01
AGE_1D = (5, 250); AGE_1W = (2, 52); LOOK_1D = 250; LOOK_1W = 275
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", LAST)}


def load15(sym):
    """all regular-session 15m bars of one raw symbol → DataFrame day (ET 'YYYY-MM-DD'), ts (sortable), high, low, close, volume"""
    out = []
    f = f"{HIST15}/{sym}.parquet"
    if os.path.exists(f):
        x = pd.read_parquet(f, columns=["date", "high", "low", "close", "volume"])
        et = pd.to_datetime(x.date).dt.tz_localize("UTC").dt.tz_convert("America/New_York")
        mins = et.dt.hour * 60 + et.dt.minute
        keep = (mins >= 570) & (mins < 960) & (et.dt.year <= 2021)
        x = x[keep.to_numpy()]
        et = et[keep.to_numpy()]
        out.append(pd.DataFrame({"day": et.dt.strftime("%Y-%m-%d").to_numpy(), "ts": (mins[keep.to_numpy()]).to_numpy(),
                                 "high": x.high.to_numpy(), "low": x.low.to_numpy(), "close": x.close.to_numpy(), "volume": x.volume.to_numpy()}))
    f = f"{NEW15}/{sym}.parquet"
    if os.path.exists(f):
        x = pd.read_parquet(f, columns=["day", "b", "high", "low", "close", "volume"])
        x = x[x.day >= "2022-01-01"]
        out.append(pd.DataFrame({"day": x.day.to_numpy(), "ts": 570 + 15 * x.b.to_numpy(), "high": x.high.to_numpy(),
                                 "low": x.low.to_numpy(), "close": x.close.to_numpy(), "volume": x.volume.to_numpy()}))
    if not out:
        return None
    x = pd.concat(out, ignore_index=True)
    x = x[np.isfinite(x.high) & np.isfinite(x.low) & np.isfinite(x.close) & (x.volume > 0) & (x.high >= x.low)]
    return x.sort_values(["day", "ts"]).reset_index(drop=True)


def profile_poc(grp, lo, hi, bh, bl, bv):
    """grp: profile index per bar (0..ng-1), lo/hi: range per profile, bars rescaled. → POC price per profile (nan if empty)"""
    ng = len(lo)
    w = (hi - lo) / NBIN
    ok = w > 0
    wg = np.where(ok, w, 1.0)[grp]
    b0 = np.clip(np.floor((bl - lo[grp]) / wg).astype(np.int64), 0, NBIN - 1)
    b1 = np.clip(np.floor((bh - lo[grp]) / wg).astype(np.int64), 0, NBIN - 1)
    b0 = np.minimum(b0, b1)
    share = bv / (b1 - b0 + 1)
    arr = np.zeros((ng, NBIN + 1))
    np.add.at(arr, (grp, b0), share)
    np.add.at(arr, (grp, b1 + 1), -share)
    prof = np.cumsum(arr, axis=1)[:, :NBIN]
    poc = lo + (np.argmax(prof, axis=1) + 0.5) * w
    poc[~ok | (prof.max(axis=1) <= 0)] = np.nan
    return poc


def first_touch(lv, side, src, look, h, l, e):
    """first session j > src with l[j] ≤ lv (side +1 = ABOVE) / h[j] ≥ lv (side −1 = BELOW), within `look` sessions and the chain
    (rows < e). → j or −1"""
    j = np.full(len(lv), -1, np.int64)
    pend = side != 0
    for k in range(1, look + 1):
        r = src + k
        live = pend & (r < e)
        if not live.any():
            break
        rr = np.where(live, r, 0)
        hit = live & (((side == 1) & (l[rr] <= lv)) | ((side == -1) & (h[rr] >= lv)))
        j[hit] = r[hit]
        pend &= ~hit
        pend &= r + 1 < e
    return j


G = {}


def _one(se):
    s, e = se
    B = G
    h, l, c, D, sym, dn = B["h"], B["l"], B["c"], B["D"], B["sym"], B["dn"]
    n = e - s
    rows = np.arange(s, e)
    # ── 1-2. 15m day profiles per frame row
    poc_d = np.full(n, np.nan); valid = np.zeros(n, bool)
    parts = []
    for sy in pd.unique(sym[s:e]):
        m = np.flatnonzero(sym[s:e] == sy)
        x = load15(sy)
        if x is None or not len(x):
            continue
        k_of_day = pd.Series(m, index=D[s:e][m])
        k = k_of_day.reindex(x.day.to_numpy()).to_numpy()
        x = x[np.isfinite(k)]; k = k[np.isfinite(k)].astype(np.int64)
        if not len(x):
            continue
        parts.append((k, x.high.to_numpy(), x.low.to_numpy(), x.close.to_numpy(), x.volume.to_numpy()))
    if not parts:
        return None
    k = np.concatenate([p[0] for p in parts]); bh = np.concatenate([p[1] for p in parts]); bl = np.concatenate([p[2] for p in parts])
    bc = np.concatenate([p[3] for p in parts]); bv = np.concatenate([p[4] for p in parts])
    o = np.argsort(k, kind="stable"); k, bh, bl, bc, bv = k[o], bh[o], bl[o], bc[o], bv[o]
    last = np.r_[np.flatnonzero(np.diff(k)), len(k) - 1]                 # last bar of each day (bars sorted by time within day)
    dk = k[last]
    cnt = np.bincount(k, minlength=n)
    ratio = np.full(n, np.nan); ratio[dk] = c[s + dk] / bc[last]
    rk = ratio[k]
    bh, bl, bv = bh * rk, bl * rk, bv / rk
    mxh = np.full(n, -np.inf); mnl = np.full(n, np.inf)
    np.maximum.at(mxh, k, bh); np.minimum.at(mnl, k, bl)
    hh, ll = h[s:e], l[s:e]
    valid = (cnt >= MINBARS) & np.isfinite(ratio) & (ratio > 0) & (mxh <= hh * (1 + TOL)) & (mnl >= ll * (1 - TOL)) & (hh > ll)
    keep = valid[k]
    poc_v = profile_poc(k[keep], ll, hh, np.minimum(bh[keep], hh[k[keep]]), np.maximum(bl[keep], ll[k[keep]]), bv[keep])
    poc_d = np.where(valid, poc_v, np.nan)
    # weekly
    wk = (dn[s:e] - 2) // 7
    wst = np.r_[0, np.flatnonzero(np.diff(wk)) + 1]; wen = np.r_[wst[1:], n]
    widx = np.repeat(np.arange(len(wst)), wen - wst)
    wall = np.bincount(widx, valid.astype(int), len(wst)) == (wen - wst)
    whi = np.fmax.reduceat(hh, wst); wlo = np.fmin.reduceat(ll, wst)
    g = widx[k]; keepw = wall[g] & keep
    poc_w = profile_poc(g[keepw], wlo, whi, np.minimum(bh[keepw], whi[g[keepw]]), np.maximum(bl[keepw], wlo[g[keepw]]), bv[keepw])
    poc_w = np.where(wall, poc_w, np.nan)
    # ── 4-5. levels, sides, first touches
    recs = []; cnts = {}
    hc, lc = h[s:e], l[s:e]
    for tf in ("1d", "1w"):
        if tf == "1d":
            src = np.flatnonzero(np.isfinite(poc_d)); P = poc_d[src]; Q = (hh[src] + ll[src]) / 2; rng = hh[src] - ll[src]
            nxt = src + 1; look = LOOK_1D
        else:
            wv = np.flatnonzero(np.isfinite(poc_w)); src = wen[wv] - 1; P = poc_w[wv]; Q = (whi[wv] + wlo[wv]) / 2; rng = whi[wv] - wlo[wv]
            nxt = src + 1; look = LOOK_1W
        dist = np.abs(P - Q) >= DISTINCT * rng
        cnts[tf] = (int(len(src)), int(dist.sum()))
        src, P, Q, rng, nxt = src[dist], P[dist], Q[dist], rng[dist], nxt[dist]
        frac = np.abs(P - Q) / rng
        for kind, lv in (("POC", P), ("MID", Q)):
            inb = nxt < n
            nn = np.where(inb, nxt, 0)
            side = np.where(inb & (lc[nn] > lv), 1, np.where(inb & (hc[nn] < lv), -1, 0))
            j = first_touch(lv, side, src, look, hc, lc, n)
            age = np.where(j >= 0, j - src, -1)
            if tf == "1w":
                agew = np.where(j >= 0, wk[np.maximum(j, 0)] - wk[src], -1)
            else:
                agew = np.full(len(j), -1)
            held = np.zeros(len(j), bool)
            t = j >= 0
            held[t] = np.where(side[t] == 1, c[s + j[t]] >= lv[t], c[s + j[t]] <= lv[t])
            recs.append(pd.DataFrame({"tf": tf, "kind": kind, "src_row": s + src, "level": lv, "side": side, "touch_row": np.where(t, s + j, -1),
                                      "age": age, "age_w": agew, "held": held, "frac": frac,
                                      "room": (e - (s + src)) - 1}))
    L = pd.concat(recs, ignore_index=True)
    V = pd.DataFrame({"row": rows, "valid": valid, "has15": cnt > 0})
    return L, V, cnts


def _book():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    L5 = bk.ok & (rk <= 500)
    log("frame", bk.n, "ok", int(bk.ok.sum()), "liquid-500 rows", int(L5.sum()), "days", len(np.unique(bk.D[L5])))
    return bk, L5


def stage_build():
    bk, L5 = _book(); B = bk.B
    G.update(h=bk.h, l=bk.l, c=bk.c, D=np.asarray(bk.D).astype(str), sym=B.sym.to_numpy().astype(str),
             dn=pd.to_datetime(pd.Series(bk.D)).to_numpy().astype("datetime64[D]").astype(np.int64))
    starts = bk.starts; ends = np.r_[starts[1:], bk.n]
    wset = set(np.unique(bk.tk[L5]))
    se = [(int(s), int(e)) for s, e in zip(starts, ends) if bk.tk[s] in wset and e - s >= 30]
    log("chains with a liquid-500 day", len(se), "rows", sum(e - s for s, e in se))
    Ls, Vs = [], []; CN = {"1d": [0, 0], "1w": [0, 0]}
    with mp.get_context("fork").Pool(NW) as pool:
        for i, r in enumerate(pool.imap_unordered(_one, se, chunksize=2)):
            if r is not None:
                Ls.append(r[0]); Vs.append(r[1])
                for tf_, (a_, b_) in r[2].items():
                    CN[tf_][0] += a_; CN[tf_][1] += b_
            if i % 200 == 0:
                log("chains", i, "/", len(se), "levels", sum(len(x) for x in Ls))
    L = pd.concat(Ls, ignore_index=True); V = pd.concat(Vs, ignore_index=True)
    DJ = {tf_: {"sources": a_, "distinct": b_, "distinct_share": round(b_ / max(a_, 1), 3)} for tf_, (a_, b_) in CN.items()}
    json.dump(DJ, open(f"{H}/data/distinct.json", "w"), indent=1); log("distinct", DJ)
    V["d"] = bk.D[V.row.to_numpy()]; V["l5"] = L5[V.row.to_numpy()]; V["sym"] = B.sym.to_numpy()[V.row.to_numpy()]; V["ticker"] = bk.tk[V.row.to_numpy()]
    V.to_parquet(f"{H}/data/valid_days.parquet", index=False)
    L["src_d"] = bk.D[L.src_row.to_numpy()]
    t = L.touch_row.to_numpy() >= 0
    L["touch_d"] = np.where(t, bk.D[np.maximum(L.touch_row.to_numpy(), 0)], "")
    L.to_parquet(f"{H}/data/levels.parquet", index=False)
    # events: first touch within the age window on a liquid-500 session
    in_age = np.where(L.tf == "1d", (L.age >= AGE_1D[0]) & (L.age <= AGE_1D[1]), (L.age_w >= AGE_1W[0]) & (L.age_w <= AGE_1W[1]))
    X = L[t & in_age & (L.side != 0)].copy()
    X = X[L5[X.touch_row.to_numpy()]]
    X["side"] = np.where(X.side == 1, "above", "below")
    kk = ["touch_row", "tf", "side"]
    P = X[X.kind == "POC"].groupby(kk).agg(n_poc=("age", "size"), age_poc=("age", "min"), agew_poc=("age_w", "min"),
                                           held_poc=("held", "max"), frac_poc=("frac", "max"))
    Mi = X[X.kind == "MID"].groupby(kk).agg(n_mid=("age", "size"), age_mid=("age", "min"))
    E = P.join(Mi, how="outer").reset_index().rename(columns={"touch_row": "row"})
    E = E.fillna({"n_poc": 0, "n_mid": 0, "age_poc": -1, "age_mid": -1, "agew_poc": -1, "held_poc": False})
    for col in ("n_poc", "n_mid", "age_poc", "age_mid", "agew_poc"):
        E[col] = E[col].astype(int)
    E["held_poc"] = E.held_poc.astype(bool)
    r = E.row.to_numpy()
    E["d"] = bk.D[r]; E["ticker"] = bk.tk[r]; E["sym"] = B.sym.to_numpy()[r]; E["key"] = E.ticker + "|" + E.tf + "|" + E.side
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    log("levels", len(L), "events (day × tf × side)", len(E), "tickers", E.ticker.nunique())
    log("valid-day rate on liquid-500 rows by year",
        V[V.l5].groupby(V.d[V.l5].str[:4]).valid.mean().round(3).to_dict())
    log("has-15m rate on liquid-500 rows by year",
        V[V.l5].groupby(V.d[V.l5].str[:4]).has15.mean().round(3).to_dict())


def stage_summary():
    E = pd.read_parquet(f"{H}/data/events.parquet"); L = pd.read_parquet(f"{H}/data/levels.parquet")
    V = pd.read_parquet(f"{H}/data/valid_days.parquet")
    out = {"valid_day_rate_l5": round(float(V[V.l5].valid.mean()), 3)}
    # distinct share among all valid source levels is computed in build; recompute here from the POC side of levels
    out["levels"] = {tf: int(((L.tf == tf) & (L.kind == "POC")).sum()) for tf in ("1d", "1w")}
    for tf, side in (("1d", "above"), ("1w", "above"), ("1d", "below")):
        x = E[(E.tf == tf) & (E.side == side)]; o = {}
        for w, (lo, hi) in WIN.items():
            y = x[(x.d >= lo) & (x.d <= hi)]
            arm = y.n_poc > 0; con = (y.n_mid > 0) & ~arm
            o[w] = {a: {"n": int(m.sum()), "days": int(y.d[m].nunique()), "tickers": int(y.ticker[m].nunique())} for a, m in (("arm_POC", arm), ("contrast_MID", con))}
        out[f"{tf}_{side}"] = o
        log(tf, side, json.dumps(o))
    json.dump(out, open(f"{H}/data/summary.json", "w"), indent=1)


def stage_sample():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST)
    L = pd.read_parquet(f"{H}/data/levels.parquet", columns=["tf", "kind", "src_row", "level"])
    x = L[(L.tf == "1d") & (L.kind == "POC")].sample(5, random_state=20261124)
    for _, z in x.iterrows():
        r = int(z.src_row); sy = bk.B.sym.iloc[r]; d = bk.D[r]
        b = load15(sy); b = b[b.day == d]
        print(f"\n{sy} {d} frame H {bk.h[r]:.4f} L {bk.l[r]:.4f} C {bk.c[r]:.4f}  POC {z.level:.4f}  15m last close {b.close.iloc[-1]:.4f}  bars {len(b)}")
        print(b[["ts", "high", "low", "close", "volume"]].to_string(index=False))


if __name__ == "__main__":
    a = sys.argv[1]
    {"build": stage_build, "summary": stage_summary, "sample": stage_sample}[a]()
    log("done", a)
