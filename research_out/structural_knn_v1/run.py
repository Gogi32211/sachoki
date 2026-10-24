"""STRUCTURAL_KNN_V1 — sealed experiment (k=6). See spec.json. Research only: nothing here reaches the app or the Brain.
usage: backend/.venv/bin/python research_out/structural_knn_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, os.path.join(R, "backend"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from common import Book, edge_fires, S_, log, FIRST, LAST
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SP = json.load(open(f"{H}/spec.json"))
K, KS, LAG, NPLAC, NBOOT = 100, (50, 100, 200), 61, 200, 2000
ALPHA_PCT = 100 * 0.05 / 6                     # one-sided lower bound percentile (0.833)
DEC0 = SP["decision_window"]["from"]; MINE = tuple(SP["decision_window"]["MINE_sign_check"]); MAIN = tuple(SP["decision_window"]["MAIN_explored"])
F8 = ["rsi", "ret5", "ret20", "dist_hi", "close_pos", "lvrel", "atrp", "ext200"]
AX = list("ECAMTVSQ")

# ── 1. book, outcomes ──────────────────────────────────────────────────────────────────────────────────────
Bk = Book(); n = Bk.n; D = Bk.D; tk = Bk.tk
sessions = np.unique(D); di_all = np.searchsorted(sessions, D)


@njit(cache=False)
def mae20(o, l, idx, ends_of, s_):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + s_); m = 1e18
        for q in range(b + 1, min(b + 21, jend)):
            m = min(m, l[q])
        out[k] = (m / e - 1) * 100
    return out


def outcomes(ix):
    ix = np.asarray(ix, np.int64); r = Bk.ret(ix)
    cm = Bk.cm.reindex(pd.MultiIndex.from_arrays([D[ix], Bk.band[ix], Bk.aq(ix)])).to_numpy()
    return r - cm, (r <= -15.149).astype(float), r, mae20(Bk.o, Bk.l, ix, Bk.ends_of, S_)

# ── 2. features (raw, <= t only) → percentile within date among liquid rows ────────────────────────────────
def raw_features(df):
    g = df.groupby("ticker", sort=False); c = df.c
    pos = g.cumcount().to_numpy()
    out = pd.DataFrame(index=df.index)
    out["rsi"] = df.rsi
    out["ret5"] = c / g.c.shift(5) - 1
    out["ret20"] = c / g.c.shift(20) - 1
    out["dist_hi"] = c / g.h.transform(lambda s: s.rolling(252, min_periods=120).max()) - 1
    rng_ = (df.h - df.l)
    out["close_pos"] = np.where(rng_ > 0, (c - df.l) / rng_.where(rng_ > 0), 0.5)
    vm = g.v.transform(lambda s: s.shift(1).rolling(20, min_periods=10).mean())
    out["lvrel"] = np.log((df.v / vm).where((df.v > 0) & (vm > 0)))
    out["atrp"] = df.atr / c
    ema = g.c.transform(lambda s: s.ewm(span=200, adjust=False).mean())
    out["ext200"] = np.where(pos >= 149, np.log(c / ema), np.nan)
    return out


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr, rsi_14 rsi
    FROM bars WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf()
SPY = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE ticker='SPY' QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY date").fetchdf()
a.close()
RAW = raw_features(X); log("raw features", len(RAW))
# temporal-integrity check: features of 3 random tickers recomputed on history truncated at a random date == stored
rng_chk = np.random.default_rng(1)
for t_ in rng_chk.choice(X.ticker.unique(), 3, replace=False):
    sub = X[X.ticker == t_]
    if len(sub) < 300: continue
    cut = sub.d.iloc[int(rng_chk.integers(200, len(sub) - 1))]
    tr = raw_features(sub[sub.d <= cut].reset_index(drop=True)).iloc[-1]
    st_ = RAW.loc[sub.index[sub.d == cut][0]]
    assert np.allclose(tr[F8].astype(float).to_numpy(), st_[F8].astype(float).to_numpy(), equal_nan=True), (t_, cut)
log("lookahead check on raw features: OK")
pos_x = pd.Series(np.arange(len(X)), index=pd.MultiIndex.from_arrays([X.ticker.to_numpy(), X.d.to_numpy()]))
xi = pos_x.reindex(pd.MultiIndex.from_arrays([tk, D])).to_numpy()
assert np.isfinite(xi).all(); xi = xi.astype(np.int64)
FR = RAW.iloc[xi].reset_index(drop=True)            # aligned to Book rows
PCT = pd.DataFrame(index=FR.index, columns=F8, dtype=float)
liq = Bk.liq
for f in F8:
    s = FR[f].where(liq)
    PCT[f] = s.groupby(D).rank(pct=True, method="average")
PCT = PCT.to_numpy(np.float32); complete = np.isfinite(PCT).all(1)
log("percentiles; complete liquid rows", int((complete & liq).sum()))

# evidence axes, earnings, regime
ev = pd.read_parquet(os.path.join(R, "data", "evidence.parquet"), columns=["ticker", "date", "ev_n", "ev_ax"])
evi = pd.MultiIndex.from_arrays([ev.ticker.to_numpy(), ev.date.astype(str).str[:10].to_numpy()])
evs = pd.DataFrame({"ev_n": ev.ev_n.to_numpy(), "ev_ax": ev.ev_ax.fillna("").to_numpy()}, index=evi)
evs = evs[~evs.index.duplicated()].reindex(pd.MultiIndex.from_arrays([tk, D]))
EV_N = evs.ev_n.fillna(0).to_numpy(int); EV_AX = evs.ev_ax.fillna("").to_numpy()
AXM = np.stack([np.char.find(EV_AX.astype(str), a_) >= 0 for a_ in AX], 1).astype(np.float32)
from earnings_feed import load as _eload
ED = _eload()
EARN = np.zeros(n, bool)
dnum = D.astype("datetime64[D]").astype(np.int64)
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; end_ = np.r_[start[1:], n]
for s0, e0 in zip(start, end_):
    rep = ED.get(tk[s0])
    if not rep: continue
    rn = np.array(sorted(rep), dtype="datetime64[D]").astype(np.int64)
    k_ = np.searchsorted(rn, dnum[s0:e0], "right") - 1
    ok_ = k_ >= 0
    gap = np.where(ok_, dnum[s0:e0] - rn[np.clip(k_, 0, None)], 99)
    EARN[s0:e0] = ok_ & (gap >= 0) & (gap <= 3)
spy = SPY.set_index("d").c; spy_ema = spy.ewm(span=200, adjust=False).mean()
reg = (spy > spy_ema).reindex(sessions).ffill().fillna(True).to_numpy()
REG = reg[di_all].astype(int)
log("earn share (liquid)", round(float(EARN[liq].mean()), 4), "regime ABOVE share", round(float(REG[liq].mean()), 3))

# ── 3. pools and decision sets ─────────────────────────────────────────────────────────────────────────────
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()] & complete[F.i.to_numpy()]].drop_duplicates("i").sort_values("i").reset_index(drop=True)
F["setup"] = F.codes.str.split().str[0]
fi = F.i.to_numpy()
F["adj"], F["stop"], F["ret"], F["mae20"] = outcomes(fi)
F = F[np.isfinite(F.adj.to_numpy())].reset_index(drop=True); fi = F.i.to_numpy()
F["di"] = di_all[fi]; F["earn"] = EARN[fi].astype(int); F["reg"] = REG[fi]; F["ev_n"] = EV_N[fi]; F["aq"] = Bk.aq(fi); F["band"] = Bk.band[fi]
log("P_EDGE / fires", len(F), "earn share", round(F.earn.mean(), 4))


def every40(seed, exclude=None):
    r_ = np.random.default_rng(seed)
    ix = np.concatenate([np.arange(s + r_.integers(40), e, 40) for s, e in zip(start, end_)])
    ix = ix[Bk.ok[ix] & complete[ix]]
    if exclude is not None: ix = np.setdiff1d(ix, exclude)
    return ix


c1 = every40(7101); c2 = every40(7102, exclude=c1)
def frame_of(ix):
    G = pd.DataFrame({"i": ix, "ticker": tk[ix], "d": D[ix]})
    G["adj"], G["stop"], G["ret"], G["mae20"] = outcomes(ix)
    G = G[np.isfinite(G.adj.to_numpy())].reset_index(drop=True); j = G.i.to_numpy()
    G["di"] = di_all[j]; G["earn"] = EARN[j].astype(int); G["reg"] = REG[j]; G["band"] = Bk.band[j]
    return G
PC, SC = frame_of(c1), frame_of(c2)
log("P_CTRL", len(PC), "S_CTRL2", len(SC))

# ── 4. kNN engine (exact, chronological) + placebo ─────────────────────────────────────────────────────────
def knn(P, PXm, Dd, DXm, key_cols, label):
    """For every decision: admissible = P rows with di <= d - LAG and the same key; K nearest → mean adj / stop share."""
    N = len(Dd); out = {f"adj{k}": np.full(N, np.nan) for k in KS}; out["stop100"] = np.full(N, np.nan); out["n_adm"] = np.zeros(N, int)
    out["maxdi_ok"] = True
    plac_adj = np.full((NPLAC, N), np.nan, np.float32); plac_stop = np.full((NPLAC, N), np.nan, np.float32)
    rng = np.random.default_rng(20261024)
    pk = P[key_cols].astype(int).astype(str).agg("|".join, axis=1).to_numpy(); dk = Dd[key_cols].astype(int).astype(str).agg("|".join, axis=1).to_numpy()
    for key in sorted(set(dk)):
        pm = np.flatnonzero(pk == key); pm = pm[np.argsort(P.di.to_numpy()[pm], kind="stable")]
        Xp = PXm[pm].astype(np.float32); X2 = (Xp.astype(np.float64) ** 2).sum(1)
        dip = P.di.to_numpy()[pm]; yp = P.adj.to_numpy()[pm]; sp = P.stop.to_numpy()[pm]
        dm = np.flatnonzero(dk == key); ddi = Dd.di.to_numpy()[dm]
        for d_ in np.unique(ddi):
            rows = dm[ddi == d_]; na = int(np.searchsorted(dip, d_ - LAG, "right")); out["n_adm"][rows] = na
            if na < K: continue
            if na and dip[na - 1] > d_ - LAG: out["maxdi_ok"] = False
            Xa, X2a, ya, sa = Xp[:na], X2[:na], yp[:na], sp[:na]
            kk = min(max(KS), na)
            for c0 in range(0, len(rows), 128):
                rr = rows[c0:c0 + 128]; Q = DXm[rr].astype(np.float32)
                d2 = (Q.astype(np.float64) ** 2).sum(1)[:, None] + X2a[None, :] - 2.0 * (Q @ Xa.T)
                nn = np.argpartition(d2, kk - 1, axis=1)[:, :kk]
                srt = np.take_along_axis(d2, nn, 1).argsort(1); nn = np.take_along_axis(nn, srt, 1)
                for k in KS:
                    if na >= k: out[f"adj{k}"][rr] = ya[nn[:, :k]].mean(1)
                out["stop100"][rr] = sa[nn[:, :K]].mean(1)
            # placebo: 100 uniform draws WITHOUT replacement from the same admissible pool (rejection of duplicate rows)
            m = len(rows)
            if na >= 5000:
                # large pool: draw with replacement and redraw any row holding a duplicate (exact uniform subsets)
                dr = rng.integers(0, na, (NPLAC, m, K))
                while True:
                    s_ = np.sort(dr, axis=2); bad = (np.diff(s_, axis=2) == 0).any(2)
                    if not bad.any(): break
                    dr[bad] = rng.integers(0, na, (int(bad.sum()), K))
            else:
                # small pool: rejection almost never succeeds (P(no dup) ~ exp(-K^2/2na)) — the K smallest of na
                # uniform random keys is an exact uniform subset without replacement
                dr = np.empty((NPLAC, m, K), np.int64)
                for rep in range(NPLAC):
                    dr[rep] = np.argpartition(rng.random((m, na)), K - 1, axis=1)[:, :K]
            plac_adj[:, rows] = ya[dr].mean(2); plac_stop[:, rows] = sa[dr].mean(2)
        log(label, "key", key, "done:", len(dm), "decisions")
    log(label, "predicted", int(np.isfinite(out["adj100"]).sum()), "of", N, "| lag rule held:", out["maxdi_ok"])
    assert out["maxdi_ok"]
    return out, plac_adj, plac_stop


FX = PCT[F.i.to_numpy()]; inwin = (F.d >= DEC0).to_numpy()
DEC = F[inwin].reset_index(drop=True); DX = FX[inwin]
B, plB_adj, plB_stop = knn(F, FX, DEC, DX, ["earn"], "kNN-B (P_EDGE)")
C, plC_adj, _ = knn(F, FX, DEC, DX, ["earn", "reg"], "kNN-C (P_EDGE_REGIME)")

X16 = np.hstack([PCT, AXM])
PCX = X16[PC.i.to_numpy()]; SCw = (SC.d >= DEC0).to_numpy(); SD = SC[SCw].reset_index(drop=True); SDX = X16[SD.i.to_numpy()]
B3, pl3_adj, _ = knn(PC, PCX, SD, SDX, ["earn"], "kNN-B ctrl (T3)")
C4, pl4_adj, _ = knn(PC, PCX, SD, SDX, ["earn", "reg"], "kNN-C ctrl (T4)")

# ── 5. ridge (monthly refit, stricter cutoff) ──────────────────────────────────────────────────────────────
from sklearn.linear_model import Ridge
ridge = np.full(len(DEC), np.nan); mon = DEC.d.str[:7].to_numpy()
for e_ in (0, 1):
    for mo in np.unique(mon):
        rows = np.flatnonzero((mon == mo) & (DEC.earn.to_numpy() == e_))
        if not len(rows): continue
        first_di = int(np.searchsorted(sessions, mo + "-01"))
        tr = (F.earn.to_numpy() == e_) & (F.di.to_numpy() <= first_di - LAG)
        if tr.sum() < K: continue
        ridge[rows] = Ridge(alpha=1.0).fit(FX[tr], F.adj.to_numpy()[tr]).predict(DX[rows])
log("ridge predicted", int(np.isfinite(ridge).sum()))

# ── 6. statistics ──────────────────────────────────────────────────────────────────────────────────────────
BR = np.random.default_rng(20261025)


def demean(v, cells):
    _, ci = np.unique(cells, return_inverse=True)
    return v - (np.bincount(ci, v) / np.bincount(ci))[ci]


def beta_stats(y, pred, cells, days, tick, years, placebo=None):
    z = (pred - pred.mean()) / pred.std(); zt, yt = demean(z, cells), demean(y, cells)
    beta = float((zt * yt).sum() / (zt * zt).sum())
    ud, ix = np.unique(days, return_inverse=True); szy = np.bincount(ix, zt * yt); szz = np.bincount(ix, zt * zt)
    I = BR.integers(0, len(ud), (NBOOT, len(ud))); bb = szy[I].sum(1) / szz[I].sum(1)
    q = np.quantile(z, [1 / 3, 2 / 3]); econ = beta * float(z[z >= q[1]].mean() - z[z <= q[0]].mean())
    yrs = {y_: round(float((zt * yt)[years == y_].sum() / (zt * zt)[years == y_].sum()), 3) for y_ in ("2024", "2025", "2026") if (years == y_).any()}
    contrib = pd.Series(zt * yt).groupby(tick).sum().sort_values(ascending=False)
    keep = ~np.isin(tick, contrib.index[:10]); beta_drop = float((zt * yt)[keep].sum() / (zt * zt)[keep].sum())
    res = dict(n=int(len(y)), days=int(len(ud)), beta=round(beta, 4), lb=round(float(np.percentile(bb, ALPHA_PCT)), 4),
               ci95=np.round(np.percentile(bb, [2.5, 97.5]), 4).tolist(), econ_pp=round(econ, 3), years=yrs, beta_drop10=round(beta_drop, 4),
               top_third_minus_bottom=round(float(y[z >= q[1]].mean() - y[z <= q[0]].mean()), 3))
    if placebo is not None:
        pb = []
        for p_ in placebo:
            zz = (p_ - p_.mean()) / p_.std(); zzt = demean(zz, cells); pb.append(float((zzt * yt).sum() / (zzt * zzt).sum()))
        res["placebo_p99"] = round(float(np.percentile(pb, 99)), 4); res["placebo_mean"] = round(float(np.mean(pb)), 4)
    return res


def cells_of(Dset):
    return (Dset.setup + "|" + pd.cut(Dset.ev_n, [-1, 2, 4, 99], labels=["le2", "3-4", "ge5"]).astype(str)).to_numpy()


def beta_test(mask_main, mask_mine, pred, plac, Dset):
    y = Dset.adj.to_numpy(); cells = cells_of(Dset)
    yr = Dset.d.str[:4].to_numpy()
    m_ = mask_main; main = beta_stats(y[m_], pred[m_], cells[m_], Dset.d.to_numpy()[m_], Dset.ticker.to_numpy()[m_], yr[m_],
                                      None if plac is None else plac[:, m_].astype(float))
    mi = mask_mine; mine = beta_stats(y[mi], pred[mi], cells[mi], Dset.d.to_numpy()[mi], Dset.ticker.to_numpy()[mi], yr[mi])
    passed = bool(main["lb"] > 0 and main["econ_pp"] >= 1.0 and mine["beta"] > 0 and sum(v > 0 for v in main["years"].values()) >= 2
                  and main["beta"] > main.get("placebo_p99", -np.inf) and main["beta_drop10"] > 0)
    return dict(MAIN=main, MINE_sign=dict(beta=mine["beta"], n=mine["n"]), PASS=passed)


ev_set = np.isfinite(B["adj100"]) & np.isfinite(C["adj100"]) & np.isfinite(ridge)
E = DEC[ev_set].reset_index(drop=True)
inM = ((E.d >= MAIN[0]) & (E.d <= MAIN[1])).to_numpy(); inm = ((E.d >= MINE[0]) & (E.d <= MINE[1])).to_numpy()
pB, pC, pR = B["adj100"][ev_set], C["adj100"][ev_set], ridge[ev_set]
RES = {"seal": SEAL, "n_fires_window": int(len(DEC)), "n_evaluated": int(len(E)), "n_main": int(inM.sum()), "n_mine": int(inm.sum())}
RES["T1"] = beta_test(inM, inm, pB, plB_adj[:, ev_set], E); log("T1", RES["T1"]["PASS"], RES["T1"]["MAIN"]["beta"], RES["T1"]["MAIN"]["lb"])
RES["T2"] = beta_test(inM, inm, pC, plC_adj[:, ev_set], E); log("T2", RES["T2"]["PASS"])
RES["R"] = beta_test(inM, inm, pR, plB_adj[:, ev_set], E); log("R", RES["R"]["PASS"])


def ctrl_test(pred, plac, Sset, edge_ref):
    ok_ = np.isfinite(pred); res = {}
    mon_ = Sset.d.str[:7].to_numpy()
    def top_mask(p):
        r_ = pd.Series(p).groupby(mon_).rank(pct=True).to_numpy(); return r_ > 0.9
    top = top_mask(pred) & ok_
    y = Sset.adj.to_numpy(); d_ = Sset.d.to_numpy(); yr = Sset.d.str[:4].to_numpy(); t_ = Sset.ticker.to_numpy()
    mM = top & (d_ >= MAIN[0]) & (d_ <= MAIN[1]); mm = top & (d_ >= MINE[0]) & (d_ <= MINE[1])
    ud, ix = np.unique(d_[mM], return_inverse=True); s = np.bincount(ix, y[mM]); w = np.bincount(ix)
    I = BR.integers(0, len(ud), (NBOOT, len(ud))); bb = s[I].sum(1) / w[I].sum(1)
    mean = float(y[mM].mean()); yrs = {y_: round(float(y[mM & (yr == y_)].mean()), 3) for y_ in ("2024", "2025", "2026")}
    contrib = pd.Series(y[mM]).groupby(t_[mM]).sum().sort_values(ascending=False)
    keep = ~np.isin(t_[mM], contrib.index[:10])
    pl = []
    for p_ in plac:
        tp = top_mask(np.where(ok_, p_, np.nan)) & ok_ & (d_ >= MAIN[0]) & (d_ <= MAIN[1]); pl.append(float(y[tp].mean()))
    res = dict(n_top=int(mM.sum()), mean_adj_top=round(mean, 3), lb=round(float(np.percentile(bb, ALPHA_PCT)), 3),
               ci95=np.round(np.percentile(bb, [2.5, 97.5]), 3).tolist(), all_bars_mean=round(float(y[ok_ & (d_ >= MAIN[0])].mean()), 3),
               edge_ref_mean=round(edge_ref, 3), MINE_mean=round(float(y[mm].mean()), 3), years=yrs,
               drop10_mean=round(float(y[mM][keep].mean()), 3), placebo_p99=round(float(np.percentile(pl, 99)), 3))
    res["PASS"] = bool(res["lb"] > 0 and mean >= edge_ref and res["MINE_mean"] > 0 and sum(v > 0 for v in yrs.values()) >= 2
                       and mean > res["placebo_p99"] and res["drop10_mean"] > 0)
    return res


edge_ref = float(E.adj.to_numpy()[inM].mean())
s_ok = np.isfinite(B3["adj100"]) & np.isfinite(C4["adj100"]); S2 = SD[s_ok].reset_index(drop=True)
RES["T3"] = ctrl_test(B3["adj100"][s_ok], pl3_adj[:, s_ok], S2, edge_ref); log("T3", RES["T3"]["PASS"])
RES["T4"] = ctrl_test(C4["adj100"][s_ok], pl4_adj[:, s_ok], S2, edge_ref); log("T4", RES["T4"]["PASS"])

# T5 — stop-out Brier vs setup x ATR-quintile baseline over the same admissible pool
def risk_baseline(P, Dd):
    out = np.full(len(Dd), np.nan)
    for e_ in (0, 1):
        pm = P[P.earn == e_].sort_values("di"); dm = np.flatnonzero(Dd.earn.to_numpy() == e_)
        dip = pm.di.to_numpy(); sp = pm.stop.to_numpy(); cut = Dd.di.to_numpy()[dm] - LAG
        n_all = np.searchsorted(dip, cut, "right"); cs_all = np.r_[0, np.cumsum(sp)]
        rate = np.where(n_all > 0, cs_all[n_all] / np.maximum(n_all, 1), np.nan)
        for lvl in (["setup"], ["setup", "aq"]):
            gk = pm[lvl].astype(str).agg("|".join, axis=1).to_numpy(); dkk = Dd.iloc[dm][lvl].astype(str).agg("|".join, axis=1).to_numpy()
            for key in np.unique(dkk):
                sel = gk == key; d2 = dip[sel]; c2 = np.r_[0, np.cumsum(sp[sel])]; rr = np.flatnonzero(dkk == key)
                nn = np.searchsorted(d2, cut[rr], "right"); good = nn >= 30
                rate[rr[good]] = c2[nn[good]] / nn[good]
        out[dm] = rate
    return out


base = risk_baseline(F, DEC)[ev_set]; pS = B["stop100"][ev_set]; ys = E.stop.to_numpy()
bd = (base - ys) ** 2 - (pS - ys) ** 2
def t5_stats(mask):
    d_ = E.d.to_numpy()[mask]; x = bd[mask]; ud, ix = np.unique(d_, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = BR.integers(0, len(ud), (NBOOT, len(ud))); bb = s[I].sum(1) / w[I].sum(1)
    return float(x.mean()), float(np.percentile(bb, ALPHA_PCT)), np.round(np.percentile(bb, [2.5, 97.5]), 5).tolist()
m5, lb5, ci5 = t5_stats(inM); BSb, BSk = float(((base - ys) ** 2)[inM].mean()), float(((pS - ys) ** 2)[inM].mean())
yr5 = E.d.str[:4].to_numpy(); t5y = {y_: round(float(bd[inM & (yr5 == y_)].mean()), 5) for y_ in ("2024", "2025", "2026")}
c5 = pd.Series(bd[inM]).groupby(E.ticker.to_numpy()[inM]).sum().sort_values(ascending=False)
keep5 = ~np.isin(E.ticker.to_numpy()[inM], c5.index[:10])
pl5 = [float((((base - ys) ** 2) - ((p_.astype(float) - ys) ** 2))[inM].mean()) for p_ in plB_stop[:, ev_set]]
RES["T5"] = dict(n=int(inM.sum()), stop_rate=round(float(ys[inM].mean()), 4), brier_base=round(BSb, 5), brier_knn=round(BSk, 5),
                 skill=round(1 - BSk / BSb, 4), diff=round(m5, 5), lb=round(lb5, 5), ci95=ci5, MINE_diff=round(float(bd[inm].mean()), 5),
                 years=t5y, drop10_diff=round(float(bd[inM][keep5].mean()), 5), placebo_p99=round(float(np.percentile(pl5, 99)), 5))
RES["T5"]["PASS"] = bool(lb5 > 0 and RES["T5"]["skill"] >= 0.02 and RES["T5"]["MINE_diff"] > 0 and sum(v > 0 for v in t5y.values()) >= 2
                         and m5 > RES["T5"]["placebo_p99"] and RES["T5"]["drop10_diff"] > 0)
log("T5", RES["T5"]["PASS"], RES["T5"]["skill"])

# ── 7. descriptive (not in k) ──────────────────────────────────────────────────────────────────────────────
desc = {}
def dec_table(p, y):
    q = pd.qcut(pd.Series(p).rank(method="first"), 10, labels=False)
    return pd.DataFrame({"p": p, "y": y}).groupby(q.to_numpy()).agg(pred=("p", "mean"), real=("y", "mean"), n=("y", "size")).round(3).to_dict("index")
desc["calib_B_adj_main"] = dec_table(pB[inM], E.adj.to_numpy()[inM])
desc["calib_B_stop_main"] = dec_table(pS[inM], ys[inM])
terc = pd.qcut(pd.Series(pB[inM]).rank(method="first"), 3, labels=["low", "mid", "high"]).to_numpy()
desc["mae20_by_B_tercile"] = {t_: dict(mae_med=round(float(np.nanmedian(E.mae20.to_numpy()[inM][terc == t_])), 2),
                                       adj=round(float(E.adj.to_numpy()[inM][terc == t_].mean()), 3)) for t_ in ("low", "mid", "high")}
desc["bands_T1_beta"] = {}
for b_, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")):
    mb = inM & (E.band.to_numpy() == b_)
    if mb.sum() > 500:
        desc["bands_T1_beta"][lab] = beta_stats(E.adj.to_numpy()[mb], pB[mb], cells_of(E)[mb],
                                                E.d.to_numpy()[mb], E.ticker.to_numpy()[mb], E.d.str[:4].to_numpy()[mb])["beta"]
desc["K_sensitivity_T1_beta"] = {}
for k in (50, 200):
    pk_ = B[f"adj{k}"][ev_set]; mk = inM & np.isfinite(pk_)
    desc["K_sensitivity_T1_beta"][k] = beta_stats(E.adj.to_numpy()[mk], pk_[mk], cells_of(E)[mk],
                                                  E.d.to_numpy()[mk], E.ticker.to_numpy()[mk], E.d.str[:4].to_numpy()[mk])["beta"]
# one fire per ticker per 10 bars
keep1 = np.zeros(len(E), bool); last = {}
for j, (t_, i_) in enumerate(zip(E.ticker.to_numpy(), E.i.to_numpy())):
    if t_ not in last or i_ - last[t_] >= 10: keep1[j] = True; last[t_] = i_
m1 = inM & keep1
desc["T1_one_per_10bars_beta"] = beta_stats(E.adj.to_numpy()[m1], pB[m1], cells_of(E)[m1],
                                            E.d.to_numpy()[m1], E.ticker.to_numpy()[m1], E.d.str[:4].to_numpy()[m1])
cov = DEC.assign(pred=np.isfinite(B["adj100"]), yr=DEC.d.str[:4])
desc["coverage_B_by_year_regime"] = {f"{a_}|{'ABOVE' if b_ else 'BELOW'}": round(float(v_), 3) for (a_, b_), v_ in cov.groupby(["yr", "reg"]).pred.mean().items()}
desc["coverage"] = dict(B=round(float(np.isfinite(B["adj100"]).mean()), 3), C=round(float(np.isfinite(C["adj100"]).mean()), 3),
                        ridge=round(float(np.isfinite(ridge).mean()), 3), intersection=round(float(ev_set.mean()), 3))
desc["corr_kNN_ridge_main"] = round(float(pd.Series(pB[inM]).corr(pd.Series(pR[inM]), method="spearman")), 3)
RES["descriptive"] = desc

# ── 8. verdict (spec rules) ────────────────────────────────────────────────────────────────────────────────
t = {k: RES[k]["PASS"] for k in ("T1", "T2", "T3", "T4", "T5", "R")}
v = []
if t["T1"] or t["T2"]: v.append("PROMISING")
if t["T5"]: v.append("RISK_PROMISING")
if t["R"] and not t["T1"]: v.append("FEATURES_NOT_KNN")
if not v and (t["T3"] or t["T4"]): v.append("INCONCLUSIVE")
if not v:
    near = any(RES[k]["MAIN"]["econ_pp"] >= 1.0 and RES[k]["MAIN"]["lb"] <= 0 for k in ("T1", "T2", "R"))
    v.append("INCONCLUSIVE" if near else "REJECTED")
RES["passes"] = t; RES["verdict"] = v
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)

# ── 9. frozen model for the forward log ────────────────────────────────────────────────────────────────────
pool = F[["ticker", "d", "di", "setup", "earn", "reg", "aq", "adj", "stop"]].copy()
for j, f in enumerate(F8): pool[f"p_{f}"] = FX[:, j]
pool.to_parquet(f"{H}/pool_frozen.parquet", index=False)
ridge_models = {}
for e_ in (0, 1):
    tr = F.earn.to_numpy() == e_; m_ = Ridge(alpha=1.0).fit(FX[tr], F.adj.to_numpy()[tr])
    ridge_models[str(e_)] = dict(coef=m_.coef_.round(6).tolist(), intercept=round(float(m_.intercept_), 6))
man = {"seal": SEAL, "pool_rows": len(pool), "pool_last_date": str(pool.d.max()), "sessions_last": str(sessions[-1]),
       "pool_sha256_16": hashlib.sha256(open(f"{H}/pool_frozen.parquet", "rb").read()).hexdigest()[:16], "ridge": ridge_models,
       "features": F8, "K": K, "lag": LAG}
json.dump(man, open(f"{H}/FORWARD_MANIFEST.json", "w"), indent=1)
print(json.dumps({k: RES[k] for k in ("verdict", "passes", "n_evaluated", "n_main")}, indent=1))
for k in ("T1", "T2", "R"): print(k, json.dumps(RES[k]["MAIN"], default=str))
for k in ("T3", "T4", "T5"): print(k, json.dumps(RES[k], default=str))
