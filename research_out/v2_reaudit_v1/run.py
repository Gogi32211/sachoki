"""V2_REAUDIT_V1 — Protocol v2 robustness re-audit of 6 legacy survivors (spec.json).
usage: backend/.venv/bin/python research_out/v2_reaudit_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book2, trail_v2, S_
from common import Book
from studio.db import UNIVERSE_PRIORITY_SQL as U

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json"))
assert FZ["sha256_16"] == "12b5bc255df0632a"
AF, AC, AG = 0.05 / 6, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + 6), 0.05 / (FZ["GLOBAL_LEDGER_K"] + 6)
NB, MB = 5000, 20


@njit(cache=False)
def pullback_v2(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]; q0 = -1
        for q in range(b + 1, min(b + 6, jend)):
            if l[q] <= l[b] and c[q] > o[q]: q0 = q; break
        if q0 < 0: continue
        e = c[q0] * (1 + S); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, jend); r = np.nan
        for q in range(q0 + 1, end):
            if o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            ts = pk * (1 - tr)
            if o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r
    return out


def block_weights(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / MB); k = min(L, nd - i); np.add.at(out[b], (st + np.arange(k)) % nd, 1.0); i += k
    return out


# ── generic statistics on (cell-id, day) sums so every item uses the same block resampler ──
def mean_stat(x, d):
    days, di = np.unique(d, return_inverse=True); s = np.bincount(di, x); n = np.bincount(di).astype(float)
    return days, (lambda w: (w * s).sum() / (w * n).sum()), (lambda w: (w[:, None] * 0 + 0))


def within_stat(x, d, setup, on):
    cnt = pd.DataFrame({"s": setup, "on": on}).groupby(["s", "on"]).size().unstack(fill_value=0)
    keep = set(cnt.index[(cnt.get(True, 0) >= 20) & (cnt.get(False, 0) >= 20)]); m = np.isin(setup, list(keep))
    sc, si = np.unique(setup[m], return_inverse=True); cid = si * 2 + on[m].astype(int); days, di = np.unique(d[m], return_inverse=True)
    nc = 2 * len(sc); S = np.zeros((len(days), nc)); N = np.zeros((len(days), nc)); np.add.at(S, (di, cid), x[m]); np.add.at(N, (di, cid), 1.0)

    def f(w):
        s_ = w @ S; n_ = w @ N
        with np.errstate(invalid="ignore", divide="ignore"):
            mm = (s_ / n_).reshape(-1, 2); non = n_.reshape(-1, 2)[:, 1]
        ok = np.isfinite(mm).all(1) & (non > 0)
        return float((non[ok] * (mm[ok, 1] - mm[ok, 0])).sum() / non[ok].sum()) if ok.any() else np.nan
    return days, f, len(sc)


def evaluate(name, claim, days, f, d_all, tk_all, mine_val, yearly_fn, seed):
    sg = int(claim); W1 = np.ones(len(days)); est = f(W1)
    BW = block_weights(len(days), seed); bb = np.array([f(w) for w in BW])
    rng = np.random.default_rng(seed + 1); DW = np.array([np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)) for _ in range(NB)], float)
    db = np.array([f(w) for w in DW])
    q = lambda arr, a: float(np.nanpercentile(arr, 100 * a if sg > 0 else 100 * (1 - a)))
    yrs = yearly_fn(); ys = {y: v for y, v in yrs.items() if v == v}
    vy = {y: v for y, v in ys.items() if "2013" <= y <= "2020"}; pos = {y: max(sg * v, 0) for y, v in vy.items()}
    share = max(pos.values()) / sum(pos.values()) if sum(pos.values()) > 0 else 1.0
    blk = pd.Series([ys[y] for y in sorted(ys)]).rolling(3).mean()
    rec = {"verify_mean": round(est, 3), "mine_mean": round(mine_val, 3), "block_bound_family": round(q(bb, AF), 3), "block_bound_95": round(q(bb, 0.05), 3),
           "day_bound_family": round(q(db, AF), 3), "clears_confirmatory_ledger": bool(sg * q(bb, AC) > 0), "clears_global_ledger": bool(sg * q(bb, AG) > 0),
           "years": {y: round(v, 2) for y, v in sorted(ys.items())}, "years_claimed_2004_2020": f"{sum(sg * v > 0 for v in ys.values())}/{len(ys)}",
           "median_year": round(float(np.median(list(ys.values()))), 3), "worst_year": round(float(min(sg * v for v in ys.values()) * sg), 3),
           "worst_3yr_block": round(float((sg * blk).min() * sg), 3), "max_verify_year_share": round(share, 3),
           "verify_days": int(len(days)), "verify_tickers": int(len(np.unique(tk_all)))}
    ok = (sg * est >= 0.5 and sg * rec["block_bound_family"] > 0 and sg * mine_val > 0 and sum(sg * v > 0 for v in ys.values()) >= 12
          and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
    rec["verdict"] = "V2-SURVIVES" if ok else ("V2-WEAK" if (sg * est >= 0.3 and sg * rec["block_bound_95"] > 0) else "V2-FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


# ═════ hist ═════
Bk = Book2(seed=20261125, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d", "G4_hurst_smooth", "G7_lead_in_lag"])
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
GF = GF[Bk.ok[GF.i.to_numpy()]]; GF["x"] = Bk.A2[GF.i.to_numpy()]; GF = GF[np.isfinite(GF.x)].reset_index(drop=True)
iM = Bk.in_window(GF.i.to_numpy(), *W["MINE"]); iV = Bk.in_window(GF.i.to_numpy(), *W["VERIFY"]); GF["win"] = np.where(iM, "M", np.where(iV, "V", ""))
GF = GF[GF.win != ""].reset_index(drop=True); GF["y"] = GF.d.str[:4]; log("fires in purged windows", GF.win.value_counts().to_dict())
R = {"seal": SEAL, "ledger_freeze": FZ["sha256_16"], "alphas": {"family": AF, "confirmatory_ledger": AC, "global_ledger": AG}, "items": {}}
FAMS = {"H1_coil_floor": GF.setup == "🧊Coil-Floor", "H2_rs_family": GF.setup.str.contains("🏆RS", regex=False), "H3_dr_family": GF.setup.str.contains("🕐DR", regex=False)}
for j, (nm, m) in enumerate(FAMS.items()):
    E = GF[m].drop_duplicates(["ticker", "d"]); V = E[E.win == "V"]; M = E[E.win == "M"]
    days, f, _ = mean_stat(V.x.to_numpy(), V.d.to_numpy())
    R["items"][nm] = evaluate(nm, +1, days, f, V.d.to_numpy(), V.ticker.to_numpy(), float(M.x.mean()),
                              lambda E=E: E.groupby("y").x.mean().to_dict(), 20261125 + j)
for j, (nm, col, sg) in enumerate((("H4_hurst_veto", "G4_hurst_smooth", -1), ("H5_lead_in_lag", "G7_lead_in_lag", +1))):
    on = GF[col].astype(bool).to_numpy(); V = (GF.win == "V").to_numpy(); M = (GF.win == "M").to_numpy()
    days, f, ns = within_stat(GF.x.to_numpy()[V], GF.d.to_numpy()[V], GF.setup.to_numpy()[V], on[V])
    _, fM, _ = within_stat(GF.x.to_numpy()[M], GF.d.to_numpy()[M], GF.setup.to_numpy()[M], on[M])
    dM = np.unique(GF.d.to_numpy()[M]); mine = fM(np.ones(len(dM)))

    def yearly(on=on):
        out = {}
        for yy in sorted(GF.y.unique()):
            mm = (GF.y == yy).to_numpy()
            dd, fy, _ = within_stat(GF.x.to_numpy()[mm], GF.d.to_numpy()[mm], GF.setup.to_numpy()[mm], on[mm]); out[yy] = fy(np.ones(len(dd)))
        return out
    R["items"][nm] = evaluate(nm, sg, days, f, GF.d.to_numpy()[V], GF.ticker.to_numpy()[V], mine, yearly, 20261135 + j)
E = GF.drop_duplicates(["ticker", "d"]).copy(); ix = E.i.to_numpy().astype(np.int64)
E["pb"] = pullback_v2(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, ix, Bk.ends_of, S_) * 100; E["no"] = Bk.R2[ix]; E["dl"] = E.pb - E.no
E = E[np.isfinite(E.dl)]; V = E[E.win == "V"]; M = E[E.win == "M"]; days, f, _ = mean_stat(V.dl.to_numpy(), V.d.to_numpy())
R["items"]["H6_pullback_price"] = evaluate("H6_pullback_price", +1, days, f, V.d.to_numpy(), V.ticker.to_numpy(), float(M.dl.mean()),
                                           lambda: E.groupby("y").dl.mean().to_dict(), 20261145)
R["items"]["H6_pullback_price"]["fill_rate_verify"] = round(float(len(V) / max((GF[GF.win == "V"].drop_duplicates(["ticker", "d"])).shape[0], 1)), 3)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); del Bk, GF, E

# ═════ holdout (production; survivorship-biased; descriptive) ═════
BP = Book(seed=20261125); el = np.flatnonzero(BP.ok)
r2, _ = trail_v2(BP.o, BP.h, BP.l, BP.c, BP.atrp, el.astype(np.int64), BP.ends_of, S_); R2p = np.full(BP.n, np.nan); R2p[el] = r2 * 100
C = pd.DataFrame({"d": BP.D[el], "b": BP.band[el], "q": BP.aq(el), "r": R2p[el]}); cm = C.groupby(["d", "b", "q"]).r.mean()
A2p = np.full(BP.n, np.nan); A2p[el] = R2p[el] - cm.reindex(pd.MultiIndex.from_arrays([BP.D[el], BP.band[el], BP.aq(el)])).to_numpy()
inH = (BP.D >= W["HOLDOUT"][0]) & (BP.D <= W["HOLDOUT"][1]); A2p[~inH] = np.nan
PF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_prod.parquet", columns=["setup", "ticker", "d", "G4_hurst_smooth", "G7_lead_in_lag"])
ip = BP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64); PF["x"] = A2p[PF.i.to_numpy()]; PF = PF[np.isfinite(PF.x)]
HO = {}
for nm, m in {"H1_coil_floor": PF.setup == "🧊Coil-Floor", "H2_rs_family": PF.setup.str.contains("🏆RS", regex=False), "H3_dr_family": PF.setup.str.contains("🕐DR", regex=False)}.items():
    E = PF[m].drop_duplicates(["ticker", "d"]); HO[nm] = {"n": len(E), "mean": round(float(E.x.mean()), 3)}
for nm, col in (("H4_hurst_veto", "G4_hurst_smooth"), ("H5_lead_in_lag", "G7_lead_in_lag")):
    dd, f, _ = within_stat(PF.x.to_numpy(), PF.d.to_numpy(), PF.setup.to_numpy(), PF[col].astype(bool).to_numpy()); HO[nm] = {"diff": round(f(np.ones(len(dd))), 3)}
E = PF.drop_duplicates(["ticker", "d"]); ix = E.i.to_numpy().astype(np.int64); pb = pullback_v2(BP.o, BP.h, BP.l, BP.c, BP.atrp, ix, BP.ends_of, S_) * 100
dl = pb - R2p[ix]; HO["H6_pullback_price"] = {"n_filled": int(np.isfinite(dl).sum()), "delta": round(float(np.nanmean(dl)), 3)}
# H_EQ descriptive on the holdout
P = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d,
    open o, close c, coalesce(t_sig,'') t, coalesce(z_sig,'') z FROM bars WHERE universe <> 'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
assert len(P) == BP.n
tk = P.ticker.to_numpy(); o = P.o.to_numpy(float); c = P.c.to_numpy(float); same = np.r_[False, tk[1:] == tk[:-1]]
top = np.r_[np.nan, np.fmax(o, c)[:-1]]; bot = np.r_[np.nan, np.fmin(o, c)[:-1]]; zf = lambda p: np.where(p > top, "A", np.where(p < bot, "B", "I"))
st = np.where(same, np.char.add(zf(o).astype("U1"), zf(c).astype("U1")), ""); tz = np.where(P.t.to_numpy() != "", P.t.to_numpy(), P.z.to_numpy())
cell = np.char.add(np.char.add(tz.astype(str), "×"), st.astype(str)); cells = SP["H_EQ"]["cells"]; buy, avoid = set(cells[:7]), set(cells[7:])
mb = np.isin(cell, list(buy)) & np.isfinite(A2p); ma = np.isin(cell, list(avoid)) & np.isfinite(A2p)
HO["H_EQ_descriptive"] = {"buy_n": int(mb.sum()), "buy_mean": round(float(A2p[mb].mean()), 3), "avoid_n": int(ma.sum()), "avoid_mean": round(float(A2p[ma].mean()), 3),
                          "label": SP["H_EQ"]["label"]}
R["holdout_descriptive"] = HO; log("HOLDOUT", HO)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done", {k: v["verdict"] for k, v in R["items"].items()})
