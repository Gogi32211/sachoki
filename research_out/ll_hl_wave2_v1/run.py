"""LL_HL_WAVE2_V1 — early wave-2 entry after a confirmed LL and a confirmed wave-1 top, stop under the LL, same-stop matched control,
Protocol v2 (spec.json). usage: backend/.venv/bin/python research_out/ll_hl_wave2_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd, duckdb
from numba import njit
from book2 import Book2, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; FZ = json.load(open(f"{RO}/protocol_v2/LEDGER_FREEZE.json")); assert FZ["sha256_16"] == "12b5bc255df0632a"
K = 5; AF, AC = 0.05 / K, 0.05 / (FZ["CONFIRMATORY_LEDGER_K"] + K); NB, MB = 5000, 20
CODES = ["T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1", "Z1G", "Z2", "Z2G", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]; NC = len(CODES)

# ── codes, pivots, atlas scores (20-year DB) ──
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
  SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, high h, low l, close cl, avg_vol_20d av,
         coalesce(swing_type_3,'') sw, coalesce(is_pivot_high_3,0) ph
  FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
n = len(X); tk = X.ticker.to_numpy(); D = X.d.to_numpy(); xh, xl, xc, xav = (X[k].to_numpy(float) for k in ("h", "l", "cl", "av"))
code = X.code.map({c: i for i, c in enumerate(CODES)}).fillna(-1).astype(np.int64).to_numpy(); sw = X.sw.to_numpy(); ph = X.ph.to_numpy().astype(bool)
same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
ok4 = code >= 0; k4 = np.zeros(n, np.int64)
for k in (3, 2, 1, 0):
    s_ = code.copy() if k == 0 else np.r_[np.full(k, -1), code[:-k]]
    if k: s_[~same(k)] = -1
    ok4 &= s_ >= 0; k4 = k4 * NC + np.maximum(s_, 0)
k4[~ok4] = -1; liqX = (xc >= 8) & (xc * xav >= 3e6)
fit = ok4 & liqX & (D <= W["MINE"][1])
G = pd.DataFrame({"k": k4[fit], "HL": sw[fit] == "HL", "LL": sw[fit] == "LL", "TOP": ph[fit]}).groupby("k").agg(n=("HL", "size"), HL=("HL", "mean"), LL=("LL", "mean"), TOP=("TOP", "mean"))
G = G[G.n >= 200]; kser = pd.Series(k4)
pHL, pLL, pTop = (kser.map(G[c]).to_numpy(float) for c in ("HL", "LL", "TOP"))
log(f"bars {n:,} · atlas keys fitted on MINE {len(G):,}")

# ── setups and causal candidate bars ──
isPL = (sw == "LL") | (sw == "HL"); tid = pd.factorize(tk)[0].astype(np.int64)


@njit(cache=False)
def scan(tid, h, l, isLL, isPL, ph, isHH, isLH, liq):
    n = len(tid); out = []
    nxt_ph = np.full(n + 1, -1); nxt_pl = np.full(n + 1, -1)              # next pivot high / low at or after i, same ticker
    for i in range(n - 1, -1, -1):
        same_next = i + 1 < n and tid[i + 1] == tid[i]
        nxt_ph[i] = i if ph[i] else (nxt_ph[i + 1] if same_next else -1)
        nxt_pl[i] = i if isPL[i] else (nxt_pl[i + 1] if same_next else -1)
    for a in range(n):
        if not isLL[a] or a + 1 >= n or tid[a + 1] != tid[a]: continue
        hh = nxt_ph[a + 1]
        if hh < 0 or not (isHH[hh] or isLH[hh]): continue
        b = nxt_pl[hh + 1] if hh + 1 < n and tid[hh + 1] == tid[a] else -1
        run_min = 1e18; mx = -1.0; first = True; p = hh + 1
        while p < n and tid[p] == tid[a]:
            if b >= 0 and p >= b + 3: break                                 # the next pivot low is confirmed → wave 2 is over
            mx = max(mx, h[p])
            if mx >= h[hh]: break                                            # above the wave-1 top before a pullback low
            if p >= hh + 3 and l[p] <= run_min and l[p] > l[a] and liq[p]:
                out.append((a, hh, p, b, 1 if first else 0)); first = False
            run_min = min(run_min, l[p]); p += 1
    return out


C = np.array(scan(tid, xh, xl, sw == "LL", isPL, ph, sw == "HH", sw == "LH", liqX), dtype=np.int64)
CA = pd.DataFrame(C, columns=["a", "hh", "p", "b", "first"]); CA["d"] = D[CA.p]; CA["tk"] = tk[CA.p]
CA["pHL"] = pHL[CA.p]; CA["pLL"] = pLL[CA.a]; CA["pTop"] = pTop[CA.hh]; CA["H1"] = sw[CA.hh]; CA["setup"] = CA.a
log(f"candidates {len(CA):,} · setups {CA.setup.nunique():,}")

# ── Book2 frame: prices, eligibility, cells ──
Bk = Book2(seed=20261207, first="2004-01-02", last="2020-12-31")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
look = lambda ix: pos.reindex(pd.MultiIndex.from_arrays([tk[ix], D[ix]])).to_numpy()
CA["ii"] = look(CA.p.to_numpy()); CA["ia"] = look(CA.a.to_numpy()); CA["ih"] = look(CA.hh.to_numpy())
CA = CA[CA[["ii", "ia", "ih"]].notna().all(1)].copy(); CA[["ii", "ia", "ih"]] = CA[["ii", "ia", "ih"]].astype(np.int64)
agree = np.isclose(Bk.l[CA.ia.to_numpy()], xl[CA.a.to_numpy()], rtol=1e-6).mean(); log(f"price agreement Book vs DB at the LL bar {agree*100:.3f} %")
CA = CA[Bk.ok[CA.ii.to_numpy()]].copy(); ii = CA.ii.to_numpy()
ent = Bk.o[ii + 1] * (1 + S_); LLlow = Bk.l[CA.ia.to_numpy()]
CA["risk"] = np.minimum(1 - LLlow / ent, 0.15); CA = CA[Bk.o[CA.ii.to_numpy() + 1] > Bk.l[CA.ia.to_numpy()]].copy(); ii = CA.ii.to_numpy()
CA["win"] = np.where(Bk.in_window(ii, *W["MINE"]), "M", np.where(Bk.in_window(ii, *W["VERIFY"]), "V", ""))
CA = CA[CA.win != ""].reset_index(drop=True); ii = CA.ii.to_numpy(); CA["y"] = CA.d.str[:4]
log("eligible candidates", CA.win.value_counts().to_dict(), "first candidates", CA[CA["first"] == 1].win.value_counts().to_dict())


@njit(cache=False)
def sim_one(o, h, l, c, atrp, b, jend, risk, S):
    e = o[b + 1] * (1 + S)
    st = e * (1 - risk); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] < st: return o[q] / e - 1 - S, 1
        if l[q] < st: return st / e - 1 - S, 1
        ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S, 0
        if l[q] <= ts: return ts / e - 1 - S, 0
        pk = max(pk, h[q])
    return c[end - 1] / e - 1 - S, 0


@njit(cache=False)
def sim_events(o, h, l, c, atrp, idx, ends_of, risk, S):
    r = np.empty(len(idx)); s = np.empty(len(idx), np.int64)
    for k in range(len(idx)):
        r[k], s[k] = sim_one(o, h, l, c, atrp, idx[k], ends_of[idx[k]], risk[k], S)
    return r, s


@njit(cache=False)
def ctrl_mean(o, h, l, c, atrp, ends_of, members, offs, ev_cell, risk, S):
    out = np.full(len(ev_cell), np.nan)
    for k in range(len(ev_cell)):
        lo, hi = offs[ev_cell[k]], offs[ev_cell[k] + 1]; t = 0.0
        for m in range(lo, hi):
            b = members[m]; r, _ = sim_one(o, h, l, c, atrp, b, ends_of[b], risk[k], S); t += r
        out[k] = t / (hi - lo)
    return out


el = np.flatnonzero(Bk.ok); cell = pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)])
cid, _ = pd.factorize(cell); order = np.argsort(cid, kind="stable"); members = el[order].astype(np.int64)
offs = np.r_[0, np.cumsum(np.bincount(cid))].astype(np.int64); cell_of = np.full(Bk.n, -1, np.int64); cell_of[el] = cid
risk = CA.risk.to_numpy(float); R_ev, stopped = sim_events(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, ii.astype(np.int64), Bk.ends_of, risk, S_)
log("events simulated"); R_ct = ctrl_mean(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, members, offs, cell_of[ii], risk, S_); log("same-stop controls done")
CA["ret"] = R_ev * 100; CA["ctrl"] = R_ct * 100; CA["A"] = CA.ret - CA.ctrl; CA["stopped"] = stopped.astype(bool); CA["R_mult"] = R_ev / risk
H1hi = Bk.h[CA.ih.to_numpy()]; jend = Bk.ends_of[ii]
CA["broke_w1_top"] = [bool((Bk.h[b + 1:min(b + 61, je)] > hv).any()) for b, je, hv in zip(ii, jend, H1hi)]


def block_W(nd, seed):
    rng = np.random.default_rng(seed); out = np.zeros((NB, nd))
    for b in range(NB):
        i = 0
        while i < nd:
            s0 = rng.integers(nd); Lb = rng.geometric(1 / MB); kk = min(Lb, nd - i); np.add.at(out[b], (s0 + np.arange(kk)) % nd, 1.0); i += kk
    return out


def evaluate(name, hi_df, lo_df, seed):
    hv = hi_df[hi_df.win == "V"]; lv = lo_df[lo_df.win == "V"] if lo_df is not None else None
    days = np.unique(np.r_[hv.d.to_numpy(), lv.d.to_numpy() if lv is not None else np.array([], dtype=object)]); BW = block_W(len(days), seed)
    dh = np.searchsorted(days, hv.d.to_numpy()); S1 = np.bincount(dh, hv.A.to_numpy(), len(days)); N1 = np.bincount(dh, None, len(days)).astype(float)
    yy_h = hi_df.groupby("y").A.mean()
    if lv is None:
        est = S1.sum() / N1.sum(); bb = (BW @ S1) / (BW @ N1); mine = float(hi_df[hi_df.win == "M"].A.mean()); yy = yy_h
    else:
        dl = np.searchsorted(days, lv.d.to_numpy()); S0 = np.bincount(dl, lv.A.to_numpy(), len(days)); N0 = np.bincount(dl, None, len(days)).astype(float)
        est = S1.sum() / N1.sum() - S0.sum() / N0.sum()
        with np.errstate(invalid="ignore", divide="ignore"):
            bb = (BW @ S1) / (BW @ N1) - (BW @ S0) / (BW @ N0)
        mine = float(hi_df[hi_df.win == "M"].A.mean() - lo_df[lo_df.win == "M"].A.mean()); yy = (yy_h - lo_df.groupby("y").A.mean()).dropna()
    yy = yy[(yy.index >= "2004") & (yy.index <= "2020")]; vy = yy[yy.index >= "2013"]; pp = vy.clip(lower=0); share = float(pp.max() / pp.sum()) if pp.sum() > 0 else 1.0
    rec = {"n_verify": int(len(hv)), "n_verify_lo": int(len(lv)) if lv is not None else None, "verify": round(float(est), 3), "mine": round(mine, 3),
           "block_bound_family": round(float(np.nanpercentile(bb, 100 * AF)), 3), "block_bound_95": round(float(np.nanpercentile(bb, 5)), 3),
           "clears_confirmatory": bool(np.nanpercentile(bb, 100 * AC) > 0), "years_pos_2004_2020": f"{int((yy > 0).sum())}/{len(yy)}",
           "worst_year": round(float(yy.min()), 3), "max_verify_year_share": round(share, 3), "verify_days": int(hv.d.nunique()), "verify_tickers": int(hv.tk.nunique()),
           "years": yy.round(2).to_dict()}
    ok = (est >= 0.5 and rec["block_bound_family"] > 0 and mine > 0 and int((yy > 0).sum()) >= 12 and rec["verify_days"] >= 200 and rec["verify_tickers"] >= 100 and share <= 0.25)
    rec["verdict"] = "PASS" if ok else ("WEAK" if (est >= 0.25 and rec["block_bound_95"] > 0) else "FAIL")
    log(name, {k: v for k, v in rec.items() if k != "years"}); return rec


F = CA[CA["first"] == 1].copy()
cHL = CA.loc[CA.d <= W["MINE"][1], "pHL"].dropna().quantile([1/3, 2/3]).to_numpy()
cLL = F.loc[F.win == "M", "pLL"].dropna().quantile([1/3, 2/3]).to_numpy(); cTop = F.loc[F.win == "M", "pTop"].dropna().quantile([1/3, 2/3]).to_numpy()
top2 = CA[CA.pHL >= cHL[1]].groupby("setup").head(1); bot2 = CA[CA.pHL <= cHL[0]].groupby("setup").head(1)
R = {"seal": SEAL, "cuts": {"pHL": cHL.round(4).tolist(), "pLL": cLL.round(4).tolist(), "pTop": cTop.round(4).tolist()}, "tests": {}}
R["tests"]["H1"] = evaluate("H1 first candidate", F, None, 20261207)
R["tests"]["H2"] = evaluate("H2 HL quality top-bottom", top2, bot2, 20261217)
R["tests"]["H3"] = evaluate("H3 LL quality top-bottom", F[F.pLL >= cLL[1]], F[F.pLL <= cLL[0]], 20261227)
R["tests"]["H4"] = evaluate("H4 HH - LH", F[F.H1 == "HH"], F[F.H1 == "LH"], 20261237)
R["tests"]["H5"] = evaluate("H5 top quality strong-weak", F[F.pTop >= cTop[1]], F[F.pTop <= cTop[0]], 20261247)


def desc(df):
    return {"n": int(len(df)), "A_s": round(float(df.A.mean()), 3), "ret_mean": round(float(df.ret.mean()), 3), "ret_median": round(float(df.ret.median()), 3),
            "ctrl_mean": round(float(df.ctrl.mean()), 3), "stop_hit_%": round(float(df.stopped.mean() * 100), 1), "broke_w1_top_60b_%": round(float(df.broke_w1_top.mean() * 100), 1),
            "R_mean": round(float(df.R_mult.mean()), 3), "risk_median_%": round(float(df.risk.median() * 100), 2), "win_%": round(float((df.ret > 0).mean() * 100), 1)}


band = np.array(["$8-21", "$21-89", "$89+"]); F["band"] = band[Bk.band[F.ii.to_numpy()]]
F["rb"] = pd.cut(F.risk, [0, 0.03, 0.05, 0.08, 0.1501], labels=["<3%", "3-5%", "5-8%", "8-15%"])
R["descriptive"] = {w: {"first_candidate": desc(F[F.win == w]), "HL_top": desc(top2[top2.win == w]), "HL_bottom": desc(bot2[bot2.win == w]),
                        **{f"H1_{t}": desc(F[(F.win == w) & (F.H1 == t)]) for t in ("HH", "LH")},
                        **{f"{t}_{b}": desc(F[(F.win == w) & (F.H1 == t) & (F.band == b)]) for t in ("HH", "LH") for b in band},
                        **{f"risk_{r}": desc(F[(F.win == w) & (F.rb == r)]) for r in ("<3%", "3-5%", "5-8%", "8-15%")}} for w in ("M", "V")}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
CA.to_parquet(f"{H}/events.parquet", index=False)
for w in ("M", "V"):
    print(f"\n── descriptive {'MINE' if w == 'M' else 'VERIFY'}"); print(pd.DataFrame(R["descriptive"][w]).T.to_string())
log("done", {k: v["verdict"] for k, v in R["tests"].items()})
