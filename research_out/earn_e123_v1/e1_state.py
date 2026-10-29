"""EARN_E1_STATE_V1 — the sealed interaction run (SPEC_INTERACTION.md, b3abbf8). One run; HOLDOUT descriptive.
Re-executes e123.py's frame/event code (no RESULT rewrite) for the E1 event set and its A2, scores STATE_ENGINE_V1 (frozen, sha
checked) at PRE = R−1 and REACTION = R on each event's own DB bars, then the 16 contrasts."""
import os, sys, json, hashlib
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); SE = f"{RO}/state_engine_v1"
FZ = json.load(open(f"{SE}/FREEZE.json"))
for f, s in FZ["files_sha256_16"].items():
    if hashlib.sha256(open(f"{SE}/{f}", "rb").read()).hexdigest()[:16] != s: raise SystemExit(f"STOP: {f} differs from FREEZE")
sys.path.insert(0, SE)
from engine import score_frame                                                  # noqa: E402

src = open(f"{H}/e123.py").read(); src = src[:src.index("HH = hyp(EH); HM = hyp(EM)")]
exec(compile(src, "e123.py", "exec"))
ALPHA2 = 0.05 / 32
e1 = EH[EH.ar >= AR_CUT].copy()
e1["win"] = np.where(win(e1.r.to_numpy(), MINE), "MINE", np.where(win(e1.r.to_numpy(), VER), "VERIFY", np.where(win(e1.r.to_numpy(), HOLD), "HOLDOUT", "")))
e1 = e1[e1.win != ""].reset_index(drop=True); e1["A2"] = A2[e1.r]; e1["d"] = D[e1.r]; e1["tk"] = tk[e1.r]
log("E1 events", e1.win.value_counts().to_dict())

# ---- state on the event's own DB bars
DBP = {"hist": "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", "prod": f"{os.path.dirname(RO)}/data/studio_analytics.duckdb"}
COLS = "t_sig, z_sig, full_suffix, bar_body_wick, bar_gap_range, bar_line5, vol_bucket, rsi_14, l_sig"
blocks = []
for db, g in e1.groupby("db"):
    c = duckdb.connect(DBP[db], read_only=True)
    c.register("ev", pd.DataFrame({"eid": g.index.to_numpy(), "series": g.series.to_numpy(), "R": pd.to_datetime(g.R).to_numpy()}))
    b = c.execute(f"""SELECT ev.eid, CAST(b.date AS VARCHAR)[:10] d, {COLS} FROM ev JOIN bars b ON b.ticker = ev.series
                      AND CAST(b.date AS DATE) BETWEEN CAST(ev.R AS DATE) - INTERVAL 30 DAY AND CAST(ev.R AS DATE)
                      QUALIFY row_number() OVER (PARTITION BY ev.eid, b.date ORDER BY b.universe) = 1""").fetchdf()
    blocks.append(b); log("bars", db, len(b))
B = pd.concat(blocks).sort_values(["eid", "d"]).groupby("eid").tail(5)
cnt = B.groupby("eid").size(); lastd = B.groupby("eid").d.last()
good = cnt.index[(cnt == 5) & (lastd.reindex(cnt.index).to_numpy() == e1.R.reindex(cnt.index).to_numpy())]
B = B[B.eid.isin(good)].reset_index(drop=True)
S = score_frame(B.drop(columns=["eid", "d"]))
S["eid"] = B.eid.to_numpy(); S["pos"] = B.groupby("eid").cumcount().to_numpy()      # 0..4 → pos 3 = R−1 (PRE), 4 = R (REACTION)
st = {}
for nm, p in (("PRE", 3), ("REACTION", 4)):
    x = S[S.pos == p].set_index("eid"); st[nm] = x.reindex(e1.index)
log("events with state", len(good), "of", len(e1))

# ---- contrasts (cuts frozen on MINE events before outcomes)
mine = (e1.win == "MINE").to_numpy()
def dims(s):
    q = np.nanquantile(s.LL_given_low.to_numpy()[mine], [1 / 3, 2 / 3]); ll = s.LL_given_low.to_numpy()
    reg = s.regime.to_numpy(); par = s.participation.to_numpy()
    on_off = {"D1_LL_likeness": (ll >= q[1], ll <= q[0]), "D2_stress": (s.stress.to_numpy() == "HIGH", np.isin(s.stress.to_numpy(), ["ELEVATED", "LOW"])),
              "D3a_oversold": (reg == "OVERSOLD", reg == "NEUTRAL"), "D3b_strong": (np.isin(reg, ["STRONG", "OVERBOUGHT"]), reg == "NEUTRAL"),
              "D4_participation": (np.isin(par, ["VERY HIGH", "HIGH"]), np.isin(par, ["NORMAL", "LOW"])),
              "D5_volatility": (s.volatility.to_numpy() == "EXPANDED", np.isin(s.volatility.to_numpy(), ["NORMAL", "CONTRACTED"])),
              "D6_reclaim": (s.reclaim.to_numpy() == "ACTIVE", s.reclaim.to_numpy() == "NONE"),
              "D7_trend_damage": (s.trend_damage.to_numpy() == "HIGH", s.trend_damage.to_numpy() == "LOW")}
    return on_off, [round(float(v), 4) for v in q]


def boot2(xa, da, xb, db_, nb=5000, mb=20, seed=20261124):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(N, np.int64); i = 0
        while i < N:
            s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); idx[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1e-9) - sb[idx].sum() / max(wb[idx].sum(), 1e-9)
    return float(np.percentile(out, 100 * ALPHA2)), float(np.percentile(out, 100 * (1 - ALPHA2)))


res = {"spec": "SPEC_INTERACTION.md (b3abbf8)", "alpha_per_side": ALPHA2, "events": e1.win.value_counts().to_dict(), "events_with_state": int(len(good)),
       "share_with_state_by_window": {w: round(float(st["PRE"].p_LL[e1.win == w].notna().mean()), 3) for w in ("MINE", "VERIFY", "HOLDOUT")}, "contrasts": {}}
A = e1.A2.to_numpy(); Dd = e1.d.to_numpy(); T = e1.tk.to_numpy(); W = e1.win.to_numpy(); Y = Dd.astype("U4")
mv = np.isin(W, ["MINE", "VERIFY"])
for nm in ("PRE", "REACTION"):
    oo, q = dims(st[nm]); res[f"D1_cuts_{nm}"] = q
    for dn, (on, off) in oo.items():
        a, b = mv & on, mv & off
        rec = {"n_on": int(a.sum()), "n_off": int(b.sum())}
        if a.sum() >= 30 and b.sum() >= 30:
            ma, mb_ = A[a].mean(), A[b].mean(); dlt = ma - mb_
            yy = (pd.Series(A[a]).groupby(Y[a]).mean() - pd.Series(A[b]).groupby(Y[b]).mean()).dropna(); sg = np.sign(dlt)
            pos = (sg * yy).clip(lower=0); share = float(pos.max() / max(pos.sum(), 1e-9))
            lo, hi = boot2(A[a], Dd[a], A[b], Dd[b]); bound = lo if dlt > 0 else hi
            mm = A[a & (W == "MINE")].mean() - A[b & (W == "MINE")].mean()
            nd = (len(np.unique(Dd[a])), len(np.unique(Dd[b]))); nt = (len(np.unique(T[a])), len(np.unique(T[b])))
            ok = abs(dlt) >= 0.5 and sg * bound > 0 and np.sign(mm) == sg and int((sg * yy > 0).sum()) >= 8 and min(nd) >= 200 and min(nt) >= 100 and share <= 0.25
            ha, hb = (W == "HOLDOUT") & on, (W == "HOLDOUT") & off
            rec.update({"on_mean": round(float(ma), 3), "off_mean": round(float(mb_), 3), "delta": round(float(dlt), 3), "bound_observed_side": round(bound, 3),
                        "mine_delta": round(float(mm), 3), "years_same_sign": f"{int((sg * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3),
                        "days": nd, "tickers": nt, "HOLDOUT_delta": round(float(A[ha].mean() - A[hb].mean()), 3) if ha.sum() >= 20 and hb.sum() >= 20 else None,
                        "HOLDOUT_n": [int(ha.sum()), int(hb.sum())], "verdict": "SUPPORTED" if ok else "exploratory"})
        else:
            rec["verdict"] = "exploratory (arm < 30)"
        res["contrasts"][f"{nm}.{dn}"] = rec
        log(f"{nm}.{dn}", rec.get("verdict"), rec.get("delta"), rec.get("bound_observed_side"), rec["n_on"], rec["n_off"])
json.dump(res, open(f"{H}/RESULT_INTERACTION.json", "w"), indent=1, default=str); log("written RESULT_INTERACTION.json")
