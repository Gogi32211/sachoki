"""layer_score.py — 🧩 LS, one combined ranking score over every display layer (2026-10-23, user "kai").

WHAT IT IS
  One LightGBM regressor over the physics (⚛), volume (VOL7, UDN★V, L-VX, OVD) and T/Z/L (bar language) layers,
  predicting the ATR-matched book-exit return of a long entered at the next open. Its research basis is the
  PHYS_WHOLE_V1 → PHYS_VOL_V1 → PHYS_VOL_TZL_V1 chain (2026-10-23): the full set ranked bars by a VERIFY
  top-minus-bottom quintile spread of +2.43 pp vs +1.17 for ATR/price/RSI alone (all bars), +1.01 vs −0.06 on
  ▽△ 💪🏆 bottoms. No single layer passed +1 pp on its own; the whole does about +1.1-1.3 pp. It is a RANKER,
  not a rule — the forward test LAYER_SCORE_FWD_V2 (read ≥ 2027-04-01) decides whether it holds.

TRAINING WINDOW = 2021-10 .. 2023-12 ONLY (switched 2026-10-23, user "ki kargi azria"). The first production model was
trained on labels to 2026-07-20 and INVERTED in its first clean window (COMPARE_V4_V5_LS_V1: −3.16 pp; in-sample +8..+10 =
regime overfit; LAYER_SCORE_EX26_V1: dropping 2026 alone did not help). The same configuration trained on 2021-23 only was
positive out of sample in 26 of 31 months 2024-01..2026-07 (+2.05 / month, ≈ +1.1 over its ATR baseline — LAYER_REGIME_V1),
though not better than ATR/price/RSI within 2026. Do NOT extend the window to recent data without a fresh OOS check.

ONE FEATURE BUILDER for training and live scoring (parity by construction); category vocabularies are saved
with the model so codes cannot drift. Cross-sectional ranks are computed per date among liquid bars
(close >= 8, close*avg_vol_20d >= 3M) — the same population at training and scoring time.

  python layer_score.py train     # fit on 2021-10-01 .. 2023-12-31 labels → data/layer_score_model.txt (+ baseline, meta)
  python layer_score.py score     # nightly: score the last 12 sessions → data/layer_score.parquet (+ .meta.json), upsert into history
  python layer_score.py train-g   # 🧩LSG: fit the user-picked signal set on the same window → data/layer_score_g_model.txt
  python layer_score.py history   # one-off: score every liquid bar since 2021-10-01 → data/layer_score_hist.parquet
"""
from __future__ import annotations
import os, sys, json, time
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
ROOT = os.path.dirname(HERE)
DATA = os.path.join(ROOT, "data")
MODEL = os.path.join(DATA, "layer_score_model.txt")
BASE_MODEL = os.path.join(DATA, "layer_score_baseline.txt")
META = os.path.join(DATA, "layer_score_model.meta.json")
OUT = os.path.join(DATA, "layer_score.parquet")
HIST = os.path.join(DATA, "layer_score_hist.parquet")   # every liquid bar since 2021-10-01, for the Superchart 🧩LS row
# 🧩 LSG (2026-10-23, user "LS davtovot rogorca da axali striqoni gavaketot LSG sadac mxolod is signalebi Seva LS dan
# romlebsac getyvi"): the same model type over ONLY the signals the user picked from the display rows — UDN★V marks,
# VOL7 levels/consensus/transition, L34VX/L46VX, OVD OB/RC/NM?, physics state TRANSITIONS (prev → today) on R·regime,
# E, K, M, S + AD-FRESH ★ + gap class + Wyckoff UTAD/SPRING, and the full T/Z/L set. Same 2021-10..2023-12 window.
G_MODEL = os.path.join(DATA, "layer_score_g_model.txt")
G_META = os.path.join(DATA, "layer_score_g_model.meta.json")
G_FEATURES = (["atr_r", "logc", "rsi",            # ATR rank · log price · RSI14 (user 2026-10-23 "LSG shi davamatot esec")
               "lb_star", "lb_conflict", "lb_half_up", "lb_half_dn",
               "v7_mr", "v7_sg", "v7_cons", "v7_trans",
               "g_l34vx", "g_l46vx",
               "ov_ob30", "ov_ob60", "ov_rc30", "ov_rc60", "ov_nm",
               "g_tr_r", "g_tr_e", "g_tr_k", "g_tr_m", "g_tr_s", "g_ad", "phys_gap_true", "g_wyc_ev"]
              + ["tzl_" + x for x in ["t_sig", "z_sig", "l_sig", "ne_suffix", "wick_suffix", "penetration_suffix", "close_suffix",
                                       "full_suffix", "bar_body_wick", "bar_gap_range", "bar_line5", "vol_bucket"]]
              + ["tzl_tz_1", "tzl_tz_2", "tzl_l_1", "tzl_l_2"])
TRAIN = ("2021-10-01", "2023-12-31")
S_ = 0.0015
RAW = ["phys_r_raw", "phys_c_raw", "phys_h_raw", "phys_m_raw", "phys_e_raw", "phys_k_x", "phys_s_net"]
CAT = ["phys_r", "phys_regime", "phys_m", "phys_e", "phys_k", "phys_c", "phys_h", "phys_s", "phys_gap_true", "phys_wyc"]
TZL_COLS = ["t_sig", "z_sig", "l_sig", "ne_suffix", "wick_suffix", "penetration_suffix", "close_suffix", "full_suffix",
            "bar_body_wick", "bar_gap_range", "bar_line5", "vol_bucket"]
BASE = ["atr_r", "logc", "rsi"]
PARAMS = dict(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=2000, subsample=0.8, subsample_freq=1,
              colsample_bytree=0.8, random_state=7, verbose=-1)


def _log(*a):
    print(time.strftime("[%H:%M:%S]"), *a, flush=True)


def load_bars(d_from: str):
    import duckdb
    from studio.paths import db_path
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        return con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av, rsi_14,
            {', '.join(RAW)}, phys_e_release, {', '.join(f"coalesce({x},'') {x}" for x in CAT + TZL_COLS + ["phys_ad"])}
            FROM bars WHERE universe <> 'index' AND date >= DATE '{d_from}'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    finally:
        con.close()


def build_features(B: pd.DataFrame, rows: np.ndarray, vocab: dict | None = None, extra: bool = False):
    """Feature frame for the bar positions `rows` of B (B sorted by ticker, date). Returns (F, vocab).
    vocab None → learn category vocabularies (training); else map with the saved ones (unknown → -1).
    extra → also the LSG-only features (g_*); off for LS so its feature set never changes."""
    tk = B.ticker.to_numpy(); D = B.d.to_numpy(); c = B.c.to_numpy(float); atrp = B.atr.to_numpy(float) / c
    learn = vocab is None
    vocab = {} if learn else vocab
    F = pd.DataFrame({"d": D[rows]})
    F["atr_r"] = atrp[rows]; F["logc"] = np.log(c[rows]); F["rsi"] = B.rsi_14.to_numpy(float)[rows]
    F["atr_r"] = F.groupby("d").atr_r.rank(pct=True)
    for x in RAW:
        F[x + "_r"] = B[x].to_numpy(float)[rows]
        F[x + "_r"] = F.groupby("d")[x + "_r"].rank(pct=True)
    F["phys_e_release"] = pd.to_numeric(B.phys_e_release, errors="coerce").to_numpy(float)[rows]

    def cat(name, arr):
        s = pd.Series(np.asarray(arr, dtype=object)).fillna("∅").astype(str)
        if learn:
            vocab[name] = sorted(s.unique().tolist())
        idx = {v: k for k, v in enumerate(vocab.get(name, []))}
        F[name] = s.map(idx).fillna(-1).astype(np.int32).to_numpy()

    for x in CAT:
        cat(x, B[x].to_numpy()[rows])
    # volume layers
    key = pd.MultiIndex.from_arrays([tk[rows], D[rows]])

    def join(f, cols):
        Z = pd.read_parquet(os.path.join(DATA, f + ".parquet"), columns=["ticker", "date"] + cols)
        Z["date"] = Z.date.astype(str).str[:10]
        return Z.drop_duplicates(["ticker", "date"]).set_index(["ticker", "date"]).reindex(key)

    def num(name, arr):
        F[name] = pd.to_numeric(pd.Series(np.asarray(arr)), errors="coerce").to_numpy(float)

    v7 = join("vol7_signals", ["ratio", "mr", "sg", "diff", "trans", "vb2", "shift_up", "shift_dn", "prior_move", "cons"])
    lb = join("lbal_signals", ["udn", "udn_c", "star", "conflict", "half_up", "half_dn", "nn", "nv_pos", "nv_neg", "nv_pos_c", "nv_neg_c", "nv_l34", "nv_l46", "nv_l3"])
    lv = join("lvx_signals", ["fam", "tier", "lv_15", "lv_1h", "nv_15", "nv_1h"])
    ov = join("ovdmap_signals", ["ob30", "ob60", "rc30", "rc60", "cd30", "cd60", "ho30", "ho60", "nm", "full", "hv_event", "event_k", "rv_o60", "rv_c60", "reclaim60", "handoff60"])
    num("v7_ratio", v7["ratio"]); F["v7_ratio"] = F.groupby("d").v7_ratio.rank(pct=True)
    num("v7_prior", v7["prior_move"]); F["v7_prior"] = F.groupby("d").v7_prior.rank(pct=True)
    for k in ("mr", "sg", "diff", "trans"): num("v7_" + k, v7[k])
    for k in ("vb2", "shift_up", "shift_dn"): num("v7_" + k, v7[k].astype("float"))
    cat("v7_cons", v7["cons"])
    for k in ("udn", "udn_c"): cat("lb_" + k, lb[k])
    for k in ("star", "conflict", "half_up", "half_dn", "nn"): num("lb_" + k, lb[k].astype("float"))
    for k in ("nv_pos", "nv_neg", "nv_pos_c", "nv_neg_c", "nv_l34", "nv_l46", "nv_l3"): num("lb_" + k, lb[k])
    cat("lv_fam", lv["fam"])
    for k in ("tier", "lv_15", "lv_1h", "nv_15", "nv_1h"): num("lv_" + k, lv[k])
    for k in ("ob30", "ob60", "rc30", "rc60", "cd30", "cd60", "ho30", "ho60", "nm", "full", "hv_event"): num("ov_" + k, ov[k].astype("float"))
    for k in ("event_k", "rv_o60", "rv_c60", "reclaim60", "handoff60"): num("ov_" + k, ov[k])
    # T/Z/L incl. the two previous bars
    tz = np.where(B.t_sig.to_numpy() != "", B.t_sig.to_numpy(), B.z_sig.to_numpy()).astype(object)
    ls = B.l_sig.to_numpy().astype(object)
    s1 = np.r_[False, tk[1:] == tk[:-1]]; s2 = np.r_[False, False, tk[2:] == tk[:-2]]
    p1 = lambda x: np.where(s1, np.r_[np.array([""], dtype=object), x[:-1]], "")
    p2 = lambda x: np.where(s2, np.r_[np.array(["", ""], dtype=object), x[:-2]], "")
    for x in TZL_COLS:
        cat("tzl_" + x, B[x].to_numpy()[rows])
    cat("tzl_tz_1", p1(tz)[rows]); cat("tzl_tz_2", p2(tz)[rows]); cat("tzl_l_1", p1(ls)[rows]); cat("tzl_l_2", p2(ls)[rows])
    if extra:
        # physics state transitions: "previous bar's state → today's" (same ticker), e.g. "RA·D→RF·U", "E1→E2★", "M0→M1"
        rr = (B.phys_r.astype(str) + "·" + B.phys_regime.astype(str)).to_numpy().astype(object)
        for name, arr in (("g_tr_r", rr), ("g_tr_e", B.phys_e.to_numpy().astype(object)), ("g_tr_k", B.phys_k.to_numpy().astype(object)),
                          ("g_tr_m", B.phys_m.to_numpy().astype(object)), ("g_tr_s", B.phys_s.to_numpy().astype(object))):
            cat(name, (pd.Series(p1(arr)).astype(str) + "→" + pd.Series(arr).astype(str)).to_numpy()[rows])
        cat("g_ad", B.phys_ad.to_numpy()[rows])
        w = B.phys_wyc.to_numpy()[rows]
        cat("g_wyc_ev", np.where(np.isin(w, ["UTAD", "SPRING", "SPRING★"]), w, ""))
        lab = join("lvx_signals", ["label"])["label"].to_numpy()
        num("g_l34vx", (lab == "L34VX").astype(float)); num("g_l46vx", (lab == "L46VX").astype(float))
    return F, vocab


def feature_list(F: pd.DataFrame):
    return [c for c in F.columns if c != "d"]


def liquid_mask(B):
    c = B.c.to_numpy(float)
    return (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(B.atr.to_numpy(float) / c)


def train(kind: str = "ls"):
    """kind 'ls' = 🧩LS (all 83 layer features + ATR/price/RSI baseline) · 'lsg' = 🧩LSG (G_FEATURES only)."""
    from numba import njit
    import lightgbm as lgb
    import hashlib

    @njit(cache=False)
    def trail_ret(o, h, l, c, atrp, b, jend):
        e = o[b + 1] * (1 + 0.0015)
        if not (e > 0): return np.nan
        tr = atrp[b] * 12.0
        if not (tr == tr): return np.nan
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - 0.0015
            if l[q] <= hd: return -0.15 - 0.0015
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - 0.0015
            if l[q] <= ts: return ts / e - 1 - 0.0015
        return c[end - 1] / e - 1 - 0.0015

    B = load_bars("2021-06-01"); n = len(B); _log("bars", n)
    tk = B.ticker.to_numpy(); D = B.d.to_numpy()
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
    o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
    # the whole 60-bar exit horizon must close inside the train window (no label reads prices after TRAIN[1])
    hz = np.minimum(np.arange(n) + 61, ends_of) - 1
    liq = liquid_mask(B) & (D >= TRAIN[0]) & (D[hz] <= TRAIN[1]) & (np.arange(n) + 2 < ends_of)
    rows = np.flatnonzero(liq)
    rng = np.random.default_rng(7)
    band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
    ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[liq[ctrl]]
    qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8])
    C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": np.searchsorted(qs, atrp[ctrl]),
                      "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
    cm = C.groupby(["d", "b", "q"]).r.mean()
    ret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in rows]) * 100
    adj = ret - cm.reindex(pd.MultiIndex.from_arrays([D[rows], band[rows], np.searchsorted(qs, atrp[rows])])).to_numpy()
    _log("labels", len(rows))
    F, vocab = build_features(B, rows, extra=(kind == "lsg"))
    feats = G_FEATURES if kind == "lsg" else [x for x in feature_list(F) if not x.startswith("g_")]
    keep = np.isfinite(adj); tr = np.flatnonzero(keep); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
    y = np.clip(adj, -30, 100)
    m = lgb.LGBMRegressor(**PARAMS); m.fit(F.iloc[tr][feats], y[tr])
    if kind == "lsg":
        m.booster_.save_model(G_MODEL)
        meta = dict(trained_at=time.strftime("%Y-%m-%d %H:%M:%S"), train_window=list(TRAIN), n_train=int(len(tr)), features=feats,
                    vocab={k: v for k, v in vocab.items() if k in feats}, params=PARAMS,
                    model_sha256_16=hashlib.sha256(open(G_MODEL, "rb").read()).hexdigest()[:16],
                    note="🧩LSG — user-picked display signals only. Trained 2021-10..2023-12 only.")
        json.dump(meta, open(G_META, "w"), indent=1, ensure_ascii=False)
        _log("saved LSG model", meta["model_sha256_16"], "features", len(feats))
        return
    mb = lgb.LGBMRegressor(**PARAMS); mb.fit(F.iloc[tr][BASE], y[tr])
    m.booster_.save_model(MODEL); mb.booster_.save_model(BASE_MODEL)
    meta = dict(trained_at=time.strftime("%Y-%m-%d %H:%M:%S"), train_window=list(TRAIN), n_train=int(len(tr)), features=feats,
                base_features=BASE, vocab=vocab, params=PARAMS,
                model_sha256_16=hashlib.sha256(open(MODEL, "rb").read()).hexdigest()[:16],
                baseline_sha256_16=hashlib.sha256(open(BASE_MODEL, "rb").read()).hexdigest()[:16],
                note="RANKER over all display layers (research: PHYS_VOL_TZL_V1). Trained 2021-10..2023-12 only. Forward test LAYER_SCORE_FWD_V2.")
    json.dump(meta, open(META, "w"), indent=1, ensure_ascii=False)
    _log("saved model", meta["model_sha256_16"], "baseline", meta["baseline_sha256_16"], "features", len(feats))


def predict_rows(B, rows):
    import lightgbm as lgb
    meta = json.load(open(META))
    F, _ = build_features(B, rows, vocab=meta["vocab"])
    m = lgb.Booster(model_file=MODEL); mb = lgb.Booster(model_file=BASE_MODEL)
    return F, m.predict(F[meta["features"]]), mb.predict(F[meta["base_features"]])


def predict_g(B, rows):
    """🧩LSG prediction for `rows` (None when no LSG model has been trained)."""
    import lightgbm as lgb
    if not os.path.exists(G_MODEL):
        return None
    meta = json.load(open(G_META))
    F, _ = build_features(B, rows, vocab=meta["vocab"], extra=True)
    return lgb.Booster(model_file=G_MODEL).predict(F[meta["features"]])


def _add_g(out, B, rows):
    g = predict_g(B, rows)
    if g is not None:
        out["lsg"] = np.round(g, 3)
        out["lsg_pct"] = (out.groupby("date").lsg.rank(pct=True) * 100).round(0).astype(int)
    return out


def layers_ready_through() -> str:
    """Last date the dense volume stores (VOL7, UDN★V) cover. A bar newer than this would be scored with every
    volume feature missing (seen 2026-10-23: the 10-22 bars were in the DB before the stores → whole day ≈ −4.9)."""
    ds = []
    for f in ("vol7_signals", "lbal_signals"):
        z = pd.read_parquet(os.path.join(DATA, f + ".parquet"), columns=["date"])
        ds.append(str(z.date.max())[:10])
    return min(ds)


def score(sessions: int = 12):
    import duckdb
    from studio.paths import db_path
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        dmax = con.execute("SELECT max(date) FROM bars WHERE universe <> 'index'").fetchone()[0]
    finally:
        con.close()
    d_from = str(pd.Timestamp(dmax) - pd.Timedelta(days=int(sessions * 1.6) + 10))[:10]
    B = load_bars(d_from)
    D = B.d.to_numpy(); ready = layers_ready_through()
    last = sorted(x for x in set(D) if x <= ready)[-sessions:]
    rows = np.flatnonzero(liquid_mask(B) & np.isin(D, last))
    F, pred, predb = predict_rows(B, rows)
    out = pd.DataFrame({"ticker": B.ticker.to_numpy()[rows], "date": D[rows], "ls": np.round(pred, 3), "ls_base": np.round(predb, 3)})
    out["ls_pct"] = (out.groupby("date").ls.rank(pct=True) * 100).round(0).astype(int)
    out = _add_g(out, B, rows)
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    if os.path.exists(HIST):   # upsert the scored sessions into the Superchart history (bars here are out-of-sample)
        Hh = pd.read_parquet(HIST); Hh = Hh[~Hh.date.isin(last)]
        _write_hist(pd.concat([Hh, out.assign(ins=False)[[c for c in Hh.columns if c in out.columns or c == "ins"]]], ignore_index=True))
    json.dump(dict(as_of=str(max(last)), sessions=len(last), rows=int(len(out)), built_at=time.strftime("%Y-%m-%d %H:%M:%S"),
                   model_sha256_16=json.load(open(META))["model_sha256_16"]), open(OUT.replace(".parquet", ".meta.json"), "w"), indent=1)
    _log(f"scored {len(out)} rows · {len(last)} sessions · as_of {max(last)} → {OUT}")


def _write_hist(Hh):
    Hh = Hh.sort_values(["ticker", "date"]).reset_index(drop=True)
    tmp = HIST + ".tmp"; Hh.to_parquet(tmp, index=False, row_group_size=50000); os.replace(tmp, HIST)


def history():
    """Score every liquid bar since TRAIN[0]. ins = the bar was eligible for training (its 60-bar horizon closes by
    TRAIN[1]; the model saw a 50 % sample of those) — the Superchart flags those values IN-SAMPLE."""
    B = load_bars("2021-06-01"); n = len(B); D = B.d.to_numpy(); tk = B.ticker.to_numpy()
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
    hz = np.minimum(np.arange(n) + 61, ends_of) - 1
    rows = np.flatnonzero(liquid_mask(B) & (D >= TRAIN[0]) & (D <= layers_ready_through()))
    F, pred, predb = predict_rows(B, rows)
    out = pd.DataFrame({"ticker": tk[rows], "date": D[rows], "ls": np.round(pred, 3), "ls_base": np.round(predb, 3)})
    out["ls_pct"] = (out.groupby("date").ls.rank(pct=True) * 100).round(0).astype(int)
    out = _add_g(out, B, rows)
    out["ins"] = D[hz][rows] <= TRAIN[1]
    _write_hist(out)
    _log(f"history {len(out)} rows · {out.date.nunique()} sessions · in-sample-eligible {int(out.ins.sum())} → {HIST}")


def attach_bars(result, ticker: str):
    """Set ls / ls_pct / ls_ins (+ lsg / lsg_pct when the LSG model exists) on each bar dict (Superchart 🧩LS / 🧩LSG rows). Never raises."""
    try:
        if not os.path.exists(HIST):
            return result
        Z = pd.read_parquet(HIST, filters=[("ticker", "==", ticker.upper())])
        g = "lsg" in Z.columns
        m = {r.date: r for r in Z.itertuples(index=False)}
        for bar in result:
            r = m.get(str(bar.get("date"))[:10])
            if r is not None:
                bar["ls"], bar["ls_pct"], bar["ls_ins"] = float(r.ls), int(r.ls_pct), bool(r.ins)
                if g and r.lsg == r.lsg:
                    bar["lsg"], bar["lsg_pct"] = float(r.lsg), int(r.lsg_pct)
    except Exception:
        pass
    return result


_LATEST = [0.0, {}]


def latest_map(ttl: int = 900) -> dict:
    """{ticker: {ls, ls_pct, date (+ lsg, lsg_pct)}} for the latest scored session (Ultra column)."""
    if _LATEST[1] and time.time() - _LATEST[0] < ttl:
        return _LATEST[1]
    if not os.path.exists(OUT):
        return {}
    Z = pd.read_parquet(OUT)
    d = Z.date.max(); Z = Z[Z.date == d]
    m = {t: {"ls": float(s), "ls_pct": int(p), "date": d} for t, s, p in zip(Z.ticker, Z.ls, Z.ls_pct)}
    if "lsg" in Z.columns:
        for t, g, gp in zip(Z.ticker, Z.lsg, Z.lsg_pct):
            if g == g:
                m[t]["lsg"] = float(g); m[t]["lsg_pct"] = int(gp)
    _LATEST[0] = time.time(); _LATEST[1] = m
    return m


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "score"
    if cmd == "train-g":
        train("lsg")
    else:
        {"train": train, "score": score, "history": history}[cmd]()
