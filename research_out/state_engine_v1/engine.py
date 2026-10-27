"""STATE_ENGINE_V1 scorer — compact, causal Market State for bar p from bars p-3 .. p (descriptive; NOT a buy/sell signal).
    from engine import score_frame, state_card
    S = score_frame(df)        # df: one ticker, rows sorted by date, columns t_sig, z_sig, full_suffix, bar_body_wick,
                               #     bar_gap_range, bar_line5, vol_bucket, rsi_14, l_sig  (the studio bars schema)
    state_card(S.iloc[-1])     # → dict for display
Probabilities come from model.joblib (fitted on 2003-2012, calibrated out of era on 2013-21 and 2022-26, see RESULT.json)."""
import os, json
import numpy as np, pandas as pd, joblib
H = os.path.dirname(os.path.abspath(__file__))
_M = None; _C = json.load(open(f"{H}/cats.json")); FIELDS = _C["fields"]; KS = _C["positions"]
_LMAIN = {"L12", "L46", "L25", "L3", "L34", "L5", "L2", "L4"}


def _model():
    global _M
    if _M is None: _M = joblib.load(f"{H}/model.joblib")
    return _M


def _field_values(df):
    t = df.t_sig.fillna("").astype(str); z = df.z_sig.fillna("").astype(str); code = np.where(t != "", t, np.where(z != "", z, "·"))
    r = df.rsi_14.astype(float).to_numpy()
    rb = np.select([r < 20, r < 30, r < 40, r < 50, r < 60, r < 70, r < 80], ["<20", "20-30", "30-40", "40-50", "50-60", "60-70", "70-80"], ">=80"); rb[~np.isfinite(r)] = "·"
    ls = df.l_sig.fillna("").astype(str).to_numpy(); L = np.where(np.isin(ls, list(_LMAIN)), ls, np.where(ls == "", "·", "other"))
    blank = lambda c: df[c].fillna("").astype(str).replace("", "·").to_numpy()
    return {"TZ": code, "suffix": blank("full_suffix"), "body/wk": blank("bar_body_wick"), "gap/rng": blank("bar_gap_range"), "l5": blank("bar_line5"),
            "volume": blank("vol_bucket"), "RSI": rb, "L": L}


def score_frame(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reset_index(drop=True); V = _field_values(df); n = len(df); cols = []
    for k in KS:
        for f in FIELDS:
            idx = pd.Series(V[f]).map({c: i for i, c in enumerate(_C["cats"][f])}).to_numpy(float)
            cols.append(idx if k == 0 else np.r_[np.full(-k, np.nan), idx[:n + k]])
    X = np.stack(cols, 1); P = _model().predict_proba(X)
    if n < 4: P[: min(3, n)] = np.nan
    else: P[:3] = np.nan
    out = pd.DataFrame(P, columns=["p_none", "p_LL", "p_HL", "p_HH", "p_LH"])
    out["p_low"] = out.p_LL + out.p_HL; out["p_high"] = out.p_HH + out.p_LH; out["LL_given_low"] = out.p_LL / out.p_low
    l5, rb, vol, gr, sfx = V["l5"], V["RSI"], V["volume"], V["gap/rng"], V["suffix"]
    l5p = np.concatenate([["·"], l5[:-1]]) if n else l5; sfxp = np.concatenate([["·"], sfx[:-1]]) if n else sfx
    out["stress"] = np.where(pd.Series(l5).str.contains("VX"), "HIGH", np.where(pd.Series(l5).str.contains("VR") | pd.Series(l5p).str.contains("VX"), "ELEVATED", "LOW"))
    out["regime"] = np.select([np.isin(rb, ["<20", "20-30"]), rb == "30-40", np.isin(rb, ["40-50", "50-60"]), rb == "60-70", np.isin(rb, ["70-80", ">=80"])],
                              ["OVERSOLD", "WEAK", "NEUTRAL", "STRONG", "OVERBOUGHT"], "?")
    out["participation"] = np.select([vol == "VB", vol == "B", vol == "N", np.isin(vol, ["L", "W"])], ["VERY HIGH", "HIGH", "NORMAL", "LOW"], "?")
    out["volatility"] = np.where(pd.Series(gr).str.endswith("V"), "EXPANDED", np.where(pd.Series(gr).str.endswith("C"), "CONTRACTED", "NORMAL"))
    reclaim = pd.Series(l5).str.contains("R2X") | (pd.Series(sfxp).str.startswith("ED") & ~pd.Series(sfx).str.startswith("ED") & pd.Series(sfx).str.contains("U|N", regex=True))
    out["reclaim"] = np.where(reclaim, "ACTIVE", "NONE")
    ps = pd.Series(l5).str.contains("PS"); weak = np.isin(rb, ["<20", "20-30", "30-40"])
    out["trend_damage"] = np.where(ps & weak, "HIGH", np.where(ps, "MODERATE", "LOW"))
    for f in FIELDS: out[f"f_{f}"] = V[f]
    return out


def state_card(row) -> dict:
    pc = lambda x: None if pd.isna(x) else round(float(x) * 100, 1)
    return {"low_structure_%": pc(row.p_low), "LL_vs_HL_%LL": pc(row.LL_given_low), "high_structure_%": pc(row.p_high),
            "P": {k: pc(row[f"p_{k}"]) for k in ("LL", "HL", "HH", "LH")}, "stress": row.stress, "regime": row.regime,
            "participation": row.participation, "volatility": row.volatility, "reclaim": row.reclaim, "trend_damage": row.trend_damage,
            "fingerprint": " + ".join(str(row[f"f_{f}"]) for f in FIELDS)}
