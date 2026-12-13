"""Frozen 20-year table for the 🔭 Superchart row (2026-12-13, user "ki, pirveli — 🔭 rigi aps davamate da csv-shi"): P(a big up-move starts
within 20 bars | axis count, ATR quintile), Book21 2004-01-02 … 2026-10-28, ok rows with ≥ 260 bars of history and 20 bars ahead, seam guard.
Big-move day = max(high t+1..t+20) ≥ 1.25 × close and ≥ close + 6 × ATR14. Axes (cuts from BIG_MOVE_ANATOMY_V1 LADDER.json):
A1 ATR14 / ATR14[t−20] ≤ 0.911 · A2 max volume (t−9..t) / avg_vol_20d[t−10] ≤ 1.514 · A3 no earnings reaction in t−9..t (earn_timing) ·
A4 close / 250-bar high − 1 ≤ −39.9 %.  → backend/data/bigmove_odds_table.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
L = json.load(open(f"{H}/LADDER.json")); CUT = L["cuts"]
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
c, h = bk.c, bk.h; atr = B.atr_14.to_numpy(float); vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float)
idx = np.arange(n); ends = bk.ends_of; sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
roll = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
fmax20 = np.r_[pd.Series(h[::-1]).rolling(20, min_periods=20).max().to_numpy()[::-1][1:], np.nan]
S = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[S.row[S.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[S.bad_row[(S.cls == "BADPRINT") & (S.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, sof)]) > 0
base = bk.ok & (idx + 20 < ends) & (idx - 260 >= sof) & ~badw
with np.errstate(invalid="ignore", divide="ignore"):
    big = (fmax20 >= c * 1.25) & (fmax20 - c >= 6 * atr)
    a1 = np.r_[np.full(20, np.nan), atr[20:] / atr[:-20]] <= CUT["atr_chg20"]
    a2 = roll(vol, 10, "max") / np.r_[np.full(10, np.nan), av20[:-10]] <= CUT["volmax10_x"]
    a4 = (c / roll(h, 250, "max") - 1) * 100 <= CUT["off_52w_high_%"]
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session", "timing_class"]).dropna(subset=["reaction_session"])
ET = ET[ET.timing_class.isin(["HIGH", "MEDIUM"])]
er = bk.rows_of("sym", ET.ticker_asof_event.to_numpy(), ET.reaction_session.astype(str).str[:10].to_numpy()); er = np.unique(er[er >= 0])
e_ = np.zeros(n, bool); e_[er] = True; ce = np.r_[0, np.cumsum(e_)]
a3 = (ce[idx + 1] - ce[np.maximum(idx - 9, 0)]) == 0
cnt = a1.astype(int) + a2 + a3 + a4
q = np.searchsorted(bk.qs, bk.atrp)
T = {"built": "2026-12-13", "source": "research_out/big_move_anatomy_v1/odds_table.py (Book21 2004-01-02 … 2026-10-28)", "cuts": CUT,
     "atr_pct_quintile_edges": [round(float(x) * 100, 4) for x in bk.qs], "base_P_%": round(100 * float(big[base].mean()), 3),
     "P_by_q": {}, "P_by_count": {}, "P_by_q_count": {}, "n_by_q_count": {}}
for k in range(5):
    m = base & (cnt == k); T["P_by_count"][str(k)] = round(100 * float(big[m].mean()), 3)
for qq in range(5):
    mq = base & (q == qq); T["P_by_q"][str(qq)] = round(100 * float(big[mq].mean()), 3)
    T["P_by_q_count"][str(qq)] = {str(k): round(100 * float(big[mq & (cnt == k)].mean()), 3) for k in range(5)}
    T["n_by_q_count"][str(qq)] = {str(k): int((mq & (cnt == k)).sum()) for k in range(5)}
os.makedirs(f"{ROOT}/backend/data", exist_ok=True)
json.dump(T, open(f"{ROOT}/backend/data/bigmove_odds_table.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps(T, indent=1, ensure_ascii=False))
