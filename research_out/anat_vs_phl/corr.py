"""ANAT_VS_PHL — descriptive (user 2026-11-04, Superchart screenshot): how do the ▽△ bottom-anatomy row and the new 🔺P(HL) row relate?
2021-07..2026-10, all tickers. ▽△ from data/anatomy_signals.parquet (v rev/shake/cont, s score, rs = close/SPY > EMA200);
P(HL) recomputed exactly as backend/phl.py (candidate HL + 3-bar TZ+L key → 20-y table). HL💪 here = a rev/shake bottom with rs whose low
is above the lowest rev/shake+rs bottom 10-30 bars earlier (anat_hl.py WITHOUT the 🏆 sector-RS part). Realised structure from the
Studio swing labels (hindsight); trade = Book21 A2 (entry next open)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from studio.db import get_conn

for _ in range(120):
    try:
        c = get_conn(read_only=True); break
    except Exception:
        time.sleep(10)
B = c.execute("""SELECT ticker, CAST(date AS VARCHAR) d, high, low, COALESCE(NULLIF(t_sig,''), NULLIF(z_sig,''), '') tz, COALESCE(l_sig,'') lc,
                        COALESCE(swing_type_3,'') sw FROM bars WHERE universe <> 'index' AND date >= DATE '2021-06-01'
                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date""").df()
c.close()
tk = B.ticker.to_numpy(); starts = np.flatnonzero(np.r_[True, tk[1:] != tk[:-1]]); ends = np.r_[starts[1:], len(B)]


@njit(cache=True)
def cand_hl(l, starts, ends):
    out = np.zeros(len(l), np.bool_)
    for s, e in zip(starts, ends):
        conf = -1.0
        for t in range(s, e):
            p = t - 3
            if p >= s + 3 and p + 3 < e:
                ok = True
                for j in range(p - 3, p + 4):
                    if l[j] < l[p]:
                        ok = False; break
                if ok:
                    conf = l[p]
            if t >= s + 3 and conf > 0 and l[t] <= l[t - 1] and l[t] <= l[t - 2] and l[t] <= l[t - 3] and l[t] > conf:
                out[t] = True
    return out


CAND = cand_hl(B.low.to_numpy(float), starts.astype(np.int64), ends.astype(np.int64))
tok = (B.tz + B.lc).to_numpy()
same = np.r_[False, tk[1:] == tk[:-1]]; same2 = np.r_[False, False, tk[2:] == tk[:-2]]
ts = pd.Series(tok)
key = np.where(same2, (ts.shift(2).fillna("") + ">" + ts.shift(1).fillna("") + ">" + ts).to_numpy(), "")
T = pd.read_parquet(f"{ROOT}/data/phl_table.parquet"); base = T[T.key == "__BASE__"].p_hl.iloc[0]
pm = dict(zip(T.key, T.p_hl))
B["phl"] = np.where(CAND, pd.Series(key).map(pm).fillna(base).to_numpy() * 100, np.nan)
B["cand"] = CAND
A = pd.read_parquet(f"{ROOT}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "s", "rs"])
A["d"] = A.date.astype(str).str[:10]; A = A.drop_duplicates(["ticker", "d"])
B = B.merge(A[["ticker", "d", "v", "s", "rs"]], on=["ticker", "d"], how="left")
B["v"] = B.v.fillna(""); B["rs"] = B.rs.fillna(False).astype(bool)
B = B[B.d >= "2021-07-01"].reset_index(drop=True)
# HL💪 / LL💪 (no sector RS)
tk = B.ticker.to_numpy(); bot = (B.v.isin(["rev", "shake"]) & B.rs).to_numpy(); low = B.low.to_numpy(float)
hl = np.zeros(len(B), bool); ll = np.zeros(len(B), bool)
st = np.flatnonzero(np.r_[True, tk[1:] != tk[:-1]]); en = np.r_[st[1:], len(B)]
for s, e in zip(st, en):
    idx = np.flatnonzero(bot[s:e]) + s
    for i in idx:
        prev = idx[(idx >= i - 30) & (idx <= i - 10)]
        if len(prev):
            m = low[prev].min()
            (hl if low[i] > m else ll)[i] = True
B["hl_rs"] = hl; B["ll_rs"] = ll
B["became_HL"] = B.sw == "HL"
out = {}
n = len(B)
out["share_bars"] = {"P(HL) chip (candidate HL)": round(B.cand.mean() * 100, 2), "▽△ rev/shake": round(B.v.isin(["rev", "shake"]).mean() * 100, 2),
                     "HL💪": round(B.hl_rs.mean() * 100, 2), "LL💪": round(B.ll_rs.mean() * 100, 2)}
def grp(m):
    g = B[m]
    return {"n": int(len(g)), "has_P_chip_%": round(g.cand.mean() * 100, 1), "mean_P_HL": round(float(g.phl.mean()), 1) if g.cand.any() else None,
            "P_HL>=40_%": round(float((g.phl >= 40).mean() * 100), 1), "became_HL_%": round(g.became_HL.mean() * 100, 1)}
out["by_anatomy"] = {"all bars": grp(np.ones(n, bool)), "▽△ rev": grp((B.v == "rev").to_numpy()), "▽△ shake": grp((B.v == "shake").to_numpy()),
                     "▽△ cont": grp((B.v == "cont").to_numpy()), "no ▽△": grp((B.v == "").to_numpy()),
                     "HL💪 (+x%)": grp(B.hl_rs.to_numpy()), "LL💪 (−x%)": grp(B.ll_rs.to_numpy())}
cb = B[B.cand]
out["P_HL_tercile_vs_anatomy"] = {lab: {"n": int(m.sum()), "▽△ rev/shake %": round(float(cb.v[m].isin(['rev', 'shake']).mean() * 100), 1),
                                         "HL💪 %": round(float(cb.hl_rs[m].mean() * 100), 1), "became_HL %": round(float(cb.became_HL[m].mean() * 100), 1)}
                                  for lab, m in (("<28", cb.phl < 28), ("28-39", (cb.phl >= 28) & (cb.phl < 40)), (">=40", cb.phl >= 40))}
out["spearman_P_HL_vs_anat_score_on_candidate_bars"] = round(float(cb.phl.corr(cb.s, method="spearman")), 3) if cb.s.notna().sum() > 100 else None
# combos vs realised HL and Book A2
from book2 import Book21
bk = Book21(first="2021-07-01", last="2026-10-28"); el = bk.ok & np.isfinite(bk.A2)
r = bk.rows_of("sym", B.ticker.to_numpy(), B.d.to_numpy()); okr = r >= 0
A2 = np.full(n, np.nan); W = np.full(n, np.nan)
A2[okr] = np.where(el[r[okr]], bk.A2[r[okr]], np.nan); W[okr] = np.where(el[r[okr]], (bk.R2[r[okr]] > 0) * 100.0, np.nan)
full = np.zeros(n, bool); full[okr] = bk.in_window(r[okr], "2021-07-01", "2026-10-28")
A2 = np.where(full, A2, np.nan); W = np.where(full, W, np.nan)
def combo(m):
    x = A2[m]; x = x[np.isfinite(x)]
    return {"n": int(m.sum()), "became_HL %": round(float(B.became_HL[m].mean() * 100), 1), "Book n": int(len(x)),
            "A2": round(float(x.mean()), 2) if len(x) else None, "win %": round(float(np.nanmean(W[m])), 1) if len(x) else None}
hi = (B.phl >= 40).to_numpy(); bt = B.v.isin(["rev", "shake"]).to_numpy(); hlr = B.hl_rs.to_numpy(); llr = B.ll_rs.to_numpy(); cd = B.cand.to_numpy()
out["combos"] = {"all bars": combo(np.ones(n, bool)), "P(HL)≥40 only (no ▽△)": combo(hi & ~bt), "▽△ bottom only (no P chip)": combo(bt & ~cd),
                 "▽△ bottom + P chip <40": combo(bt & cd & ~hi), "▽△ bottom + P(HL)≥40": combo(bt & hi),
                 "HL💪 + P(HL)≥40": combo(hlr & hi), "HL💪 without P chip": combo(hlr & ~cd), "LL💪 (any)": combo(llr),
                 "LL💪 + P(HL)≥40": combo(llr & hi), "LL💪 + P chip <40": combo(llr & cd & ~hi), "LL💪 + any P chip": combo(llr & cd),
                 "LL💪 without P chip": combo(llr & ~cd)}
# LL💪 split by year (stability), and with P chip vs without
ys = B.d.str[:4].to_numpy()
out["LL_rs_by_year"] = {y: {"all": combo(llr & (ys == y)), "with_P_chip": combo(llr & cd & (ys == y))} for y in sorted(set(ys))}
amd = B[(B.ticker == "AMD") & (B.d >= "2026-03-15") & (B.d <= "2026-04-10")][["d", "v", "s", "rs", "hl_rs", "ll_rs", "cand", "phl"]]
out["AMD_2026_03_15_04_10"] = amd.round(1).to_dict("records")
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(out, indent=1, ensure_ascii=False, default=str))
