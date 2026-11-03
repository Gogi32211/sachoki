"""EDGE_PIVOT_OVERLAP — descriptive (user 2026-11-03): how often do our Edge setups fire on an LL or an HL?
20-year edge fires (edge_hist_v1 daily setups + edge_hist_v2 intraday-dependent setups, 2004-2021-09) joined to Book21; Williams 3-3
pivot lows from Book21 high/low with the production rule. For each fire at bar t, the nearest pivot low in [t-3, t+3]:
  LL before / HL before  = the pivot low is at t-3..t (the fire comes at or after the low — the pivot is confirmed 0-3 bars later)
  low AFTER              = the pivot low is at t+1..t+3 (the fire came before the low — price fell further first)
  none                   = no pivot low within ±3 bars.
Base = all Book21-eligible bars. Outcome per category = Book A2 (hindsight label → descriptive only)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21

bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n
el = bk.ok & np.isfinite(bk.A2)


@njit(cache=True)
def lows(l, starts, ends):
    typ = np.zeros(len(l), np.int8)
    for s, e in zip(starts, ends):
        prev = -1.0
        for i in range(s + 3, e - 3):
            ok = True
            for j in range(i - 3, i + 4):
                if l[j] < l[i]:
                    ok = False; break
            if ok:
                if prev > 0:
                    typ[i] = 2 if l[i] > prev else 1
                prev = l[i]
    return typ


@njit(cache=True)
def classify(typ, rows, starts_of, ends_of):
    """0 none, 1 LL before (t-3..t), 2 HL before, 3 low after (t+1..t+3, any type)."""
    out = np.zeros(len(rows), np.int8)
    for k in range(len(rows)):
        t = rows[k]
        for d in range(0, 4):                     # nearest before (incl. t) first
            j = t - d
            if j >= starts_of[t] and typ[j] > 0:
                out[k] = typ[j]; break
        if out[k] == 0:
            for d in range(1, 4):
                j = t + d
                if j < ends_of[t] and typ[j] > 0:
                    out[k] = 3; break
    return out


st_ = np.asarray(bk.starts, np.int64); en_ = np.r_[st_[1:], n].astype(np.int64)
typ = lows(bk.l.astype(float), st_, en_)
start_of = np.repeat(st_, en_ - st_)
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")], ignore_index=True)
F["row"] = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
F = F[F.row >= 0]; F = F[el[F.row.to_numpy()]].copy()
F["cat"] = classify(typ, F.row.to_numpy(np.int64), start_of, bk.ends_of)
F["A2"] = bk.A2[F.row]
base_rows = np.flatnonzero(el)
bc = classify(typ, base_rows, start_of, bk.ends_of)
NAMES = {0: "none", 1: "LL_before", 2: "HL_before", 3: "low_after"}
base = {NAMES[k]: round(float((bc == k).mean() * 100), 1) for k in NAMES}
base_A2 = {NAMES[k]: round(float(bk.A2[base_rows][bc == k].mean()), 2) for k in NAMES}
print("BASE share %", base, "| A2", base_A2)
rows = []
for s, g in F.groupby("setup"):
    if len(g) < 300:
        continue
    r = {"setup": s, "n": len(g)}
    for k, nm in NAMES.items():
        m = g.cat == k
        r[f"{nm}%"] = round(float(m.mean() * 100), 1)
        r[f"A2_{nm}"] = round(float(g.A2[m].mean()), 2) if m.sum() >= 30 else None
    r["A2_all"] = round(float(g.A2.mean()), 2)
    rows.append(r)
T = pd.DataFrame(rows).sort_values("n", ascending=False)
T["HL/LL"] = (T["HL_before%"] / T["LL_before%"]).round(2)
pd.set_option("display.width", 250)
print(T[["setup", "n", "LL_before%", "HL_before%", "low_after%", "none%", "HL/LL", "A2_all", "A2_LL_before", "A2_HL_before", "A2_low_after", "A2_none"]].to_string(index=False))
json.dump({"base_share": base, "base_A2": base_A2, "setups": T.to_dict("records")}, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
