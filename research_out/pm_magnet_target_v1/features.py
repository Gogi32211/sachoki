"""PM_MAGNET_TARGET_V1 — features only, NO outcome is read (no touch time, no close-after-open, no trade return).
A (day trade): clean liquid-500 days of DAY_STATS_MAP_V1 (same guards: ≥ 300 RTH minutes, 1m previous day = Book21 previous day, basis
consistent ≤ 2 %) with ≥ 30 premarket minutes, a valid overnight range (on_h / on_l = max/min of prior post-market + today's premarket) and
the RTH open strictly inside it; levels known at 09:30: open, on_h, on_l, ATR (Book21 ATR14 of the previous day in the 1m basis).
B (our Edge trades): ENTRY_CLOCK_V1 signals (live families after the live gate, decision b, entry day b+1 liquid-500) whose entry day has
≥ 30 premarket minutes; the entry-day on_h converted to the Book21 basis (f = Book21 close(b+1) / 1m close(b+1)).
→ data/a_days.parquet, data/b_signals.parquet
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/pm_magnet_target_v1/features.py"""
import os, sys, glob, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
os.makedirs(f"{H}/data", exist_ok=True)
COLS = ["key", "d", "pd", "op", "cl", "pdc", "n_rth", "pm_n", "on_h", "on_l"]          # cl / pdc used ONLY for the basis guard
X = pd.concat([pd.read_parquet(p, columns=COLS) for p in sorted(glob.glob(f"{RO}/day_stats_map_v1/data/days_*.parquet"))], ignore_index=True)
X["d"] = X.d.astype(str); X["pd"] = X.pd.astype(str).str[:10]
L = pd.read_parquet(f"{RO}/day_stats_map_v1/data/liquid500.parquet")
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
D = bk.D.astype(str); atr = B.atr_14.to_numpy(float); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
L["row"] = bk.rows_of("series", L.series.to_numpy(), L.d.to_numpy()); L = L[L.row >= 0]
A1 = L.merge(X, left_on=["series", "d"], right_on=["key", "d"], how="inner")
A2 = L[~L.row.isin(A1.row)].merge(X, left_on=["sym", "d"], right_on=["key", "d"], how="inner")
Z = pd.concat([A1, A2], ignore_index=True).drop_duplicates("row")
r = Z.row.to_numpy(); rp = r - 1; okp = rp >= sof[r]
B_c, B_cp = bk.c[r], np.where(okp, bk.c[np.maximum(rp, 0)], np.nan)
f = B_c / Z.cl.to_numpy(); fp = B_cp / Z.pdc.to_numpy()
keep = (Z.n_rth >= 300).to_numpy() & (Z.pd.to_numpy() == np.where(okp, D[np.maximum(rp, 0)], "")) & (np.abs(f / fp - 1) <= 0.02) & np.isfinite(fp)
Z = Z[keep].copy(); r = Z.row.to_numpy(); fp = fp[keep]
Z["A"] = atr[r - 1] / fp
ok_on = (Z.pm_n >= 30) & Z.on_h.between(-1e17, 1e17) & Z.on_l.between(-1e17, 1e17) & (Z.op < Z.on_h) & (Z.op > Z.on_l) & (Z.A > 0)
Zd = Z[ok_on][["series", "sym", "key", "d", "row", "op", "on_h", "on_l", "A"]].reset_index(drop=True)
Zd["d_up_atr"] = (Zd.on_h - Zd.op) / Zd.A; Zd["d_dn_atr"] = (Zd.op - Zd.on_l) / Zd.A
Zd.to_parquet(f"{H}/data/a_days.parquet", index=False)
log("A days (premarket ≥ 30 min, open inside the overnight range)", len(Zd))

S = pd.read_parquet(f"{RO}/entry_clock_v1/data/signals.parquet", columns=["family", "group", "src", "ticker", "d", "row_b", "row1", "o1", "c1"])
Xr = Z.set_index("row")[["op", "on_h", "pm_n"]]
S = S.join(Xr, on="row1", how="inner")
S = S[(S.pm_n >= 30) & S.on_h.between(-1e17, 1e17)].copy()
f1 = S.o1.to_numpy() / S.op.to_numpy()                          # basis via the open (both are the RTH open of b+1)
S["on_h_B"] = S.on_h.to_numpy() * f1
S = S[["family", "group", "src", "ticker", "d", "row_b", "row1", "o1", "on_h_B"]].reset_index(drop=True)
S.to_parquet(f"{H}/data/b_signals.parquet", index=False)
meta = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "A_days": int(len(Zd)), "A_by_year": Zd.d.str[:4].value_counts().sort_index().to_dict(), "B_signals": int(len(S)),
        "B_on_h_above_open_%": round(100 * float((S.on_h_B > S.o1).mean()), 1)}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1)
print(json.dumps(meta, indent=1)); log("done")
