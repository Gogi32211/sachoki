"""CTX9 + winner / loser profiles (descriptive, 2026-11-08). The 9-token CTX set (LD LDS LDC LDP LRC LRP SQB BCT SVS) plus the features
seen on 3 risers (PICS / KPTI / GSHD) and 3 fallers (SCTX / ZSQR / EMBC) in 2026. Count of profile features present → % up / down in
10 bars (R_h10: next open → close of bar 10), lake eligible rows (≥ $8, ≥ $3M), 2021-07 → 2025-12 (the profile was NOT seen there)
and 2026 separately (the 6 examples are in it = in-sample)."""
import sys, os
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd
from analytics.engine import Store
from analytics import paths
st = Store.get(); N = st.N; day = np.asarray(st.day); days = st.days
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h10", "A_h10", "matured_h10"])
R = O.R_h10.to_numpy(float); A = O.A_h10.to_numpy(float); ok = np.asarray(st.elig) & np.isfinite(R) & O.matured_h10.notna().to_numpy() & (O.matured_h10.fillna("9999").astype(str).to_numpy() <= "2026-11-07")
print("R_h10 scale check (median |R|):", round(float(np.nanmedian(np.abs(R[ok]))), 4))
def atom(n):
    m = np.zeros(N, bool); m[np.asarray(st.atom_rows(n))] = True; return m
def dense(n, vals):
    a = np.asarray(st.dense_arr(n)); return np.isin(a, vals)
CTX9 = np.ones(N, bool)
for t in ("LD", "LDS", "LDC", "LDP", "LRC", "LRP", "SQB", "BCT", "SVS"):
    CTX9 &= atom("CTX:" + t)
first = days[day[np.flatnonzero(CTX9)].min()]
WIN = {"დიდი ვარდნა 20 დ. (q1)": dense("P:ret20", [0]), "RSI დაბალი (q1-2)": dense("P:rsi", [0, 1]), "20 დ. დიაპაზონის ძირთან": dense("P:pos20", [0, 1]),
       "EMA20-ის ქვემოთ": dense("P:e20", [0, 1]), "T1": atom("sig_t1"), "▽△ rev": atom("T|▽△|v=rev"), "Edge სიგნალი": atom("v4:x_edges_any"),
       "MTF conf 2": atom("v4:x_mtf_conf_2"), "ACC L_RECOVER": atom("T|523|acc L_RECOVER"), "PHYS C1": atom("PHYS:C1")}
LOS = {"ამოსვლა (ret5 ან ret20 q4-5)": dense("P:ret5", [3, 4]) | dense("P:ret20", [3, 4]), "RSI შუა / მაღალი (q3-5)": dense("P:rsi", [2, 3, 4]),
       "20 დ. დიაპაზონის შუა / ზედა": dense("P:pos20", [2, 3, 4]), "მოცულობის სპაიკი (VB / 5×)": atom("vol_bucket:VB") | atom("sig_vol_5x"),
       "ზედა ფითილი (U)": atom("wick_suffix:U"), "VOL7 M6": atom("v4:vol7_m6"), "BUY 40-59": atom("T|BUY|buy40-59"), "🧩LS ≤ 10": atom("T|🧩LS|🧩LS ≤10"),
       "TZ2": atom("sig_tz2"), "CA": atom("sig_ca")}
WS = sum(v.astype(np.int8) for v in WIN.values()); LS = sum(v.astype(np.int8) for v in LOS.values())
d = np.array(days)[day]; P1 = ok & (d >= "2021-07-01") & (d <= "2025-12-31"); P2 = ok & (d >= "2026-01-01")
print("CTX9 first date", first, "| CTX9 rows 2021-07..2025:", int((CTX9 & P1).sum()), "| 2026:", int((CTX9 & P2).sum()))
def row(name, m):
    out = []
    for P in (P1, P2):
        mm = m & P; n = int(mm.sum())
        out.append(f"n {n:6d} ↑ {100*(R[mm] > 0).mean():5.1f}% ↓ {100*(R[mm] < 0).mean():5.1f}% mean {100*np.nanmean(R[mm]):+6.2f}% med {100*np.nanmedian(R[mm]):+6.2f}% vs mkt {100*np.nanmean(A[mm]):+6.2f}" if n >= 20 else f"n {n:6d}")
    print(f"{name:38s} | 2021-25: {out[0]} || 2026: {out[1]}")
print("\n=== baselines")
row("ყველა ბარი", np.ones(N, bool)); row("CTX9 ყველა", CTX9)
print("\n=== 📈 BUY: CTX9 + 'კარგი' ნიშნების რაოდენობა (10-დან)")
for k in range(0, 9):
    row(f"CTX9 ∧ კარგი ≥ {k}", CTX9 & (WS >= k))
print("   ცალ-ცალკე (CTX9-ის შიგნით):")
for nm, m in WIN.items():
    row("  + " + nm, CTX9 & m)
print("\n=== 📉 SELL: CTX9 + 'ცუდი' ნიშნების რაოდენობა (10-დან)")
for k in range(0, 9):
    row(f"CTX9 ∧ ცუდი ≥ {k}", CTX9 & (LS >= k))
print("   ცალ-ცალკე (CTX9-ის შიგნით):")
for nm, m in LOS.items():
    row("  + " + nm, CTX9 & m)
print("\n=== იგივე ნიშნები CTX9-ის გარეშე (ყველა ბარი) — ამატებს თუ არა CTX9 რამეს")
for k in (5, 6, 7):
    row(f"კარგი ≥ {k} (CTX9-ის გარეშე)", WS >= k); row(f"ცუდი ≥ {k} (CTX9-ის გარეშე)", LS >= k)
