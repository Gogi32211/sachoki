"""GAINERS_PRE_V1 part 2 — the same question on the APP DB (studio_analytics `bars`, every ticker incl. sub-$5 / thin names, which the
analytics lake leaves without marks: 26 of the 28 12-10 gainers are J1+ junk rows there). DESCRIPTIVE.
Signals = every 0/1 sig_* / flag column + the T / Z / L code, vol_bucket and wyc_phase on bar t−1 (and any of t−5..t−1 for today).
history 2022-01-03 … 2026-12-09: UP = close/prev ≥ +20 %, DN ≤ −20 %; lift vs all valid rows the same years, price-band weighted.
Dedupe: one row per (ticker, date), universe 'index' dropped (data-contract rule).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/gainers_pre_v1/scan_app.py"""
import os, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__))
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
con.execute("SET memory_limit='6GB'"); con.execute("SET threads TO 6")
cols = con.execute("SELECT column_name, data_type FROM duckdb_columns() WHERE table_name='bars'").fetchall()
skip = ("is_pivot", "next_pivot", "hit_", "drop_", "price_gt", "price_lt")          # pivot stamps = lookahead; hit/drop = outcomes
flags = [n for n, t in cols if t == "SMALLINT" and not n.startswith(skip) and n not in ("u_n", "dn_n", "ultra_score_v3")]
cats = ["t_sig", "z_sig", "l_sig", "vol_bucket", "wyc_phase"]
sel = ", ".join(["ticker", "date", "close", "volume"] + [f'CAST(coalesce("{f}", 0) > 0 AS TINYINT) AS "{f}"' for f in flags] + cats)
df = con.execute(f"""SELECT {sel} FROM bars WHERE universe <> 'index' AND date >= DATE '2021-11-01'
                     QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date""").df()
log("rows", len(df), "tickers", df.ticker.nunique(), "flags", len(flags))
tk = df.ticker.to_numpy(); same = np.r_[False, tk[1:] == tk[:-1]]
c = df.close.to_numpy(float); pc = np.where(same, np.r_[np.nan, c[:-1]], np.nan); ret = c / pc - 1
d = df.date.astype(str).to_numpy()
ok = same & (pc >= 0.05) & np.isfinite(ret) & (df.volume.to_numpy() > 0)
band = np.digitize(pc, [1, 5, 20]); BN = ["<$1", "$1-5", "$5-20", "≥$20"]
X = df[flags].to_numpy(np.int8)
for k in cats:                                                     # one-hot the categorical codes
    v = df[k].fillna("").astype(str).to_numpy()
    for code in pd.Series(v[v != ""]).value_counts().index[:60]:
        flags.append(f"{k}={code}"); X = np.c_[X, (v == code).astype(np.int8)]
log("signals incl. codes", len(flags))
P = np.r_[np.zeros((1, X.shape[1]), np.int8), X[:-1]]              # value on t−1 (valid where same)
hist = ok & (d >= "2022-01-03") & (d < "2026-12-10")
T = np.flatnonzero(ok & (d == "2026-12-10")); G = T[ret[T] >= 0.20]
idxH = np.flatnonzero(hist); U = idxH[ret[idxH] >= 0.20]; D = idxH[ret[idxH] <= -0.20]
log(f"history rows {len(idxH):,} · UP {len(U):,} ({len(U)/len(idxH)*100:.2f} %) · DN {len(D):,} · today gainers {len(G)} of {len(T)}")
def bc(i): return np.bincount(band[i], minlength=4).astype(float)
nU, nD, nH = bc(U), bc(D), bc(idxH)
rate = np.vstack([P[idxH[band[idxH] == b]].mean(axis=0) for b in range(4)])     # [band, signal] base rate
eU = nU @ rate; eD = nD @ rate
oU = P[U].sum(axis=0); oD = P[D].sum(axis=0); oH = P[idxH].sum(axis=0)
R = pd.DataFrame({"signal": flags, "fires": oH, "up": oU, "up_lift": oU / np.maximum(eU, 1e-9), "dn": oD, "dn_lift": oD / np.maximum(eD, 1e-9),
                  "precision_up_pct": oU / np.maximum(oH, 1) * 100})
R["dir_ratio"] = R.up_lift / R.dn_lift
# today: t−1 and any of t−5..t−1
g1 = P[G]; g5 = np.zeros_like(g1)
for k in range(1, 6):
    j = G - k + 1; okk = np.array([same[jj] and tk[jj - 1] == tk[g] for jj, g in zip(j, G)])
    g5 |= np.where(okk[:, None], P[j], 0).astype(np.int8)
R["today_t1"] = g1.sum(axis=0); R["today_t5"] = g5.sum(axis=0)
bT = bc(G); rT = np.vstack([P[T[(band[T] == b) & (ret[T] < 0.2)]].mean(axis=0) for b in range(4)])
R["today_exp_t1"] = bT @ rT
R.to_parquet(f"{H}/lift_app.parquet")
base = len(U) / len(idxH) * 100
pd.set_option("display.width", 250)
cols_ = ["signal", "fires", "up", "up_lift", "dn_lift", "dir_ratio", "precision_up_pct", "today_t1", "today_t5"]
print(f"\n== base P(+20 % next day) {base:.2f} % · P(−20 %) {len(D)/len(idxH)*100:.2f} %")
print("\n== today's 28: signals present on t−1 for ≥ 4 of them (expected = same-band non-gainers on 12-10)")
print(R[R.today_t1 >= 4].sort_values("today_t1", ascending=False)[cols_ + ["today_exp_t1"]].round(2).head(25).to_string(index=False))
f = R[R.up >= 300]
print("\n== history: top UP lift (≥ 300 UP events)"); print(f.sort_values("up_lift", ascending=False)[cols_].round(2).head(25).to_string(index=False))
print("\n== history: most DIRECTIONAL (up_lift ≥ 1.3, UP/DN ratio)"); print(f[f.up_lift >= 1.3].sort_values("dir_ratio", ascending=False)[cols_].round(2).head(20).to_string(index=False))
# per stock
print("\n== per stock: T/Z/L codes t−5 … t, and high-lift signals on t−1")
hi = set(R[(R.up >= 300) & (R.up_lift >= 2.5)].signal)
for g in G[np.argsort(-ret[G])]:
    seq = " ".join(f"{(df.t_sig.iat[i] or df.z_sig.iat[i] or '·')}" for i in range(g - 5, g + 1) if tk[i] == tk[g])
    on = [flags[j] for j in np.flatnonzero(P[g]) if flags[j] in hi]
    print(f"  {tk[g]:7} {ret[g]*100:+6.0f} %  ${pc[g]:<7.2f} codes {seq:<34} | t−1 high-lift: {', '.join(on[:6]) or '—'}")
log("done")
