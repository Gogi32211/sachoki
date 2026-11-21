"""ZONE_PCROSS_TZL — DESCRIPTIVE composition (no outcomes): which TZ code (t_sig/z_sig) and L code (l_sig) is the P89 candle,
by its order k = 1, 2, 3, 4+ inside a daily zone (zones.py). User 2026-11-21 after AMD Feb-Apr 2026
(P89 #1 02-09 T2·L12, #2 02-24 T1G·L3, #3 04-01 T2G·L12, #4 04-02 T6·L12 → UP 04-08).
P89 = the app's sig_p89 (studio_analytics_hist.duckdb ≤ 2021 + data/studio_analytics.duckdb ≥ 2022, both READ_ONLY).
Zone lifetime = bars t0−19 .. end−1 (end = break bar, or tm + 60); k counted from t0−19.
Base = every P89 bar of the same universe anywhere (in or out of zones). lift = share in the cell / share in the base.
Universes: liquid-500 (point-in-time top-500 close × avg_vol_20d, close ≥ 8, $vol ≥ 3M) and all Book21-eligible.
usage: backend/.venv/bin/python research_out/zone_1m_anatomy/pcross_tzl.py"""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21  # noqa: E402
c = duckdb.connect()
c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker sym, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, nullif(l_sig,'') lsig, sig_p89 p89"
X = c.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'
                     QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
                   UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'
                     QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1)""").fetchdf()
print("db bars", len(X), flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; sym = bk.B["sym"].to_numpy()
rr = bk.rows_of("sym", X.sym.to_numpy(), X.d.to_numpy()); k_ = rr >= 0
CODE = np.full(n, None, object); LS = np.full(n, None, object); P89 = np.zeros(n, bool); HAS = np.zeros(n, bool)
CODE[rr[k_]] = X.code.to_numpy()[k_]; LS[rr[k_]] = X.lsig.to_numpy()[k_]; P89[rr[k_]] = X.p89.fillna(0).to_numpy()[k_] == 1; HAS[rr[k_]] = True
print("matched to Book21", int(k_.sum()), "of", len(X), "· Book21 rows with DB", int(HAS.sum()), "of", n, flush=True)
R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
    from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
    where close >= 8 and close*avg_vol_20d >= 3e6""").df()
R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
EL = bk.ok
Z = pd.read_parquet(f"{H}/data/zones.parquet", columns=["zid", "t0", "tm", "bk", "lab"])
end = np.where(Z.bk > 0, Z.bk, Z.tm + 60); st = Z.t0.to_numpy() - 19; ln = np.maximum(end - st, 0)
j = np.repeat(st, ln) + (np.arange(ln.sum()) - np.repeat(np.cumsum(ln) - ln, ln)); z = np.repeat(np.arange(len(Z)), ln)
ok = (j < n) & HAS[np.minimum(j, n - 1)]; j, z = j[ok], z[ok]
zz = pd.DataFrame({"z": z, "j": j, "p89": P89[j]})
zz["k"] = zz.groupby("z").p89.cumsum()
ev = zz[zz.p89].copy(); jj = ev.j.to_numpy()
ev["code"] = CODE[jj]; ev["lsig"] = LS[jj]; ev["l5"] = L5[jj]; ev["el"] = EL[jj]; ev["kk"] = np.where(ev.k >= 4, "4+", ev.k.astype(str))
ev["prev"] = CODE[jj - 1]; ev["d"] = D[jj]; ev["after_tm"] = jj >= Z.tm.to_numpy()[ev.z.to_numpy()]
ev = ev.drop_duplicates("j")          # a bar can sit in two consecutive zones' windows; count it once (first zone)
q = ev[(sym[ev.j] == "AMD") & (ev.d >= "2026-02-01") & (ev.d <= "2026-04-08")]
amd = q[["d", "k", "code", "lsig"]].to_dict("records"); print("AMD", amd, flush=True)
out = {"AMD": amd, "tables": {}}
pd.set_option("display.width", 250)
for uni in ("liquid500", "all"):
    um = EL & (L5 if uni == "liquid500" else True)
    base_j = np.flatnonzero(P89 & um)
    e = ev[ev.el & (ev.l5 if uni == "liquid500" else True)]
    res = {"n_base_P89": len(base_j), "n_zone_P89": len(e), "by_k_n": e.kk.value_counts().sort_index().to_dict()}
    for col, arr in (("code", CODE), ("lsig", LS), ("prev", None)):
        bs = pd.Series(arr[base_j] if arr is not None else CODE[base_j - 1]).fillna("—").value_counts(normalize=True)
        T = pd.DataFrame({"base%": (bs * 100).round(1)})
        for kk in ("1", "2", "3", "4+"):
            s = e[e.kk == kk][col].fillna("—").value_counts(normalize=True)
            T[f"k{kk}%"] = (s * 100).round(1); T[f"k{kk}_lift"] = (s / bs).round(2)
        T = T[T["base%"] >= 1.0].fillna(0).sort_values("base%", ascending=False)
        res[col] = T.reset_index().rename(columns={"index": col}).to_dict("records")
        print(f"\n=== {uni} · {col} (P89 bars: base {len(base_j):,}, in-zone by k {res['by_k_n']})"); print(T.to_string())
    out["tables"][uni] = res
json.dump(out, open(f"{H}/PCROSS_TZL.json", "w"), indent=1, default=str)
