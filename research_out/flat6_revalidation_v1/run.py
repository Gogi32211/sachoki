"""FLAT6_REVALIDATION_V1 — sealed spec; VERIFY read once; the book's own engine."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); os.chdir(f"{R}/backend"); os.environ.setdefault("SACHOKI_BARS_ONLY", "0")
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
import edge_replay as ER
FAMS = {"Zone-Retest": "E_zoneretest", "Washout": "E_washout", "RTB-Base": "E_rtb_base", "P55": "E_p55", "QZ-Capit-Rev": "E_qzcapit", "Parabola": "E_parabola"}
grp, as_of = ER._frame(60, 3_000_000); log("frame", len(grp), "as_of", as_of)
KW = dict(mode="trail", stop=0.10, target=0.25, trail=0.25, maxh=60, slip=None, atr_k=12.0)
for _tk, _g in grp.items():
    if "EDGE_CTRL_ATR10" not in _g.columns:
        _m = np.zeros(len(_g), dtype=bool); _e = np.where(_g["close"].to_numpy() >= 21)[0]
        if len(_e): _m[_e[ER._ctrl_phase(_tk, 10) % len(_e)::10]] = True
        _g["EDGE_CTRL_ATR10"] = _m
ctra = ER._pathsim(grp, "EDGE_CTRL_ATR10", **KW); log("control trades", len(ctra))
cuts = np.nanquantile(ctra["atrp"].to_numpy(float), [0.2, 0.4, 0.6, 0.8]); cq = np.digitize(ctra["atrp"].to_numpy(float), cuts)
cc = (ctra["ret"] * 100).groupby([pd.to_datetime(ctra["date_in"]).dt.date.to_numpy(), cq]); ctr_cell = cc.median().where(cc.size() >= ER.MIN_CTRL_ATR).dropna()
rng = np.random.default_rng(1023); Q = 0.05 / 6 / 2 * 100
ctra["d"] = pd.to_datetime(ctra["date_in"]).dt.strftime("%Y-%m-%d"); ctra["q"] = cq
cell_mean = (ctra["ret"] * 100).groupby([ctra.d, ctra.q]).mean(); cell_med = (ctra["ret"] * 100).groupby([ctra.d, ctra.q]).median(); cell_n = ctra.groupby([ctra.d, ctra.q]).size()
cell_mean = cell_mean.where(cell_n >= ER.MIN_CTRL_ATR).dropna(); cell_med = cell_med.where(cell_n >= ER.MIN_CTRL_ATR).dropna()
def stats(tr):
    q = np.digitize(tr["atrp"].to_numpy(float), cuts); key = pd.MultiIndex.from_arrays([tr.d.to_numpy(), q])
    r = tr["ret"].to_numpy() * 100; cm = cell_mean.reindex(key).to_numpy(); cd = cell_med.reindex(key).to_numpy(); ok = ~np.isnan(cm)
    dm = r[ok] - cm[ok]; dd = r[ok] - cd[ok]; days = tr.d.to_numpy()[ok]; u, ix = np.unique(days, return_inverse=True)
    ys = np.bincount(ix, weights=dm); ns = np.bincount(ix); I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1)
    day_med = pd.Series(dd).groupby(ix).median().to_numpy()
    return {"n": int(len(r)), "raw_mean": r.mean(), "raw_median": np.median(r), "win%": (r > 0).mean() * 100, "PF": r[r > 0].sum() / max(-r[r < 0].sum(), 1e-9),
            "ctrl_mean": cm[ok].mean(), "ctrl_median": cd[ok].mean(), "edge_mean_vs_mean": dm.mean(), "lo": np.percentile(bs, Q), "hi": np.percentile(bs, 100 - Q),
            "book_day_med_edge": float(np.median(day_med)), "book_day_win%": float((day_med > 0).mean() * 100), "days": int(len(u))}
rows = []; allt = []
for name, col in FAMS.items():
    tr = ER._pathsim(grp, col, **KW); tr["d"] = pd.to_datetime(tr["date_in"]).dt.strftime("%Y-%m-%d"); tr["family"] = name; allt.append(tr[["family", "ticker", "d", "ret", "atrp"]])
    for win, m in (("VERIFY 2024-26", tr.d >= "2024-01-01"), ("context 2021-23", tr.d < "2024-01-01")):
        t = tr[m]
        if len(t) < 30: continue
        st = stats(t); st.update(family=name, window=win); st["PASS_mean"] = bool(st["lo"] > 0) if win.startswith("VERIFY") else None; rows.append(st)
    log(name, "done")
pd.concat(allt).to_parquet(f"{H}/trades.parquet", index=False); ctra[["ticker", "d", "ret", "atrp", "q"]].to_parquet(f"{H}/control.parquet", index=False)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 280); print(T.round(2).to_string(index=False))
print("VERIFY PASS (mean-vs-mean ATR-matched):", int(T[T.window.str.startswith("VERIFY")].PASS_mean.sum()), "/ 6")
