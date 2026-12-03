"""BASE_RETEST_V1 · step 3 — descriptive atlas on MINE 2004-01-02 … 2012-12-31 ONLY (PLAN.md). No VERIFY / HOLDOUT outcome
is computed: the Book is built with last = 2012-12-31 and every event is purged-assigned with in_window(MINE).
usage: atlas.py → ATLAS.json + ATLAS.md"""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(RO, "protocol_v2")); sys.path.insert(0, os.path.join(ROOT, "backend"))
from book2 import Book21                                                     # noqa: E402

LO, HI = "2004-01-02", "2012-12-31"
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)

E = pd.read_parquet(os.path.join(H, "data", "events.parquet"))
bk = Book21(first="2003-06-02", last=HI)
assert (bk.tk[E.row.to_numpy()] == E.ticker.to_numpy()).all() and (bk.D[E.row.to_numpy()].astype(str) == E.d.to_numpy()).all(), "frame rows differ"
M2 = bk.market_excess(); R2 = bk.R2; A2 = bk.A2
r = E.row.to_numpy()
# EMA angle + turn (PLAN.md, user 2026-12-03): slope over 10 bars in ATR per bar, angle in degrees, signed bars since the sign flip
from numba import njit


@njit(cache=False)
def _ema_turn(c, atr, first, span, k):
    n = len(c); a = 2.0 / (span + 1.0); e = np.full(n, np.nan); ang = np.full(n, np.nan); run = np.zeros(n)
    for i in range(n):
        if first[i] or not np.isfinite(e[i - 1]):
            e[i] = c[i]
        else:
            e[i] = a * c[i] + (1 - a) * e[i - 1]
    cs = 0; sgn = 0.0
    for i in range(n):
        if first[i]:
            cs = i; sgn = 0.0; run[i] = 0.0
        if i - cs >= k and atr[i] > 0:
            s = (e[i] - e[i - k]) / (k * atr[i]); ang[i] = np.degrees(np.arctan(s))
            sg = 1.0 if s > 0 else -1.0
            if sg == sgn:
                run[i] = run[i - 1] + sg
            else:
                run[i] = sg; sgn = sg
    return ang, run


_c = bk.B.close.to_numpy(float); _atr = bk.B.atr_14.to_numpy(float); _first = np.r_[True, bk.tk[1:] != bk.tk[:-1]]
for span in (20, 50, 200):
    ang, run = _ema_turn(_c, _atr, _first, span, 10)
    E[f"ang{span}"] = ang[r]; E[f"turn{span}"] = run[r]
    E[f"ang{span}_brk"] = ang[E.brk_row.to_numpy()]; E[f"turn{span}_brk"] = run[E.brk_row.to_numpy()]
del _c, _atr
E["R2"] = R2[r]; E["M2"] = M2[r]; E["A2"] = A2[r]
E["mine"] = bk.ok[r] & bk.in_window(r, LO, HI) & np.isfinite(E.R2.to_numpy()) & np.isfinite(E.M2.to_numpy())
E["band"] = np.where(E.close >= 89, "≥89", np.where(E.close >= 21, "21-89", "<21"))
E = E[E.mine & E.L1000 & ~E.seam & ~E.right_edge].copy()
# L / S duplicates count once (same chain, day, type, level)
E["lv"] = E.level.round(4)
E = E.sort_values("scale").drop_duplicates(["ticker", "d", "type", "lv"], keep="first")
log("MINE events (L1000, no seam, deduped)", len(E), E.type.value_counts().to_dict())


def stats(x: pd.DataFrame) -> dict:
    if len(x) < 30:
        return {"n": int(len(x))}
    yr = x.groupby(x.d.str[:4]).M2.mean()
    return {"n": int(len(x)), "days": int(x.d.nunique()), "tickers": int(x.ticker.nunique()),
            "raw_mean": round(float(x.R2.mean()), 2), "raw_med": round(float(x.R2.median()), 2), "win": round(float((x.R2 > 0).mean() * 100), 1),
            "M2": round(float(x.M2.mean()), 2), "M2_med": round(float(x.M2.median()), 2), "A2": round(float(x.A2.mean()), 2),
            "M2_daymean": round(float(x.groupby("d").M2.mean().mean()), 2),
            "years_pos": f"{int((yr > 0).sum())}/{len(yr)}", "years": {k: round(float(v), 2) for k, v in yr.items()},
            "bands": {b: round(float(g.M2.mean()), 2) for b, g in x.groupby("band") if len(g) >= 30},
            "L500": round(float(x[x.L500].M2.mean()), 2) if x.L500.sum() >= 30 else None}


OUT = {"window": [LO, HI], "n_events": int(len(E)), "types": {}, "timing": {}, "features": {}, "context": {}}
inner = E.type.str.startswith("I")                       # inner breaks come BEFORE the family's first outer break (fam_seq 0)
P = E[(inner & (E.fam_seq == 0)) | (~inner & (E.fam_seq == 1))]
for ty in ["OUTER_BREAK", "O_RETEST1", "O_RETEST2", "O_FAIL", "O_RECLAIM", "INNER_BREAK", "I_RETEST1", "I_RETEST2", "I_FAIL", "I_RECLAIM"]:
    OUT["types"][ty] = stats(P[P.type == ty])
    for sc in ("L", "S"):
        OUT["types"][f"{ty}·{sc}"] = stats(P[(P.type == ty) & (P.scale == sc)])
OUT["types"]["O_RETEST1·after_rec"] = stats(P[(P.type == "O_RETEST1") & P.after_rec])
OUT["types"]["O_RETEST1·first"] = stats(P[(P.type == "O_RETEST1") & ~P.after_rec])
OUT["types"]["OUTER_BREAK·re-break(fam_seq≥2)"] = stats(E[(E.type == "OUTER_BREAK") & (E.fam_seq >= 2)])
# timing: the same breaks — which entry of the family does better (families that reached a retest)
fam_key = ["ticker", "scale", "fam"]
br = P[P.type == "OUTER_BREAK"].set_index(fam_key)
rt = P[(P.type == "O_RETEST1") & ~P.after_rec].set_index(fam_key)
both = br.index.intersection(rt.index)
OUT["timing"]["breaks_that_got_a_retest"] = {"break_entry": stats(br.loc[both].reset_index()), "retest_entry": stats(rt.loc[both].reset_index())}
nore = br.index.difference(rt.index)
OUT["timing"]["breaks_without_retest"] = stats(br.loc[nore].reset_index())
# features within O_RETEST1 (first retests): terciles cut on these MINE events
R1 = P[(P.type == "O_RETEST1")].copy()
FEATS = ["age", "height_pct", "height_atr", "ft", "ct", "inside", "drift", "recent_ratio", "vol_dry", "since_brk", "depth", "clv", "vol_x",
         "past_pct", "ret20", "gap", "ang20", "ang50", "ang200", "turn20", "turn50", "turn200", "ang50_brk", "turn50_brk"]
for f in FEATS:
    x = R1[np.isfinite(R1[f])]
    if x[f].nunique() < 3:
        continue
    q = np.unique(np.quantile(x[f], [1 / 3, 2 / 3]))
    lab = np.digitize(x[f], q)
    OUT["features"][f] = {"cuts": [round(float(v), 3) for v in q],
                          "bands": {str(int(b)): {"n": int((lab == b).sum()), "M2": round(float(x.M2[lab == b].mean()), 2),
                                                  "med": round(float(x.M2[lab == b].median()), 2)} for b in np.unique(lab)}}
for span in (20, 50, 200):                                          # rising / falling / fresh turn (|turn| ≤ 10 bars)
    tr = R1[f"turn{span}"]
    lab = np.where(tr <= -11, "falling", np.where(tr < 0, "fresh down-turn", np.where(tr <= 10, "fresh up-turn", "rising")))
    OUT["features"][f"turn{span}_state"] = {k: {"n": int((lab == k).sum()), "M2": round(float(R1.M2[lab == k].mean()), 2),
                                                "med": round(float(R1.M2[lab == k].median()), 2)} for k in pd.unique(lab) if (lab == k).sum() >= 30}
for f, cuts in {"shake_n": [0, 1], "exc_up_n": [0, 1], "absorb_eps": [0, 1], "supply_eps": [0, 1], "inner_bars": [0, 1], "scale": None, "after_rec": None, "band": None}.items():
    col = R1[f] if cuts is None else np.where(R1[f] >= 1, "≥1", "0")
    OUT["features"][f] = {str(k): {"n": int((col == k).sum()), "M2": round(float(R1.M2[col == k].mean()), 2), "med": round(float(R1.M2[col == k].median()), 2)}
                          for k in pd.unique(col) if (col == k).sum() >= 30}
# Superchart context on the retest bar (Analytics lake, joined on raw symbol + day)
try:
    from analytics.engine import Store
    from analytics import paths
    st = Store.get()
    LB = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d"])
    LB["d"] = LB.d.astype(str)
    pos = pd.Series(np.arange(len(LB)), index=pd.MultiIndex.from_arrays([LB.ticker.astype(str).to_numpy(), LB.d.to_numpy()]))
    pos = pos[~pos.index.duplicated()]
    lr = pos.reindex(pd.MultiIndex.from_arrays([R1.sym.astype(str).to_numpy(), R1.d.to_numpy()])).to_numpy()
    OUT["context"]["lake_match"] = round(float(np.isfinite(lr).mean()), 3)
    R1 = R1[np.isfinite(lr)].copy(); lr = lr[np.isfinite(lr)].astype(np.int64)
    def has(atom):
        m = np.zeros(st.N, bool)
        if atom in st.idx:
            m[st.atom_rows(atom)] = True
        return m[lr]
    atoms = {**{f"TZ {c.upper()}": f"sig_{c}" for c in ("z1g", "z2g", "z1", "z2", "z3", "z4", "z5", "z6", "z9", "z10", "t1g", "t2g", "t1", "t2", "t3", "t4", "t5", "t6", "t9", "t10")},
             "L34": "l_sig:L34", "L46": "l_sig:L46", "L5": "l_sig:L5", "CONSO": "combo_sig:CONSO",
             "🏆1-5": "T|🏆 RS დღე|🏆1-5", "🏆6-20": "T|🏆 RS დღე|🏆6-20", "🏆21-60": "T|🏆 RS დღე|🏆21-60", "🏆61+": "T|🏆 RS დღე|🏆61+",
             "ev0-1": None, "ev2": "⚖️:ev2", "ev3": "⚖️:ev3", "ev4": "⚖️:ev4", "ev5+": "⚖️:ev5+"}
    for k, a in atoms.items():
        m = (has("⚖️:ev0") | has("⚖️:ev1")) if a is None else has(a)
        if m.sum() >= 30:
            OUT["context"][k] = {"n": int(m.sum()), "M2": round(float(R1.M2[m].mean()), 2), "rest": round(float(R1.M2[~m].mean()), 2),
                                 "med": round(float(R1.M2[m].median()), 2)}
    rs = np.asarray(st.dense_arr("C:rs"))[lr]; spy = np.asarray(st.dense_arr("C:spy"))[lr]
    OUT["context"]["RS intact"] = {"n": int((rs == 1).sum()), "M2": round(float(R1.M2[rs == 1].mean()), 2), "rest": round(float(R1.M2[rs != 1].mean()), 2)}
    for v_, nm in enumerate(["SPY↑ quiet", "SPY↑ volatile", "SPY↓ quiet", "SPY↓ volatile"]):
        m = spy == v_
        if m.sum() >= 30:
            OUT["context"][nm] = {"n": int(m.sum()), "M2": round(float(R1.M2[m].mean()), 2), "med": round(float(R1.M2[m].median()), 2)}
except Exception as ex:
    OUT["context"]["error"] = repr(ex)
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(os.path.join(H, "ATLAS.json"), "w"), indent=1, ensure_ascii=False, default=str)
log("written ATLAS.json")
for k, v in OUT["types"].items():
    if v.get("n", 0) >= 30:
        print(f"{k:34} n {v['n']:6} days {v['days']:5} tk {v['tickers']:5} raw {v['raw_mean']:+.2f}/{v['raw_med']:+.2f} win {v['win']} M2 {v['M2']:+.2f} med {v['M2_med']:+.2f} yrs {v['years_pos']} bands {v['bands']} L500 {v['L500']}")
print("timing", json.dumps({k: {kk: (vv.get("n"), vv.get("M2"), vv.get("M2_med")) for kk, vv in v.items()} if "break_entry" in v else (v.get("n"), v.get("M2"), v.get("M2_med")) for k, v in OUT["timing"].items()}, ensure_ascii=False))
for f, v in OUT["features"].items():
    print(f"{f:14}", json.dumps(v, ensure_ascii=False))
print("context", json.dumps(OUT["context"], ensure_ascii=False))
