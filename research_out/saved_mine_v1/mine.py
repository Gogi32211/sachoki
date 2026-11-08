"""⛏📁 Saved-structures miner (2026-11-08, user: "Cveni struqturebi romlebic SenaxulebSia … sauketeso kombinaciebi gamovarciot").
Building blocks = every ⭐ favourite in analytics_lake/saved/favourites.json:
  situation S*  → rows where ALL its observable words hold (word@lag = the word on bar t-lag of the same chain; words.mask)
  combination C* → rows of its code (engine.rows_for(terms)); its words are only the description
Combinations mined: singles · all pairs and triples on the same bar (A ∧ B [∧ C]) · ordered sequences "A in the last 1-10 bars, then B now".
Measured like the ⛏ bar miner: Book60 A (excess vs date × band × ATR quintile), day-mean ± day-cluster CI, on a SELECTION window and
again on a CHECK window the ranking never saw. Extra checks on the top list: median, years with the sign, top-20 tickers removed,
Fama-MacBeth with dip-profile controls (dd60 / ret60 / RSI / band / ATR). Descriptive — a candidate only goes on via candidate-audit
→ sealed study. usage: backend/.venv/bin/python research_out/saved_mine_v1/mine.py [20y|2021]"""
import os, sys, json, time, itertools
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store, rows_for
from analytics import words as W
from analytics.bar_miner import MODES
from stats2 import fmb, dummies

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
MODE = sys.argv[1] if len(sys.argv) > 1 else "20y"; MIN_N, MIN_DAYS, SEQ = 300, 100, 10
st = Store.get(); days = st.days; (s_lo, s_hi), (c_lo, _) = MODES[MODE]
dlo = int(np.searchsorted(days, s_lo)); dmid = int(np.searchsorted(days, s_hi, side="right") - 1); dcut = int(np.searchsorted(days, c_lo))
A_all = np.asarray(st.Akind["book60"], np.float64); M_all = np.asarray(st.Mkind["book60"])
E = np.flatnonzero(np.asarray(st.elig) & np.isfinite(A_all) & (M_all >= 0)).astype(np.int64)
dd = np.asarray(st.day[E]).astype(np.int64); E = E[dd >= dlo]; dd = dd[dd >= dlo]
win = np.full(len(E), -1, np.int8); win[dd <= dmid - 61] = 0; win[dd >= dcut] = 1           # purge the 60-bar horizon at the seam
A = A_all[E]; tid = np.asarray(st.tid); TE = tid[E]; YR = np.array([int(x[:4]) for x in days])[dd]
log("mode", MODE, "rows", len(E), "select", int((win == 0).sum()), "check", int((win == 1).sum()))
FAV = json.load(open("/Volumes/QUANT_RESEARCH/source_data/analytics_lake/saved/favourites.json"))
blocks = {}
for f in FAV:
    if f["kind"] == "situation":
        m = np.ones(len(E), bool)
        for w in f["words"]:
            L = int(w.get("lag") or 0); r_ = E - L; ok = r_ >= 0; ok[ok] &= tid[r_[ok]] == TE[ok]
            mm = np.zeros(len(E), bool); mm[ok] = W.mask(w["id"], r_[ok]); m &= mm
    else:
        R = rows_for(st, f["terms"], days[dlo]); m = np.isin(E, R)
    lab = " ∧ ".join(f"{w.get('emoji', '')}{w['id']}" + (f"@{w['lag']}" if w.get("lag") else "") for w in f.get("words") or [])
    blocks[f["id"]] = {"m": m, "label": lab if f["kind"] == "situation" else f"code[{len(f['terms'])} terms] ({lab[:60]}…)", "kind": f["kind"]}
    log(f["id"], int(m.sum()), "rows", blocks[f["id"]]["label"][:90])
# recent(A) = A happened on this chain in the last 1..SEQ bars (for sequences)
pos = np.full(st.N, -1, np.int64); pos[E] = np.arange(len(E))


def recent(m):
    out = np.zeros(len(E), bool); src = E[m]
    for k in range(1, SEQ + 1):
        tgt = pos[np.clip(src + k, 0, st.N - 1)]; ok = (tgt >= 0) & (src + k < st.N)
        ok[ok] &= tid[np.clip(src + k, 0, st.N - 1)][ok] == tid[src][ok]; out[tgt[ok]] = True
    return out


REC = {k: recent(b["m"]) for k, b in blocks.items()}
ids = list(blocks)


def cell(m, w):
    mm = m & (win == w)
    if mm.sum() < 2:
        return None
    a = A[mm]; d = dd[mm]; u, inv = np.unique(d, return_inverse=True); s = np.bincount(inv, a) / np.bincount(inv); n = len(s)
    se = s.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan
    return {"n": int(mm.sum()), "days": int(n), "mean": round(float(s.mean()), 3), "lo": round(float(s.mean() - 1.96 * se), 3),
            "hi": round(float(s.mean() + 1.96 * se), 3), "median": round(float(np.median(a)), 3), "tickers": int(len(np.unique(TE[mm])))}


rows = []
def add(name, kind, m):
    s = cell(m, 0)
    if not s or s["n"] < MIN_N or s["days"] < MIN_DAYS:
        return
    rows.append({"combo": name, "kind": kind, "sel": s, "chk": cell(m, 1), "m": m})


for k in ids:
    add(k, "single", blocks[k]["m"])
for a, b in itertools.combinations(ids, 2):
    add(f"{a} ∧ {b}", "pair", blocks[a]["m"] & blocks[b]["m"])
for a, b, c in itertools.combinations(ids, 3):
    m = blocks[a]["m"] & blocks[b]["m"]
    if m.sum() >= MIN_N:
        add(f"{a} ∧ {b} ∧ {c}", "triple", m & blocks[c]["m"])
for a, b in itertools.permutations(ids, 2):
    add(f"{a} → {b}", "sequence", REC[a] & blocks[b]["m"])
log("combinations measured", len(rows), "(singles/pairs/triples/sequences passing n ≥ 300, ≥ 100 days)")
tested = len(rows)
R = sorted(rows, key=lambda r: -r["sel"]["mean"])
# extra checks for the top 25 by selection (and the bottom 10 = veto candidates)
C = None
def extra(r):
    global C
    m = r["m"]; out = {}
    yr = pd.Series(A[m]).groupby(YR[m]).mean(); out["years_pos"] = f"{int((yr > 0).sum())}/{len(yr)}"
    tops = pd.Series(A[m & (win >= 0)]).groupby(TE[m & (win >= 0)]).sum().sort_values(ascending=False).head(20).index
    k_ = m & (win >= 0) & ~np.isin(TE, tops); out["top20_out"] = round(float(A[k_].mean()), 3)
    return out


fm_idx = None
def fmb_b(r):
    global fm_idx, Cm
    if fm_idx is None:
        rng = np.random.default_rng(20261124); fm_idx = np.flatnonzero(rng.random(len(E)) < 0.10)
        Cm = None
    m = r["m"]; ix = np.union1d(fm_idx, np.flatnonzero(m)); 
    Cx = np.hstack([dummies(np.asarray(st.dense_arr(nm))[E[ix]]) for nm in ("P:dd60", "P:ret60", "P:rsi", "C:band", "C:atrq")])
    f, _, _ = fmb(A[ix], dd[ix], m[ix].astype(np.float32), Cx, win[ix] >= 0, min_rows=50, lag=60,
                  windows={"select": (dlo, dmid), "check": (dcut, int(dd.max()))})
    return {"all": f.get("all"), "check": f.get("check")}


out = []
for r in R[:25] + R[-10:]:
    e = extra(r); e["fmb"] = fmb_b(r)
    out.append({"combo": r["combo"], "kind": r["kind"], "sel": r["sel"], "chk": r["chk"], **e})
    c = r["chk"] or {}
    log(f"{r['combo']:28s} {r['kind']:8s} SEL {r['sel']['mean']:+.2f} (med {r['sel']['median']:+.2f}, n {r['sel']['n']}, d {r['sel']['days']})  "
        f"CHK {c.get('mean', float('nan')):+.2f} [{c.get('lo', float('nan')):+.2f},{c.get('hi', float('nan')):+.2f}] med {c.get('median', float('nan')):+.2f} n {c.get('n')}  "
        f"yrs {e['years_pos']} top20-out {e['top20_out']:+.2f}  FMB chk b {(e['fmb']['check'] or {}).get('b')} t {(e['fmb']['check'] or {}).get('nw_t')}")
# how much of the selection rank survives: rank correlation select vs check over everything measured
sel_m = np.array([r["sel"]["mean"] for r in R]); chk_m = np.array([(r["chk"] or {}).get("mean", np.nan) for r in R]); ok = np.isfinite(chk_m)
rho = pd.Series(sel_m[ok]).corr(pd.Series(chk_m[ok]), method="spearman")
log("tested", tested, "| select→check rank ρ", round(float(rho), 3), "| top-25 by select: mean CHK", round(float(np.nanmean(chk_m[:25])), 3), "vs all", round(float(np.nanmean(chk_m)), 3))
json.dump({"mode": MODE, "windows": {"select": [s_lo, s_hi], "check": [c_lo, None]}, "blocks": {k: {"label": b["label"], "kind": b["kind"], "rows": int(b["m"].sum())} for k, b in blocks.items()},
           "tested": tested, "rank_rho_select_check": round(float(rho), 3), "top_and_bottom": out,
           "all": [{"combo": r["combo"], "kind": r["kind"], "sel": r["sel"], "chk": r["chk"]} for r in R]},
          open(f"{H}/RESULT_{MODE}.json", "w"), ensure_ascii=False, indent=1, default=str)
log("done")
