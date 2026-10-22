"""TC_CONVERGENCE_V1 — part 1: the DESCRIPTIVE map (no forward return, no k).

Joins, on the liquid 1D spine the app scans (edge_replay frame, DV >= 3M), every signal the Superchart
CSV carries:
  * every 0/1 signal flag in `bars` (the SIG_* / D / W2 / PARA / CISD / ... columns of the CSV),
    minus the non-PIT pivot labels (is_pivot_*, next_pivot_*) and multi-valued state codes;
  * the display layers (SHAPE, L-BAL/UDN, L-VX, OVD, VOL7) exactly as signal_cooccurrence_map reads them;
  * the 107 book EDGE masks and the vol bucket;
  * the ⚖️ EVIDENCE count (ev_n >= 2, >= 4);
against the Webull/Trading Central layer from data/tc_signals.parquet:
  * DAILY: each TC token (quality suffix qN stripped) + group×direction aggregates;
  * WEEKLY: each weekly token, ACTIVE from its stamp bar (week's last trading day) through the next
    4 bars, i.e. "the last completed week printed X" — PIT, known at the stamp bar's close.

Measures per (our mark A, TC mark B):
  same-bar lift  P(A∧B) / (P(A)P(B))
  TC-before lift P(B in t-3..t-1 | A) / P(B in t-3..t-1)
  TC-after  lift P(B in t+1..t+3 | A) / P(B in t+1..t+3)
and a per-mark convergence index  align = log2( lift(A, TC any↑) / lift(A, TC any↓) ).

Also writes the marks matrix (plus close/atr/E_any) used by the sealed outcome test (run.py).
"""
import os, sys, re, json, time
import numpy as np, pandas as pd, duckdb

R = "/Users/sachoki/Desktop/sachoki-desktop"
sys.path.insert(0, f"{R}/backend")
OUT = "/Users/sachoki/MASSIVE_DATA/TC_CONVERGENCE_V1"
os.makedirs(OUT, exist_ok=True)
t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
MIN_EVENTS = 200
LAG = 3

import edge_replay as E
import signal_cooccurrence_map as SCM
import tc_events as TC
from studio.paths import DATA_DIR, db_path
from studio.db import UNIVERSE_PRIORITY_SQL as UPRI

# ── spine ──────────────────────────────────────────────────────────────────────────────────────
grp, as_of = E._frame(60, 3_000_000.0)
g0 = next(iter(grp.values()))
edge_cols = [c for c in g0.columns if c.startswith("E_")]
parts = []
for tk, g in grp.items():
    p = g[["date"] + edge_cols + (["vol_bucket"] if "vol_bucket" in g else [])].copy()
    p["ticker"] = tk
    parts.append(p)
spine = pd.concat(parts, ignore_index=True)
del parts, grp
E._CACHE.clear()
spine["date"] = spine["date"].astype(str).str[:10]
spine = spine.sort_values(["ticker", "date"], kind="mergesort").reset_index(drop=True)
n = len(spine)
log(f"spine {n:,} bars · {spine.ticker.nunique():,} tickers · {len(edge_cols)} edges · {spine.date.min()}..{spine.date.max()} as_of {as_of}")

ours: dict[str, np.ndarray] = {}
for c in edge_cols:
    ours[f"EDGE:{c[2:]}"] = spine[c].fillna(False).to_numpy(bool)
E_any = np.zeros(n, bool)
for c in edge_cols:
    E_any |= spine[c].fillna(False).to_numpy(bool)
if "vol_bucket" in spine:
    for lab in ("B", "VB", "W"):
        ours[f"VOLB:{lab}"] = (spine["vol_bucket"].astype(str) == lab).to_numpy()
key = spine[["ticker", "date"]].copy()
spine = spine[["ticker", "date"]]

con = duckdb.connect()
con.register("k", key)
# ── bars flags (the CSV's signal columns) ──
bcon = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
desc = bcon.execute("DESCRIBE bars").fetchall()
EXCL = re.compile(r"^(is_pivot_|next_pivot_|w2_state$|pb_stop_cause$|id$)")
flag_cols = [r[0] for r in desc if r[1] == "SMALLINT" and not EXCL.match(r[0])]
sel = ", ".join(f"COALESCE({c},0) > 0 AS \"{c}\"" for c in flag_cols)
bcon.register("k", key)
B = bcon.execute(f"""
    WITH b AS (SELECT ticker, CAST(date AS VARCHAR)[:10] AS d, close, atr_14, {sel} FROM bars WHERE universe <> 'index'
               QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UPRI}) = 1)
    SELECT k.ticker, k.date, b.* EXCLUDE (ticker, d) FROM k LEFT JOIN b ON b.ticker = k.ticker AND b.d = k.date
    ORDER BY k.ticker, k.date""").fetchdf()
bcon.close()
assert (B.ticker.to_numpy() == key.ticker.to_numpy()).all() and (B.date.to_numpy() == key.date.to_numpy()).all()
close = B["close"].to_numpy(float)
atr = B["atr_14"].to_numpy(float)
for c in flag_cols:
    ours[f"CSV:{c}"] = B[c].fillna(False).to_numpy(bool)
del B
log(f"bars flags: {len(flag_cols)} columns joined")

# ── display layers ──
for label, fname, exprs in SCM.LAYERS:
    path = os.path.join(DATA_DIR, fname)
    if not os.path.exists(path):
        log(f"  ! {label} missing"); continue
    have = SCM._cols(con, path)
    usable = {m: e for m, e in exprs.items() if all(t in have for t in SCM._tokens(e))}
    s_ = ", ".join(f"({e}) AS \"{m}\"" for m, e in usable.items())
    df = con.execute(f"""SELECT k.ticker, k.date, {s_} FROM k LEFT JOIN read_parquet('{path}') p
        ON p.ticker = k.ticker AND CAST(p.date AS VARCHAR)[:10] = k.date ORDER BY k.ticker, k.date""").fetchdf()
    for m in usable:
        ours[m] = df[m].fillna(False).to_numpy(bool)
    log(f"  {label}: {len(usable)} marks")
# ── evidence ──
ev = con.execute(f"""SELECT k.ticker, k.date, p.ev_n FROM k LEFT JOIN read_parquet('{R}/data/evidence.parquet') p
    ON p.ticker = k.ticker AND CAST(p.date AS VARCHAR)[:10] = k.date ORDER BY k.ticker, k.date""").fetchdf().ev_n.to_numpy(float)
ours["EV:>=2"] = ev >= 2
ours["EV:>=4"] = ev >= 4

# ── TC ──
tcdf = con.execute(f"""SELECT k.ticker, k.date, p.tc_bull, p.tc_bear, p.tc_bull_w, p.tc_bear_w FROM k
    LEFT JOIN read_parquet('{R}/data/tc_signals.parquet') p ON p.ticker = k.ticker AND p.date = k.date
    ORDER BY k.ticker, k.date""").fetchdf()
con.close()
strip = lambda s: re.sub(r"q\d+$", "", s)
GRP = {strip(k): v for k, v in TC.GROUP.items()}
GSH = {"indicator": "ind", "candle": "cdl", "classic": "cls"}
tk = key.ticker.to_numpy()
blk = np.r_[True, tk[1:] != tk[:-1]]
bid = np.cumsum(blk) - 1


def shift(x, k):
    """x at t-k (k>0) or t+|k| (k<0), within ticker; False outside."""
    y = np.zeros_like(x)
    if k > 0:
        y[k:] = x[:-k]; ok = np.r_[np.zeros(k, bool), bid[k:] == bid[:-k]]
    else:
        k = -k; y[:-k] = x[k:]; ok = np.r_[bid[:-k] == bid[k:], np.zeros(k, bool)]
    return y & ok


tcm: dict[str, np.ndarray] = {}
for col, pre, weekly in (("tc_bull", "TC", False), ("tc_bear", "TC", False), ("tc_bull_w", "TCW", True), ("tc_bear_w", "TCW", True)):
    s = tcdf[col].fillna("").to_numpy(object)
    rows = {}
    for i, v in enumerate(s):
        if v:
            for t in v.split():
                rows.setdefault(strip(t), []).append(i)
    for tok, ix in rows.items():
        m = np.zeros(n, bool); m[ix] = True
        if weekly:
            act = m.copy()
            for k_ in range(1, 5):
                act |= shift(m, k_)
            m = act
        tcm[f"{pre}:{tok}"] = m
    d = "↑" if "bull" in col else "↓"
    anym = np.zeros(n, bool); gm = {g: np.zeros(n, bool) for g in GSH.values()}
    for tok in rows:
        anym |= tcm[f"{pre}:{tok}"]
        g = GSH.get(GRP.get(tok, "indicator"), "ind")
        gm[g] |= tcm[f"{pre}:{tok}"]
    tcm[f"{pre}:any{d}"] = anym
    for g, m in gm.items():
        tcm[f"{pre}:{g}{d}"] = m
del tcdf
log(f"TC marks: {len(tcm)} (daily + weekly-active)")

# ── save the matrix for the outcome test ──
mat = pd.DataFrame({"ticker": key.ticker.to_numpy(), "date": key.date.to_numpy(), "close": close, "atr": atr, "E_any": E_any,
                    "ev_n": ev, **{k: v for k, v in tcm.items() if k.endswith(("any↑", "any↓"))}})
mat.to_parquet(f"{OUT}/spine_tc.parquet", index=False)

# ── co-occurrence (chunked) ──
ON = [k for k, v in ours.items()]
TN = [k for k, v in tcm.items()]
O = np.column_stack([ours[k] for k in ON]); del ours
T = np.column_stack([tcm[k] for k in TN]); del tcm
cO = O.sum(0); cT = T.sum(0)
Tb = np.zeros_like(T); Ta = np.zeros_like(T)
for k_ in range(1, LAG + 1):
    for j in range(T.shape[1]):
        Tb[:, j] |= shift(T[:, j], k_)
        Ta[:, j] |= shift(T[:, j], -k_)
pb = Tb.mean(0); pa = Ta.mean(0); pT = cT / n


def cross(A, Bm):
    out = np.zeros((A.shape[1], Bm.shape[1]), np.float64)
    for s0 in range(0, n, 250_000):
        out += A[s0:s0 + 250_000].astype(np.float32).T @ Bm[s0:s0 + 250_000].astype(np.float32)
    return out


I0 = cross(O, T); Ib = cross(O, Tb); Ia = cross(O, Ta)
log("cross products done")
rows = []
for i, a in enumerate(ON):
    for j, b in enumerate(TN):
        if cO[i] < MIN_EVENTS or cT[j] < MIN_EVENTS:
            continue
        both = I0[i, j]
        rows.append(dict(ours=a, tc=b, n_ours=int(cO[i]), n_tc=int(cT[j]), both=int(both),
                         lift=round(both / (cO[i] * pT[j]), 3),
                         jaccard=round(both / (cO[i] + cT[j] - both), 4) if both else 0.0,
                         lift_tc_before=round(Ib[i, j] / (cO[i] * pb[j]), 3) if pb[j] else np.nan,
                         lift_tc_after=round(Ia[i, j] / (cO[i] * pa[j]), 3) if pa[j] else np.nan))
L = pd.DataFrame(rows)
L.to_csv(f"{OUT}/lift_ours_x_tc.csv", index=False)
pd.DataFrame(dict(mark=ON + TN, n=np.r_[cO, cT], base=np.round(np.r_[cO, cT] / n, 5))).to_csv(f"{OUT}/base_rates.csv", index=False)

# ── convergence index per our mark ──
def lift_of(a, b, col="lift"):
    s = L[(L.ours == a) & (L.tc == b)][col]
    return float(s.iloc[0]) if len(s) else np.nan


BULL_RE = re.compile(r"(_up$|_up_|bull|buy|spring|sos|long|3up|price_gt|^CSV:sig_t\d|^CSV:sig_t1g|^CSV:sig_t2g|rsi_ge_70|^EDGE:|UDN.:U$|UDN.:U\+$|jump_up|SHIFT_up|be_up|bo_up|bx_up|vbo_up)", re.I)
BEAR_RE = re.compile(r"(_dn$|_dn_|bear|sell|upthrust|short|sow|3dn|price_lt|^CSV:sig_z\d|^CSV:sig_z1g|^CSV:sig_z2g|rsi_le_35|UDN.:D$|UDN.:D\+$|jump_dn|SHIFT_dn|be_dn|bo_dn|bx_dn)", re.I)
cv = []
for i, a in enumerate(ON):
    if cO[i] < MIN_EVENTS:
        continue
    r = dict(ours=a, n=int(cO[i]), tag="bull" if BULL_RE.search(a) else "bear" if BEAR_RE.search(a) else "")
    for pre in ("TC", "TCW"):
        for col, suf in (("lift", ""), ("lift_tc_before", "_before"), ("lift_tc_after", "_after")):
            lu, ld = lift_of(a, f"{pre}:any↑", col), lift_of(a, f"{pre}:any↓", col)
            r[f"{pre}{suf}_up"] = lu; r[f"{pre}{suf}_dn"] = ld
            r[f"{pre}{suf}_align"] = round(float(np.log2(lu / ld)), 3) if lu > 0 and ld > 0 else np.nan
    cv.append(r)
CV = pd.DataFrame(cv)
CV.to_csv(f"{OUT}/convergence_by_mark.csv", index=False)
json.dump(dict(spine_rows=int(n), tickers=int(key.ticker.nunique()), window=[key.date.min(), key.date.max()], as_of=str(as_of),
               ours=len(ON), tc=len(TN), lag=LAG, min_events=MIN_EVENTS,
               note="DESCRIPTIVE ONLY — no forward return read; spends no multiplicity budget"),
          open(f"{OUT}/MAP_SPEC.json", "w"), indent=1)
log(f"saved -> {OUT}  ({len(ON)} our marks × {len(TN)} TC marks, {len(L):,} pairs)")
