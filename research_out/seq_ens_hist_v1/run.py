"""SEQ_ENS_HIST_V1 — the Superchart SEQ (⤴/⤵) and ENS chips out of sample on 2004-21 (SPEC.md, spec.json).
usage: backend/.venv/bin/python research_out/seq_ens_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); BE = "/Users/sachoki/Desktop/sachoki-desktop/backend"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, BE)
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                         # noqa: E402
import buyseq_context as BS                                                      # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; PDB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
LAYERS = ("c", "f", "sx", "bw", "gr", "q5", "vb"); SIGS = ("lh", "anyb"); DEPTHS = (2, 3, 4)
TBL = json.load(open(f"{BE}/buyseq_context.json"))["signals"]

bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, c = bk.o, bk.c
log("frame", n, "ok", int(bk.ok.sum()))

# ── tokens: live semantics = max(coalesce(col,'')) per ticker × date ─────────────────────────────────────────────
Q = """SELECT ticker, strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d, max(coalesce(z_sig,'')) zs, max(coalesce(t_sig,'')) ts,
       max(coalesce(l_sig,'')) l, max(coalesce(close_suffix,'')) sx, max(coalesce(bar_body_wick,'')) bw, max(coalesce(bar_gap_range,'')) gr,
       max(coalesce(bar_line5,'')) q5, max(coalesce(vol_bucket,'')) vb FROM bars WHERE {w} GROUP BY 1, 2"""
HX = duckdb.connect(HDB, read_only=True).execute(Q.format(w="date <= DATE '2021-12-31'")).fetchdf()
PX = duckdb.connect(PDB, read_only=True).execute(Q.format(w="date >= DATE '2022-01-01'")).fetchdf()
log("token rows hist", len(HX), "prod", len(PX))


def join(col_vals, keys, dates):
    """frame row for (key, date) on frame column col_vals; −1 where absent."""
    U_, inv = np.unique(np.r_[col_vals, keys], return_inverse=True); fc, qc = inv[:n], inv[n:]
    DAYS = np.unique(D); fd = np.searchsorted(DAYS, D); qd = np.searchsorted(DAYS, dates); okd = qd < len(DAYS)
    okd[okd] &= DAYS[qd[okd]] == dates[okd]
    FK = fc.astype(np.int64) * 20000 + fd; ORD = np.argsort(FK, kind="stable"); SK = FK[ORD]
    q = qc.astype(np.int64) * 20000 + np.minimum(qd, len(DAYS) - 1); pos = np.minimum(np.searchsorted(SK, q), n - 1)
    hit = okd & (SK[pos] == q); return np.where(hit, ORD[pos], -1)


fh = join(bk.B["series"].astype(str).to_numpy(), HX.ticker.astype(str).to_numpy(), HX.d.to_numpy())
fp = join(bk.B["sym"].astype(str).to_numpy(), PX.ticker.astype(str).to_numpy(), PX.d.to_numpy())
X = pd.concat([HX[fh >= 0].assign(i=fh[fh >= 0]), PX[fp >= 0].assign(i=fp[fp >= 0])], ignore_index=True).drop_duplicates("i")
log("token rows on frame", len(X), "hist hit", round(float((fh >= 0).mean()), 4), "prod hit", round(float((fp >= 0).mean()), 4)); del HX, PX
HAS = np.zeros(n, bool); HAS[X.i.to_numpy()] = True
zs, ts, l_ = (X[k].astype(str).to_numpy() for k in ("zs", "ts", "l"))
ctok = np.where(zs != "", zs, np.where(ts != "", np.char.add("-", ts.astype("U8")), "-")).astype(object)
TOK = {"c": ctok, "f": (ctok + l_.astype(object))}
for k in ("sx", "bw", "gr", "q5", "vb"):
    v = X[k].astype(str).to_numpy(); TOK[k] = np.where(v != "", v, "-").astype(object)
CODE, VOC = {}, {}
for L in LAYERS:
    cc, u = pd.factorize(TOK[L]); arr = np.full(n, -1, np.int64); arr[X.i.to_numpy()] = cc; CODE[L] = arr; VOC[L] = np.asarray(u, dtype=object)
REDL34 = np.zeros(n, bool); REDL34[X.i.to_numpy()] = l_ == "L34"; REDL34 &= c < o
del X, TOK, zs, ts, l_, ctok
log("vocab", {L: len(VOC[L]) for L in LAYERS}, "red-L34 bars", int(REDL34.sum()))

# ── rule tables as int keys: (sig, layer, depth) → sorted keys + rule rows ───────────────────────────────────────
RULES = []                      # rid → (sig, layer, seq, rule)
KT = {}                         # (sig, L, d) → (sorted keys, rids)
skipped = 0
VMAP = {L: {t: j for j, t in enumerate(VOC[L])} for L in LAYERS}
for sig in SIGS:
    for key, r in TBL[sig]["rules"].items():
        L, seq = key.split("|", 1); toks = seq.split(" "); d = len(toks)
        m = VMAP[L]
        if any(t not in m for t in toks):
            skipped += 1; continue
        base = len(VOC[L]) + 1; kv = 0
        for t in toks:
            kv = kv * base + m[t]
        RULES.append((sig, L, seq, r)); KT.setdefault((sig, L, d), []).append((kv, len(RULES) - 1))
KT = {k: (np.array([a for a, _ in v], np.int64)[np.argsort([a for a, _ in v])], np.array([b for _, b in v], np.int64)[np.argsort([a for a, _ in v])]) for k, v in KT.items()}
R_LIFT = np.array([r["lift"] for *_, r in RULES]); R_UP = np.array([r["up"] for *_, r in RULES])
R_DIRUP = np.array([r["dir"] == "up" for *_, r in RULES]); R_TAIL = np.array([r.get("kind") == "tail" for *_, r in RULES])
log("rules usable", len(RULES), "skipped (token never seen)", skipped)

# ── evaluation bars and chunked lookup ───────────────────────────────────────────────────────────────────────────
E = np.flatnonzero(bk.ok & np.isfinite(A2) & HAS)
CAND = [(s, L, d) for s in SIGS for L in LAYERS for d in DEPTHS]                 # lookup(): sig → layer → depth, strict >
SEQ_RID = np.full(n, -1, np.int64); ENS_NUP = np.full(n, -1, np.int16); ENS_NDN = np.full(n, -1, np.int16)
ENS_UPAVG = np.full(n, np.nan)


def rid_for(ix, sig, L, d):
    """rule id per bar for one (sig, layer, depth); −1 if no rule / sequence incomplete / signal inactive."""
    if (sig, L, d) not in KT:
        return np.full(len(ix), -1, np.int64)
    ok = np.ones(len(ix), bool); base = len(VOC[L]) + 1; kv = np.zeros(len(ix), np.int64)
    for k in range(d - 1, -1, -1):
        j = ix - k; jj = np.maximum(j, 0); cd = CODE[L][jj]
        ok &= (j >= 0) & (tk[jj] == tk[ix]) & (cd >= 0); kv = kv * base + np.maximum(cd, 0)
    if sig == "lh":
        ok &= REDL34[ix]
    ks, rs = KT[(sig, L, d)]; p = np.minimum(np.searchsorted(ks, kv), len(ks) - 1); hit = ok & (ks[p] == kv)
    return np.where(hit, rs[p], -1)


for s0 in range(0, len(E), 1_000_000):
    ix = E[s0:s0 + 1_000_000]
    M = np.stack([rid_for(ix, *cd) for cd in CAND], 1)                           # bars × 42 rule ids
    AL = np.where(M >= 0, np.abs(R_LIFT[np.maximum(M, 0)]), -1.0)
    w = AL.argmax(1); SEQ_RID[ix] = np.where(AL.max(1) >= 0, M[np.arange(len(ix)), w], -1)
    # ENS: per layer best over (depth outer, sig inner), strict >
    best = []
    for L in LAYERS:
        cols = [CAND.index((s, L, d)) for d in DEPTHS for s in SIGS]
        al = AL[:, cols]; wl = al.argmax(1); best.append(np.where(al.max(1) >= 0, M[:, cols][np.arange(len(ix)), wl], -1))
    B_ = np.stack(best, 1); has = B_ >= 0; nv = has.sum(1); bb = np.maximum(B_, 0)
    nup = (has & R_DIRUP[bb]).sum(1); lw = np.where(has, np.abs(R_LIFT[bb]), 0.0); wsum = lw.sum(1)
    upavg = (np.where(has, R_UP[bb], 0.0) * lw).sum(1) / np.where(wsum > 0, wsum, 1.0)
    ENS_NUP[ix] = np.where(nv >= 2, nup, -1); ENS_NDN[ix] = np.where(nv >= 2, nv - nup, -1); ENS_UPAVG[ix] = np.where(nv >= 2, upavg, np.nan)
    log("chunk", s0, "seq hits", int((SEQ_RID[ix] >= 0).sum()), "ens", int((nv >= 2).sum()))

# ── parity vs the live functions (fail-closed) ───────────────────────────────────────────────────────────────────
rng = np.random.default_rng(SPEC["seed"])
full4 = E[(E >= 3)]
full4 = full4[(tk[full4 - 3] == tk[full4]) & HAS[full4 - 1] & HAS[full4 - 2] & HAS[full4 - 3]]
samp = rng.choice(full4, 5000, replace=False); agree = 0; bad = []
for i in samp:
    layers = {L: [VOC[L][CODE[L][j]] for j in range(i - 3, i + 1)] for L in LAYERS}
    sigs = (["lh"] if REDL34[i] else []) + ["anyb"]
    hit = BS.lookup(layers, sigs); ens = BS.lookup_ensemble(layers, sigs)
    r = SEQ_RID[i]; mine = None if r < 0 else (RULES[r][0], RULES[r][2], BS.LAYER_NAMES[RULES[r][1]])
    live = None if hit is None else (hit["sig"], hit["seq"], hit["layer"])
    me = None if ENS_NUP[i] < 0 else (int(ENS_NUP[i]), int(ENS_NDN[i]), "up" if ENS_UPAVG[i] >= 50 else "down", round(float(ENS_UPAVG[i]), 1))
    le = None if ens is None else (ens["n_up"], ens["n_dn"], ens["dir"], ens["up_avg"])
    if mine == live and me == le:
        agree += 1
    elif len(bad) < 5:
        bad.append({"i": int(i), "mine": mine, "live": live, "mine_ens": me, "live_ens": le})
par = agree / len(samp); log("parity", par, bad[:3])
json.dump({"agree": par, "n": len(samp), "examples_bad": bad}, open(f"{H}/PARITY.json", "w"), indent=1, default=str)
assert par >= 0.999, "parity below 99.9 % — abort"

# ── arms ─────────────────────────────────────────────────────────────────────────────────────────────────────────
U = np.zeros(n, bool); U[E] = True
sr = np.maximum(SEQ_RID, 0); hasq = SEQ_RID >= 0
SEQ_UP = U & hasq & R_DIRUP[sr] & ~R_TAIL[sr]; SEQ_DN = U & hasq & ~R_DIRUP[sr] & ~R_TAIL[sr]; SEQ_TAIL = U & hasq & R_TAIL[sr]
hase = ENS_NUP >= 0; ENS_UP = U & hase & (ENS_UPAVG >= 50); ENS_DN = U & hase & (ENS_UPAVG < 50)
ENS_UNUP = ENS_UP & (ENS_NDN == 0) & (ENS_NUP >= 3); ENS_UNDN = ENS_DN & (ENS_NUP == 0) & (ENS_NDN >= 3)
SEQ_BRIGHT = SEQ_UP & (R_UP[sr] >= 60)
idx = np.arange(n); W = {w: bk.in_window(idx, *r) for w, r in (("MINE", WIN["MINE"]), ("VERIFY", WIN["VERIFY"]), ("HOLDOUT", WIN["HOLDOUT_descriptive_in_sample"]))}
MV = W["MINE"] | W["VERIFY"]; Y = D.astype("U4")
j20 = np.minimum(idx + 20, n - 1); UP20 = np.where((idx + 20 < bk.ends_of), (c[j20] > c).astype(float), np.nan)
mean = lambda m: float(np.nanmean(A2[m])) if m.any() else float("nan")


def contrast(xa, da, xb, db_, q, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng_ = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            ix_ = np.empty(N, np.int64); i_ = 0
            while i_ < N:
                s_ = rng_.integers(N); L_ = rng_.geometric(1 / mb); kk = min(L_, N - i_); ix_[i_:i_ + kk] = (s_ + np.arange(kk)) % N; i_ += kk
        else:
            ix_ = rng_.integers(0, N, N)
        out[b] = sa[ix_].sum() / max(wa[ix_].sum(), 1e-9) - sb[ix_].sum() / max(wb[ix_].sum(), 1e-9)
    return float(np.percentile(out, q))


res = {"spec": f"SPEC.md / spec.json seal {SEAL}", "parity": par, "coverage": {}, "tests": {}, "descriptive": {}}
for w in W:
    m = U & W[w]
    res["coverage"][w] = {"bars": int(m.sum()), "seq_up": round(float(SEQ_UP[m].mean()), 4), "seq_dn": round(float(SEQ_DN[m].mean()), 4),
                          "seq_tail": round(float(SEQ_TAIL[m].mean()), 4), "ens_up": round(float(ENS_UP[m].mean()), 4), "ens_dn": round(float(ENS_DN[m].mean()), 4)}
log("coverage", res["coverage"])
for nm, A_arm, B_arm in (("H1_SEQ", SEQ_UP, SEQ_DN), ("H2_ENS", ENS_UP, ENS_DN)):
    mi = mean(A_arm & W["MINE"]) - mean(B_arm & W["MINE"]); stop = not (mi >= 0.25)
    A_, B_ = A_arm & MV, B_arm & MV; dl = mean(A_) - mean(B_); ve = mean(A_arm & W["VERIFY"]) - mean(B_arm & W["VERIFY"])
    yy = (pd.Series(A2[A_]).groupby(Y[A_]).mean() - pd.Series(A2[B_]).groupby(Y[B_]).mean()).dropna()
    pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    bound = contrast(A2[A_], D[A_], A2[B_], D[B_], 100 * ALPHA); dbound = contrast(A2[A_], D[A_], A2[B_], D[B_], 100 * ALPHA, block=False)
    nd = len(np.unique(D[A_])); nt = len(np.unique(tk[A_]))
    ok = (not stop) and dl >= 0.5 and bound > 0 and mi > 0 and ve > 0 and int((yy > 0).sum()) >= 12 and share <= 0.25 and nd >= 200 and nt >= 100
    r = {"first_test_MINE": round(mi, 3), "STOP": bool(stop), "n_up_arm": int(A_.sum()), "n_down_arm": int(B_.sum()), "delta": round(dl, 3),
         "up_arm_A2": round(mean(A_), 3), "down_arm_A2": round(mean(B_), 3), "all_bars_A2": round(mean(U & MV), 3),
         "MINE": round(mi, 3), "VERIFY": round(ve, 3), "HOLDOUT_in_sample": round(mean(A_arm & W["HOLDOUT"]) - mean(B_arm & W["HOLDOUT"]), 3),
         "block_bound": round(bound, 3), "day_bound": round(dbound, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3),
         "days": nd, "tickers": nt, "yearly": {k: round(float(v), 2) for k, v in yy.items()},
         "own_metric_up20": {w: [round(100 * float(np.nanmean(UP20[A_arm & W[w]])), 1), round(100 * float(np.nanmean(UP20[B_arm & W[w]])), 1),
                                 round(100 * float(np.nanmean(UP20[U & W[w]])), 1)] for w in W},
         "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and dl >= 0.3 and dbound > 0) else "NULL")}
    res["tests"][nm] = r
    log(nm, r["verdict"], "Δ", r["delta"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT_in_sample"], "bound", r["block_bound"], "yrs", r["years_pos"], "up20", r["own_metric_up20"])

DS = res["descriptive"]
for nm, m in (("SEQ_up", SEQ_UP), ("SEQ_down", SEQ_DN), ("SEQ_tail", SEQ_TAIL), ("SEQ_bright_up60", SEQ_BRIGHT), ("ENS_up", ENS_UP), ("ENS_down", ENS_DN),
              ("ENS_unanimous_up", ENS_UNUP), ("ENS_unanimous_down", ENS_UNDN)):
    DS[nm] = {w: {"n": int((m & W[w]).sum()), "A2_minus_all": round(mean(m & W[w]) - mean(U & W[w]), 3), "up20": round(100 * float(np.nanmean(UP20[m & W[w]])), 1)} for w in W}
DS["price_bands_MV_SEQ_up_minus_down"] = {bl: [int((SEQ_UP & MV & (bk.band == b)).sum()), round(mean(SEQ_UP & MV & (bk.band == b)) - mean(SEQ_DN & MV & (bk.band == b)), 3)]
                                          for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
DS["price_bands_MV_ENS_up_minus_down"] = {bl: [int((ENS_UP & MV & (bk.band == b)).sum()), round(mean(ENS_UP & MV & (bk.band == b)) - mean(ENS_DN & MV & (bk.band == b)), 3)]
                                          for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
RL = np.array([L for _, L, _, _ in RULES], dtype=object)
DS["SEQ_by_winner_layer_MV_up_minus_down"] = {BS.LAYER_NAMES[L]: [int((SEQ_UP & MV & (RL[sr] == L)).sum()),
                                              round(mean(SEQ_UP & MV & (RL[sr] == L)) - mean(SEQ_DN & MV & (RL[sr] == L)), 3)] for L in LAYERS}
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json", res["verdict_summary"])
