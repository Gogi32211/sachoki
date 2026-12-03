"""BASE_RETEST_V1 · step 2 — causal base / break / retest detector (PLAN.md). No outcomes are read here.
usage: detect.py [workers] [--only SYM,SYM]  → data/events.parquet (+ data/universe.parquet)"""
import os, sys, time, json
import numpy as np, pandas as pd
from multiprocessing import Pool

H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import bases_frozen as BS                                                    # noqa: E402

STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
CFG = BS.TF_CFG["1d"]; K = CFG["k"]; STEP = CFG["hist_step"]; MIN_LEN = CFG["min_len"]
TRACK, RECLAIM_MAX, RETEST_PCT, AWAY_ATR, EP_GAP = 60, 20, 0.03, 1.5, 5
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)


def _overlap(a, b):
    ov = min(a["t"], b["t"]) - max(a["s"], b["s"])
    return ov >= 0.5 * min(a["t"] - a["s"], b["t"] - b["s"])


SCALES = {"L": CFG, "S": {**CFG, "max_len": 120}}         # L = the app's Bases; S = boxes of ≤ 120 bars (the user's NTAP Feb-Apr box)
FAM_BARS = 60


def walk(o, h, l, c, v, atr, av, dates, cfg=CFG):
    """one chain, bar by bar; returns a list of event dicts with the chain-local bar index `i`."""
    n = len(c); ev = []
    if n < MIN_LEN + 5:
        return ev
    pl = BS._pivots(l, K, False); ph = BS._pivots(h, K, True)
    g = pd.DataFrame({"date": dates, "avg_vol_20d": av})
    grp = None; trk = []; broken = []; nfam = 0
    for i in range(n):
        # 1) breaks at bar i against the group known as of bar i−1
        if grp is not None and not grp["done"] and 1 <= i - grp["last_t"] <= STEP:
            b = grp["rep"]; tol = b["tol"]
            if c[i] > b["ceil"] + tol or c[i] < b["floor"] - tol:
                up = c[i] > b["ceil"] + tol; grp["done"] = True; grp["brk"] = i; grp["fam_seq"] += 1; broken.append(grp)
                ev.append(_ev("OUTER_BREAK" if up else "DOWN_BREAK", i, b["ceil"] if up else b["floor"], grp, o, h, l, c, v, av))
                if up:
                    trk.append(dict(kind="O", i0=i, L=b["ceil"], a=b["atr"], tol=tol, away=False, neps=0, last=-99, fail=None, rec=False, grp=grp))
            elif grp["inner"] is not None and not grp["inner_done"] and c[i] > grp["inner"]["hi"] + tol:
                L = grp["inner"]["hi"]
                ev.append(_ev("INNER_BREAK", i, L, grp, o, h, l, c, v, av)); grp["inner_done"] = True
                trk.append(dict(kind="I", i0=i, L=L, a=b["atr"], tol=tol, away=False, neps=0, last=-99, fail=None, rec=False, grp=grp))
        # 2) post-break trackers see bar i (bars after their break bar)
        keep = []
        for T in trk:
            if i <= T["i0"]:
                keep.append(T); continue
            if i - T.get("r0", T["i0"]) > TRACK:
                continue
            L, tol = T["L"], T["tol"]; p = "O_" if T["kind"] == "O" else "I_"
            if T["fail"] is None:
                if c[i] < L - tol:
                    T["fail"] = i; ev.append(_ev(p + "FAIL", i, L, T["grp"], o, h, l, c, v, av, T)); keep.append(T); continue
                if not T["away"]:
                    T["away"] = h[i] >= L + AWAY_ATR * T["a"]; keep.append(T); continue
                if l[i] <= L * (1 + RETEST_PCT) and c[i] > L:
                    if i - T["last"] > EP_GAP:
                        T["neps"] += 1
                        if T["neps"] <= 2:
                            ev.append(_ev(p + f"RETEST{T['neps']}", i, L, T["grp"], o, h, l, c, v, av, T))
                    T["last"] = i
                keep.append(T)
            else:
                if not T["rec"] and i - T["fail"] <= RECLAIM_MAX and c[i] > L + tol:
                    T["rec"] = True; ev.append(_ev(p + "RECLAIM", i, L, T["grp"], o, h, l, c, v, av, T))
                    T.update(fail=None, away=False, r0=i, last=-99)          # after a reclaim the retest count goes on (after_rec)
                    keep.append(T); continue
                if i - T["fail"] <= RECLAIM_MAX:
                    keep.append(T)
        trk = keep
        # 3) detection at bar i (uses bars ≤ i) — in force from bar i+1
        if i >= MIN_LEN - 1 and (i - (MIN_LEN - 1)) % STEP == 0:
            bt = BS._base_at(h, l, c, atr, pl, ph, i, cfg)
            if bt is not None:
                if grp is not None and not grp["done"] and _overlap(bt, grp["rep"]) and i - grp["last_t"] <= 3 * STEP:
                    if (bt["t"] - bt["s"]) > (grp["rep"]["t"] - grp["rep"]["s"]):
                        grp["rep"] = dict(bt)
                    grp["last_t"] = i
                else:
                    fam = next((q for q in reversed(broken) if i - q["brk"] <= FAM_BARS and _overlap(bt, q["rep"])), None)
                    if fam is None:
                        nfam += 1
                    grp = dict(rep=dict(bt), first_t=i, last_t=i, done=False, inner_done=False,
                               fam=fam["fam"] if fam else nfam, fam_seq=fam["fam_seq"] if fam else 0)
                rep = {**grp["rep"], "t": i}
                inner, r20 = BS._inner(h, l, rep, cfg)
                grp["inner"] = inner; grp["r20"] = r20; grp["rep_now"] = rep; grp["g"] = g
    return ev


def _ev(typ, i, L, grp, o, h, l, c, v, av, T=None):
    b = grp["rep_now"]; s, t = b["s"], b["t"]
    rng = h[i] - l[i]
    e = dict(type=typ, i=i, level=float(L), floor=float(b["floor"]), ceil=float(b["ceil"]), atr=float(b["atr"]),
             base_s=int(s), base_t=int(t), age=int(t - s + 1), height_pct=float((b["ceil"] / b["floor"] - 1) * 100),
             height_atr=float((b["ceil"] - b["floor"]) / b["atr"]), ft=int(b["ft"]), ct=int(b["ct"]), inside=float(b["inside"]),
             drift=float(b["drift"]), inner_ratio=float(grp["inner"]["ratio"]) if grp.get("inner") else np.nan,
             inner_bars=int(grp["inner"]["m"]) if grp.get("inner") else 0, recent_ratio=float(grp.get("r20", np.nan)),
             clv=float((c[i] - l[i]) / rng) if rng > 0 else 0.5, vol_x=float(v[i] / av[i]) if av[i] > 0 else np.nan,
             gap=float(o[i] / c[i - 1] - 1) if i > 0 and c[i - 1] > 0 else np.nan,
             past_pct=float(c[i] / L - 1), past_atr=float((c[i] - L) / b["atr"]),
             ret20=float(c[i] / c[i - 20] - 1) if i >= 20 and c[i - 20] > 0 else np.nan)
    exc = BS._excursions(h, l, c, b)
    e["shake_n"] = sum(1 for x in exc if x["dir"] == "down"); e["exc_up_n"] = sum(1 for x in exc if x["dir"] == "up")
    vm = float(np.nanmean(v[s:t + 1])); m = grp["inner"]["m"] if grp.get("inner") else CFG["inner_min"]
    e["vol_dry"] = float(np.nanmean(v[t + 1 - m:t + 1]) / vm) if vm > 0 else np.nan
    vmap = BS._vol_map(b, grp["g"], h, l, c, v)
    e["absorb_eps"] = int(vmap.get("absorb_eps", 0)); e["supply_eps"] = int(vmap.get("supply_eps", 0)); e["spike_eps"] = int(vmap.get("spike_eps", 0))
    e["fam"] = int(grp["fam"]); e["fam_seq"] = int(grp["fam_seq"])
    if T is not None:
        e["brk_i"] = int(T["i0"]); e["since_brk"] = int(i - T["i0"]); e["depth"] = float(l[i] / L - 1); e["ret_ep"] = int(T["neps"])
        e["after_rec"] = bool(T["rec"])
    else:
        e["brk_i"] = int(i); e["since_brk"] = 0; e["depth"] = np.nan; e["ret_ep"] = 0; e["after_rec"] = False
    return e


def _chain(args):
    tkr, base, arr = args
    try:
        ev = []
        for sc, cf in SCALES.items():
            for e in walk(*arr, cfg=cf):
                e["scale"] = sc; ev.append(e)
    except Exception as ex:                                                  # never silently: report the chain
        return tkr, base, None, repr(ex)
    return tkr, base, ev, None


def load():
    B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "series", "d", "open", "high", "low", "close", "volume", "atr_14", "avg_vol_20d"])
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True)              # = HBook / Book21 row order
    return B


def universe(B):
    dv = (B.close * B.avg_vol_20d).where(B.close >= 5)
    r = dv.groupby(B.d).rank(ascending=False, method="first")
    return (r <= 500).to_numpy(), (r <= 1000).to_numpy()


if __name__ == "__main__":
    W = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 6
    only = sys.argv[sys.argv.index("--only") + 1].split(",") if "--only" in sys.argv else None
    B = load(); log("frame", len(B), B.d.min(), B.d.max())
    L500, L1000 = universe(B); log("L1000 rows", int(L1000.sum()))
    tk = B.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(B)]
    in1000 = pd.Series(L1000).groupby(tk).any()
    jobs = []
    for a, z in zip(st, en):
        t = tk[a]
        if only is not None:
            if not set(B.sym.iloc[a:z].unique()) & set(only) and t not in only:
                continue
        elif not in1000.get(t, False):
            continue
        sl = slice(a, z)
        atr = B.atr_14.to_numpy(float)[sl]; atr = np.where(np.isfinite(atr) & (atr > 0), atr, np.nan)
        jobs.append((t, int(a), (B.open.to_numpy(float)[sl], B.high.to_numpy(float)[sl], B.low.to_numpy(float)[sl], B.close.to_numpy(float)[sl],
                                 B.volume.to_numpy(float)[sl], atr, B.avg_vol_20d.to_numpy(float)[sl], B.d.to_numpy()[sl])))
    PART = os.path.join(H, "data", "parts_only" if only else "parts"); os.makedirs(PART, exist_ok=True)
    done = set()
    for f in sorted(os.listdir(PART)):                                       # resumable: chains already written are skipped
        if f.endswith(".parquet"):
            done |= set(pd.read_parquet(os.path.join(PART, f), columns=["chain"]).chain.unique())
        elif f.endswith(".done"):
            done |= set(open(os.path.join(PART, f)).read().split())
    jobs = [j for j in jobs if j[0] not in done]
    log("chains", len(jobs), "to do (already done", len(done), ") workers", W)
    buf, errs, nfin, npart = [], [], 0, len([f for f in os.listdir(PART) if f.endswith(".parquet")])
    names_done = []
    def flush():
        global_np = len([f for f in os.listdir(PART) if f.endswith(".parquet")])
        if buf:
            pd.concat(buf, ignore_index=True).to_parquet(os.path.join(PART, f"part_{global_np:04d}.parquet"), index=False)
        open(os.path.join(PART, f"part_{global_np:04d}.done"), "w").write(" ".join(names_done))
        buf.clear(); names_done.clear()
    with Pool(W) as P:
        for k, (t, base, ev, err) in enumerate(P.imap_unordered(_chain, jobs, chunksize=4)):
            names_done.append(t)
            if err:
                errs.append((t, err))
            elif ev:
                df = pd.DataFrame(ev)
                for c_ in ("i", "brk_i", "base_s", "base_t"):
                    df[c_] = df[c_].astype(np.int64) + base
                df = df.rename(columns={"i": "row", "brk_i": "brk_row", "base_s": "base_s_row", "base_t": "base_t_row"})
                df["chain"] = t; buf.append(df)
            if (k + 1) % 250 == 0:
                flush(); log("done", k + 1, "/", len(jobs))
        flush()
    E = pd.concat([pd.read_parquet(os.path.join(PART, f)) for f in sorted(os.listdir(PART)) if f.endswith(".parquet")], ignore_index=True)
    E["ticker"] = tk[E.row]; E["sym"] = B.sym.to_numpy()[E.row]; E["series"] = B.series.to_numpy()[E.row]; E["d"] = B.d.to_numpy()[E.row].astype(str)
    E["L500"] = L500[E.row]; E["L1000"] = L1000[E.row]; E["close"] = B.close.to_numpy()[E.row]
    o = B.open.to_numpy(float); c = B.close.to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        seam = np.zeros(len(B), bool); seam[1:] = (np.abs(np.log(np.where((o[1:] > 0) & (c[:-1] > 0), o[1:] / c[:-1], 1.0))) >= np.log(3)) & (tk[1:] == tk[:-1])
    cs = np.r_[0, np.cumsum(seam)]
    E["seam"] = (cs[E.row.to_numpy() + 1] - cs[E.base_s_row.to_numpy()]) > 0
    ends = np.repeat(en, en - st); E["right_edge"] = E.row.to_numpy() + 61 >= ends[E.row.to_numpy()]
    out = os.path.join(H, "data", "events_only.parquet" if only else "events.parquet")
    E.to_parquet(out, index=False)
    log("events", len(E), E.type.value_counts().to_dict(), "errors", len(errs), errs[:5])
    json.dump({"chains": len(jobs), "events": int(len(E)), "errors": errs[:50], "frame_last": str(B.d.max())[:10], "secs": round(time.time() - t0)},
              open(os.path.join(H, "data", "detect_meta.json" if not only else "detect_meta_only.json"), "w"), indent=1)
