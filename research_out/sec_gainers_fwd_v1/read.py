"""SEC_GAINERS_FWD_V1 — frozen read of the two SEC_GAINERS_DESC_V1 states (user 2026-12-11 "ki").
H1 (booster +): a gainer whose 8-K/6-K was knowable in session t fades LESS over t+1 open → t+5 close.
H2 (veto −):    a gainer that traded ≥ 3× its shares outstanding on t (rotation ≥ 3) fades MORE.
Per event: x = close[t+5] / open[t+1] − 1 (%), winsorised 1/99 on the read's event population;
M = x − the same-day mean x of the whole eligible universe (market-excess, v3);
PC = M − the mean M of BASE events (same universe, not in the arm) in the same cell year × raw band × gain bucket × ATR tercile
(cells with < 20 base events are dropped). Decision on mean PC with the stationary block bootstrap over event days.

Modes (repo root, one heavy job at a time):
  read.py <seal16> --transfer          first test: unseen +10-20 % days 2004-01-02 .. 2026-12-03 → TRANSFER.json (STOP = wrong sign)
  read.py <seal16> --dry LO HI         code check on a past window of ≥ +20 % gainers → DRY.json (no verdict)
  read.py <seal16> --interim           on/after 2028-01-03: events 2026-12-14 .. 2027-12-22 → INTERIM.json (SUPPORTED at α 0.005 or CONTINUE)
  read.py <seal16>                     on/after 2029-01-02: events 2026-12-14 .. 2028-12-22 → RESULT.json (final, α 0.022)"""
import hashlib, json, os, sys, time
from datetime import date
import numpy as np, pandas as pd, pyarrow.parquet as pq
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import logging; logging.disable(logging.WARNING)
from book2 import block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json"))
LAKE, OUT = SPEC["data"]["lake"], SPEC["data"]["sec_store"]
NEWS = {"8-K", "8-K/A", "6-K", "6-K/A"}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

if "--transfer" in sys.argv:
    MODE = "transfer"; LO, HI = SPEC["first_test"]["window"]; GLO, GHI, GB = 0.10, 0.20, [0.15]; ALPHA = 0.025
elif "--dry" in sys.argv:
    MODE = "dry"; i = sys.argv.index("--dry"); LO, HI = sys.argv[i + 1], sys.argv[i + 2]; GLO, GHI, GB = 0.20, 10.0, [0.4, 1.0]; ALPHA = 0.022
elif "--interim" in sys.argv:
    MODE = "interim"; R = SPEC["read"]["interim"]; LO, HI = R["events"]; GLO, GHI, GB = 0.20, 10.0, [0.4, 1.0]; ALPHA = R["alpha"]
    assert date.today() >= date.fromisoformat(R["date"]), f"interim read is not before {R['date']}"
else:
    MODE = "final"; R = SPEC["read"]["final"]; LO, HI = R["events"]; GLO, GHI, GB = 0.20, 10.0, [0.4, 1.0]; ALPHA = R["alpha"]
    assert date.today() >= date.fromisoformat(R["date"]), f"final read is not before {R['date']}"
    assert not os.path.exists(f"{H}/RESULT.json"), "the final read happens ONCE (RESULT.json exists)"


def sha16(p):
    return hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]


def main():
    code_now = {"read.py": sha16(f"{H}/read.py"), "sec_events.py": sha16(f"{ROOT}/backend/sec_events.py")}
    code_changed = {k: v for k, v in code_now.items() if v != SPEC["code"][k]}
    if code_changed:
        log("⚠ code changed since the seal (recorded in the output):", code_changed)
    T = pq.read_table(LAKE, columns=["ticker", "d", "open", "close", "volume", "atr_14"], read_dictionary=["ticker", "d"])
    tkc = T.column("ticker").combine_chunks(); tk = tkc.indices.to_numpy().astype("int64"); names = tkc.dictionary.to_pylist()
    dd = T.column("d").combine_chunks()
    day = pd.to_datetime(pd.Series(dd.dictionary.to_pylist())).values.astype("datetime64[D]").astype("int64")[dd.indices.to_numpy()]
    op = T.column("open").to_numpy().astype("float64"); cl = T.column("close").to_numpy().astype("float64")
    vo = T.column("volume").to_numpy().astype("float64"); atr = T.column("atr_14").to_numpy(zero_copy_only=False).astype("float64")
    del T
    D = pq.read_table(f"{OUT}/daily.parquet", columns=["ticker", "d", "cik", "raw_close", "rs_age", "news_t", "b424_age",
                                                      "pipe_age", "shares", "rot"]).to_pandas()
    n = len(day)
    assert len(D) == n and (D.d.values.astype("datetime64[D]").astype("int64") == day).all(), "daily not aligned to lake"
    smp = np.random.default_rng(1).integers(0, n, 2000)
    assert (D.ticker.astype(str).to_numpy()[smp] == np.array(names, dtype=object)[tk[smp]]).all(), "daily ticker ≠ lake ticker"
    last = int(day.max()); lo_d = np.datetime64(LO, "D").astype("int64"); hi_d = np.datetime64(HI, "D").astype("int64")
    if MODE in ("interim", "final"):
        assert last >= hi_d + 7, f"lake last day {np.datetime64(last, 'D')} too early for events to {HI} (+5 sessions)"
    log(f"rows {n:,} | lake last day {np.datetime64(last, 'D')} | mode {MODE} {LO}..{HI} gain [{GLO}, {GHI})")

    same_prev = np.r_[False, (tk[1:] == tk[:-1]) & (day[1:] > day[:-1])]

    def shift(a, k):
        out = np.full(n, np.nan); kk = abs(k); ok = np.ones(n - kk, bool)
        for i in range(kk):
            ok &= same_prev[1 + i: n - kk + 1 + i]
        if k > 0:
            out[:n - k][ok] = a[k:][ok]
        else:
            out[kk:][ok] = a[:n - kk][ok]
        return out

    pc = shift(cl, -1); pday = shift(day.astype(float), -1); o1, c5 = shift(op, 1), shift(cl, 5)
    raw = D.raw_close.to_numpy().astype("float64"); raw_pc = pc * np.where(cl > 0, raw / cl, np.nan)
    ret = cl / pc - 1; rs_age = D.rs_age.to_numpy()
    U = ((day >= lo_d) & (day <= hi_d) & np.isfinite(pc) & (day - pday <= 6) & (raw_pc >= 0.10) & (cl * vo >= 1e5)
         & ~((rs_age >= 0) & (rs_age <= 5)) & (pc > 0) & np.isfinite(o1) & np.isfinite(c5) & (o1 > 0))
    x_all = (c5 / o1 - 1) * 100
    # market: same-day mean of the eligible universe (winsorised 1/99 over the window)
    ui = np.nonzero(U)[0]; ulo, uhi = np.percentile(x_all[ui], [1, 99])
    um = pd.Series(np.clip(x_all[ui], ulo, uhi)).groupby(day[ui]).mean()
    G = U & (ret >= GLO) & ((ret < GHI) if GHI < 1 else (ret <= GHI))
    gi = np.nonzero(G)[0]
    elo, ehi = np.percentile(x_all[gi], [1, 99])
    yr = (day[gi].astype("datetime64[D]").astype("datetime64[Y]").astype(int) + 1970)
    band = np.digitize(raw_pc[gi], [1, 5, 20])
    atrp = shift(atr, -1)[gi] / pc[gi]
    g = pd.DataFrame({"i": gi, "day": day[gi], "yr": yr, "band": band, "tk": tk[gi], "ret": ret[gi], "atrp": atrp,
                      "x": np.clip(x_all[gi], elo, ehi), "xraw": x_all[gi]})
    g["M"] = g.x - g.day.map(um).to_numpy()
    g["gb"] = np.digitize(g.ret, GB)
    g["aq"] = g.groupby("band").atrp.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).fillna(1)
    g["cell"] = g.yr * 1000 + g.band * 100 + g.gb * 10 + g.aq
    g["d"] = g.day.values.astype("datetime64[D]").astype(str)
    cik = D.cik.to_numpy()[gi]; rot = D.rot.to_numpy().astype("float64")[gi]
    mcap_prev = D.shares.to_numpy().astype("float64")[gi] * pc[gi]
    rs = rs_age[gi]; b424 = D.b424_age.to_numpy()[gi]; pipe = D.pipe_age.to_numpy()[gi]
    news = D.news_t.to_numpy()[gi] > 0
    log(f"events {len(g):,} · days {g.day.nunique():,} · chains {g.tk.nunique():,} · mapped {np.mean(cik >= 0):.1%} · "
        f"shares known {np.isfinite(rot).mean():.1%}")

    # fail-closed knowability check: every sampled H1 arm event has an 8-K/6-K accepted in [prev session 16:00, t 16:00) ET,
    # every sampled base event has none
    Fl = pq.read_table(f"{OUT}/filings.parquet", columns=["cik", "form", "acc_et"]).to_pandas()
    Fl = Fl[Fl.form.astype(str).isin(NEWS) & Fl.acc_et.notna()]
    by = {c: v.to_numpy() for c, v in Fl.groupby("cik").acc_et}
    rng = np.random.default_rng(20261211)

    def has_news(j):
        a = by.get(int(cik[j]))
        if a is None:
            return False
        t_close = np.datetime64(int(g.day.iat[j]), "D") + np.timedelta64(16, "h")
        p_close = np.datetime64(int(pday[gi[j]]), "D") + np.timedelta64(16, "h")
        return bool(((a >= p_close) & (a < t_close)).any())
    arm_ix = np.nonzero(news & (cik >= 0))[0]; base_ix = np.nonzero(~news & (cik >= 0))[0]
    sa = rng.choice(arm_ix, min(300, len(arm_ix)), replace=False); sb = rng.choice(base_ix, min(300, len(base_ix)), replace=False)
    ka, kb = np.mean([has_news(j) for j in sa]), np.mean([not has_news(j) for j in sb])
    log(f"knowability check: arm with a filing in its session {ka:.1%} · base without {kb:.1%}")
    assert ka >= 0.99 and kb >= 0.99, "knowability check FAILED — the store and the filings disagree"

    def pcs(arm, base):
        """PC for arm events (cells with ≥ 20 base events)."""
        bm = g[base].groupby("cell").M.agg(["mean", "size"])
        bm = bm[bm["size"] >= 20]["mean"]
        a = g[arm].copy(); a["PC"] = a.M - a.cell.map(bm)
        return a[a.PC.notna()], g[base]

    def stats(arm, base, side):
        a, b = pcs(arm, base)
        if len(a) < 20:
            return {"n": int(len(a)), "note": "fewer than 20 arm events"}
        x, d = a.PC.to_numpy(), a.d.to_numpy()
        ys = a.groupby("yr").PC.mean()
        out = {"n": int(len(a)), "days": int(a.d.nunique()), "tickers": int(a.tk.nunique()),
               "mean_PC": round(float(x.mean()), 3), "median_PC": round(float(np.median(x)), 3),
               "block_bound": round(block_bound(x, d, ALPHA, side), 3), "day_bound": round(day_bound(x, d, ALPHA, side), 3),
               "alpha": ALPHA,
               "arm_raw_mean": round(float(a.xraw.mean()), 2), "arm_raw_median": round(float(a.xraw.median()), 2),
               "base_raw_mean": round(float(b.xraw.mean()), 2), "base_raw_median": round(float(b.xraw.median()), 2),
               "arm_M_mean": round(float(a.M.mean()), 2), "base_M_mean": round(float(b.M.mean()), 2),
               "P_arm_x_neg": round(float((a.xraw < 0).mean()), 3), "P_base_x_neg": round(float((b.xraw < 0).mean()), 3),
               "years_with_side": f"{int((side * ys > 0).sum())}/{len(ys)}",
               "yearly": {int(k): round(float(v), 2) for k, v in ys.items()},
               "bands": {["<$1", "$1-5", "$5-20", "≥$20"][k]: {"n": int(len(v)), "mean_PC": round(float(v.PC.mean()), 2)}
                         for k, v in a.groupby("band")}}
        if MODE in ("interim", "final", "dry"):
            q = a.day.values.astype("datetime64[D]").astype("datetime64[M]").astype(int)
            out["quarterly"] = {f"{1970 + k // 12}Q{k % 12 // 3 + 1}": round(float(v), 2)
                                for k, v in a.groupby(q - q % 3).PC.mean().items()}
        return out

    mapped = cik >= 0; known = np.isfinite(rot)
    G_ = {"H1_filing_on_t": (+1, news & mapped, ~news & mapped),
          "H2_rotation_ge3": (-1, known & (rot >= 3), known & (rot < 3))}
    ctrl_h1 = (b424 != 0) & (pipe != 0)                                  # no 424B / 8-K 3.02 knowable on t
    ctrl_h2 = (mcap_prev >= 1e7) & ~((rs >= 6) & (rs <= 365))            # not a < $10M cap, no reverse split 6-365 d
    C_ = {"H1_filing_on_t": ctrl_h1, "H2_rotation_ge3": ctrl_h2}
    stop = {}
    if MODE in ("interim", "final"):
        TR = json.load(open(f"{H}/TRANSFER.json")); stop = {k: v["STOP"] for k, v in TR["tests"].items()}
    res = {"name": SPEC["name"], "seal": SEAL, "mode": MODE, "events": [LO, HI], "gain": [GLO, GHI],
           "lake_last_day": str(np.datetime64(last, "D")), "code_changed_since_seal": code_changed,
           "knowability_check": {"arm": round(float(ka), 4), "base": round(float(kb), 4)},
           "universe_events": int(len(g)), "tests": {}}
    for k, (side, arm, base) in G_.items():
        r = stats(arm, base, side)
        r["control"] = stats(arm & C_[k], base & C_[k], side)
        r["side"] = side
        big = "mean_PC" in r and side * r["mean_PC"] >= SPEC["bar"]["min_abs"]
        clear = "block_bound" in r and side * r["block_bound"] > 0
        size = r.get("days", 0) >= SPEC["bar"]["min_days"] and r.get("tickers", 0) >= SPEC["bar"]["min_tickers"]
        if MODE == "transfer":
            r["STOP"] = not ("mean_PC" in r and side * r["mean_PC"] > 0)
        elif stop.get(k):
            r["verdict"] = "STOPPED_BY_TRANSFER"
        elif MODE == "interim":
            r["verdict"] = "SUPPORTED" if (big and clear and size) else "CONTINUE"
        elif MODE == "final":
            r["verdict"] = ("SUPPORTED" if big and clear and size else "WEAK" if big and size else "NULL")
        res["tests"][k] = r
        log(k, json.dumps({kk: r.get(kk) for kk in ("n", "days", "tickers", "mean_PC", "median_PC", "block_bound",
                                                     "years_with_side", "STOP", "verdict")}, ensure_ascii=False))
        log("   control", json.dumps({kk: r["control"].get(kk) for kk in ("n", "mean_PC", "block_bound")}))
    fn = {"transfer": "TRANSFER.json", "dry": "DRY.json", "interim": "INTERIM.json", "final": "RESULT.json"}[MODE]
    if MODE == "final":
        res["final"] = {k: {"verdict": v["verdict"]} for k, v in res["tests"].items()}
        res["final"]["note"] = "forward read 2026-12-14 .. 2028-12-22"
    json.dump(res, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False, default=float)
    log("wrote", fn)


main()
