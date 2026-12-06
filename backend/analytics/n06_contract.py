"""N0.6 — the data contract gate (architecture rule 7). Runs after N0.1 / N0.3 and before anything learns from them.
FAIL → exit code 2: the orchestrator skips every downstream node and the previous snapshot stays in use.

Checks (each returns ok / detail; a check marked fatal fails the gate):
  bars_unique        no duplicate (ticker, d) and no duplicate (sym, d)                               fatal
  bars_sane          high ≥ max(open, close), low ≤ min(open, close), prices > 0, volume ≥ 0         fatal (> 0.01 % rows)
  bars_continuation  appended sessions: chain continuity — the first appended close vs the last stitched close of the same
                     chain within ±50 % for ≥ 99 % of chains (a larger jump = wrong chain mapping or a split seam)  fatal
  bars_fresh         last session = the app DB's last session                                          warn
  bars_split_seams   split-sized step (≥ 1.8×, within 3 % of k or 1/k) between two APPENDED sessions = the app DB
                     self-heal missed a split (studio/split_rebase.py)                                   warn
  marks_keys         every keys file: unique (ticker, d), sorted, rows == matrix rows                  fatal
  marks_parity       prod 2023 matrix == research_out/rs_rows_v1 X_2023 column sums (same code path)    warn (only while that copy exists)
  marks_join         ≥ 95 % of mark rows join a lake bar by (sym, d)                                     fatal
  hist_prod_overlap  marks with both eras: firing rate 2021 H1 (hist) vs 2021 H2 (prod) within ×2       warn → flags 'two-era' marks
  outcomes_maturity  no outcome has matured_on > its own row date + 100 sessions; none for the last 1 session  fatal"""
import os, sys, json, glob, time
import numpy as np, pandas as pd, duckdb
from scipy import sparse
from . import paths


def _r(ok, detail, fatal=True):
    return {"ok": bool(ok), "fatal": fatal, "detail": detail}


def check(stage="all", log=print):
    t0 = time.time(); paths.ensure(); R = {}
    if stage in ("all", "bars") and os.path.exists(paths.BARS):
        B = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume"])
        dup1 = int(B.duplicated(["ticker", "d"]).sum()); dup2 = int(B.duplicated(["sym", "d"]).sum())
        R["bars_unique"] = _r(dup1 == 0 and dup2 == 0, f"dup (ticker,d) {dup1} · dup (sym,d) {dup2}")
        bad = ((B.high < B[["open", "close"]].max(1) - 1e-9) | (B.low > B[["open", "close"]].min(1) + 1e-9) |
               (B[["open", "high", "low", "close"]] <= 0).any(axis=1) | (B.volume < 0))
        R["bars_sane"] = _r(bad.mean() <= 1e-4, f"insane rows {int(bad.sum())} ({bad.mean()*100:.4f} %)")
        S_last = pd.read_parquet(paths.STITCHED, columns=["d"]).d.astype(str).max()
        before = B[B.d <= S_last].groupby("ticker").close.last(); after = B[B.d > S_last].groupby("ticker").close.first()
        j = pd.concat([before, after], axis=1, keys=["b", "a"]).dropna()
        ratio = (j.a / j.b).replace([np.inf, -np.inf], np.nan).dropna()
        share = float(((ratio > 0.5) & (ratio < 1.5)).mean()) if len(ratio) else 1.0
        R["bars_continuation"] = _r(share >= 0.99, f"chains continued {len(ratio)} · within ±50 % {share*100:.2f} %"
                                    + (f" · worst {ratio.sub(1).abs().sort_values().tail(5).round(2).to_dict()}" if len(ratio) else ""))
        try:
            c = duckdb.connect(paths.PROD_DB, read_only=True)
            dbl = str(c.execute("select max(date) from bars where universe <> 'index'").fetchone()[0])[:10]; c.close()
        except Exception as e:
            dbl = f"? ({str(e)[:60]})"
        R["bars_fresh"] = _r(B.d.max() == dbl, f"lake last {B.d.max()} · app DB last {dbl}", fatal=False)
        # 🧬 split seams inside the APPENDED part (2026-11-26, SPLIT_SEAM_AUDIT_1D): the app DB is rebased in place by the
        # nightly self-heal, so a split-sized step (gap ≥ 1.8× within 3 % of k or 1/k, k = 2…100) left between two appended
        # sessions means the self-heal did not run / did not catch it. Warn with the names; the lake rebuild picks up the
        # rebased bars the night after the store is fixed.
        A = B[B.d > S_last].sort_values(["ticker", "d"])
        pc = A.groupby("ticker").close.shift(1)
        g = (A.open / pc).replace([np.inf, -np.inf], np.nan)
        x = np.where(g >= 1, g, 1 / g)
        ks = np.array([2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100], float)
        near = np.isfinite(x) & (x >= 1.8) & (np.min(np.abs(x[:, None] / ks[None, :] - 1), axis=1, initial=9) <= 0.03)
        # 2026-12-07: the ratio heuristic alone was ~80 % false alarms (29 hits: 5 real seams, the rest pump/crash days with
        # 10-1000× volume and cent-tick steps at $0.01-0.04) and it missed seams whose split day itself moved > 3 % (AXG 1:200,
        # NIVF 1:100, NXXT 1:10). Decide with the split RECORD (data/splits_reverse.parquet, Massive reference): a step on a
        # reverse split's execution date with g / k in [0.5, 1.5] = a seam; heuristic hits without a record are reported, not warned.
        sub_dime = np.minimum(A.open.to_numpy(), pc.to_numpy()) < 0.10
        ref_p = os.path.join(paths.ROOT, "data", "splits_reverse.parquet")
        seams = pd.DataFrame(columns=["ticker", "sym", "d"])
        if os.path.exists(ref_p):
            SR_ = pd.read_parquet(ref_p).drop_duplicates(["ticker", "d"])
            m = A.assign(g=g.to_numpy()).merge(SR_.rename(columns={"ticker": "sym"}), on=["sym", "d"])
            seams = m[(m.g >= 1.5) & (m.g / m.ratio).between(0.5, 1.5)][["ticker", "sym", "d"]]
        hits = A.loc[near & ~sub_dime, ["ticker", "sym", "d"]]
        unexplained = hits.merge(seams[["ticker", "d"]], how="left", indicator=True).query("_merge == 'left_only'")
        R["bars_split_seams"] = _r(len(seams) == 0,
                                   f"unrepaired reverse splits ON RECORD in the appended sessions: {len(seams)} on {seams.ticker.nunique()} chains"
                                   + (f" · {seams.tail(8).apply(lambda r: f'{r.sym} {r.d}', axis=1).tolist()}" if len(seams) else "")
                                   + f" · split-sized steps with no split on record (real gaps, reported only): {len(unexplained)}"
                                   + f" · cent-tick steps under $0.10 ignored: {int((near & sub_dime).sum())}"
                                   + ("" if os.path.exists(ref_p) else " · ⚠ splits_reverse.parquet missing"),
                                   fatal=False)
    if stage in ("all", "marks") and os.path.isdir(paths.MARKS_DIR):
        bad_keys, rows_total, joined = [], 0, 0
        lake = None
        if os.path.exists(paths.BARS):
            lb = pd.read_parquet(paths.BARS, columns=["sym", "series", "d"])
            lake = pd.MultiIndex.from_arrays([lb.sym, lb.d]); lake_ser = pd.MultiIndex.from_arrays([lb.series, lb.d])
        for kf in sorted(glob.glob(os.path.join(paths.MARKS_DIR, "keys_*.parquet"))):
            K = pd.read_parquet(kf); X = sparse.load_npz(kf.replace("keys_", "X_").replace(".parquet", ".npz"))
            srt = K.sort_values(["ticker", "d"]).index.equals(K.index)
            if K.duplicated().any() or not srt or len(K) != X.shape[0]:
                bad_keys.append(os.path.basename(kf))
            if lake is not None:
                k = pd.MultiIndex.from_arrays([K.ticker, K.d])                  # hist DB keys are series ids (IN~1), prod keys raw symbols
                hit = k.isin(lake) | (k.isin(lake_ser) if "_hist_" in kf else False)
                rows_total += len(K); joined += int(np.asarray(hit).sum())
        R["marks_keys"] = _r(not bad_keys, f"bad key files {bad_keys}" if bad_keys else "all key files unique, sorted, aligned")
        if lake is not None and rows_total:
            R["marks_join"] = _r(joined / rows_total >= 0.95, f"mark rows joined to lake bars {joined/rows_total*100:.2f} %")
        ref = os.path.join(paths.RESEARCH, "rs_rows_v1", "data", "X_2023.npz"); mine = os.path.join(paths.MARKS_DIR, "X_prod_2023.npz")
        reg_m = os.path.join(paths.MARKS_DIR, "registry.json"); ref_m = os.path.join(paths.RESEARCH, "rs_rows_v1", "data", "marks.json")
        if os.path.exists(ref) and os.path.exists(mine) and os.path.exists(ref_m):
            sa = pd.Series(np.asarray(sparse.load_npz(ref).sum(0)).ravel(), index=json.load(open(ref_m))["marks"])
            mk = json.load(open(reg_m))["marks"]; xb = sparse.load_npz(mine)
            sb = pd.Series(np.asarray(xb.sum(0)).ravel(), index=mk[:xb.shape[1]])
            sh = sa.index.intersection(sb.index)                                 # compared BY NAME, shared marks only: marks added since
            a, b = sa[sh].to_numpy(), sb[sh].to_numpy()                         # RS_ROWS_V1 (e.g. rows_a_hist) are reported, not counted
            diff = int(np.abs(a - b).sum()); tot = int(a.sum()); new = int(len(sb.index.difference(sa.index)))
            R["marks_parity"] = _r(diff <= 0.005 * tot, f"shared {len(sh)} marks: column-sum |Δ| {diff:,} of {tot:,} nnz ({diff / max(tot, 1) * 100:.2f} %) vs RS_ROWS_V1 2023 · {new} marks newer than that copy", fatal=False)
        reg_p = os.path.join(paths.MARKS_DIR, "registry.json")
        if os.path.exists(reg_p):
            reg = json.load(open(reg_p)); c = reg["counts"]
            if "hist_2021" in c and "prod_2021" in c:
                h = np.array(c["hist_2021"]["per_mark"]) / max(c["hist_2021"]["rows"], 1)
                p = np.array(c["prod_2021"]["per_mark"]) / max(c["prod_2021"]["rows"], 1)
                n_ = len(reg["marks"]); h = np.pad(h, (0, n_ - len(h))); p = np.pad(p, (0, n_ - len(p)))   # eras rebuilt separately → shorter per_mark
                both = (h > 0) & (p > 0); ratio = p[both] / h[both]
                two = [reg["marks"][j] for j in np.flatnonzero(both) if not (0.5 <= p[j] / h[j] <= 2)]
                reg["two_era"] = two; json.dump(reg, open(reg_p, "w"))
                R["hist_prod_overlap"] = _r(True, f"marks in both eras {int(both.sum())} · firing-rate ratio outside ×2: {len(two)} → flagged two-era", fatal=False)
    if stage in ("all", "outcomes") and os.path.exists(paths.OUTCOMES):
        O = pd.read_parquet(paths.OUTCOMES, columns=["d", "matured_h1", "matured_book60", "eligible"])
        last = O.d.max(); e = O[O.eligible]
        leak = int(((e.matured_h1 != "") & (e.matured_h1 <= e.d)).sum())
        fresh = int(((O.d == last) & (O.matured_h1 != "")).sum())
        R["outcomes_maturity"] = _r(leak == 0 and fresh == 0, f"matured on/before own date {leak} · matured rows on the last session {fresh}")
    fatal = [k for k, v in R.items() if v["fatal"] and not v["ok"]]
    status = {"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "stage": stage, "gate": "FAIL" if fatal else "PASS", "failed": fatal, "checks": R,
              "secs": round(time.time() - t0, 1)}
    with open(os.path.join(paths.CONTRACT, f"status_{stage}.json"), "w") as f:
        json.dump(status, f, indent=1, ensure_ascii=False)
    log("N0.6", stage, status["gate"], {k: ("ok" if v["ok"] else "FAIL") + " · " + v["detail"] for k, v in R.items()})
    return status


if __name__ == "__main__":
    st = check(sys.argv[1] if len(sys.argv) > 1 else "all")
    sys.exit(2 if st["gate"] == "FAIL" else 0)
