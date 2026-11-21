"""SPIKE_DOWN_SUB50_V1 — sealed test (spec.json / SPEC.md). Needs data/spk_days.parquet from features.py.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/spike_down_sub50_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def yq(val, yrs, mask):
    """quintile of val within calendar year over mask rows; −1 elsewhere."""
    out = np.full(len(val), -1)
    for y in np.unique(yrs[mask]):
        g = np.flatnonzero(mask & (yrs == y) & np.isfinite(val))
        if len(g) >= 50:
            qs = np.quantile(val[g], [.2, .4, .6, .8]); out[g] = np.searchsorted(qs, val[g], side="right")
    return out


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D; n = bk.n
    EL = bk.ok & np.isfinite(M); idx = np.arange(n); c = bk.c.astype(float); o = bk.o.astype(float)
    starts = np.r_[bk.starts, n]; first = np.zeros(n, bool); first[bk.starts] = True
    sid = np.repeat(np.arange(len(starts) - 1), np.diff(starts)); en = np.repeat(starts[1:], np.diff(starts))
    DOWN = np.r_[False, c[1:] < c[:-1]] & ~first
    sma = pd.Series(c).groupby(sid).transform(lambda s: s.rolling(50, min_periods=40).mean()).to_numpy()
    SUB = c < sma
    F = pd.read_parquet(f"{H}/data/spk_days.parquet")
    rows = bk.rows_of("sym", F.sym.to_numpy(), F.d.to_numpy()); k = rows >= 0
    COV = np.zeros(n, bool); SP = np.zeros(n, bool); SPS = np.zeros(n, bool); MX = np.full(n, np.nan)
    rr = rows[k]; COV[rr] = F["cov"].to_numpy()[k]; SP[rr] = F.spk.to_numpy()[k]; SPS[rr] = F.spk_sh.to_numpy()[k]; MX[rr] = F.mx.to_numpy()[k]
    SP &= COV; SPS &= COV
    log("features joined", {"matched": int(k.sum()), "of": len(F), "covered_EL": int((COV & EL).sum()), "EL": int(EL.sum())})
    yrs = pd.Series(D).str[:4].to_numpy()
    av = bk.B["avg_vol_20d"].to_numpy(float); vol = bk.B["volume"].to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        dvq = yq(c * av, yrs, EL); rvq = yq(vol / av, yrs, EL)
    aq = np.full(n, -1); aq[EL] = np.asarray(bk.aq(idx[EL]))
    # 20-day hold, same-day demeaned
    j = idx + 20; okj = (j < en) & (idx + 1 < en)
    R20 = np.full(n, np.nan); R20[okj] = (c[j[okj]] / o[idx[okj] + 1] - 1) * 100
    v20 = EL & np.isfinite(R20); M20 = np.full(n, np.nan)
    dm = pd.Series(R20[v20]).groupby(D[v20]).mean(); M20[v20] = R20[v20] - dm.reindex(D[v20]).to_numpy()
    W = {w: bk.in_window(idx, a, b) for w, (a, b) in WIN.items()}; MV = W["MINE"] | W["VERIFY"]
    res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}

    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

    def wstat(r_, Y=M):
        r_ = np.asarray(r_, np.int64)
        if len(r_) < 20:
            return {"n": int(len(r_))}
        return {"n": int(len(r_)), "days": int(len(np.unique(D[r_]))), "tickers": int(len(np.unique(tk[r_]))), "M": r3(np.nanmean(Y[r_])),
                "M_median": r3(np.nanmedian(Y[r_])), "raw": r3(bk.R2[r_].mean()), "raw_median": r3(np.median(bk.R2[r_])), "A2": r3(np.nanmean(bk.A2[r_]))}

    def diff_test(name, arm, ref, keys, Y, decide=True):
        arm = arm[np.isfinite(Y[arm])]; ref = ref[np.isfinite(Y[ref])]
        kf = lambda r_: pd.MultiIndex.from_arrays([a[r_] for a in keys])  # noqa: E731
        cm = pd.Series(Y[ref]).groupby(kf(ref)).mean()
        rv = cm.reindex(kf(arm)).to_numpy(); keep = np.isfinite(rv); ar = arm[keep]; X = Y[ar] - rv[keep]
        T = {"arm": name, "side": SIDE, "dropped_no_cell": int((~keep).sum()), "kept": int(keep.sum())}
        for w in WIN:
            m_ = W[w][ar]; T[w] = {"delta": r3(X[m_].mean()) if m_.sum() >= 20 else None, "n": int(m_.sum()),
                                   "days": int(len(np.unique(D[ar][m_])))}
        m_ = MV[ar]; x, dd = X[m_], D[ar][m_]
        if len(x) < 20:
            T["verdict"] = "NULL (too few)"; return T
        dl = float(x.mean()); bb = block_bound(x, dd, ALPHA, SIDE); db = day_bound(x, dd, ALPHA, SIDE)
        yd = pd.Series(x).groupby(dd.astype("U4")).mean()
        T["pooled_2004_21"] = P = {"delta": r3(dl), "delta_median": r3(np.median(x)), "block_bound": r3(bb), "day_bound": r3(db),
                                   "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(),
                                   "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[ar][m_]))), "n": int(m_.sum())}
        if not decide:
            return T
        mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
        halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
        T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                        "SUPPORTED" if dl >= BAR and bb > 0 and halves and (yd > 0).sum() >= 12 and P["days"] >= 200 and P["tickers"] >= 100 else
                        "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
        return T

    COND = EL & DOWN & SUB & COV
    spk = idx[COND & SP]; nos = idx[COND & ~SP]
    cov_share = {w: r3((COV[idx[EL & DOWN & SUB & W[w]]]).mean() * 100) for w in WIN}
    spk_share = {w: r3(SP[idx[COND & W[w]]].mean() * 100) for w in WIN}
    res["descriptive"]["m1_coverage_pct"] = cov_share; res["descriptive"]["spike_share_pct"] = spk_share
    log("condition", {"SPK": len(spk), "NOS": len(nos), "coverage%": cov_share, "spike%": spk_share})
    K = [yrs, dvq, aq, rvq]
    for h, Y, nm in (("H1", M, "Book60 M"), ("H2", M20, "20-day M20")):
        T = diff_test(f"SPK − NOS ({nm}, year × $vol q × ATR q × RVOL q)", spk, nos, K, Y)
        T["SPK"] = {w: wstat(idx[COND & SP & W[w]], Y) for w in WIN}; T["NOS"] = {w: wstat(idx[COND & ~SP & W[w]], Y) for w in WIN}
        res["tests"][h] = T; save()
        log(h, T["verdict"], {w: T[w]["delta"] for w in WIN}, {k_: v_ for k_, v_ in T.get("pooled_2004_21", {}).items() if k_ != "years"},
            "drop", T["dropped_no_cell"])

    # ---------------- descriptive
    DS = res["descriptive"]

    def brief(T):
        return {"MINE": T["MINE"]["delta"], "VERIFY": T["VERIFY"]["delta"], "HOLDOUT": T["HOLDOUT"]["delta"],
                **{k_: v_ for k_, v_ in T.get("pooled_2004_21", {}).items() if k_ != "years"}}

    for h, Y in (("M", M), ("M20", M20)):
        DS[f"unmatched_{h}"] = brief(diff_test("year × ATR q", spk, nos, [yrs, aq], Y, False))
        DS[f"dvol_only_{h}"] = brief(diff_test("year × $vol q", spk, nos, [yrs, dvq], Y, False))
        DS[f"no_rvol_{h}"] = brief(diff_test("year × $vol q × ATR q", spk, nos, [yrs, dvq, aq], Y, False))
        CS = EL & DOWN & SUB & COV
        DS[f"share_rule_{h}"] = brief(diff_test("spk_sh", idx[CS & SPS], idx[CS & ~SPS], K, Y, False))
        for tn, lo, hi in (("20-50x", 20, 50), ("50-100x", 50, 100), ("100x+", 100, 1e18)):
            DS[f"tier_{tn}_{h}"] = brief(diff_test(tn, idx[COND & SP & (MX >= lo) & (MX < hi)], nos, K, Y, False))
        for cn, dmask, smask in (("up_sub50", ~DOWN, SUB), ("down_above50", DOWN, ~SUB), ("up_above50", ~DOWN, ~SUB)):
            CC = EL & dmask & smask & COV & ~first
            DS[f"{cn}_{h}"] = brief(diff_test(cn, idx[CC & SP], idx[CC & ~SP], K, Y, False))
        for b, bn in enumerate(("<21", "21-89", ">=89")):
            DS[f"band_{bn}_{h}"] = brief(diff_test(bn, spk[bk.band[spk] == b], nos[bk.band[nos] == b], K, Y, False))
        top = pd.Series(tk[spk[MV[spk]]]).value_counts().index[:20]
        DS[f"top20_removed_{h}"] = brief(diff_test("top20-", spk[~np.isin(tk[spk], top)], nos, K, Y, False))
        log("desc", h, {k_: (v_.get("delta"), v_.get("HOLDOUT")) for k_, v_ in DS.items() if k_.endswith("_" + h) and isinstance(v_, dict)})
        save()
    log("done", {h: t["verdict"] for h, t in res["tests"].items()})


if __name__ == "__main__":
    main()
