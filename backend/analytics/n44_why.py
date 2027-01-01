"""N4.4 Miner D + N5.4 — WHY a validated signal works on some fires and not on others, and why ONE fire looks the way it does
(docs/analytics_brain_architecture.html, L4 / L5). Learned on 2004-22 only (the discovery Lab; HOLDOUT rows are never an outcome).

Per signal S (default: every live Brain edge with a historical Edge book, plus the S2D bear rally):
 (1) context of every fire: the dense P:/C: bins of the fire bar + the 150 sparse atoms that co-fire with S most often
 (2) I(c) = [m(S∧c) − m(S∧¬c)] − [m(c) − m(¬c)] per day on A_idio (N3.1 interaction), pooled 2009-22 and per validate fold;
     REPLICATED = same sign in 2004-08 (discover) and in ≥ 5 of the 7 two-year validate folds, |pooled I| ≥ 0.3, BH q < 0.05
 (3) LightGBM on S's fires 2004-16 (y = A_idio Book60) over the REPLICATED contexts only; TreeSHAP (pred_contrib) per fire —
     a context that did not replicate can never appear in an explanation ("no reason" beats an invented one)
 (4) failure types: SHAP vectors of failed fires (A_idio < 0) → k-means, k = 3..8 by silhouette; each type is named by its
     2-3 strongest (most negative) contexts and checked as a rule (S ∧ those contexts) in the validate folds
Output lake/why/<slug>.json + <slug>.model.txt; explain(S, ticker, d) = base + contributions + nearest failure type.

RECENT layer (user 2026-11-05, "2017-26 fena"): the same interaction on 2017-01 → last matured fire, INCLUDING the 2023-26 HOLDOUT
and the 2021+ prod-only marks; the signal = hist Edge fires up to 2021-09 + its prod code (EDGEP) after. "Recent-replicated" =
|I| ≥ 0.3, same sign in ≥ 7 of the 10 years, FDR q < 0.05. Labelled IN-SAMPLE and UNCONFIRMED: a context seen here can only be
confirmed by a FORWARD test (its HOLDOUT is used), and it never enters an explanation."""
import os, sys, json, time, math, re, hashlib
import numpy as np, pandas as pd
from scipy.stats import norm
from . import paths

WHY = os.path.join(paths.LAKE, "why")
MIN_FIRES = 3000


def slug(s):
    return re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_")[:60] + "_" + hashlib.md5(s.encode()).hexdigest()[:6]


def default_signals():
    from .engine import Store
    import edge_replay as er
    from brain import registry
    st = Store.get(); col2id = {e["col"]: e for e in registry.live_edges() if e.get("col")}
    out = []
    for title, col in er.SETUPS:
        nm = f"EDGE:{title}"
        if nm in st.idx and col in col2id and st.meta["nrows"][st.idx[nm]] >= MIN_FIRES:
            out.append(nm)
    return out


def _bh(p):
    p = np.asarray(p, float); n = len(p); o = np.argsort(p); q = np.empty(n)
    q[o] = np.minimum.accumulate((p[o] * n / np.arange(1, n + 1))[::-1])[::-1]; return np.minimum(q, 1)


def contexts(lab, rS, n_sparse=150):
    from .discovery import DENSE, NB
    terms = [("d", v, (b,)) for v in DENSE for b in range(NB.get(v, 5))]
    st = lab.st; cnt = []
    buf = np.zeros(lab.N, bool); buf[rS] = True
    for j, nm in enumerate(st.meta["names"]):
        if not lab.hist.get(nm) or st.meta["nrows"][j] < 300:
            continue
        r = st.atom_rows(nm); k = int(buf[r].sum())
        if k >= 300 and k < 0.98 * len(rS):
            cnt.append((k, nm))
    cnt.sort(reverse=True)
    return terms + [("a", nm) for _, nm in cnt[:n_sparse]]


def build_one(lab, S, log=print):
    from .discovery import _inter, wstat, FOLDS
    t0 = time.time(); X = [("a", S)] if not S.startswith("S2D") else [("a", "PHYS:S2D"), ("d", "P:ret20", (4,))]
    rS = lab.rows(X); aX = lab.agg(rS)
    if aX[0].sum() < MIN_FIRES:
        return None
    hold_lo = np.zeros(lab.D, bool); hold_lo[: int(np.searchsorted(lab.days, "2009-01-01")) - 61] = True
    Wval = np.any([lab.val[k] for k in range(FOLDS)], axis=0)
    rows = []; ctx = contexts(lab, rS)
    for c in ctx:
        Xc = lab.agg(lab.rows(X + [c]) if c[0] != "d" else rS[np.isin(np.asarray(lab.dense[c[1]][rS]), c[2])])
        if Xc[0].sum() < 300:
            continue
        fa, fi, v = _inter(aX, Xc, lab.call(c), lab.U)
        I0, se0, d0 = wstat(fi, v, hold_lo); Ip, sep, dp = wstat(fi, v, Wval)
        if not (np.isfinite(Ip) and dp >= 100):
            continue
        fold = [wstat(fi, v, lab.val[k])[0] for k in range(FOLDS)]
        agree = sum(1 for x in fold if np.isfinite(x) and np.sign(x) == np.sign(Ip))
        share = float(Xc[0].sum() / aX[0].sum())
        rows.append({"ctx": c, "label": _lab(c), "share": round(share, 3), "I_disc": None if not np.isfinite(I0) else round(I0, 3),
                     "I": round(Ip, 3), "se": round(sep, 3), "days": dp, "agree": agree, "folds": [None if not np.isfinite(x) else round(x, 2) for x in fold],
                     "I_A": round(wstat(fa, v, Wval)[0], 3)})
    T = pd.DataFrame(rows)
    if T.empty:
        return None
    T["p"] = 2 * norm.sf(np.abs(T.I / T.se)); T["q"] = _bh(T.p)
    T["replicated"] = (T.I_disc.notna() & (np.sign(T.I_disc.fillna(0)) == np.sign(T.I)) & (T.agree >= 5) & (T.I.abs() >= 0.3) & (T.q < 0.05))
    rep = T[T.replicated].sort_values("I")
    log(f"N4.4 {S}: {len(T)} contexts · replicated {len(rep)}", f"[{time.time()-t0:.0f}s]")
    out = {"signal": S, "built": time.strftime("%FT%T"), "fires_2004_22": int(aX[0].sum()), "days": int((aX[0] > 0).sum()),
           "level_A": round(float((aX[1][aX[0] > 0] / aX[0][aX[0] > 0]).mean()), 3),
           "level_idio": round(float((aX[2][aX[0] > 0] / aX[0][aX[0] > 0]).mean()), 3),
           "helpers": _recs(rep[rep.I > 0].sort_values("I", ascending=False)), "hurters": _recs(rep[rep.I < 0]),
           "contexts_tested": int(len(T)), "top_unreplicated": _recs(T[~T.replicated].reindex(T[~T.replicated].I.abs().sort_values(ascending=False).index).head(10)),
           "model": None, "failure_types": []}
    if len(rep):
        out.update(_model_and_types(lab, S, rS, rep, X))
    os.makedirs(WHY, exist_ok=True)
    json.dump(out, open(os.path.join(WHY, slug(S) + ".json"), "w"), indent=1, ensure_ascii=False, default=str)
    return out


def _lab(c):
    from .discovery import tname
    if c[0] == "d":
        from .bar_atoms import DENSE_LABEL, STATE
        v = c[2][0]; return f"{DENSE_LABEL.get(c[1], c[1])}: {STATE[c[1]][v] if c[1] in STATE else f'q{v + 1}/5'}"
    return tname(c)


def _recs(D):
    return [{k: (list(r[k]) if k == "ctx" else r[k]) for k in ("ctx", "label", "share", "I", "I_A", "I_disc", "agree", "folds", "q")} for _, r in D.iterrows()]


def _feat(lab, rows, ctxs):
    M = np.zeros((len(rows), len(ctxs)), np.float32)
    for j, c in enumerate(ctxs):
        if c[0] == "d":
            M[:, j] = np.isin(np.asarray(lab.dense[c[1]][rows]), c[2])
        else:
            M[:, j] = lab.has(c[1], rows) if c[0] == "a" else ~lab.has(c[1], rows)
    return M


def _model_and_types(lab, S, rS, rep, X):
    import lightgbm as lgb
    from sklearn.cluster import KMeans
    from sklearn.metrics import silhouette_score
    from .discovery import wstat, FOLDS
    ctxs = [tuple(c) for c in rep.ctx]; r = rS[lab.ok[rS]]; y = lab.yI[r]; d = lab.day[r]
    tr = d < int(np.searchsorted(lab.days, "2017-01-01")); F = _feat(lab, r, ctxs)
    mdl = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=300, subsample=0.8, subsample_freq=1,
                            verbose=-1, random_state=7).fit(F[tr], y[tr])
    path = os.path.join(WHY, slug(S) + ".model.txt"); os.makedirs(WHY, exist_ok=True); mdl.booster_.save_model(path)
    pred = mdl.predict(F[~tr]); ic = float(pd.Series(pred).corr(pd.Series(y[~tr]), method="spearman")) if (~tr).sum() > 100 else None
    shap = mdl.booster_.predict(F, pred_contrib=True); base = float(shap[0, -1]); Sh = shap[:, :-1]
    fail = y < 0; Z = Sh[fail]; rng = np.random.default_rng(7); smp = rng.choice(len(Z), min(len(Z), 20000), replace=False)
    best = None
    for k in range(3, 9):
        km = KMeans(n_clusters=k, n_init=5, random_state=7).fit(Z[smp])
        sc = silhouette_score(Z[smp], km.labels_, sample_size=min(5000, len(smp)), random_state=7)
        if best is None or sc > best[0]:
            best = (sc, k, km)
    sc, k, km = best; lab_all = km.predict(Z); types = []
    Wval = [lab.val[j] for j in range(FOLDS)]
    for t in range(k):
        m = lab_all == t; cen = km.cluster_centers_[t]; top = np.argsort(cen)[:3]
        top = [j for j in top if cen[j] < -0.02][:3] or [int(np.argmin(cen))]
        rule = [ctxs[j] for j in top]; act = F[fail][m][:, top].mean(0)
        rule = [c for c, a in zip(rule, act) if a >= 0.5]          # the contexts the type actually carries
        rep_ = None
        if rule:
            rr = lab.rows(X + [c for c in rule if c[0] != "d"]) if any(c[0] != "d" for c in rule) else rS
            for c in rule:
                if c[0] == "d":
                    rr = rr[np.isin(np.asarray(lab.dense[c[1]][rr]), c[2])]
            a_r = lab.agg(rr); a_s = lab.agg(rS); v = (a_r[0] > 0) & (a_s[0] > 0)
            diff = np.where(v, a_r[2] / np.maximum(a_r[0], 1) - a_s[2] / np.maximum(a_s[0], 1), np.nan)
            folds = [wstat(diff, np.isfinite(diff), w)[0] for w in Wval]
            neg = sum(1 for x in folds if np.isfinite(x) and x < 0)
            rep_ = {"rule": [list(c) for c in rule], "label": " ∧ ".join(_lab(c) for c in rule), "folds_vs_signal": [None if not np.isfinite(x) else round(x, 2) for x in folds],
                    "neg_folds": neg, "replicated": neg >= 5}
        ex_idx = np.flatnonzero(fail)[m][:3]
        from .bar_atoms import sym_of_tid
        ex = [{"ticker": sym_of_tid(lab.tid[r[i]]), "d": str(lab.days[lab.day[r[i]]]), "A_idio": round(float(y[i]), 2)} for i in ex_idx]
        types.append({"type": t, "share_of_failures": round(float(m.mean()), 3), "centroid": [round(float(x), 3) for x in cen], "rule": rep_, "examples": ex})
    types.sort(key=lambda z: -z["share_of_failures"])
    return {"model": {"path": os.path.basename(path), "contexts": [list(c) for c in ctxs], "labels": [_lab(c) for c in ctxs], "base": round(base, 3),
                      "test_rank_ic_2017_22": None if ic is None else round(ic, 3), "train": "2004-2016", "fires_train": int(tr.sum())},
            "failure_types": types, "silhouette": round(float(sc), 3), "k": int(k)}


def _prod_code(S):
    """EDGE:<title> → its prod code atom EDGEP:<code> (edge_replay SETUPS title → column → DISPLAY_SETUPS code)."""
    import edge_replay as er
    col = dict(er.SETUPS).get(S[5:]) if S.startswith("EDGE:") else None
    code = {v: k for k, v in er.DISPLAY_SETUPS}.get(col)
    return f"EDGEP:{code}" if code else None


def build_recent(lab_r, S, log=print):
    """the 2017-26 layer on a holdout-inclusive Lab (descriptive, in-sample)."""
    from .discovery import _inter, wstat, DENSE, NB
    t0 = time.time(); lo = int(np.searchsorted(lab_r.days, "2017-01-01")); W = np.zeros(lab_r.D, bool); W[lo:] = True
    if S.startswith("S2D"):
        X = [("a", "PHYS:S2D"), ("d", "P:ret20", (4,))]; rS = lab_r.rows(X); prod = None
    else:
        rS = lab_r.rows([("a", S)]); prod = _prod_code(S)
        cut = int(np.searchsorted(lab_r.days, "2021-10-01"))
        if prod and prod in lab_r.st.idx:
            rS = np.union1d(rS[lab_r.day[rS] < cut], lab_r.rows([("a", prod)])[lab_r.day[lab_r.rows([("a", prod)])] >= cut])
    rS = rS[W[lab_r.day[rS]]]; aX = lab_r.agg(rS)
    if aX[0].sum() < 1000:
        return None
    yr = np.array([int(d[:4]) for d in lab_r.days]); years = list(range(2017, int(yr[lab_r.day[rS]].max()) + 1))
    terms = [("d", v, (b,)) for v in DENSE for b in range(NB.get(v, 5))]
    buf = np.zeros(lab_r.N, bool); buf[rS] = True; cnt = []
    for j, nm in enumerate(lab_r.st.meta["names"]):
        if lab_r.st.meta["nrows"][j] < 300 or nm in (S, prod):
            continue
        k = int(buf[lab_r.st.atom_rows(nm)].sum())
        if 300 <= k < 0.98 * len(rS):
            cnt.append((k, nm))
    terms += [("a", nm) for _, nm in sorted(cnt, reverse=True)[:150]]
    rows = []
    for c in terms:
        rc = rS[np.isin(np.asarray(lab_r.dense[c[1]][rS]), c[2])] if c[0] == "d" else rS[lab_r.has(c[1], rS)]
        Xc = lab_r.agg(rc)
        if Xc[0].sum() < 300:
            continue
        fa, fi, v = _inter(aX, Xc, lab_r.call(c), lab_r.U)
        I, se, dd = wstat(fi, v, W)
        if not (np.isfinite(I) and dd >= 100):
            continue
        per = [wstat(fi, v, W & (yr == y))[0] for y in years]
        agree = sum(1 for x in per if np.isfinite(x) and np.sign(x) == np.sign(I))
        cov = (lab_r.st.meta.get("coverage") or {}).get(c[1]) if c[0] == "a" else None
        rows.append({"ctx": list(c), "label": _lab(c), "share": round(float(Xc[0].sum() / aX[0].sum()), 3), "I": round(I, 3), "se": round(se, 3),
                     "I_A": round(wstat(fa, v, W)[0], 3), "years": {str(y): (None if not np.isfinite(x) else round(x, 2)) for y, x in zip(years, per)},
                     "agree": agree, "n_years": len(years), "new_mark": bool(cov) and not cov.get("hist", True)})
    T = pd.DataFrame(rows)
    if T.empty:
        return None
    T["q"] = _bh(2 * norm.sf(np.abs(T.I / T.se)))
    T["recent_rep"] = (T.I.abs() >= 0.3) & (T.agree >= np.ceil(0.7 * T.n_years)) & (T.q < 0.05)
    R = T[T.recent_rep]
    log(f"N4.4 recent {S}: {len(T)} contexts · recent-replicated {len(R)}", f"[{time.time()-t0:.0f}s]")
    rec = lambda D: [{k: r[k] for k in ("ctx", "label", "share", "I", "I_A", "years", "agree", "n_years", "q", "new_mark")} for _, r in D.iterrows()]
    return {"window": f"2017-01 → {lab_r.days[int(lab_r.day[rS].max())]}", "fires": int(aX[0].sum()), "prod_code": prod,
            "level_A": round(float((aX[1][aX[0] > 0] / aX[0][aX[0] > 0]).mean()), 3),
            "helpers": rec(R[R.I > 0].sort_values("I", ascending=False)), "hurters": rec(R[R.I < 0].sort_values("I")),
            "label": "IN-SAMPLE · UNCONFIRMED — uses the 2023-26 HOLDOUT; only a forward test can confirm a context seen here"}


def build(signals=None, log=print):
    from .discovery import Lab
    lab = Lab(log=log); sigs = signals or default_signals() + ["S2D bear rally"]
    lab_r = Lab(log=log, holdout=True)
    idx = []
    for S in sigs:
        try:
            o = build_one(lab, S, log)
            if o:
                o["recent"] = build_recent(lab_r, S, log)
                json.dump(o, open(os.path.join(WHY, slug(S) + ".json"), "w"), indent=1, ensure_ascii=False, default=str)
            if o:
                rc = o.get("recent") or {}
                idx.append({"signal": S, "slug": slug(S), "helpers": len(o["helpers"]), "hurters": len(o["hurters"]), "types": len(o["failure_types"]),
                            "level_A": o["level_A"], "fires": o["fires_2004_22"], "recent": len(rc.get("helpers", [])) + len(rc.get("hurters", []))})
        except Exception as e:
            log("N4.4 failed", S, repr(e)[:200])
    json.dump({"built": time.strftime("%FT%T"), "signals": idx}, open(os.path.join(WHY, "index.json"), "w"), indent=1, ensure_ascii=False)
    log("N4.4 done", len(idx), "signals")


# ───────────────────────────── N5.4 explain one fire ─────────────────────────────

def read(signal=None):
    p = os.path.join(WHY, "index.json")
    if not os.path.exists(p):
        return {"signals": []}
    out = json.load(open(p))
    if signal:
        f = os.path.join(WHY, slug(signal) + ".json")
        out["card"] = json.load(open(f)) if os.path.exists(f) else None
    return out


def explain(signal, ticker, d):
    import lightgbm as lgb
    from .bar_atoms import bar_atoms
    card = read(signal).get("card")
    if not card:
        return {"error": f"{signal}: no why card (not built)"}
    b = bar_atoms(ticker, d)
    if b.get("error"):
        return b
    row = b["row"]; m = card.get("model")
    fired = signal in {a["atom"] for a in b["atoms"]} if not signal.startswith("S2D") else None
    out = {"signal": signal, "ticker": ticker, "d": d, "fired_here": fired, "level_A": card["level_A"]}
    if not m:
        out["text"] = "ამ სიგნალზე არცერთი კონტექსტი არ გამეორდა: ახსნა არ არის (ეს ჩვეულებრივი და პატიოსანი შედეგია)."
        out["contributions"] = []; return out
    from .discovery import Lab
    ctxs = [tuple(c) for c in m["contexts"]]
    st_dense = {c[1]: None for c in ctxs if c[0] == "d"}
    from .engine import Store
    st = Store.get(); x = np.zeros((1, len(ctxs)), np.float32)
    for j, c in enumerate(ctxs):
        if c[0] == "d":
            x[0, j] = float(int(np.asarray(st.dense_arr(c[1]))[row]) in c[2])
        else:
            seg = st.atom_rows(c[1]); hit = bool(np.isin(row, seg))
            x[0, j] = float(hit if c[0] == "a" else not hit)
    bst = lgb.Booster(model_file=os.path.join(WHY, m["path"])); sh = bst.predict(x, pred_contrib=True)[0]
    contrib = sorted(({"label": m["labels"][j], "on": bool(x[0, j]), "pp": round(float(sh[j]), 3)} for j in range(len(ctxs)) if abs(sh[j]) >= 0.02),
                     key=lambda z: z["pp"])
    pred = float(sh.sum())
    near = None
    if card.get("failure_types") and pred < 0:
        v = sh[:-1]; best = None
        for t in card["failure_types"]:
            c = np.array(t["centroid"]); cs = float(v @ c / (np.linalg.norm(v) * np.linalg.norm(c) + 1e-9))
            if best is None or cs > best[0]:
                best = (cs, t)
        if best and best[0] > 0.3:
            near = {"type": best[1]["type"], "similarity": round(best[0], 2), "label": (best[1].get("rule") or {}).get("label"),
                    "share_of_failures": best[1]["share_of_failures"]}
    out.update({"base": round(float(sh[-1]), 3), "expected_idio": round(pred, 3), "contributions": contrib, "nearest_failure_type": near,
                "text": f"E[A_idio] = {pred:+.2f}: საბაზო {sh[-1]:+.2f}" + "".join(f" · {c['label']} {c['pp']:+.2f}" for c in contrib if c["on"])
                        + (f" · ჰგავს წარუმატებლობის ტიპს „{near['label']}“ {near['similarity']:.2f}-ით" if near else "")})
    return out


if __name__ == "__main__":
    from analytics.weekly import due
    a = sys.argv[1:]
    if a and a[0] == "--weekly" and not due():
        print("N4.4 why: weekly build runs after the last session of a week — skipped"); sys.exit(0)
    build([x for x in a if not x.startswith("--")] or None); sys.exit(0)
