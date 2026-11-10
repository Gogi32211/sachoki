"""TURN_BAR_CV_FWD_V1 — forward read of the 🤝 turn bar (▽ + △ on the same bar), spec.json. usage (repo root, backend running):
    nice -n 15 backend/.venv/bin/python research_out/turn_bar_cv_fwd_v1/test.py <seal16> --dryrun [--src DIR]   # 2023-11..2026-08, pipeline check
    nice -n 15 backend/.venv/bin/python research_out/turn_bar_cv_fwd_v1/test.py <seal16> --interim               # >= 2027-05-11, descriptive
    nice -n 15 backend/.venv/bin/python research_out/turn_bar_cv_fwd_v1/test.py <seal16> --final                 # >= 2028-02-08, decides
--src DIR reuses bar_signals JSON files (<ticker>.json) instead of fetching them (dry run only)."""
import hashlib, json, os, sys, time, urllib.request, urllib.parse
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 2 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
MODE = sys.argv[2].lstrip("-"); assert MODE in ("dryrun", "interim", "final"), MODE
SRC = sys.argv[sys.argv.index("--src") + 1] if "--src" in sys.argv else None
assert SRC is None or MODE == "dryrun", "--src only for the dry run"
for f, h16 in (("panel.json", "cdaba9708014d4e3"), ("convergence_frozen.py", "520dd1a796f3de51"), ("convergence_map_frozen.json", "2d93c92105634dc0")):
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest()[:16] == h16, f"frozen file changed: {f}"
sys.path.insert(0, H); sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import convergence_frozen as CV  # noqa: E402
from book2 import block_bound, day_bound  # noqa: E402
from analytics.engine import Store  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
today = time.strftime("%Y-%m-%d")
if MODE == "dryrun":
    LO, HI = W["dryrun_pipeline_check"]
else:
    assert today >= W["interim_read_on_or_after" if MODE == "interim" else "final_read_on_or_after"], f"{MODE} read not open yet"
    LO, HI = W["FWD"]
PANEL = json.load(open(f"{H}/panel.json"))["panel"]
nbars = 750 if MODE == "dryrun" else int(np.busday_count(pd.Timestamp(LO).date() - pd.Timedelta(days=120), pd.Timestamp(today).date())) + 60
cache = f"{H}/cache_{MODE}"; os.makedirs(cache, exist_ok=True)

rows = []
for k, p in enumerate(PANEL):
    t, u = p["ticker"], p["universe"]
    fn = os.path.join(SRC, f"{t}.json") if SRC else os.path.join(cache, f"{t}.json")
    if not SRC and not os.path.exists(fn):
        url = f"http://127.0.0.1:8080/api/bar_signals/{urllib.parse.quote(t)}?tf=1d&bars={nbars}&universe={u}"
        try:
            open(fn, "wb").write(urllib.request.urlopen(url, timeout=600).read())
        except Exception as e:
            log("fetch failed", t, e); continue
    try:
        B = json.load(open(fn))
    except Exception:
        continue
    if not isinstance(B, list) or len(B) < 45:
        continue
    for b in B:                                   # drop anything the live backend attached, recompute with the frozen code + map
        b.pop("cv_up", None); b.pop("cv_dn", None)
    CV.attach_bars(B, t)
    for b in B:
        d = b["date"][:10]
        if LO <= d <= HI:
            u_ = b.get("cv_up") or {}; d_ = b.get("cv_dn") or {}
            rows.append((t, d, u_.get("tier", 0), d_.get("tier", 0), u_.get("k", 0), u_.get("sur", np.nan), d_.get("k", 0)))
    if k % 50 == 49:
        log("panel", k + 1, "/", len(PANEL))
E = pd.DataFrame(rows, columns=["sym", "d", "up", "dn", "k_up", "sur_up", "k_dn"])
log("panel rows in window", len(E), "tickers", E.sym.nunique())

# ---- outcome: lake A_book60 on (raw symbol, date)
st = Store.get(); days = st.days; ND = len(days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); mk = np.asarray(st.Mkind["book60"]); aod = int(np.searchsorted(days, today, side="right") - 1)
okl = np.asarray(st.elig).astype(bool) & np.isfinite(A) & (mk >= 0) & (mk <= aod)
t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
dic = np.array([str(s).split("~")[0].upper() for s in t.dictionary.to_pylist()], dtype=object)
nm_code, names = pd.factorize(dic); si = np.asarray(t.indices).astype(np.int64)
key = nm_code[si] * ND + day; order = np.argsort(key, kind="stable"); ks = key[order]
name_id = {s: i for i, s in enumerate(names)}
fn_ = E.sym.str.upper().map(name_id); fd = np.searchsorted(days, E.d.to_numpy())
okj = fn_.notna().to_numpy() & (fd < ND) & (days[np.minimum(fd, ND - 1)] == E.d.to_numpy())
fk = np.where(okj, fn_.fillna(0).to_numpy(np.int64) * ND + fd, -1)
p_ = np.minimum(np.searchsorted(ks, fk), len(ks) - 1); hit = okj & (ks[p_] == fk)
E["row"] = np.where(hit, order[p_], -1)
E = E[E.row >= 0].copy(); E = E[okl[E.row.to_numpy()]].copy()
E["A"] = A[E.row.to_numpy()]; E["day"] = day[E.row.to_numpy()]
R = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
E["R"] = R[E.row.to_numpy()]
B2 = pq.read_table(paths.BARS, columns=["close"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)
E["band"] = np.digitize(B2[E.row.to_numpy()], [21, 89])
log("matched + matured rows", len(E), "join", round(float(hit.mean()), 4), "lake", st.built)
E["TURN"] = (E.up >= 1) & (E.dn >= 1); E["UPONLY"] = (E.up >= 1) & (E.dn == 0); E["DNONLY"] = (E.dn >= 1) & (E.up == 0)


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def desc(m):
    s = E[m]
    if len(s) < 20:
        return {"n": int(len(s))}
    return {"n": int(len(s)), "days": int(s.day.nunique()), "tickers": int(s.sym.nunique()), "A": r3(s.A.mean()), "A_median": r3(s.A.median()),
            "R": r3(s.R.mean()), "R_median": r3(s.R.median()), "up": r3((s.R > 0).mean() * 100)}


def paired(ma, mb):
    a = E[ma].groupby("day").A.mean(); b = E[mb].groupby("day").A.mean()
    both = a.index.intersection(b.index); diff = (a[both] - b[both]).to_numpy()
    out = {"paired_days": int(len(both)), "arm_tickers": int(E[ma].sym.nunique())}
    if len(both) >= 20:
        d = days[both.to_numpy()]
        out.update({"delta": r3(diff.mean()), "block_bound": r3(block_bound(diff, d, ALPHA, +1)), "day_bound": r3(day_bound(diff, d, ALPHA, +1)),
                    "months": pd.Series(diff).groupby(d.astype("U7")).mean().round(3).to_dict()})
        top = E[ma].sym.value_counts().index[:20]
        a2 = E[ma & ~E.sym.isin(top)].groupby("day").A.mean(); b2 = b.reindex(a2.index).dropna()
        out["top20_removed"] = r3((a2.reindex(b2.index) - b2).mean())
    return out


res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [LO, HI], "read_on": today, "lake": st.built,
       "tests": {"H1": paired(E.TURN, E.UPONLY), "H2": paired(E.TURN, pd.Series(True, index=E.index))},
       "arms": {"TURN": desc(E.TURN), "TURN_bright_up": desc(E.TURN & (E.up == 2)), "UPONLY": desc(E.UPONLY), "DNONLY": desc(E.DNONLY),
                "ALL": desc(pd.Series(True, index=E.index))},
       "bands_TURN": {bn: desc(E.TURN & (E.band == b)) for b, bn in enumerate(("<21", "21-89", ">=89"))},
       "turn_K_up": E[E.TURN].k_up.value_counts().sort_index().to_dict()}
for h, T in res["tests"].items():
    if MODE != "final":
        T["verdict"] = f"DESCRIPTIVE ({MODE})"; continue
    ok = ((T.get("delta") or -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and T["paired_days"] >= 150 and T["arm_tickers"] >= 100)
    T["verdict"] = "CONFIRMED" if ok else "NOT_CONFIRMED"
out = f"{H}/{ {'dryrun': 'DRYRUN', 'interim': 'RESULT_INTERIM', 'final': 'RESULT'}[MODE] }.json"
json.dump(res, open(out, "w"), indent=1, ensure_ascii=False, default=str)
log("done →", out, {h: (t.get("delta"), t.get("block_bound"), t.get("paired_days"), t.get("verdict")) for h, t in res["tests"].items()})
log("arms", {k: (v.get("A"), v.get("n")) for k, v in res["arms"].items()})
