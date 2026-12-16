"""EGROW_SPY_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → stock returns replaced by seeded noise; RA_DRY_LOOSE=1 opens the first test)
Monthly book: at each month-end (features.py rows) pick N = 20 names, equal weight; entry = open of the first session after the
month-end (same chain), exit = open of the first session after the NEXT month-end (or the chain's last close if it ends first).
  H1: top 20 by sue (names with a fresh event).          H2: names with accel, top 20 by g (YoY EPS change / price).
If fewer than 20 names qualify, the empty slots hold SPY. Cost 10 bp per side on traded weight. Stock returns are price-only.
Benchmark: SPY total return over the same open→open interval (dividends added on ex-dates).
Excess = book month return − SPY TR month return.
First test, each H on its own: MINE excess CAGR < +2.0 %/yr → STOP.
SUPPORTED = MINE and VERIFY excess CAGR > 0 & maxDD not worse than SPY by > 10 pp in either & block bootstrap (6-month blocks, 5000)
lower bound (α 0.025) of the mean monthly excess over MINE+VERIFY > 0. WEAK = both windows excess CAGR > 0, bound ≤ 0. Else NULL."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]; BAR = SPEC["bar_numbers"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
N = 20; COST = 0.001

bk = Book21(first="2004-01-02", last="2026-12-31"); D = bk.D.astype(str); o, c, ends = bk.o, bk.c, bk.ends_of
R = pd.read_parquet(f"{H}/data/rows.parquet")
months = sorted(R.month.unique()); med = R.groupby("month").d.first().to_dict()          # month-end date
alld = np.unique(D)
def next_session(d): i = np.searchsorted(alld, d, side="right"); return alld[i] if i < len(alld) else None
# SPY total return open→open
sp = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet"); sp["d"] = sp.d.astype(str); sp = sp.set_index("d")
dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet"); dv["d"] = pd.to_datetime(dv.ex_dividend_date).dt.strftime("%Y-%m-%d")
dv = dv.groupby("d").cash_amount.sum()
def spy_tr(a, b):
    if a not in sp.index or b not in sp.index: return np.nan
    dd_ = dv[(dv.index > a) & (dv.index <= b)]   # review S4: ex-dates in (a, b]
    return float((sp.loc[b, "open"] + dd_.sum()) / sp.loc[a, "open"] - 1)
def stock_ret(r, a, b):
    """entry open on session a, exit open on session b, same chain; chain end → last close."""
    e = r + 1
    if e >= ends[r] or D[e] != a: return np.nan
    j = np.searchsorted(D[e:ends[r]], b) + e
    if j < ends[r] and D[j] == b: x = o[j]
    else: x = c[ends[r] - 1] if j >= ends[r] else o[min(j, ends[r] - 1)]
    return float(x / o[e] - 1) if o[e] > 0 else np.nan

rng_dry = np.random.default_rng(3)
def book(select, n=N):
    out = []; prev = set()
    for k in range(len(months) - 1):
        m = months[k]; a = next_session(med[m]); b = next_session(med[months[k + 1]])
        assert pd.Period(months[k + 1]) == pd.Period(m) + 1, f'month gap {m}'
        if a is None or b is None: continue
        x = R[R.month == m]; pick = select(x)
        s = spy_tr(a, b); names = list(pick.row.to_numpy()); keys = set(pick.series)
        rets = [stock_ret(r, a, b) for r in names]
        rets = [s if not np.isfinite(v) else (rng_dry.normal(0.01, 0.1) if DRY else v) for v in rets]
        nsp = n - len(rets); port = (sum(rets) + nsp * s) / n
        turn = (len(keys - prev) + len(prev - keys)) / n; prev = keys
        out.append({"month": m, "entry": a, "exit": b, "port": port - COST * turn, "spy": s, "n": len(rets), "turn": turn,
                    "names": [str(z) for z in pick.series], "rets": rets})
    return pd.DataFrame(out)

def stats(df):
    if not len(df): return {}
    yrs = len(df) / 12; p = (1 + df.port).prod(); s = (1 + df.spy).prod()
    cp = (1 + df.port).cumprod(); cs = (1 + df.spy).cumprod()
    return {"months": len(df), "CAGR": round((p ** (1 / yrs) - 1) * 100, 2), "SPY_CAGR": round((s ** (1 / yrs) - 1) * 100, 2),
            "excess_CAGR": round(((p ** (1 / yrs)) - (s ** (1 / yrs))) * 100, 2),
            "Sharpe": round(float(df.port.mean() / df.port.std() * np.sqrt(12)), 3), "SPY_Sharpe": round(float(df.spy.mean() / df.spy.std() * np.sqrt(12)), 3),
            "maxDD": round(float((cp / cp.cummax() - 1).min() * 100), 1), "SPY_maxDD": round(float((cs / cs.cummax() - 1).min() * 100), 1),
            "months_beat_%": round(float((df.port > df.spy).mean() * 100), 1), "avg_names": round(float(df.n.mean()), 1), "turnover_per_yr": round(float(df.turn.mean() * 12), 2)}

def win(df, w): lo, hi = W[w]; return df[(df.entry >= lo) & (df.exit <= hi)]
def bbound(x, nb=5000, mb=6):
    x = np.asarray(x); n = len(x); rng = np.random.default_rng(SEED); I = np.empty((nb, n), np.int32)
    for b_ in range(nb):
        i = 0
        while i < n:
            s_ = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); I[b_, i:i + k] = (s_ + np.arange(k)) % n; i += k
    return round(float(np.percentile(x[I].mean(1), 100 * ALPHA) * 100), 3)

SEL = {"H1": lambda x: x[np.isfinite(x.sue)].nlargest(N, "sue"),
       "H2": lambda x: x[x.accel & np.isfinite(x.g)].nlargest(N, "g")}
DESC = {"H1_react_up": lambda x: x[np.isfinite(x.sue) & (x.react > 0)].nlargest(N, "sue"),
        "H1_react_down": lambda x: x[np.isfinite(x.sue) & (x.react <= 0)].nlargest(N, "sue"),
        "H1_top50": lambda x: x[np.isfinite(x.sue)].nlargest(50, "sue"),
        "H1_filed_by_month_end": lambda x: x[np.isfinite(x.sue) & x.filed_le_me].nlargest(N, "sue"),
        "H1_sue_le_10": lambda x: x[np.isfinite(x.sue) & (x.sue <= 10)].nlargest(N, "sue"),
        "H2_filed_by_month_end": lambda x: x[x.accel & np.isfinite(x.g) & x.filed_le_me].nlargest(N, "g")}
OUT = {"seal": SEAL, "dry": DRY}
for hn, f in SEL.items():
    B = book(f); r = {w: stats(win(B, w)) for w in W}
    mi = r["MINE"]["excess_CAGR"]; r["first_test_pass"] = bool(LOOSE or mi >= BAR["first_test"])
    mv = pd.concat([win(B, "MINE"), win(B, "VERIFY")]); r["bound_mean_monthly_excess_pp"] = bbound((mv.port - mv.spy).to_numpy())
    if r["first_test_pass"]:
        ok_dd = all(r[w]["maxDD"] >= r[w]["SPY_maxDD"] - 10 for w in ("MINE", "VERIFY"))
        pos = r["MINE"]["excess_CAGR"] > 0 and r["VERIFY"]["excess_CAGR"] > 0
        r["verdict"] = "SUPPORTED" if pos and ok_dd and r["bound_mean_monthly_excess_pp"] > 0 else ("WEAK" if pos else "NULL")
    else:
        r["verdict"] = "STOP"
    B["y"] = B.entry.str[:4]; yy = B.groupby("y").apply(lambda g: pd.Series({"port": ((1 + g.port).prod() - 1) * 100, "spy": ((1 + g.spy).prod() - 1) * 100}))
    r["by_year"] = {k: [round(v.port, 1), round(v.spy, 1)] for k, v in yy.iterrows()}
    r["years_beat_MV"] = f"{int(((yy.port > yy.spy) & (yy.index >= W['MINE'][0][:4]) & (yy.index <= '2021')).sum())}/{int(((yy.index >= W['MINE'][0][:4]) & (yy.index <= '2021')).sum())}"
    # concentration: contribution of each series over MINE+VERIFY (sum of ret/N)
    ex = mv.explode(["names", "rets"]); ctr = ex.groupby("names").rets.sum() / N
    tot = float((mv.port - mv.spy).sum()); top5 = ctr.sort_values(ascending=False).head(5)
    r["top5_names_MV"] = {k: round(float(v) * 100, 1) for k, v in top5.items()}
    drop = set(top5.index)
    mv2 = mv.copy(); mv2["port"] = [(sum((s if n in drop else v) for n, v in zip(nm, rt)) + (N - len(rt)) * s) / N - COST * t
                                    for nm, rt, s, t in zip(mv.names, mv.rets, mv.spy, mv.turn)]
    r["MV_excess_CAGR_top5_names_replaced_by_SPY"] = round(stats(mv2)["excess_CAGR"], 2)
    OUT[hn] = r; log(hn, {k: r[k] for k in r if k not in ("by_year",)})
    json.dump(OUT, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1, default=str)
OUT["descriptive"] = {}
for nm, f in DESC.items():
    B = book(f, 50 if nm == "H1_top50" else N)
    OUT["descriptive"][nm] = {w: stats(win(B, w)) for w in W}
OUT["final"] = {"H1": OUT["H1"]["verdict"], "H2": OUT["H2"]["verdict"]}
json.dump(OUT, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, default=str); log("done", OUT["final"])
