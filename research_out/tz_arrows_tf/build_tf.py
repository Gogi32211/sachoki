"""TZ_ARROWS_TF step 1 (user 2026-12-02 'TZ igivenairi kvleva isrebit … 1W da 1M ze' → 5-line plan → 'ki, daiwye').
Weekly (Mon-Fri) and monthly bars from the Analytics lake daily bars, per chain (Store.tid): open = first open, high = max, low = min,
close = last close. The period that contains the lake's last day is dropped (incomplete). T/Z codes = backend/signal_engine.compute_signals
on those bars (first bar of each chain → NONE). Each period bar is stamped on its LAST daily lake row (known at that close).
Contract: weekly codes vs the app's 1W codes (/api/bar_signals/<t>?tf=1w) on a fixed ticker list must agree ≥ 95 %, else exit 1.
usage: build_tf.py → data/tf_codes_1w.parquet, data/tf_codes_1m.parquet, CONTRACT.json"""
import os, sys, json, urllib.request
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
from signal_engine import compute_signals
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64)
days = pd.to_datetime(pd.Index([str(x)[:10] for x in st.days]))
B = pd.read_parquet(paths.BARS, columns=["ticker", "open", "high", "low", "close"])
dt = days[day]
wk = (dt - pd.to_timedelta(dt.weekday, unit="D")).values.astype("datetime64[D]").astype(np.int64)      # Monday of the week
mo = (dt.year * 12 + dt.month - 1).to_numpy().astype(np.int64)
last = days[-1]
LASTKEY = {"1w": int(np.datetime64((last - pd.Timedelta(days=last.weekday())).date(), "D").astype(np.int64)), "1m": int(last.year * 12 + last.month - 1)}
OUT = {}
for tf, key in (("1w", wk), ("1m", mo)):
    g = np.r_[True, (tid[1:] != tid[:-1]) | (key[1:] != key[:-1])]            # first row of each (chain, period)
    st_ = np.flatnonzero(g); en = np.r_[st_[1:] - 1, len(tid) - 1]
    o = B.open.to_numpy(float)[st_]; c = B.close.to_numpy(float)[en]
    hi = np.maximum.reduceat(B.high.to_numpy(float), st_); lo = np.minimum.reduceat(B.low.to_numpy(float), st_)
    P = pd.DataFrame({"row": en, "tid": tid[en], "key": key[en], "open": o, "high": hi, "low": lo, "close": c})
    P = P[P.key < LASTKEY[tf]].reset_index(drop=True)
    S = compute_signals(P[["open", "high", "low", "close"]])
    first = np.r_[True, P.tid.to_numpy()[1:] != P.tid.to_numpy()[:-1]]
    code = S.sig_name.to_numpy().astype(object); code[first] = "NONE"
    P["code"] = code; P["ticker"] = B.ticker.to_numpy()[P.row.to_numpy()]; P["d"] = days[day[P.row.to_numpy()]].strftime("%Y-%m-%d")
    P[["row", "tid", "key", "d", "ticker", "open", "high", "low", "close", "code"]].to_parquet(f"{H}/data/tf_codes_{tf}.parquet", index=False)
    vc = pd.Series(code).value_counts()
    OUT[tf] = {"bars": int(len(P)), "coded_share": round(float((P.code != "NONE").mean()), 3), "last_period_end": str(P.d.max()),
               "counts": {k: int(v) for k, v in vc.items()}}
    print(tf, OUT[tf]["bars"], "coded", OUT[tf]["coded_share"], "last", OUT[tf]["last_period_end"], flush=True)
    if tf == "1w":
        W = P
# contract: app 1W codes (label = Sunday before the week → +1 day = our Monday key)
TICK = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "JPM", "XOM", "JNJ", "PG", "KO", "PEP", "WMT", "HD", "BAC", "CVX", "PFE",
        "INTC", "CSCO", "ORCL", "AMD", "MU", "NFLX", "DIS", "NKE", "MCD", "CAT", "BA", "GE", "IBM", "QCOM", "TXN", "AMAT", "WAT", "ZS", "VST", "TOST", "UNH", "COST"]
rows = []
for t in TICK:
    try:
        d = json.load(urllib.request.urlopen(f"http://127.0.0.1:8080/api/bar_signals/{t}?tf=1w&bars=300", timeout=120))
    except Exception as e:
        print("contract fetch failed", t, e); continue
    bars = d if isinstance(d, list) else d.get("bars", [])
    for b in bars[:-1]:                                                       # last app bar = current (partial) week
        lab = pd.Timestamp(str(b.get("date"))[:10]); mon = lab + pd.Timedelta(days=(7 - lab.weekday()) % 7)   # Sunday → next Monday; Monday stays
        rows.append((t, int(np.datetime64(mon.date(), "D").astype(np.int64)), b.get("tz") or "NONE"))
A = pd.DataFrame(rows, columns=["ticker", "key", "app"])
Wt = W[W.ticker.isin(TICK)].sort_values("row").drop_duplicates(["ticker", "key"], keep="last")[["ticker", "key", "code"]]
J = A.merge(Wt, on=["ticker", "key"])
agree = float((J.app == J.code).mean()) if len(J) else 0.0
both = J[(J.app != "NONE") | (J.code != "NONE")]
CON = {"tickers": int(J.ticker.nunique()), "weeks_joined": int(len(J)), "app_rows": int(len(A)), "agree_all": round(agree, 4),
       "agree_coded_union": round(float((both.app == both.code).mean()), 4) if len(both) else None,
       "per_code": {k: round(float((g.app == g.code).mean()), 3) for k, g in both.groupby("app") if len(g) >= 20},
       "mismatch_sample": J[J.app != J.code].head(15).astype(str).values.tolist(), "pass": agree >= 0.95}
OUT["contract_1w_vs_app"] = CON
json.dump(OUT, open(f"{H}/CONTRACT.json", "w"), indent=1)
print("contract", {k: CON[k] for k in ("tickers", "weeks_joined", "agree_all", "agree_coded_union", "pass")}, flush=True)
sys.exit(0 if CON["pass"] else 1)
