"""SEC_EVENTS — point-in-time SEC filing state for every lake row (ticker, d).

Built 2026-12-11 (user "ki, daiwye orive") for the gainers-direction question: GAINERS_PRE_V1 showed that volume energy
predicts the size of a move, not its sign. Direction needs catalysts and supply, so this store adds:
  catalysts   8-K (with items) and 6-K (foreign issuers) filed on the session
  supply      effective S-3/F-3 shelf, S-1/F-1 effect, 424B takedowns, pending registrations, 8-K 3.02 (PIPE)
  distress    NT 10-K/10-Q/20-F, 8-K 3.01 (listing deficiency), reverse splits
  size        shares outstanding (XBRL cover page) → market cap and float rotation (volume / shares)

Sources (all already on disk, free):
  sec/submissions.zip   EDGAR bulk filing lists. acceptanceDateTime is UTC: MSFT 2.02 8-Ks accept 20:0xZ in summer and
                        21:0xZ in winter = 16:0x ET.
  sec/companyfacts.zip  XBRL: dei:EntityCommonStockSharesOutstanding (fallback us-gaap:CommonStockSharesOutstanding).
  sec/form345/*.zip     SUBMISSION.tsv: ISSUERCIK + ISSUERTRADINGSYMBOL at filing time = point-in-time sym ↔ cik, 2006+.
  massive/8k_disclosures, massive/form4   tickers + cik at filing time (2020+ / 2026).
  massive/cik_ticker.json + submissions 'tickers'                         current mapping.
  massive/splits/splits_all.parquet       split record → raw price and today-basis share counts.
  analytics_lake/bars_1d.parquet          split-adjusted to today's basis; ticker = chain id, sym = raw symbol of the day.

Knowability: a filing belongs to session t if accepted in (16:00 ET of the previous session, 16:00 ET of t]. After the
close it belongs to the next session. A share count is known at its filing's acceptance (accn join), else filed + 1 day.

Outputs → research_features/sec_events/: evidence.parquet, cik_meta.parquet, filings.parquet, shares.parquet,
segments.parquet, daily.parquet, CONTRACT.json
usage: .venv/bin/python sec_events.py [evidence|filings|shares|daily|all]
"""
from __future__ import annotations

import glob, gzip, io, json, os, re, sys, time, zipfile
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import numpy as np
import orjson
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SRC = "/Volumes/QUANT_RESEARCH/source_data"
SEC = f"{SRC}/sec"
MAS = f"{SRC}/massive"
LAKE = f"{SRC}/analytics_lake/bars_1d.parquet"
OUT = f"{SRC}/research_features/sec_events"
ET = ZoneInfo("America/New_York")
BIG = 1 << 20                                    # key = code * BIG + day (days since 1970 < 2^20 until 4840)

NEWS = {"8-K", "8-K/A", "6-K", "6-K/A"}
REG_BASE = {"S-1", "F-1", "S-3", "F-3", "S-3ASR", "F-3ASR", "S-1MEF", "F-1MEF", "S-3MEF", "F-3MEF", "S-4", "F-4", "S-8"}
REG = REG_BASE | {"S-1/A", "F-1/A", "S-3/A", "F-3/A", "S-4/A", "F-4/A", "EFFECT", "RW", "POS AM"}
PROS = {"424B1", "424B3", "424B4", "424B5", "424B7"}          # 424B2 = mostly bank structured notes → left out
DISTRESS = {"NT 10-K", "NT 10-Q", "NT 20-F", "25-NSE", "15-12B", "15-12G", "15-15D"}
PERIODIC = {"10-K", "10-Q", "20-F", "40-F", "10-K/A", "10-Q/A", "20-F/A", "10-KT", "10-QT"}
PROXY = {"DEF 14A", "PRE 14A", "DEF 14C", "PRE 14C"}
KEEP = NEWS | REG | PROS | DISTRESS | PERIODIC | PROXY
ITEM_BITS = {"1.01": 1, "1.02": 2, "2.02": 4, "3.01": 8, "3.02": 16, "5.03": 32, "7.01": 64, "8.01": 128,
             "2.01": 256, "5.02": 512}

SYM_RE = re.compile(r"^[A-Z]{1,5}(\.[A-Z]{1,2})?$")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def clean_sym(s):
    if not isinstance(s, str):
        return None
    s = s.strip().upper()
    for p in ("NASDAQ:", "NYSE:", "NYSEAMERICAN:", "NYSE AMERICAN:", "AMEX:", "OTC:", "OTCQB:", "OTCQX:", "NASDAQ ", "NYSE "):
        if s.startswith(p):
            s = s[len(p):].strip()
    s = re.sub(r"^([A-Z]{1,5})[-/ ]([A-Z]{1,2})$", r"\1.\2", s)
    return s if SYM_RE.match(s) else None


def day_int(s):
    """'YYYY-MM-DD' (Series/array) → int32 days since 1970."""
    return (pd.to_datetime(s, errors="coerce").values.astype("datetime64[D]").astype("int64")).astype("int64")


# ── 1. evidence: (sym, cik, date) observations from filings that carry both ──────────────────────────────────────────
def build_evidence():
    parts = []
    for z in sorted(glob.glob(f"{SEC}/form345/*_form345.zip")):
        with zipfile.ZipFile(z) as zf:
            d = pd.read_csv(io.BytesIO(zf.read("SUBMISSION.tsv")), sep="\t", dtype=str,
                            usecols=["FILING_DATE", "ISSUERCIK", "ISSUERTRADINGSYMBOL"], on_bad_lines="skip")
        d = pd.DataFrame({"sym": d.ISSUERTRADINGSYMBOL.map(clean_sym), "cik": pd.to_numeric(d.ISSUERCIK, errors="coerce"),
                          "day": day_int(pd.to_datetime(d.FILING_DATE, format="%d-%b-%Y", errors="coerce")), "src": 1})
        parts.append(d)
    log("form345", sum(len(p) for p in parts))

    def massive_pages(ds, tick_key, cik_key, min_date=None, from_end=False):
        rows = []
        fs = sorted(glob.glob(f"{MAS}/{ds}/page_*.jsonl.gz"))
        if from_end:
            fs = fs[::-1]
        for f in fs:
            got_old = False
            for line in gzip.open(f, "rt"):
                r = orjson.loads(line)
                fd = r.get("filing_date") or ""
                if min_date and fd < min_date:
                    got_old = True
                    continue
                for t in r.get(tick_key) or []:
                    rows.append((t, r.get(cik_key), fd))
            if from_end and got_old:
                break
        d = pd.DataFrame(rows, columns=["sym", "cik", "fd"])
        return pd.DataFrame({"sym": d.sym.map(clean_sym), "cik": pd.to_numeric(d.cik, errors="coerce"), "day": day_int(d.fd)})

    k8 = massive_pages("8k_disclosures", "tickers", "cik"); k8["src"] = 2
    f4 = massive_pages("form4", "tickers", "issuer_cik", min_date="2025-10-01", from_end=True); f4["src"] = 3
    log("8k", len(k8), "form4 recent", len(f4))
    parts += [k8, f4]
    ev = pd.concat(parts, ignore_index=True).dropna(subset=["sym", "cik"])
    ev = ev[ev.day > 0]
    ev["cik"] = ev.cik.astype("int64")
    g = ev.groupby(["sym", "cik"]).agg(first=("day", "min"), last=("day", "max"), n=("day", "size"),
                                         srcs=("src", lambda s: int(np.bitwise_or.reduce(1 << s.unique())))).reset_index()
    cur = json.load(open(f"{MAS}/cik_ticker.json"))
    c = pd.DataFrame([(clean_sym(t), int(k)) for k, t in cur.items()], columns=["sym", "cik"]).dropna()
    c["cur"] = True
    g = g.merge(c, on=["sym", "cik"], how="outer")
    g["cur"] = g.cur.fillna(False).astype(bool)
    g["n"] = g.n.fillna(0).astype("int64")
    os.makedirs(OUT, exist_ok=True)
    g.to_parquet(f"{OUT}/evidence.parquet", index=False)
    log("evidence pairs", len(g), "ciks", g.cik.nunique(), "syms", g.sym.nunique())
    return g


# ── 2. filings from the EDGAR bulk submissions (only evidence CIKs) ──────────────────────────────────────────────────
FORM_LIST = sorted(KEEP)
FORM_CODE = {f: i for i, f in enumerate(FORM_LIST)}


def acc_int(a):
    return int(a.replace("-", "")) if a else 0


def fileno_int(f):
    d = re.sub(r"\D", "", f or "")
    return int(d) if d and len(d) <= 18 else 0


def item_bits(it):
    b = 0
    for x in (it or "").split(","):
        b |= ITEM_BITS.get(x.strip(), 0)
    return b


def build_filings():
    from array import array
    ev = pd.read_parquet(f"{OUT}/evidence.parquet")
    want = set(int(x) for x in ev.cik.unique())
    zf = zipfile.ZipFile(f"{SEC}/submissions.zip")
    A = {k: array("q") for k in ("cik", "acc", "form", "fday", "accs", "bits", "fileno")}
    dcache, meta = {}, []
    epoch = datetime(1970, 1, 1)

    def dday(s):
        v = dcache.get(s)
        if v is None:
            v = dcache[s] = (datetime.strptime(s, "%Y-%m-%d") - epoch).days
        return v

    def take(cik, rec):
        forms = rec.get("form") or []
        fd = rec.get("filingDate") or []
        acc, t, fn = rec["accessionNumber"], rec["acceptanceDateTime"], rec["fileNumber"]
        items = rec.get("items") or [""] * len(forms)
        for i, f in enumerate(forms):
            c = FORM_CODE.get(f)
            if c is None or fd[i] < "2001-01-01":
                continue
            A["cik"].append(cik); A["acc"].append(acc_int(acc[i])); A["form"].append(c); A["fday"].append(dday(fd[i]))
            ts = t[i]
            A["accs"].append(int((datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S") - epoch).total_seconds()) if ts else -1)
            A["bits"].append(item_bits(items[i])); A["fileno"].append(fileno_int(fn[i]))
        return min(fd) if fd else None

    t0 = time.time(); nmain = 0
    for nm in zf.namelist():
        m = re.match(r"CIK(\d{10})(-submissions-\d+)?\.json$", nm)
        if not m:
            continue
        cik = int(m.group(1))
        if cik not in want:
            continue
        j = orjson.loads(zf.read(nm))
        if m.group(2):
            meta.append((cik, None, None, None, take(cik, j), None))
        else:
            nmain += 1
            meta.append((cik, j.get("name"), ",".join(j.get("tickers") or []), j.get("sic"),
                         take(cik, j["filings"]["recent"]), j.get("category")))
    log("submissions parsed", nmain, "main files,", len(A["cik"]), "filings kept,", round(time.time() - t0), "s")
    F = pd.DataFrame({k: np.frombuffer(v, dtype="int64") for k, v in A.items()})
    F["form"] = pd.Categorical.from_codes(F.form.to_numpy(), FORM_LIST)
    sec = F.pop("accs")
    F["acc_et"] = pd.to_datetime(sec.where(sec >= 0), unit="s", utc=True).dt.tz_convert(ET).dt.tz_localize(None)
    F["fday"] = F.fday.astype("int32"); F["bits"] = F.bits.astype("int16")
    F.to_parquet(f"{OUT}/filings.parquet", index=False)
    M = pd.DataFrame(meta, columns=["cik", "name", "tickers", "sic", "first_filing", "category"])
    M = M.groupby("cik").agg(name=("name", "first"), tickers=("tickers", "first"), sic=("sic", "first"),
                             first_filing=("first_filing", "min"), category=("category", "first")).reset_index()
    M.to_parquet(f"{OUT}/cik_meta.parquet", index=False)
    log("filings", len(F), "ciks", F.cik.nunique(), "| meta", len(M), "| forms", F.form.value_counts().head(14).to_dict())


# ── 3. shares outstanding (XBRL companyfacts) ────────────────────────────────────────────────────────────────────────
def build_shares():
    ev = pd.read_parquet(f"{OUT}/evidence.parquet")
    want = set(int(x) for x in ev.cik.unique())
    zf = zipfile.ZipFile(f"{SEC}/companyfacts.zip")
    rows = []
    for nm in zf.namelist():
        m = re.match(r"CIK(\d{10})\.json$", nm)
        if not m or int(m.group(1)) not in want:
            continue
        cik = int(m.group(1))
        facts = orjson.loads(zf.read(nm)).get("facts", {})
        for tax, con, src in (("dei", "EntityCommonStockSharesOutstanding", 1), ("us-gaap", "CommonStockSharesOutstanding", 2)):
            for u in facts.get(tax, {}).get(con, {}).get("units", {}).get("shares", []):
                rows.append((cik, u.get("end"), u.get("filed"), acc_int(u.get("accn")), u.get("form"), float(u.get("val") or 0), src))
    S = pd.DataFrame(rows, columns=["cik", "end", "filed", "acc", "form", "val", "src"])
    S = S[S.val > 0]
    # one value per (cik, acc): dei first, latest 'end', max val on ties
    S = S.sort_values(["cik", "acc", "src", "end", "val"], ascending=[True, True, True, False, False])
    S = S.drop_duplicates(["cik", "acc"])
    S.to_parquet(f"{OUT}/shares.parquet", index=False)
    log("shares", len(S), "ciks", S.cik.nunique(), "dei share", round((S.src == 1).mean(), 3))


# ── 4. daily: map every lake row to a cik and compute the as-of state ───────────────────────────────────────────────
def _segments(ev, meta, lake_runs, today):
    """Per sym, non-overlapping [lo, hi] day ranges → cik. Core = evidence span; pads 400 d into gaps (midpoint split)."""
    first_fil = dict(zip(meta.cik, day_int(meta.first_filing)))
    segs = []
    PAD = 400
    form345_start = int(day_int(pd.Series(["2006-01-01"]))[0])
    for sym, g in ev.groupby("sym", sort=False):
        iv = []
        for r in g.itertuples(index=False):
            if r.n > 0:
                lo, hi = int(r.first), int(r.last)
                if r.cur:
                    hi = today
                ff = first_fil.get(r.cik, -1)
                if lo <= form345_start + 365 and ff > 0:   # evidence starts with the data → may extend back
                    lo = min(lo, ff)
            else:                                          # current-only mapping
                run = lake_runs.get(sym)
                if run is None:
                    continue
                ff = first_fil.get(r.cik, -1)
                lo = max(run, ff - 30) if ff > 0 else run
                hi = today
            iv.append([lo, hi, int(r.n), int(r.cik), 1 if r.n > 0 else 2])
        if not iv:
            continue
        iv.sort(key=lambda x: (x[0], -x[2]))
        res = []
        for x in iv:                                       # resolve core overlaps: larger n keeps the overlap
            if res and x[0] <= res[-1][1]:
                p = res[-1]
                if p[3] == x[3]:
                    p[1] = max(p[1], x[1]); p[2] += x[2]; continue
                if x[1] <= p[1] and p[2] >= x[2]:
                    continue                               # contained and weaker → drop
                if p[2] >= x[2]:
                    x[0] = p[1] + 1
                else:
                    p[1] = x[0] - 1
                if p[1] < p[0]:
                    res.pop()
                if x[1] < x[0]:
                    continue
            res.append(x)
        for i, x in enumerate(res):                         # pads into gaps
            lo_lim = res[i - 1][1] + 1 if i else -10**6
            hi_lim = res[i + 1][0] - 1 if i + 1 < len(res) else 10**7
            lo_p, hi_p = x[0] - PAD, x[1] + PAD
            if i and lo_p <= res[i - 1][1] + PAD:          # shared gap → split at midpoint
                lo_p = (res[i - 1][1] + x[0]) // 2 + 1
            if i + 1 < len(res) and hi_p >= res[i + 1][0] - PAD:
                hi_p = (x[1] + res[i + 1][0]) // 2
            segs.append((sym, max(lo_p, lo_lim), min(hi_p, hi_lim), x[3], x[4], x[0], x[1]))
    return pd.DataFrame(segs, columns=["sym", "lo", "hi", "cik", "q", "core_lo", "core_hi"])


def _asof(ev_key, row_key, same_code_ev, same_code_row):
    """index of the last event with key ≤ row key and the same code, else −1."""
    j = np.searchsorted(ev_key, row_key, side="right") - 1
    ok = (j >= 0)
    ok[ok] = same_code_ev[j[ok]] == same_code_row[ok]
    return np.where(ok, j, -1)


def build_daily():
    t0 = time.time()
    T = pq.read_table(LAKE, columns=["ticker", "d", "sym", "close", "volume", "type"],
                      read_dictionary=["ticker", "d", "sym", "type"])
    tick = T.column("ticker").combine_chunks(); dd = T.column("d").combine_chunks(); sy = T.column("sym").combine_chunks()
    ty = T.column("type").combine_chunks()
    tk_codes = tick.indices.to_numpy().astype("int64"); tk_names = np.array(tick.dictionary.to_pylist(), dtype=object)
    d_codes = dd.indices.to_numpy(); d_vals = day_int(pd.Series(dd.dictionary.to_pylist()))
    day = d_vals[d_codes].astype("int64")
    sy_codes = sy.indices.to_numpy().astype("int64"); sy_names = np.array(sy.dictionary.to_pylist(), dtype=object)
    ty_names = np.array(ty.dictionary.to_pylist(), dtype=object); ty_codes = ty.indices.to_numpy()
    is_adr = ty_codes == (list(ty_names).index("ADRC") if "ADRC" in ty_names else -9)
    is_cs = np.isin(ty_codes, [i for i, t in enumerate(ty_names) if t in ("CS", "CS*")])
    close = T.column("close").to_numpy().astype("float64"); vol = T.column("volume").to_numpy().astype("float64")
    del T
    n = len(day)
    log("lake rows", n, round(time.time() - t0), "s")
    cal = np.unique(day)
    today = int(cal[-1])

    # sym's latest run start (for current-only mappings); orow = rows sorted by (sym, day)
    rkey = sy_codes * BIG + day
    orow = np.argsort(rkey, kind="stable"); rk_sorted = rkey[orow]
    s_sorted = sy_codes[orow]
    lastpos = np.r_[np.nonzero(np.diff(s_sorted))[0], n - 1]
    lt = np.full(len(sy_names), -1, dtype="int64"); lt[s_sorted[lastpos]] = tk_codes[orow[lastpos]]
    msk = tk_codes == lt[sy_codes]
    run0 = np.full(len(sy_names), 1 << 40, dtype="int64"); np.minimum.at(run0, sy_codes[msk], day[msk])
    lake_runs = {sy_names[k]: int(run0[k]) for k in range(len(sy_names)) if run0[k] < (1 << 40)}
    del s_sorted, msk

    ev = pd.read_parquet(f"{OUT}/evidence.parquet")
    meta = pd.read_parquet(f"{OUT}/cik_meta.parquet")
    ev = ev[ev.cik.isin(set(meta.cik))]
    seg = _segments(ev, meta, lake_runs, today)
    seg.to_parquet(f"{OUT}/segments.parquet", index=False)
    log("segments", len(seg), "syms", seg.sym.nunique())

    # row → cik via (sym, day) segments
    sym_index = {s: i for i, s in enumerate(sy_names)}
    seg = seg[seg.sym.isin(sym_index)]
    sc = seg.sym.map(sym_index).to_numpy().astype("int64")
    skey = sc * BIG + seg.lo.clip(lower=0).to_numpy()
    o = np.argsort(skey, kind="stable"); skey = skey[o]
    s_hi = seg.hi.to_numpy()[o]; s_cik = seg.cik.to_numpy()[o]; s_q = seg.q.to_numpy()[o]; s_sc = sc[o]
    j = _asof(skey, rkey, s_sc, sy_codes)
    hit = (j >= 0)
    hit[hit] = day[hit] <= s_hi[j[hit]]
    cik = np.where(hit, s_cik[np.where(j >= 0, j, 0)], -1).astype("int64")
    mapq = np.where(hit, s_q[np.where(j >= 0, j, 0)], 0).astype("int8")
    log("mapped rows", round(hit.mean(), 4))

    # chain split factor F(t) = Π_{splits s on the chain, exec > t} (to/from) → raw = adj × F
    sp = pd.read_parquet(f"{MAS}/splits/splits_all.parquet")
    sp = sp[(sp.split_from > 0) & (sp.split_to > 0)]
    sp["sym"] = sp.ticker.map(clean_sym); sp = sp.dropna(subset=["sym"])
    sp["day"] = day_int(sp.execution_date)
    sp = sp[sp.sym.isin(sym_index) & (sp.day <= today)]          # future-dated splits are not in the prices yet
    # chain of the split = chain holding that sym on the nearest row within ±5 days
    sp_sc = sp.sym.map(sym_index).to_numpy().astype("int64"); sp_key = sp_sc * BIG + sp.day.to_numpy()
    jj = np.searchsorted(rk_sorted, sp_key, side="left")
    jj = np.clip(jj, 0, n - 1)
    rr = orow[jj]
    okc = (sy_codes[rr] == sp_sc) & (np.abs(day[rr] - sp.day.to_numpy()) <= 5)
    sp = sp.assign(chain=np.where(okc, tk_codes[rr], -1)).query("chain >= 0")
    sp = sp.drop_duplicates(["chain", "day"])
    sp["lr"] = np.log(sp.split_to / sp.split_from)
    sp = sp.sort_values(["chain", "day"])
    sp["suf"] = sp.iloc[::-1].groupby("chain").lr.cumsum().iloc[::-1]   # Σ log ratio from this split to the chain end
    c_key = sp.chain.to_numpy() * BIG + sp.day.to_numpy()
    c_suf = sp.suf.to_numpy(); c_ch = sp.chain.to_numpy()

    def factor(chain, d):
        """F = exp(Σ lr over chain splits with exec day > d)."""
        k = chain * BIG + d
        i = np.searchsorted(c_key, k, side="right")
        i2 = np.clip(i, 0, len(c_key) - 1)
        ok = (i < len(c_key)) & (c_ch[i2] == chain)
        return np.where(ok, np.exp(c_suf[i2]), 1.0)

    F_t = factor(tk_codes, day)
    raw_close = close * F_t
    rs = sp[sp.split_from > sp.split_to]
    rs_key = rs.chain.to_numpy() * BIG + rs.day.to_numpy()
    jr = _asof(rs_key, tk_codes * BIG + day, rs.chain.to_numpy(), tk_codes)
    rs_age = np.where(jr >= 0, day - rs.day.to_numpy()[np.where(jr >= 0, jr, 0)], -1).astype("int32")
    log("split factors", len(sp), "chains", sp.chain.nunique(), "| reverse", len(rs))

    # filings → knowable session ks
    Fl = pd.read_parquet(f"{OUT}/filings.parquet")
    acc = pd.to_datetime(Fl.acc_et)
    late = (acc.dt.hour >= 16).fillna(False).astype(int)
    cand_acc = (acc.dt.normalize() + pd.to_timedelta(late, unit="D")).values.astype("datetime64[D]").astype("int64")
    cand = np.where(acc.notna(), cand_acc, Fl.fday.to_numpy().astype("int64") + 1)
    ki = np.clip(np.searchsorted(cal, cand, side="left"), 0, len(cal) - 1)
    # before the lake starts: keep the calendar day; after the last lake day: keep the future day (no lake row sees it yet,
    # instead of clipping an after-close filing onto the last session = right-edge lookahead, fixed 2026-12-11)
    Fl["ks"] = np.where((cand < cal[0]) | (cand > cal[-1]), cand, cal[ki])
    intraday = acc.notna() & (acc.dt.normalize().values.astype("datetime64[D]").astype("int64") == Fl.ks.values) & \
        ((acc.dt.hour * 60 + acc.dt.minute) >= 570) & (acc.dt.hour < 16)
    Fl["pre"] = ~intraday
    # registration form behind each EFFECT (same file number)
    base = Fl[Fl.form.isin(REG_BASE)].sort_values("ks").drop_duplicates(["cik", "fileno"])[["cik", "fileno", "form", "ks"]]
    base = base.rename(columns={"form": "reg_form", "ks": "reg_ks"})
    eff = Fl[Fl.form == "EFFECT"].merge(base, on=["cik", "fileno"], how="left")
    shelf_ev = pd.concat([eff[eff.reg_form.isin(["S-3", "F-3", "S-3MEF", "F-3MEF"])][["cik", "ks"]],
                          Fl[Fl.form.isin(["S-3ASR", "F-3ASR"])][["cik", "ks"]]])
    s1_ev = eff[eff.reg_form.isin(["S-1", "F-1", "S-1MEF", "F-1MEF"])][["cik", "ks"]]
    log("EFFECT", len(eff), "linked", round(eff.reg_form.notna().mean(), 3), "| shelf", len(shelf_ev), "s1", len(s1_ev))

    row_key = cik * BIG + day
    def age_of(evdf, name):
        e = evdf[["cik", "ks"]].dropna().astype("int64").drop_duplicates().sort_values(["cik", "ks"])
        k = e.cik.to_numpy() * BIG + e.ks.to_numpy()
        j = _asof(k, row_key, e.cik.to_numpy(), cik)
        j[cik < 0] = -1
        out = np.where(j >= 0, day - e.ks.to_numpy()[np.where(j >= 0, j, 0)], -1).astype("int32")
        log(f"  {name}: events {len(e)}, rows with any {round((out >= 0).mean(), 4)}")
        return out

    feats = {}
    feats["shelf_age"] = age_of(shelf_ev, "shelf")
    feats["s1_age"] = age_of(s1_ev, "s1_effect")
    feats["b424_age"] = age_of(Fl[Fl.form.isin(PROS)], "424B")
    feats["b5_age"] = age_of(Fl[Fl.form == "424B5"], "424B5")
    feats["pipe_age"] = age_of(Fl[(Fl.bits & 16) > 0], "8-K 3.02")
    feats["defic_age"] = age_of(Fl[(Fl.bits & 8) > 0], "8-K 3.01")
    feats["nt_age"] = age_of(Fl[Fl.form.isin({"NT 10-K", "NT 10-Q", "NT 20-F"})], "NT late")
    feats["news_age"] = age_of(Fl[Fl.form.isin(NEWS)], "8-K/6-K")

    # same-session catalyst filings
    nw = Fl[Fl.form.isin(NEWS)].groupby(["cik", "ks"]).agg(news_t=("acc", "size"), pre=("pre", "sum"),
                                                          bits=("bits", lambda b: int(np.bitwise_or.reduce(b.to_numpy())))).reset_index()
    nk = nw.cik.to_numpy() * BIG + nw.ks.to_numpy()
    ix = np.searchsorted(nk, row_key)
    ix2 = np.clip(ix, 0, max(len(nk) - 1, 0))
    m = (ix < len(nk)) & (nk[ix2] == row_key) & (cik >= 0)
    feats["news_t"] = np.where(m, nw.news_t.to_numpy()[ix2], 0).astype("int8")
    feats["news_pre_t"] = np.where(m, nw.pre.to_numpy()[ix2], 0).astype("int8")
    feats["items_t"] = np.where(m, nw.bits.to_numpy()[ix2], 0).astype("int16")
    # 8-K/6-K count in the last 30 calendar days (by ks)
    e = Fl[Fl.form.isin(NEWS)][["cik", "ks"]].astype("int64").sort_values(["cik", "ks"])
    ek = e.cik.to_numpy() * BIG + e.ks.to_numpy()
    cnt = np.searchsorted(ek, row_key, side="right") - np.searchsorted(ek, row_key - 30, side="right")
    feats["news_30"] = np.where(cik >= 0, cnt, 0).astype("int16")

    # pending registrations (base S-1/F-1/S-3/F-3 filed, not yet effective / withdrawn, ≤ 180 days)
    effk = eff.groupby(["cik", "fileno"]).ks.min().rename("eff_ks")
    rwk = Fl[Fl.form == "RW"].groupby(["cik", "fileno"]).ks.min().rename("rw_ks")
    pb = Fl[Fl.form.isin({"S-1", "F-1", "S-3", "F-3"})].sort_values("ks").drop_duplicates(["cik", "fileno"])
    pb = pb.join(effk, on=["cik", "fileno"]).join(rwk, on=["cik", "fileno"])
    end = np.fmin(np.fmin(pb.eff_ks.fillna(1e9), pb.rw_ks.fillna(1e9)), pb.ks + 180).astype("int64")
    pe = pd.DataFrame({"cik": np.r_[pb.cik.to_numpy(), pb.cik.to_numpy()], "k": np.r_[pb.ks.to_numpy(), end],
                       "v": np.r_[np.ones(len(pb), int), -np.ones(len(pb), int)]})
    pe = pe.groupby(["cik", "k"]).v.sum().reset_index().sort_values(["cik", "k"])
    pe["cum"] = pe.v.cumsum()
    pk = pe.cik.to_numpy() * BIG + pe.k.to_numpy()
    jp = _asof(pk, row_key, pe.cik.to_numpy(), cik)
    feats["pend_n"] = np.where((jp >= 0) & (cik >= 0), pe.cum.to_numpy()[np.where(jp >= 0, jp, 0)], 0).clip(0, 127).astype("int8")
    log("pending registrations", len(pb), "| rows with pending", round((feats["pend_n"] > 0).mean(), 4))

    # shares (known at the filing's acceptance → ks; fallback filed + 1)
    S = pd.read_parquet(f"{OUT}/shares.parquet")
    S = S.merge(Fl[["acc", "ks"]].drop_duplicates("acc"), on="acc", how="left")
    fcand = day_int(S.filed) + 1
    fb = np.clip(np.searchsorted(cal, fcand, side="left"), 0, len(cal) - 1)
    S["ks"] = np.where(S.ks.notna(), S.ks, np.where(fcand > cal[-1], fcand, cal[fb])).astype("int64")
    S["eday"] = day_int(S.end)
    S = S[S.eday > 0].sort_values(["cik", "ks", "eday"]).drop_duplicates(["cik", "ks"], keep="last")
    sk = S.cik.to_numpy() * BIG + S.ks.to_numpy()
    js = _asof(sk, row_key, S.cik.to_numpy(), cik)
    js[cik < 0] = -1
    have = js >= 0
    jsz = np.where(have, js, 0)
    sh_raw = np.where(have, S.val.to_numpy()[jsz], np.nan)
    e_day = np.where(have, S.eday.to_numpy()[jsz], 0).astype("int64")
    sh_tb = sh_raw * factor(tk_codes, e_day)                         # today's basis = same basis as lake prices
    sh_lag = np.where(have, day - e_day, -1).astype("int32")
    bad = (sh_tb < 1e4) | (sh_tb > 5e10) | is_adr | (sh_lag > 500)   # stale counts miss later dilution (AXG: 801 d)
    sh_tb = np.where(bad, np.nan, sh_tb)
    mcap = sh_tb * close
    rot = vol / sh_tb
    log("shares as-of", round(have.mean(), 4), "| usable", round(np.isfinite(sh_tb).mean(), 4))

    out = pa.table({
        "ticker": pa.DictionaryArray.from_arrays(pa.array(tk_codes.astype("int32")), pa.array(tk_names.tolist())),
        "d": pa.array(day.astype("int32")).cast(pa.date32()),
        "sym": pa.DictionaryArray.from_arrays(pa.array(sy_codes.astype("int32")), pa.array(sy_names.tolist())),
        "cik": pa.array(cik.astype("int32")), "mapq": pa.array(mapq),
        "raw_close": pa.array(raw_close.astype("float32")), "rs_age": pa.array(rs_age),
        **{k: pa.array(v) for k, v in feats.items()},
        "shares": pa.array(sh_tb.astype("float32")), "sh_lag": pa.array(sh_lag),
        "mcap": pa.array(mcap.astype("float32")), "rot": pa.array(rot.astype("float32")),
    })
    pq.write_table(out, f"{OUT}/daily.parquet.tmp", row_group_size=2_000_000)
    os.replace(f"{OUT}/daily.parquet.tmp", f"{OUT}/daily.parquet")              # atomic: readers never see a half file
    # contract
    yr = (day.astype("datetime64[D]").astype("datetime64[Y]").astype(int) + 1970)
    cs = is_cs
    rb = np.digitize(raw_close, [1, 5, 20])
    con = {"built": datetime.now().isoformat(timespec="seconds"), "rows": int(n), "lake_last_day": str(np.datetime64(today, "D")),
           "sec_submissions_asof": time.strftime("%Y-%m-%d", time.localtime(os.path.getmtime(f"{SEC}/submissions.zip"))),
           "filings_last_accept_et": str(pd.to_datetime(Fl.acc_et).max()),                 # moves with the nightly SEC update
           "mapped_share_cs_by_year": {int(y): round(float(hit[cs & (yr == y)].mean()), 3) for y in np.unique(yr)},
           "mapped_share_cs_by_rawband": {["<1", "1-5", "5-20", ">=20"][b]: round(float(hit[cs & (rb == b)].mean()), 3) for b in range(4)},
           "shares_usable_mapped": round(float(np.isfinite(sh_tb[hit]).mean()), 3),
           "rows_with_shelf_le_3y": round(float(((feats["shelf_age"] >= 0) & (feats["shelf_age"] <= 1095)).mean()), 4),
           "timezone": "acceptanceDateTime is UTC (MSFT 2.02 8-K 20:0xZ summer / 21:0xZ winter = 16:0x ET)"}
    json.dump(con, open(f"{OUT}/CONTRACT.json", "w"), indent=1)
    log("daily written", n, "rows,", round(time.time() - t0), "s"); log(json.dumps(con)[:900])


# ── 5. nightly update: EDGAR daily index → per-CIK submissions JSON → append; shares via XBRL frames ─────────────────
def update(overlap_days=4):
    """Free SEC endpoints, ≤ 9 requests/s with the User-Agent from sec_contact (contact address stays in backend/.env).
    1. form.YYYYMMDD.idx for every weekday since (last stored filing day − overlap) → CIKs that filed a KEEP form.
    2. data.sec.gov/submissions/CIK….json for those CIKs → new filings (dedupe on accession), current tickers.
       A CIK we never saw that now has a ticker joins the evidence as a current mapping (new listings).
    3. XBRL frames dei:EntityCommonStockSharesOutstanding for the current and previous calendar quarter → shares."""
    import requests
    from datetime import date, timedelta
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import sec_contact
    ua = sec_contact.sec_user_agent()
    if ua == getattr(sec_contact, "_FALLBACK", None):
        log("update: SKIPPED — SEC_USER_AGENT is not set in backend/.env (SEC answers 403 without a contact address); "
            "filings stay as of the last update, daily is still rebuilt for the new lake rows")
        return
    s = requests.Session(); s.headers.update({"User-Agent": ua, "Accept-Encoding": "gzip, deflate"})
    last_t = [0.0]

    def get(url):
        for k in range(4):
            w = 0.115 - (time.time() - last_t[0])
            if w > 0:
                time.sleep(w)
            last_t[0] = time.time()
            try:
                r = s.get(url, timeout=30)
            except Exception:
                time.sleep(2 + 3 * k); continue
            if r.status_code == 404:
                return None
            if r.status_code == 403:
                # a missing Archives file (holiday daily-index, e.g. Veterans Day) is S3 "AccessDenied" XML, not 404
                if "<Code>AccessDenied</Code>" in r.text[:400]:
                    return None
                raise RuntimeError(f"SEC 403 (User-Agent refused?) for {url[:90]}")
            if r.status_code in (429, 503):
                time.sleep(5 + 10 * k); continue
            r.raise_for_status()
            return r
        return None

    F = pd.read_parquet(f"{OUT}/filings.parquet")
    meta = pd.read_parquet(f"{OUT}/cik_meta.parquet")
    ev = pd.read_parquet(f"{OUT}/evidence.parquet")
    epoch = date(1970, 1, 1)
    start = epoch + timedelta(days=int(F.fday.max()) - overlap_days)
    known = set(meta.cik)
    want_known, want_new = set(), set()
    d = start
    nidx, missing = 0, []
    while d <= date.today():
        if d.weekday() < 5:
            # company.YYYYMMDD.idx (Company · Form · CIK · Date · File): EDGAR stopped writing form.*.idx / crawler.*.idx
            # from 2026-12-07 (only company.*.idx + index.*.json since), and a missing file answers 403 AccessDenied,
            # so the old form.idx loop read every new day as a holiday (12-12 nightly: 0 indexes, 0 filings, no alarm).
            # Same rows as form.idx (12-04: 3,637 both); the form type is the 4th field from the right.
            r = get(f"https://www.sec.gov/Archives/edgar/daily-index/{d.year}/QTR{(d.month - 1) // 3 + 1}/company.{d:%Y%m%d}.idx")
            if r is None:
                if d < date.today():
                    missing.append(d.isoformat())
            else:
                nidx += 1
                body = r.text.split("\n")
                k0 = next((i for i, ln in enumerate(body) if ln.startswith("-----")), len(body))
                for ln in body[k0 + 1:]:
                    p = re.split(r"\s{2,}", ln.strip())
                    if len(p) < 5 or p[-4] not in KEEP:
                        continue
                    c = int(p[-3]) if p[-3].isdigit() else None
                    if c is None:
                        continue
                    if c in known:
                        want_known.add(c)
                    elif p[-4] in NEWS | PROS | {"S-1", "F-1", "EFFECT", "10-Q", "10-K", "20-F"}:
                        want_new.add(c)
        d += timedelta(days=1)
    log(f"update: {nidx} daily indexes from {start}, CIKs known {len(want_known)}, unseen {len(want_new)}")
    if missing:
        # one missing weekday = a market holiday; two or more in a short window = the index moved again → say it loudly
        log(f"update: {'⚠ ' if len(missing) > 1 else ''}no daily index for weekday(s) {missing}"
            + (" — more than one: check EDGAR daily-index file names" if len(missing) > 1 else " (holiday?)"))

    rows, newmap, tick_upd = [], [], {}
    have = set(F.acc.to_numpy().tolist())
    min_fd = start.isoformat()
    for c in sorted(want_known) + sorted(want_new):
        r = get(f"https://data.sec.gov/submissions/CIK{c:010d}.json")
        if r is None:
            continue
        j = r.json(); rec = j["filings"]["recent"]
        tks = [clean_sym(t) for t in (j.get("tickers") or [])]
        tks = [t for t in tks if t]
        if c not in known:
            if not tks:
                continue
            newmap += [(t, c) for t in tks]
            meta = pd.concat([meta, pd.DataFrame([(c, j.get("name"), ",".join(tks), j.get("sic"),
                                                   min(rec["filingDate"]) if rec["filingDate"] else None, j.get("category"))],
                                                 columns=meta.columns)], ignore_index=True)
        else:
            tick_upd[c] = ",".join(tks)
        for i, f in enumerate(rec["form"]):
            if f not in FORM_CODE or rec["filingDate"][i] < min_fd:
                continue
            a = acc_int(rec["accessionNumber"][i])
            if a in have:
                continue
            ts = rec["acceptanceDateTime"][i]
            rows.append((c, a, f, (datetime.strptime(rec["filingDate"][i], "%Y-%m-%d") - datetime(1970, 1, 1)).days,
                         pd.Timestamp(ts[:19], tz="UTC").tz_convert(ET).tz_localize(None) if ts else pd.NaT,
                         item_bits(rec.get("items", [""] * len(rec["form"]))[i]), fileno_int(rec["fileNumber"][i])))
            have.add(a)
    if rows:
        N = pd.DataFrame(rows, columns=["cik", "acc", "form", "fday", "acc_et", "bits", "fileno"])
        N["form"] = pd.Categorical(N.form, categories=FORM_LIST)
        N = N.astype({"cik": "int64", "acc": "int64", "fday": "int32", "bits": "int16", "fileno": "int64"})
        F = pd.concat([F, N[F.columns]], ignore_index=True)
        F.to_parquet(f"{OUT}/filings.parquet", index=False)
    if tick_upd:
        meta.loc[meta.cik.isin(tick_upd), "tickers"] = meta.loc[meta.cik.isin(tick_upd), "cik"].map(tick_upd)
    meta.to_parquet(f"{OUT}/cik_meta.parquet", index=False)
    if newmap:
        nm = pd.DataFrame(newmap, columns=["sym", "cik"]).assign(cur=True, n=0)
        ev = pd.concat([ev, nm[~nm.set_index(["sym", "cik"]).index.isin(ev.set_index(["sym", "cik"]).index)]], ignore_index=True)
        ev.to_parquet(f"{OUT}/evidence.parquet", index=False)
    log(f"update: +{len(rows)} filings (last day {epoch + timedelta(days=int(F.fday.max()))}), new listed CIKs {len(set(c for _, c in newmap))}")

    # shares via frames (one call per quarter instant)
    S = pd.read_parquet(f"{OUT}/shares.parquet")
    q = (date.today().month - 1) // 3 + 1
    periods = [f"CY{date.today().year}Q{q}I", f"CY{date.today().year - (q == 1)}Q{4 if q == 1 else q - 1}I"]
    add = []
    for per in periods:
        r = get(f"https://data.sec.gov/api/xbrl/frames/dei/EntityCommonStockSharesOutstanding/shares/{per}.json")
        if r is None:
            continue
        for x in r.json().get("data", []):
            add.append((int(x["cik"]), x.get("end"), None, acc_int(x.get("accn")), None, float(x.get("val") or 0), 1))
    if add:
        A = pd.DataFrame(add, columns=S.columns)
        A = A[(A.val > 0) & ~A.acc.isin(set(S.acc))]
        # filed date = the filing's own date when we have it
        fd = F.drop_duplicates("acc").set_index("acc").fday
        A["filed"] = A.acc.map(fd).map(lambda v: (pd.Timestamp("1970-01-01") + pd.Timedelta(days=int(v))).strftime("%Y-%m-%d")
                                       if pd.notna(v) else None)
        A = A.dropna(subset=["filed"])
        S = pd.concat([S, A], ignore_index=True)
        S.to_parquet(f"{OUT}/shares.parquet", index=False)
        log(f"update: shares +{len(A)} from frames {periods}")


if __name__ == "__main__":
    st = sys.argv[1] if len(sys.argv) > 1 else "all"
    if st == "update":
        try:
            update()
        except Exception as e:                       # SEC down / refused → keep the stored filings, still extend daily
            log(f"update: FAILED ({str(e)[:160]}) — filings unchanged")
        build_daily(); sys.exit(0)
    if st in ("evidence", "all"): build_evidence()
    if st in ("filings", "all"): build_filings()
    if st in ("shares", "all"): build_shares()
    if st in ("daily", "all"): build_daily()
