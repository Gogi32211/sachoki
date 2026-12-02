"""TZ_ARROWS_INTRA (user 2026-12-02 'igive logika gavaketot 4H da 1H' → 5-line plan → 'ki, daiwye').
The 1D TZ_ARROWS_V2 AUTO procedure (tz_arrows_v2/run_auto.py, as in tz_arrows_tf/run_tf.py) on 4H / 1H T/Z codes, liquid-500 of the previous day.
Changes, fixed in the plan before running:
 - events: build_intra.py event table (one row per universe bar); outcome r20 = 20 bars of the same TF, entry next bar open;
   EX = r20 − same day × bin mean over universe bars.
 - atoms = the PREVIOUS day's daily lake atoms (an intraday bar cannot know today's daily marks): window 't' = previous day,
   't-5..t' = the previous 6 days; dense P: values of the previous day; plus C:bin (which bar of the day) as a candidate.
 - matched residual cell = era × ATR quintile × price band of the previous day; clusters for t = trading days.
 - liquid-500 is the universe itself (the 'liquid' column repeats the main number).
 - the forced 2.5 threshold (when the auto threshold fails) re-uses the same candidate tests instead of recomputing them (identical result).
Everything else as run_auto.py. usage: run_intra.py <4h|1h> CODE [CODE …] → <tf>/RESULT_<CODE>_{auto|forced}.json + <tf>/ARROWS_<CODE>.parquet"""
import os, sys, json, time
from math import erf, sqrt
import numpy as np, pandas as pd
TF = sys.argv[1]; CODES = sys.argv[2:]; ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
MIN_N = 300; OUTD = f"{H}/{TF}"; os.makedirs(OUTD, exist_ok=True)
sys.path.insert(0, f"{ROOT}/backend")
from analytics.engine import Store
t00 = time.time()
st = Store.get(); N = st.N; tid = np.asarray(st.tid); year_of_day = np.asarray(st.year)
EV = pd.read_parquet(f"{H}/data/events_{TF}.parquet", columns=["prev_row", "day", "bin", "code", "r20", "EX"])
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
cov = st.meta["coverage"]
marks = [n for n in st.idx if (cov.get(n, {}).get("hist") or n.startswith("EDGE:")) and not n.startswith(("P:", "C:")) and st.nrows[st.idx[n]] >= MIN_N]
DENSE = [dn for dn in st.meta["dense"] if dn not in ("C:junk", "C:atrq", "C:band")]
DARR = {dn: np.asarray(st.dense_arr(dn)) for dn in DENSE}
buf = np.zeros(N, bool)
pr_all = EV.prev_row.to_numpy(np.int64)
OK = np.isfinite(EV.r20.to_numpy()) & np.isfinite(EV.EX.to_numpy()) & (atrq[pr_all] >= 0) & (band[pr_all] >= 0)
print(f"{TF}: store ready {time.time() - t00:.0f}s · events {len(EV):,} usable {int(OK.sum()):,} · marks {len(marks)} · dense {len(DENSE)}+bin", flush=True)


def run(CODE):
    idx = np.flatnonzero(OK & (EV.code.to_numpy() == CODE)); E = len(idx)
    if E < 2 * MIN_N:
        return [({"code": CODE, "tf": TF, "threshold": None, "skipped": f"only {E} bars"}, None, None)]
    ev = pr_all[idx]; x = EV.EX.to_numpy(float)[idx]; raw = EV.r20.to_numpy(float)[idx]; dd = EV.day.to_numpy(np.int64)[idx]
    binv = EV.bin.to_numpy(np.int64)[idx]; yrs = year_of_day[dd]
    er = np.where(yrs <= 2012, 0, np.where(yrs <= 2021, 1, 2))
    cell = er * 100 + band[ev] * 10 + atrq[ev]
    cm = pd.Series(x).groupby(cell).transform("mean").to_numpy(); res_ = x - cm
    rng = np.random.default_rng(20261202); res_s = res_.copy()
    for cc in np.unique(cell):
        m = np.flatnonzero(cell == cc); res_s[m] = rng.permutation(res_s[m])
    liq = np.ones(E, bool)
    print(f"\n{TF} {CODE}: {E:,} bars · era n", [int((er == e).sum()) for e in range(3)], flush=True)
    prevs = []
    for k in range(1, 6):
        i2 = ev - k; ok = i2 >= 0; i3 = np.where(ok, i2, 0); prevs.append((i3, ok & (tid[i3] == tid[ev])))
    MEM = {}
    d0i = dd[er == 0]; days0, inv0 = np.unique(d0i, return_inverse=True)

    def tstat(h, r):
        m = er == 0; w = h & m; wo = ~h & m
        if w.sum() < MIN_N: return None
        rw = r[w]; dw = inv0[np.flatnonzero(w[m])]
        cnt = np.bincount(dw, minlength=len(days0)); sm = np.bincount(dw, rw, minlength=len(days0)); k = cnt > 0
        dm = sm[k] / cnt[k]; sew = dm.std(ddof=1) / np.sqrt(k.sum())
        rwo = r[wo]; dwo = inv0[np.flatnonzero(wo[m])]
        cnt2 = np.bincount(dwo, minlength=len(days0)); sm2 = np.bincount(dwo, rwo, minlength=len(days0)); k2 = cnt2 > 0
        dm2 = sm2[k2] / cnt2[k2]; sewo = dm2.std(ddof=1) / np.sqrt(k2.sum())
        d = float(rw.mean() - rwo.mean()); t = d / np.sqrt(sew ** 2 + sewo ** 2)
        return d, t
    TESTS = {"real": [], "shuf": []}; NT = [0]

    def consider(name, win, h):
        n0 = int((h & (er == 0)).sum()); sh0 = n0 / max(int((er == 0).sum()), 1)
        if n0 < MIN_N or not (0.005 <= sh0 <= 0.5) or "FURIE" in name: return
        NT[0] += 1
        for tag, r in (("real", res_), ("shuf", res_s)):
            dt = tstat(h, r)
            if dt and abs(dt[0]) >= 0.20 and np.isfinite(dt[1]):
                TESTS[tag].append((name, win, dt[0], dt[1], 1 - erf(abs(dt[1]) / sqrt(2))))
    for nm in marks:
        rows = st.atom_rows(nm); buf[rows] = True; h0 = buf[ev].copy(); hw = h0.copy()
        for i3, okk in prevs: hw |= okk & buf[i3]
        buf[rows] = False
        consider(nm, "t", h0); consider(nm, "t-5..t", hw)
    DV = {dn: DARR[dn][ev] for dn in DENSE}; DV["C:bin"] = binv
    for dn, arr in DV.items():
        for v in np.unique(arr):
            if v >= 0: consider(f"{dn}={int(v)}", "t", arr == v)

    def families(sel):
        fam = []
        for name, win, d0 in sorted(sel, key=lambda t: -abs(t[2])):
            h = MEM[(name, win)] & (er == 0); placed = False
            for f in fam:
                lead = f["lead_h"]; inter = (h & lead).sum(); uni = (h | lead).sum()
                if uni and inter / uni >= 0.6:
                    f["members"].append(f"{name} [{win}]"); f["h"] |= MEM[(name, win)]; placed = True; break
            if not placed:
                fam.append({"lead": f"{name} [{win}]", "d0": round(d0, 3), "sign": 1 if d0 > 0 else -1, "members": [f"{name} [{win}]"],
                            "lead_h": h, "h": MEM[(name, win)].copy()})
        return fam

    def evaluate(fam, r, tag):
        score = np.zeros(E, int)
        for f in fam: score += f["sign"] * f["h"]
        arrow = np.where(score >= 2, "up", np.where(score <= -2, "dn", "none"))
        out = {"n_families": len(fam), "up_fams": sum(f["sign"] > 0 for f in fam), "dn_fams": sum(f["sign"] < 0 for f in fam), "eras": {}}
        for e in range(3):
            base = (er == e) & (arrow == "none"); row = {"share": {a: round(float(((er == e) & (arrow == a)).mean() / max((er == e).mean(), 1e-9)), 3) for a in ("up", "none", "dn")}}
            for a in ("up", "dn"):
                m = (er == e) & (arrow == a)
                if m.sum() < 50: row[a] = None; continue
                row[a] = {"n": int(m.sum()), "days": int(len(np.unique(dd[m]))), "d_mean": round(float(r[m].mean() - r[base].mean()), 3),
                          "d_median": round(float(np.median(r[m]) - np.median(r[base])), 3),
                          "win": round(float((raw[m] > 0).mean() * 100), 1), "win_none": round(float((raw[base] > 0).mean() * 100), 1),
                          "raw_vs_mkt": round(float(x[m].mean()), 3), "raw_vs_mkt_none": round(float(x[base].mean()), 3)}
                if tag == "real":
                    lm = m & liq; lb = base & liq
                    row[a]["liquid_d_mean"] = round(float(r[lm].mean() - r[lb].mean()), 3) if lm.sum() >= 50 and lb.sum() >= 50 else None
                    row[a]["liquid_n"] = int(lm.sum())
            out["eras"][e] = row
        lv = {}
        for e in range(3):
            lv[e] = {}
            for sc in range(-4, 5):
                m = (er == e) & (np.clip(score, -4, 4) == sc)
                if m.sum() >= 100: lv[e][sc] = [int(m.sum()), round(float(r[m].mean()), 3)]
        out["score_levels"] = lv
        if tag == "real":
            yt = {}
            for a in ("up", "dn"):
                yy = {}
                for y in range(2004, 2027):
                    m = (yrs == y) & (arrow == a); b = (yrs == y) & (arrow == "none")
                    if m.sum() >= 30: yy[y] = round(float(r[m].mean() - r[b].mean()), 2)
                yt[a] = yy
            out["years"] = yt
        return out, arrow, score

    auto = None
    for thr in (2.5, 3.0, 3.5, 4.0):
        nr = sum(abs(t[3]) >= thr for t in TESTS["real"]); ns = sum(abs(t[3]) >= thr for t in TESTS["shuf"])
        print(f"  |t|≥{thr}: real {nr} · shuffled {ns}", flush=True)
        if auto is None and nr >= 5 and ns <= 0.05 * nr: auto = thr
    outs = []
    for THR, FORCED in ((auto, None),) + (((2.5, 2.5),) if auto is None else ()):
        cand = {tag: [(n, w, d) for n, w, d, t, p in TESTS[tag] if THR is not None and abs(t) >= THR] for tag in ("real", "shuf")}
        need = set((n, w) for tag in cand for n, w, d in cand[tag]) - set(MEM)
        for nm, win in need:
            if nm.startswith(("P:", "C:")):
                a_, v_ = nm.split("="); MEM[(nm, win)] = DV[a_] == int(v_); continue
            rows = st.atom_rows(nm); buf[rows] = True; h = buf[ev].copy()
            if win != "t":
                for i3, okk in prevs: h |= okk & buf[i3]
            buf[rows] = False; MEM[(nm, win)] = h
        fr = families(cand["real"]); fs = families(cand["shuf"])
        ev_real, arrow, score = evaluate(fr, res_, "real"); ev_shuf, _, _ = evaluate(fs, res_s, "shuf")
        R = {"code": CODE, "tf": TF, "horizon_bars": 20, "min_n": MIN_N, "threshold": THR, "auto_threshold": auto, "tests": NT[0],
             "selected_atoms": len(cand["real"]), "selected_atoms_shuffled": len(cand["shuf"]),
             "families": [{k: v for k, v in f.items() if k not in ("lead_h", "h")} for f in fr], "real": ev_real, "shuffled": ev_shuf, "forced": FORCED}
        print(f"  {'FORCED 2.5' if FORCED else 'auto'}: threshold {THR} · tests {NT[0]} · selected real {len(cand['real'])} · shuffled {len(cand['shuf'])} · fams {len(fr)}", flush=True)
        for e, lab in ((0, "2004-12 (selection)"), (1, "2013-21 TEST"), (2, "2022-26 TEST")):
            row = R["real"]["eras"][e]; s = row["share"]
            f_ = lambda a: "n<50" if not row[a] else f"Δ {row[a]['d_mean']:+.2f} med {row[a]['d_median']:+.2f} win {row[a]['win']:.0f}% vs {row[a]['win_none']:.0f}% n{row[a]['n']}"
            print(f"    {lab:20} ↑{s['up']*100:4.1f}% ↓{s['dn']*100:4.1f}% | ↑ {f_('up')} | ↓ {f_('dn')}", flush=True)
        outs.append((R, pd.DataFrame({"ev_idx": idx, "arrow": np.where(arrow == "none", "", arrow), "score": score}), FORCED))
    return outs


for CODE in CODES:
    t0 = time.time()
    for R, A, FORCED in run(CODE):
        json.dump(R, open(f"{OUTD}/RESULT_{CODE}_{'forced' if FORCED else 'auto'}.json", "w"), indent=1, ensure_ascii=False, default=str)
        if A is not None:
            A.to_parquet(f"{OUTD}/ARROWS_{CODE}.parquet", index=False)          # the forced run (if any) overwrites → the decided run's arrows
    print(f"  {CODE} done {time.time() - t0:.0f}s", flush=True)
print(f"{TF} ALL DONE {time.time() - t00:.0f}s", flush=True)
