"""🗣 Words v1 — the OBSERVABLE chart vocabulary (user's glossary, 2026-11-06) as row masks on the structure layer
(analytics/structure.py, causal, built per lake build). A combination is described by the words that are much more common on its
event rows than on the market as a whole (lift = rate in the combination / base rate); the headline is the strongest of them.
Interpretations (accumulation, Wyckoff phases, SMC) are NOT words here — they are combinations of words, named later.
No outcome is read anywhere in this module."""
import os, json, time
import numpy as np
from . import paths
from .structure import load as S

VERSION = "v1"
EV = 5          # an event word counts when it happened within the last EV bars (age 0..EV)


def _age(k, ix):
    a = np.asarray(S(k)[ix]); return (a >= 0) & (a <= EV)


def _v(k, ix, dt=None):
    a = np.asarray(S(k)[ix]); return a.astype(dt) if dt else a


# id, Georgian, English, emoji, kind, mask builder
WORDS = [
    ("bull", "აღმავალი სტრუქტურა", "Bullish structure (HH+HL)", "🐂", "state", lambda ix: _v("struct", ix) == 1),
    ("bear", "დაღმავალი სტრუქტურა", "Bearish structure (LH+LL)", "🐻", "state", lambda ix: _v("struct", ix) == 2),
    ("contract", "შეკუმშული სტრუქტურა", "Contracting (LH+HL)", "🔺", "state", lambda ix: _v("struct", ix) == 3),
    ("expand", "გაფართოებული სტრუქტურა", "Expanding (HH+LL)", "↔", "state", lambda ix: _v("struct", ix) == 4),
    ("coil", "ზამბარა / შეკუმშვა", "Coiling", "🌀", "state", lambda ix: _v("coil", ix) == 1),
    ("vdry", "მოცულობის გაშრობა", "Volume dry-up", "🏜", "state", lambda ix: _v("vdry", ix) == 1),
    ("imp_up", "იმპულსი ზემოთ", "Impulse up", "⚡", "state", lambda ix: _v("impulse", ix) == 1),
    ("imp_dn", "იმპულსი ქვემოთ", "Impulse down", "🔻", "state", lambda ix: _v("impulse", ix) == -1),
    ("deep_pb", "ღრმა უკუსვლა (50-79 %)", "Deep retracement", "↩", "state", lambda ix: (_v("retr", ix, np.float32) >= 0.5) & (_v("retr", ix, np.float32) < 0.8)),
    ("shallow_pb", "ზედაპირული უკუსვლა (20-49 %)", "Shallow pullback", "↪", "state", lambda ix: (_v("retr", ix, np.float32) >= 0.2) & (_v("retr", ix, np.float32) < 0.5)),
    ("range_low", "დიაპაზონის ძირთან", "At range low", "⬇", "state", lambda ix: _v("rpos20", ix, np.float32) <= 0.2),
    ("range_high", "დიაპაზონის ჭერთან", "At range high", "⬆", "state", lambda ix: _v("rpos20", ix, np.float32) >= 0.8),
    ("lowvol_pb", "დაბალმოცულობიანი უკუსვლა", "Low-volume pullback", "🔇", "state",
     lambda ix: (_v("struct", ix) == 1) & (_v("leg_dir", ix) == -1) & (_v("legvol", ix, np.float32) <= 0.8)),
    ("hv_day", "მაღალი მოცულობის დღე (×2+)", "High-volume day", "📈", "state", lambda ix: _v("volr", ix, np.float32) >= 2.0),
    ("lv_day", "დაბალი მოცულობის დღე (≤×0.6)", "Low-volume day", "📉", "state", lambda ix: _v("volr", ix, np.float32) <= 0.6),
    ("eqh", "თანაბარი პიკები", "Equal highs", "〓", "state", lambda ix: _v("eqh", ix) == 1),
    ("eql", "თანაბარი ფსკერები", "Equal lows", "＝", "state", lambda ix: _v("eql", ix) == 1),
    ("hh", "უფრო მაღალი პიკი", "Higher high", "⤒", "event", lambda ix: _age("age_hh", ix)),
    ("hl", "უფრო მაღალი ფსკერი", "Higher low", "⤴", "event", lambda ix: _age("age_hl", ix)),
    ("lh", "უფრო დაბალი პიკი", "Lower high", "⤵", "event", lambda ix: _age("age_lh", ix)),
    ("ll", "უფრო დაბალი ფსკერი", "Lower low", "⤓", "event", lambda ix: _age("age_ll", ix)),
    ("bos_up", "სტრუქტურის გარღვევა ზემოთ", "BOS up", "🔼", "event", lambda ix: _age("age_bos_up", ix)),
    ("bos_dn", "სტრუქტურის გარღვევა ქვემოთ", "BOS down", "🔽", "event", lambda ix: _age("age_bos_dn", ix)),
    ("choch_up", "ხასიათის შეცვლა ზემოთ", "CHoCH up", "🔄", "event", lambda ix: _age("age_choch_up", ix)),
    ("choch_dn", "ხასიათის შეცვლა ქვემოთ", "CHoCH down", "🔃", "event", lambda ix: _age("age_choch_dn", ix)),
    ("lose_pl", "დაცული ფსკერის დაკარგვა", "Protected low lost", "🧱", "event", lambda ix: _age("age_lose_pl", ix)),
    ("breakout", "გარღვევა ზემოთ", "Breakout", "🚀", "event", lambda ix: _age("age_bo", ix)),
    ("breakdown", "გარღვევა ქვემოთ", "Breakdown", "🕳", "event", lambda ix: _age("age_bd", ix)),
    ("retest", "რეტესტი შენარჩუნდა", "Retest held", "✅", "event", lambda ix: _age("age_retest", ix)),
    ("fake_up", "ცრუ გარღვევა ზემოთ", "Failed breakout", "🎭", "event", lambda ix: _age("age_fake_up", ix)),
    ("bear_trap", "ცრუ გარღვევა ქვემოთ (ხაფანგი)", "Bear trap", "🪤", "event", lambda ix: _age("age_fake_dn", ix)),
    ("spring", "ქვემოთ გასვლა და დაბრუნება", "Undercut & reclaim", "🌱", "event", lambda ix: _age("age_spring", ix)),
    ("upthrust", "ზემოთ გასვლა და დაბრუნება", "Upthrust", "🪃", "event", lambda ix: _age("age_upthrust", ix)),
    ("rc20", "EMA20-ის დაბრუნება", "EMA20 reclaim", "🔁", "event", lambda ix: _age("age_rc20", ix)),
    ("rc50", "EMA50-ის დაბრუნება", "EMA50 reclaim", "🔂", "event", lambda ix: _age("age_rc50", ix)),
    ("climax", "მოცულობის კლიმაქსი", "Climactic volume", "🌋", "event", lambda ix: _age("age_climax", ix)),
    ("churn", "ძალისხმევა შედეგის გარეშე", "Effort without result (churn)", "🧲", "event", lambda ix: _age("age_churn", ix)),
    ("hv_bo", "მაღალმოცულობიანი გარღვევა", "High-volume breakout", "📢", "event", lambda ix: _age("age_hvbo", ix)),
]
BYID = {w[0]: w for w in WORDS}
BASE = os.path.join(paths.LAKE, "structure", "word_base.json")
def mask(wid, ix):
    """word on rows ix (lake row indices)."""
    return BYID[wid][5](np.asarray(ix, np.int64))


def base_rates():
    from .engine import Store
    st = Store.get()
    if os.path.exists(BASE):
        b = json.load(open(BASE))
        if b.get("built") == st.built:
            return b["rates"]
    E = np.flatnonzero(np.asarray(st.elig))
    rates = {w[0]: round(float(mask(w[0], E).mean()), 5) for w in WORDS}
    json.dump({"built": st.built, "rates": rates}, open(BASE, "w"), indent=1)
    return rates


def describe(R, min_lift=1.5, min_rate=0.15, top=6, lags=(0, 5, 10)):
    """words over-represented on rows R, on the event bar t and ~5 / ~10 bars before it (time profile; lagged rows on the same chain):
    [{id, ka, en, emoji, lag, rate, base, lift}] by lift; headline = the strongest word at t (else the strongest overall)."""
    from .engine import Store
    st = Store.get(); tid = np.asarray(st.tid); R = np.asarray(R, np.int64); B = base_rates(); out = []
    if not len(R):
        return {"version": VERSION, "words": [], "headline": None}
    if len(R) > 200_000:
        R = np.random.default_rng(20261124).choice(R, 200_000, replace=False)
    for L in lags:
        r_ = R - L; ok = r_ >= 0; ok[ok] &= tid[r_[ok]] == tid[R[ok]]; r_ = r_[ok]
        if not len(r_):
            continue
        for wid, ka, en, em, kind, _ in WORDS:
            if L and kind == "state" and wid in ("bull", "bear", "contract", "expand"):
                continue                                                       # slow states: only at t
            r = float(mask(wid, r_).mean()); b = B[wid]; lift = r / b if b > 0 else 0.0
            if lift >= min_lift and r >= min_rate:
                out.append({"id": wid, "ka": ka, "en": en, "emoji": em, "kind": kind, "lag": L, "rate": round(r, 3), "base": round(b, 4), "lift": round(lift, 2)})
    best = {}
    for w in sorted(out, key=lambda x: -x["lift"]):
        best.setdefault(w["id"], w)                                            # one entry per word: its strongest lag
    words = sorted(best.values(), key=lambda x: -x["lift"])[:top]
    head = next((w for w in words if w["lag"] == 0), words[0] if words else None)
    return {"version": VERSION, "words": words, "headline": head}


def search(word_ids, terms=None, mode="20y", log=None, stop=None, as_of=None):
    """🔎 rows that carry ALL the given words (any signal) vs the combination alone / inside / outside — per window and horizon."""
    from .engine import Store, rows_for
    from .bar_miner import MODES, KINDS, _day_cell, Cancelled
    t0 = time.time()

    def say(p, m):
        if stop is not None and stop.is_set():
            raise Cancelled()
        if log:
            log(p, f"[{time.time() - t0:5.1f}s] {m}")
    st = Store.get(); (s_lo, s_hi), (c_lo, _) = MODES[mode]; as_of = as_of or time.strftime("%Y-%m-%d")
    aod = int(np.searchsorted(st.days, as_of, side="right") - 1); dlo = int(np.searchsorted(st.days, s_lo))
    dmid = int(np.searchsorted(st.days, s_hi, side="right") - 1); dcut = int(np.searchsorted(st.days, c_lo))
    say(5, "სიტყვების ძებნა")
    E = np.flatnonzero(np.asarray(st.elig)).astype(np.int64); dd = np.asarray(st.day[E]); E = E[(dd >= dlo) & (dd <= aod)]
    day = np.asarray(st.day[E]).astype(np.int32); win = np.full(len(E), -1, np.int8); win[day <= dmid] = 0; win[day >= dcut] = 1
    W = np.ones(len(E), bool); tid = np.asarray(st.tid)
    specs = [w if isinstance(w, dict) else {"id": w, "lag": 0} for w in word_ids]
    for i, w in enumerate(specs):
        say(10 + 30 * i // max(len(specs), 1), f"სიტყვა {BYID[w['id']][1]}{' @~' + str(w['lag']) + 'დ' if w.get('lag') else ''}")
        L = int(w.get("lag", 0)); r_ = E - L; ok = r_ >= 0; ok[ok] &= tid[r_[ok]] == tid[E[ok]]
        m_ = np.zeros(len(E), bool); m_[ok] = mask(w["id"], r_[ok]); W &= m_
    groups = {"situation": W}
    if terms:
        say(45, "კომბინაციის ბარები"); C = np.isin(E, rows_for(st, terms, st.days[dlo], as_of))
        groups.update({"code": C, "code_in_situation": C & W, "code_outside": C & ~W})
    out = {}
    for gi, (g, m) in enumerate(groups.items()):
        say(55 + 10 * gi, f"დათვლა: {g}"); out[g] = {}
        for k in KINDS:
            a = np.asarray(st.Akind[k][E], np.float64); mk = np.asarray(st.Mkind[k][E]); ok = m & np.isfinite(a) & (mk >= 0) & (mk <= aod)
            out[g][k] = {w: _day_cell(a[ok & (win == i)], day[ok & (win == i)]) for i, w in ((0, "select"), (1, "check"))}
    share = None if not terms else round(float(groups["code_in_situation"].sum() / max(groups["code"].sum(), 1)), 3)
    return {"words": [{"id": w["id"], "lag": w.get("lag", 0), "ka": BYID[w["id"]][1], "en": BYID[w["id"]][2], "emoji": BYID[w["id"]][3]} for w in specs], "version": VERSION,
            "mode": mode, "windows": {"select": [s_lo, s_hi], "check": [c_lo, as_of]}, "terms": terms, "share_code_in_situation": share,
            "situation_share_of_universe": round(float(W.mean()), 4), "groups": out, "secs": round(time.time() - t0, 1),
            "label": "descriptive — words are observable structure known at t (structure.py, causal); only the CHECK window is evidence"}
