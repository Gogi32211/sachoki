"""brain/gates.py — Layer 4. Turns the registry's gates and nulls into EXECUTABLE checks.

spine.decide() promised a `disqualifiers` stage in its own docstring and never had one: it
matched a fired edge, ranked by median, sized it and bought. So 84 of the brain's 128
findings — every null, every gate, every law — were inert, and they happen to be the ones
that measure LARGEST:

    Dec-Mar             kills ALL 14 setups            a good edge is +2..+5
    sub-200 bear-rally  −1 .. −3.3 on every setup
    no volume EVENT     −4 .. −8 on ALL 29 TZ/L codes
    NOT-CONSO           −3.67 / win 43.6
    H > 0.65            −2.37
    🏆RS absent         the difference between a 2022 that works and one that does not

The brain's own law says it plainly: "knowing when NOT to trade is worth more than another
signal." This module is that law made executable.

DESIGN RULES
  1. A gate whose inputs are MISSING abstains — it never silently passes. `applicable` is
     False and the reason is logged. Fail-loud on ignorance, fail-open on absence of data.
  2. A gate returns a size MULTIPLIER, or vetoes. Nothing here invents new signals; every
     number is the one measured in the finding it comes from.
  3. Multipliers compose multiplicatively and are floored, so a stack of mild negatives
     cannot silently zero a position — that is the veto's job, and a veto must be explicit.
  4. Each check names the registry finding it enforces, so a NO is traceable to evidence.
"""
from __future__ import annotations
from typing import Any, Callable, Optional

# A stack of soft suppressors must not multiply into nothing; below this we prefer to say NO
# out loud rather than buy a token position.
MIN_MULT = 0.25
# Suppressors cut hard, boosters lift modestly. Three co-firing boosters would otherwise
# compound to ×1.46 — a 46% larger position for "nothing is wrong", which is not what the
# evidence supports: the gates were measured as protection against bad states, not as a
# licence to press good ones.
MAX_MULT = 1.20


class Gate:
    """One executable check. `need` lists the state keys it cannot run without."""

    def __init__(self, fid: str, title: str, need: tuple[str, ...],
                 fn: Callable[[dict], tuple[Optional[bool], float, str]]):
        self.fid, self.title, self.need, self.fn = fid, title, need, fn

    def run(self, st: dict) -> dict:
        missing = [k for k in self.need if st.get(k) is None]
        if missing:
            return {"id": self.fid, "title": self.title, "applicable": False,
                    "veto": False, "mult": 1.0,
                    "note": f"abstained — no {', '.join(missing)}"}
        veto, mult, note = self.fn(st)
        return {"id": self.fid, "title": self.title, "applicable": True,
                "veto": bool(veto), "mult": float(mult), "note": note}


# ── the checks ─────────────────────────────────────────────────────────────────────────
# Sizes are deliberately conservative: a measured −3pp on a setup whose edge is +2pp is a
# veto; a measured −1pp is a haircut. Where a gate is a documented WORST-YEAR rescuer its
# absence is a haircut rather than a veto, because the edge still has positive expectancy
# without it — it is the tail that degrades.

def _season(st):
    # REPORT-ONLY since 2026-10-26 (user "ki, samive gaakete"): the Dec-Mar suppressor was found on the 2021-26 seasons
    # only. EDGE_HIST_V1/V2 on 2004-2021 (107 setups, survivorship-free): Dec-Mar raw Book.ret +1.38 / +1.73 vs the good
    # months +1.08 / +0.73, Dec-Mar worse in only 7-8 of 18 years → not supported. It no longer vetoes; the note stays.
    m = int(st["month"])
    if m in (12, 1, 2, 3):
        return False, 1.0, ("Dec-Mar (report only): weak in 2021-26, NOT supported on 2004-2021 "
                            "(EDGE_HIST_V1: Dec-Mar +1.38 vs +1.08, worse in 8/18 years)")
    return False, 1.0, "month outside the Dec-Mar window"


def _sub200(st):
    if st["close"] < st["e200"] and st["e9"] > st["e20"] > st["e50"]:
        return True, 0.0, ("bear-market rally: close<EMA200 with e9>e20>e50 costs every setup "
                           "−1 to −3.3, era-independent")
    return False, 1.0, "not a sub-200 bear rally"


def _vol_event(st):
    # REPORT-ONLY since 2026-10-26 (user "ki, gaakete 1 da 5"): GATES_HIST_V1 — Edge fires on a no-volume-event day were
    # BETTER, not worse, within setup: +0.12 pp on 2004-2021 (9/18 years) and +0.90 on 2021-26; the veto blocked ~12 %
    # of fires. The note stays.
    if st["no_vol_event"]:
        return False, 1.0, ("no intraday volume event (biggest 15m bar < 2.5× session average) — REPORT ONLY: "
                            "not a negative over 20 years (GATES_HIST_V1 +0.12 / +0.90)")
    return False, 1.0, "session had a real intraday volume event"


def _vol_extreme(st):
    if st["vol_extreme"]:
        return True, 0.0, "vol-extreme / bias-dn suppressor present — kills ALL setups"
    return False, 1.0, "no vol-extreme suppressor"


def _vspike(st):
    # 💥 15m volume concentration (project_volume_magnitude, vspike_all_signals.py): the
    # session's biggest 15m bar ÷ session average. ≥4× improves the median of ALL 29 TZ/L
    # codes (Δ +0.28..+0.76, zero exceptions); its absence weakens every one. The severe
    # tail (<2.5×, ~3% of days) is already a hard veto in gate_no_vol_event — this gate
    # covers the 2.5-4× MIDDLE band, whose per-edge size effect is NOT calibrated, so it
    # REPORTS and does not resize (the gates' own no-invented-numbers rule).
    if st["iv_vspike"]:
        return False, 1.0, ("≥4× 15m volume event — REPORT ONLY; ≈ 0 within setup on 2004-21 and 2021-26 "
                            "(+0.04 / +0.01, GATES_HIST_V1)")
    return False, 1.0, "no ≥4× 15m volume event — REPORT ONLY (no measured effect, GATES_HIST_V1)"


# ── UNCALIBRATED states (2026-07-30) ───────────────────────────────────────────────────
# These three carry a MEASURED sign but no measured SIZE. "NOT-CONSO is −3.67" is a fact;
# "therefore trade 55% of the position" is a number I invented from the median, and so were
# ×1.15 for a rough path and ×0.6 for broken RS. Sizing on invented numbers is exactly the
# mistake this project has now caught twice in inherited Pine weights (CCI0R, BB↑ +15) — the
# only difference would be that the invented number is mine.
# So they REPORT and do not resize (mult 1.0) until the walk-forward replay measures the
# counterfactual: what actually happened to the trades each state would have shrunk.
def _conso(st):
    if not st["conso"]:
        return False, 1.0, ("expansion state (NOT-CONSO) — REPORT ONLY; the old −3.67 claim did not hold: "
                            "+0.26 on 2004-21 / +0.17 on 2021-26 within setup (GATES_HIST_V1)")
    return False, 1.0, "compression state"


def _hurst(st):
    h = float(st["hurst"])
    # The ONLY defensible veto in this gate: pf 0.90 (below 1), 3/6 positive years, win 44.8,
    # and it replicates on a 40-bar window (−2.33, pf 0.91). Rare — 0.23% of bars — so it
    # costs almost nothing to enforce. Everything below it is reported, not acted on.
    if h > 0.65:
        return True, 0.0, (f"H={h:.2f}: smooth persistent path — −2.37 / win 44.8 / pf 0.90, "
                           f"3/6 years, replicates on a 40-bar window")
    if h > 0.55:
        return False, 1.0, f"⚠ H={h:.2f}: smooth (hurts momentum setups) — REPORTED ONLY"
    if h < 0.45:
        return False, 1.0, f"H={h:.2f}: rough path (helped 9/10 setups) — REPORTED ONLY"
    return False, 1.0, f"H={h:.2f}: near random walk"


def _rs(st):
    if not st["rs_intact"]:
        return False, 1.0, ("⚠ RS broken vs sector — the universal worst-year rescuer is absent "
                            "(structural knife, not quality dip). REPORTED ONLY, size not calibrated")
    return False, 1.0, "RS intact — quality dip"


def _mtf(st):
    # REPORT-ONLY since 2026-10-26 (user "ki, gaakete 1"): GATES_HIST_V1b (182ed98ac22223e6) on 2004-2021 — within setup,
    # fires WITHOUT a 4H/1H/15m REV echo were −0.07 pp vs echoed fires (10/18 years), NOT_SUPPORTED; neither the veto nor
    # the x1.1 echo bonus holds on 20 years (PHASE2 P2-4: the size multipliers did not help the account). Note stays.
    if not st["mtf_echo"]:
        return False, 1.0, ("no 4H/1H/15m echo — REPORT ONLY: not a negative over 20 years "
                            "(GATES_HIST_V1b −0.07 pp, 10/18 years)")
    return False, 1.0, "confirmed on a lower timeframe (report only)"


def _t1nb(st):
    # 🕯️ T1+NB indecision bar (2026-08-03 suffix study): a no-effort, both-wick T1 close
    # measured −1.24pp vs other T1 bars, sign 6/6 YEARS (n=2,323) — gapless indecision means
    # nothing happened; the drift continues. REPORT-ONLY: the delta was measured on raw T1
    # bars, not on edge fires — the transfer is informational until measured on fires.
    # (Mirror: the SAME suffix on a gap bar, T1G+NB, is a POSITIVE — absorbed-and-held gap.)
    if st["t1_nb"]:
        return False, 1.0, ("today's bar is T1+NB — REPORT ONLY; the −1.24pp claim did not hold on 2004-21 "
                            "(+0.49, 7/18 years; GATES_HIST_V1)")
    return False, 1.0, "no T1+NB indecision state"


def _earnings(st):
    # 📅 post-report window (2026-08-03 EDGAR study, pre-registered criteria PASSED):
    # an edge fire ≤5 days AFTER a report event underperforms its complement by −1.17pp with
    # the sign holding 6/6 YEARS (n=5,731) — the post-report information vacuum starves
    # mean-reversion setups. Absolute median is still positive in 2023-26 (+0.7..+5.2), so
    # this REPORTS rather than vetoes; the ⚠ reaches the Opus decider. The PRE side of the
    # same study is NOT acted on: the cadence predictor's median error is 33 days — noise.
    d = int(st["days_since_report"])
    if d <= 5:
        return False, 1.0, (f"⚠ {d}d after a SEC report event: post-report fires −1.17pp vs "
                            f"complement, 6/6 years — REPORTED ONLY (absolute median still "
                            f"positive in bull years)")
    return False, 1.0, f"{d}d since last report event — outside the post-report window"


def _gex(st):
    # 💠 GEX / options context (2026-08-03): net dealer gamma + VRP from the nightly forward
    # log (project_gex_options). REPORT-ONLY BY CONSTRUCTION: the log started 2026-07-22 —
    # days of history, no validation possible yet. The pre-registered study (negative-gamma
    # entry Δ≥1.0pp · high-VRP forward drag) runs when the log reaches ~4-6 months. The ⚠
    # notes flow into the Opus decider's context, which may weigh but not resize them.
    net = float(st["gex_net"])
    vrp = st.get("gex_vrp")
    vtxt = f", VRP {vrp:+.1f}" if isinstance(vrp, (int, float)) else ""
    if net < 0:
        return False, 1.0, (f"⚠ NEGATIVE net GEX ({net:,.0f}{vtxt}): dealers amplify moves "
                            f"(accelerant zone) — FORWARD-ONLY log, not calibrated, no resize")
    return False, 1.0, f"positive net GEX ({net:,.0f}{vtxt}): dealers dampen moves"


def _h1dr(st):
    # 🕐 1H dual-reclaim (project_oscillator_divergence_reclaim): the 2nd UNIVERSAL booster —
    # improved 52 of 63 setups by +1.34pp median, period-matched. BOOST-only by design:
    # it fires ~0.42×/ticker-year, so its ABSENCE is the norm and must not be a haircut.
    # ×1.1 is deliberately conservative (+1.34pp on a +2pp edge would justify far more) —
    # boosters lift modestly, suppressors cut hard; MAX_MULT caps the stack anyway.
    if st["h1_dr"]:
        return False, 1.1, "1H dual-reclaim printed on D or D-1 (+1.34pp booster, 52/63 setups)"
    return False, 1.0, "no 1H dual-reclaim (normal — not a suppressor)"


def _rs_dr_default(st):
    # 🏆🕐 RS/DR default (user ✅ 2026-11-04 "esec chavrtot brainshi exlave", size ×0.5 chosen): in these families a fire with
    # NEITHER RS-intact NOR a 1H dual-reclaim is sized at half. Evidence: RS_DR_DEFAULT_FWD_V1 part A, 2004-21 — family fires that
    # carry a 🏆RS / 🕐DR variant beat the same family's other fires on the same date by +0.53 pp (9/10 families, 12/18 years;
    # 2008-14 era −0.18). That period was already seen (VARIANT_SWITCH_V1) → the decisive check is forward, read 2027-08-15
    # (seal f0875b62fee9d871). If the forward read does NOT confirm, remove this gate.
    # 🏆 RS age (2026-11-07, user ✅ proposal analytics:RS_AGE_V1:bf9955257e255de8): RS counts as intact only from its 21st consecutive
    # day. RS_AGE_V1 (2/3 SUPPORTED): held RS ≥ 21 d beat fresh RS 1-20 d by +0.48 pp inside date × 60-d momentum (+0.38 / +0.58 / +0.58,
    # 15/18 yrs); Fama-MacBeth with all controls +0.42, t 4.87, 21/23 yrs. Forward RS_AGE_FWD_V1 (≥ 2028-02-07) is a sign check only
    # (underpowered, MDE 1.36 pp). When rs_age is unknown the old rule applies.
    age = st.get("rs_age")
    held = bool(st["rs_intact"]) and (age is None or age >= 21)
    if held or st["h1_dr"]:
        return False, 1.0, ("1H dual-reclaim" if st["h1_dr"] and not held else f"RS intact {age if age is not None else '?'} d") + " — the family's RS/DR version"
    if st["rs_intact"]:
        return False, 0.5, (f"fresh RS ({age} d < 21) and no 1H dual-reclaim — RS/DR default ×0.5 "
                            "(RS_AGE_V1: fresh RS −0.3..−0.6 pp vs held RS)")
    return False, 0.5, ("neither RS-intact nor 1H dual-reclaim — RS/DR default ×0.5 "
                        "(2004-21 +0.53 pp same-date, seen; forward read 2027-08-15)")


RET20_Q5 = 0.08597360910886388        # P:ret20 top-quintile cut, frozen on liquid rows 2004-12 (analytics lake atoms/dense/cuts.json)


def _s2d_rally(st):
    # 📉🚀 S2D bear rally (user ✅ 2026-11-05 "ki, daamate ×0.5 da forward testi"): two of the three EMA pairs (9/20, 20/50, 50/200)
    # bearish = PHYS:S2D, and ret20 in the top quintile (≥ +8.6 %) = a downtrend stock that just rallied hard. Found by the L4
    # discovery engine without a hypothesis, confirmed on the never-read HOLDOUT: VETO_HOLDOUT_V1 H2 2023-26 −1.83 pp (block upper
    # −0.66, 3/4 years, 3/3 bands, J0 −0.66), every year 2004-25 negative (22/22). Brain candidates hit only 0.67 % (+0.15 vs +0.35)
    # → a haircut, not a veto. Forward read S2D_RALLY_FWD_V1 2027-08-02: remove the gate if it does not confirm.
    dn = (st["e9"] < st["e20"]) + (st["e20"] < st["e50"]) + (st["e50"] < st["e200"])
    if dn == 2 and st["ret20"] >= RET20_Q5:
        return False, 0.5, f"S2D bear rally: 2/3 EMA pairs down and ret20 {st['ret20'] * 100:+.1f} % (top quintile) — ×0.5 (HOLDOUT −1.83 pp)"
    return False, 1.0, "not an S2D bear rally"


def _sector_lag(st):
    # 🥇 LEAD-in-LAG (2026-08-06, user's own hypothesis, validated per-edge): rs_intact says
    # the STOCK is strong vs its sector; this adds that the SECTOR is weak vs SPY (20d
    # relative < −1%). A leader inside a laggard group. Four-quadrant gradient on the pooled
    # reversal family (n=217k): strong×lagging +3.61 6/6yr worst +1.29 · strong×leading +2.38
    # · weak×lagging +1.60 4/6yr · weak×leading +0.91 4/6yr worst −4.08 — monotone, so it is
    # a 2-D effect and not one lucky cell. Per-edge: median lift 7/7 edges, SR lift 7/7, and
    # DSR crosses 0.000 → 0.88-0.95 on G3 / G3-Abs / L43 (the three built as own variants).
    # ×1.15 — larger than the 1H-DR booster because the lift is +2.0pp median, not +1.34pp,
    # and it carries a worst-year improvement too. MAX_MULT still caps the stack.
    # ⚠ EXEMPT: it DEGRADES D+L1 (3/5 years, worst −3.88) — see _LEAD_EXEMPT.
    if st["lead_in_lag"]:
        return False, 1.15, ("🥇 leader-in-laggard: stock strong vs its sector AND the sector "
                             "lagging SPY (+2.0pp median, 7/7 edges, DSR 0.00→0.9 on G3/G3A/L43)")
    return False, 1.0, "not a leader-in-laggard configuration (normal — not a suppressor)"


def _macro_vix(st):
    # 🌡️ macro VIX-up (2026-08-06): VIXY 5d change > +3% and NOT a vspike day — the 210
    # sessions (68% of rising-VIX days) that the existing 15m vspike gate cannot see.
    # REPORT-ONLY BY MEASUREMENT: it does NOT move Sharpe (DSR lift 0/7 edges), so it must
    # never resize. What it DOES do is convert 5/6 → 6/6 positive years with a POSITIVE
    # worst year on QZC (−0.09→+0.59), G3 (−0.45→+1.57), WSH (−2.79→+0.89), G3-Abs
    # (−0.92→+1.77) — a stabiliser, not an amplifier. ⚠ it HURTS L43 (worst +2.27→−5.71).
    # Rationale: reversal setups need something to revert FROM; rising fear supplies it.
    if st["macro_vix_up"]:
        return False, 1.0, ("✔ VIX rising (5d >+3%) outside a panic spike: reversal edges run "
                            "5/6→6/6 positive years here — REPORTED ONLY, no resize")
    return False, 1.0, "VIX not rising outside a spike"


def _adx_trend(st):
    # 📐 ADX TREND-UP suppressor (2026-08-07, from the user's Pine port; the script's own
    # hypothesis was the opposite and is REFUTED). ADX>=25 with DI+>DI− is the WORST regime
    # for this book — for BOTH families, because our whole book buys ABSORBED WEAKNESS, not
    # strength (what we call "momentum" — G3 gap-reclaim, Atomic weak-close gap-up, L43 — is
    # reversion-flavoured too). Measured on the ATR exit:
    #   reversal family base +1.87 → TREND-UP −0.83 (2/6yr, n=703 thin)
    #   momentum family base +1.86 → TREND-UP −0.03 (3/6yr, worst −5.81, n=10,242)
    #   per-edge on TREND-UP: QZC −3.25 · D+L1 −2.08 · ATM −1.38
    # REPORT-ONLY: every DSR in the study was 0.000, so this must never resize. It is
    # context for the Opus decider — "the fire is in the one regime our book dislikes".
    # NOT a duplicate of gate_hurst_rough: agreement only 63.5%, corr(adx,hurst) +0.20.
    if st["adx_trend_up"]:
        return False, 1.0, ("ADX trend-up (ADX≥25, DI+>DI−) — REPORT ONLY; ≈ 0 within setup on 2004-21 "
                            "(+0.03, 8/18) and −0.38 on 2021-26 (GATES_HIST_V1)")
    return False, 1.0, "not in an ADX strong-uptrend regime"


def _evidence(st):
    # ⚖️ BOTTOM_EVIDENCE_V1 (2026-10-13, sealed k=2, A PASS): the number of independent validated axes agreeing in
    # t-2..t is a monotone bottom ladder (0 → 6 %, 5+ → 25 % real bottoms) on new-low / retest anchors.
    # EVIDENCE_EDGE_V1 (2026-10-23, sealed 061057fae1359d73, k=1, PASS) measured it on EDGE fires (book exit vs
    # ATR-matched control, day-clustered): ev_n ≤ 1 (no axis besides the edge itself) −4.08 pp [−6.57, −1.49] in
    # VERIFY 2024-26, −4.37 vs the rest, every year (−4.0 / −4.9 / −3.6), MINE −1.13 → VETO. It is rare (0.23 % of
    # fires). Ladder on fires, VERIFY: 2-3 −0.02 · 4 +0.17 · 5+ +0.80 (Spearman 1.0) — descriptive, so 5+ stays
    # report-only (no size bonus without its own sealed test).
    # REPORT-ONLY since 2026-10-26 (user "ki, gaakete 1"): GATES_HIST_V1b (182ed98ac22223e6) on 2004-2021 — ev_n ≤ 1
    # fires were +1.60 pp BETTER within setup (worse in only 6/18 years; 0.12 % of fires) → the 2024-26 veto does not
    # hold. ev_n ≥ 5: +0.25, 15/18 years, WEAK — still report-only.
    n = st["ev_n"]
    if n <= 1:
        return False, 1.0, (f"⚖️ EVIDENCE {n}/8 axes — REPORT ONLY: −4.1 pp in 2024-26 but +1.6 on 2004-2021 "
                            "(GATES_HIST_V1b)")
    if n >= 5:
        return False, 1.0, f"✔ ⚖️ EVIDENCE {n}/8 axes — many layers agree (+0.8 pp vs control on fires, descriptive) — REPORTED ONLY"
    return False, 1.0, f"⚖️ EVIDENCE {n}/8 axes — middle of the ladder"


def _wk_evidence(st):
    # 🗓 WEEKLY_CTX_V1 B (2026-10-24, sealed aef89346, k=3): a fire whose PREVIOUS week had ⚖️W ≥ 5 beat the rest by
    # +0.51 pp [+0.16, +0.84] in VERIFY 2024-26 (every year; MINE +0.65), still +0.3..+0.7 inside the daily ⚖️ buckets.
    # REPORT-ONLY since 2026-11-05 (user "ki, orive rogorc gvirchev ise gaakete"): GATE_STACK_V1 leave-one-out on the Brain's
    # candidates 2021-26 — it touches 49 % of fires and adds +0.002 pp [−0.006, +0.010]; removing it changes nothing measurable,
    # so it no longer sizes (simpler stack). The note stays.
    if st["evw_prev"] >= 5:
        return False, 1.0, f"previous week ⚖️W {st['evw_prev']}/8 — many layers agreed last week (report only: GATE_STACK_V1 ≈ 0)"
    return False, 1.0, f"previous week ⚖️W {st['evw_prev']}/8"


def _wk_repeat(st):
    # 🗓 WEEKLY_CTX_V1 C: the same Edge code already fired on LAST week's weekly bar → the daily fire is late:
    # −0.67 pp [−1.19, −0.15] vs the rest in VERIFY, every year (MINE −0.25). A −1 pp-class effect → haircut, not veto.
    if st["wk_repeat"]:
        return False, 0.8, "⚠ this setup already fired on last week's WEEKLY bar — the daily fire is late (−0.67 pp, WEEKLY_CTX_V1)"
    return False, 1.0, "setup not already on last week's weekly bar"


def _pinned(st):
    # 📌 PINNED (2026-10-25). The USER chose to veto NOW instead of after the forward read: "mikruloba vetoshi exlave
    # shevitanot, iyos forward testi chawerili tu sawinaagmdego gvichvena mere movxsnit".
    # Evidence: PINNED_NOTE_V1, descriptive and post hoc — Edge fires on pinned bars (0.5 % of fires) lost −3.8 pp (MINE)
    # and −3.5 pp [−4.3, −2.7] (VERIFY) vs about +0.3 elsewhere. Typical names: deal-pending GTLS, K, EA, DBRG, TXNM; also
    # SPACs and preferreds. The structural reason: the upside is capped at the deal price.
    # Forward check: PINNED_FWD_V1 (seal d96b5424d7068094), read >= 2027-10-01. If it does NOT confirm, REMOVE this gate.
    if st["pinned"]:
        return True, 0.0, ("⛔ 📌 PINNED — the last 20 closes span ≤ 3 % and ATR ≤ 1.5 %: a stock stuck to one price "
                           "(pending deal / SPAC / preferred); Edge fires here lost −3.5 pp (PINNED_NOTE_V1, forward PINNED_FWD_V1)")
    return False, 1.0, "not pinned"


def _cf_regime(st):
    # 🧊 Coil-Floor × SPY regime (2026-11-29, user "ki, A da B orive gaakete"): COILFLOOR_AGE_V1 H2 SUPPORTED — on an untouched
    # universe Coil-Floor beat the market only with SPY > EMA200 (+0.75 / +0.76 vs +0.01 / −0.09, 2004-12 / 2013-21; diff +0.78,
    # block bound +0.026 = thin, few bear episodes). REPORT ONLY until the forward read CF_REGIME_FWD_V1 (2029-01-02).
    if st["spy_up"] is False:
        return False, 1.0, ("⚠ SPY ≤ EMA200: Coil-Floor ≈ market in this regime (COILFLOOR_AGE_V1 H2) — REPORTED ONLY, no resize")
    return False, 1.0, "SPY > EMA200: Coil-Floor's paying regime"


def _split_seam(st):
    # 🧬 SPLIT SEAM (2026-11-18, routine backlog): the last 10 bars contain a split-sized gap (≥ 1.8×, within 4 % of 2-20:1 or
    # 1:2-1:20) — the stored bars sit on two price bases (SENEA 11-17: 179.31 → 35.57, an unadjusted 5:1 split). Levels, stops
    # and the signal itself are artefacts until the store is re-based. Data-integrity veto (no edge claim).
    if st["split_seam"]:
        return True, 0.0, "⛔ 🧬 SPLIT SEAM — a split-sized gap in the last 10 bars: prices are on two bases, the signal is a data artefact"
    return False, 1.0, "no split seam"


GATES: list[Gate] = [
    Gate("gate_season_decmar", "🗓️ Dec-Mar season suppressor", ("month",), _season),
    Gate("gate_sub200", "⛔ Sub-200 bear-rally", ("close", "e200", "e9", "e20", "e50"), _sub200),
    Gate("gate_no_vol_event", "⛔ No intraday volume event", ("no_vol_event",), _vol_event),
    Gate("gate_vspike", "💥 15m volume concentration", ("iv_vspike",), _vspike),
    Gate("gate_vol_adjacency", "⛔ Vol-extreme / bias-dn veto", ("vol_extreme",), _vol_extreme),
    Gate("gate_mtf", "🕐 MTF confirmation", ("mtf_echo",), _mtf),
    Gate("gate_h1dr", "🕐 1H dual-reclaim booster", ("h1_dr",), _h1dr),
    Gate("gate_gex", "💠 GEX context", ("gex_net",), _gex),
    Gate("gate_earnings", "📅 Post-report window", ("days_since_report",), _earnings),
    Gate("gate_t1nb", "🕯️ T1+NB indecision", ("t1_nb",), _t1nb),
    Gate("gate_hurst_rough", "🌀 Path roughness (Hurst)", ("hurst",), _hurst),
    Gate("gate_conso_compression", "❄️ Compression state", ("conso",), _conso),
    Gate("gate_rs", "🏆 RS integrity", ("rs_intact",), _rs),
    Gate("gate_rs_dr_default", "🏆🕐 RS/DR default", ("rs_intact", "h1_dr"), _rs_dr_default),
    Gate("gate_s2d_rally", "📉🚀 S2D bear rally", ("e9", "e20", "e50", "e200", "ret20"), _s2d_rally),
    Gate("gate_sector_lag", "🥇 Leader-in-laggard", ("lead_in_lag",), _sector_lag),
    Gate("gate_macro_vix", "🌡️ Macro VIX-up", ("macro_vix_up",), _macro_vix),
    Gate("gate_adx_trend", "📐 ADX trend-up regime", ("adx_trend_up",), _adx_trend),
    Gate("gate_evidence", "⚖️ Evidence veto (≤ 1 axis)", ("ev_n",), _evidence),
    Gate("gate_wk_evidence", "🗓 Previous-week ⚖️W ≥ 5 booster", ("evw_prev",), _wk_evidence),
    Gate("gate_wk_repeat", "🗓 Already fired on last week's weekly bar", ("wk_repeat",), _wk_repeat),
    Gate("gate_pinned", "📌 Pinned-stock veto", ("pinned",), _pinned),
    Gate("gate_split_seam", "🧬 Split-seam data veto", ("split_seam",), _split_seam),
    Gate("gate_cf_regime", "🧊 Coil-Floor × SPY regime", ("spy_up",), _cf_regime),
]

# What each gate actually DOES today and on what evidence (Brain Map audit 2026-11-01 — the map reads this, never prose).
# mode: veto (can stop the trade) · size (multiplies the size) · report (shown, changes nothing).
GATE_MODE = {
    "gate_sub200":            ("veto",   "bear-rally veto; measured on the 2021-26 frame (−1..−3.3 per setup)"),
    "gate_vol_adjacency":     ("veto",   "vol-extreme / bias-down suppressor"),
    "gate_hurst_rough":       ("veto",   "veto only at H > 0.65 (pf 0.90, 3/6 yrs, 0.23 % of bars); other Hurst states report only"),
    "gate_split_seam":        ("veto",   "data integrity: unadjusted split-sized gap in the last 10 bars (SENEA 2026-11-17, routine 11-18); no edge claim"),
    "gate_pinned":            ("veto",   "post-hoc (PINNED_NOTE_V1), user-chosen; forward check PINNED_FWD_V1 ≥ 2027-10-01"),
    "gate_h1dr":              ("size",   "×1.1 booster; 52/63 setups on the 2021-26 frame"),
    "gate_sector_lag":        ("size",   "×1.15 booster (leader in a lagging sector); 2021-26 per-edge DSR; exempt D+L1"),
    "gate_wk_evidence":       ("report", "was ×1.1; GATE_STACK_V1 2021-26 touches 49 % of fires for +0.002 pp → report only (user ✅ 2026-11-05)"),
    "gate_wk_repeat":         ("size",   "×0.8 haircut; WEEKLY_CTX_V1 VERIFY 2024-26"),
    "gate_rs_dr_default":     ("size",   "×0.5 when neither RS-intact (≥ 21 d, RS_AGE_V1 user ✅ 2026-11-07) nor 1H-DR, 12 setups in 6 families (user ✅ 2026-11-04); 2004-21 +0.53 seen, forward read 2027-08-15"),
    "gate_s2d_rally":         ("size",   "×0.5 when 2/3 EMA pairs bearish and ret20 top quintile (user ✅ 2026-11-05); L4 discovery → VETO_HOLDOUT_V1 2023-26 −1.83 pp, 22/22 yrs 2004-25; forward read 2027-08-02"),
    "gate_season_decmar":     ("report", "Dec-Mar: 2021-26 only, not supported on 2004-21"),
    "gate_no_vol_event":      ("report", "not supported on 2004-21 (GATES_HIST_V1)"),
    "gate_vspike":            ("report", "≈ 0 within setup on 2004-21 and 2021-26"),
    "gate_mtf":               ("report", "not a negative over 20 years (GATES_HIST_V1b)"),
    "gate_gex":               ("report", "forward log only since 2026-07; read 2027-04-01"),
    "gate_earnings":          ("report", "post-report window −1.17 pp 6/6 yrs (2023-26 sample); reported, not acted on"),
    "gate_t1nb":              ("report", "the −1.24 claim did not hold on 2004-21"),
    "gate_conso_compression": ("report", "the old −3.67 claim did not hold"),
    "gate_rs":                ("report", "RS broken = reported; size not calibrated"),
    "gate_macro_vix":         ("report", "does not move Sharpe (DSR lift 0/7)"),
    "gate_adx_trend":         ("report", "≈ 0 within setup on 2004-21"),
    "gate_evidence":          ("report", "ev ≤ 1 veto withdrawn 2026-10-26: +1.6 on 2004-21 (GATES_HIST_V1b)"),
    "gate_cf_regime":         ("report", "Coil-Floor only: SPY ≤ EMA200 ≈ market (COILFLOOR_AGE_V1 H2 +0.78, bound +0.026); user ✅ 2026-11-29 report-only; forward CF_REGIME_FWD_V1 2029-01-02"),
}


def describe() -> list:
    """[{id, title, mode, evidence}] for every gate, in evaluation order (+ the user-approved override gate)."""
    out = [{"id": g.fid, "title": g.title, "mode": GATE_MODE.get(g.fid, ("report", "unlabelled"))[0],
            "evidence": GATE_MODE.get(g.fid, ("report", "unlabelled"))[1]} for g in GATES]
    out.append({"id": "gate_override", "title": "🔁 Approved override", "mode": "size",
                "evidence": "a monitor's proposal the user approved (brain/loopclose.py)"})
    return out


# Setups whose own definition REQUIRES range expansion — the compression gate measured
# NEGATIVE on exactly these three, so it must not be applied to them.
_CONSO_EXEMPT = {"engulfabs", "engulf_absorb_rev", "l43triple", "g3abs"}
# Wyckoff Spring is the one documented setup that prefers a SMOOTH path (+0.11→+1.58 with
# H>0.55) and is HURT by roughness (−0.57): a shakeout inside a controlled range.
_HURST_EXEMPT = {"spring", "wyckoff_spring"}
_CF_IDS = {"coil_floor"}
# 🥇 the leader-in-laggard boost measured NEGATIVE on D+L1 (3/5 years, worst −3.88)
# and the 🌡️ VIX-up context measured negative on L43 (worst +2.27 → −5.71).
_LEAD_EXEMPT = {"dl1", "d_l1_reversal"}
_VIXUP_EXEMPT = {"l43triple", "l43triple_quiet"}
# 🏆🕐 RS/DR default applies only to these Brain setups (families with a positive RS/DR contrast on 2004-21: Zone-Retest, Washout,
# RTB-Base, QZ-Capit, G3, D+L1). Confluence (+0.02) and L43 (−0.17) are deliberately not in it.
_RSDR_FAMILY = {"zrt_l46", "washout", "washout_iv", "washout_vs", "rtb_base", "qz_capit",
                "g3_gap", "g3abs", "g3abs_mid", "g3g3rl", "g3rl", "d_l1_reversal"}


def evaluate(state: dict, edge_id: str = "") -> dict:
    """Run every applicable gate. Returns {veto, reason, mult, checks[], applied, abstained}."""
    checks, mult = [], 1.0
    for g in GATES:
        if g.fid == "gate_sector_lag" and edge_id in _LEAD_EXEMPT:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": f"exempt — measured negative on {edge_id}"})
            continue
        if g.fid == "gate_macro_vix" and edge_id in _VIXUP_EXEMPT:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": f"exempt — measured negative on {edge_id}"})
            continue
        if g.fid == "gate_conso_compression" and edge_id in _CONSO_EXEMPT:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": f"exempt — {edge_id} requires range expansion"})
            continue
        if g.fid == "gate_rs_dr_default" and edge_id not in _RSDR_FAMILY:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": "not one of the RS/DR-default setups"})
            continue
        if g.fid == "gate_cf_regime" and edge_id not in _CF_IDS:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": "Coil-Floor only"})
            continue
        if g.fid == "gate_hurst_rough" and edge_id in _HURST_EXEMPT:
            checks.append({"id": g.fid, "title": g.title, "applicable": False, "veto": False,
                           "mult": 1.0, "note": f"exempt — {edge_id} prefers a smooth path"})
            continue
        r = g.run(state)
        checks.append(r)
        if r["veto"]:
            return {"veto": True, "reason": f"{r['title']} — {r['note']}", "mult": 0.0,
                    "checks": checks,
                    "applied": sum(1 for c in checks if c["applicable"]),
                    "abstained": sum(1 for c in checks if not c["applicable"])}
        mult *= r["mult"]

    # 🔁 user-approved override for this setup (brain/loopclose.py: a monitor's proposal the user said yes to)
    try:
        from .loopclose import overrides as _ovr
        o = _ovr().get(edge_id)
    except Exception:
        o = None
    if o is not None:
        om = float(o.get("mult", 1.0))
        chk = {"id": "gate_override", "title": "🔁 Approved override", "applicable": True, "veto": om <= 0, "mult": om,
               "note": f"user approved {o.get('proposal')} on {o.get('approved')}"}
        checks.append(chk)
        if om <= 0:
            return {"veto": True, "reason": f"{chk['title']} — setup paused ({chk['note']})", "mult": 0.0, "checks": checks,
                    "applied": sum(1 for c in checks if c["applicable"]), "abstained": sum(1 for c in checks if not c["applicable"])}
        mult *= om

    applied = sum(1 for c in checks if c["applicable"])
    abstained = sum(1 for c in checks if not c["applicable"])
    if mult < MIN_MULT:
        stack = "; ".join(f"{c['title']} ×{c['mult']:.2f}" for c in checks
                          if c["applicable"] and c["mult"] < 1)
        return {"veto": True, "reason": f"suppressor stack ×{mult:.2f} below {MIN_MULT} — {stack}",
                "mult": mult, "checks": checks, "applied": applied, "abstained": abstained}
    return {"veto": False, "reason": "", "mult": round(min(mult, MAX_MULT), 3), "checks": checks,
            "applied": applied, "abstained": abstained}


def summary(res: dict) -> str:
    """One log line for the spine."""
    parts = [f"{c['title'].split()[0]}{'⚠' if '⚠' in c['note'] else ('✓' if c['mult'] >= 1 else '↓')}"
             for c in res["checks"] if c["applicable"]]
    return (f"gates: ×{res['mult']} ({res['applied']} applied, {res['abstained']} abstained)"
            + (" · " + " ".join(parts) if parts else ""))
