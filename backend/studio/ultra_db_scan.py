"""
studio/ultra_db_scan.py — DB-backed ULTRA scan.

Returns the latest bar per ticker from the enriched Studio DB in a row shape
compatible with the existing UltraScanPanel.jsx client-side filtering.

Speed: ~1-2 seconds for ~3,700 SP500+NASDAQ rows (vs ~30-60 min live scan).
Freshness: matches DB's last bar (updated daily at 17:00 ET via incremental refresh).
"""
from __future__ import annotations

import json
import logging
import time
from typing import Optional

import pandas as pd

from studio.db import get_conn

log = logging.getLogger(__name__)


# ── Columns we expose in the row payload (UI-compatible field names) ─────────
# The UltraScanPanel.jsx client reads these field names from each row.
_DB_TO_UI_COL_MAP = {
    # Identity
    "ticker":            "ticker",
    "universe":          "universe",
    "sector":            "sector",
    "date":              "scan_date",
    # OHLC / price
    "close":             "last_price",
    "open":              "open",
    "high":              "high",
    "low":               "low",
    "volume":            "volume",
    "avg_vol_20d":       "avg_vol",
    # Scoring
    "turbo_score":       "turbo_score",
    "turbo_score_n3":    "turbo_score_n3",
    "turbo_score_n5":    "turbo_score_n5",
    "turbo_score_n10":   "turbo_score_n10",
    "ultra_score":       "ultra_score",
    "final_bull_score":  "final_bull_score",
    "final_regime":      "final_regime",
    "gog_score":         "gog_score",
    "gog_tier":          "gog_tier",
    "beta_score":        "beta_score",
    "beta_zone":         "beta_zone",
    # PreBreakout v2 (data-derived OOS-validated score)
    "prebreak_v2":       "prebreak_v2",
    "prebreak_v2_band":  "prebreak_v2_band",
    "prebreak_v3":       "prebreak_v3",
    "prebreak_v3_reasons": "prebreak_v3_reasons",
    # Profile
    "profile_score":     "profile_score",
    "profile_category":  "profile_category",
    "sweet_spot_active": "sweet_spot_active",
    "late_warning":      "late_warning",
    # Numeric indicators (computed in enricher)
    "rsi_14":            "rsi",
    "cci_20":            "cci",
    "change_pct":        "change_pct",
    # T/Z state
    "t_sig":             "tz_sig_t",
    "z_sig":             "tz_sig_z",
    "tz_bull":           "tz_bull",
    # L signal (chart-format) and TZ/WLNBB strings
    "l_sig":             "tz_wlnbb_l_signal",
    # U1–U9 / DN1–DN9 (ema_ub.py) — passed through as-is
    "u_sig":             "u_sig",
    "dn_sig":            "dn_sig",
    "u_n":               "u_n",
    "dn_n":              "dn_n",
    "ub_early":          "ub_early",
    "full_suffix":       "tz_wlnbb_ne_suffix",  # approximation
    "ne_suffix":         "tz_wlnbb_ne_suffix",
    "wick_suffix":       "tz_wlnbb_wick_suffix",
    "bar_body_wick":     "tz_wlnbb_bar_body_wick",
    "bar_gap_range":     "tz_wlnbb_bar_gap_range",
    "bar_line5":         "tz_wlnbb_bar_line5",
    # ⟂ CISD  [260815] — the structural half is the one that carries; the merged
    # sig_cisd_cplus mixes it with completion-born events and dilutes it
    "sig_cisd_plus_struct":  "cisd_plus_struct",
    "sig_cisd_minus_struct": "cisd_minus_struct",
    "sig_cisd_seq":          "cisd_seq",
    "sig_cisd_mpm":          "cisd_mpm",
    # RTB
    "rtb_phase":         "rtb_phase",
    "rtb_total":         "rtb_total",
    # 260523
    "ad_fresh":          "ad_fresh",
    "ad_cluster":        "ad_cluster",
    "wyc_phase":         "wyc_phase",
    "wyc_spring":        "wyc_spring",
    "wyc_sos":           "wyc_sos",
    "wyc_in_tr":         "wyc_in_tr",
    "wyc_sow":           "wyc_sow",
    "swing_type":        "swing_type",
    "prebreak_score":    "prebreak_score",
    "prebreak_prime":    "prebreak_prime",
    "prebreak_ready":    "prebreak_ready",
    "prebreak_watch":    "prebreak_watch",
    "pb_lvbo":           "pb_lvbo",
    "pb_wvf_confirm":    "pb_wvf_confirm",
    "pb_stop_cause":     "pb_stop_cause",
    "pb_macro_penalty":  "pb_macro_penalty",
    "pb_pp_rtv":         "pb_pp_rtv",
    "pb_fly_cd_c":       "pb_fly_cd_c",
    "pb_follow_confirm": "pb_follow_confirm",
    "seq_l34_eb":        "seq_l34_eb",
    # Williams pivots
    "swing_type_3":      "swing_type_3",
    "swing_type_5":      "swing_type_5",
    "pct_to_next_hh_3":  "pct_to_next_hh_3",
    "pct_to_next_hl_3":  "pct_to_next_hl_3",
}

# Frontend-filter-key → DB-column alias map. The DB stores signals as `sig_*`
# (CSV-import convention), but the Ultra UI's SIG_GROUPS filter keys use the
# live-scan naming (`best_sig`, `vol_spike_20x`, `preup66`, etc.). Without
# aliases the JS filter `!!r[k]` always evaluates to false in DB-instant mode.
_UI_KEY_TO_DB_COL: dict[str, str] = {
    # VABS
    "best_sig":       "sig_best",
    "strong_sig":     "sig_strong",
    "abs_sig":        "sig_abs",
    "climb_sig":      "sig_clm",
    "load_sig":       "load",
    "vol_spike_5x":   "sig_vol_5x",
    "vol_spike_10x":  "sig_vol_10x",
    "vol_spike_20x":  "sig_vol_20x",
    # Wyckoff VABS
    "ns":             "sig_ns_vabs",
    "nd":             "sig_nd_vabs",
    "sc":             "sig_sc",
    "bc":             "sig_bc",
    # Combo / 2809
    "buy_2809":       "sig_buy",
    "sig3g":          "sig_3g",
    "bias_up":        "sig_bias_up",
    "bias_down":      "sig_bias_dn",
    "svs_2809":       "svs",
    "conso_2809":     "sig_conso",
    "va":             "sig_va",
    # F / G
    "cd":             "sig_cd",
    "ca":             "sig_ca",
    "cw":             "sig_cw",
    "g1":             "sig_g1",
    "g2":             "sig_g2",
    "g4":             "sig_g4",
    "g6":             "sig_g6",
    "g11":            "sig_g11",
    "seq_bcont":      "sig_seq_bcont",
    # WLNBB / TZ_WLNBB-style L flags
    "fri34":          "sig_fri34",
    "fri43":          "sig_fri43",
    "fri64":          "sig_fri64",
    "l555":           "sig_l555",
    "only_l2l4":      "sig_l2l4",
    "blue":           "sig_blue",
    "cci_ready":      "sig_cci",
    "cci_0_retest":   "sig_cci0r",
    "cci_blue_turn":  "sig_ccib",
    "fuchsia_rh":     "sig_rh",
    "fuchsia_rl":     "sig_rl",
    "pre_pump":       "sig_pp",
    # Wick X
    "x2_wick":        "sig_x2",
    "x1g_wick":       "sig_x1g",
    "x1_wick":        "sig_x1",
    "x3_wick":        "sig_x3",
    "wick_bull":      "sig_wk_up",
    "wick_bear":      "sig_wk_dn",
    # ULTRA v2
    "best_long":      "sig_best_up",
    "fbo_bull":       "sig_fbo_up",
    "fbo_bear":       "sig_fbo_dn",
    "eb_bull":        "sig_eb_up",
    "eb_bear":        "sig_eb_dn",
    "ultra_3up":      "sig_3up",
    # Delta / CISD / PARA
    "d_flip_bull":       "sig_flp_up",
    "d_orange_bull":     "sig_org_up",
    "d_blast_bull_red":  "sig_dd_up_red",
    "d_surge_bull_red":  "sig_d_up_red",
    "d_surge_bear_grn":  "sig_d_dn_green",
    "d_blast_bear_grn":  "sig_dd_dn_green",
    "d_vd_div_bull":     "sig_ns_delta",
    "d_vd_div_bear":     "sig_nd_delta",
    # PREUP / PREDN
    "preup66": "sig_p66", "preup55": "sig_p55", "preup89": "sig_p89",
    "preup3":  "sig_p3",  "preup2":  "sig_p2",  "preup50": "sig_p50",
    "predn66": "sig_d66", "predn55": "sig_d55", "predn89": "sig_d89",
    "predn3":  "sig_d3",  "predn2":  "sig_d2",  "predn50": "sig_d50",
    # T/Z transitions
    "tz_bull_flip":   "sig_tz_flip",
    # Down-variants (BX↓/BE↓/FBO↓/EB↓/VBO↓)
    # BO↓/BX↓/BE↓ are their own WLNBB signals (wlnbb_engine BO_DN/BX_DN/BE_DN). They used to alias
    # to sig_vbo_dn ("closest semantic match"), so all three chips showed VBO↓ on Ultra AND on
    # Superchart (api_bar_signals mirrors this table). Ultra now passes the real `bars` columns
    # through (above, wins over this table); these entries serve api_bar_signals' sig_*_dn.
    "bo_dn":          "sig_bo_dn",
    "bx_dn":          "sig_bx_dn",
    "be_dn":          "sig_be_dn",
    "vbo_dn":         "sig_vbo_dn",
    "fbo_bear":       "sig_fbo_dn",
    "eb_bear":        "sig_eb_dn",
    "wick_bear":      "sig_wk_dn",
    # PARA — Parabola Start Detector (Pine 260420)
    "para_prep":      "sig_para_prep",
    "para_start":     "sig_para_start",
    "para_plus":      "sig_para_plus",
    "para_retest":    "sig_para_retest",
    # FLY — ABCD EMA DP (Pine 260424)
    "fly_abcd":       "sig_fly_abcd",
    "fly_cd":         "sig_fly_cd",
    "fly_bd":         "sig_fly_bd",
    "fly_ad":         "sig_fly_ad",
    # GOG context — DB has these as bare cols (g1p, g2p, g3p, g1l, g2l, g1c, g2c, g3c)
    "gog_g1p":        "g1p",
    "gog_g2p":        "g2p",
    "gog_g3p":        "g3p",
    "gog_g1l":        "g1l",
    "gog_g2l":        "g2l",
    "gog_g1c":        "g1c",
    "gog_g2c":        "g2c",
    "gog_g3c":        "g3c",
    # !EXT alias — frontend filter `r => !r.already_extended`
    "already_extended": "already_extended_flag",
    # B-family signals (B1..B11) — direct sig_b* mapping
    **{f"b{n}": f"sig_b{n}" for n in range(1, 12)},
    "any_b":          "sig_any_b",
    # F-family signals (F1..F11) — direct sig_f* mapping
    **{f"f{n}": f"sig_f{n}" for n in range(1, 12)},
    "any_f":          "sig_any_f",
    # CISD / Para mini-flags + GOG plus
    "cisd_cplus":      "sig_cisd_cplus",
    "cisd_cplus_minus":"sig_cisd_cplus_minus",
    "cisd_cplus_mm":   "sig_cisd_cplus_mm",
    "gog_plus":        "sig_gog_plus",
    "any_p":           "sig_any_p",
    "any_d":           "sig_any_d",
    "not_ext":         "sig_not_ext",
    # 260308 + L88 — backfilled via direct UPDATE from CSV.
    "sig_l88":         "sig_l88",
    "sig_260308":      "sig_260308",
    # TZ/WLNBB volume-bucket alias for the L-signal panel "VB / B / N" filters.
    # DB stores `vol_bucket` ("B" / "L" / "N"); UI filter checks `tz_wlnbb_volume_bucket`.
    # We mirror the value as-is so the JS filter (== 'VB' / 'B' / 'N') still works
    # when the user's CSV emitted those code letters.
}


# Signals exposed as-is (DB col name == UI key)
_PASSTHROUGH_SIGNAL_COLS = [
    # T family
    *(f"sig_t{n}" for n in range(1, 13)),
    "sig_t1g", "sig_t2g",
    # Z family
    *(f"sig_z{n}" for n in range(1, 13)),
    "sig_z1g", "sig_z2g",
    # L family
    "sig_l_any", "l34", "l43", "l22", "be_up", "bo_up", "bx_up", "vbo_up",
    # the REAL WLNBB down-breaks (`bars` carries them — incremental_delta writes them from
    # sig_bo_dn/sig_bx_dn/sig_be_dn). Missing here before 2026-09-28, so the alias table below
    # filled all three with VBO↓ (user-approved fix, "ki").
    "bo_dn", "bx_dn", "be_dn",
    "sig_l1", "sig_l2", "sig_l3", "sig_l4", "sig_l5", "sig_l6",
    "sig_fri34", "sig_fri43", "sig_fri64", "sig_l555", "sig_l2l4",
    "sig_blue", "sig_cci", "sig_cci0r", "sig_ccib",
    "sig_rl", "sig_rh", "sig_pp", "sig_be_any",
    # GOG
    "sig_g1", "sig_g2", "sig_g4", "sig_g6", "sig_g11", "sig_gog_plus",
    "g1p", "g2p", "g3p", "g1l", "g2l", "g1c", "g2c", "g3c",
    # FLY
    "sig_fly_abcd", "sig_fly_cd", "sig_fly_bd", "sig_fly_ad",
    # WICK
    "sig_wk_up", "sig_wk_dn", "sig_x1", "sig_x2", "sig_x1g", "sig_x3",
    # TZ state
    "sig_tz", "sig_tz_flip", "sig_bias_up", "sig_bias_dn",
    # VABS / volume
    "sig_best", "sig_strong", "sig_abs", "sig_clm", "sig_sc", "sig_bc",
    "sig_best_up", "sig_fbo_up", "sig_eb_up", "sig_3up",
    "sig_fbo_dn", "sig_eb_dn", "sig_vbo_dn",
    "sig_va", "sig_vol_5x", "sig_vol_10x", "sig_vol_20x",
    # PREUP/PREDN
    "sig_p2", "sig_p3", "sig_p50", "sig_p55", "sig_p66", "sig_p89", "sig_any_p",
    "sig_d2", "sig_d3", "sig_d50", "sig_d55", "sig_d66", "sig_d89", "sig_any_d",
    # Combo
    "sig_buy", "sig_3g", "sig_conso", "sig_svs",
    "sig_cd", "sig_ca", "sig_cw", "sig_seq_bcont",
    "rocket", "hilo_buy", "three_g", "svs", "sq", "load", "f8",
    # Delta / CISD / PARA
    "sig_flp_up", "sig_org_up", "sig_dd_up_red", "sig_d_up_red",
    "sig_d_dn_green", "sig_dd_dn_green",
    "sig_cisd_cplus", "sig_cisd_cplus_minus", "sig_cisd_cplus_mm",
    "sig_para_prep", "sig_para_start", "sig_para_plus", "sig_para_retest",
    # EMA / RSI position
    "price_gt_20", "price_gt_50", "price_gt_89", "price_gt_200",
    "price_lt_20", "price_lt_50", "price_lt_89", "price_lt_200",
    "rsi_le_35", "rsi_ge_70",
    # Meta
    "sig_not_ext", "already_extended_flag",
    # 260523 enrichment booleans
    "wvf_spike", "vix_range", "psar_bull", "psar_bear",
    # 260308 + L88 (backfilled + enricher)
    "sig_260308", "sig_l88",
    # ULTRA v2 (enricher-computed)
    "eb_bull", "eb_bear", "fbo_bull", "fbo_bear",
    "bf_buy", "bf_sell", "ultra_3up", "ultra_3dn",
    "best_long", "best_short",
    # PARA (also has sig_para_* via CSV import; pass-through preferred)
    "para_prep", "para_start", "para_plus", "para_retest",
    # FLY (also has sig_fly_* via CSV import)
    "fly_abcd", "fly_cd", "fly_bd", "fly_ad",
    # Delta / order-flow signals (enricher-computed)
    "d_strong_bull", "d_strong_bear",
    "d_absorb_bull", "d_absorb_bear",
    "d_div_bull",    "d_div_bear",
    "d_cd_bull",     "d_cd_bear",
    "d_surge_bull",  "d_surge_bear",
    "d_blast_bull",  "d_blast_bear",
    "d_vd_div_bull", "d_vd_div_bear",
    "d_spring",      "d_upthrust",
    "d_flip_bull",   "d_flip_bear",   "d_orange_bull",
    "d_blast_bull_red", "d_blast_bear_grn",
    "d_surge_bull_red", "d_surge_bear_grn",
    # Wyckoff V2 Soft state machine (260529)
    "w2_sc", "w2_ar", "w2_st", "w2_spring", "w2_sos", "w2_jac", "w2_lps",
    "w2_evr", "w2_accum", "w2_break", "w2_state",
    # Wyckoff structure triggers (260529_WYCK_TRIG)
    "wt_valid_tr", "wt_sos", "wt_spring", "wt_lps", "wt_evr",
]


class _Row(dict):
    """dict with a Series-like `.index` (membership only) — see the PERF note in run_ultra_db_scan."""
    __slots__ = ()

    @property
    def index(self):
        return self.keys()


def _row_to_dict(row: pd.Series) -> dict:
    """Convert a DB row to the UI-compatible row dict.

    - All booleans/SMALLINT cols passthrough as 0/1.
    - Renamed via _DB_TO_UI_COL_MAP for fields with different UI names.
    - Computed fields: tz_sig (combined T/Z), tz_bull boolean.
    """
    out = {}
    # Renamed fields
    for db_col, ui_col in _DB_TO_UI_COL_MAP.items():
        if db_col in row.index:
            val = row[db_col]
            if pd.isna(val):
                val = None
            elif isinstance(val, float) and (val != val or val in (float("inf"), float("-inf"))):
                val = None
            out[ui_col] = val

    # Passthrough signal flags
    for col in _PASSTHROUGH_SIGNAL_COLS:
        if col in row.index:
            v = row[col]
            try:
                out[col] = int(v) if v is not None and not pd.isna(v) else 0
            except (TypeError, ValueError):
                out[col] = 0

    # Frontend-filter aliases — copy DB sig_* values onto the live-scan key
    # names that SIG_GROUPS in UltraScanPanel.jsx expects. Without these the
    # client-side `!!r[k]` filter always fails for non-T/Z signals.
    for ui_key, db_col in _UI_KEY_TO_DB_COL.items():
        if ui_key in out:
            continue  # don't overwrite if already set elsewhere
        if db_col in row.index:
            v = row[db_col]
            try:
                out[ui_key] = int(v) if v is not None and not pd.isna(v) else 0
            except (TypeError, ValueError):
                out[ui_key] = 0

    # ── String-field aliases for the TZ/WLNBB L-signal panel filters ────────
    # The UI checks r.tz_wlnbb_volume_bucket / r.tz_wlnbb_l_signal / ne / wick
    # / body_wick / gap_range / line5 directly with === string equality.
    vol_bucket = row.get("vol_bucket") if "vol_bucket" in row.index else None
    if vol_bucket is not None and not pd.isna(vol_bucket):
        out["tz_wlnbb_volume_bucket"] = str(vol_bucket)
        out["vol_bucket"]             = str(vol_bucket)
    # L-signal chart string (e.g. "L34", "L43", "FRI34")
    lsig = row.get("l_sig") if "l_sig" in row.index else None
    if lsig is not None and not pd.isna(lsig):
        out["tz_wlnbb_l_signal"] = str(lsig)
    # NE suffix / wick suffix / body-wick / gap-range / line5
    # [260815] ⚛ physics and ⟂ CISD, added to the screener because they were added to
    # the superchart the same day. A column the chart marks and the screener cannot
    # filter is half a feature: you can see the state on one name and not go looking
    # for it across the universe.
    #
    # Passed through under their own DB names rather than a tz_wlnbb_ alias — those
    # aliases exist for columns that predate the naming, and inventing new ones would
    # add a translation layer with nothing on the other side of it.
    for db_col, ui_key in (
        ("ne_suffix",        "tz_wlnbb_ne_suffix"),
        ("wick_suffix",      "tz_wlnbb_wick_suffix"),
        ("bar_body_wick",    "tz_wlnbb_bar_body_wick"),
        ("bar_gap_range",    "tz_wlnbb_bar_gap_range"),
        ("bar_line5",        "tz_wlnbb_bar_line5"),
        ("phys_r",           "phys_r"),
        ("phys_regime",      "phys_regime"),
        ("phys_m",           "phys_m"),
        ("phys_e",           "phys_e"),
        ("phys_k",           "phys_k"),
        ("phys_c",           "phys_c"),
        ("phys_h",           "phys_h"),
        ("phys_s",           "phys_s"),
        ("phys_ad",          "phys_ad"),
        ("phys_gap_true",    "phys_gap_true"),
        ("phys_wyc",         "phys_wyc"),
    ):
        if db_col in row.index:
            v = row[db_col]
            if v is not None and not pd.isna(v):
                out[ui_key] = str(v)
    # Full line-2 suffix (NE + wick + penetration P/R/H + close A/O/I) so the UI
    # can filter the penetration / close sub-codes that ne/wick alone don't carry.
    for _sfx in ("composite_full_suffix", "full_suffix"):
        if _sfx in row.index:
            _v = row[_sfx]
            if _v is not None and not pd.isna(_v) and str(_v):
                out["tz_wlnbb_full_suffix"] = str(_v)
                break

    # Wyckoff V2 float context (quality scores + TR levels)
    for _fc in ("w2_tr_quality", "wt_quality", "wt_support", "wt_resistance"):
        if _fc in row.index:
            _v = row[_fc]
            if _v is not None and not pd.isna(_v):
                out[_fc] = float(_v)

    # Swing type — DB's `swing_type` is rarely populated; the enricher fills
    # swing_type_3 (Williams 3-3 pivot label: HH/HL/LH/LL). Mirror the 3-3
    # value to r.swing_type so the Ultra Swing-filter (HL/LL/HH/LH/pivot)
    # works in DB mode.
    swing_3 = row.get("swing_type_3") if "swing_type_3" in row.index else None
    if swing_3 is not None and not pd.isna(swing_3) and str(swing_3) != "":
        out["swing_type"] = str(swing_3)

    # Composite tz_sig (combined string)
    tsig = row.get("t_sig") or ""
    zsig = row.get("z_sig") or ""
    out["tz_sig"] = (tsig + zsig) if (tsig or zsig) else ""

    # ULTRA score: compute fresh from DB row signals when not already stored.
    # compute_ultra_score() handles both live and stock_stat/DB row shapes via
    # ultra_signal_parser, so the DB passthrough columns (sig_t2g, l_sig, etc.)
    # give a real ULTRA score that differs from turbo_score.
    if not out.get("ultra_score"):
        try:
            from ultra_score import compute_ultra_score as _compute_ultra_score
            _row_d = dict(row)  # pd.Series → plain dict for ultra_score helper
            _us = _compute_ultra_score(_row_d)
            out["ultra_score"]                    = _us["ultra_score"]
            out["ultra_score_band"]               = _us.get("ultra_score_band", "")
            out["ultra_score_band_v2"]            = _us.get("ultra_score_band_v2", "")
            out["ultra_score_priority"]           = _us.get("ultra_score_priority", "")
            out["ultra_score_reasons"]            = _us.get("ultra_score_reasons", [])
            out["ultra_score_flags"]              = _us.get("ultra_score_flags", [])
            out["ultra_score_raw_before_penalty"] = _us.get("ultra_score_raw_before_penalty", 0)
            out["ultra_score_penalty_total"]      = _us.get("ultra_score_penalty_total", 0)
            out["ultra_score_regime_bonus"]       = _us.get("ultra_score_regime_bonus", 0)
            out["ultra_score_caps_applied"]       = _us.get("ultra_score_caps_applied", [])
            out["ultra_score_cap_reason"]         = _us.get("ultra_score_cap_reason", "")
        except Exception:
            # Last-resort fallback to avoid breaking the scan
            out["ultra_score"] = out.get("final_bull_score")

    # ULTRA Score v3 — reweighted ranker (2026-07-18), attached ALONGSIDE the old score on the
    # DB-instant path too (the frontend UV3 column). The DB row uses rsi_14/close; map them to
    # the keys v3 reads, and inject the 🏆RS/🎯cluster/🎋TLS axes from the cached edge frame.
    try:
        from ultra_score import compute_ultra_score_v3 as _compute_ultra_score_v3
        _v3row = dict(row)
        if _v3row.get("rsi") in (None, ""):
            _v3row["rsi"] = _v3row.get("rsi_14")
        if _v3row.get("last_price") in (None, ""):
            _v3row["last_price"] = _v3row.get("close")
        try:
            from ultra_orchestrator import _v3_axes_map
            _ax = _v3_axes_map().get(out.get("ticker") or _v3row.get("ticker"))
            if _ax:
                # dict since 2026-07-27 (was a 3-tuple) so new axes — 💥iv_vspike / ⛔no_vol_event
                # — flow here without touching this call site again.
                _v3row.update(_ax)
                # conf_n is also a 🎲 score-hits component, so it has to reach the served row,
                # not just the v3 computation it was originally added for.
                if _ax.get("conf_n") is not None:
                    out["conf_n"] = _ax["conf_n"]
        except Exception:
            pass
        _v3 = _compute_ultra_score_v3(_v3row)
        out["ultra_score_v3"]         = _v3["ultra_score_v3"]
        out["ultra_score_v3_band"]    = _v3["ultra_score_v3_band"]
        out["ultra_score_v3_reasons"] = _v3["ultra_score_v3_reasons"]
        # UV3 without the axes — what the 🎲 score-hits UV3 member reads (SCORE_AUDIT_V1, 2026-09-07)
        out["ultra_score_v3_core"]    = _v3.get("ultra_score_v3_core")
    except Exception:
        out["ultra_score_v3"] = None; out["ultra_score_v3_band"] = ""; out["ultra_score_v3_reasons"] = []
        out["ultra_score_v3_core"] = None

    # BUY score (2026-07-03) — the screener's headline Score column: prebreak_v2 backbone
    # (saturated at its HOT threshold) + RSI oversold-position + vol=B, with a two-sided
    # veto (RSI≥60 EXTENDED / RSI<28 KNIFE). Validated path-sim-monotone; see buy_score.py.
    try:
        from buy_score import compute_buy_score as _cbs
        _bs = _cbs(out.get("prebreak_v2"), out.get("rsi"), out.get("vol_bucket"))
        out["buy_score"] = _bs["buy_score"]
        out["buy_tag"]   = _bs["buy_tag"]
    except Exception:
        out["buy_score"] = None
        out["buy_tag"] = ""

    # 🎲 score-hits — how many rankers sit in their own measured good zone. Must run LAST:
    # it reads `out` (not `row`) and needs v3 + buy_score already written above.
    try:
        from ultra_score import compute_score_hits as _csh
        out.update(_csh(out))
    except Exception:
        pass

    # tz_state — pulled from final_regime if available
    fr = row.get("final_regime") or ""
    out["tz_state"] = "bull" if str(fr).lower() == "bull" else ("bear" if str(fr).lower() == "bear" else "")

    # data_source = always "studio_db" for these results
    out["data_source"] = "studio_db"

    return out


def _split_by_depth(conn, tickers: list, need_bars: int, where: str = "", per_universe: bool = False) -> tuple[str, list, list]:
    """(since, deep, short) — lets a "last N bars per ticker" query read a recent date window instead of the full history.

    MEMORY (2026-12-30): ranking the whole 9.9M-row table to keep the last 20-210 bars took the Ultra scan to 18 GB on a
    16 GB machine. `deep` = tickers with at least `need_bars` sessions since `since` (the window alone gives the same last N
    bars); `short` = the rest (new listings, thinly traded, halted) — the caller reads their full history, so the output is
    identical. `where` = the caller's own row filter (it must count the same rows); `per_universe` counts each
    (ticker, universe) pair and calls a ticker short when any of its pairs is short."""
    tickers = sorted({str(t) for t in tickers if t})
    if not tickers:
        return "1900-01-01", [], []
    mx = conn.execute("SELECT max(date) FROM bars").fetchone()[0]
    since = str(pd.Timestamp(mx) - pd.Timedelta(days=int(need_bars * 1.6) + 30))[:10]
    n_sql = "min(n)" if per_universe else "max(n)"
    grp = "ticker, universe" if per_universe else "ticker"
    rows = conn.execute(f"""SELECT ticker, {n_sql} FROM (SELECT {grp}, count(DISTINCT date) n FROM bars
                            WHERE date >= ? {where} GROUP BY {grp}) GROUP BY ticker""", [since]).fetchall()
    n = {str(t): int(c) for t, c in rows}
    deep = [t for t in tickers if n.get(t, 0) >= need_bars]
    short = [t for t in tickers if n.get(t, 0) < need_bars]
    return since, deep, short


_CONF_CACHE: list = [0.0, {}]


def _conf_map() -> dict:
    """{ticker: (conf, top)} for the LATEST bar (2026-07-21, CONF column). EMAs come
    from a light close-history query; every other feature from the last bar itself.
    Kept until the 1D store changes (was 15 min)."""
    import os
    from studio.paths import ANALYTICS_DB
    try:
        key = os.path.getmtime(ANALYTICS_DB)
    except OSError:
        key = None
    if _CONF_CACHE[1] and _CONF_CACHE[0] == key:
        return _CONF_CACHE[1]
    m = {}
    try:
        from conf_score import compute, needed_raw_columns
        from ai_journal.db import get_analytics_conn
        raw = needed_raw_columns()
        rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
        a = get_analytics_conn()
        try:
            # MEMORY (2026-12-30): find each ticker's last bar on two narrow columns, then read the wide row; the closes come
            # from a recent window (_split_by_depth). Delisted tickers stay in: conf_score adds its cells in an order that
            # depends on the whole list, and without them a few scores round 0.1 differently.
            names = [r[0] for r in a.execute("SELECT DISTINCT ticker FROM bars").fetchall()]
            last = a.execute(f"""WITH d AS (SELECT ticker, max(date) AS date FROM bars WHERE close >= 5
                  AND ticker IN (SELECT unnest(?)) GROUP BY ticker)
                SELECT ticker, date, open, close, rsi_14, cci_20,
                coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, coalesce(l_sig,'') ll,
                coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb,
                coalesce(wyc_phase,'') wp,
                coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {rawsel}
                FROM bars JOIN d USING (ticker, date) WHERE close >= 5
                QUALIFY row_number() OVER (PARTITION BY ticker ORDER BY universe) = 1""", [names]).fetchdf()
            since, deep, short = _split_by_depth(a, names, 210, where="AND close >= 5")
            hist = pd.concat([a.execute("""WITH r AS (SELECT ticker, date, max(close) AS cl
                FROM bars WHERE close >= 5 AND date >= ? AND ticker IN (SELECT unnest(?)) GROUP BY 1, 2)
                SELECT ticker, cl FROM (SELECT *, row_number() OVER
                  (PARTITION BY ticker ORDER BY date DESC) rn FROM r)
                WHERE rn <= 210 ORDER BY ticker, rn DESC""", [d0, tk]).fetchdf()
                for d0, tk in ((since, deep), ("1900-01-01", short)) if tk], ignore_index=True)
        finally:
            a.close()
        g = hist.groupby("ticker")["cl"]
        emas = pd.DataFrame({
            "e20": g.apply(lambda s: s.ewm(span=20, adjust=False).mean().iloc[-1]),
            "e50": g.apply(lambda s: s.ewm(span=50, adjust=False).mean().iloc[-1]),
            "e200": g.apply(lambda s: s.ewm(span=200, adjust=False).mean().iloc[-1]),
        }).reset_index()
        last = last.merge(emas, on="ticker", how="left")
        last = last[last.e200.notna()].reset_index(drop=True)
        sc, det, ext, extd = compute(last, with_ext=True)
        for i, tk in enumerate(last["ticker"]):
            if sc[i] != 0 or ext[i] != 0:
                m[str(tk)] = (round(float(sc[i]), 1), det[i], round(float(ext[i]), 1), extd[i])
        _CONF_CACHE[0] = key
        _CONF_CACHE[1] = m
    except Exception:
        log.debug("conf map failed", exc_info=True)
    return m


_SEQ34_CACHE: list = [0.0, {}]


def _seq34_map() -> dict:
    """{ticker: fire} — tickers whose LATEST trading day completed a frozen-OOS-verified
    2-4-bar robust sequence with a good OOS win rate (2026-07-20, user request):
    tier OOS✓ · depth>=2, any ending (T-rule removed 2026-07-20), NO win/ps gate (2026-07-20: confluence axis — frequency is
    fine, the chip shows win% so quality stays visible). 🏆 = DSR>=0.6
    (selection-proof). Reuses seq_scan (the Robust Seqs tab engine). TTL 15 min."""
    import time
    if _SEQ34_CACHE[1] and (time.time() - _SEQ34_CACHE[0]) < 900:
        return _SEQ34_CACHE[1]
    m = {}
    try:
        from seq_scan import today_seq_map
        m = today_seq_map()
        _SEQ34_CACHE[0] = time.time()
        _SEQ34_CACHE[1] = m
    except Exception:
        log.debug("seq34 map failed", exc_info=True)
    return m


# ── ⛓ per-bar sequence window  [260815] ──────────────────────────────────────────
# The screener's N filter asks "did this fire ANYWHERE in the last N bars". A
# sequence is a different question: "was it THIS on the bar before last, THAT
# yesterday, and THIS today". N cannot express order, and order is most of what a
# setup is.
#
# Rather than invent per-bar filter keys, this returns the last three bars' FIELDS
# under the same names the latest-bar row uses. The frontend then runs its existing
# chip predicates against seq3[k] instead of against the row — so every filter that
# already works gains a per-bar form for free, and a new chip needs no sequence code.
_SEQ3_STR = ("t_sig", "z_sig", "l_sig", "full_suffix", "close_suffix", "ne_suffix",
             "wick_suffix", "bar_body_wick", "bar_gap_range", "bar_line5", "vol_bucket",
             "phys_r", "phys_regime", "phys_m", "phys_e", "phys_k", "phys_c", "phys_h",
             "phys_s", "phys_ad", "phys_gap_true", "phys_wyc", "wyc_phase")
_SEQ3_NUM = ("sig_cisd_plus_struct", "sig_cisd_minus_struct", "sig_cisd_seq",
             "sig_cisd_mpm", "rsi_14")
# the string columns the UI reads under a tz_wlnbb_ alias
# the age-based chips: T/Z/L/GOG/PREUP-PREDN and the common toggles. These are the
# ones with no custom predicate, so without them a sequence slot holding "ANY T"
# would match nothing at all.
_SEQ3_FLAGS = (*(f"sig_t{n}" for n in range(1, 13)), "sig_t1g", "sig_t2g", "sig_t",
               *(f"sig_z{n}" for n in range(1, 13)), "sig_z1g", "sig_z2g", "sig_z",
               "sig_tz_flip", "sig_l_any", "l34", "l43", "l22",
               "be_up", "bo_up", "bx_up", "vbo_up",
               "sig_g1", "sig_g2", "sig_g4", "sig_g6", "sig_g11",
               "sig_buy", "sig_3g", "sig_conso", "sig_svs", "sig_va",
               "sig_vol_5x", "sig_vol_10x", "sig_vol_20x",
               "sig_p2", "sig_p3", "sig_p50", "sig_p55", "sig_p66", "sig_p89", "sig_any_p",
               "sig_d2", "sig_d3", "sig_d50", "sig_d55", "sig_d66", "sig_d89", "sig_any_d",
               "ad_fresh", "ad_cluster")
_SEQ3_ALIAS = {"l_sig": "tz_wlnbb_l_signal", "full_suffix": "tz_wlnbb_full_suffix",
               "ne_suffix": "tz_wlnbb_ne_suffix", "wick_suffix": "tz_wlnbb_wick_suffix",
               "bar_body_wick": "tz_wlnbb_bar_body_wick",
               "bar_gap_range": "tz_wlnbb_bar_gap_range",
               "bar_line5": "tz_wlnbb_bar_line5", "vol_bucket": "tz_wlnbb_volume_bucket",
               "sig_cisd_plus_struct": "cisd_plus_struct",
               "sig_cisd_minus_struct": "cisd_minus_struct",
               "sig_cisd_seq": "cisd_seq", "sig_cisd_mpm": "cisd_mpm"}


def _seq3_filter_key(sig_col: str) -> str:
    """sig_* DB column → the frontend filter key. Same mapping the ages use.

    Kept as a module function rather than copied into _enrich_seq3 because the ages
    path already owns this translation; two copies would drift the first time a
    signal is renamed, and the symptom would be a sequence slot that silently
    matches nothing — which is exactly how this function came to exist."""
    if sig_col == "sig_t":       return "tz_any_t"
    if sig_col == "sig_z":       return "tz_any_z"
    if sig_col == "sig_tz_flip": return "tz_bull_flip"
    if sig_col.startswith("sig_t"): return "tz_t" + sig_col[5:]
    if sig_col.startswith("sig_z"): return "tz_z" + sig_col[5:]
    if sig_col.startswith("sig_"):  return sig_col[4:]
    return sig_col


SEQ_BARS = 5   # how deep a sequence can reach. One constant, deliberately visible:
               # every extra bar is another field set on every row of the payload.


def _enrich_seq3(results: list, universes) -> None:
    """Attach seqbars = the last SEQ_BARS bars of filterable fields, oldest first.

    The array is ALIGNED TO THE END: the last element is always today. A ticker with
    a shorter history returns a shorter array rather than a padded one, and the
    frontend indexes from the end — so a rule that only constrains the recent bars
    still matches a name that has not been listed long enough to fill the window."""
    if not results:
        return
    import json as _json                                             # noqa: PLC0415
    from ai_journal.db import get_analytics_conn                     # noqa: PLC0415
    tks = sorted({str(r.get("ticker")) for r in results if r.get("ticker")})
    if not tks:
        return
    # Most screener chips carry NO custom predicate — they are age-based, and the
    # frontend resolves them through sig_ages. Inside a sequence there is no age to
    # consult, so each bar carries the list of filter keys that are TRUE on it. Only
    # the true ones: a bar typically has a handful, so this stays small where a full
    # boolean matrix would not.
    from ai_journal.db import get_analytics_conn as _gac                # noqa: PLC0415
    _c = _gac()
    try:
        _avail = {r[0] for r in _c.execute("DESCRIBE bars").fetchall()}
    finally:
        _c.close()
    flags = [c for c in _SEQ3_FLAGS if c in _avail]
    cols = ", ".join(f"coalesce(CAST({c} AS VARCHAR),'') AS {c}" for c in _SEQ3_STR) \
           + ", " + ", ".join(f"{c}" for c in _SEQ3_NUM) \
           + (", " + ", ".join(f"coalesce({c},0) AS {c}" for c in flags) if flags else "")
    ph = ",".join("?" * len(tks))
    conn = get_analytics_conn()
    try:
        # PERF (2026-10-01): only the last SEQ_BARS sessions are kept, and every result row already
        # passed the ≤ 7-day stale filter, so rank a recent window instead of the full history
        # (the full-history window was ~18 s on all universes). Generous margin for halts/holidays.
        _mx = conn.execute(f"SELECT max(date) FROM bars WHERE ticker IN ({ph})", tks).fetchone()[0]
        _since = str(pd.Timestamp(_mx) - pd.Timedelta(days=SEQ_BARS * 3 + 45))[:10] if _mx is not None else "1900-01-01"
        _q = lambda tick_ph: f"""
            WITH d AS (
              SELECT ticker, date, {cols},
                     row_number() OVER (PARTITION BY ticker, date ORDER BY
                       CASE universe WHEN 'sp500' THEN 0 WHEN 'nasdaq' THEN 1 ELSE 2 END) rn
              FROM bars WHERE ticker IN ({tick_ph}) AND date >= ?
            ), u AS (SELECT * EXCLUDE rn FROM d WHERE rn = 1),
            k AS (SELECT *, row_number() OVER (PARTITION BY ticker ORDER BY date DESC) age
                  FROM u)
            SELECT * FROM k WHERE age <= {SEQ_BARS} ORDER BY ticker, date
        """
        df = conn.execute(_q(ph), tks + [_since]).fetchdf()
        # Thinly traded names whose last SEQ_BARS sessions reach further back than the window
        # (a handful: preferreds, units) get the full-history query, so the output is identical.
        _cnt = df.groupby("ticker").size() if len(df) else pd.Series(dtype=int)
        _short = [t for t in tks if int(_cnt.get(t, 0)) < SEQ_BARS]
        if _short:
            _full = conn.execute(_q(",".join("?" * len(_short))), _short + ["1900-01-01"]).fetchdf()
            df = pd.concat([df[~df.ticker.isin(_short)], _full], ignore_index=True).sort_values(["ticker", "date"])
    finally:
        conn.close()
    by: dict = {}
    for row in df.to_dict("records"):
        bar = {}
        on = [_seq3_filter_key(c) for c in flags if row.get(c)]
        if on:
            bar["k"] = on
        for c in (*_SEQ3_STR, *_SEQ3_NUM):
            v = row.get(c)
            if v is None or (isinstance(v, float) and v != v):
                continue
            bar[_SEQ3_ALIAS.get(c, c)] = v
        by.setdefault(row["ticker"], []).append(bar)
    # oldest → newest, exactly how the chart reads left to right
    for r in results:
        seq = by.get(str(r.get("ticker")))
        if seq:
            r["seqbars"] = seq[-SEQ_BARS:]


_MTF_SETS: dict = {}      # {tf: ((path, mtime), rev set, bs60 set)}


def _mtf_sets() -> tuple[dict, dict]:
    """({tf: {(ticker, day)}} REV turns, the same for buy_score ≥ 60) over the last two weeks of the 4H / 1H / 15m stores.
    All tickers at once and kept until the store file changes (2026-12-30: ~3 s of every scan for the same answer)."""
    _rev_sets: dict = {}
    _bs_sets: dict = {}
    try:
        import os
        import duckdb as _dk
        from studio.paths import db_path as _idbp
        from prebreak_v2 import prebreak_v2_score_sql as _pv2sql
        _BS_T = ("LEAST(GREATEST((1.5*LEAST(GREATEST(COALESCE({v2},0),0),27)"
                 " + 12*(CASE WHEN upper(COALESCE(vol_bucket,''))='B' THEN 1 ELSE 0 END)"
                 " + 0.9*GREATEST(0, 55-COALESCE(rsi_14,50)))*1.3, 0), 100)")
        def _veto(v2col):
            _b = _BS_T.format(v2=v2col)
            return (f"CASE WHEN rsi_14>=60 THEN LEAST({_b},20) "
                    f"WHEN rsi_14<28 THEN LEAST({_b},60) ELSE {_b} END")
        for _tfdb, _v2c in (("4h", "prebreak_v2"), ("1h", "prebreak_v2"),
                            ("15m", f"({_pv2sql()})")):
            try:
                _path = _idbp(f"studio_{_tfdb}.duckdb")
                _key = (_path, os.path.getmtime(_path))
                _hit = _MTF_SETS.get(_tfdb)
                if _hit and _hit[0] == _key:
                    _rev_sets[_tfdb], _bs_sets[_tfdb] = _hit[1], _hit[2]
                    continue
                _c = _dk.connect(_path, read_only=True)
                _rd = _c.execute(f"""
                    WITH r AS (SELECT ticker, date, close, rsi_14,
                        MIN(rsi_14) OVER (PARTITION BY ticker ORDER BY date
                            ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING) m5,
                        LAG(close)  OVER (PARTITION BY ticker ORDER BY date) cp,
                        LAG(rsi_14) OVER (PARTITION BY ticker ORDER BY date) rp
                      FROM bars WHERE close >= 5
                        AND date >= (SELECT max(date) FROM bars) - INTERVAL 14 DAY)
                    SELECT DISTINCT ticker, strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d
                    FROM r WHERE m5 < 38 AND rsi_14 BETWEEN 30 AND 55
                      AND close > cp AND rsi_14 > rp
                """).fetchdf()
                _bd = _c.execute(f"""
                    SELECT DISTINCT ticker, strftime(CAST(date AS TIMESTAMP),'%Y-%m-%d') d
                    FROM bars WHERE close >= 5
                      AND date >= (SELECT max(date) FROM bars) - INTERVAL 6 DAY
                      AND ({_veto(_v2c)}) >= 60
                """).fetchdf()
                _c.close()
                _rev_sets[_tfdb] = set(zip(_rd["ticker"], _rd["d"]))
                _bs_sets[_tfdb] = set(zip(_bd["ticker"], _bd["d"]))
                _MTF_SETS[_tfdb] = (_key, _rev_sets[_tfdb], _bs_sets[_tfdb])
            except Exception:
                _rev_sets[_tfdb] = set(); _bs_sets[_tfdb] = set()
    except Exception:
        pass
    return _rev_sets, _bs_sets


def _enrich_buy_flags(results: list) -> None:
    """🟢 REV / 🔵 BRK buy-flags on the latest bar (validated 2026-07-18, flagval.py; the
    actionable output of the two-zone study). Needs 5-bar RSI lag features not in the
    latest-bar row → one batched DuckDB query for the result tickers' recent daily bars.
      REV = min-5 RSI<38 & RSI 30-55 & up-bar & beta≤13  → +1.04%/win44/PF1.15/+8.4σ/4-6yr
      BRK = RSI crosses 50 up & up-bar & turbo≤28         → +0.57%/+2.1σ/4-6yr (weaker)
    Sets rev_buy/brk_buy (bool) + buy_flag ('🟢REV'|'🔵BRK'|'')."""
    if not results:
        return
    from ai_journal.db import get_analytics_conn
    tks = sorted({str(r.get("ticker")) for r in results if r.get("ticker")})
    if not tks:
        return
    # EDGE fires map (build=False: a cold frame returns {} instead of blocking the scan;
    # the startup warmer fills the (60,3M) frame minutes after boot)
    try:
        from edge_replay import latest_edges_map
        _edge_fires = latest_edges_map()
        # 🏅 RANK_V1 map (2026-09-07): same warm frame; {} when cold
        try:
            from rank_v1 import rank_map as _rank_map_fn
            _rank_map = _rank_map_fn()
        except Exception:
            _rank_map = {}
    except Exception:
        _edge_fires = {}; _rank_map = {}
    _seq34 = _seq34_map()
    _confm = _conf_map()
    a = get_analytics_conn()
    try:
        ph = ",".join("?" * len(tks))
        df = a.execute(f"""
            WITH r AS (SELECT ticker, date, close, rsi_14, coalesce(atr_14,0) atr_14,
                 coalesce(z_sig,'') z, coalesce(t_sig,'') t, coalesce(l_sig,'') l,
                 coalesce(close_suffix,'') sx, coalesce(bar_body_wick,'') bw,
                 coalesce(bar_gap_range,'') gr, coalesce(bar_line5,'') q5,
                 coalesce(vol_bucket,'') vb,
                 row_number() OVER (PARTITION BY ticker,date ORDER BY universe) rn
               FROM bars WHERE ticker IN ({ph})
                 AND date >= (SELECT max(date) FROM bars) - INTERVAL 12 DAY)
            SELECT * EXCLUDE rn FROM r WHERE rn = 1 ORDER BY ticker, date
        """, tks).fetchdf()
    finally:
        a.close()
    from buyseq_context import make_tokens, lookup as _ctx_lookup
    by = {}
    toks = {}
    _atr_db = {}   # {ticker: atr_pct} straight from stored bars.atr_14 (no frame/API dependency)
    for tk, g in df.groupby("ticker"):
        g = g.sort_values("date")
        by[tk] = (g["rsi_14"].to_numpy(float), g["close"].to_numpy(float),
                  [str(x)[:10] for x in g["date"]])
        _lc = float(g["close"].iloc[-1]); _la = float(g["atr_14"].iloc[-1])
        if _lc > 0 and _la > 0:
            _atr_db[tk] = round(_la / _lc, 4)
        _ct, _ft = [], []
        for _z, _t, _l in zip(g["z"], g["t"], g["l"]):
            _c, _f = make_tokens(str(_z), str(_t), str(_l))
            _ct.append(_c); _ft.append(_f)
        toks[tk] = {"c": _ct, "f": _ft,
                    "sx": [str(x) for x in g["sx"]], "bw": [str(x) for x in g["bw"]],
                    "gr": [str(x) for x in g["gr"]], "q5": [str(x) for x in g["q5"]],
                    "vb": [str(x) for x in g["vb"]]}
    # ── MTF confirmation sets (validated 2026-07-19, project_mtf_confirmation) ─────────
    # Per intraday TF, two day-sets over the last ~2 weeks for these tickers:
    #   rev:  the strict REV-turn printed (min5-RSI<38 · RSI 30-55 · up · rising)
    #   bs60: intraday buy_score>=60 (v2 backbone; 15m computes v2 on the fly — its column
    #         is empty there by design, see the nightly hook note in studio_api)
    _rev_sets, _bs_sets = _mtf_sets()
    _TFS = ("4h", "1h", "15m")
    for r in results:
        rev = brk = False
        turn_ok = False
        d0 = d1 = ""
        tk = str(r.get("ticker"))
        d = by.get(tk)
        if d is not None and len(d[0]) >= 2:
            rs, cl, dts = d
            rr, rp, c, cp = rs[-1], rs[-2], cl[-1], cl[-2]
            d0, d1 = dts[-1], dts[-2]
            m5 = float(min(rs[-5:])) if len(rs) >= 5 else float(min(rs))
            up = c > cp
            beta = float(r.get("beta_score") or 0)
            turbo = float(r.get("turbo_score") or 0)
            if rr == rr and rp == rp and c > 0 and cp > 0:      # not-NaN guard
                if m5 < 38 and 30 <= rr <= 55 and up and beta <= 13:
                    rev = True
                if rp < 50 <= rr and up and turbo <= 28:
                    brk = True
                turn_ok = up and rr > rp and rr < 55
        r["rev_buy"] = rev
        r["brk_buy"] = brk
        # MTF annotations (same semantics as the Superchart BUY row)
        def _hit(s):
            return (tk, d0) in s or (tk, d1) in s
        if rev:
            r["mtf_echo"] = _hit(_rev_sets.get("4h", set())) or _hit(_rev_sets.get("1h", set()))
        n_rev = sum(1 for t in _TFS if _hit(_rev_sets.get(t, set())))
        n_bs = sum(1 for t in _TFS if _hit(_bs_sets.get(t, set())))
        if float(r.get("buy_score") or 0) >= 60:
            r["mtf_score_conf"] = n_bs                          # 0-3 (0 = validated hard-skip)
        if turn_ok and n_rev > 0 and not rev and not brk:
            r["turn_echo_n"] = n_rev                            # ①②③
        r["h4_rev_today"] = (tk, d0) in _rev_sets.get("4h", set())
        r["h1_rev_today"] = (tk, d0) in _rev_sets.get("1h", set())
        # heavy institutional VSA line on the latest bar (triple-confluence leg, 2026-07-20:
        # 🟢REV + RED L34 + ▲4H = +2.05%/PF1.32/5-6yr, TRAIN +2.27 ≈ TEST +1.85).
        # RED only (close<open, absorbed weakness): green L34 on a reversal bar is the
        # trap type (−1.01%, PF 0.87, TRAIN −2.81). l_sig never takes L43/L64/L22.
        try:
            _l34_red = float(r.get("last_price") or 0) < float(r.get("open") or 0)
        except (TypeError, ValueError):
            _l34_red = False
        r["heavy_l"] = str(r.get("tz_wlnbb_l_signal") or "") == "L34" and _l34_red
        # ⏱ ATR% for the client-side time-to-target forecast (2026-07-26) — straight from
        # stored bars.atr_14 (nightly-enriched), NOT the edge frame and NOT a Massive call:
        # no cold-frame gaps, no network, always present.
        _ap = _atr_db.get(tk)
        if _ap:
            r["atr_pct"] = _ap
        # ✅ EDGE fires (2026-07-20): validated Edge-board setups on the last 5 bars,
        # from the SAME edge_replay masks the backtest uses. "G3" = today, "G3·2d" = 2 bars ago.
        # 🏅 RANK_V1 (2026-09-07): the day's fire percentile from the sealed A table (rank_v1.py)
        _rk = _rank_map.get((tk, d0)) if _rank_map else None
        if _rk:
            r.update(_rk)
        _ef = _edge_fires.get(tk)
        if _ef:
            r["edges"] = [c if age == 0 else f"{c}·{age}d" for c, age in _ef]
            r["edge_n"] = sum(1 for _, age in _ef if age == 0)
            # EDGE🟢 premium combo (validated 2026-07-20, edgebuy.py): location-reversal
            # setups get a REAL boost from same-bar 🟢REV — QZC +1.65→+2.69 (med flips +),
            # D+L1 +1.60→+3.46 (TRAIN turns +), RTB →+2.04 6/6yr, P55 0.25→+1.89.
            # NOT the others: WSH/ZRT are hurt by REV; CAP/Z11/L43/G3A never coincide.
            # mtf_echo=False is the validated hard veto (−1.07%, 0/6yr) — a vetoed
            # ⚠️REV must not light the premium combo.
            r["edge_rev"] = bool(rev) and r.get("mtf_echo") is not False and any(
                age == 0 and c in ("QZC", "D+L1", "RTB", "P55") for c, age in _ef)
        _sq = _seq34.get(tk)
        if _sq:
            r["seq34"] = _sq
        _cf = _confm.get(tk)
        if _cf:
            if _cf[0] != 0:
                r["conf_score"] = _cf[0]
                if _cf[1]:
                    r["conf_top"] = _cf[1]
            elif len(_cf) > 2 and _cf[2]:
                # gray info-only tier — unvalidated sub-threshold cells, core silent
                r["conf_ext"] = _cf[2]
                if _cf[3]:
                    r["conf_ext_top"] = _cf[3]
        # ⤴/⤵ preceding-sequence context on the BUY signals (2026-07-20 redesign):
        # the fire bar's PRECEDING 2-4 bars looked up in the era-consistent
        # conditioner table (buyseq_context.json). Strongest |lift| wins.
        _sigs = []
        if rev: _sigs.append("rev")
        if brk: _sigs.append("brk")
        if r.get("h4_rev_today"): _sigs.append("h4")
        if r.get("heavy_l"): _sigs.append("lh")
        if r.get("edge_n"): _sigs.append("ea")
        if r.get("edge_rev"): _sigs.append("ep")
        if any(r.get(k) for k in ("fly_abcd", "fly_cd", "fly_bd", "fly_ad")): _sigs.append("fly")
        if r.get("mtf_score_conf") is not None: _sigs.append("score")   # digits (score-day)
        if r.get("turn_echo_n"): _sigs.append("turn")                   # ①②③
        if r.get("h1_rev_today"): _sigs.append("h1")                    # △
        _sigs.append("anyb")   # per-bar mini-forecast (2026-07-20b): every bar gets a look
        if _sigs:
            _tt = toks.get(tk)
            if _tt and len(_tt["c"]) >= 2:
                # sequence ends ON the latest bar (2026-07-20e user fix)
                _hit = _ctx_lookup(dict(_tt), _sigs)
                if _hit:
                    r["seq_ctx"] = _hit
        _flag = ("⚠️REV" if (rev and r.get("mtf_echo") is False) else
                 "🟢REV" if rev else
                 "🔵BRK" if brk else
                 (f"{n_bs}/3" if r.get("mtf_score_conf") is not None else
                  ({1: "①", 2: "②", 3: "③"}.get(r.get("turn_echo_n"), ""))))
        r["buy_flag"] = _flag + ("▲" if r["h4_rev_today"] and _flag else "")


_PT5_CACHE: dict = {"mtime": None, "map": None, "cutoffs": None}
_PT5_CUTOFF = "2026-08-20"


def _enrich_pt5(results: list, include_post_cutoff: bool = False) -> None:
    """PT · Preview families — HISTORICAL research previews over frozen T5/T9/T3/T1 research.

    In-place, additive, and a research annotation only: PT fields are never injected into the
    existing EDGE ranking. Rows dated after a family's own prospective cutoff get no PT mark
    by default, so the live screener cannot quietly break human outcome blindness on forward
    episodes; include_post_cutoff is OBSERVATIONAL MODE and changes nothing in the machine
    forward-validation ledger.

    SCHEMA. This used to read the pre-unification pt5_* column names. When pt5_signals.parquet
    was rebuilt in the shared PT schema the read started raising, and the caller's except
    swallowed it — so every PT5 chip in the screener had been silently dead. It now reads the
    shared schema for all four families and keeps the pt5_* keys the UI already binds to.

    SEALED LAYER ONLY. pt_operational_preview rows are deliberately NOT included: the chart
    shows them clearly labelled, but a screener CHIP is a filter, and filtering on
    FORWARD_SOURCE_HOLD marks is how an operational preview turns into a trading rule.
    """
    import os as _os, json as _json
    base = _os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
    here = _os.path.join(base, "backend")
    fams = [("T5", "5"), ("T9", "9"), ("T3", "3"), ("T1", "1")]
    paths = {f: _os.path.join(base, "data", f"pt{n}_signals.parquet") for f, n in fams}
    try:
        mt = tuple(_os.path.getmtime(p) for p in paths.values())
    except OSError:
        return
    if _PT5_CACHE["mtime"] != mt:
        maps, cutoffs = {}, {}
        for f, n in fams:
            P = pd.read_parquet(paths[f], columns=[
                "ticker", "date", "pt_class", "h1_state", "m15_state", "h1_medoids",
                "h1_match_count", "m15_match_count"])
            maps[f] = {(r.ticker, r.date): r for r in P.itertuples()}
            cut = _PT5_CUTOFF
            fwd = _os.path.join(here, f"{f}_FORWARD_1H_V1.json")
            if _os.path.exists(fwd):
                try:
                    cut = _json.load(open(fwd))["no_backfill"]["seal_date"] or cut
                except Exception:
                    pass
            cutoffs[f] = cut
        _PT5_CACHE["map"] = maps
        _PT5_CACHE["cutoffs"] = cutoffs
        _PT5_CACHE["mtime"] = mt
    maps, cutoffs = _PT5_CACHE["map"], _PT5_CACHE["cutoffs"]

    for r in results:
        d = _row_date(r)
        tk = r.get("ticker")
        any_base = any_h1 = any_m15 = any_strong = False
        hit_fams = []
        for f, n in fams:
            hit = maps[f].get((tk, d))
            if hit is None or (not include_post_cutoff and d > cutoffs[f]):
                r[f"pt{n}"] = False
                continue
            h1 = hit.h1_state == "AVAILABLE_TRUE"
            m15 = hit.m15_state == "AVAILABLE_TRUE"
            strong = str(hit.pt_class).endswith("_STRONG")
            r[f"pt{n}"] = True
            r[f"pt{n}_class"] = hit.pt_class
            r[f"pt{n}_h1_any"] = h1
            r[f"pt{n}_m15_any"] = m15
            r[f"pt{n}_strong"] = strong
            r[f"pt{n}_h1_family"] = hit.h1_medoids
            r[f"pt{n}_m15_n"] = int(hit.m15_match_count)
            any_base = True
            any_h1 |= h1; any_m15 |= m15; any_strong |= strong
            hit_fams.append(f)
        # ALL — the union across families. It is a union, never a strength score: two
        # families marking the same bar are two separate research previews, not one
        # stronger signal.
        r["pt_any"] = any_base
        r["pt_any_h1"] = any_h1
        r["pt_any_m15"] = any_m15
        r["pt_any_strong"] = any_strong
        r["pt_families"] = ",".join(hit_fams)
        r["pt_n_families"] = len(hit_fams)


_MT5_CACHE: dict = {"mtime": None, "map": None}


def _row_date(r: dict) -> str:
    """The scan row's 1D bar date as 'YYYY-MM-DD'. _row_to_dict renames the DB `date` column to the UI
    key `scan_date` (see _DB_TO_UI_COL_MAP), so a parquet enrichment keyed on `date` alone never
    matches a live scan row — PT5/MT5 were joining on an absent key until 2026-09-06."""
    return str(r.get("scan_date") or r.get("date") or "")[:10]


def _enrich_lbal(results: list) -> None:
    """In-place: L-BAL — the 15m WLNBB L-label balance of the session (UDN effort line, UDN+ candle
    line) and the five agreement marks ★ ★★ ★★★ ○○○ XXX, read from data/lbal_signals.parquet
    (lbal_build.py). DESCRIPTIVE ONLY: INTRADAY_EFFORT_BALANCE_V1 closed 16/16 NULL, so these
    fields are never injected into any ranking or score — they are the TradingView label, ported.
    Every row gets the full key set (a miss reads false / '', never undefined)."""
    if not results:
        return
    from studio import lbal_store as LB
    if not LB.available():
        for r in results:
            r.update(LB.MISS)
        return
    m = LB.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        if hit is None:
            r.update(LB.MISS)
        else:
            r.update(hit)


def _enrich_lvx(results: list) -> None:
    """In-place: L-VX — the daily L34 / L46 graded V · VL · VH · VX (volume > SMA20, 15m / 60m echo),
    the "260906_WLNBB_L34_L46_VX_CHART" Pine script ported (lbal_build.py → data/lvx_signals.parquet).
    DESCRIPTIVE ONLY, never a ranking input. Every row gets the full `lvx_*` key set; the eight
    family×tier booleans read "at least this tier" so a chip filter is a threshold, as in the script."""
    if not results:
        return
    from studio import lvx_store as LX
    if not LX.available():
        for r in results:
            r.update(LX.MISS)
        return
    m = LX.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(LX.MISS if hit is None else hit)


def _enrich_pv_multi(results: list) -> None:
    """In-place: PRICE × VOLUME — the nine ordinal shapes of the "260921_PV_MULTI" Pine script,
    computed on BOTH price sources (`pv_c` close, `pv_o` ohlc4) because they disagree on 47% of
    hits. DESCRIPTIVE ONLY: PV_MULTI_V1 sealed k = 9 → 0 BUILD / 4 VETO_CANDIDATE / 5 NULL with
    every cell negative in MINE. The four VETOes are recorded, NOT applied — never a ranking
    input. Every row gets the full `pv_*` key set (a miss reads '' / false, never undefined)."""
    if not results:
        return
    from studio import pv_multi_store as PV
    if not PV.available():
        for r in results:
            r.update(PV.MISS)
        return
    m = PV.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(PV.MISS if hit is None else hit)


def _enrich_vol_echo(results: list) -> None:
    """In-place: VOL ECHO — the "260925_VOL_ECHO" Pine script ported at its defaults (VE / Q / R /
    ▲▼ release / BO▲ BD▼ BOV▲ BDV▼ / SPIKE / SPK). DESCRIPTIVE ONLY: every long study NULL; the
    QR_REL_V1 veto (`ve_qr_rel_veto`) is recorded, NOT applied — never a ranking input. Every row
    gets the full `ve_*` key set (a miss reads false / None, never undefined)."""
    if not results:
        return
    from studio import vol_echo_store as VE
    if not VE.available():
        for r in results:
            r.update(VE.MISS)
        return
    m = VE.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(VE.MISS if hit is None else hit)


def _enrich_turn_rowseq(results: list) -> None:
    """In-place: TURN·58 count + ⟲ROW per-row turn tiers (turn_rowseq_build.py → data/turn_rowseq_signals.parquet,
    computed nightly with the Superchart's own JS). DESCRIPTIVE ONLY: turn-zone identification that
    replicated out of sample; as a trade it does not beat the day's other bars and big-move prediction was
    NULL — never a ranking input. Every row gets the full turn58_* / rs_* key set (a miss reads false)."""
    if not results:
        return
    from studio import turn_rowseq_store as TRS
    if not TRS.available():
        for r in results:
            r.update(TRS.MISS)
        return
    m = TRS.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(TRS.MISS if hit is None else hit)


def _enrich_ovdmap(results: list) -> None:
    """In-place: OVD daily map — OB/RC/CD/HO ·30/·60 + NM? tokens from the "260904_OVD_4_VOLUME_LOGICS
    _DAILY_MAP" Pine script ported for display (ovd_map_build.py → data/ovdmap_signals.parquet).
    DESCRIPTIVE ONLY: the sealed OVD research family closed 0 BUILD / 0 VETO; never a ranking input."""
    if not results:
        return
    from studio import ovdmap_store as OV
    if not OV.available():
        for r in results:
            r.update(OV.MISS)
        return
    m = OV.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(OV.MISS if hit is None else hit)


def _enrich_vol7(results: list) -> None:
    """In-place: VOL7 — the "260829 • 7-Level Volume MR + Sigma" Pine script ported for display
    (vol7_build.py → data/vol7_signals.parquet): MR level M0..M6, σ level, consensus, level jump,
    VB2, SHIFT↑/↓. DESCRIPTIVE ONLY; M5/M6 are NOT the app's WLNBB B/VB bucket. Never a ranking input."""
    if not results:
        return
    from studio import vol7_store as V7
    if not V7.available():
        for r in results:
            r.update(V7.MISS)
        return
    m = V7.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(V7.MISS if hit is None else hit)


def _enrich_shapectx(results: list) -> None:
    """In-place: SHAPE × CONTEXT — the seven body-nest shapes under the Pine display priority, the
    ↑↓ arrow, the EFFORT grade, the 📍🧱🏆 legs, the ⛔KNIFE veto and the two cluster axes
    🎯 diversity / 🔁 density, read from data/shapectx_signals.parquet (shape_ctx_build.py).

    DESCRIPTIVE ONLY — four sealed families, k = 21, 0 BUILD; clustering measured monotonically
    WORSE, not better. The one cell with two-window evidence is `shape_lstup_veto` (LST↑,
    DSR_neg 0.998) and it is a VETO. Never injected into any ranking or score.
    Every row gets the full key set (a miss reads false / 0 / '', never undefined)."""
    if not results:
        return
    from studio import shapectx_store as SC
    if not SC.available():
        for r in results:
            r.update(SC.MISS)
        return
    m = SC.by_dates({_row_date(r) for r in results})
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        r.update(SC.MISS if hit is None else hit)


def _enrich_mt5(results: list) -> None:
    """In-place: MT5+ — a 1D T5 whose SAME T5 also fired on 1H and 15m that session.

    MT5 IS NOT PT5. PT5 is frozen token-family membership (BUY→L5, VOL_W→L46x, ...),
    sealed and cutoff-gated. MT5 is literal same-signal echo. This function reads
    mt5_signals.parquet only and never touches a PT artifact or the PT cache.

    MT5 is a SEARCH-EXPOSED CANDIDATE, not a validated edge, and is never injected into
    any ranking or score -- it is a marker the user asked to be able to see on a chart.
    """
    if not results:
        return
    import os as _os
    base = _os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
    path = _os.path.join(base, "data", "mt5_signals.parquet")
    try:
        mt = _os.path.getmtime(path)
    except OSError:
        return
    if _MT5_CACHE["mtime"] != mt:
        M = pd.read_parquet(path, columns=["ticker", "date", "mt5_class", "mt5_h1",
                                           "mt5_m15", "mt5_conf", "mt5_strong"])
        _MT5_CACHE["map"] = {(r.ticker, r.date): r for r in M.itertuples()}
        _MT5_CACHE["mtime"] = mt
    m = _MT5_CACHE["map"]
    for r in results:
        hit = m.get((r.get("ticker"), _row_date(r)))
        if hit is None:
            r["mt5"] = False
            r["mt5_strong"] = False
            continue
        r["mt5"] = True
        r["mt5_class"] = hit.mt5_class
        r["mt5_h1"] = bool(hit.mt5_h1)
        r["mt5_m15"] = bool(hit.mt5_m15)
        r["mt5_conf"] = int(hit.mt5_conf)
        r["mt5_strong"] = bool(hit.mt5_strong)


def _enrich_seq_patterns(results: list, lookback_n: int = 10) -> None:
    """In-place enrichment: tzt4 / ttt6 / t1seq patterns for DB-mode scan results.
    Runs one DuckDB query per universe group. Sets *_match/*_age/*_tier/*_suffix/*_rsi."""
    if not results:
        return
    import pandas as _pd
    from collections import defaultdict

    # Group by actual universe for the WHERE clause (split rows use ticker-only query)
    by_uni: dict[str, list] = defaultdict(list)
    for r in results:
        uni = r.get("universe") or "sp500"
        by_uni["__any__" if uni == "split" else uni].append(r)

    conn = get_conn(read_only=True)
    lookback = max(int(lookback_n), 1)
    z1g_lb = max(lookback, 65)  # z1gt2g is rare (~9/yr), needs longer window
    try:
        for uni, rows in by_uni.items():
            tickers = [r.get("ticker") for r in rows if r.get("ticker")]
            if not tickers:
                continue
            uni_where = f"AND universe = '{uni}'" if uni != "__any__" else ""
            try:
                since, deep, short = _split_by_depth(conn, tickers, z1g_lb + 4, where=uni_where)
                df = _pd.concat([conn.execute(f"""
                    WITH deduped AS (
                      SELECT ticker, date,
                             sig_t4, sig_z, sig_t, sig_t1, sig_t6,
                             sig_t2, sig_t2g, sig_t3, sig_t5, sig_t9, sig_t10,
                             sig_t1g, sig_t11, sig_t12, sig_z1g,
                             rsi_14, composite_full_suffix
                      FROM bars
                      WHERE ticker IN (SELECT unnest(?)) AND date >= ? {uni_where}
                      QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY universe) = 1
                    ),
                    ranked AS (
                      SELECT *, ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY date DESC) AS rn
                      FROM deduped
                    ),
                    pat AS (
                      SELECT ticker, rn - 1 AS age, rn, rsi_14,
                             composite_full_suffix AS sfx,
                             sig_t4, sig_t1, sig_t6, sig_t3, sig_t9, sig_t2g,
                             LEAD(sig_z,   1) OVER (PARTITION BY ticker ORDER BY rn) AS z_1,
                             LEAD(sig_t,   1) OVER (PARTITION BY ticker ORDER BY rn) AS t_1,
                             LEAD(sig_z,   2) OVER (PARTITION BY ticker ORDER BY rn) AS z_2,
                             LEAD(sig_t,   2) OVER (PARTITION BY ticker ORDER BY rn) AS t_2,
                             LEAD(sig_t4,  2) OVER (PARTITION BY ticker ORDER BY rn) AS t4_2,
                             LEAD(sig_t3,  2) OVER (PARTITION BY ticker ORDER BY rn) AS t3_2,
                             LEAD(sig_t9,  2) OVER (PARTITION BY ticker ORDER BY rn) AS t9_2,
                             LEAD(sig_t10, 2) OVER (PARTITION BY ticker ORDER BY rn) AS t10_2,
                             LEAD(sig_t2,  2) OVER (PARTITION BY ticker ORDER BY rn) AS t2_2,
                             LEAD(sig_t2g, 2) OVER (PARTITION BY ticker ORDER BY rn) AS t2g_2,
                             LEAD(sig_t5,  2) OVER (PARTITION BY ticker ORDER BY rn) AS t5_2,
                             LEAD(sig_t1g, 2) OVER (PARTITION BY ticker ORDER BY rn) AS t1g_2,
                             LEAD(sig_t11, 2) OVER (PARTITION BY ticker ORDER BY rn) AS t11_2,
                             LEAD(sig_t12, 2) OVER (PARTITION BY ticker ORDER BY rn) AS t12_2,
                             LEAD(sig_t1,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t1_1,
                             LEAD(sig_t2,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t2_1,
                             LEAD(sig_t2g, 1) OVER (PARTITION BY ticker ORDER BY rn) AS t2g_1,
                             LEAD(sig_t3,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t3_1,
                             LEAD(sig_t4,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t4_1,
                             LEAD(sig_t5,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t5_1,
                             LEAD(sig_t9,  1) OVER (PARTITION BY ticker ORDER BY rn) AS t9_1,
                             LEAD(sig_t10, 1) OVER (PARTITION BY ticker ORDER BY rn) AS t10_1,
                             LEAD(sig_t11, 1) OVER (PARTITION BY ticker ORDER BY rn) AS t11_1,
                             LEAD(sig_t12, 1) OVER (PARTITION BY ticker ORDER BY rn) AS t12_1,
                             LEAD(sig_t1g, 1) OVER (PARTITION BY ticker ORDER BY rn) AS t1g_1,
                             LEAD(sig_t3,  3) OVER (PARTITION BY ticker ORDER BY rn) AS t3_3,
                             LEAD(sig_z1g, 2) OVER (PARTITION BY ticker ORDER BY rn) AS z1g_2,
                             LEAD(composite_full_suffix, 1) OVER (PARTITION BY ticker ORDER BY rn) AS sfx_1,
                             LEAD(composite_full_suffix, 2) OVER (PARTITION BY ticker ORDER BY rn) AS sfx_2
                      FROM ranked WHERE rn <= {z1g_lb + 4}
                    ),
                    tzt4_m AS (
                      SELECT ticker, age, rsi_14, sfx,
                             CASE WHEN t4_2>0 THEN 'T1'
                                  WHEN t3_2>0 OR t9_2>0 OR t10_2>0 THEN 'T2'
                                  WHEN t2_2>0 OR t2g_2>0 OR t5_2>0 THEN 'T3'
                                  ELSE 'T4' END AS tier
                      FROM pat WHERE sig_t4>0 AND z_1>0
                        AND (t4_2>0 OR t3_2>0 OR t9_2>0 OR t10_2>0 OR t2_2>0
                             OR t2g_2>0 OR t5_2>0 OR t1g_2>0 OR t11_2>0 OR t12_2>0)
                        AND age < {lookback}
                    ),
                    ttt6_m AS (
                      SELECT ticker, age, rsi_14, sfx,
                             CASE WHEN t3_2>0 OR t2_2>0 OR t10_2>0 THEN 'T1'
                                  WHEN t4_2>0 OR t1g_2>0 THEN 'T2'
                                  WHEN t2g_2>0 OR t9_2>0 THEN 'T3'
                                  ELSE 'T4' END AS tier
                      FROM pat WHERE sig_t6>0
                        AND (t1_1>0 OR t2_1>0 OR t2g_1>0 OR t3_1>0 OR t4_1>0
                             OR t5_1>0 OR t9_1>0 OR t10_1>0 OR t11_1>0 OR t12_1>0 OR t1g_1>0)
                        AND (t3_2>0 OR t2_2>0 OR t10_2>0 OR t4_2>0 OR t1g_2>0 OR t2g_2>0
                             OR t9_2>0 OR t5_2>0 OR t11_2>0 OR t12_2>0)
                        AND age < {lookback}
                    ),
                    t1seq_m AS (
                      SELECT ticker, age, rsi_14, sfx,
                             CASE WHEN z_2>0 AND z_1>0 THEN 'T1'
                                  WHEN t_2>0 AND z_1>0 THEN 'T2'
                                  WHEN z_2>0 AND t_1>0 THEN 'T3'
                                  ELSE 'T4' END AS tier
                      FROM pat WHERE sig_t1>0 AND (z_2>0 OR t_2>0) AND (z_1>0 OR t_1>0)
                        AND age < {lookback}
                    ),
                    t3seq_m AS (
                      SELECT ticker, age, rsi_14, sfx,
                             CASE WHEN COALESCE(t3_1,0)=0 AND sfx LIKE 'NBI%' THEN 'fresh-nbi'
                                  WHEN COALESCE(t3_1,0)=0 THEN 'fresh'
                                  WHEN COALESCE(t3_1,0)>0 AND COALESCE(t3_2,0)>0 THEN 'streak'
                                  ELSE 'plain' END AS tier
                      FROM pat WHERE sig_t3>0 AND rsi_14<35 AND age < {lookback}
                    ),
                    t9rsi_m AS (
                      SELECT ticker, age, rsi_14, sfx,
                             CASE WHEN sfx LIKE 'N%' THEN 'premium' ELSE 'base' END AS tier
                      FROM pat WHERE sig_t9>0 AND rsi_14<35 AND age < {lookback}
                    ),
                    z1gt2g_m AS (
                      SELECT ticker, age, rsi_14, sfx_1 AS t1_sfx,
                             CASE WHEN sfx_1 LIKE 'NHA%' AND sfx_2 LIKE 'EDP%' THEN 'premium'
                                  WHEN sfx_1 LIKE 'NHA%' THEN 'hi-nha'
                                  WHEN sfx_2 LIKE 'EDP%' THEN 'hi-edp'
                                  ELSE 'base' END AS tier
                      FROM pat WHERE sig_t2g>0 AND sfx LIKE 'EUR%'
                        AND COALESCE(t1_1,0)>0 AND COALESCE(z1g_2,0)>0
                        AND rsi_14 BETWEEN 35 AND 60 AND age < {z1g_lb}
                    ),
                    agg4 AS (SELECT ticker, MIN(age) AS age4,
                               ARG_MIN(tier,age) AS tier4, ARG_MIN(sfx,age) AS sfx4,
                               ARG_MIN(rsi_14,age) AS rsi4 FROM tzt4_m GROUP BY ticker),
                    agg6 AS (SELECT ticker, MIN(age) AS age6,
                               ARG_MIN(tier,age) AS tier6, ARG_MIN(sfx,age) AS sfx6,
                               ARG_MIN(rsi_14,age) AS rsi6 FROM ttt6_m GROUP BY ticker),
                    agg1 AS (SELECT ticker, MIN(age) AS age1,
                               ARG_MIN(tier,age) AS tier1, ARG_MIN(sfx,age) AS sfx1,
                               ARG_MIN(rsi_14,age) AS rsi1 FROM t1seq_m GROUP BY ticker),
                    agg_t3 AS (SELECT ticker, MIN(age) AS aget3,
                               ARG_MIN(tier,age) AS tiert3, ARG_MIN(sfx,age) AS sfxt3,
                               ARG_MIN(rsi_14,age) AS rsit3 FROM t3seq_m GROUP BY ticker),
                    agg_t9 AS (SELECT ticker, MIN(age) AS aget9,
                               ARG_MIN(tier,age) AS tiert9, ARG_MIN(sfx,age) AS sfxt9,
                               ARG_MIN(rsi_14,age) AS rsit9 FROM t9rsi_m GROUP BY ticker),
                    agg_z1g AS (SELECT ticker, MIN(age) AS agez,
                               ARG_MIN(tier,age) AS tierz, ARG_MIN(t1_sfx,age) AS sfxz,
                               ARG_MIN(rsi_14,age) AS rsiz FROM z1gt2g_m GROUP BY ticker)
                    SELECT r.ticker,
                           a4.age4, a4.tier4, a4.sfx4, a4.rsi4,
                           a6.age6, a6.tier6, a6.sfx6, a6.rsi6,
                           a1.age1, a1.tier1, a1.sfx1, a1.rsi1,
                           at3.aget3, at3.tiert3, at3.sfxt3, at3.rsit3,
                           at9.aget9, at9.tiert9, at9.sfxt9, at9.rsit9,
                           az.agez, az.tierz, az.sfxz, az.rsiz
                    FROM (SELECT DISTINCT ticker FROM ranked WHERE rn=1) r
                    LEFT JOIN agg4  a4  USING (ticker)
                    LEFT JOIN agg6  a6  USING (ticker)
                    LEFT JOIN agg1  a1  USING (ticker)
                    LEFT JOIN agg_t3 at3 USING (ticker)
                    LEFT JOIN agg_t9 at9 USING (ticker)
                    LEFT JOIN agg_z1g az USING (ticker)
                """, [tk, d0]).fetchdf() for d0, tk in ((since, deep), ("1900-01-01", short)) if tk], ignore_index=True)
            except Exception as exc:
                log.warning("_enrich_seq_patterns query failed for %s: %s", uni, exc)
                continue

            lookup = {row.ticker: row for row in df.itertuples(index=False)}
            for r in rows:
                row = lookup.get(r.get("ticker"))
                if row is None:
                    r["tzt4_match"]   = False; r["tzt4_age"]   = None
                    r["ttt6_match"]   = False; r["ttt6_age"]   = None
                    r["t1seq_match"]  = False; r["t1seq_age"]  = None
                    r["t3seq_match"]  = False; r["t3seq_age"]  = None
                    r["t9rsi_match"]  = False; r["t9rsi_age"]  = None
                    r["z1gt2g_match"] = False; r["z1gt2g_age"] = None
                    continue
                def _set(prefix, age_v, tier_v, sfx_v, rsi_v):
                    if age_v is None or (_pd.isna(age_v) if hasattr(_pd, "isna") else False):
                        r[f"{prefix}_match"] = False; r[f"{prefix}_age"] = None
                    else:
                        r[f"{prefix}_match"]  = True
                        r[f"{prefix}_age"]    = int(age_v)
                        r[f"{prefix}_tier"]   = str(tier_v or "")
                        r[f"{prefix}_suffix"] = str(sfx_v or "")
                        r[f"{prefix}_rsi"]    = round(float(rsi_v or 0), 1)
                _set("tzt4",   row.age4,  row.tier4,  row.sfx4,  row.rsi4)
                _set("ttt6",   row.age6,  row.tier6,  row.sfx6,  row.rsi6)
                _set("t1seq",  row.age1,  row.tier1,  row.sfx1,  row.rsi1)
                _set("t3seq",  row.aget3, row.tiert3, row.sfxt3, row.rsit3)
                _set("t9rsi",  row.aget9, row.tiert9, row.sfxt9, row.rsit9)
                _set("z1gt2g", row.agez,  row.tierz,  row.sfxz,  row.rsiz)
    finally:
        conn.close()


def run_ultra_db_scan(
    universes:   list[str] | None = None,
    min_price:   float | None     = None,
    min_volume:  int   | None     = None,
    max_age_days: int             = 7,    # only return tickers whose latest bar is within N days
    age_signals: list[str] | None = None, # if provided, compute bars-ago for these signals
    age_lookback: int             = 20,
) -> dict:
    """Get the most recent enriched bar per ticker as ULTRA-compatible rows.

    Returns dict with `results` (list of row dicts) + metadata.

    Special universe: if universes=['split'], fetches sp500+nasdaq from DB and
    cross-filters to the live reverse-split universe (D-7→D+90 window), then
    enriches each row with split lifecycle metadata.
    """
    universes = universes or ["sp500", "nasdaq"]
    started = time.time()

    # ── CURRENT operational S&P 500 overlay ────────────────────────────────────
    # Resolved from the ORIGINAL request, because split/zone mode below rewrites
    # `universes` to the standard set and would otherwise mask what was asked for.
    # Membership comes from the frozen snapshot; bars.universe is left entirely alone
    # and keeps its historical 618-name semantics for every workflow that relies on it.
    current_members: list[str] | None = None
    try:
        from current_universe import (get_current_sp500_massive_tickers,
                                      is_current_operational_sp500)
        if is_current_operational_sp500(universes):
            current_members = get_current_sp500_massive_tickers()
            log.info("UltraDB scan: CURRENT sp500 overlay — %d frozen members "
                     "(historical bars.universe untouched)", len(current_members))
    except Exception as exc:
        log.error("UltraDB scan: CURRENT sp500 overlay unavailable (%s)", exc)
        raise

    # ── SPLIT universe: resolve to real DB universes + capture live ticker set ─
    split_meta: dict = {}   # ticker → split metadata dict (populated if split mode)
    split_mode = len(universes) == 1 and universes[0] == "split"
    if split_mode:
        try:
            from split_universe import split_service, normalize_split_symbol
            sresult = split_service.get_split_universe_result()
            live_tickers = frozenset(sresult.tickers)
            split_meta   = {r["ticker"]: r for r in sresult.rows}
            log.info("UltraDB SPLIT mode: %d live split tickers", len(live_tickers))
        except Exception as exc:
            log.warning("UltraDB SPLIT mode: split_service failed (%s) — returning empty", exc)
            return {
                "results": [], "running": False, "stage": "done", "progress_pct": 100,
                "elapsed_seconds": 0, "data_source": "studio_db",
                "universes": ["split"], "row_count": 0,
                "min_price": min_price, "min_volume": min_volume,
                "scanned_at": pd.Timestamp.utcnow().isoformat(),
                "split_count": 0, "split_error": str(exc),
            }
        universes = ["sp500", "nasdaq"]  # query all standard universes from DB

    # ── ZONE universe: tickers whose latest bar sits inside an active HV zone ──
    zone_meta: dict = {}    # ticker → zone metadata (populated if zone mode)
    zone_mode = len(universes) == 1 and universes[0] == "zone"
    if zone_mode:
        try:
            from ai_journal.zone_events import tickers_in_zone
            zone_meta = tickers_in_zone(vol_min=5.0, lb_max=90)
            log.info("UltraDB ZONE mode: %d tickers currently inside a zone", len(zone_meta))
        except Exception as exc:
            log.warning("UltraDB ZONE mode: tickers_in_zone failed (%s) — returning empty", exc)
            return {
                "results": [], "running": False, "stage": "done", "progress_pct": 100,
                "elapsed_seconds": 0, "data_source": "studio_db",
                "universes": ["zone"], "row_count": 0,
                "min_price": min_price, "min_volume": min_volume,
                "scanned_at": pd.Timestamp.utcnow().isoformat(),
                "zone_count": 0, "zone_error": str(exc),
            }
        universes = ["sp500", "nasdaq", "russell2k"]  # widest standard coverage

    conn = get_conn(read_only=True)
    try:
        placeholders = ",".join("?" * len(universes))

        # ── Get each ticker's most recent bar ─────────────────────────────────
        # Dedup to ONE row per ticker. A ticker dual-listed across universes
        # (e.g. LNT/MDLZ/NWSA in both sp500 & nasdaq) would otherwise produce a
        # row per universe → duplicate entries in the screener. Prefer sp500,
        # then nasdaq, then anything else, taking the most recent bar.
        # Membership selection happens FIRST (frozen overlay), data retrieval second.
        # With the overlay active the gate is the ticker set, NOT universe IN (...) —
        # requiring the historical tag would re-import the stale 618-name membership
        # through the back door, and would also drop a current member whose only rows
        # happen to carry a different universe tag.
        if current_members is not None:
            member_ph = ",".join("?" * len(current_members))
            where_sql, params = f"ticker IN ({member_ph})", list(current_members)
        else:
            where_sql, params = f"universe IN ({placeholders})", list(universes)

        # PERF (2026-10-01): with the stale filter on, only bars of the last few weeks can survive it,
        # so rank only those. The window over the FULL history (9M rows × 439 columns) cost 10-50 s
        # per scan; the windowed query returns the identical post-filter rows in < 0.5 s (verified
        # column-by-column on sp500 and on all three universes). max_age_days=None keeps full history.
        date_sql = ""
        if max_age_days is not None:
            _mx = conn.execute(f"SELECT max(date) FROM bars WHERE {where_sql}", params).fetchone()[0]
            if _mx is not None:
                date_sql = " AND date >= ?"
                params = params + [str(pd.Timestamp(_mx) - pd.Timedelta(days=int(max_age_days) + 21))[:10]]
        latest = conn.execute(f"""
            WITH ranked AS (
              SELECT rowid AS rid,
                     ROW_NUMBER() OVER (
                       PARTITION BY ticker
                       ORDER BY date DESC,
                                CASE universe
                                  WHEN 'sp500'  THEN 0
                                  WHEN 'nasdaq' THEN 1
                                  ELSE 2
                                END
                     ) AS rn
              FROM bars
              WHERE {where_sql}{date_sql}
            )
            SELECT * FROM bars WHERE rowid IN (SELECT rid FROM ranked WHERE rn = 1)
        """, params).fetchdf()          # MEMORY (2026-12-30): rank row ids only, then read the 439 columns of the winners

        log.info("UltraDB scan: fetched %d latest bars for %s", len(latest), universes)

        # ── Stale filter: drop tickers whose latest bar is older than `max_age_days`
        # relative to the DB-wide max date. Without this, delisted/halted tickers
        # would show up with months-old prices (e.g. MCTA $29.36 from 2025-11-11).
        if max_age_days is not None and not latest.empty:
            db_max_date = pd.to_datetime(latest["date"]).max()
            cutoff      = db_max_date - pd.Timedelta(days=max_age_days)
            before      = len(latest)
            latest      = latest[pd.to_datetime(latest["date"]) >= cutoff]
            log.info("UltraDB scan: stale-bar filter (max_age=%dd, cutoff=%s): %d → %d",
                     max_age_days, cutoff.date(), before, len(latest))

        # Optional filters
        if min_price is not None:
            latest = latest[latest["close"] >= min_price]
        if min_volume is not None and "avg_vol_20d" in latest.columns:
            latest = latest[latest["avg_vol_20d"] >= min_volume]

        # ── Compute sig_ages JSON via per-ticker window (last `age_lookback` bars) ─
        # Default: compute for all T/Z + L + common toggle signals so the Ultra
        # frontend's N=lookback filter (key format `tz_t2g`, `tz_z3`, etc.) works
        # out of the box without the caller passing `age_signals`.
        if age_signals is None:
            age_signals = [
                # Individual T signals
                *(f"sig_t{n}" for n in range(1, 13)), "sig_t1g", "sig_t2g",
                # Individual Z signals
                *(f"sig_z{n}" for n in range(1, 13)), "sig_z1g", "sig_z2g",
                # Aggregate T/Z
                "sig_t", "sig_z", "sig_tz_flip",
                # L family (chart format flags)
                "sig_l_any", "l34", "l43", "l22", "be_up", "bo_up", "bx_up", "vbo_up",
                # GOG
                "sig_g1", "sig_g2", "sig_g4", "sig_g6", "sig_g11",
                # Common combo
                "sig_buy", "sig_3g", "sig_conso", "sig_svs",
                "sig_va", "sig_vol_5x", "sig_vol_10x", "sig_vol_20x",
                # PREUP/PREDN
                "sig_p2", "sig_p3", "sig_p50", "sig_p55", "sig_p66", "sig_p89", "sig_any_p",
                "sig_d2", "sig_d3", "sig_d50", "sig_d55", "sig_d66", "sig_d89", "sig_any_d",
                # 260523 — AD-FRESH / AD-CLUSTER + WYC phases + PREBREAK tiers +
                # PB sub-flags. Frontend `evHit(col)` looks at r.<col>_age, which
                # we emit as a separate column in _row_to_dict() so the dotted
                # filter (WYC ACC_TR, PREBREAK PRIME, AD-FRESH, etc.) actually
                # filters out older signals when N=1.
                "ad_fresh", "ad_cluster",
                "prebreak_prime", "prebreak_ready", "prebreak_watch",
                "pb_lvbo", "pb_stop_cause", "pb_wvf_confirm", "pb_macro_penalty",
                "pb_pp_rtv", "pb_fly_cd_c", "pb_follow_confirm", "seq_l34_eb",
                "wyc_spring", "wyc_sos", "wyc_in_tr", "wyc_sow",
            ]

        # Map sig_* (DB col) → frontend filter key. Most are `tz_*` for T/Z,
        # others use their bare name. Frontend SIG_GROUPS keys must match.
        # EXACT matches go first; startswith would otherwise catch them wrong
        # (e.g. "sig_t"[4:] == "t" → "tz_t", but we want "tz_any_t").
        def _filter_key(sig_col: str) -> str:
            if sig_col == "sig_t":       return "tz_any_t"
            if sig_col == "sig_z":       return "tz_any_z"
            if sig_col == "sig_tz_flip": return "tz_bull_flip"
            if sig_col.startswith("sig_t"):
                # sig_t2g → tz_t2g, sig_t10 → tz_t10
                return "tz_t" + sig_col[5:]
            if sig_col.startswith("sig_z"):
                return "tz_z" + sig_col[5:]
            if sig_col.startswith("sig_"):
                return sig_col[4:]   # sig_buy → buy, sig_g1 → g1
            return sig_col           # l34, be_up, etc.

        # MEMORY (2026-12-30): both "last age_lookback bars" queries below read a recent window; see _split_by_depth.
        _uni_in = ",".join("'" + str(u).replace("'", "''") + "'" for u in universes)
        _since, _deep, _short = _split_by_depth(conn, latest["ticker"].tolist(), int(age_lookback),
                                                where=f"AND universe IN ({_uni_in})", per_universe=True)
        _depth_parts = [(d0, tk) for d0, tk in ((_since, _deep), ("1900-01-01", _short)) if tk]

        sig_ages_by_id: dict = {}
        # Filter to columns that actually exist (defensive)
        avail_cols_df = conn.execute("DESCRIBE bars").fetchdf()
        avail_cols = set(avail_cols_df["column_name"].tolist())
        age_signals_existing = [c for c in age_signals if c in avail_cols]

        if age_signals_existing and _depth_parts:
            # Single-pass SQL aggregation — for each signal compute MIN(rn) where
            # sig=1 within the last `age_lookback` bars per ticker. Avoids the
            # pandas groupby/iteration loop which took 18s on 3,000+ NASDAQ
            # tickers × 50 signals. DuckDB does this in ~1-2s.
            min_rn_exprs = ", ".join(
                f"MIN(CASE WHEN {sig} = 1 THEN rn END) AS {sig}_age"
                for sig in age_signals_existing
            )
            age_df = pd.concat([conn.execute(f"""
                WITH ranked AS (
                  SELECT ticker, universe,
                         {", ".join(age_signals_existing)},
                         ROW_NUMBER() OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS rn
                  FROM bars
                  WHERE universe IN ({placeholders}) AND ticker IN (SELECT unnest(?)) AND date >= ?
                )
                SELECT ticker, universe, {min_rn_exprs}
                FROM ranked
                WHERE rn <= ?
                GROUP BY ticker, universe
            """, [*universes, tk, d0, age_lookback]).fetchdf() for d0, tk in _depth_parts])

            # Build sig_ages_by_id from the aggregated DataFrame. rn=1 is the
            # current bar so subtract 1 to get bars-ago (age 0 = today).
            for row in age_df.itertuples(index=False):
                ages = {}
                ticker = row.ticker
                universe = row.universe
                for sig in age_signals_existing:
                    val = getattr(row, f"{sig}_age", None)
                    # DuckDB returns pd.NA for NULL; guard with pd.isna
                    if val is None or pd.isna(val):
                        continue
                    age = int(val) - 1
                    ages[sig] = age
                    fk = _filter_key(sig)
                    if fk != sig:
                        ages[fk] = age
                if ages:
                    sig_ages_by_id[(ticker, universe)] = ages

        # ── Confirmed swing label (lookahead audit, 2026-10-11) ───────────────
        # swing_type_3 is a Williams 3-3 pivot label that only exists 3 bars AFTER the pivot, so the
        # latest bar never carries one and the Ultra Swing filter matched nothing. Serve instead the
        # most recent CONFIRMED pivot within the age lookback (its age is the bars since the pivot,
        # always >= 3 on live data) — honest, and usable with N >= 4.
        swing_by_id: dict = {}
        if "swing_type_3" in avail_cols:
            try:
                _sw = [x for d0, tk in _depth_parts for x in conn.execute(f"""
                    WITH ranked AS (
                      SELECT ticker, universe, swing_type_3,
                             ROW_NUMBER() OVER (PARTITION BY ticker, universe ORDER BY date DESC) AS rn
                      FROM bars WHERE universe IN ({placeholders}) AND ticker IN (SELECT unnest(?)) AND date >= ?
                    )
                    SELECT ticker, universe, arg_min(swing_type_3, rn) st, MIN(rn) rn
                    FROM ranked WHERE rn <= ? AND coalesce(swing_type_3, '') <> ''
                    GROUP BY ticker, universe
                """, [*universes, tk, d0, age_lookback]).fetchall()]
                swing_by_id = {(t, u): (str(st), int(rn) - 1) for t, u, st, rn in _sw}
            except Exception:
                swing_by_id = {}

        # ── Build row dicts ───────────────────────────────────────────────────
        # Subset of age-tracked cols that the JS `evHit(col)` helper looks up
        # via r.<col>_age (rather than via sig_ages JSON). These need direct
        # row fields so PREBREAK / WYC / AD-FRESH filters can honour N=lookback.
        _EMIT_AGE_FIELDS = {
            "ad_fresh", "ad_cluster",
            "prebreak_prime", "prebreak_ready", "prebreak_watch",
            "pb_lvbo", "pb_stop_cause", "pb_wvf_confirm", "pb_macro_penalty",
            "pb_pp_rtv", "pb_fly_cd_c", "pb_follow_confirm", "seq_l34_eb",
            "wyc_spring", "wyc_sos", "wyc_in_tr", "wyc_sow",
        }

        results = []
        # PERF (2026-10-01): iterrows() hands _row_to_dict a pandas Series, and ~1,000 Series
        # lookups per row cost ~12 s on the full universe. _Row is a plain dict over the SAME
        # element objects (iterrows itself reads latest.values) exposing the only Series API the
        # function uses: `col in row.index`, row.get, row[col] and dict(row).
        _cols = list(latest.columns)
        _vals = latest.values
        for _i in range(len(_vals)):
            row = _Row(zip(_cols, _vals[_i]))
            d = _row_to_dict(row)
            key = (d.get("ticker"), d.get("universe"))
            _sw = swing_by_id.get(key)
            if _sw:
                d["swing_type"], d["swing_type_age"] = _sw
            ages = sig_ages_by_id.get(key) or {}
            if ages:
                d["sig_ages"] = json.dumps(ages)
            # Emit <col>_age direct fields for the JS evHit() helper, since the
            # client-side filter doesn't look these up inside the sig_ages JSON.
            for col in _EMIT_AGE_FIELDS:
                if col in ages:
                    d[f"{col}_age"] = ages[col]
                elif d.get(col):
                    # Field is set on current bar but age wasn't tracked → 0.
                    d[f"{col}_age"] = 0
            results.append(d)

    finally:
        conn.close()

    # ── ZONE / SPLIT post-filter: keep only the matched set + add metadata ─────
    out_universes = ["split"] if split_mode else (["zone"] if zone_mode else universes)
    extra_meta: dict = {}
    if zone_mode:
        try:
            filtered = []
            for r in results:
                z = zone_meta.get(str(r.get("ticker", "")))
                if z:
                    r.update(z)                       # zone_low/high/date/mult/dir/age/pos/dist_*
                    r["universe"] = "zone"            # tag row as zone universe
                    filtered.append(r)
            results = filtered
            extra_meta["zone_count"]    = len(zone_meta)
            extra_meta["zone_in_db"]    = len(results)
            extra_meta["zone_missing"]  = len(zone_meta) - len(results)
            log.info("UltraDB ZONE: %d/%d in-zone tickers found in DB", len(results), len(zone_meta))
        except Exception as exc:
            log.warning("UltraDB ZONE post-filter failed: %s", exc)
    if split_mode:
        try:
            from split_universe import normalize_split_symbol
            filtered = []
            for r in results:
                norm = normalize_split_symbol(r.get("ticker", ""))
                if norm in live_tickers:
                    s = split_meta.get(norm, {})
                    r["split_date"]            = s.get("split_date", "")
                    r["split_ratio"]           = s.get("ratio_str", "")
                    r["split_status"]          = s.get("split_status", "")
                    r["split_days_offset"]     = s.get("days_offset", 0)
                    r["split_phase"]           = s.get("phase", "")
                    r["split_wave"]            = s.get("wave", "")
                    r["split_watch_until"]     = s.get("watch_until", "")
                    r["split_next_wave_label"] = s.get("next_wave_label", "")
                    r["split_next_wave_start"] = s.get("next_wave_start_date", "")
                    r["split_next_wave_end"]   = s.get("next_wave_end_date", "")
                    r["split_heat_score"]      = s.get("heat_score", 0)
                    r["split_notes"]           = s.get("notes", "")
                    r["split_watch_days"]      = s.get("watch_days", 60)
                    r["universe"]              = "split"  # tag row as split universe
                    filtered.append(r)
            results = filtered
            extra_meta["split_count"]       = len(live_tickers)
            extra_meta["split_in_db"]       = len(results)
            extra_meta["split_missing_db"]  = len(live_tickers) - len(results)
            log.info("UltraDB SPLIT: %d/%d split tickers found in DB", len(results), len(live_tickers))
        except Exception as exc:
            log.warning("UltraDB SPLIT post-filter failed: %s", exc)

    try:
        _enrich_seq_patterns(results, lookback_n=age_lookback)
    except Exception as exc:
        log.warning("_enrich_seq_patterns failed: %s", exc)

    try:
        _enrich_seq3(results, universes)
    except Exception as exc:
        log.warning("_enrich_seq3 failed: %s", exc)

    try:
        _enrich_buy_flags(results)
    except Exception as exc:
        log.warning("_enrich_buy_flags failed: %s", exc)

    try:
        _enrich_pt5(results)
    except Exception as exc:
        log.warning("_enrich_pt5 failed: %s", exc)

    try:
        _enrich_mt5(results)
    except Exception as exc:
        log.warning("_enrich_mt5 failed: %s", exc)

    try:
        _enrich_lbal(results)
    except Exception as exc:
        log.warning("_enrich_lbal failed: %s", exc)

    try:
        _enrich_lvx(results)
    except Exception as exc:
        log.warning("_enrich_lvx failed: %s", exc)

    try:
        _enrich_ovdmap(results)
    except Exception as exc:
        log.warning("_enrich_ovdmap failed: %s", exc)

    try:
        _enrich_vol7(results)
    except Exception as exc:
        log.warning("_enrich_vol7 failed: %s", exc)

    try:
        _enrich_shapectx(results)
    except Exception as exc:
        log.warning("_enrich_shapectx failed: %s", exc)

    try:
        _enrich_pv_multi(results)
    except Exception as exc:
        log.warning("_enrich_pv_multi failed: %s", exc)

    try:
        _enrich_vol_echo(results)
    except Exception as exc:
        log.warning("_enrich_vol_echo failed: %s", exc)
    try:
        _enrich_turn_rowseq(results)
    except Exception as exc:
        log.warning("_enrich_turn_rowseq failed: %s", exc)

    # ── Coverage accounting for the CURRENT overlay ───────────────────────────
    # A frozen member with no local rows must be VISIBLE, not silently absent. The
    # universe stays 503; how many of them could actually be evaluated is a separate
    # number, and conflating the two is how a shrinking scan goes unnoticed.
    if current_members is not None:
        evaluated = {r.get("ticker") for r in results}
        missing = sorted(set(current_members) - evaluated)
        extra_meta = dict(extra_meta or {})
        extra_meta.update({
            "current_universe_size":   len(current_members),
            "evaluated_security_count": len(evaluated & set(current_members)),
            "current_member_local_history_missing": missing,
            "coverage_note": "membership is the frozen 503; a listed ticker had no local "
                             "bar rows to evaluate. This is a COVERAGE state, not a "
                             "membership change — the security remains a current member.",
            "universe_source": "SP500_CURRENT_MASSIVE_TICKER_MAP_V1 (frozen overlay)",
            "historical_bars_universe": "UNTOUCHED",
        })

    duration = time.time() - started
    return {
        "results":        results,
        "running":        False,
        "stage":          "done",
        "progress_pct":   100,
        "elapsed_seconds": round(duration, 2),
        "data_source":    "studio_db",
        "universes":      out_universes,
        "row_count":      len(results),
        "min_price":      min_price,
        "min_volume":     min_volume,
        "scanned_at":     pd.Timestamp.utcnow().isoformat(),
        **extra_meta,
    }
