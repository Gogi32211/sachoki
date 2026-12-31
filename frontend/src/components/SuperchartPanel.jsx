import { useState, useRef, useEffect, useCallback, useMemo, useReducer, Fragment } from 'react'
import { vol15Row, VOL15_ZONE_NAME, volTfRow, VOL_TH, vol15Flags } from '../lib/vol15'
import { api } from '../api'
import { CatalystLine } from './Catalyst'
import CodeCandleChart from './CodeCandleChart'
import { useEwK, ewField, nextEwK, ewKLabel, ewKName } from '../lib/ewK'
import TZ_ARROW_GEN from '../data/tz_arrow_info.json'
import TZ_ARROW_TF_INFO from '../data/tz_arrow_tf_info.json'
import SituationCloudBar from './SituationCloudBar'
import { lbalPick } from '../lbalMode'
import { atrForecast, computeAtr14, forecastCsvCells, FORECAST_CSV_HEADERS, fmtForecast } from '../atrForecast'
import { requestGex, getGex, subscribeGex } from '../gexStore'
import { V4_ALL_GROUPS } from './UltraScanPanel'
import { v4Score, v4FiredLabels, v4Fired, v4FromKeys, v4Unique } from '../lib/v4Score'
import V4U_MAP from '../lib/v4UniqueMap.json'
import { withTurnCount, TURN_LIFT } from '../lib/turnCount'
import { withRowSeq, ROW_ORDER, ROW_SHORT, ROW_LIFT, ROW_LIFT_OLD, PAIR_LIFT, PAIR_LIFT_OLD } from '../lib/rowSeq'
import { withTopPairs, TOP_SINGLES, TOP_PAIRS } from '../lib/topPairs'
import { V4_WEIGHTS } from '../lib/v4Weights'
import { nyLabel } from '../utils/nyTime'

// 🧩 LS display switch (2026-10-23, user: hide LS everywhere, keep only 🧩LSG). Scoring + forward test continue.
const SHOW_LS = false
// SCORE · ULTRA · v2 · V3 rows and their CSV columns REMOVED 2026-10-23 (user). Values are still on the bars; true restores the rows.
const SHOW_OLD_SCORES = false
const OLD_SCORE_CSV_COLS = new Set(['turbo_score', 'ultra_score', 'ultra_score_band', 'prebreak_v2', 'prebreak_v3'])

const TF_OPTIONS = ['1w', '1d', '4h', '1h', '30m', '15m']
const CELL_W  = 64   // px per bar column
const HDR_W   = 46   // px for the sticky label column
const MINI_H  = 24   // px height of mini-candle row

const BUCKET_HEX = { W: '#c3c0d3', L: '#0099ff', N: '#ffd000', B: '#e48100', VB: '#b02020' }
const PREUP_SET  = new Set(['P2', 'P3', 'P50', 'P89'])

// WLNBB 1H volume-class palette for the optional 1H-decomposition row (with1H)
const H_VOL_BG  = ['#9E9E9E', '#1E88E5', '#F9A825', '#EF6C00', '#C62828']
const H_VOL_TXT = ['#111', '#fff', '#111', '#fff', '#fff']
const H_VOL_LBL = ['W', 'L', 'N', 'B', 'VB']

// Bottom-Anatomy verdict row (with1H): 🔻 REVERSAL = accumulation-bottom structure
// (held/tested floor + multi-TF absorption + intraday reversal) · 🔺 CONTINUES = markup
// (upper-range, momentum, higher-low). A DEFINITION/detector, not a trade signal.
function AnatRow({ bars, hoursMap }) {
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13, lineHeight: 1 }}>▽△</td>
      {bars.map((b, i) => {
        const a = hoursMap[String(b.date).slice(0, 10)]?.anat
        let el = null
        if (a?.v === 'rev') {
          // 🏆 sector RS beside 💪 (2026-10-22, ANAT_RS_QUAD_V1, user "ki daamate") — additive. On ▽△ 🔻 bars,
          // VERIFY 2024-26 (adj book-exit pp): 🏆 only (leader in a weak sector) +1.76 · 💪🏆 +1.17 · neither −0.41 ·
          // 💪 only (laggard carried by a hot sector) −1.05 = the worst cell, hence ⚠. 2022-23 the split was weak.
          const sec = a.rs_sec === true, hasSec = typeof a.rs_sec === 'boolean'
          const bench = a.rs_bench || 'SPY'
          const quad = !hasSec ? '' : (a.rs && sec) ? 'BOTH — strong vs SPY and vs its sector (VERIFY +1.17 pp)'
            : sec ? 'LEADER — strong inside its sector while weak vs SPY: the best cell (VERIFY +1.76 pp)'
            : a.rs ? 'LAGGARD — 💪 comes only from a hot sector, weak inside it: the WORST cell (VERIFY −1.05 pp) ⚠'
            : 'NONE — weak vs both (VERIFY −0.41 pp)'
          const secLine = hasSec ? `\n🏆 sector RS vs ${bench}: ${sec ? 'intact' : 'broken'} → ${quad}\n(ANAT_RS_QUAD_V1: LEADER−LAGGARD VERIFY +2.80 pp, 3/3 yrs; 2022-23 only +0.39 — context, not a rule)` : ''
          const tail = `${sec ? '🏆' : ''}${a.rs && hasSec && !sec ? '⚠' : ''}`
          el = a.rs
            ? <span className="rounded px-1 font-bold" style={{ fontSize: 11, background: '#b45309', color: '#fff7ed', boxShadow: '0 0 0 1px #fbbf24' }}
                title={`🔻💪 PRECISE bottom — anatomy REVERSAL + RS-intact (close/SPY > EMA200). score ${a.s}/8 (loc ${a.loc}, abs ${a.abs}, rev ${a.rev}). RS is the discriminator that separates a durable bottom from a mid-range absorption pause (🧊 coil-floor logic).${secLine}`}>🔻💪{tail}{a.s}</span>
            : <span className="rounded px-1 font-bold" style={{ fontSize: 11, background: '#7c2d12', color: '#fdba74' }}
                title={`🔻 STRUCTURAL bottom-anatomy · score ${a.s}/8 (loc ${a.loc}, abs ${a.abs}, rev ${a.rev}). Structure only (~1.37× enriched for real lows) — NO RS gate, so lower precision. 🔻💪 (with RS) = the precise version.${secLine}`}>🔻{tail}{a.s}</span>
        }
        else if (a?.v === 'shake')
          el = <span className="rounded px-1 font-bold" style={{ fontSize: 11, background: '#4c1d95', color: '#ddd6fe' }}
            title={`🌀 SHAKEOUT / spring — bearish-engulf at a held floor, weak close, but a LATE hi-vol T-reversal at the close (the tell the daily bar hides). The 🔻 detector misses this (low-late/weak-close). Intraday-only signal (base −1.57 → +1H-tell −0.48 vs random −2.52). score ${a.s}`}>🌀{a.s}</span>
        else if (a?.v === 'cont')
          el = <span className="rounded px-1 font-bold" style={{ fontSize: 11, background: '#14532d', color: '#86efac' }}
            title={`🔺 CONTINUATION (markup) · score ${a.s}`}>🔺</span>
        // HL💪🏆 (2026-10-22, user, SNDK 03-09 → 03-30): this 🔻/🌀 bottom has 💪 AND 🏆 and its low is ABOVE the lowest
        // 💪🏆 bottom of 10-30 bars earlier — a higher low held with relative strength (not a TC Double Bottom: TC needs
        // equal lows and fires only on the middle-peak break). From bar_signals (backend/anat_hl.py). UNMEASURED.
        const hl = b.anat_hl ? (
          <div className="mt-px">
            <span className="rounded px-1 font-bold" style={{ fontSize: 9, background: '#0e7490', color: '#ecfeff' }}
              title={`HL💪🏆 — higher low with relative strength: this ▽△ ${b.anat_v === 'shake' ? '🌀' : '🔻'} bottom (💪 vs SPY and 🏆 vs ${b.anat_rs_bench || 'sector'}) holds ${b.anat_hl_pct != null ? '+' + b.anat_hl_pct + '%' : ''} above the 💪🏆 bottom of ${b.anat_hl_ref || '10-30 bars earlier'}.\nMeasured (HL_RS_V1, adj book exit): vs a random entry +1.03 pp VERIFY / +0.45 MINE (PASS) — a good bottom like any 💪🏆 bottom; but vs OTHER 💪🏆 bottoms −0.59 VERIFY: an UNDERCUT (lower low with 💪🏆) did better (+1.92 / +1.00), and the higher the HL the weaker (+8%+ only +0.22). CSV: ANAT_HL / ANAT_HL_REF / ANAT_HL_PCT.`}>HL{b.anat_hl_pct != null ? ` +${Math.round(b.anat_hl_pct)}%` : ''}</span>
          </div>) : null
        // LL💪🏆 (2026-10-22, after HL_RS_V1, user "daamate"): the undercut — this 💪🏆 bottom's low is AT/BELOW the lowest
        // 💪🏆 bottom of 10-30 bars earlier, RS still intact. HL_RS_V1 comparison arm: +1.92 VERIFY / +1.00 MINE vs control
        // (HL +1.03 / +0.45). A lead, not yet a validated edge: sealed forward test LL_RS_FWD_V1.
        const ll = b.anat_ll ? (
          <div className="mt-px">
            <span className="rounded px-1 font-bold" style={{ fontSize: 9, background: '#15803d', color: '#f0fdf4' }}
              title={`LL💪🏆 — undercut with relative strength: this ▽△ ${b.anat_v === 'shake' ? '🌀' : '🔻'} bottom (💪 vs SPY and 🏆 vs ${b.anat_rs_bench || 'sector'}) went ${b.anat_ll_pct != null ? b.anat_ll_pct + '%' : ''} vs the 💪🏆 bottom of ${b.anat_ll_ref || '10-30 bars earlier'} — a spring-type retest while RS holds.\nHL_RS_V1 (comparison arm, adj book exit): +1.92 pp VERIFY / +1.00 MINE vs a random entry, better than HL💪🏆 (+1.03 / +0.45). A LEAD, not yet validated — forward test LL_RS_FWD_V1 (read ≥ 2027-04-01). CSV: ANAT_LL / ANAT_LL_REF / ANAT_LL_PCT.`}>LL{b.anat_ll_pct != null ? ` ${Math.round(b.anat_ll_pct)}%` : ''}</span>
          </div>) : null
        return (
          <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
              style={{ width: CELL_W, minWidth: CELL_W }}>{el}{hl}{ll}</td>
        )
      })}
    </tr>
  )
}

// ⛔ NO-VOLUME-EVENT row (2026-07-26): the session's biggest 15m bar never reached 2.5× that
// session's own average volume. Validated across ALL 29 TZ/L signal codes — on such a day every
// signal's median falls 4-8 points, and it holds inside every price band (not a mega-cap artifact).
// Rare per name (~0.5-3% for most, more on smooth-volume mega-caps), so the row is mostly empty.
function VolRow({ bars }) {
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
          title="⛔ NO intraday volume EVENT — the biggest 15m bar of that session never reached 2.5× the session's own average volume. Validated across ALL 29 TZ/L signal codes ($21-377): on such a day EVERY signal's median drops 4-8 points (Z9 −8.0, T1 −7.1, L5 −6.7; only Z11 resists at −0.8) and PF falls below 1.0 — and it holds separately inside $21-89, $89-377 and $377+, so it is not a mega-cap artifact. Treat any signal printed on a flagged bar as untrustworthy.">⛔</td>
      {bars.map((b, i) => (
        <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
            style={{ width: CELL_W, minWidth: CELL_W }}>
          {b.no_vol_event ? (
            <span className="rounded px-1 font-bold" style={{ fontSize: 10, background: '#7f1d1d', color: '#fecaca' }}
              title="⛔ no intraday volume event on this bar — the day's biggest 15m bar stayed under 2.5× the session average. Every TZ/L signal's median falls 4-8 points on such days.">⛔</span>
          ) : null}
        </td>
      ))}
    </tr>
  )
}

// 📐 divergence funnel rows (2026-07-28, user: "the RSI/CCI interaction should be visible on
// EVERY bar — it often reaches the zone but no signal fires because of the restrictions").
// The fired edge is rare by construction (~0.16 buy per ticker per YEAR), so a row that only
// marks completions hides ~12 of every 13 occurrences. Stages: 1 raw divergence · 2 IN the
// oversold/overbought zone but BLOCKED by the RS gate (the near-miss worth seeing) · 3 signal ·
// 4 deep tier. One row per oscillator so agreement/disagreement between them is visible — CCI
// validated independently (+1.76/5-5yr with RS), and requiring BOTH is redundant (+1.77, 4/5).
// Glyphs must be READABLE on the dark matrix. The first cut used '·' at 35% opacity for
// stage 1 and it was effectively invisible — the row looked empty even where it wasn't
// (user: "only the balls show up, the other fields are empty"). Stage 2 is the whole point
// of this row (in the zone, blocked by RS), so it gets the loudest non-emoji treatment.
const DIV_STAGE = {
  1: { txt: '◦', cls: 'text-sky-300/70',                    sz: 13 },
  2: { txt: '◉', cls: 'text-amber-300 font-bold',           sz: 14 },
  3: { txt: '🟢', cls: '',                                   sz: 10 },
  4: { txt: '🟢⁺', cls: '',                                  sz: 10 },
}
const DIV_STAGE_T = {
  1: { txt: '◦', cls: 'text-rose-300/70',                   sz: 13 },
  2: { txt: '◉', cls: 'text-amber-300 font-bold',           sz: 14 },
  3: { txt: '🔻', cls: '',                                   sz: 10 },
}

function DivFunnelRow({ bars }) {
  // ONE row, merged (2026-07-28). It shipped as two rows (📐R / 📐C) on the theory that
  // disagreement between the oscillators was informative. Measured: on KO 5 of 8 marked bars
  // disagree — but NO validated rule uses a single oscillator. The divergence edge is RSI-only
  // (requiring both was redundant: +1.77 vs +1.76) and the 🔄 reclaim edge already REQUIRES
  // both inside the mask. So "CCI is in the zone, RSI is not" is not actionable, and the second
  // row was visual noise. The cell now shows the STRONGER of the two stages; the tooltip names
  // which oscillator produced it, its pivot value, and the RS state.
  const NAME = { r: 'RSI', c: 'CCI' }
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
          title={`📐 DIVERGENCE FUNNEL (RSI + CCI merged) vs 🏆RS. Every stage is shown, not just the fires — a completed signal happens ~0.16 times per ticker per YEAR, so a completions-only row would look broken.
◦  raw divergence: price made a LOWER low while the oscillator made a HIGHER low (bull), or a HIGHER high with a LOWER oscillator high (bear). Alone this is WORTHLESS (−0.64, worse than its own opposite cell) and deeper oversold makes it WORSE — naked divergence catches falling knives.
◉  reached the oversold/overbought zone but the 🏆RS gate BLOCKED it — the near-miss. Bull needs RS INTACT (leadership held = quality dip); bear needs RS BROKEN (leadership failing = distribution).
🟢 / 🟢⁺  full long signal / deep tier → +2.58 and +3.34 median, win 56-58%, PF 1.65-1.75, 5/5 positive years, worst +1.4/+1.5. Monotone across five oversold cuts, TRAIN ≈ TEST, DSR 1.000, replicates on CCI.
🔻  the SUPPRESSOR (RSI>65 + RS broken): holding a long through it returns −2.94%/win43/PF0.85, positive in only 2 of 6 years. Never a short — our short side is closed 0/29.
Hover a cell to see which oscillator fired it.`}>📐</td>
      {bars.map((b, i) => {
        // strongest stage across the two oscillators; remember which produced it
        let bs = 0, ts = 0, bw = [], tw = []
        for (const k of ['r', 'c']) {
          const vb = b[`dv${k}_b`] || 0, vt = b[`dv${k}_t`] || 0
          if (vb) { if (vb > bs) bs = vb; bw.push(NAME[k]) }
          if (vt) { if (vt > ts) ts = vt; tw.push(NAME[k]) }
        }
        const st = bs ? DIV_STAGE[bs] : ts ? DIV_STAGE_T[ts] : null
        if (!st) return <td key={i} className="px-0 py-px border-r border-white/[0.05]"
                            style={{ width: CELL_W, minWidth: CELL_W }} />
        const who = (bs ? bw : tw).join(' + ')
        const val = bs ? (b.dv_rlo ?? b.dv_clo) : (b.dv_rhi ?? b.dv_chi)
        const stage = bs || ts
        const why = stage === 1 ? 'raw divergence — not yet far enough into the zone'
                  : stage === 2 ? (bs ? 'in the oversold zone but 🏆RS is BROKEN — signal blocked'
                                      : 'overbought divergence but 🏆RS still INTACT — suppressor not armed')
                  : bs ? 'full signal — higher oscillator low + RS intact'
                       : 'suppressor — lower oscillator high + RS broken'
        return (
          <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
              style={{ width: CELL_W, minWidth: CELL_W }}>
            <span className={`font-bold ${st.cls}`} style={{ fontSize: st.sz }}
              title={`📐 ${who}: ${why}${val != null ? ` · pivot ${val}` : ''}${b.dv_rs != null ? ` · RS ${b.dv_rs ? 'intact' : 'broken'}` : ''}`}>
              {st.txt}</span>
          </td>
        )
      })}
    </tr>
  )
}

// ⚖️ VRP header chip (2026-07-26): IV vs ATR-realized vol dissonance — current snapshot only
// (no IV history exists; accumulating in gex_edge_log). Descriptive, not a signal.
function VrpLine({ ticker }) {
  const [, force] = useReducer(x => x + 1, 0)
  useEffect(() => { requestGex(ticker); return subscribeGex(force) }, [ticker])
  const g = getGex(ticker)
  if (!g || !g.available || g.vrp == null) return null
  const cls = g.vrp_state === 'EVENT-PRICED' ? 'text-amber-300'
            : g.vrp_state === 'COMPLACENT' ? 'text-violet-300' : 'text-md-on-surface-var/60'
  return (
    <span className={`text-xs ml-2 ${cls}`}
      title={`⚖️ VRP = ATM IV ÷ ATR-realized vol. Calibrated on 40 liquid names (p25 0.77 · MEDIAN 0.81 · p75 1.31) — ATR is range-based, so 'fair' sits near 0.8, not 1.0. EVENT-PRICED ≥1.35: options expensive, a move is already priced in (earnings/news); IV deflates if nothing happens. COMPLACENT ≤0.65: the stock moved far more than options price in. 0.65-1.35 = the normal state. VRP_HIST_V1 (2024-11..2026-07, 480 names, IV rebuilt from EOD option prices): realised vol moves TOWARD implied — after COMPLACENT it CONTRACTS (−10 pp over 20 d vs balanced), after EVENT-PRICED it EXPANDS (+12 pp); no reliable direction signal (COMPLACENT −0.50 weak, EVENT +0.63 not a veto). Snapshot only (no IV history — accumulating forward in gex_edge_log). Descriptive gauge, NOT a validated signal.`}>
      ⚖️ VRP {g.vrp.toFixed(2)} · IV {g.atm_iv}% vs real {g.rv_atr}%{g.vrp_state !== 'BALANCED' ? ` · ${g.vrp_state}` : ''}
    </span>
  )
}

// ⚖️ VRP matrix row — IV↔ATR-realized dissonance, now across history.
//
// It showed one cell for three weeks and the comment here explained why: the options
// provider sells a SNAPSHOT, there is no chain history to buy, so nothing could be
// backfilled. True when written, and it stopped being true without anyone noticing —
// gex_edge_logger has been writing a row per edge-fire since 2026-07-22 and the history
// it was waiting for now exists. A "not yet" left in a comment does not expire on its own.
//
// SPARSE, AND FOR A REASON WORTH SHOWING
// A day is captured when the ticker fired an edge that day. AAPL: 8 days of 18. So a gap
// means NOTHING FIRED — not a holiday, not a failed fetch — and the row says so on hover
// rather than leaving the reader to assume breakage.
function VrpRow({ bars, ticker }) {
  const [, force] = useReducer(x => x + 1, 0)
  const [hist, setHist] = useState(null)
  useEffect(() => { requestGex(ticker); return subscribeGex(force) }, [ticker])
  useEffect(() => {
    let live = true
    setHist(null)
    api.gexHistory(ticker).then(h => { if (live) setHist(h) }).catch(() => {})
    return () => { live = false }
  }, [ticker])

  const g = getGex(ticker)
  const byDate = {}
  for (const r of (hist?.rows || [])) byDate[r.date] = r

  const state = (vrp) => vrp == null ? null
    : vrp >= 1.35 ? 'EVENT-PRICED' : vrp <= 0.65 ? 'COMPLACENT' : 'BALANCED'

  const chip = (vrp, st, tip) => (
    <span className="rounded px-1 font-bold" style={{ fontSize: 10,
        background: st === 'EVENT-PRICED' ? '#78350f' : st === 'COMPLACENT' ? '#4c1d95' : '#1f2937',
        color: st === 'EVENT-PRICED' ? '#fcd34d' : st === 'COMPLACENT' ? '#ddd6fe' : '#9ca3af' }}
      title={tip}>⚖️{vrp.toFixed(2)}</span>
  )

  const cell = (b, isLast) => {
    const key = String(b.date).slice(0, 10)
    const h = byDate[key]
    if (h && h.vrp != null) {
      const st = state(h.vrp)
      return chip(h.vrp, st, `⚖️ VRP ${h.vrp.toFixed(2)} on ${key} — ATM IV ${h.atm_iv}% vs ` +
        `ATR-realized ${h.rv_atr}%. ${st}. GEX regime ${h.regime}` +
        (h.edges?.length ? ` · captured because ${h.edges.join(', ')} fired that day` : '') +
        `. Captured live at the time; options history cannot be backfilled.`)
    }
    // today's live snapshot, for the bar the log has not been written for yet
    if (isLast && g?.available && g.vrp != null) {
      return chip(g.vrp, g.vrp_state,
        `⚖️ VRP ${g.vrp} — ATM IV ${g.atm_iv}% vs ATR-realized ${g.rv_atr}%. ${g.vrp_state}. ` +
        `LIVE snapshot, not from the log (today has not been written yet).`)
    }
    return null
  }

  const captured = hist?.captured_days ?? 0
  const label = hist
    ? `⚖️ VRP — ATM IV ÷ ATR-realized vol. ${captured} day${captured === 1 ? '' : 's'} captured ` +
      `for ${ticker}, out of ${hist.log_days ?? 0} the log has been running (${hist.log_from} → ${hist.log_to}). ` +
      `A day is recorded when this ticker fired an edge, and — from 2026-10-09 — every session for ` +
      `liquid names ($20M+ 20-day dollar volume, the daily snapshot). An empty cell before that, or on an ` +
      `illiquid name, means nothing fired. Options history cannot be bought, only accumulated forward. ` +
      `Amber = EVENT-PRICED (≥1.35) · violet = COMPLACENT (≤0.65).` + ` VRP_HIST_V1 (2024-11..2026-07, 480 names, IV rebuilt from EOD option prices): realised vol moves TOWARD implied — after COMPLACENT it CONTRACTS (−10 pp over 20 d vs balanced), after EVENT-PRICED it EXPANDS (+12 pp); no reliable direction signal (COMPLACENT −0.50 weak, EVENT +0.63 not a veto). Descriptive, not a signal.`
    : '⚖️ VRP — loading captured history…'

  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
          title={label}>⚖️<span className="text-[9px] opacity-60">{captured || ''}</span></td>
      {bars.map((b, i) => (
        <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
            style={{ width: CELL_W, minWidth: CELL_W }}>
          {cell(b, i === bars.length - 1)}
        </td>
      ))}
    </tr>
  )
}

// ⏱ ATR time-to-target row (2026-07-26): per-bar historical forecast — typical days for the
// stock to move +10% given THAT bar's ATR% (Wilder ATR14 from the loaded OHLC). OOS-calibrated
// volatility law days ≈ (10/ATR%)^0.67. TIMING/expectation context, NOT a buy signal.
function TtRow({ bars }) {
  const atrArr = computeAtr14(bars)
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
          title="⏱d — ATR time-to-target: typical (median) DAYS for this stock to move +10%, from each bar's ATR% (volatility). Small number = fast mover (targets/stops arrive sooner); big = slow. ≤7d lights up blue. OOS-calibrated (TRAIN 2021-23 ≈ TEST 2024-26). Hover a cell for hit-rate, +25% and −10% stop-timing. A volatility/timing gauge, NOT a buy signal.">⏱d</td>
      {bars.map((b, i) => {
        const ap = b.close > 0 && atrArr[i] > 0 ? atrArr[i] / b.close : 0
        const f = ap > 0 ? atrForecast(ap) : null
        const fast = f && f.up10.days <= 7
        return (
          <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
              style={{ width: CELL_W, minWidth: CELL_W }}>
            {f ? (
              <span className={`font-mono ${fast ? 'text-sky-300' : 'text-sky-500/70'}`} style={{ fontSize: 11 }}
                title={`⏱ ATR ${f.atrPct}% → +10% ~${f.up10.days} დღეში (hit ${f.up10.hit}%) · +25% ~${f.up25.days}d · −10% ~${f.dn10.days}d (stop-timing). პატარა = სწრაფი აქცია`}>
                {f.up10.days}d
              </span>
            ) : null}
          </td>
        )
      })}
    </tr>
  )
}

// One matrix row that decomposes each day into its 1H bars (TZ token + L + vol class),
// stacked in the direction price moved — inserted between L and SCORE when with1H is on.
// Same cell width / fonts as every other ChipRow so it matches the Superchart exactly.
function Row1H({ bars, hoursMap }) {
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right
                     border-r border-white/[0.08] font-mono whitespace-nowrap"
          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13, lineHeight: 1 }}>1H</td>
      {bars.map((b, i) => {
        const day = hoursMap[String(b.date).slice(0, 10)]
        const hrs = day ? (day.up ? day.hours.slice().reverse() : day.hours) : []
        return (
          <td key={i} className="px-0 py-px text-center border-r border-white/[0.05] align-top"
              style={{ width: CELL_W, minWidth: CELL_W }}>
            <div className="flex flex-col gap-px items-stretch px-px">
              {hrs.map((h, j) => (
                <span key={j}
                  title={`${h.t} · ${h.tok}${h.l ? ' ' + h.l : ''} · vol ${H_VOL_LBL[h.v]}${h.up ? ' ▲' : ' ▼'}`}
                  className="rounded border border-white/10 px-1 py-px font-mono leading-none text-center truncate"
                  style={{ fontSize: 12, background: H_VOL_BG[h.v], color: H_VOL_TXT[h.v] }}>
                  {h.tok !== '-' ? h.tok : '·'}{h.l || ''}
                </span>
              ))}
            </div>
          </td>
        )
      })}
    </tr>
  )
}

// ── EMA-cross chip capping (2026-07-29) ──────────────────────────────────────────────
// A single bar can raise up to six D codes (and four P codes), which stacked the T/D and Z
// cells five deep and blew up the matrix height. Cap each of those rows at two chips.
//
// The order below is NOT a strength ranking. Path-sim over six years, $21-377, found all
// twelve D/P codes indistinguishable from baseline (−0.47…−0.83 around a −0.69 baseline,
// every one 4/6 years, pf 1.07-1.14) — the doc's old "P2 +5.5%" is an artifact of its
// vol≥10× filter, where the VOLUME is the edge, not the cross. So this simply mirrors the
// hierarchy the row's own colours already encode: the slow/structural EMAs first
// (D66=EMA200, D55=EMA89-reclaim, D89=EMA89, D50, D3=9&20&50, D2=9&20).
// WLNBB event chips hidden from the L row (2026-07-29, user request — display only; the
// backend still computes them and the CSV export still carries SIG_CCI / SIG_BX_DN etc.).
// Both families were measured and came back empty:
//   CCI0R / CCI — the CCI-zero-reclaim pair. Measured 2026-07-28: no edge, and the score
//     weights riding on them pointed the WRONG way, so they were stripped from
//     replay_engine / canonical_scoring_engine / prebreak_v3 in a89ef7d.
//   BX↑ / BX↓ / BO↑ / BO↓ — the confluence kill-list ("confirmation costs"): the
//     breakout family is noise once the state layers are already on the bar.
//   L64 / L43 / L22 — the WLNBB *event* chips, which are NOT the bar's own l_sig (that
//     one renders with a `·` prefix and is untouched). l_sig never carries L43/L64/L22,
//     so nothing here overlaps with the L34/L46 absorption work.
// NOT hidden: L34 (the flagship absorption line), BE↑/↓, CCIB.
const HIDDEN_L_SIGS = new Set(['CCI', 'CCI0R', 'BX↑', 'BX↓', 'BO↑', 'BO↓',
                               'L64', 'L43', 'L22'])

// I-row chips hidden 2026-07-29 after the first measurement of the four (path-sim, 6yr,
// $21-377, baseline −0.63). Display only — both are still computed and exported.
//   UM  (ema9>20>50 & ROC40>=8% & max-vol40>1.4x)  −1.40 / win 46.5 / 3-6yr, 0.77pp WORSE
//       than baseline, and NOT-UM is −0.29. It also POISONS validated setups as a gate:
//       D+L1 −2.66, QZ-Capit −2.51. The worst of the four.
//   BB↑ (close>BB_upper(20,2) & vol crosses 1.5x & RSI>55)  −1.55 / win 46.1, 0.92pp worse.
//       Its +15 in ultra_score — the largest single bonus there — was removed the same day.
// Both are pure strength-chase, which is exactly what "fade strength, buy absorbed
// weakness" predicts should lose. SVS (−0.69 ≈ baseline) is left visible: it is merely
// empty, not harmful. CONSO stays too — its absence is a real suppressor (NOT-CONSO −3.67).
//   CONSO — hidden for a different reason: it is not harmful, it is REDUNDANT per bar. It
//       fires on 69% of the universe (299 of 300 bars on AAPL), so as a chip it marks almost
//       every bar and carries no information at that level. Its real content is the OTHER
//       side — NOT-CONSO is −3.67/win 43.6, a genuine suppressor — and that is now expressed
//       where it belongs, as the ❄️ gate behind Washout🧊CONSO and RTB-Base🧊CONSO on the
//       Replay board. SVS stays visible: empty, but rare (12 bars) and therefore harmless.
const HIDDEN_I_SIGS = new Set(['UM', 'BB↑', 'CONSO'])

// U/DN row tooltips (ema_ub.py). Depth: short = EMA9+20, mid = EMA50, long = EMA89/200.
// Named chart setups on the EDGE row (2026-12-25, user) — rules in backend/setup_marks.py. [side, Georgian description]; display only.
const SETUP_MARKS = {
  'BnB↑': [1, 'Base ’n Break (ოლივერ კელი): 10-ბარიანი ვიწრო ბაზის გარღვევა ზემოთ, EMA10 > EMA20, მოცულობა ≥ 1.5×'],
  'W-Pop': [1, 'Wedge Pop (ოლივერ კელი): ვარდნის შემდეგ პირველი დაბრუნება EMA10-ის და EMA20-ის ზემოთ, მოცულობა ≥ 1.5×'],
  'X-Back↑': [1, 'EMA Crossback (ოლივერ კელი): Wedge Pop-ის შემდეგ პირველი დაბრუნება EMA10/20-თან, რომელმაც გაუძლო'],
  RevExt: [1, 'Reversal Extension (ოლივერ კელი): ფასი EMA10-დან 3 ATR-ით ან მეტით ქვემოთაა — გადაჭიმული ვარდნა'],
  Exh: [-1, 'Exhaustion Extension (ოლივერ კელი): ფასი EMA10-დან 3 ATR-ით ან მეტით ზემოთაა — გადაჭიმული ზრდა, კელი აქ ყიდის'],
  'W-Drop': [-1, 'Wedge Drop (ოლივერ კელი): ზრდის შემდეგ პირველი ჩავარდნა EMA10-ის და EMA20-ის ქვემოთ, მოცულობა ≥ 1.5×'],
  'X-Back↓': [-1, 'EMA Crossback ქვემოთ (ოლივერ კელი): Wedge Drop-ის შემდეგ პირველი ასვლა EMA10/20-თან, რომელიც უკან დაბრუნდა'],
  'BnB↓': [-1, 'Base ’n Break ქვემოთ (ოლივერ კელი): 10-ბარიანი ვიწრო ბაზის გარღვევა ქვემოთ, EMA10 < EMA20, მოცულობა ≥ 1.5×'],
  QM: [1, 'Qullamaggie: ლიდერი (≥ +30 %), მჭიდრო პაუზა 10/20-დღიან საშუალოებთან და დახურვა პაუზის ზემოთ (მხოლოდ 1D)'],
  VCP: [1, 'VCP (მინერვინი): სამი ზედიზედ შემცირებული ვარდნა და დახურვა ბოლო მწვერვალის ზემოთ'],
  'VOL-IN': [1, 'VOL-IN — ნაბიჯი 1 („Focus on one setup“): ძლიერი ყიდვის მოცულობა, მინიმუმ 3× საშუალო, დახურვა ბოლო 20 დახურვის ზემოთ. აქედან იწყება ჯაჭვი ① → ② → ③ → ④; ნაბიჯი წინას გარეშე არ ჩნდება'],
  'RUN↑': [1, 'RUN↑ — ნაბიჯი 2: ①-ის შემდეგ ფასი აგრძელებს, დახურვა ①-ის ზემოთაა და ზრდა მინიმუმ 10 % და 3 ATR გახდა (1D)'],
  FLAG: [1, 'FLAG — ნაბიჯი 4 („Buy here“): პაუზის ხაზის ზემოთ პირველი დახურვა. სრული ④ = მოცულობა მინიმუმ 1.3× პაუზის საშუალო; ნაკლებზე სუსტი გარღვევაა (ჩარტზე ცარიელი წრე) და ჯაჭვი ღია რჩება'],
  'SWEEP↑': [1, 'SWEEP: წითელი სანთლის მინიმუმი გაარღვია, მის შიგნით დაბრუნდა და გრძელი ქვედა ჩრდილი დატოვა. მომდევნო დღეების მიმართულებას არ წინასწარმეტყველებს (2004–26)'],
  '25%✓': [1, '25 %-იანი ხაზი (წინა მაქსიმუმს მინუს წინა სანთლის სიმაღლის მეოთხედი): ამ სანთლის ფასი ხაზს ქვემოთ არ ჩასულა. დაჭერის სიგნალი არ არის (2004–26)'],
  // bearish mirrors (2026-12-25, user "amati shebrunebuli signalebic minda yvela … ertad")
  'QM↓': [-1, 'Qullamaggie შებრუნებული: ძლიერი ვარდნა (≥ −23 %), მჭიდრო პაუზა 10/20-დღიან საშუალოებთან და დახურვა პაუზის ქვემოთ (მხოლოდ 1D)'],
  'VCP↓': [-1, 'VCP შებრუნებული: ვარდნის შემდეგ სამი ზედიზედ შემცირებული აწევა და დახურვა ბოლო ძირის ქვემოთ'],
  'VOL-FAIL↓': [-1, 'VOL-FAIL↓ — შემობრუნების დასაწყისი: ყვითელი ①-ის (ან ①②-ის) მერე დიდი ყიდვის ბარის დონე ვერ შეინარჩუნა, 15 ბარში მის მინიმუმს ქვემოთ დაიხურა. შორტის სიგნალი არ არის: მომდევნო 20 დღე საშუალოდ −0.75 %, წლების ნახევარში არ მუშაობდა (2004–26)'],
  'VOL-FAIL↑': [1, 'VOL-FAIL↑ — შემობრუნების დასაწყისი: ვარდისფერი ①-ის (ან ①②-ის) მერე დიდი გაყიდვის ბარის დონე ვერ შეინარჩუნა, 15 ბარში მის მაქსიმუმს ზემოთ დაიხურა. ყიდვის სიგნალი არ არის: მომდევნო 20 დღე საშუალოდ −0.22 % (2004–26)'],
  'VOL-IN↓': [-1, 'VOL-IN შებრუნებული — ნაბიჯი 1: ძლიერი გაყიდვის მოცულობა, დახურვა ბოლო 20 დახურვის ქვემოთ. აქედან იწყება ჯაჭვი ① → ② → ③ → ④'],
  'RUN↓': [-1, 'RUN შებრუნებული — ნაბიჯი 2: ①-ის შემდეგ ფასი ეცემა, დახურვა ①-ის ქვემოთაა და ვარდნა უკვე დიდია'],
  'FLAG↓': [-1, 'FLAG შებრუნებული — ნაბიჯი 4: პაუზის ხაზის ქვემოთ პირველი დახურვა. სრული ④ = მოცულობა მინიმუმ 1.3× პაუზის საშუალო; ნაკლებზე სუსტი გარღვევაა (ჩარტზე ცარიელი წრე) და ჯაჭვი ღია რჩება'],
  // the pause itself and the pullback zone (2026-12-25, user "punqt 3 shi agwerili adgili minda rom chartze vipovnot xolme")
  TIGHT: [1, 'TIGHT — ნაბიჯი 3: ვიწრო, მშვიდი პაუზა მწვერვალთან ახლოს, მხოლოდ ①-ისა და ②-ის შემდეგ (3–15 ბარი, სანთლის ტანებით გაზომილი). ხაზი = ტანების თავი, სტოპი = პაუზის მინიმუმი'],
  'TIGHT↓': [-1, 'TIGHT შებრუნებული — ნაბიჯი 3: ვიწრო, მშვიდი პაუზა ფსკერთან ახლოს, მხოლოდ ①-ისა და ②-ის შემდეგ. ხაზი = ტანების ქვედა კიდე, სტოპი = პაუზის მაქსიმუმი'],
  'PB20-50': [1, 'PB20-50 — უკუსვლა ზრდის ტრენდში: ბოლო 5 დახურვა EMA20-სა და EMA50-ს შორისაა, მშვიდი ბარებით („Different ways to trade pullbacks“, პუნქტი 1)'],
  'PB-GO': [1, 'PB-GO — უკუსვლის ზონიდან (PB20-50) პირველი დახურვა ისევ EMA20-ის ზემოთ'],
  'PB20-50↓': [-1, 'PB20-50 შებრუნებული — აწევა ვარდნის ტრენდში: ბოლო 5 დახურვა EMA20-სა და EMA50-ს შორისაა, მშვიდი ბარებით'],
  'R→S': [1, 'R→S — ყოფილი წინააღმდეგობა საყრდენად იქცა: ძველი მწვერვალი გაირღვა, ფასი ზემოდან დაუბრუნდა და მწვანე ჩაქუჩი დატოვა („Different ways to trade pullbacks“, პუნქტი 2)'],
  'S→R': [-1, 'R→S შებრუნებული — ყოფილი საყრდენი წინააღმდეგობად იქცა: ფასი ქვემოდან დაუბრუნდა და წითელი სანთელი გრძელი ზედა ჩრდილით დატოვა'],
  FIB61: [1, 'FIB61 — უკუსვლა ფიბონაჩის 50–61.8 %-იან ზონამდე და იქ მწვანე შთანთქმა („Different ways to trade pullbacks“, პუნქტი 3)'],
  'FIB61↓': [-1, 'FIB61 შებრუნებული — ვარდნის შემდეგ აწევა ფიბონაჩის 50–61.8 %-იან ზონამდე და იქ წითელი შთანთქმა'],
  'PB-GO↓': [-1, 'PB-GO შებრუნებული — PB20-50↓ ზონიდან პირველი დახურვა ისევ EMA20-ის ქვემოთ'],
  // the hand-over inside a base (2026-12-25, user "romel dges moxda es gadasvla da shemdeg dadastureba sabolood") and the slow POC drift
  'VTURN↑': [1, 'VTURN — მოცულობის გადასვლა ბაზის შიგნით: ბოლო 10 ბარში ზრდის ბარებზე მეტი ივაჭრა, ვიდრე ვარდნისაზე. ხშირად ცრუა: 59 %-მა ჯერ ბაზის ფსკერი დაკარგა (2004–26)'],
  'VCONF↑': [1, 'VCONF — გადასვლის დადასტურება: 20-ბარიანი მოცულობაც ზრდის მხარესაა და ფასი EMA20-ის ზემოთაა, ორი ბარი ზედიზედ. ჩნდება მხოლოდ VTURN↑-ის შემდეგ'],
  'VBASE↑': [1, 'VBASE — დახურვა ბაზის ზემოთ. ჩნდება მხოლოდ VTURN↑-ისა და VCONF↑-ის შემდეგ'],
  'POC↗': [1, 'POC ნელა იწევს მაღლა: ოთხი ზედიზედ 5-დღიანი შუა POC იზრდება, ჯამში არაუმეტეს 2 ATR. დგას პირველ დღეს (მხოლოდ 1D). მომდევნო დღეების ზრდას არ წინასწარმეტყველებს (2004–26)'],
  'VTURN↓': [-1, 'VTURN შებრუნებული — მოცულობა ვარდნის ბარებზე გადავიდა ვიწრო ბაზაში, რომელიც ზრდის შემდეგ დადგა'],
  'VCONF↓': [-1, 'VCONF შებრუნებული — 20-ბარიანი მოცულობაც ვარდნის მხარესაა და ფასი EMA20-ის ქვემოთაა, ორი ბარი ზედიზედ. ჩნდება მხოლოდ VTURN↓-ის შემდეგ'],
  'VBASE↓': [-1, 'VBASE შებრუნებული — დახურვა ბაზის ქვემოთ. ჩნდება მხოლოდ VTURN↓-ისა და VCONF↓-ის შემდეგ'],
  'POC↘': [-1, 'POC ნელა ეშვება: ოთხი ზედიზედ 5-დღიანი შუა POC მცირდება, ჯამში არაუმეტეს 2 ATR. დგას პირველ დღეს (მხოლოდ 1D)'],
  'SWEEP↓': [-1, 'SWEEP შებრუნებული: მწვანე სანთლის მაქსიმუმი გაარღვია, მის შიგნით დაბრუნდა და გრძელი ზედა ჩრდილი დატოვა'],
  // the return over EMA200 that settles (2026-12-26, user, from the VAC picture) — backend/ema200_hold.py, 1D only
  'E200✓': [1, 'E200✓ — ფასი EMA200-ის ზემოთ დამკვიდრდა: დაბრუნდა, 10 დღე ზედიზედ ზემოთ დაიხურა, ამ დღეებში გამოჩნდა GAP↑, RS და PREP და EMA200-ს მინიმუმ 2 ATR-ით მოშორდა. ნიშანი მე-10 დღეზე დგას. 2004–2026: შემდეგ 60 დღეს ზემოთ დარჩა 66 %, სხვა დაბრუნებებიდან 45 %. ყიდვის სიგნალი არ არის: 60 დღეში სხვებზე მეტი არ მოუტანია'],
  'E200✗': [-1, 'E200✓ შებრუნებული — ფასი EMA200-ის ქვემოთ დამკვიდრდა: 10 დღე ზედიზედ ქვემოთ დაიხურა, ამ დღეებში გამოჩნდა GAP↓, სუსტი RS და შებრუნებული PREP და EMA200-ს მინიმუმ 2 ATR-ით მოშორდა. 2004–2026: შემდეგ 60 დღეს ქვემოთ დარჩა 57 %, სხვებიდან 40 %. შორტი საშუალოდ წაგებიანი იყო'],
  '25%✓↓': [-1, '25 %-იანი ხაზი შებრუნებული (წინა მინიმუმს პლუს წინა სანთლის სიმაღლის მეოთხედი): ამ სანთლის ფასი ხაზს ზემოთ არ ასულა'],
  // a narrow weekly zone and the close out of it (2026-12-27, user, from the RGTI picture) — backend/week_box.py, 1W only; not the 📦 BOX row
  BOX7: [0, 'BOX7 — ფასი 7 კვირაა ვიწრო ზონაში დგას: დახურვები 0.95 ATR-ში, მთელი ზონა მაქსიმუმ 1.7 ATR. მიმართულებას არ აჩვენებს (კვირის ზონა)'],
  'BOX↑': [1, 'BOX↑ — კვირის პირველი დახურვა BOX7 ზონის ზემოთ (კვირის ზონა). 2004–2026: 8 კვირაში საშუალოდ +0.2 %, ჩვეულებრივ კვირაში +0.9 %'],
  'BOX↓': [-1, 'BOX↓ — კვირის პირველი დახურვა BOX7 ზონის ქვემოთ (კვირის ზონა). 2004–2026: 8 კვირაში საშუალოდ +0.8 %, ჩვეულებრივ კვირაში +0.9 %'],
}
// an on / off switch of the chart that is remembered between visits (on by default)
function useStoredFlag(key) {
  const [on, setOn] = useState(() => { try { return localStorage.getItem(key) !== '0' } catch { return true } })
  useEffect(() => { try { localStorage.setItem(key, on ? '1' : '0') } catch { /* private mode */ } }, [key, on])
  return [on, setOn]
}

// F·P row (backend/step_row.py): the four Focus steps carry the same number in the row, on the candles and on the 🚩 Focus page.
// STEP_NAME = the up / down name of a Focus mark in SETUP_MARKS (its rule text); they stay off the EDGE row (2026-12-27, user: not twice)
const STEP_NAME = { 1: ['VOL-IN', 'VOL-IN↓'], 2: ['RUN↑', 'RUN↓'], 3: ['TIGHT', 'TIGHT↓'], 4: ['FLAG', 'FLAG↓'], '4?': ['FLAG', 'FLAG↓'], '↺': ['VOL-FAIL↑', 'VOL-FAIL↓'] }
const FOCUS_MARKS = new Set(Object.values(STEP_NAME).flat())
// BOX7 row (backend/week_box.py): b.box7 = [low, high, weeks, 0 inside / 1 above / -1 below, first day]; weeks 8, 9 ... are the bare number
const BOX7_MARKS = new Set(['BOX7', 'BOX↑', 'BOX↓'])
const box7Mark = (b) => !b.box7 ? '' : b.box7[3] > 0 ? 'BOX↑' : b.box7[3] < 0 ? 'BOX↓' : b.box7[2] === 7 ? 'BOX7' : String(b.box7[2])
// B↑ / B↓ (2026-12-31, user), 1D: the daily close out of that weekly zone, days before BOX↑ / BOX↓; b.box7_out = [1 / -1, low, high]
const box7Out = (b) => !b.box7_out ? '' : b.box7_out[0] > 0 ? 'B↑' : 'B↓'
const BOX7_OUT_RULE = {
  'B↑': 'B↑ — დღე დაიხურა BOX7 კვირის ზონის ზემოთ (დღიური გასვლა). BOX↑ კვირის ბოლომდე იცდის, ეს — არა. 2004–2026: 100-დან 41 გასვლა გაგრძელდა ერთი ზონის სიმაღლით, დანარჩენი — ვერ',
  'B↓': 'B↓ — დღე დაიხურა BOX7 კვირის ზონის ქვემოთ (დღიური გასვლა). BOX↓ კვირის ბოლომდე იცდის, ეს — არა. 2004–2026: 100-დან 34 გასვლა გაგრძელდა ერთი ზონის სიმაღლით, დანარჩენი — ვერ',
}
// DBOX7 row, 1D only: the same rule on seven daily bars; b.dbox7 = [low, high, days, 0 / 1 / -1, first day]
const dbox7Mark = (b) => !b.dbox7 ? '' : b.dbox7[3] > 0 ? 'DBOX↑' : b.dbox7[3] < 0 ? 'DBOX↓' : b.dbox7[2] === 7 ? 'DBOX7' : String(b.dbox7[2])
const DBOX7_RULE = {
  DBOX7: 'DBOX7 — ფასი 7 დღეა ვიწრო ზონაში დგას: დახურვები 0.95 ATR-ში, მთელი ზონა მაქსიმუმ 1.7 ATR (დღიური ზონა). მიმართულებას არ აჩვენებს',
  'DBOX↑': 'DBOX↑ — პირველი დღიური დახურვა DBOX7 ზონის ზემოთ. 2004–2026: 10 დღეში საშუალოდ +0.1 %, ჩვეულებრივ დღეს +0.2 %',
  'DBOX↓': 'DBOX↓ — პირველი დღიური დახურვა DBOX7 ზონის ქვემოთ. 2004–2026: 10 დღეში საშუალოდ +0.4 %, ჩვეულებრივ დღეს +0.2 %',
}
const STEP_ROW = {
  P1: 'P1: უკუსვლა EMA20-სა და EMA50-ს შორის და დაბრუნება', P2: 'P2: გარღვეული დონე, უკან დაბრუნება და ჩაქუჩი', P3: 'P3: უკუსვლა ფიბონაჩის 50–61.8 %-ის ზონასთან და შთანთქმა',
}
const _UB_DEPTH = ['EMA9+20', 'EMA50', 'EMA89/200']
const _U_CTX = ['ტრენდი ქვემოთ (EMA50<EMA89)', 'ტრენდი ზემოთ, მთლიანი (EMA50>EMA89, EMA20>EMA50)',
                'ტრენდი ზემოთ, უკუსვლაში (EMA50>EMA89, EMA20<EMA50)']
const _DN_CTX = ['ტრენდი ზემოთ (EMA50>EMA89)', 'ტრენდი ქვემოთ, მთლიანი (EMA50<EMA89, EMA20<EMA50)',
                 'ტრენდი ქვემოთ, ასხლეტაში (EMA50<EMA89, EMA20>EMA50)']
const UB_TITLES = Object.fromEntries([
  ...Array.from({ length: 9 }, (_, i) => [`U${i + 1}`,
    `U${i + 1} — სხეულმა ზემოთ გადაჭრა ${_UB_DEPTH[i % 3]}\n${_U_CTX[Math.floor(i / 3)]}`]),
  ...Array.from({ length: 9 }, (_, i) => [`DN${i + 1}`,
    `DN${i + 1} — სხეულმა ქვემოთ გადაჭრა ${_UB_DEPTH[i % 3]}\n${_DN_CTX[Math.floor(i / 3)]}`]),
])

// ⚛ row 'all' mode keeps one line per field; a missing field is this invisible placeholder + slot letter.
const PHYS_GAP = '\u00a0'

const MAX_ROW_SIGS = 2
const DP_RANK = ['D66', 'D55', 'D89', 'D50', 'D3', 'D2',
                 'P66', 'P55', 'P89', 'P50', 'P3', 'P2']
const dpOrder = (a, b) => {
  const ia = DP_RANK.indexOf(a), ib = DP_RANK.indexOf(b)
  return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib)
}
// tz (at most one, from b.tz) always survives; the rest of the budget goes to the
// highest-ranked EMA-cross codes. Returns [shown, hiddenCount] so the tooltip can own up.
const capRow = (tz, dp) => {
  const ranked = dp.slice().sort(dpOrder)
  const keep = ranked.slice(0, Math.max(0, MAX_ROW_SIGS - tz.length))
  return [[...tz, ...keep], ranked.slice(keep.length)]
}
// DU/PU/PUP/PUU/DUU/DUP (user's Pine 260829 "NEW SIGNAL CONDITIONS", ported 2026-10-14, backend/pd_seq.py):
// the P/D EMA-cross family with RSI14 and follow-through context. Shown in the U/DN row (no per-cell cap;
// the Z / T/D rows cap at 2 chips and hid PU+PUP behind P89+P50 on AMD 2026-04-01). Display only — unvalidated.
const PD_SEQ_TITLE = {
  DU:  'DU — any D* (body EMA-drop) with RSI14 < 50. Arms / refreshes every sequence (PU, PUP, PUU, DUU).',
  PU:  'PU — first P* (body EMA-cross ↑) with RSI14 ≥ 50 after a DU. Arms DUP.',
  PUP: 'PUP — follow-through: a later close ABOVE the close of the first P* after a DU (within 10 bars).',
  PUU: 'PUU — after a DU: open > EMA9 and close > EMA9 > EMA20 > EMA50 > EMA200 (ordered stack, price above it).',
  DUU: 'DUU — follow-through: a later close BELOW the DU bar\'s close (within 10 bars).',
  DUP: 'DUP — after a PU: the first D* is the anchor; a later close BELOW that anchor close (within 10 bars).',
}
const PD_SEQ_CLS = {
  PU: 'bg-lime-700 text-lime-50 font-semibold', PUP: 'bg-cyan-700 text-cyan-50 font-semibold', PUU: 'bg-yellow-600 text-yellow-50 font-bold',
  DU: 'bg-red-800 text-red-100 font-semibold', DUU: 'bg-rose-950 text-rose-200 font-semibold', DUP: 'bg-orange-700 text-orange-50 font-semibold',
}
// ↑/↓ T/Z arrows (2026-12-02, backend/tz_arrows.py): the code chip carries the arrow of its bar.
// ⇡ = ⚠️ Z10→T9 pair (2026-12-02, backend/tz_arrows.attach_pairs): display only, forward Z10T9_FWD_V1 reads 2029-12-31.
// ★ (2026-12-02, user): 1D ↑ arrow on a bar whose ABC score A is in the top same-day decile (b.row_ad = 10) — 2021-26 descriptive:
// ↑ alone +0.39, A10 alone +0.46, ↑ + A10 +0.83 (research_out/arrow_abc_desc); forward ARROW_ABC_FWD_V1.
// user 2026-12-03: two levels by the raw ABC A score — ☆ A 15-19 (↑ +0.56), ★ A ≥ 20 (↑ +0.87); A 10-14 adds nothing (+0.35 vs +0.39 at 5-9).
const tzStar = (b) => (b.tz_arrow !== 'up' || b.row_a == null ? '' : b.row_a >= 20 ? '★' : b.row_a >= 15 ? '☆' : '')
const tzArrow = (b) => (b.tz_arrow === 'up' ? '↑' : b.tz_arrow === 'dn' ? '↓' : '') + (b.tz_pair === 'Z10T9' ? '⇡' : '') + tzStar(b)
// 🤫 ყუთი historical first-exit rates (2004-21, research_out/{zone,reacc}_dryup_v1/RESULT.json pooled): [up %, up % ordinary, down %, down % ordinary]
// index 0 = the only quiet inside bar in 5 days (H1), 1 = the 2nd+ one (H2)
const QBOX_STATS = {
  fall: [[61.2, 56.4, 32.3, 37.8], [56.6, 55.5, 36.4, 38.8]],
  reacc: [[64.5, 60.4, 26.9, 31.3], [62.0, 60.3, 28.4, 31.4]],
}
const TZ_PAIR_INFO = {
  Z10T9: '⚠️ Z10→T9 ⇡ — საცდელი. წინა ბარი Z10 (წითელი, სხეული წინა წითლის შიგნით), ეს ბარი T9 (მწვანე, სხეული Z10-ის შიგნით): ' +
      'ზოლი ვიწროვდება და სხეულის ძირი აღარ ეცემა. დალუქულ ტესტზე (ZFLOOR_COIL_V1) პირველივე შემოწმებაზე ჩავარდა: 2004-12-ში ცალ შიდა ბარს თითქმის არ ჯობდა (+0.03). ' +
      'ნანახი შემდეგ (არა მტკიცება): ლიკვიდურ 500-ზე 20 დღეში ბაზარზე +1.01 (მედიანა +0.47) 2013-21 · +1.44 (+0.97) 2022-26, 23-დან 19 წელი პლიუსში; ' +
      'ყველა აქციაზე +0.33 / +0.62. +20 %-იანი ზრდა უფრო ხშირი არ არის. Forward-ტესტი დალუქულია (Z10T9_FWD_V1, პასუხი 2029-12-31). ჩარტზე სანახავად — არა სიგნალად.',
}
// v2 (2026-12-02): per-code rules (backend/tz_arrows_v2_rules.json). Hand-written ↑ texts below; every other code/side from the generated
// ../data/tz_arrow_info.json (research_out/tz_arrows_v2/export_all.py). ⚠️ საცდელი = exploratory, ⚠️ სუსტი = weak (BATCH_RULE.md).
const TZ_ARROW_INFO = {
  Z6: 'Z6 ↑ — ამ ბარზე კარგი ნიშნების ოჯახები ცუდზე მინიმუმ 2-ით მეტია (Wyckoff E RD✗ / SOW→RD, კვირაში MA200-ის ქვემოთ, BUY ≥ 80, RS-ის ნიშნები, TOP·58 dr, 🎬2·RSI, CCI↓ …). ' +
      'შემოწმება იმავე ATR-ისა და ფასის ზოლის Z6-ებთან, ნიშნები არჩეულია მხოლოდ 2004-12-ზე: 20 დღეში ისრის გარეშე Z6-ზე +0.27 (მედიანა +0.36) 2013-21 · +0.63 (+0.36) 2022-26, 14-დან 11 წელი; ლიკვიდურ 500-ზე +0.40 / +0.10. ' +
      'აღწერითია — forward-ტესტი დალუქულია; Z6-ის ↓ მხოლოდ ⚠️ სუსტია (2022-26-ში აღარ მუშაობს).',
  Z2G: 'Z2G ↑ — ამ ბარზე კარგი ნიშნების ოჯახები ცუდზე მინიმუმ 2-ით მეტია (52 ოჯახიდან: Wyckoff E RD✗, 🎯Cluster🧱OB, ▽△ LL💪🏆, 🔄DualReclaim🏆RS, SHAPE 📍🏆, BUY ≥ 80, ⚡G3-Abs, RS 🏆61+ …). ' +
      'შემოწმება იმავე ATR-ისა და ფასის ზოლის Z2G-ებთან, ნიშნები არჩეულია მხოლოდ 2004-12-ზე: 20 დღეში ისრის გარეშე Z2G-ზე +0.41 (მედიანა +0.35) 2013-21 · +0.83 (+0.59) 2022-26, 2013-21 9-დან 7 წელი, 2022-26 5-დან 5; ლიკვიდურ 500-ზე +0.37 / +0.45. ' +
      'RS-ის გარეშეც მუშაობს (RS-ისა და Edge-ის ოჯახები რომ ამოვიღოთ, მაინც +0.28 / +0.57). აღწერითია — forward-ტესტი დალუქულია; Z2G-ის ↓ მხოლოდ ⚠️ საცდელია (ლიკვიდურ 500-ზე არ მუშაობს).',
  Z9: 'Z9 ↑ — ამ ბარზე კარგი ნიშნების ოჯახები ცუდზე მინიმუმ 2-ით მეტია (24 ოჯახიდან: ▽△ LL💪🏆, ⚡G3-Abs🏆RS, SHAPE 📍🏆, QZ-Capit🎋TLS, TOP·58 dr, uf_edge_cf …); ისარი Z9-ის მხოლოდ ~5 %-ზეა. ' +
      'შემოწმება იმავე ATR-ისა და ფასის ზოლის Z9-ებთან, ნიშნები არჩეულია მხოლოდ 2004-12-ზე: 20 დღეში ისრის გარეშე Z9-ზე +0.28 (მედიანა +0.30) 2013-21, 9-დან 7 წელი · +0.95 (+0.79) 2022-26 (ძირითადად 2025-26; 2022-24 ≈ +0.2); ლიკვიდურ 500-ზე +0.33 / +0.78. ' +
      '~85 % RS-იანია, მაგრამ RS-იან ბარებშიც ჯობია (+0.20 / +0.54). აღწერითია — forward-ტესტი დალუქულია; Z9-ის ↓ ცალკე ჩანს.',
  Z5: '⚠️ Z5 ↑ — საცდელი (შენი მოთხოვნით, შემოწმება ვერ გაიარა: 2004-12-ზე 11 ნიშანი vs 1 შემთხვევით). კარგი ოჯახები ცუდზე მინიმუმ 2-ით მეტია (10 ოჯახიდან: Wyckoff E RD✗, TOP·58 gg3 dr, G3→G3🕐DR, 🎯Cluster🏆RS, SHAPE 🏆, ZRT🟢L46); Z5-ის ~2-3 %. ' +
      '20 დღეში ისრის გარეშე Z5-ზე: +0.22 (მედიანა +0.16) 2013-21, 9-დან მხოლოდ 4 წელი, ლიკვიდურ 500-ზე +0.07 · +0.64 (+0.35) 2022-26, 5-დან 4, ლიკვიდურ 500-ზე +0.37. ' +
      'ჩარტზე სანახავად — არა სიგნალად.',
}
const TZ_ARROW_TITLE = (b) => (b?.tz_arrow
  ? `\n${(b.tz_arrow === 'up' && TZ_ARROW_INFO[b.tz]) || TZ_ARROW_GEN[b.tz]?.[b.tz_arrow] || ''}\nამ ბარზე: კარგი ოჯახები ${b.tz_arrow_n?.[0] ?? '?'} · ცუდი ${b.tz_arrow_n?.[1] ?? '?'} · ქულა ${b.tz_score ?? '?'}.`
  : '') + (b?.tz_pair && TZ_PAIR_INFO[b.tz_pair] ? `\n${TZ_PAIR_INFO[b.tz_pair]}` : '')
  + (b && tzStar(b) ? `\n${tzStar(b)} ABC A = ${b.row_a} (ათეული ${b.row_ad ?? '?'}). 2021-26 (აღწერითი, 20 დღე ბაზართან), ↑ ისარი A-ს მიხედვით: A 5-9 +0.39 · A 10-14 +0.35 · ☆ A 15-19 +0.56 · ★ A ≥ 20 +0.87 (მედიანა +0.57). ↑ მე-10 ათეულში ყოველ წელს ჯობდა ↑-ს დაბალი A-თი. forward-ტესტი ARROW_ABC_FWD_V1 (მე-10 ათეული).` : '')
const zAll = (b) => [
  b.tz?.startsWith('Z') ? [b.tz + tzArrow(b)] : [],
  (b.combo ?? []).filter(s => PREUP_SET.has(s)),
]
const tdAll = (b) => [
  b.tz?.startsWith('T') ? [b.tz + tzArrow(b)] : [],
  [b.sig_d66 && 'D66', b.sig_d55 && 'D55', b.sig_d89 && 'D89',
   b.sig_d50 && 'D50', b.sig_d3 && 'D3', b.sig_d2 && 'D2'].filter(Boolean),
]
const cappedTitle = (all) => (s, b) => {
  const hidden = capRow(...all(b))[1]
  const arrow = /[↑↓⇡★☆]$/.test(s) && /^[TZ]/.test(s) ? TZ_ARROW_TITLE(b) : ''
  return hidden.length || arrow ? `${s}${hidden.length ? `\nასევე: ${hidden.join(' · ')}` : ''}${arrow}` : undefined
}

// Row definitions — getSigs(bar) returns array of signal labels
// 📈 E1 (EARN_E123_V1, 2026-10-29, backend/earn_e1.py): earnings reaction ≥ 2.95 ATR over SPY on a liquid bar.
const E1_TITLE = (s, b) => {
  const ar = b?.e1_ar != null ? `${b.e1_ar > 0 ? '+' : ''}${b.e1_ar.toFixed(2)}` : '—'
  const ses = b?.e1_sess === 'AMC' ? 'ანგარიში წინა საღამოს (AMC)' : b?.e1_sess === 'BMO' ? 'ანგარიში დილით (BMO)' : 'ანგარიშის რეაქციის დღე'
  return s === 'E1'
    ? `E1 — ანგარიშის რეაქცია ${ar} ATR SPY-ზე ზევით (≥ 2.95), ${ses}.\nმოქმედება კვლევაში: ყიდვა ხვალ გახსნაზე, Book გასვლა (15 % სტოპი, ATR×12 ტრეილი, 60 ბარი).\n` +
      `EARN_E123_V1: +1.46 pp მსგავს აქციებთან შედარებით, 11/11 წელი (2013-23); HOLDOUT 2024-26 +0.41 (შეკუმშული). ` +
      `ანგარიშის გარეშე იგივე ზომის ამოსვლა −0.66. მედიანა უარყოფითია — მოგება დიდ მოძრაობებზეა. state (0/16) არ აძლიერებს. Brain-ში არ არის.`
    : `ER — ანგარიშის რეაქციის დღე, ${ar} ATR SPY-ზე ზევით, ${ses}. E1-ის ზღვარს (2.95) ქვემოთ ან არალიკვიდური — ცალკე ეჯი არ აქვს.`
}

// 🧩 STRUCT chips (backend/struct_signals.py): one chip per direction on a bar where something broke — every same-direction kind that
// broke within the last 3 bars (▭ base exit · △ triangle · ╲ sloped pivot line), count when > 1. Mark = [dir, kinds, new, n].
const STRUCT_GLYPH = { box: '▭', tri: '△', rv: '△↺', tl: '╲' }
const STRUCT_NAME = { box: '▭ ბაზიდან გასვლა', tri: '△ სამკუთხედის გარღვევა (≥ 8 შეხება)', rv: '△↺ უკუგარღვევა — გარღვეული △-ის მოპირდაპირე ხაზი (გაგრძელებული, ≤ 60 ბარი) გადაკვეთა საპირისპიროდ', tl: '╲ დახრილი ხაზის გარღვევა (LuxAlgo, 14-ბარიანი პივოტები)' }
const structChip = ([dir, kinds, , n]) => kinds.split(' ').map(k => STRUCT_GLYPH[k] || k).join('') + (n > 1 ? n : '') + (dir === 'up' ? '↑' : '↓')
const structTitle = ([dir, kinds, nw, n]) =>
  `🧩 ${dir === 'up' ? 'ზემოთ' : 'ქვემოთ'} — ბოლო 3 ბარში ერთი მიმართულებით გაირღვა:\n` +
  kinds.split(' ').map(k => `  ${STRUCT_NAME[k] || k}${(nw || '').split(' ').includes(k) ? '  ← ამ ბარზე' : ''}`).join('\n') +
  `\nSTRUCT v2 — მიზეზობრივი (ჩანს ისე, როგორც იმ დღეს), იგივე ნიშნები რაც ჩარტის 🧩 Struct-ს და TradingView-ის '261206 Structure Confluence'-ს.\n` +
  `აღწერითი დათვლა (2021-26, 2,695 ლიკვიდური აქცია, structure_confluence_desc): ▭ გასვლამდე 10 ბარში ╲ ხაზი 56 %-ში ირღვევა ` +
  `(შემთხვევით 19 %), △ — 27 %-ში (შემთხვევით 10 %). მომდევნო 20 დღე ≈ ბაზარი: ▭↑ +0.5 (მედიანა +0.1, მოგება 49 %), ╲-ით ` +
  `+0.3-ით მეტი (top-500-ში 0); ▭↓-ის შემდეგ ფასი საშუალოდ იზრდება (+1.5 %). 20 წელზე გარღვევაზე ყიდვა NULL იყო ` +
  `(TRIANGLE_V1 0/3, SHELF_BREAK_V1 0/3) — მხოლოდ ჩვენება, ყიდვის სიგნალი არ არის.`
// ↩ BREAK_HOLD chips (2026-12-11, user "🧩 Struct რიგში"): b.hold = [[k sw|box, dir, p, st day|am, from, lvl, dist, base, p_day], …] —
// P(close back across the level within 5 sessions) for a swing HH / LL break or a ▭ exit; day = the break bar (distance only),
// am = the next bar after 10:30 (+ the first hour, 15m 2022→). backend/break_hold.py, research_out/break_hold_v1. Display only.
const HOLD_NAME = (k, dir) => k === 'box' ? `▭${dir === 'up' ? '↑' : '↓'}` : (dir === 'up' ? 'HH' : 'LL')
const holdChip = ([k, dir, p, st]) => st === 'am' ? `→↩${p}` : `${HOLD_NAME(k, dir)}↩${p}`
const holdTitle = ([k, dir, p, st, from, lvl, dist, base, pday]) => {
  const what = k === 'box' ? `▭ ბაზიდან გასვლა ${dir === 'up' ? 'ზემოთ (ჭერი' : 'ქვემოთ (იატაკი'} ${lvl})`
    : dir === 'up' ? `ბოლო სვინგის მაქსიმუმის (${lvl}) გარღვევა ზემოთ — ახალი HH-ის მცდელობა` : `ბოლო სვინგის მინიმუმის (${lvl}) გარღვევა ქვემოთ — ახალი LL-ის მცდელობა`
  const back = k === 'box' ? 'ყუთში დაბრუნდება' : 'დონის უკან დაიხურება'
  return (st === 'am'
    ? `↩ ${from}-ის გარღვევა, დღეს 10:30-ის მდგომარეობით: ${what}.
5 სესიაში ${back} ≈ ${p} % (გარღვევის დღეს ${pday} %, ბაზა ${base} %).
დილის პირველი საათი უმატებს ინფორმაციას: 2022-26 გარეთ შემოწმებაზე სიზუსტე +12-17 %.`
    : `↩ ${what}; დახურვა დონის მიღმა ${dist} ATR.
5 სესიაში ${back} ≈ ${p} % (ამ ტიპის ბაზა ${base} %).
დღის % = მხოლოდ მანძილი დონიდან: 15-წუთიანი ბოლო საათი 2022-26-ში ამაზე მეტს ვერაფერს მატებდა. ხვალ 10:30-ზე → ჩიპი დააზუსტებს.`) +
    `
კალიბრაცია: 2004-21-ზე აწყობილი, 2022-26-ზე გარეთ შემოწმებული — დეცილებში ცდომილება ≤ ~8 პ.პ.; ქვემოთ გარღვევებზე ~3-5 პ.პ.-ით მაღლა ითვლის.
` +
    `≥ 65 % = დიდი შანსი უკან დაბრუნების, ≤ 45 % = უფრო ხშირად რჩება. ფული: ყველა ტესტი NULL (FAKE_BREAK_LTF_V2, PIVOT_LTF_V2) — მხოლოდ წაკითხვა, ყიდვა/გაყიდვის სიგნალი არ არის.`
}
const holdCls = ([, , p]) => p >= 65 ? 'text-amber-300' : p <= 45 ? 'text-emerald-300' : 'text-slate-400'
// ⛓ ▭ CHAIN chips (2026-12-07, user GIS 1W "gadadebuli zonebis mozebna" → ✅): b.st_chain = [[ev, dir, n, trend], …] —
// join = a new overlapping box makes the chain ≥ 3 (on the bar it appears) · exit = that chain's box is left · now = last bar, the
// current box belongs to a chain. ai_journal.structure.box_chains (causal). 1D and 1W. Display / search only.
// 🛤 PATH (backend/swing_path.py, 2026-12-09): b.spath = {ev: hl1 | hl2 | brk, s1, s2, p, r1, pb1, r2, pb2, hh, ll, hl1, hl2}.
// ✓ / ✗ = leg 1 (LL → H1 ≥ 4 ATR and the pullback to HL1 < 50 %) · leg 2 (H2 > H1 and the pullback to HL2 < 50 %); the number =
// % of such LLs that held the next 120 bars over 20 years. Description only.
const SPATH_ERAS = { hl1: { true: '57 / 58 / 53', false: '30 / 31 / 26' },
  hl2: { 'true,true': '74 / 75 / 73', 'true,false': '63 / 65 / 59', 'false,true': '57 / 60 / 55', 'false,false': '38 / 40 / 34' } }
const spathChip = (e) => (e.ev === 'hl1' ? `🛤1${e.s1 ? '✓' : '✗'}${e.p}`
  : e.ev === 'hl2' ? `🛤${e.s1 ? '✓' : '✗'}${e.s2 ? '✓' : '✗'}${e.p}` : '🛤✗LL')
const spathTitle = (e) => {
  if (!e) return ''
  const tail = '\nკვლევა: LL_HL1_PATH_V1 / LL_HL2_PATH_V1 (20 წელი, Book21). ეს აღწერაა, ყიდვის სიგნალი არ არის: HL-ზე ან 50 %-იან '
    + 'ჩამოსვლაზე ყიდვამ შემთხვევით აქციას ვერ აჯობა (BOTTOM_STRUCT_TRADE_V1 0/3, PULLBACK_ENTRY_V1 0/10).'
  const leg1 = `ასვლა-1: LL → H1 = ${e.r1} ATR (კარგი ≥ 4), ჩამოსვლა HL1-მდე ${e.pb1} % (კარგი < 50 %)`
  if (e.ev === 'hl1') {
    return `🛤 გზა — HL1 დადასტურდა (LL ${e.ll}, HL1 ${e.hl1}).\n${leg1} → პირველი მონაკვეთი ${e.s1 ? 'კარგია ✓' : 'სუსტია ✗'}.\n`
      + `ასეთი LL 120 ბარში შენარჩუნდა ${e.p} %-ში (2004-12 / 2013-21 / 2022-26: ${SPATH_ERAS.hl1[e.s1]}; ყველა HL1 — 36 %).` + tail
  }
  if (e.ev === 'hl2') {
    return `🛤 გზა — HL2 დადასტურდა (LL ${e.ll}, HL1 ${e.hl1}, HL2 ${e.hl2}).\n${leg1} → ${e.s1 ? '✓' : '✗'}\n`
      + `ასვლა-2: HL1 → H2 = ${e.r2} ATR, H2 ${e.hh ? 'H1-ზე მაღლაა (HH)' : 'H1-ზე დაბლაა (LH)'}, ჩამოსვლა HL2-მდე ${e.pb2} % `
      + `→ მეორე მონაკვეთი ${e.s2 ? 'კარგია ✓' : 'სუსტია ✗'} (კარგი = HH და < 50 %).\n`
      + `ასეთი LL 120 ბარში შენარჩუნდა ${e.p} %-ში (2004-12 / 2013-21 / 2022-26: ${SPATH_ERAS.hl2[`${e.s1},${e.s2}`]}).\n`
      + 'ყველა ვარიანტი: ✓✓ 74 % · ✓✗ 64 % · ✗✓ 59 % · ✗✗ 39 %.' + tail
  }
  return `🛤✗LL — ფასი LL-ის (${e.ll}) ქვემოთ ჩავიდა HL1-ის შემდეგ: ეს გზა ჩაიშალა`
    + ` (იყო ${e.s2 == null ? `HL1 ${e.s1 ? '✓' : '✗'}` : `${e.s1 ? '✓' : '✗'}${e.s2 ? '✓' : '✗'}`}).`
}
// 🛤↓ top side (2026-12-09, user "imave striqonshi gaakete ↓ nishnit"): b.spath_t = {ev: lh1 | lh2 | brk_t, s1, s2, p, d1, b1, bl,
// b2, bars, hh, lh1, lh2} — HH → L1 → LH1 → L2 → LH2, % of such HHs NOT exceeded the next 120 bars (HH_LH_PATH_V1). Description only.
const SPATH_T_ERAS = { lh1: { true: '49 / 47 / 50', false: '23 / 21 / 24' },
  lh2: { 'true,true': '74 / 74 / 70', 'true,false': '57 / 53 / 56', 'false,true': '58 / 57 / 56', 'false,false': '33 / 31 / 34' } }
const spathChipT = (e) => (e.ev === 'lh1' ? `🛤↓1${e.s1 ? '✓' : '✗'}${e.p}`
  : e.ev === 'lh2' ? `🛤↓${e.s1 ? '✓' : '✗'}${e.s2 ? '✓' : '✗'}${e.p}` : '🛤✗HH')
const spathTitleT = (e) => {
  if (!e) return ''
  const tail = '\nკვლევა: HH_LH_PATH_V1 (20 წელი, Book21; ზღვრები 2004-12-ზე არჩეული, 2013-21 / 2022-26-ზე წაკითხული). '
    + 'აღწერაა, გაყიდვის სიგნალი არ არის: ამ პროფილის შემდეგ აქცია ბაზარს არ ჩამორჩა (Book60 +0.1 / −0.3 / −0.5).'
  const leg1 = `ჩამოსვლა-1: HH → L1 = ${e.d1} ATR, აბრუნება LH1-მდე ${e.b1} % (მწვერვალისებური < 55 %), LH1 HH-ზე ${e.bl} ATR-ით დაბლა (≥ 1.7)`
  if (e.ev === 'lh1') {
    return `🛤↓ მწვერვალის გზა — LH1 დადასტურდა (HH ${e.hh}, LH1 ${e.lh1}).\n${leg1} → პირველი მონაკვეთი ${e.s1 ? 'მწვერვალისებურია ✓' : 'არ არის ✗'}.\n`
      + `ასეთი HH 120 ბარში აღარ გადაიხსნა ${e.p} %-ში (2004-12 / 2013-21 / 2022-26: ${SPATH_T_ERAS.lh1[e.s1]}; ყველა LH1 — 29 %).` + tail
  }
  if (e.ev === 'lh2') {
    return `🛤↓ მწვერვალის გზა — LH2 დადასტურდა (HH ${e.hh}, LH1 ${e.lh1}, LH2 ${e.lh2}).\n${leg1} → ${e.s1 ? '✓' : '✗'}\n`
      + `ჩამოსვლა-2: აბრუნება LH2-მდე ${e.b2} % (< 56 %), HH-დან LH2-მდე ${e.bars} ბარი (≥ 23) → მეორე მონაკვეთი ${e.s2 ? 'მწვერვალისებურია ✓' : 'არ არის ✗'}.\n`
      + `ასეთი HH 120 ბარში აღარ გადაიხსნა ${e.p} %-ში (2004-12 / 2013-21 / 2022-26: ${SPATH_T_ERAS.lh2[`${e.s1},${e.s2}`]}).\n`
      + 'ყველა ვარიანტი: ✓✓ 74 % · ✓✗ 55 % · ✗✓ 58 % · ✗✗ 32 %.' + tail
  }
  return `🛤✗HH — ფასი HH-ის (${e.hh}) ზემოთ ავიდა LH1-ის შემდეგ: მწვერვალის გზა ჩაიშალა`
    + ` (იყო ${e.s2 == null ? `LH1 ${e.s1 ? '✓' : '✗'}` : `${e.s1 ? '✓' : '✗'}${e.s2 ? '✓' : '✗'}`}).`
}
const CHAIN_ARROW = { up: '↗', flat: '→', down: '↘' }
const CHAIN_WORD ={ up: 'ზემოთ საფეხურებად', flat: 'გვერდულად (ერთ დონეზე)', down: 'ქვემოთ საფეხურებად' }
const chainChip = ([ev, dir, n, tr]) => `⛓${n}${CHAIN_ARROW[tr] ?? ''}` + (ev === 'exit' ? (dir === 'up' ? '↑' : '↓') : ev === 'now' ? ' ახლა' : '')
const chainTitle = ([ev, dir, n, tr]) =>
  (ev === 'join' ? `⛓ ▭ ჯაჭვი — ამ ბარზე გამოჩნდა ${n}-ე გადაბმული ყუთი` :
   ev === 'exit' ? `⛓ ▭ ჯაჭვი — ${n}-ყუთიანი ჯაჭვის ბოლო ყუთიდან გასვლა ${dir === 'up' ? 'ზემოთ ↑' : 'ქვემოთ ↓'}` :
   `⛓ ▭ ჯაჭვი — ფასი ახლა ${n}-ყუთიანი ჯაჭვის ბოლო ყუთშია`) +
  `, მიმართულება: ${CHAIN_WORD[tr] ?? tr}.\n` +
  `ჯაჭვი = ზედიზედ ▭ ყუთები, რომლებიც ფასში ერთმანეთს ფარავენ (პატარა ყუთის ≥ ⅓); იგივე ყუთის ხელახლა დანახვა ახალ რგოლად არ ითვლება. ` +
  `↗ / ↘ = ბოლო ყუთის შუა პირველზე ≥ ½ ყუთის სიმაღლით მაღლა / დაბლა.\n` +
  `მიზეზობრივი — ჩანს ისე, როგორც იმ ბარზე. ძებნისა და წაკითხვის ფენა, ყიდვის სიგნალი არ არის.\n` +
  `შემოწმდა (CHAIN_BREAK_V1, 20 წ.): ≥ 3-ყუთიანი ჯაჭვიდან ↑ გასვლა ჩვეულებრივ ▭ ↑ გასვლასთან — 1D სუსტი ` +
  `(2013-21 +0.66 პპ, სტატისტიკურად არ დასტურდება; 2022-26 −0.52, 2023-დან ყოველ წელს უარესი); ` +
  `1W — ჩვეულებრივ 1W გასვლაზე უარესი ყველა ერაში. ▭ გარღვევაზე ყიდვა 20 წელზე NULL იყო (SHELF_BREAK_V1 0/3).`
const chainCls = ([ev, dir]) =>
  ev === 'exit' ? (dir === 'up' ? 'bg-emerald-900 text-emerald-200 font-semibold' : 'bg-rose-900 text-rose-200')
  : ev === 'now' ? 'bg-sky-900 text-sky-100 font-semibold' : 'bg-slate-800 text-sky-300'
const structCls = ([dir, kinds, , n]) => {
  const up = dir === 'up'; const solid = /box|tri/.test(kinds)
  if (solid && n >= 2) return up ? 'bg-emerald-800 text-emerald-50 font-bold' : 'bg-rose-800 text-rose-50 font-bold'
  if (solid) return up ? 'bg-emerald-900 text-emerald-200' : 'bg-rose-900 text-rose-200'
  return up ? 'bg-slate-800 text-emerald-300' : 'bg-slate-800 text-rose-300'
}

// 🅡 RITA chip titles / colours (backend/rita.py). A = base + trend continuation, B = run-up pullback, C = MTF cycle.
const RITA_TITLE = {
  BASE: 'A · BASE — ფასი ვიწრო დიაპაზონშია (30 ბარი, ≤18 %, ≥10 ბარი შიგნით); ციკლის დასაწყისი',
  COMP: 'A · COMP — D EMA9/20/50 შეკუმშულია (≤6 %) ბაზაში და ფასი > EMA200',
  TEST: 'A · TEST — ფასი ბაზის მაღალთან ≤3 %-ით',
  LBR: 'A · LBR — ლოკალური გარღვევა: close > წინა 5 close-ის მაქსიმუმი, EMA9 იზრდება, ფასი > EMA20',
  BRK: 'A · BRK — ძირითადი გარღვევა: close > ბაზის მაღალი +0.3 % (ციკლი იხურება)',
  BCONT: 'A · CONT — გარღვევიდან ≤10 ბარში 4H და 1H ორივე bullish (EMA9>20, ფასი > EMA50/EMA9, წინა 6-ბარიანი მაღალის გარღვევა)',
  TCPB: 'A · TCPB — ტრენდის გაგრძელების pullback: EMA50>200 და იზრდება, ფასი ≥8 % EMA200-ზე, EMA20/50-თან ახლოს, close < EMA9',
  TCR: 'A · TCR — დაბრუნება: close > EMA20 და EMA9 იზრდება',
  TCE: 'A · TCE — ადრეული გაგრძელება: close > წინა 4 close-ის მაქსიმუმი (EMA9>EMA20 არ მოითხოვება)',
  TCBR: 'A · TCBR — დადასტურებული გაგრძელება: EMA9>EMA20 და close > წინა 6 close-ის მაქსიმუმი',
  PB: 'B · PB — ≥20 %-იანი აწევის (40 ბარი) შემდეგ 6-30 %-იანი უკან დახევა, EMA200-ზე ზემოთ, EMA50-თან ≤10 %',
  RC: 'B · RC — დაბრუნება: ფასი > EMA9 და EMA20, EMA9 იზრდება',
  PCONT: 'B · CONT — გაგრძელების გარღვევა: EMA9>EMA20 და close > წინა 8 ბარის მაღალი',
  CMP: 'C · CMP — კვირის რეჟიმი (W EMA9>20) + D EMA9/20/50 შეკუმშული (≤5 %), ფასი ≤ EMA50 +5 %',
  DCL: 'C · DCL — ფასი ავიდა მთელი D EMA9/20/50 კლასტერის ზემოთ',
  '4BR': 'C · 4BR — 4H გარღვევა (ბოლო 8 4H ბარში) + 4H bullish მდგომარეობა',
  BR: 'C · BR — საბოლოო: 1H დადასტურება (ბოლო 12 1H ბარში) + D EMA9 იზრდება (ციკლი იხურება)',
  SELL: 'SELL — გადაჭიმული P89 ან EMA200-ის გარღვევა: P89 და (RSI>70 ან ≥3 ნიშანი), ან EMA200-ის გარღვევა და ≥3 ნიშანი. ნიშნები: RSI>70 · ATR% ≥4.7 · 20 დღეში ≥+8.6 % · EMA50-დან ≥2.35 ATR. 20 დღეში ბაზარს ჩამორჩება 1-5 პპ-ით სამივე პერიოდში (X200_DISCRIMINATORS_V1). ნუ იყიდი / აიღე მოგება — short-ად არ გამოდგება',
  BULL: 'BULL — P89 ან EMA200-ის გარღვევა ბაზიდან / შთანთქმიდან: იმავე ან წინა 5 დღეში V4-ის ნიშანი lead-in-lag · Atomic · Z2G dual-reclaim · T3+RS edge. 20 დღეში ბაზართან +0.18 / +0.31 / +0.50 (2004-12 / 13-21 / 22-26), იგივე გარღვევა ამ ნიშნის გარეშე −0.18 / −0.08 / −0.02. ლიკვიდურ 500-ზე ≈ ბაზარი. აღწერითი, დაულუქავი. V4 მონაცემი 2021-05-დან',
  'RS↓': 'RS↓ — reverse split-იდან (≥ 2:1) მე-3…180-ე ბარი. 20 დღეში ბაზართან −3.1 (2013-21) / −13.7 (2022-26), მედიანა −14 %, ყოველი მესამე ≤ −30 % (RSPLIT_PUMP_V1). გაფრთხილება: ნუ იყიდი, pump-ის მოლოდინი აქ არ მუშაობს. მონაცემი Massive splits, ticker-ით (გამოყენებული სიმბოლო შეიძლება აირიოს)',
}
const RITA_CLS = {
  BASE: 'bg-slate-700 text-cyan-200', COMP: 'bg-blue-900 text-blue-200', TEST: 'bg-amber-900 text-amber-200',
  LBR: 'bg-yellow-700 text-yellow-50', BRK: 'bg-lime-700 text-lime-50 font-bold', BCONT: 'bg-fuchsia-700 text-fuchsia-50 font-bold',
  TCPB: 'bg-blue-900 text-blue-200', TCR: 'bg-orange-900 text-orange-200', TCE: 'bg-yellow-700 text-yellow-50',
  TCBR: 'bg-green-700 text-green-50 font-bold',
  PB: 'bg-cyan-900 text-cyan-200', RC: 'bg-orange-900 text-orange-200', PCONT: 'bg-lime-700 text-lime-50 font-bold',
  CMP: 'bg-sky-900 text-sky-200', DCL: 'bg-orange-800 text-orange-100', '4BR': 'bg-yellow-700 text-yellow-50',
  BR: 'bg-lime-600 text-lime-50 font-bold',
  SELL: 'bg-rose-800 text-rose-50 font-bold',
  BULL: 'bg-emerald-700 text-emerald-50 font-bold',
  'RS↓': 'bg-rose-950 text-rose-300 font-semibold',
}

// 〰 FURIE formula families (backend/furie.py)
const FU_SYM = { '-': '／', L: 'ℒ', F: '〰', H: '♨', W: '∿', J: '◎' }
const FU_NAME = { '-': 'ხაზი (LINE)', L: 'ლეჟანდრი (LEGENDRE)', F: 'ფურიე (FOURIER)', H: 'სითბო (HEAT)', W: 'ტალღა (WAVE)', J: 'ბესელი (BESSEL)' }
const FU_PH = { crest: 'მწვერვალი', falling: 'ეცემა', trough: 'ფსკერი', rising: 'იზრდება' }
// 〰 FURIE·12 / FURIE·64 (2026-11-04, user "modi 12 da 64 ic davamatot"): the same row as 〰 FURIE on another segment length;
// fields <pre>_* (fu12_*, fu64_*) from backend/furie.py. 12 bars: Fourier (8 parameters) does not compete — it fits noise.
const furieRow = (pre, n, key, on) => ({
  key,
  label: `〰 FURIE·${n}`,
  getSigs: (b) => (b[pre] ? [`${FU_SYM[b[pre]] ?? b[pre]}${b[pre + '_r2']}${Math.abs(b[pre + '_z']) >= 2 ? (b[pre + '_z'] > 0 ? '↑' : '↓') : ''}`] : []),
  sigTitle: (s, b) => !b?.[pre] ? '' : `〰 FURIE·${n} — ბოლო ${n} ბარის საუკეთესო ფორმულა: ${FU_NAME[b[pre]]}\n`
    + `დამთხვევა R² ${b[pre + '_r2']} % · ტიპური გადახრა ±${b[pre + '_rms']} % · ბოლო ბარი ${b[pre + '_z'] > 0 ? '+' : ''}${b[pre + '_z']}σ ფორმულიდან`
    + `${Math.abs(b[pre + '_z']) >= 2 ? (b[pre + '_z'] > 0 ? ' (ზემოთ გაიქცა)' : ' (ქვემოთ ჩავარდა)') : ''}\n`
    + `${b[pre + '_per'] ? `რხევა: პერიოდი ${b[pre + '_per']} ბარი · ფაზა ${FU_PH[b[pre + '_ph']] ?? b[pre + '_ph']}\n` : ''}`
    + `ყველა ფორმულის R²: ${Object.entries(b[pre + '_all'] || {}).map(([k, v]) => `${FU_SYM[k]} ${v}`).join(' · ')}\n`
    + `მრუდის დახრა ბოლო ბარზე: ${b[pre + '_sl']} %/ბარი\n`
    + `პროგნოზის ტესტი: (${FU_NAME[b[pre + '_tr']] ?? b[pre + '_tr']}) პირველ ${n - 5} ბარზე → ბოლო 5: skill ${b[pre + '_sk'] > 0 ? '+' : ''}${b[pre + '_sk']} % vs "ფასი უცვლელი".\n`
    + `${n === 12 ? 'ფურიე (8 პარამეტრი) 12 ბარზე არ მონაწილეობს — ხმაურს ერგება.\n' : ''}`
    + `აღწერაა, გაუზომავი. CSV: FURIE${n}*.`,
  chipCls: (s, b) => {
    const z = Math.abs(b?.[pre + '_z'] ?? 0), r2 = b?.[pre + '_r2'] ?? 0
    if (z >= 2) return 'bg-amber-700 text-amber-50 font-bold'
    return r2 >= 90 ? on : r2 >= 70 ? 'bg-slate-700 text-slate-200' : 'bg-md-surface-high text-md-on-surface-var'
  },
})
// 🏛 TR expected AR (2026-11-09, user "SC shemdeg AR sashualod ramdeni procentia?" → "ki, tooltip-shi daamate").
// 20 y 1D, 206,680 SC (tr_range.py): AR = SC low → AR high, median 2.8 ATR (p25 2.2 · p75 3.7), ≈ 12.5 % median,
// low → high in a median 4 bars. ATR = Wilder 14 at the bar before the SC (same as tr_range._atr). Descriptive only.
function withTrAr(rows) {
  if (!Array.isArray(rows) || !rows.length) return rows
  let atr = null, prevC = null, cur = null
  return rows.map((b) => {
    const h = +b.high, l = +b.low, c = +b.close
    const atrPrev = atr
    if (Number.isFinite(h) && Number.isFinite(l)) {
      const tr = prevC == null ? h - l : Math.max(h - l, Math.abs(h - prevC), Math.abs(l - prevC))
      atr = atr == null ? tr : atr + (tr - atr) / 14
    }
    if (Number.isFinite(c)) prevC = c
    const ev = b.tr_ev || []
    if (ev.includes('SC') && atrPrev > 0) cur = { lo: l, A: atrPrev }
    else if (ev.includes('BC')) cur = null
    let out = b
    if (cur && (ev.includes('SC') || b.tr_wait === 'SC')) {
      cur.lo = Math.min(cur.lo, l)
      out = { ...b, _trAr: { lo: cur.lo, A: cur.A, p25: cur.lo + 2.2 * cur.A, med: cur.lo + 2.8 * cur.A, p75: cur.lo + 3.7 * cur.A } }
    } else if (cur && ev.includes('AR') && b.tr_dir === 'DOWN' && b.tr_lo > 0) {
      out = { ...b, _trAr: { lo: b.tr_lo, A: cur.A, got: b.tr_hi, gotAtr: (b.tr_hi - b.tr_lo) / cur.A } }
      cur = null
    } else if (!b.tr_wait) cur = null
    return out
  })
}

// 🎬 turn acts (2026-11-10, user "orme-sam kviriani dramaturgia gvinda Semobrunebis aRsawerad" → "ki, orive gaakete").
// TURN_DRAMATURGY case study (58 large caps × 3 y, 739 bottoms after a ≥ 10 % slide: 334 held +12 % vs 405 broke −3 %; descriptive,
// NOT sealed): bars −10..−4 look the same in both groups; what differed was the ORDER — exhaustion (absorption / ×1.8 volume) in the
// last 5 bars → spring at the low (best on volume) → a second ×1.8-volume day within 5 bars while the low holds; failures kept
// re-poking the low. Causal per bar (only bars ≤ t). Display only; the sealed 20-year test decides whether it pays.
const DR_ABS = ['ABS', 'LOAD', 'SQ', 'BEST★', 'CLM', 'SC']
function withDrama(rows) {
  if (!Array.isArray(rows) || rows.length < 45) return rows
  const v = rows.map(b => +b.volume), lo = rows.map(b => +b.low), hi = rows.map(b => +b.high)
  let lastExh = -99, spr = null
  return rows.map((b, t) => {
    if (t < 41) return b
    let vs = 0; for (let j = t - 20; j < t; j++) vs += v[j]
    const rv = vs > 0 ? v[t] / (vs / 20) : 0
    const hh = Math.max(...hi.slice(t - 40, t + 1)), m20 = Math.min(...lo.slice(t - 20, t)), m10 = Math.min(...lo.slice(t - 10, t))
    const c = +b.close, l = lo[t], h = hi[t], slide = hh / l - 1 >= 0.10
    const acts = [], isSpring = slide && l < m10 && c > m10 && h > l && (c - l) / (h - l) >= 0.5
    let re = false
    if (spr && t - spr.i <= 5) {                                       // act 4 / re-poke window after a spring
      if (l < spr.lo) { if (isSpring) re = true; else acts.push('🎬✗'); spr = null }
      else if (rv >= 1.8 && !spr.ans) { acts.push('🎬4'); spr.ans = true }
    } else spr = null
    const prevExh = lastExh                                            // ★ looks at exhaustion BEFORE this bar
    const absorb = (b.vabs ?? []).some(x => DR_ABS.includes(x)) || rv >= 1.8
    if (slide && l <= m20 * 1.03 && absorb) { acts.push((b.rsi ?? 50) < 35 ? '🎬2·RSI' : '🎬2'); lastExh = t }
    if (isSpring) {
      const star = prevExh >= t - 5, vol = rv >= 1.8
      acts.push(`🎬3${re ? '↻' : ''}${star ? '★' : ''}${vol ? '⚡' : ''}`)
      spr = { i: t, lo: l, ans: false }
    }
    return acts.length ? { ...b, _drama: acts, _dramaRv: rv } : b
  })
}

// 🎭 S_DRAMATURGY_V1 phase map: s = situations (RESULT.json A_map), g = saved signals S{n}-{k} with ≥ 300 fires (RESULT_COMBOS.json,
// part C; lift ≥ 1.5, pre-turn ≥ 1.3) — [code, lift in its phase]. Signals use 2021+ atoms: description only, returns untested on history.
const PHASES = [
  { ka: 'ჩავარდნა', icon: '↘', win: '−5…−1', s: [['S48', 1.44], ['S49', 1.41]], g: [['S8-1', 1.61], ['S30-6', 1.38], ['S25-6', 1.31]] },
  { ka: 'მობრუნება', icon: '⤴', win: '0…+2', s: [['S36', 2.69], ['S1', 2.24], ['S35', 2.01], ['S34', 1.87], ['S43', 1.84], ['S24', 1.83], ['S29', 1.77], ['S2', 1.76], ['S19', 1.71], ['S44', 1.68], ['S18', 1.63]], g: [['S36-1', 2.27], ['S19-8', 2.26], ['S19-7', 2.25], ['S19-6', 2.24], ['S19-9', 2.19], ['S19-15', 2.09], ['S19-12', 2.02], ['S19-1', 2.01], ['S19-13', 2.0], ['S19-16', 1.99], ['S19-10', 1.91], ['S19-2', 1.9], ['S44-1', 1.87], ['S19-17', 1.86], ['S19-11', 1.84], ['S19-3', 1.83], ['S19-5', 1.83], ['S19-4', 1.82], ['S35-1', 1.79], ['S35-2', 1.79], ['S35-5', 1.79], ['S35-6', 1.79], ['S19-14', 1.74], ['S48-5', 1.71], ['S17-6', 1.69], ['S35-4', 1.69], ['S48-1', 1.67], ['S1-1', 1.65], ['S18-5', 1.64], ['S49-1', 1.63], ['S48-4', 1.61], ['S51-1', 1.61], ['S38-1', 1.58], ['S42-2', 1.58], ['S18-2', 1.58], ['S35-7', 1.57], ['S19-18', 1.57], ['S23-3', 1.57], ['S35-3', 1.56], ['S18-1', 1.56], ['S16-2', 1.54], ['S18-3', 1.54], ['S18-4', 1.54], ['S48-3', 1.53], ['S19-19', 1.53], ['S23-4', 1.52], ['S29-1', 1.5], ['S37-1', 1.5]] },
  { ka: 'ზრდა', icon: '↗', win: '+3…+10', s: [['S20', 2.24], ['S27', 2.19], ['S26', 2.04], ['S42', 1.87], ['S10', 1.76], ['S21', 1.65], ['S47', 1.6], ['S22', 1.53]], g: [['S17-3', 2.5], ['S17-2', 2.39], ['S17-1', 2.23], ['S17-4', 2.19], ['S17-5', 2.16], ['S27-6', 1.91], ['S22-6', 1.84], ['S20-1', 1.81], ['S22-2', 1.8], ['S20-2', 1.76], ['S22-3', 1.73], ['S26-2', 1.71], ['S21-4', 1.7], ['S26-1', 1.67], ['S51-2', 1.67], ['S22-4', 1.66], ['S22-5', 1.66], ['S27-3', 1.62], ['S22-1', 1.61], ['S27-1', 1.61], ['S27-2', 1.6], ['S27-5', 1.6], ['S21-2', 1.58], ['S27-4', 1.58], ['S47-1', 1.53], ['S22-7', 1.52], ['S40-1', 1.52], ['S21-3', 1.5]] },
  { ka: 'გვიანი', icon: '⌛', win: '+11…+20', s: [['S6', 2.18], ['S5', 1.98], ['S32', 1.93], ['S41', 1.8], ['S7', 1.77], ['S37', 1.59]], g: [['S6-1', 2.41], ['S6-2', 2.35], ['S5-4', 2.09], ['S28-5', 1.77], ['S28-6', 1.7], ['S5-2', 1.66], ['S5-1', 1.65], ['S5-3', 1.64], ['S41-1', 1.63], ['S32-3', 1.61], ['S32-2', 1.6], ['S28-1', 1.54], ['S32-4', 1.54], ['S28-2', 1.52], ['S28-4', 1.52], ['S32-5', 1.52]] },
]

const ROWS = [
  {
    key: 'z',
    label: 'Z',
    getSigs: (b) => capRow(...zAll(b))[0],
    sigTitle: cappedTitle(zAll),
    chipCls: (s) => PREUP_SET.has(s)
      ? 'bg-gray-700 text-white'
      : 'bg-red-900 text-red-300',
  },
  {
    // T (bullish) and D (PREDN bearish) merged onto one row — they almost never
    // co-occur on the same bar, so sharing a line keeps the matrix compact.
    key: 'td',
    label: 'T/D',
    getSigs: (b) => capRow(...tdAll(b))[0],
    sigTitle: cappedTitle(tdAll),
    chipCls: (s) => {
      if (s === 'D66' || s === 'D55') return 'bg-rose-900 text-rose-300 font-bold'
      if (s === 'D89')                return 'bg-red-900 text-red-300 font-semibold'
      if (s.startsWith('D'))          return 'bg-orange-900 text-orange-300'
      return 'bg-green-900 text-green-300'   // T-signals
    },
  },
  // TZ W / TZ M (2026-12-02, user "9-ive gamoachine … calke xazi … W da M isrebi … Sesabamis kvirisas"): the WEEKLY / MONTHLY T/Z code
  // of a complete week / month on its last trading day (running period hidden), with its ⚠️ arrow (TZ_ARROWS_TF, none passed;
  // backend/tz_arrows_tf.py). Plain codes muted, arrow chips full colour.
  ...[['tzw', 'TZ W', '1w', 'კვირის'], ['tzm', 'TZ M', '1m', 'თვის']].map(([k, label, tfk, nm]) => ({
    key: k,
    label,
    // user 2026-12-02: one family → one arrow, two or more → two arrows (↑ / ↑↑, ↓ / ↓↓)
    getSigs: (b) => (b[k] ? [b[k] + (b[`${k}_arrow`] === 'up' ? '↑' : b[`${k}_arrow`] === 'dn' ? '↓' : '').repeat(Math.min(Math.abs(b[`${k}_score`] ?? 1), 2))] : []),
    sigTitle: (s, b) => {
      const a = b[`${k}_arrow`]
      const head = `${nm} ${b[k]} (${tfk.toUpperCase()}) — ${tfk === '1w' ? 'კვირის' : 'თვის'} ბარის T/Z კოდი, ჩანს პერიოდის ბოლო სავაჭრო დღეზე (მიმდინარე პერიოდი არ ჩანს).`
      const L = Math.min(Math.abs(b[`${k}_score`] ?? 1), 2); const lv = TZ_ARROW_TF_INFO.levels?.[tfk]?.[b[k]]?.[a]?.[String(L)]
      const f2 = (x) => (x == null ? '—' : `${x > 0 ? '+' : ''}${x.toFixed(2)}`)
      const arr = a ? `\n${L === 1 ? '⚠️ ერთი ოჯახი (↑/↓) — ახალი, დაბალი დონე (მომხმარებლის მოთხოვნით); ↑↑/↓↓ = 2+ ოჯახი, კვლევის წესი.\n' : ''}${TZ_ARROW_TF_INFO[tfk]?.[b[k]]?.[a] || ''}\n` +
        `ამ დონეზე (${L === 1 ? '1 ოჯახი' : '2+ ოჯახი'}) ისრის გარეშე იმავე კოდთან: 2013-21 ${f2(lv?.[0])} · 2022-26 ${f2(lv?.[1])}.\nამ ბარზე: კარგი ოჯახები ${b[`${k}_n`]?.[0] ?? '?'} · ცუდი ${b[`${k}_n`]?.[1] ?? '?'}.` : ''
      return head + arr
    },
    chipCls: (s, b) => {
      const z = s.startsWith('Z'); const a = /[↑↓]$/.test(s)
      return a ? (z ? 'bg-red-900 text-red-200 font-semibold' : 'bg-green-900 text-green-200 font-semibold')
               : (z ? 'bg-red-950/60 text-red-300/70' : 'bg-green-950/60 text-green-300/70')
    },
  })),
  // TZ 4H / TZ 1H (2026-12-02, user "ki, samive gaakete"): the 4H / 1H arrow bars of each day (regular session 09:30-16:00; the app's own
  // 4h / 1h charts use clock bars with extended hours, so the research arrows live here). Chip = code + arrow + the bar's start hour
  // (Z2G↑·13 = the 13:30 bar). Only arrow bars are listed (backend/tz_arrows_intra.py, TZ_ARROWS_INTRA; 1H Z6↑ passed, rest ⚠️).
  ...[['tz4h', 'TZ 4H', '4h'], ['tz1h', 'TZ 1H', '1h']].map(([k, label, tfk]) => ({
    key: k,
    label,
    getSigs: (b) => (b[k] ?? []).map(([cd, a, t]) => `${cd}${a === 'up' ? '↑' : '↓'}·${parseInt(t, 10)}`),
    sigTitle: (s, b) => {
      const e = (b[k] ?? []).find(([cd, a, t]) => s === `${cd}${a === 'up' ? '↑' : '↓'}·${parseInt(t, 10)}`)
      if (!e) return ''
      const [cd, a, t, u, n] = e
      return `${tfk.toUpperCase()} ბარი ${t} (09:30-16:00 სესია)\n${TZ_ARROW_TF_INFO[tfk]?.[cd]?.[a] || ''}\nამ ბარზე: კარგი ოჯახები ${u} · ცუდი ${n}.`
    },
    chipCls: (s) => {
      const z = s.startsWith('Z'); const pass = tfk === '1h' && s.startsWith('Z6↑')
      return pass ? 'bg-red-800 text-red-100 font-bold' : (z ? 'bg-red-900 text-red-200' : 'bg-green-900 text-green-200')
    },
  })),
  // 🤫 ყუთი (2026-12-02, user "ki, chartze mianishnebad gamoachine"): a quiet inside bar (Z9 T10 Z10 T9, volume ≤ 0.6 × 20-day mean)
  // inside a 15-day box after a fall or near the high (backend/quiet_box.py). Chip = how often the box's first exit was UP in 2004-21
  // (ZONE_DRYUP_V1 / REACC_DRYUP_V1). Returns ≈ the box's ordinary days (both 0/4) — a direction hint, not a signal.
  {
    key: 'qbox',
    label: '🤫 ყუთი',
    getSigs: (b) => (b.qbox ? [`🤫${QBOX_STATS[b.qbox[0]][b.qbox[5] > 1 ? 1 : 0][0]}%`] : []),
    sigTitle: (s, b) => {
      if (!b?.qbox) return ''
      const [kind, cd, rv, lo, hi, nth] = b.qbox; const [up, upx, dn, dnx] = QBOX_STATS[kind][nth > 1 ? 1 : 0]
      const dt = new Date(`${String(b.date).slice(0, 10)}T12:00:00Z`); const mo = dt.getUTCMonth() + 1, dd = dt.getUTCDate()
      const half = (mo === 11 && dt.getUTCDay() === 5 && dd >= 23 && dd <= 29) || (mo === 12 && dd === 24) || (mo === 7 && dd === 3)
      return (half ? '⚠️ ნახევარი სავაჭრო დღეა — დაბალი მოცულობა კალენდრის ბრალია, არა მყიდველის/გამყიდველის.\n' : '') + `🤫 მშვიდი შიდა ბარი ${kind === 'fall' ? 'ვარდნის შემდეგ ზონაში' : 'ზრდის შემდეგ ბაზაში (მაქსიმუმთან ახლოს)'} — ${cd}, მოცულობა ${rv}× 20-დღიან საშუალოსთან${nth > 1 ? ` (${nth}-ე ასეთი ბარი 5 დღეში)` : ''}.\n` +
        `ყუთი (15 დღის დახურვები): ${lo.toFixed(2)} – ${hi.toFixed(2)}.\n` +
        `2004-21-ში ასეთი ბარის შემდეგ ყუთიდან პირველი გასვლა 20 დღეში: ზემოთ ${up}% (ჩვეულებრივ ${upx}%), ქვემოთ ${dn}% (ჩვეულებრივ ${dnx}%).\n` +
        `20-დღიანი შედეგი ≈ ყუთის ჩვეულებრივი დღეები (${kind === 'fall' ? 'ZONE_DRYUP_V1' : 'REACC_DRYUP_V1'}, 0/4) — მიმართულების მინიშნება, არა სიგნალი.`
    },
    chipCls: (s, b) => (b?.qbox?.[0] === 'reacc' ? 'bg-emerald-950 text-emerald-200' : 'bg-slate-800 text-slate-200'),
  },
  {
    key: 'l',
    label: 'L',
    // every bar's own VSA L-line (l_sig) first, then the WLNBB event chips (2026-07-19 —
    // the plain L was missing and it is load-bearing for the user's pattern work)
    getSigs: (b) => {
      const ev = (b.l ?? []).filter(s => !HIDDEN_L_SIGS.has(s))
      const sup = ['', '¹', '²', '³']
      // ·L46▲ (2026-12-14, user ✅): a ·L46 bar with a GREEN body is the hidden L43 event
      // (L6 & L4 & close > open). Only the glyph is added — the bar's own data, nothing looked ahead.
      const l43 = b.l_sig === 'L46' && Number(b.close) > Number(b.open)
      const tag = b.l_sig === 'L34' && b.l34_grade > 0 ? `·L34${sup[b.l34_grade] ?? '³'}` : (b.l_sig ? `·${b.l_sig}${l43 ? '▲' : ''}` : null)
      const base = tag && !ev.includes(b.l_sig) ? [tag] : []
      return [...base, ...ev]
    },
    sigTitle: (s, b) => {
      if (s.startsWith('·L46') && b) {
        if (s.endsWith('▲'))
          return 'L43 — ·L46 მწვანე სანთლით: მოცულობა გაიზარდა, დახურვა გუშინდელზე დაბალია, მაგრამ გახსნაზე მაღლა (დაბლა გაიხსნა და იყიდეს). '
            + '·L46-ების დაახლოებით ყოველი მერვე. 1D, 2004-26: როცა ბარი 11 ბარის ყველაზე დაბალ დახურვაზეა, ბაზართან +0.3; '
            + 'თუ მეორე დღეს ·L34 მოჰყვა, +0.7 — მაგრამ ეს დაუმტკიცებელია (წელიწადში ≈ 140 შემთხვევა, რამდენიმე დიდ მოგებაზე დგას). დაკვირვების ნიშანია, არა ყიდვის სიგნალი.'
        if (Number(b.close) < Number(b.open))
          return 'L64 — ·L46 წითელი სანთლით: მოცულობა გაიზარდა, დახურვა გუშინდელზე და გახსნაზე დაბალია (ჩვეულებრივი გაყიდვა). ·L46-ების ≈ 87 %. მწვანე სანთლიანი ვარიანტი (L43) ▲-ით არის მონიშნული.'
        return undefined
      }
      if (!s.startsWith('·L34') || !b) return undefined
      const red = Number(b.close) < Number(b.open)
      if (red && b.rev_buy && b.h4_rev_today)
        return '💠 TRIPLE — წითელი L34 + 🟢REV + ▲4H ერთ ბარზე. 20 წელზე (2004-21, TRIPLE_HIST_V1): +0.17 % ერთ ვაჭრობაზე (2004-12 +0.33 / 2013-21 +0.04), მედიანა −2.07; მარტო REV-ზე +0.24 pp, 14/18 წელი — სუსტი უპირატესობა, არა ყიდვის სიგნალი. ძველი +2.05 % / PF 1.29 მხოლოდ 2021-26-ის ციფრი იყო. (L34camp→REV ფორმა, +3.26 %, მხოლოდ 2021-26-ზეა ნანახი, 20 წელზე შემოწმებული არ არის.)'
      if (red && (b.l34_grade ?? 0) > 0) return `red L34, grade +${b.l34_grade}/3 (axes: near-25bar-low / RSI<40 / same-level campaign — validated ladder: grade5 ps +3.46% vs grade0 −0.48%). Institutional absorption line.`
      if (red) return 'red L34 — institutional absorption line (heavy volume, pressed down intraday, held above prior close). The type that carries the edge; green L34 on reversal bars is the trap.'
      return undefined
    },
    chipCls: (s, b) => {
      // heavy institutional L (triple-confluence leg: 🟢REV + red-L34 + ▲4H). 20 y: +0.17 / +0.24 over REV (TRIPLE_HIST_V1).
      // Only the RED type (close<open, absorbed weakness) lights up — green L34 on a
      // reversal bar is the trap type (−1.01%, PF 0.87), so it stays muted.
      // 💠 (2026-07-21): when the SAME bar also has 🟢REV + ▲4H, the chip goes full-bright.
      if (s.startsWith('·L34') && b && Number(b.close) < Number(b.open) && b.rev_buy && b.h4_rev_today)
        return 'bg-amber-400 text-amber-950 ring-2 ring-amber-100 font-bold'
      if (s.startsWith('·L34') && b && Number(b.close) < Number(b.open))
        return (b.l34_grade ?? 0) >= 2
          ? 'bg-amber-600 text-amber-50 ring-1 ring-amber-300 font-bold'
          : 'bg-amber-900 text-amber-200 ring-1 ring-amber-400/70 font-semibold'
      // ·L46 in blue (2026-07-29, user request) — it is the other absorption line and was
      // lost in the muted `·` styling. Placed AFTER the red-L34 amber rules so the validated
      // grade colouring keeps priority, and before the generic muted rule.
      // ·L46▲ = green-body ·L46 (L43): same calm sky family, one step brighter, no ring.
      if (s.startsWith('·L46') && s.endsWith('▲')) return 'bg-sky-800 text-sky-100 font-semibold'
      if (s.startsWith('·L46')) return 'bg-sky-900 text-sky-300 font-semibold'
      if (s.startsWith('·')) return 'bg-slate-800/80 text-slate-300'   // the bar's own l_sig (muted)
      // L34 event chip in green (2026-07-29, user request). Only this one — the bar's own
      // ·L34 keeps its validated colouring: amber/graded when RED (absorbed weakness, the
      // type that carries the edge) and muted when green, because a green L34 on a reversal
      // bar is the trap type (−1.01%, PF 0.87) and must not look inviting.
      if (s === 'L34')                           return 'bg-green-900 text-green-300 font-semibold'
      if (s.startsWith('FRI'))                   return 'bg-cyan-900 text-cyan-300'
      if (s === 'BL')                            return 'bg-sky-900 text-sky-300'
      if (s === 'CCI' || s === 'CCI0R' || s === 'CCIB') return 'bg-violet-900 text-violet-300'
      if (s === 'RL')                            return 'bg-fuchsia-900 text-fuchsia-300'
      if (s === 'RH')                            return 'bg-fuchsia-900 text-fuchsia-400'
      if (s === 'PP')                            return 'bg-yellow-900 text-yellow-300'
      if (s === 'L555' || s === 'L22')           return 'bg-rose-900 text-rose-300'
      if (s === 'L2L4')                          return 'bg-sky-900 text-sky-400'
      // BE↓ red, BE↑ green (2026-07-29). This rule sits ahead of the generic ↑/↓ rules
      // below, so both directions used to come out emerald.
      if (s.includes('BE'))                      return s.includes('↓')
        ? 'bg-red-900 text-red-400'
        : 'bg-emerald-900 text-emerald-300'
      if (s.includes('↑'))                       return 'bg-lime-900 text-lime-300'
      if (s.includes('↓'))                       return 'bg-red-900 text-red-400'
      return 'bg-blue-900 text-blue-300'
    },
  },
  {
    // ── U1–U9 / DN1–DN9 (2026-10-09, user design; backend ema_ub.py) ─────────────
    // EMA cross graded by the EMA stack — additive, the P/D codes in the Z and T/D rows are untouched.
    // Depth = the longest EMA the body crossed (1 short 9+20 · 2 mid 50 · 3 long 89/200), context =
    // the stack; code = context×3 + depth, so a higher number is the stronger context in that direction.
    key: 'ub',
    label: 'U/DN',
    // chip = code/count, e.g. U3/4 = U3 whose body crossed 4 of the 5 EMAs (9/20/50/89/200)
    // '~' = early code (bar 90-149 of the ticker's history: EMA89 not fully warmed up)
    // + DU/PU/PUP/PUU/DUU/DUP (user's Pine, 2026-10-14) — the P/D sequence codes live here, not in the
    // Z / T/D rows: those cap a cell at 2 chips and hid PU+PUP behind P89+P50 (AMD 04-01). No cap here.
    getSigs: (b) => {
      const t = b.ub_early ? '~' : ''
      return [b.u_sig && (b.u_n ? `${b.u_sig}/${b.u_n}` : b.u_sig) + t,
              b.dn_sig && (b.dn_n ? `${b.dn_sig}/${b.dn_n}` : b.dn_sig) + t,
              ...(b.pd_bull ?? []), ...(b.pd_bear ?? [])].filter(Boolean)
    },
    sigTitle: (s) => {
      if (PD_SEQ_TITLE[s]) return PD_SEQ_TITLE[s]
      const early = s.endsWith('~')
      const [code, n] = s.replace('~', '').split('/')
      return UB_TITLES[code] + (n ? `\nსხეულმა ${n} EMA გადაჭრა (9/20/50/89/200-დან)` : '')
        + (early ? '\n~ ადრეული: ტიკერის ისტორიის 90-149-ე ბარი — EMA89 ჯერ ბოლომდე არ არის „გახურებული“' : '')
    },
    chipCls: (s) => {
      if (PD_SEQ_CLS[s]) return PD_SEQ_CLS[s]
      const n = Number(s.split('/')[0].replace(/\D/g, ''))
      if (s.startsWith('U')) return n >= 7 ? 'bg-emerald-700 text-emerald-50 font-bold'
        : n >= 4 ? 'bg-emerald-900 text-emerald-300' : 'bg-slate-800 text-emerald-400/70'
      return n >= 7 ? 'bg-red-700 text-red-50 font-bold'
        : n >= 4 ? 'bg-red-900 text-red-300' : 'bg-slate-800 text-red-400/70'
    },
  },
  {
    // 🅡 RITA (2026-10-25, user: "am sami kodi … ert axal xazad … davarqvat RITA") — three of the user's Pine
    // indicators ported bar for bar (backend/rita.py): A 261025_BASE_TC_EARLY_V8 · B 261024_PB_CONT ·
    // C 261024_MTF_BR_CYCLE. Pine "CONT" exists in A and B → BCONT / PCONT here. Display layer, unmeasured.
    key: 'rita',
    label: 'RITA',
    getSigs: (b) => b.rita ?? [],
    sigTitle: (s) => RITA_TITLE[s] || s,
    chipCls: (s) => RITA_CLS[s] || 'bg-slate-800 text-slate-300',
  },
  {
    // 🧩 STRUCT (2026-12-06, user "es axali signalebi momwons da minda rom tableshi erti xazi iyos"): the chart's 🧩 Struct marks —
    // ▭ base exit · △ triangle break · ╲ sloped pivot line, same direction within 3 bars (STRUCT v2, causal = TradingView
    // '261206 Structure Confluence'). backend/struct_signals.py, nightly store + live fallback. 1D only. Display only.
    // + ⛓ ▭ chain chips (2026-12-07) on 1D and 1W (b.st_chain). + ↩ break-hold chips (2026-12-11, 1D, b.hold) and △↺ marks.
    key: 'struct',
    label: '🧩 STRUCT',
    getSigs: (b) => [...(b.struct ?? []).map(structChip), ...(b.st_chain ?? []).map(chainChip), ...(b.hold ?? []).map(holdChip)],
    sigTitle: (s, b) => {
      const m = (b?.struct ?? []).find(x => structChip(x) === s); if (m) return structTitle(m)
      const c = (b?.st_chain ?? []).find(x => chainChip(x) === s); if (c) return chainTitle(c)
      const h = (b?.hold ?? []).find(x => holdChip(x) === s); return h ? holdTitle(h) : ''
    },
    chipCls: (s, b) => {
      const m = (b?.struct ?? []).find(x => structChip(x) === s); if (m) return structCls(m)
      const c = (b?.st_chain ?? []).find(x => chainChip(x) === s); if (c) return chainCls(c)
      const h = (b?.hold ?? []).find(x => holdChip(x) === s); return h ? holdCls(h) : 'bg-slate-800 text-slate-300'
    },
  },
  {
    // 📦 BOX (2026-11-08, user "BOX-is gansazgvreba app-shi ar gvaqvs … BOX + zone retest"): wide high base on this tf's bars —
    // 40-bar range 15-35 %, ≥ 90 % closes > EMA50, EMA50 rising (backend/box_range.py, the BOX_LOWER_V1 definition). Chip = where
    // the close sits: L⅓ / M⅓ / U⅓; ★ = first close in the lower third. Display only.
    key: 'box',
    label: '📦 BOX',
    getSigs: (b) => (b.box_pos ? [`${b.box_pos}⅓${b.box_first ? '★' : ''}`] : []),
    sigTitle: (s, b) => !b?.box_pos ? '' : `📦 BOX — ფართო მაღალი ბაზა (40 ბარი, დიაპაზონი ${b.box_rng} %, $${b.box_lo} – $${b.box_hi}, ${b.box_age} ბარია ბოქსშია)\n`
      + `ფასი ${b.box_pos === 'L' ? 'ქვედა' : b.box_pos === 'U' ? 'ზედა' : 'შუა'} მესამედში${b.box_first ? ' — ★ პირველი დახურვა ქვედა მესამედში' : ''}\n`
      + 'კვლევა (1D): ქვედა მესამედი +0.65 / +0.85 / +0.69 (2004-12 / 13-21 / 22-26), ჩვეულებრივ ტრენდულ ჩამოსვლაზე +0.52,\n'
      + 'მაგრამ ამას ჩამოსვლის სიღრმე და მომენტუმი ხსნის (BOX_LOWER_V1 H2 NULL). მოცულობის ხელმოწერა არ შველის (WIDE_BOX_VOL_V1).\n'
      + 'Zone-Retest ბოქსის ქვედა ⅓-ში: ZR გარეშე-ბოქსზე +0.64 / +0.80 / +1.27 (ZRT_BOX_V1 WEAK) — მაგრამ მედიანა უარესია\n(−2.5 vs −1.1) და 20 აქციის გარეშე +0.14: კუდზე დამოკიდებული, ლატარიის მსგავსი. CSV: BOX*.',
    chipCls: (s) => s.startsWith('L') ? (s.endsWith('★') ? 'bg-cyan-800 text-cyan-50 font-bold' : 'bg-cyan-950 text-cyan-300')
      : s.startsWith('M') ? 'bg-slate-800 text-slate-300' : 'bg-slate-800 text-slate-400',
  },
  {
    // ⭐ ჩემი (2026-11-08, user "chveni Sercheuli situaciebi da signalebi … Sesabamis barebSi … romeli emtxveva ertmanets"):
    // saved situations (S…, on while all their words hold) and combinations (C…, the bars their code fires) that are marked
    // 📊 in Analytics → 📁 Saved (backend analytics/fav_row.py). Bright chip = ≥ 2 favourites on the same bar. Display only.
    key: 'fav',
    label: '⭐ ჩემი',
    // ≥ 2 combinations of one situation on a bar fold into one chip S33-×4 (user 2026-11-08 "gaaertiane S33-×4"; CXW 06-04 had
    // 19 chips); a lone combination stays S33-1, the situation itself S33 stays its own chip. Tooltip lists every member.
    // 👯 families (2026-11-10, user "ki, ojaxebad daajgufe", S_SIGNAL_TWINS_V1): signals whose fire bars overlap ≥ 60 % are one event under
    // several names (b.fav_fam from analytics/fav_row.families) → one chip 👯S35-4·k (k members on this bar, the representative = the most fires).
    getSigs: (b) => {
      const f = b.fav ?? [], fam = b.fav_fam ?? {}, n = {}, fk = {}, out = [], seen = new Set()
      for (const s of f) if (s.includes('-')) { if (fam[s]) fk[fam[s][0]] = (fk[fam[s][0]] || 0) + 1; else { const p = s.split('-')[0]; n[p] = (n[p] || 0) + 1 } }
      for (const s of f) {
        const p = s.split('-')[0]
        if (!s.includes('-')) out.push(s)
        else if (fam[s]) { const id = fam[s][0]; if (fk[id] < 2) out.push(s); else if (!seen.has('👯' + id)) { seen.add('👯' + id); out.push(`👯${id}·${fk[id]}`) } }
        else if (n[p] < 2) out.push(s)
        else if (!seen.has(p)) { seen.add(p); out.push(`${p}-×${n[p]}`) }
      }
      return out
    },
    sigTitle: (s, b) => {
      if (s.startsWith('👯')) {
        const id = s.slice(2).split('·')[0], mem = (b?.fav ?? []).filter(x => b?.fav_fam?.[x]?.[0] === id)
        return `${b?.fav_famt?.[id] || id}\nამ ბარზე ${mem.length}:\n${mem.map(x => '  ' + (b?.fav_t?.[x] || x).slice(0, 140)).join('\n')}\n`
          + 'ერთ ოჯახში ბევრი ჩიპი = ერთი მოვლენა, არა ბევრი თანხმობა. აღწერაა, არა ყიდვის სიგნალი.'
      }
      const grp = s.includes('-×') ? (b?.fav ?? []).filter(x => x.startsWith(s.split('-')[0] + '-')) : null
      const head = grp ? `⭐ ${s.split('-')[0]}-ის ${grp.length} კომბინაცია ამ ბარზე:\n${grp.map(x => '  ' + (b?.fav_t?.[x] || x)).join('\n')}` : `⭐ ${b?.fav_t?.[s] || s}`
      return `${head}${(b?.fav?.length || 0) > 1 ? `\nამ ბარზე ერთად: ${b.fav.join(' + ')}` : ''}\n`
        + 'შენახული სიტუაცია / კომბინაცია (ანალიტიკა → 📁 შენახული → 📊). აღწერაა, არა ყიდვის სიგნალი.'
    },
    chipCls: (s, b) => s.startsWith('👯') ? 'bg-violet-900 text-violet-100 font-bold' : (b?.fav?.length || 0) > 1 ? 'bg-amber-700 text-amber-50 font-bold'
      : (s.startsWith('C') || s.includes('-')) ? 'bg-violet-950 text-violet-300' : 'bg-slate-800 text-yellow-200/80',   // S33-1 = combination (since 60c2e58)
  },
  {
    // 🎭 ფაზა (2026-11-09, user "ki, faziS mwkrivi daamate superchartze") — which stage of a RISE STORY the bar's ⭐ situations belong to,
    // from S_DRAMATURGY_V1 (research_out/s_dramaturgy_v1, descriptive): each S goes to the phase around 355k rise starts where it is
    // most over-represented vs a matched control (lift ≥ 1.5; pre-turn ≥ 1.2). Reads b.fav, so only situations with 📊 on count.
    // Description, not a forecast: the transitions did not forecast (check 1/10 ≈ chance); turn / rise phases are partly mechanical.
    key: 'phase',
    label: '🎭 ფაზა',
    getSigs: (b) => {
      const f = new Set(b.fav ?? []), fam = b.fav_fam ?? {}
      return PHASES.flatMap(ph => {                                    // ·N counts independent events: a 👯 family counts once
        const n = new Set([...ph.s, ...ph.g].filter(x => f.has(x[0])).map(x => fam[x[0]]?.[0] ?? x[0])).size
        return n ? [`${ph.icon}${ph.ka}${n > 1 ? '·' + n : ''}`] : []
      })
    },
    sigTitle: (sig, b) => {
      const ph = PHASES.find(p => sig.startsWith(p.icon + p.ka)); if (!ph) return ''
      const f = new Set(b?.fav ?? [])
      const ln = ([c, l]) => `  ${c} ×${l}${b?.fav_fam?.[c] ? ` 👯${b.fav_fam[c][0]}` : ''} — ${(b?.fav_t?.[c] || c).split(' — ').slice(1).join(' — ').slice(0, 110)}`
      const on = ph.s.filter(x => f.has(x[0])).map(ln), sg = ph.g.filter(x => f.has(x[0])).map(ln)
      return `🎭 ${ph.ka} (${ph.win}) — ზრდის ისტორიის ეს ეტაპი ჩანს ამ ბარზე (·N = დამოუკიდებელი მოვლენები; 👯 ერთი ოჯახი ერთხელ ითვლება):\n`
        + (on.length ? `სიტუაციები:\n${on.join('\n')}\n` : '') + (sg.length ? `სიგნალები:\n${sg.join('\n')}\n` : '')
        + `×N = რამდენჯერ უფრო ხშირია ეს S ზრდის დაწყების ${ph.win} ბარებზე, ვიდრე შედარებად შემთხვევით ბარზე (S_DRAMATURGY_V1, 355k ზრდა, 2004-26).\n`
        + 'ისტორია: ჩავარდნა ძირისკენ → Spring / ხაფანგი მაღალი მოცულობით → EMA20/50-ის დაბრუნება + CHoCH↑ → დამწიფება.\n'
        + 'აღწერაა, არა პროგნოზი: S→S გადასვლებმა ზრდა ვერ იწინასწარმეტყველა (შემოწმება 1/10 ≈ შემთხვევითი); მობრუნება / ზრდა ნაწილობრივ მექანიკურია.'
    },
    chipCls: (s) => s.startsWith('↘') ? 'bg-slate-800 text-slate-300' : s.startsWith('⤴') ? 'bg-sky-900 text-sky-100'
      : s.startsWith('↗') ? 'bg-emerald-950 text-emerald-200' : 'bg-amber-950/70 text-amber-200/90',
  },
  {
    // 🎬 turn acts (withDrama above): 2 exhaustion · 3 spring (★ after exhaustion, ⚡ on ×1.8 volume) · 4 answer · ✗ re-poke.
    key: 'drama',
    label: '🎬 მოქმედება',
    getSigs: (b) => b._drama ?? [],
    sigTitle: (s, b) => {
      const rv = b?._dramaRv ? ` (მოცულობა ×${b._dramaRv.toFixed(1)} 20-დღიან საშუალოსთან)` : ''
      const head = s.startsWith('🎬2') ? `🎬2 დაღლა${rv} — ≥ 10 % 40-ბარიანი მაქსიმუმიდან, 20-ბარიან ძირთან ახლოს, შთანთქმა (VABS ABS/LOAD/SQ/BEST★/CLM/SC) ან ×1.8 მოცულობა${s.includes('RSI') ? '; RSI < 35' : ''}.`
        : s.startsWith('🎬3') ? `🎬3 Spring${rv} — 10-ბარიანი ძირის ქვემოთ ჩასვლა და დახურვა მის ზემოთ, ბარის ზედა ნახევარში.${s.includes('★') ? ' ★ = წინა 5 ბარში იყო 🎬2 დაღლა.' : ''}${s.includes('⚡') ? ' ⚡ = თავად spring ×1.8 მოცულობაზე.' : ''}${s.includes('↻') ? ' ↻ = წინა spring-ის ძირი გაიტეხა, მაგრამ ფასი ისევ ზემოთ დაიხურა: ფსკერი უფრო ღრმად გადაინაცვლა (ცრუ ფსკერებზე ჩხვლეტა უფრო ხშირია, თუმცა COST 09-25 სწორედ ასეთი იყო).' : ''}`
        : s.startsWith('🎬4') ? `🎬4 პასუხი${rv} — spring-იდან 5 ბარში მეორე ×1.8 მოცულობის დღე, ძირი შენარჩუნებულია.`
        : '🎬✗ ჩხვლეტა — spring-იდან 5 ბარში ფასი ისევ spring-ის ძირს ქვემოთ ჩავიდა, ახალი spring-ის გარეშე. 3-წლიან case study-ში ცრუ ფსკერებზე უფრო ხშირი იყო, მაგრამ 20 წელზე ჩხვლეტის შემდეგ შედეგი უბრალო spring-ზე უკეთესია (+0.30 / −0.05 / +0.20) — ცრუ ფსკერის ნიშნად ნუ წაიკითხავ.'
      return `${head}\n\nმობრუნების 4 მოქმედება (TURN_DRAMATURGY, 58 დიდი აქცია × 3 წ., 739 ფსკერი, 45 % ნამდვილი):\n`
        + '  1 ვარდნა (−10…−4) — ნამდვილსა და ცრუში ერთნაირია, არაფერს ამბობს\n'
        + '  2 დაღლა (−3…−1) — შთანთქმა 56 % vs 44 %\n'
        + '  3 spring (0) — მარტო თითქმის არაფერს ამბობს; შთანთქმის შემდეგ 58 % ნამდვილი, ⚡ მოცულობაზე 74 % (n 35)\n'
        + '  4 პასუხი (+1…+5) — მეორე დიდი მოცულობა 27 % vs 12 %\n'
        + '⛔ 20-წლიანი ბეჭდიანი ტესტი TURN_ACTS_V1 (2004-21, 476 ათასი spring) — 0/3: ★ −0.08, ⚡ +0.20 (bound < 0, 2022-26 ≈ 0), 🎬4 +0.03 ბაზრის ზემოთ შემოსავალი უბრალო spring-თან შედარებით. '
        + '„უფრო ხშირად გაძლო“ ≠ მოგება; ≥ $89 აქციებზე ყველა ვარიანტი −1.7…−2.1. მწკრივი ჩარტის ამბის აღწერაა, არა ყიდვის სიგნალი.'
    },
    chipCls: (s) => s.startsWith('🎬3') && s.includes('★') && s.includes('⚡') ? 'bg-sky-800 text-sky-50 font-bold' : s.startsWith('🎬3') ? 'bg-sky-950 text-sky-200'
      : s.startsWith('🎬4') ? 'bg-emerald-900 text-emerald-100 font-bold' : s.startsWith('🎬✗') ? 'bg-amber-950/70 text-amber-200/90'
      : 'bg-slate-800 text-slate-300',
  },
  {
    // 🤝 თანხვედრა (2026-11-10, user "gansxvavebuli logikebi ert azramde midian, ertmanetisgan damoukideblad" → "yvela signalma unda
    // miiRos monawileoba" → "ki, daiwye"): backend/convergence.py. Every signal row is a voter; rows that share logic beyond the shared
    // state (RSI × 40-bar drawdown) are merged into one voter. ▽ = voters agreeing on a bottom-zone reading, △ = on a strong / extended
    // reading; the number after is the surprise = voters − the count the state alone predicts. Chips only from the top 20 % of surprise
    // (bright = top 5 %). Description, outcome-free — never a buy / sell signal.
    key: 'cv',
    label: '🤝 თანხვედრა',
    getSigs: (b) => [b.cv_up?.tier ? `▽${b.cv_up.k} +${b.cv_up.sur}` : null, b.cv_dn?.tier ? `△${b.cv_dn.k} +${b.cv_dn.sur}` : null].filter(Boolean),
    sigTitle: (s, b) => {
      const c = s.startsWith('▽') ? b?.cv_up : b?.cv_dn; if (!c) return ''
      const up = s.startsWith('▽')
      return `🤝 ${up ? '▽ ძირის' : '△ სიძლიერის'} თანხვედრა — ${c.k} დამოუკიდებელი სისტემა ${c.of}-დან ერთსა და იმავეს ამბობს; ამ მდგომარეობაში (RSI × ვარდნა 40-ბარიანი მაქსიმუმიდან) მოსალოდნელი იყო ${c.exp}, სიურპრიზი +${c.sur}${c.tier === 2 ? ' (ზედა 5 %)' : ' (ზედა 20 %)'}.\n`
        + `ხმები:\n${c.v.map(v => '  • ' + v + ((c.rows?.[v]?.length ?? 0) > 1 ? ` (ერთი ლოგიკა: ${c.rows[v].join(', ')})` : '')).join('\n')}\n\n`
        + 'ყველა მწკრივი ხმაა; მწკრივები, რომლებიც საერთო მდგომარეობის მოხსნის შემდეგაც ერთად ინთება, ერთ ხმად ითვლება (ერთი ლოგიკა, სხვადასხვა სახელი). '
        + (up ? '▽ = ნიშნები, რომლებიც გადაყიდულ / ჩამოსულ ზონაში ცხოვრობს.' : '△ = ნიშნები, რომლებიც ძლიერ / გადაჭიმულ ზონაში ცხოვრობს (გარღვევა, RS, მაღალი RSI) — არა აუცილებლად მწვერვალი.')
        + '\nაღწერაა: დამოუკიდებელი ლოგიკების ერთ აზრამდე მისვლა, არა ყიდვის / გაყიდვის სიგნალი. რუკა: research_out/convergence_v1/MAP.md'
        + '\nZONE_CV_V1 (900 სხვა აქცია, 2022-26): ▽+△ ზონიდან გასვლის ბარზე ცრუ გასვლის ნიშანი არ არის (+0.87, მედიანა −3.9), 3+ ორმხრივი ბარი დაგროვებაში ზემოთ გასვლას არ აძლიერებს (მედიანა −2.3) — '
        + 'ორმხრივი ბარები უფრო მეტ რყევას (კუდებს) ნიშნავს, არა მიმართულებას. ▽ / △ ბალანსი ზონაში = ფასის მდებარეობა დიაპაზონში, არა პროგნოზი.'
    },
    chipCls: (s, b) => {
      const c = s.startsWith('▽') ? b?.cv_up : b?.cv_dn
      return s.startsWith('▽') ? (c?.tier === 2 ? 'bg-sky-800 text-sky-50 font-bold' : 'bg-sky-950 text-sky-200')
        : (c?.tier === 2 ? 'bg-amber-800 text-amber-50 font-bold' : 'bg-amber-950/70 text-amber-200/90')
    },
  },
  {
    // 🏛 TR (2026-11-08, user "rame universaluri gvinda wyckofffivit" → "ki, a gaakete"): symmetric Wyckoff trading range
    // (backend/tr_range.py). Chips = the bar's events (BC/SC anchor, AR, ST(B)/UT(B), SPRING, UT, LPS, LPSY, ATTACK, CEIL/FLOOR,
    // SOS→RA/A · SOW→D/RD); otherwise the state: ↑ after rise / ↓ after fall / → flat + the third (L/M/U), ~ = climax-less base.
    // Causal: the name appears only on the exit bar. Display only, unmeasured.
    key: 'tr',
    label: '🏛 TR',
    // 2026-11-23 (user "minda vicode romeli tipis Wyckoff akumulacia an distribuciaa" → "gaakete"): the state chip leads with the
    // Wyckoff phase letter (tr_phase A-E); after the exit the E bars show the confirmed type (tr_type). Tooltip: phase + type.
    getSigs: (b) => b.tr_ev?.length ? b.tr_ev
      : b.tr_dir ? [`${b.tr_phase ? b.tr_phase + ' ' : ''}${b.tr_kind === 'DRIFT' ? '~' : ''}${b.tr_dir === 'UP' ? '↑' : b.tr_dir === 'DOWN' ? '↓' : '→'}${b.tr_pos}`]
      : b.tr_phase === 'E' && b.tr_type ? [`E ${b.tr_type}`]
      : b.tr_wait ? [`${b.tr_wait}…`] : [],
    sigTitle: (s, b) => {
      const ctx = b?.tr_dir === 'UP' ? 'ზრდის შემდეგ — RA (ხელახალი აკუმულაცია) ან D (დისტრიბუცია)'
        : b?.tr_dir === 'DOWN' ? 'ვარდნის შემდეგ — A (აკუმულაცია) ან RD (ხელახალი დისტრიბუცია)' : b?.tr_dir === 'FLAT' ? 'გვერდითი ბაზა' : ''
      const box = b?.tr_lo != null ? `\nდიაპაზონი $${b.tr_lo} – $${b.tr_hi}${b.tr_ceil ? ` · ჭერი (შეხებები) $${b.tr_ceil}` : ''}${b.tr_floor ? ` · ძირი (შეხებები) $${b.tr_floor}` : ''} · ${b.tr_age} ბარი · ${b.tr_kind === 'DRIFT' ? 'უკლიმაქსო ბაზა' : 'ახტომის / კლიმაქსის შემდეგ'}` : ''
      const EV = { BC: 'BC / ახტომა — ძლიერი მოძრაობა ზემოთ (≥ 3 ATR), დიაპაზონი AR-ს ელოდება', SC: 'SC — ძლიერი ვარდნა (≥ 3 ATR), დიაპაზონი AR-ს ელოდება',
        AR: 'AR — პირველი უკუსვლა დადასტურდა, დიაპაზონი გაიხსნა', 'ST(B)': 'ST(B) — B ფაზა: ძირი დაბლა გაიწია (ტესტი)', 'UT(B)': 'UT(B) — B ფაზა: ჭერი მაღლა გაიწია',
        SPRING: 'SPRING — ძირის ქვემოთ ჩასვლა და ≤ 3 ბარში უკან დაბრუნება', UT: 'UT — ჭერის ზემოთ გასვლა და უკან დაბრუნება',
        LPS: 'LPS — ძირი წინაზე მაღლა (ქვედა ნახევარში)', LPSY: 'LPSY — მწვერვალი წინაზე დაბლა (ზედა ნახევარში)',
        'ATTACK↑': 'ATTACK↑ — ძლიერი ახტომა, მაგრამ დახურვა დიაპაზონშია (ჭერის შეტევა)', 'ATTACK↓': 'ATTACK↓ — ძლიერი ვარდნა, დახურვა დიაპაზონში' }
      const ev = s.startsWith('SOS→') ? `SOS — გასვლა ზემოთ → ${s.slice(4)} (სახელი ჩნდება მხოლოდ გასვლისას)` : s.startsWith('SOW→') ? `SOW — გასვლა ქვემოთ → ${s.slice(4)}`
        : s.startsWith('CEIL') ? `${s} — ≥ 3 მწვერვალი ერთ დონეზე = ნამდვილი ჭერი` : s.startsWith('FLOOR') ? `${s} — ≥ 3 ძირი ერთ დონეზე = ნამდვილი ძირი`
        : EV[s] || (b?.tr_wait ? `${b.tr_wait} ნანახია, AR ჯერ არ არის` : `ფასი დიაპაზონის ${b?.tr_pos === 'L' ? 'ქვედა' : b?.tr_pos === 'U' ? 'ზედა' : 'შუა'} მესამედში`)
      const r = b?._trAr, f2 = (x) => `$${x >= 10 ? x.toFixed(2) : x.toFixed(3)}`, pc = (x) => `+${((x / r.lo - 1) * 100).toFixed(1)} %`
      const arx = !r ? '' : r.got != null
        ? `\nAR: ${f2(r.lo)} → ${f2(r.got)} = ${pc(r.got)} · ${r.gotAtr.toFixed(1)} ATR (20 წლის მედიანა 2.8 ATR)`
        : `\nმოსალოდნელი AR (SC ძირი ${f2(r.lo)} + 2.8 ATR) ≈ ${f2(r.med)} (${pc(r.med)}) · ტიპური ზოლი ${f2(r.p25)} – ${f2(r.p75)} (2.2 – 3.7 ATR)` +
          `\n20 წელი 1D, 206,680 SC: AR მედიანა 2.8 ATR ≈ 12.5 % (p25 7 % · p75 22 %), ძირიდან მწვერვალამდე ~4 ბარი. აღწერაა, ყიდვის სიგნალი არ არის.`
      const PH = { A: 'A — გაჩერება (კლიმაქსი → AR)', B: 'B — მიზეზის აგება (დიაპაზონში)', C: 'C — ტესტი (Spring / UT = ხაფანგი, LPS / LPSY = ხაფანგის გარეშე)',
        D: 'D — ძალა / სისუსტე (მოპირდაპირე მესამედი ან SOS / SOW)', E: 'E — ტრენდი ძველი დიაპაზონის გარეთ' }
      const TY = { A: 'აკუმულაცია', RA: 'რეაკუმულაცია', D: 'განაწილება', RD: 'რედისტრიბუცია', 'A/RD': 'აკუმულაცია ან რედისტრიბუცია', 'RA/D': 'რეაკუმულაცია ან განაწილება',
        BASE: 'ბაზა', 'BASE↑': 'ბაზა → ზემოთ', 'BASE↓': 'ბაზა → ქვემოთ' }
      const ty = b?.tr_type || ''; const tyName = ty.replace(/(#1|#2|✗|\?)/g, '')
      const tyTxt = !ty ? '' : `\nტიპი ${ty} — ${TY[tyName] || tyName}${ty.includes('#1') ? ' · სქემა #1, ხაფანგით (Spring / UTAD)' : ty.includes('#2') ? ' · სქემა #2, ხაფანგის გარეშე' : ''}` +
        `${ty.includes('✗') ? ' · ✗ ტესტი საპირისპირო მხარეს მიუთითებდა' : ''}${ty.endsWith('?') ? ' · ჰიპოთეზაა, დადასტურდება გასვლისას' : ' · დადასტურებული (გასვლის ბარიდან)'}`
      const phTxt = b?.tr_phase ? `\nფაზა ${PH[b.tr_phase] || b.tr_phase}${tyTxt}` : ''
      return `🏛 TR — ${ev}${arx}${phTxt}${ctx ? '\n' + ctx : ''}${box}\nWyckoff-ის სიმეტრიული დიაპაზონი (backend/tr_range.py) — აღწერაა. 20 წლის ტესტი (TR_SPRING_V1 0/3): SPRING ≈ ჩვეულებრივი\nჩამოსვლა / Zone-Retest (+0.2, მედიანა −1.7), ↑ vs ↓ კონტექსტი მხოლოდ 2013-იდან; SOS (გასვლა ზემოთ) −0.3 / −0.2, SOW +0.3 / +0.1. CSV: TR*.`
    },
    chipCls: (s) => /^(SPRING|ST\(B\)|LPS$|ATTACK↑|FLOOR|SOS)/.test(s) ? (s.startsWith('SOS') || s === 'SPRING' ? 'bg-sky-800 text-sky-50 font-bold' : 'bg-sky-950 text-sky-300')
      : /^(UT|LPSY|ATTACK↓|CEIL|SOW)/.test(s) ? (s.startsWith('SOW') || s === 'UT' ? 'bg-orange-900 text-orange-100 font-bold' : 'bg-orange-950/70 text-orange-300')
      : /^(BC|SC|AR)/.test(s) ? 'bg-slate-700 text-slate-100' : 'bg-slate-800 text-slate-400',
  },
  {
    // 🏛 ფაზა·ტიპი (2026-11-23, user "daamate superchartshi axali zoli tu sad weria. istoriashic minda rom chandes tableshi"): its own
    // row for the Wyckoff phase + type of backend/tr_range.py, on EVERY bar of a range (the 🏛 TR row shows events first, so the type
    // was hidden on event bars). Chip 1 = what was known ON that bar (causal: phase A-E + type, '?' = hypothesis until the exit).
    // ONLY what is known at the bar's close — no hindsight (user 2026-11-23: "marto mainteresebs rac baris daxurvisas aris
    // wnobili. momavlit Secvlili istoria ar mchirdeba"; the '→X' tr_final chip was removed). Display only, unmeasured.
    key: 'trty',
    label: '🏛 ფაზა·ტიპი',
    getSigs: (b) => (b.tr_phase ? [`${b.tr_phase}${b.tr_type ? ' ' + b.tr_type : ''}`] : []),
    sigTitle: (s, b) => {
      const TY = { A: 'აკუმულაცია', RA: 'რეაკუმულაცია', D: 'განაწილება', RD: 'რედისტრიბუცია', 'A/RD': 'აკუმულაცია ან რედისტრიბუცია',
        'RA/D': 'რეაკუმულაცია ან განაწილება', BASE: 'ბაზა', 'BASE↑': 'ბაზა → ზემოთ', 'BASE↓': 'ბაზა → ქვემოთ' }
      const PH = { A: 'A — გაჩერება (კლიმაქსი → AR)', B: 'B — მიზეზის აგება', C: 'C — ტესტი (Spring / UT = ხაფანგი, LPS / LPSY = ხაფანგის გარეშე)',
        D: 'D — ძალა / სისუსტე (მოპირდაპირე მესამედი ან გასვლა)', E: 'E — ტრენდი ძველი დიაპაზონის გარეთ' }
      const desc = (ty) => { const n = ty.replace(/(#1|#2|✗|\?)/g, ''); return `${ty} — ${TY[n] || n}${ty.includes('#1') ? ' · სქემა #1, ხაფანგით (Spring / UTAD)' : ty.includes('#2') ? ' · სქემა #2, ხაფანგის გარეშე' : ''}${ty.includes('✗') ? ' · ✗ ტესტი საპირისპირო მხარეს მიუთითებდა' : ''}` }
      const live = b?.tr_type ? `\nტიპი ${desc(b.tr_type)}${b.tr_type.endsWith('?') ? ' · ჰიპოთეზაა, დადასტურდება გასვლისას' : ' · დადასტურებული (გასვლის ბარიდან)'}` : '\nტიპი ჯერ არ არის (AR-ს ელოდება)'
      return `🏛 ფაზა ${PH[b?.tr_phase] || b?.tr_phase}${live}\nრაც ამ ბარზე იყო ცნობილი (კაუზალური). წესები: ზრდის შემდეგ RA / D, ვარდნის შემდეგ A / RD; ` +
        'C-ის ტესტი ირჩევს #1 (Spring / UT) ან #2 (LPS / LPSY). აღწერაა, გაუზომავი. CSV: TR_PHASE · TR_TYPE.'
    },
    chipCls: (s) => {
      const t = s.replace(/^[A-E] /, '')
      const acc = /^(A|RA|BASE↑)(#|✗|\?|$)/.test(t) && !t.startsWith('A/RD'), dist = /^(D|RD|BASE↓)(#|✗|\?|$)/.test(t) || false
      if (!t || t.endsWith('?') || t === s) return 'bg-slate-800 text-slate-400'
      return acc ? 'bg-sky-900 text-sky-100 font-bold' : dist ? 'bg-orange-900 text-orange-100 font-bold' : 'bg-slate-700 text-slate-200'
    },
  },
  {
    // 📈 E1 (EARN_E123_V1, 2026-10-29, user: "E1 chamatebi superchart-shi rogorc rigi") — earnings reaction drift, sealed
    // SUPPORTED (+1.46 pp, 11/11 years; HOLDOUT +0.41). ER = any other earnings reaction day (context). Display only.
    key: 'e1',
    label: '📈E1',
    getSigs: (b) => b.e1 ?? [],
    sigTitle: (s, b) => E1_TITLE(s, b),
    chipCls: (s) => (s === 'E1' ? 'bg-emerald-600 text-emerald-50 font-bold' : 'bg-slate-800 text-slate-400'),
  },
  {
    // 🧭 WHAT WORKS (2026-11-29, user "ki, gaakete Superchart-ze erti strikoni"): the three things that survived two days of
    // sealed tests, on one line — 📏 managed-SPY weight (VOLTGT_SPY_V1 H2 ✅, b.vt_w from backend/spy_regime.py), 🧊 Coil-Floor
    // with the SPY regime (COILFLOOR_AGE_V1 H2 ✅, b.edges + b.spy_up), 📈 E1 earnings reaction (E1 replicated 2004-26; does NOT
    // beat SPY as an account). Display only, values known at the bar's close.
    key: 'works',
    label: '🧭',
    getSigs: (b) => {
      const out = []
      if (b.vt_w != null) out.push(`📏${Math.round(b.vt_w * 100)}`)
      if ((b.edges ?? []).includes('🧊CF')) out.push(b.spy_up === false ? '🧊↓' : '🧊↑')
      if ((b.e1 ?? []).includes('E1')) out.push('📈E1')
      return out
    },
    sigTitle: (s, b) => s.startsWith('📏')
      ? `📏 მართული SPY-ის წილი ამ დახურვის შემდეგ: ${s.slice(2)} % = min(1, 16 % / SPY-ის 20-დღის ვოლატილობა). დაბალი წილი = ბაზარი ვოლატილურია, რისკი მაღალია. `
        + `VOLTGT_SPY_V1: ვარდნა ~14 pp-ით ნაკლები 2004-21-ში (2008 −22 % vs −37 %). ეს ბაზისია, სიგნალი არა.`
      : s === '🧊↑' ? '🧊 Coil-Floor ზევით ბაზარში (SPY > EMA200) — აქ Coil-Floor ბაზარს ჯობდა (+0.75 / +0.76, 20 დღე; COILFLOOR_AGE_V1 H2).'
      : s === '🧊↓' ? '🧊 Coil-Floor ქვევით ბაზარში (SPY ≤ EMA200) — აქ ≈ ბაზარი (+0.01 / −0.09). მხოლოდ მინიშნება.'
      : `📈 E1 — მოგების ანგარიშზე რეაქცია ${b?.e1_ar != null ? b.e1_ar.toFixed(2) + ' ' : ''}ATR SPY-ზე მეტი (≥ 2.95). საშუალო აქციას ჯობია (+0.9..+1.5, 2004-26), `
        + 'მაგრამ მარჯვენა კუდით (მედიანა უარყოფითი) და ანგარიშად SPY-ს (დივიდენდებით) ვერ ჯობია.',
    chipCls: (s, b) => s.startsWith('📏')
      ? ((b?.vt_w ?? 1) >= 0.9 ? 'bg-slate-800/80 text-slate-400' : (b?.vt_w ?? 1) >= 0.6 ? 'bg-slate-800 text-amber-200' : 'bg-slate-800 text-rose-300')
      : s === '🧊↑' ? 'bg-emerald-900 text-emerald-200 ring-1 ring-emerald-500/50'
      : s === '🧊↓' ? 'bg-stone-800 text-stone-300'
      : 'bg-emerald-600 text-emerald-50 font-bold',
  },
  {
    // ── the Studio pattern-builder's remaining bar-code lines (user 2026-11-01: "superchartze es monacemebi tableshi
    // ar gvaqvs?") — suffix, gap/range and line5 were searchable in Studio's exact-bar slots but never printed per bar.
    // Same fields Studio matches on: composite_full_suffix (studio DB), bar_gap_range and bar_line5 (/api/bar_signals).
    // Display only — the codes are candle descriptors, not measured signals.
    key: 'sfx',
    label: 'SFX',
    getSigs: (b) => { const v = b.composite_full_suffix || b.full_suffix; return v ? [String(v)] : [] },
    sigTitle: (s) => `suffix ${s} — the bar's full suffix code (Studio "suffix" slot)`,
    chipCls: () => 'bg-slate-800/80 text-slate-300',
  },
  {
    key: 'gaprng',
    label: 'G/R',
    getSigs: (b) => (b.bar_gap_range ? [String(b.bar_gap_range)] : []),
    sigTitle: (s) => `gap/range ${s} — Studio "gap/rng" slot (bar_gap_range: gap class G1-G3 from the previous close, `
      + `then the range class). The ⚛ row's gG3 is the corrected large-gap class.`,
    chipCls: (s) => /^G3/.test(s) ? 'bg-amber-900/70 text-amber-200' : /^G[12]/.test(s) ? 'bg-slate-700 text-slate-200'
      : 'bg-slate-800/80 text-slate-400',
  },
  {
    key: 'line5',
    label: 'L5',
    getSigs: (b) => (b.bar_line5 ? [String(b.bar_line5)] : []),
    sigTitle: (s) => `line5 ${s} — the TZ script's 5th label line (Studio "l5" slot, bar_line5)`,
    chipCls: () => 'bg-slate-800/80 text-slate-300',
  },
  {
    // ── ▭ body + wick shape, straight from bar_body_wick ──────────────────────
    // The TZ script's third label line, which the table has never shown. Already
    // served by /api/bar_signals — no engine, no column, no backfill: the data was
    // here and only the display was missing, the same gap the ⚛ row had.
    //
    // Two letters doing two jobs, and the second is the load-bearing one:
    //   body   X expanded (≥1.5× the previous body) · S normal · M minimal (≤0.5×)
    //   wick   TB upper wick ≥50% of range · BB lower ≥50% · J doji (body ≤20%)
    //          F both wicks under 30% — a flat bar that went nowhere at either end
    //
    // BB is the "hammer" this session measured: on the reserved 2024-26 window it
    // returned +2.09% under path simulation against +1.08% for random entries at the
    // same rate — and it BEAT the two-bar Wick-Flip pair (+1.47%) that contains it.
    // The pair discards 97% of BB's trades for a worse median, so the single letter
    // is the one worth watching.
    key: 'bodywick',
    label: '▭',
    getSigs: (b) => (b.bar_body_wick ? [b.bar_body_wick] : []),
    sigTitle: (s) => {
      const body = s.startsWith('X') ? 'X — body expanded, at least 1.5× the previous bar\'s'
                 : s.startsWith('M') ? 'M — body minimal, at most half the previous bar\'s'
                 : s.startsWith('S') ? 'S — body normal, between those'
                 : ''
      const w = s.replace(/^[XSM]/, '')
      const wick = w === 'TB' ? 'TB — upper wick is at least half the bar\'s range: highs rejected'
                 : w === 'BB' ? 'BB — lower wick is at least half the range: lows rejected. This is the hammer; measured on 2024-26 it beat the two-bar Wick-Flip pair that contains it.'
                 : w === 'J'  ? 'J — doji: body at most 20% of range, so both ends are wick by construction'
                 : w === 'F'  ? 'F — flat: both wicks under 30% of range, the bar went nowhere at either end'
                 : w ? w : 'no dominant wick shape'
      return `${body}${body && wick ? ' · ' : ''}${wick}`
    },
    chipCls: (s) => {
      const w = s.replace(/^[XSM]/, '')
      if (w === 'BB') return 'bg-teal-900 text-teal-300 font-semibold'
      if (w === 'TB') return 'bg-orange-900 text-orange-300 font-semibold'
      if (w === 'J')  return 'bg-slate-800 text-slate-300'
      if (w === 'F')  return 'bg-slate-900 text-slate-500'
      return 'bg-slate-900 text-slate-400'
    },
  },
  {
    // ── ⟂ CISD — change in state of delivery ──────────────────────────────────
    // Split by ORIGIN, because the merged column hid the whole effect. A +CISD born
    // from a structure break and one born from a level completion are different
    // events; sig_cisd_cplus sums them and dilutes the first with the second.
    //
    //   +S   structure break        7,040 fires · median fwd5 +0.650% vs +0.202%
    //   −S   its mirror            12,334 fires · +0.200% — flat, and that matters:
    //                              an artefact would move both ends, not one
    //   seq  ++--                     258 fires · +0.012% · 2/6 years — nothing
    //   mpm  -+-                    5,850 fires · +0.239% · 5/6 — near baseline
    //
    // Every one of these was zero or wrong until 260815: the engine seeded its market
    // structure from 0.0, so `low < bottomPrice` meant `low < 0` and the entire +CISD
    // structural path was dead code. On the reserved 2024-26 window the recovered half
    // scores +0.80% against a +0.25% baseline, 3/3 years. WATCH, not BUILD — the bar
    // is +1pp and this is +0.55.
    key: 'cisd',
    label: '⟂',
    getSigs: (b) => {
      const p = []
      if (b.sig_cisd_plus_struct)  p.push('+S')
      if (b.sig_cisd_minus_struct) p.push('−S')
      if (b.sig_cisd_seq)          p.push('seq')
      if (b.sig_cisd_mpm)          p.push('mpm')
      return p
    },
    sigTitle: (s) =>
      s === '+S'  ? '+CISD from a STRUCTURE BREAK — the half that carries the effect. 7,040 fires on sp500 1D, median 5-bar forward +0.650% against a +0.202% baseline, 5/6 years. Replicated on a reserved 2024-26 window at +0.80% vs +0.25%. WATCH, not a build: +0.55pp against a +1pp bar.'
    : s === '−S'  ? '−CISD from a structure break — the mirror, and it is FLAT (+0.200% vs a +0.202% baseline). That is the useful part: an artefact of the measurement would have moved both ends.'
    : s === 'seq' ? 'CISD_SEQ (++--) — unreachable before the 260815 engine fix, and now measurable at nothing: 258 fires, +0.012%, 2/6 years.'
    : s === 'mpm' ? 'CISD_MPM (-+-) — the engine has computed this since day one and the schema never kept it. 5,850 fires, +0.239%, 5/6 years — near baseline.'
    : undefined,
    chipCls: (s) =>
      s === '+S'  ? 'bg-emerald-900 text-emerald-300 font-bold'
    : s === '−S'  ? 'bg-slate-800 text-slate-400'
    : 'bg-slate-900 text-slate-500',
  },
  {
    // ⚛ PHYSICS (2026-08-14) — the 260814 Pine fields, one row directly under L.
    //
    // The chart strip and this row show the SAME set, because two surfaces with two ideas of
    // "what counts as a physics signal" would disagree the first time a threshold moved. What
    // is in it was measured over 8.7M sp500 bars rather than chosen by eye:
    //
    //   S3 resonance 57.1% · K1 stretch 45.6% · E2/★ 32.5% · RA 24.9% · M2 19.6%
    //   AD 6.8% · gap G3 3.7% · K2 3.6% · E★ 2.5% · Wyckoff events 1.9%
    //
    // R, E and M are three-way splits around a rolling median, so "not the middle" is two
    // thirds of every chart by construction — they were never extremes. S3 and K1 are regimes
    // that hold for weeks. Only the rare set plus RA is shown, because a row that marks every
    // bar marks nothing.
    key: 'phys',
    label: '⚛',
    // `mode` is injected at render from the ⚛ selector, so this row and the chart strip
    // stay one rule. 'all' prints the FULL per-bar state — what the Pine pane shows — and
    // is the honest answer to "why is my bar empty": nothing was missing, the row was
    // filtered. The DB carries every field on every bar.
    getSigs: (b, prev, mode = 'rare') => {
      const all = mode === 'all'
      if (all) {
        // 'all' = fixed lines, one type per line, so the same field sits on the same line in every
        // column (user 2026-10-09): R·regime · M · E · K · C · H. A missing field keeps its line as an
        // invisible placeholder (PHYS_GAP + slot). The events that only SOMETIMES fire — AD ★, the
        // Wyckoff marks, an S transition, the true-gap class — go underneath, after the six lines.
        const slot = (v, k) => v || PHYS_GAP + k
        const p = [
          slot(b.phys_r ? b.phys_r + (b.phys_regime ? '·' + b.phys_regime : '') : '', 'r'),
          slot(b.phys_m, 'm'), slot(b.phys_e, 'e'), slot(b.phys_k, 'k'), slot(b.phys_c, 'c'), slot(b.phys_h, 'h'),
        ]
        if (b.phys_ad) p.push(b.phys_ad)
        if (['SPRING', 'SPRING★', 'UTAD', 'SOS★'].includes(b.phys_wyc)) p.push(b.phys_wyc)
        if (b.phys_s && (!prev || b.phys_s !== prev.phys_s)) p.push(b.phys_s)
        if (b.phys_gap_true) p.push('g' + b.phys_gap_true)
        return p
      }
      const p = []
      if ((b.phys_e || '').includes('★')) p.push(b.phys_e)
      if ((b.phys_k || '').startsWith('K2')) p.push(b.phys_k)
      if (b.phys_ad) p.push(b.phys_ad)
      if (b.phys_gap_true === 'G3') p.push('gG3')
      if (['SPRING', 'SPRING★', 'UTAD', 'SOS★'].includes(b.phys_wyc)) p.push(b.phys_wyc)
      if (b.phys_r === 'RA' && (mode === 'ra' || all)) {
        p.push('RA' + (b.phys_regime ? '·' + b.phys_regime : ''))
      }
      if (all) {
        // S is a regime that holds for weeks — printed on TRANSITION, not on every bar,
        // or it becomes a solid wall of identical chips that hides the events beside it
        if (b.phys_r && b.phys_r !== 'RA') p.push(b.phys_r + (b.phys_regime ? '·' + b.phys_regime : ''))
        if (b.phys_m) p.push(b.phys_m)
        if (b.phys_e && !b.phys_e.includes('★')) p.push(b.phys_e)
        if (b.phys_k && !b.phys_k.startsWith('K2')) p.push(b.phys_k)
        if (b.phys_c) p.push(b.phys_c)
        if (b.phys_h) p.push(b.phys_h)
        if (b.phys_s && (!prev || b.phys_s !== prev.phys_s)) p.push(b.phys_s)
        if (b.phys_gap_true && b.phys_gap_true !== 'G3') p.push('g' + b.phys_gap_true)
      }
      return p
    },
    sigTitle: (s, b) => {
      if (s.startsWith('RA')) return 'RA — absorbed effort: heavy volume, little displacement. The book\'s first confluence law. ·U/·D = close above/below EMA20.'
      if (s.startsWith('K2')) return 'K2 — past the elastic limit (|close−EMA20| ≥ 3 ATR). The plastic zone: the spring no longer pulls back. 3.6% of bars.'
      if (s.includes('★') && s.startsWith('E')) return 'E★ — a loaded compression released: range expanded beyond the ATR baseline after the spring was charged. 2.5% of bars.'
      if (s === 'gG3') return 'gG3 — a LARGE gap, measured from the empty-space edge. The stored bar_gap_range measures from the previous close and overstates on 49.5% of gaps (median 1.80×, never under), so this is the corrected class.'
      if (s.startsWith('★')) return 'AD-FRESH — Z1G/Z2G exhaustion followed by a T-flip low in the range. ★A = the exhaustion bar was absorbed (RA). ★★ = clustered.'
      if (s === 'SPRING' || s === 'SPRING★') return 'Wyckoff spring — undercut of 20-bar support reclaimed on rising volume in a down macro. ★ = the bar was absorbed.'
      if (s === 'UTAD') return 'Wyckoff UTAD — upthrust after distribution: 20-bar resistance exceeded then lost, in an up macro.'
      if (s === 'SOS★') return 'Wyckoff SOS — AD-fresh flip during a VIX spike in a down macro.'
      if (/^R[123AB]/.test(s)) return 'R — resistance to motion: where this bar\'s range sits against its own recent baseline. ·U/·D = above/below EMA20.'
      if (/^M[0-9]/.test(s)) return 'M — momentum class: displacement carried per unit of effort. M2 = heavy and fast (19.6% of bars).'
      if (/^E[0-9]/.test(s)) return 'E — stored energy: how far the range is compressed below its own baseline. E2 = loaded spring (32.5%).'
      if (/^K[013]/.test(s)) return 'K — extension from EMA20 in ATR. K1 = inside the elastic zone (45.6% of bars), K2 = past it.'
      if (/^C/.test(s)) return 'C — coulomb: distance to the nearest confirmed pivot, which is only known three bars after the pivot printed.'
      if (/^H/.test(s)) return 'H — entropy of the last 20 bars: how disordered the price path is.'
      if (/^S[0-9]/.test(s)) return 'S — resonance regime, printed only when it CHANGES. S3 holds for weeks (57.1% of bars), so marking every bar would say nothing.'
      if (/^g[A-Z0-9]/.test(s)) return 'Gap class measured from the empty-space edge, not the previous close.'
      return undefined
    },
    chipCls: (s) => {
      if (s.startsWith(PHYS_GAP))               return 'invisible'
      if (s.includes('★') && s.startsWith('E')) return 'bg-violet-900 text-violet-300 font-semibold'
      if (s.startsWith('K2'))                   return 'bg-red-900 text-red-300 font-bold'
      if (s === 'SPRING★' || s === 'SOS★')      return 'bg-lime-900 text-lime-300 font-bold'
      if (s === 'SPRING')                       return 'bg-lime-900 text-lime-400'
      if (s === 'UTAD')                         return 'bg-rose-900 text-rose-300 font-semibold'
      if (s === 'gG3')                          return 'bg-amber-900 text-amber-300'
      if (s.startsWith('★'))                    return 'bg-fuchsia-900 text-fuchsia-300 font-semibold'
      if (s.startsWith('RA'))                   return 'bg-sky-900 text-sky-300'
      if (s === 'M2')                           return 'bg-blue-950 text-blue-300'
      if (s === 'E2')                           return 'bg-amber-950 text-amber-400'
      if (s === 'S3U')                          return 'bg-emerald-950 text-emerald-400'
      if (s === 'S3D')                          return 'bg-rose-950 text-rose-400'
      // the full-state fields are context, not events: dimmer than everything above so a
      // real signal still stands out when every bar is filled
      if (/^[RMEKCHS]/.test(s))                 return 'bg-slate-900 text-slate-400'
      return 'bg-slate-800 text-slate-300'
    },
  },
  // F-row (F1–F11) retired from display — matches ULTRA (still computed backend-side).
  // FLY row folded into EDGE 2026-07-29 (user) — one row instead of two. The FLY chips keep
  // their purple palette so they stay instantly separable from the emerald edge codes.
  //   ✦-prefix = FLY-fresh: first FLY after a >=15-bar absence (validated 2026-07-19:
  //   +0.84%/PF1.13/+4.3σ/5-6yr, TRAIN & TEST both positive). Waiting for the SECOND
  //   appearance was tested and REJECTED (+0.10% — the move runs away between them).
  {
    // ✅ EDGE row (2026-07-20): validated Edge-board setup fires per bar, computed by the
    // SAME edge_replay masks the backtest uses (backtest == display). Codes:
    // CAP=T1-CapBounce QZC=QZ-Capit D+L1 G3 ⚡G3A=G3-Abs ATM/ATMR=Atomic(-R) SPR=Spring
    // Z11=Z11-T11 L43=L43-TRIPLE WSH=Washout H1B=1H-bottom ENG/EL46=Engulf ZRT=Zone-Retest
    // HB15=HighBase-15m RTB=RTB-Base P55 PAR=Parabola 🎯3/🎯4=Cluster
    key: 'edges',
    label: 'EDGE',
    getSigs: (b) => {
      const f = b.fly ?? []
      const fly = b.fly_fresh && f.length ? [`✦${f[0]}`, ...f.slice(1)] : f
      // BYY / SYY / NYY (2026-11-23, user): in-zone P89 follow-through ≤ 3 bars — backend/zone_p89_yy.py, own field b.zyy, display only
      // Kell cycle / QM / VCP (2026-12-25, user): named chart setups — backend/setup_marks.py, own field b.setup_marks, display only
      return [...fly, ...(b.edges ?? []), ...(b.zyy ?? []), ...(b.setup_marks ?? []).filter(k => !FOCUS_MARKS.has(k) && !BOX7_MARKS.has(k))]   // FLY leads whenever the bar has one
    },
    // ↺ (WEEKLY_CTX_V1 C, 2026-10-24): this setup ALREADY fired on the previous week's WEEKLY bar → the daily fire is
    // late: −0.67 pp vs other fires (VERIFY 2024-26, every year); the Brain sizes it ×0.8 (gate_wk_repeat).
    chipMark: (s, b) => (b?.edges_wrep ?? []).includes(s) ? '↺' : null,
    // its own colour (user 2026-10-24): orange is used by no other EDGE chip, so a late fire stands out at a glance
    chipMarkCls: 'bg-orange-600 text-orange-50 font-semibold ring-1 ring-orange-300 border-dashed border-orange-200',
    sigTitle: (s, b) => {
      if (SETUP_MARKS[s] && (b?.setup_marks ?? []).includes(s))
        return `${s} — ${SETUP_MARKS[s][1]}\n${b?.setup_marks_info?.[s] ?? ''}\nმხოლოდ აღნიშვნაა გრაფიკზე. ჩანს იმ ბარზე, რომლის დახურვაზეც შესრულდა, ${s.startsWith('POC') ? 'მაგრამ ბოლო დღის POC ღამის განახლებამდე წინასწარია და ნიშანი შეიძლება შეიცვალოს.' : 'და მერე აღარ იცვლება.'}`
      if (s === 'BYY')
        return `BYY — the in-zone P89 held and was taken out upward: close above the P89 bar's high within 3 bars, no low under its low. `
          + `${b?.zyy_info ?? ''}\nDisplay only, NOT a validated edge. 50 S&P names 2004-26 (survivor list, descriptive): 54 % of in-zone P89 get a BYY; `
          + `15 % of them are the zone's last P89 before an UP exit (3-5 % otherwise). Book60 from the BYY bar +2.4 % — no better than buying the P89 itself; `
          + `the difference is already in the price by then.`
      if (s === 'NYY')
        return `NYY — neither: within 3 bars of an in-zone P89 ONE bar both traded under the P89 bar's low and closed above its high `
          + `(outside bar = spring + reclaim in one bar; often a new P89 itself, so read the next chip: NYY→BYY / NYY→SYY). ${b?.zyy_info ?? ''}\n`
          + `Display only. Rare: 44 in 50 S&P names 2004-26 (~2 % of the chips); within 5 bars 18 → BYY, 2 → SYY, 22 nothing. Too few to judge.`
      if (s === 'SYY')
        return `SYY — the in-zone P89 failed: a close back under the P89 bar's low within 3 bars. ${b?.zyy_info ?? ''}\n`
          + `Display only, NOT a short. 50 S&P names 2004-26 (descriptive): 23 % of in-zone P89; 39 % of them are the last P89 before a DOWN zone exit `
          + `(6 % for BYY) — but a LONG bought after the SYY made +3.4 % (Book60): mostly a shakeout. Short side tested: no edge (SECTOR_ETF_SHORT_V1, SHORT_BOOK_V1).`
      // 🧊CF × SPY regime (2026-11-28, user "ki, gaakete 1 da 2"; COILFLOOR_AGE_V1 H2 SUPPORTED, forward CF_REGIME_FWD_V1)
      if (s === '🧊CF' && b?.spy_up === false && !(b?.edges_wrep ?? []).includes(s))
        return '🧊 Coil-Floor — ბაზარი ქვევითაა (SPY < EMA200). ასეთ დღეებში Coil-Floor ≈ ბაზარი: 20 დღეში +0.01 / −0.09 '
          + '(2004-12 / 2013-21), ზევით ბაზარში +0.75 / +0.76. სხვაობა +0.78, დალუქული ტესტი COILFLOOR_AGE_V1 (SUPPORTED, ზღვარი თხელი — '
          + 'ცოტა დათვური ეპიზოდი). მხოლოდ მინიშნება; Brain-ის წესი არ შეცვლილა. Forward-შემოწმება 2029-01.'
      if (s === '🧊CF' && b?.spy_up === true && !(b?.edges_wrep ?? []).includes(s))
        return '🧊 Coil-Floor — ბაზარი ზევითაა (SPY > EMA200): აქ Coil-Floor ბაზარს ჯობდა +0.75 / +0.76 (20 დღე, 2004-12 / 2013-21; '
          + 'ქვევით ბაზარში ≈ 0). COILFLOOR_AGE_V1 H2 SUPPORTED.'
      if ((b?.edges_wrep ?? []).includes(s))
        return `↺ ${s} already fired on LAST WEEK's weekly bar — this daily fire comes late: −0.67 pp vs other fires (WEEKLY_CTX_V1, 2024-26, every year). The Brain sizes it ×0.8.`
      if (s.startsWith('✦'))
        return '✦ FLY-fresh — first FLY after ≥15 bars of silence: +0.84%/PF1.13/+4.3σ, 5-6yr, TRAIN & TEST positive. (2nd-appearance waiting tested: edge gone — act on the first.)'
      if (s.startsWith('FLY')) return `FLY signal: ${s}`
      if (s.endsWith('🔇'))
        return ('🔇 L43-TRIPLE on a QUIET 1H tape — max(1h volume)/avg over the trailing 10 '
              + 'sessions under 4×. The validated tier: +2.72 → +3.43, win 57.0 → 59.5, '
              + 'pf 1.88 → 2.08, 6/6 years, worst year +0.9 → +0.1, DSR 1.000 against 20 '
              + 'trials. Found by inverting a spike hunt: a LOUD tape lifts the odds of a '
              + '+40% day 9.4× and still loses money (−1.65 median at ≥10×), because a '
              + 'volume event predicts volatility, not direction. Quiet helped 10 of 10 '
              + 'setups; only this one also survived deflation.')
      return (b?.rev_buy && b?.mtf_echo !== false && ['QZC', 'D+L1', 'RTB', 'RTB🟡', 'P55'].includes(s))
        ? `EDGE🟢 premium combo: ${s} + same-bar 🟢REV (validated 2026-07-20 — QZC +2.69% med+ · D+L1 +3.46% TRAIN+ · RTB +2.04% 6/6yr · P55 +1.89%)`
        : `Edge-board setup fired on this bar: ${s} (edge_replay mask — identical to the backtest)`
    },
    chipCls: (s, b) => SETUP_MARKS[s]
      ? (SETUP_MARKS[s][0] > 0 ? 'bg-cyan-950 text-cyan-200' : SETUP_MARKS[s][0] < 0 ? 'bg-rose-950 text-rose-200' : 'bg-amber-950 text-amber-200')
      : s === 'BYY'
      ? 'bg-sky-900 text-sky-200 ring-1 ring-sky-500/50'
      : s === 'NYY'
      ? 'bg-stone-800 text-amber-200 ring-1 ring-amber-400/40'
      : s === 'SYY'
      ? 'bg-rose-950 text-rose-200 ring-1 ring-rose-500/40'
      : s.startsWith('✦')
      ? 'bg-purple-600 text-purple-50 font-bold ring-1 ring-purple-300'
      : s.startsWith('FLY')
      ? 'bg-purple-900 text-purple-200'
      : (b?.rev_buy && b?.mtf_echo !== false && ['QZC', 'D+L1', 'RTB', 'RTB🟡', 'P55'].includes(s))
      ? 'bg-amber-600 text-amber-50 font-bold ring-1 ring-amber-300'
      : s.startsWith('🎯')
      ? 'bg-emerald-600 text-emerald-50 font-bold ring-1 ring-emerald-300'
      // 🧊CF on an SPY down-regime day (COILFLOOR_AGE_V1 H2): muted grey — Coil-Floor ≈ market there
      : (s === '🧊CF' && b?.spy_up === false)
      ? 'bg-stone-800 text-stone-300 ring-1 ring-stone-500/40'
      // 🔇 quiet-tape qualifier (2026-07-30) — the SAME chip at a brighter tier, not a second
      // chip: L43🔇 is a strict subset of L43, so a separate entry would only repeat it. The
      // quiet variant is the validated one (+2.72→+3.43, pf 1.88→2.08, 6/6yr, worst +0.9→+0.1,
      // DSR 1.000 vs 20 trials), so it earns the brighter treatment.
      : s.endsWith('🔇')
      ? 'bg-teal-500 text-teal-950 font-bold ring-2 ring-teal-200'
      : 'bg-emerald-900 text-emerald-200 ring-1 ring-emerald-500/50 font-semibold',
  },
  {
    // F·P (2026-12-27, user "es signalebi davamatot sachoki appshi ert xazshi"): the two TradingView scripts in one row, same colours as there.
    // Focus 1 2 3 4 ↺ (yellow ↑ / pink ↓), Pullback P1 P2 P3 (teal ↑ / orange ↓). backend/step_row.py, 1D / 1W / 4H / 1H, display only.
    key: 'steprow',
    label: 'F·P',
    getSigs: (b) => (b.step_row ?? []).map(([n, side]) => n + (side > 0 ? '↑' : '↓')),
    sigTitle: (s, b) => {
      const [n, , info] = (b?.step_row ?? []).find(([k, side]) => k + (side > 0 ? '↑' : '↓') === s) ?? []
      const down = s.endsWith('↓')
      return n ? `${STEP_NAME[n] ? SETUP_MARKS[STEP_NAME[n][down ? 1 : 0]][1] : STEP_ROW[n] + (down ? ' — შებრუნებული, ვარდნის მხარე' : '')}\n${info}\nმხოლოდ ადგილის აღნიშვნაა, სიგნალი არ არის. ჩანს იმ ბარზე, რომლის დახურვაზეც შესრულდა.` : ''
    },
    chipCls: (s) => 'font-bold ' + (s[0] === 'P'
      ? (s.endsWith('↑') ? 'bg-teal-950 text-teal-200' : 'bg-orange-950 text-orange-200')
      : (s.endsWith('↑') ? 'bg-yellow-950 text-yellow-200' : 'bg-rose-950 text-rose-100')),
  },
  {
    // BOX7 (2026-12-28, user "esec davamatot superchartze"): the narrow weekly zone in its own row, 1W and 1D (last session of the week). Display only.
    key: 'box7row',
    label: 'BOX7',
    getSigs: (b) => [box7Out(b), box7Mark(b)].filter(Boolean),
    sigTitle: (s, b) => {
      if (BOX7_OUT_RULE[s]) {
        const [, l, h] = b?.box7_out ?? []
        return `${BOX7_OUT_RULE[s]}${l == null ? '' : `\nზონა ${l.toFixed(2)}–${h.toFixed(2)}`}\nმხოლოდ ადგილის აღნიშვნაა, სიგნალი არ არის. ჩანს იმ დღის დახურვაზე.`
      }
      const [lo, hi, w] = b?.box7 ?? []
      if (lo == null) return ''
      const rule = SETUP_MARKS[s]?.[1] ?? `ფასი ისევ BOX7 ზონაშია, უკვე ${w} კვირა`
      return `${rule}\nზონა ${lo.toFixed(2)}–${hi.toFixed(2)} (${Math.round(100 * (hi / lo - 1))} % სიგანე), ${w} კვირა\nმხოლოდ ადგილის აღნიშვნაა, სიგნალი არ არის. ჩანს 1W-ზე და 1D-ზე (კვირის ბოლო დღეს).`
    },
    chipCls: (s) => 'font-bold ' + (s === 'BOX↑' || s === 'B↑' ? 'bg-cyan-950 text-cyan-200' : s === 'BOX↓' || s === 'B↓' ? 'bg-rose-950 text-rose-200' : 'bg-amber-950 text-amber-200'),
  },
  {
    // DBOX7 (2026-12-28, user "BOX7-is magvari 1D taimfreimzec"): seven daily bars in a narrow zone and the close out of it, 1D only. Display only.
    key: 'dbox7row',
    label: 'DBOX7',
    getSigs: (b) => b.dbox7 ? [dbox7Mark(b)] : [],
    sigTitle: (s, b) => {
      const [lo, hi, n] = b?.dbox7 ?? []
      if (lo == null) return ''
      const rule = DBOX7_RULE[s] ?? `ფასი ისევ DBOX7 ზონაშია, უკვე ${n} დღე`
      return `${rule}\nზონა ${lo.toFixed(2)}–${hi.toFixed(2)} (${(100 * (hi / lo - 1)).toFixed(1)} % სიგანე), ${n} დღე\nმხოლოდ ადგილის აღნიშვნაა, სიგნალი არ არის.`
    },
    chipCls: (s) => 'font-bold ' + (s === 'DBOX↑' ? 'bg-cyan-950 text-cyan-200' : s === 'DBOX↓' ? 'bg-rose-950 text-rose-200' : 'bg-sky-950 text-sky-200'),
  },
  {
    // 🎚 ROW SCORES A / B / C (2026-11-29, user: "sami score unda gavaketot axali A, B, C da yvela signali shesabamisi qulebit sheva"):
    // every row's tokens (+ 2/3/4-bar sequences inside a row) got frozen points from the stock's OWN raw outcome by year, 2004-21
    // only (research_out/row_score3, RESULT_RAW.md); score = Σ row votes. b.row_a/b/c + same-day decile b.row_ad/bd/cd from
    // backend/row_score.py (nightly lake N6.1). Liquid bars only. Display + forward test, not a Brain gate.
    key: 'rowscore',
    label: '🎚',
    getSigs: (b) => (b.row_a == null ? [] : [`A${b.row_a}`, `B${b.row_b}`, `C${b.row_c}`]),
    sigTitle: (s, b) => {
      const k = s[0]; const d = k === 'A' ? b?.row_ad : k === 'B' ? b?.row_bd : b?.row_cd
      const rule = k === 'A' ? 'A = ფასი 20 დღის შემდეგ (სტოპის გარეშე)' : k === 'B' ? 'B = −8 % სტოპი, 20 დღე' : 'C = +10 % მიზანი / −7 % სტოპი, 20 დღე'
      const res = k === 'A' ? '2022-26 (ნანახი): ზედა − ქვედა ათეული +2.31 % (20 დღე), 5/5 წელი'
        : k === 'B' ? '2022-26 (ნანახი): ზედა − ქვედა ათეული +0.90, 5/5 წელი (სუსტი 2023, 2025)'
        : '2022-26 (ნანახი): ზედა − ქვედა ათეული +0.65 (2023 ≈ 0)'
      // breakdown (analytics/n62_rowwhy.py, last 300 sessions): "row␟vote␟detail" items joined by "␞", largest |vote| first
      const why = k === 'A' ? b?.row_why_a : k === 'B' ? b?.row_why_b : b?.row_why_c
      const items = why ? why.split('\u241e').map(x => x.split('\u241f')) : []
      const plus = items.filter(x => Number(x[1]) > 0), minus = items.filter(x => Number(x[1]) < 0)
      const line = (x) => `  ${x[1]}  ${x[0]}${x[2] ? ' — ' + x[2] : ''}`
      const brk = items.length
        ? `\nრა აძლევს ქულას (${items.length >= 10 ? 'უდიდესი 10 რიგი' : 'ყველა რიგი'}):\n`
          + (plus.length ? plus.map(line).join('\n') + '\n' : '') + (minus.length ? minus.map(line).join('\n') + '\n' : '')
        : (b?.row_a != null ? '\n(დაშლა მხოლოდ ბოლო 300 სესიაზეა)\n' : '')
      // 2026-11-30 (user "A gaxade mtavari tooltip-shi"): A = the main score; B / C = auxiliary (weaker on 2024-26, corr with A 0.86-0.88;
      // an A+B+C mean was checked and is weaker than A alone: h20 +1.34 vs +1.43, Book60 +1.22 vs +1.31, 2022-26 seen)
      const head = k === 'A'
        ? `🎚 A-ქულა ${s.slice(1)} — მთავარი · დღის ათეული ${d ?? '—'}/10\n`
          + `დამხმარე: B ${b?.row_b ?? '—'} (${b?.row_bd ?? '—'}/10) · C ${b?.row_c ?? '—'} (${b?.row_cd ?? '—'}/10)\n`
        : `🎚 ${k}-ქულა ${s.slice(1)} — დამხმარე (მთავარია A ${b?.row_a ?? '—'}, ${b?.row_ad ?? '—'}/10) · დღის ათეული ${d ?? '—'}/10\n`
          + `${k} ბოლო წლებში სუსტია (Book60: ${k === 'B' ? '2024 −0.13, 2025 −0.57' : '2024 −0.47, 2025 −0.86'}); გადაწყვეტილებისთვის A-ს უყურე.\n`
      return `${head}${rule}.\n${brk}\n`
        + 'ყოველი რიგის ჩიპს (და რიგის შიგნით 2-4-ბარიან მიმდევრობას) აქვს ქულა −2…+2: რამდენ წელს ავიდა თავად აქცია მის შემდეგ (2004-21). ქულა = რიგების ხმების ჯამი.\n'
        + `${res}. აღწერითია; ახალ მონაცემზე დალუქული ტესტი ROW_SCORE_FWD_V1 მიდის (2026-12 → 2027-11, შედეგი 2028-01). Brain-ში არ შედის.`
    },
    chipCls: (s, b) => {
      const k = s[0]; const d = k === 'A' ? b?.row_ad : k === 'B' ? b?.row_bd : b?.row_cd
      const main = k === 'A'
      return d === 10 ? (main ? 'bg-emerald-800 text-emerald-100 font-bold' : 'bg-emerald-950 text-emerald-300')
        : d === 9 ? 'bg-emerald-950 text-emerald-300/90'
        : d === 1 ? (main ? 'bg-rose-950 text-rose-300 font-semibold' : 'bg-rose-950/70 text-rose-300/80')
        : d === 2 ? 'bg-rose-950/50 text-rose-300/70'
        : (main ? 'bg-slate-800 text-slate-300' : 'bg-slate-800/70 text-slate-400')
    },
  },
  {
    // 🧬 SEQ row (2026-07-20): frozen-OOS 2-4-bar robust-sequence completed on this bar
    // (same gate as the Ultra 🧬SEQ chip: OOS✓ tier · depth≥3 · OOS win≥55% · ps_med>0 (bright ≥60)).
    // 🏆 = DSR≥0.6 selection-proof (the only fully-trustable tier).
    key: 'seq',
    label: 'SEQ',
    getSigs: (b) => {
      const out = []
      if (b.seq34) out.push(`🧬${b.seq34.coarse ? '°' : ''}${(b.seq34.dsr ?? 0) >= 0.6 ? '🏆' : ''}${Math.round(b.seq34.win)}`)
      if (b.seq_ctx) out.push(`${b.seq_ctx.kind === 'tail' ? '🎲' : b.seq_ctx.dir === 'up' ? '⤴' : '⤵'}${Math.round(b.seq_ctx.up)}`)
      return out
    },
    sigTitle: (s, b) => s.startsWith('⤴') || s.startsWith('⤵') || s.startsWith('🎲')
      ? (b.seq_ctx ? `${b.seq_ctx.kind === 'tail' ? '🎲 TAIL-context — rarely continues but FAT when it does (parabola fuel): mean ' + (b.seq_ctx.mean > 0 ? '+' : '') + b.seq_ctx.mean + '% despite low up-rate.' : b.seq_ctx.dir === 'up' ? '⤴ BOOSTER' : '⤵ SUPPRESSOR'} context for ${b.seq_ctx.sig.toUpperCase()} [layer ${b.seq_ctx.layer ?? 'TZ'}]: sequence (ends on this bar) ${b.seq_ctx.seq} → historical fwd-20 up ${b.seq_ctx.up}% (signal baseline ${b.seq_ctx.base_up}%, lift ${b.seq_ctx.lift > 0 ? '+' : ''}${b.seq_ctx.lift}pp, n=${b.seq_ctx.n}, era-consistent)` : undefined)
      : b.seq34
      ? `🧬 ${b.seq34.depth}-bar ${b.seq34.coarse ? 'COARSE (no-L token) ' : 'exact '}frozen-OOS sequence: ${b.seq34.seq} — OOS win ${b.seq34.win}% · ps_med +${b.seq34.ps_med}%${(b.seq34.dsr ?? 0) >= 0.6 ? ' · 🏆 DSR≥0.6 selection-proof' : ''}`
      : undefined,
    chipCls: (s, b) => s.startsWith('🎲')
      ? 'bg-amber-700 text-amber-50 font-bold ring-1 ring-amber-300'
      : s.startsWith('⤴')
      ? ((b?.seq_ctx?.up ?? 0) >= 60
          ? 'bg-teal-400 text-teal-950 font-bold ring-2 ring-teal-100'
          : 'bg-teal-700 text-teal-50 font-bold ring-1 ring-teal-300')
      : s.startsWith('⤵')
      ? 'bg-rose-800 text-rose-100 font-bold ring-1 ring-rose-400'
      : (b?.seq34?.dsr ?? 0) >= 0.6
      ? 'bg-violet-600 text-violet-50 font-bold ring-1 ring-violet-300'
      : (b?.seq34?.win ?? 0) >= 60
        ? 'bg-violet-900 text-violet-200 ring-1 ring-violet-500/50 font-semibold'
        : 'bg-violet-950 text-violet-300/80',
  },
  {
    // ⇶ ENS row (2026-07-20c): ENSEMBLE consensus across ALL descriptor layers —
    // one verdict per layer (TZ/TZ+L/suffix/body/gap/line5/volume), majority + 
    // |lift|-weighted avg up%. Separate row so the SEQ winner chip stays untouched.
    key: 'ens',
    label: 'ENS',
    getSigs: (b) => b.seq_ens
      ? [`${b.seq_ens.dir === 'up' ? '⤴' : '⤵'}${b.seq_ens.n_up}:${b.seq_ens.n_dn}·${Math.round(b.seq_ens.up_avg)}`]
      : [],
    sigTitle: (s, b) => b.seq_ens
      ? `ENSEMBLE ${b.seq_ens.n_up}⤴ / ${b.seq_ens.n_dn}⤵${b.seq_ens.n_tail ? ` (${b.seq_ens.n_tail}🎲)` : ''} · weighted up ${b.seq_ens.up_avg}% — per-layer: ${b.seq_ens.detail.map(v => `${v.layer} ${v.kind === 'tail' ? '🎲' : v.dir === 'up' ? '⤴' : '⤵'}${Math.round(v.up)} (${v.seq})`).join(' · ')}`
      : undefined,
    chipCls: (s, b) => {
      const e = b?.seq_ens
      const unanim = e && (e.n_up === 0 || e.n_dn === 0) && (e.n_up + e.n_dn) >= 3
      if (e?.dir === 'up') return unanim
        ? 'bg-teal-500 text-teal-950 font-bold ring-2 ring-teal-200'
        : 'bg-teal-900 text-teal-200 ring-1 ring-teal-500/50'
      return unanim
        ? 'bg-rose-600 text-rose-50 font-bold ring-2 ring-rose-200'
        : 'bg-rose-950 text-rose-300 ring-1 ring-rose-500/50'
    },
  },
  {
    // CONF row (2026-07-21; bands recalibrated 2026-10-11 after 85 lookahead PP+RTV cells were dropped:
    // ≥10 / ≥6 / ≥2 / ≤−7 / ≤−17 keep the old colour shares): the all-vs-all confluence score — dual-gate-qualified
    // signal pairs per bar (validated monotone: D0 −3.07% → D9 +3.63%, tails 6/6yr).
    // Bands from the decile ladder: ≥12 = D9 (bright), ≥8 D8, ≤−16 = D0 (bright red).
    key: 'conf',
    label: 'CONF',
    // gray ext tier (2026-07-21): sub-threshold cells, info-only — chip prefixed '·'
    getSigs: (b) => b.conf != null ? [String(b.conf)]
      : b.conf_ext != null ? ['·' + b.conf_ext] : [],
    sigTitle: (s, b) => b.conf != null
      ? `CONF ${b.conf} — all-vs-all confluence, 889 cells after the 2026-10-11 PP+RTV lookahead fix (bands recalibrated to the same shares: ≥10 top ~10 % · ≤−17 bottom ~11 %; original ladder D9 +4.01 / D0 −3.04 was in-sample; CONF_OOS_V1: bottom tail holds out of sample, top tail does not). Top cells: ${b.conf_top ?? '—'}`
      : b.conf_ext != null
        ? `CONF~ ${b.conf_ext} (ნაცრისფერი info-ტიერი — sub-threshold უჯრები, არავალიდირებული; მხოლოდ საორიენტაციო). Top cells: ${b.conf_ext_top ?? '—'}`
        : undefined,
    chipCls: (s) => {
      if (s.startsWith('·')) return 'bg-md-surface-high text-zinc-500'
      const v = Number(s)
      if (v >= 10) return 'bg-emerald-500 text-emerald-950 font-bold ring-2 ring-emerald-200'
      if (v >= 6)  return 'bg-emerald-800 text-emerald-100 font-semibold'
      if (v >= 2)  return 'bg-teal-900 text-teal-300'
      if (v <= -17) return 'bg-red-600 text-red-50 font-bold ring-2 ring-red-200'
      if (v <= -7)  return 'bg-rose-900 text-rose-200 font-semibold'
      return 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  // 📉CONF20 row removed 2026-12-09 (user: unused, display only). backend/conf20.py stays for the sealed CONF20_FWD_V1 read.
  {
    key: 'g',
    label: 'G',
    getSigs: (b) => b.g ?? [],
    chipCls: () => 'bg-violet-900 text-violet-200',
  },
  // B-row (B1–B11) retired from display — still computed backend-side.
  {
    key: 'combo',
    label: 'I',
    getSigs: (b) => (b.combo ?? []).filter(s => !PREUP_SET.has(s) && !HIDDEN_I_SIGS.has(s)),
    chipCls: (s) => {
      if (s === 'ROCKET' || s === 'BUY') return 'bg-green-900 text-green-200 font-bold'
      if (s.includes('↑') || s === '3G') return 'bg-lime-900 text-lime-300'
      if (s.includes('↓') || s === 'CONS' || s === '↓BIAS') return 'bg-red-900 text-red-300'
      return 'bg-teal-900 text-teal-300'
    },
  },
  {
    key: 'ultra',
    label: 'ULT',
    getSigs: (b) => b.ultra ?? [],
    chipCls: (s) => {
      if (s === 'BEST↑' || s === '4BF')   return 'bg-yellow-800 text-yellow-200 font-bold'
      if (s === 'FBO↑' || s === 'EB↑' || s === '3↑') return 'bg-lime-900 text-lime-300'
      if (s === 'FBO↓' || s === 'EB↓' || s === '4BF↓') return 'bg-red-900 text-red-300'
      if (s === 'L88')   return 'bg-violet-900 text-violet-200 font-bold'
      if (s === '260308') return 'bg-purple-900 text-purple-300'
      return 'bg-sky-900 text-sky-300'
    },
  },
  {
    key: 'vol',
    label: 'VOL',
    // 📊 AH suffix (2026-12-22, user ✅): 1D volume includes pre-market + after-hours, close is the 16:00 close. "AH" = the ratio
    // known at 16:00 (pre-market + regular) was below the chip's threshold — after-hours made it. "AH90" = > 90 % of the day's
    // volume after the close. backend/session_volume.py (1m, 2022 →); chip thresholds and colours of plain chips unchanged.
    getSigs: (b) => (b.vol ?? []).map((s) => {
      const sv = b.svol; const th = parseInt(s, 10)
      if (!sv || !th) return s
      const born = sv[8] != null && sv[8] < th
      return born || (sv[3] ?? 0) > 0.9 ? `${s} AH${(sv[3] ?? 0) > 0.9 ? '90' : ''}` : s
    }),
    sigTitle: (s, b) => {
      const sv = b?.svol
      if (!sv) return ''
      const [pm, rth, ah, ahp, , , rr, ahpx, rc] = sv
      const f = (x) => (x >= 1e6 ? `${(x / 1e6).toFixed(2)}M` : x >= 1e3 ? `${(x / 1e3).toFixed(0)}K` : `${x}`)
      const th = parseInt(s, 10)
      return `მოცულობა სესიებად: პრემარკეტი ${f(pm)} · რეგულარული ${f(rth)} · დახურვის შემდეგ ${f(ah)} (${(ahp * 100).toFixed(1)}%)\n` +
        `16:00-ზე ცნობილი შეფარდება: ${rc != null ? `${rc}×` : '—'}${rc != null && rc < th ? ` — ${th}× ზღვარი მხოლოდ დახურვის შემდეგ გადაიკვეთა` : ''}\n` +
        `რეგულარული სესია წინა რეგულარულთან: ${rr != null ? `${rr}×` : '—'}` +
        (ahpx != null ? `\nდახურვის შემდეგ ფასი: ${ahpx >= 0 ? '+' : ''}${(ahpx * 100).toFixed(1)}%` : '') +
        `\nდღიური მოცულობა მოიცავს after-hours-ს, დახურვა — არა. შემდეგი დღის გახსნამდე ეს უკვე საჯაროა.`
    },
    chipCls: (s) => (s.endsWith('AH90') ? 'bg-purple-900 text-purple-200 font-bold'
      : s.endsWith('AH') ? 'bg-orange-900 text-orange-200 font-bold' : 'bg-pink-900 text-pink-300 font-bold'),
  },
  {
    // POC (2026-12-25, user "ki, daamate POC-is zoli Superchartze", both sides wanted): the price where the regular session traded most,
    // ▲ closed above it, ▼ closed below it, ◆ closed at it (within one of 50 bins). backend/day_poc.py, 1D only, display only
    // (NAKED_POC_V1 0/3 NULL: an old POC is no magnet and no support).
    key: 'poc',
    label: 'POC',
    getSigs: (b) => (b.poc == null ? [] : [`${b.poc_side > 0 ? '▲' : b.poc_side < 0 ? '▼' : '◆'}${b.poc >= 1000 ? b.poc.toFixed(0) : b.poc >= 100 ? b.poc.toFixed(1) : b.poc.toFixed(2)}`]),
    sigTitle: (s, b) => `POC ${b?.poc} — ფასი, სადაც ამ დღის რეგულარულ სესიაზე ყველაზე დიდი მოცულობა ივაჭრა.\n`
      + (b?.poc_side > 0 ? '▲ დახურვა POC-ის ზემოთ' : b?.poc_side < 0 ? '▼ დახურვა POC-ის ქვემოთ' : '◆ დახურვა POC-თან')
      + ` (${b?.poc_dist > 0 ? '+' : ''}${b?.poc_dist} %)\n`
      + `POC დღის დიაპაზონში: ${b?.poc_pos} % (0 = მინიმუმი, 100 = მაქსიმუმი)\n`
      + (b?.poc_src === 1 ? 'დათვლილია 1-წუთიანი სანთლებიდან.' : 'დათვლილია 15-წუთიანი სანთლებიდან, უფრო მიახლოებითია. ახალი დღე 1-წუთიანი მონაცემების მოსვლის შემდეგ შეიძლება დაზუსტდეს.')
      + '\nაღწერაა, სიგნალი არ არის: ძველი POC არც მაგნიტია და არც საყრდენი (NAKED_POC_V1 0/3).',
    chipCls: (s) => (s[0] === '▲' ? 'bg-emerald-950 text-emerald-200' : s[0] === '▼' ? 'bg-rose-950 text-rose-200' : 'bg-slate-800 text-slate-200'),
  },
  {
    // EMA° (2026-12-26, user "ki, daamate gradusebis xazi Superchartis cxrilshi"): slope of EMA20 / 50 / 200 in degrees (1 ATR per bar = 45°,
    // over 10 bars) and the bar where the sign changes, ⤴ − → + and ⤵ + → −. backend/ema_angle.py, every timeframe, display only.
    key: 'emaang',
    label: 'EMA°',
    getSigs: (b) => (b.ema_ang ?? []).map((a, i) => {
      if (a == null) return null
      const n = [20, 50, 200][i], t = b.ema_turn?.[n]?.[0]
      return `${n}${t > 0 ? '⤴' : t < 0 ? '⤵' : ' '}${a > 0 ? '+' : a < 0 ? '−' : ''}${Math.abs(a).toFixed(1)}`             // no ° in the cell: 64 px, the row label carries it
    }).filter(Boolean),
    sigTitle: (s, b) => {
      const n = parseInt(s, 10), t = b?.ema_turn?.[n]
      return `EMA${n}-ის კუთხე: ${s.replace(/^\d+[⤴⤵ ]/, '')}°\n`
        + (t ? `${t[0] > 0 ? '⤴ გადასვლა მინუსიდან პლუსში' : '⤵ გადასვლა პლუსიდან მინუსში'}, მანამდე ${t[1]} ბარი მეორე მხარეს იყო.\n` : '')
        + 'ხაზის ცვლილება ბოლო 10 ბარში, გაყოფილი ATR-ზე: 45° = ბარზე 1 ATR.\n'
        + (n === 200 ? 'აღწერაა, სიგნალი არ არის: EMA200-ის ზემოთ გადასვლების 63 % 60 დღეში უკან დაბრუნდა (2004-26), ყიდვა მსგავს აქციებს არ ჯობდა.'
          : 'აღწერაა, სიგნალი არ არის.')
    },
    chipCls: (s) => '!px-0 !border-transparent whitespace-pre ' + (s.includes('⤴') ? 'bg-emerald-900 text-emerald-100 font-bold'
      : s.includes('⤵') ? 'bg-rose-900 text-rose-100 font-bold' : s.includes('+') ? 'text-emerald-300' : s.includes('−') ? 'text-rose-300' : 'text-slate-200'),
  },
  {
    key: 'vabs',
    label: 'VABS',
    getSigs: (b) => b.vabs ?? [],
    chipCls: (s) => {
      if (s === 'BEST★') return 'bg-lime-800 text-lime-200 font-bold'
      if (s === 'STRONG') return 'bg-emerald-900 text-emerald-200'
      if (s.includes('↑') || ['NS', 'ABS', 'CLM', 'LOAD'].includes(s))
        return 'bg-lime-900 text-lime-300'
      return 'bg-red-900/70 text-red-300'
    },
  },
  {
    key: 'wick',
    label: 'WICK',
    getSigs: (b) => b.wick ?? [],
    chipCls: (s) => s.includes('↑') ? 'bg-sky-900 text-sky-300' : 'bg-red-900/50 text-red-300',
  },
  {
    // 🕯 W2 (2026-11-04, user screenshots: "wicky gvaqvs jer zemot mere qvemot an piriqit"): two bars with OPPOSITE dominant
    // wicks, relative rule (backend/wick2.py). The WICK row's WP↑ / WP↓ is the strict Pine 3112_2C version (wk2_strict).
    key: 'wick2',
    label: '🕯 W2',
    getSigs: (b) => [...(b.wk2 ? [`${b.wk2}${b.wk2_pos}`] : []), ...(b.uwr ? ['⤒R'] : [])],
    sigTitle: (s, b) => s === '⤒R' ? `⤒R — ზედა ფითილით უკუგდება, მერე დიდი მწვანე ბარი, რომელიც მას ზემოდან ხურავს\n`
      + `1-ლი ბარი: ზედა ფითილი ${b.uwr_w1} % · სხეული ${b.uwr_b1} % · მე-2 ბარი: მწვანე, სხეული ${b.uwr_b2} %, დახურვა > ${b.uwr_hi1}\n`
      + 'წესი: ფითილი ≥ 50 %, სხეული ≤ 35 %, დიაპაზონი ≥ 0.5 ATR → მწვანე, სხეული ≥ 60 % და ≥ 0.4 ATR, დახურვა 1-ლის მაქსიმუმზე მაღლა.\n'
      + '⚠️ მხოლოდ ჩვენება: 20 წლის დალუქული ტესტი (UPWICK_RECLAIM_V1, მკაცრი 0.8/0.7 ვერსია) 0/2 — ბაზარზე −0.32 %, 18-დან 5 წელი +. CSV: UWR.'
      : !b?.wk2 ? '' : `🕯 W2 — ორი ბარი საპირისპირო ფითილებით: ${b.wk2 === '↑↓'
      ? 'ჯერ ზედა ფითილი (ზემოთ უარყვეს), მერე ქვედა (ქვემოთ უარყვეს)' : 'ჯერ ქვედა ფითილი (ქვემოთ უარყვეს), მერე ზედა (ზემოთ უარყვეს)'}\n`
      + `ფითილები: 1-ლი ბარი ${b.wk2_w1} % · მე-2 ბარი ${b.wk2_w2} % (ბარის დიაპაზონიდან)\n`
      + `მე-2 ბარის სხეული: ${b.wk2_pos === '▲' ? 'მთლიანად 1-ლის სხეულის ზემოთ' : b.wk2_pos === '▼' ? 'მთლიანად 1-ლის სხეულის ქვემოთ' : 'ეფარება 1-ლის სხეულს'}`
      + ` · ფერები ${b.wk2_col === '++' ? 'ზრდა → ზრდა' : b.wk2_col === '−−' ? 'ვარდნა → ვარდნა' : b.wk2_col === '−+' ? 'ვარდნა → ზრდა' : 'ზრდა → ვარდნა'}\n`
      + `${b.wk2_strict ? 'მკაცრი წესიც (WICK row WP) ემთხვევა.\n' : 'მკაცრი WP არ ემთხვევა (ფითილი < 40 % ან სხეული > 55 %).\n'}`
      + 'წესი: ფითილი ≥ 1.5 × საპირისპიროზე, ≥ 20 % დიაპაზონის, ≥ 0.15 ATR. აღწერაა, გაუზომავი. CSV: W2*.',
    chipCls: (s, b) => s === '⤒R' ? 'bg-emerald-950 text-emerald-300' : b?.wk2_strict ? 'bg-sky-800 text-sky-50 font-bold' : s.startsWith('↑↓') ? 'bg-sky-950 text-sky-300' : 'bg-rose-950 text-rose-300',
  },
  // SETUP row (A / SM / N / MX from gog_engine) REMOVED 2026-07-30 — all four measured and
  // all four empty. Path-sim, 6yr, $21-377, baseline −0.63/win 48.4:
  //   SM −0.44 · MX −0.46 · A −0.48 · N −0.48   — a 0.04pp spread across four "different"
  //   signals, and each one's own complement lands in the same place: NOT-A −0.54,
  //   NOT-SM −0.55, NOT-N −0.54, NOT-MX −0.55. Presence vs absence is worth 0.08pp.
  // Stacking adds nothing (all four together −0.39 vs any single ≈ −0.46) and +🏆RS lifts
  // all four to the SAME number (+0.29/+0.33/+0.31/+0.31) — which is what you see when it
  // is one mask wearing four labels: they share preTurnStructure and the same
  // fullSequence|supportAbsSequence|preFinalSequence|resetSequence gates, differing only in
  // trigger flavour. As gates they hurt (D+L1+SM −2.30, Washout+N −0.99).
  // My prior that SM would be best (it is the only absorption-flavoured one) was WRONG — the
  // absorption logic is diluted to nothing by the shared structure gates.
  // No score anywhere reads these, so removal changes only the display. Still computed and
  // still exported (setup_tokens in the DB, SETUP in the CSV).
  {
    key: 'gog',
    label: 'GOG',
    getSigs: (b) => b.gog_tier ? [b.gog_tier] : [],
    chipCls: (s) => {
      if (s.startsWith('G1P') || s.startsWith('G2P') || s.startsWith('G3P'))
        return 'bg-green-800 text-green-100 ring-1 ring-green-400 font-bold'
      if (s.startsWith('G1L') || s.startsWith('G2L') || s.startsWith('G3L'))
        return 'bg-emerald-800 text-emerald-100 ring-1 ring-emerald-400 font-bold'
      if (s.startsWith('G1C') || s.startsWith('G2C') || s.startsWith('G3C'))
        return 'bg-teal-800 text-teal-100 ring-1 ring-teal-400 font-bold'
      return 'bg-fuchsia-800 text-fuchsia-100 ring-1 ring-fuchsia-400 font-bold'
    },
  },
  {
    key: 'context',
    label: 'CTX',
    // 🌡️ macro VIX-up appended here (2026-10-23, user: no separate row — keep it compact). Date-level, report-only.
    // ⚡/🌱 run speed (HUMP_V1, 2026-10-24, user "gaakete"): on the bar where a rising run first closes +30 % above its
    // start, how many days it took. ⚡ ≤ 10 d = explosion, 🌱 ≥ 17 d = trend, plain 11-16 d. Display only, no veto.
    getSigs: (b) => [...(b.context ?? []), ...(b.macro_vix_up ? ['🌡️'] : []), ...(b.mass_bottom ? ['🌊'] : []),
                     ...(b.run30_days != null ? [`${b.run30_days <= 10 ? '⚡' : b.run30_days >= 17 ? '🌱' : ''}30%·${b.run30_days}d`] : []),
                     ...(b.pinned ? ['📌'] : [])],
    sigTitle: (s, b) => (s.includes('30%·')
      ? (b?.run30_days <= 10
        ? `⚡ +30 % in ${b.run30_days} days — an EXPLOSION, not a trend. HUMP_V1 (2024-26, every year): runs that reach +30 % in ≤ 10 days did −5.8 pp vs the slow ones from here and fell back below where the run started within 120 sessions 67 % of the time (2-4 days: −9 pp, 77 %). Chasing here is the worst entry; an open position here carries round-trip risk. Display only — forward read EXPLOSION_FWD_V1 ≥ 2027-10-01.`
        : b?.run30_days >= 17
        ? `🌱 +30 % in ${b.run30_days} days — a TREND, not an explosion. HUMP_V1 (2024-26): runs that took 18-24 days did +3.3..+3.5 pp vs control from here and round-tripped only 33 % of the time (≥ 25 days ≈ flat again). Not tested on its own as a buy signal. Display only.`
        : `+30 % in ${b.run30_days} days — between an explosion (≤ 10 d) and a trend (≥ 17 d). HUMP_V1: about flat vs control, ~50 % round trip within 120 sessions. Display only.`)
      : s === '📌'
      ? '📌 PINNED — the last 20 closes span ≤ 3 % and ATR ≤ 1.5 % of the price: a stock stuck to one price, typically a pending '
        + 'takeover (GTLS, K/Kellanova, EA, DBRG, BHVN…). PINNED_NOTE_V1 (descriptive, post hoc): Edge fires on such bars lost '
        + '−3.8 pp (2021-23) / −3.5 pp (2024-26) vs +0.3 on other bars — a dead stock has no edge to give. Forward read '
        + 'PINNED_FWD_V1 ≥ 2027-10-01 (likely the extension ≥ 2028-04-01); no veto before it. CSV: PINNED.'
      : s === '🌊'
      ? `🌊 MASS-BOTTOM day — bottom setups (WSH, QZC, 🧊CF, 🎯3, H1B, …) fired on ${Math.round((b?.mass_bottom_share ?? 0) * 100)} % of liquid names (threshold 32 %). `
        + 'Same for every ticker on this date. MASS_FIRE_DAY_V1: 10 such days 2021-26, SPY +60 sessions positive on 9 of 10 (mean +12 %) — but only 5 independent events, '
        + 'nothing at a broader threshold, and the firing names did not beat other names that day: it marks the MARKET near a low (timing), not a stock pick. '
        + 'Not forward-tested. CSV: MASS_BOTTOM / MASS_BOTTOM_SHARE.'
      : s === '🌡️'
      ? '🌡️ macro VIX-up — VIXY rose > +3 % over 5 days but this is NOT a panic-spike day (1-day > +5 % or VIXY above the 80th pct of its year). '
        + 'Same for every ticker on this date. Brain gate_macro_vix (2026-08-06): no Sharpe gain (DSR 0/7), but on QZC / G3 / WSH / G3-Abs it turned '
        + '5/6 → 6/6 positive years with a positive worst year — a stabiliser for REVERSAL edges, not a buy signal. ⚠ hurt L43 (worst +2.27 → −5.71). '
        + 'Not forward-tested. CSV: MACRO_VIX_UP.'
      : `CTX: ${s}`),
    chipCls: (s) => {
      if (s === '📌') return 'bg-zinc-600 text-zinc-50 font-bold ring-1 ring-zinc-300'
      if (s.startsWith('⚡')) return 'bg-red-800 text-red-50 font-bold ring-1 ring-red-300'
      if (s.startsWith('🌱')) return 'bg-emerald-800 text-emerald-50 font-semibold ring-1 ring-emerald-300'
      if (s.includes('30%·')) return 'bg-slate-700 text-slate-100'
      if (s === '🌡️') return 'bg-orange-950 text-orange-200 ring-1 ring-orange-500/60'
      if (s === '🌊') return 'bg-blue-900 text-blue-100 font-bold ring-1 ring-blue-400'
      if (s === 'LDP' || s === 'LRP') return 'bg-green-900 text-green-200 font-semibold'
      if (s === 'LDC' || s === 'LRC') return 'bg-teal-900 text-teal-200'
      if (s === 'LDS' || s === 'LD')  return 'bg-cyan-900 text-cyan-300'
      if (s === 'SQB' || s === 'BCT') return 'bg-blue-900 text-blue-200'
      if (s === 'WRC' || s === 'F8C') return 'bg-slate-700 text-slate-200'
      return 'bg-md-surface-high text-md-on-surface'
    },
  },
  {
    // 🏆 RS age (2026-11-07, RS_AGE_V1 2/3 SUPPORTED, user "samive"): consecutive days the stock has been sector-RS intact
    // (close / sector ETF > EWM200 of the ratio, anat_hl.py anat_rs_age). Fresh 1-20 d lagged held RS by −0.3..−0.6 pp; held
    // ≥ 21 d +0.48 over fresh (same date × 60-d momentum, 15/18 yrs). Display only — gate change waits for RS_AGE_FWD_V1 (≥ 2028-02-07).
    key: 'rsage',
    label: '🏆 RS დღე',
    getSigs: (b) => (b.anat_rs_age > 0 ? [`🏆${b.anat_rs_age}`] : []),
    sigTitle: (s, b) => {
      const n = b?.anat_rs_age ?? 0
      return `🏆 ${n} დღეა ზედიზედ სექტორზე ძლიერია (vs ${b?.anat_rs_bench || 'სექტორი'}, EWM200).\n`
        + (n <= 20
          ? 'ახალი RS (1-20 დღე): RS_AGE_V1-ში იმავე დღის, იმავე მომენტუმის RS-იან აქციებზე უარესი იყო — 1-5 დღე −0.32 / −0.46 / −0.61, 6-20 დღე −0.16 / −0.23 / −0.27 (2004-12 / 2013-21 / 2022-26).'
          : 'ნამდვილი RS (≥ 21 დღე): RS_AGE_V1 — ახალ RS-ზე +0.48 (2004-12 +0.38 · 2013-21 +0.58 · 2022-26 +0.58, 15/18 წელი). 250+ დღეზე ეფექტი ქრება.')
        + '\nაღწერაა. 🏆RS ფილტრის შეცვლა — მხოლოდ forward წაკითხვის (RS_AGE_FWD_V1, ≥ 2028-02-07) და შენი ✅-ის შემდეგ.'
    },
    chipCls: (s, b) => {
      const n = b?.anat_rs_age ?? 0
      if (n <= 20) return 'bg-amber-950 text-amber-200'
      if (n === 21) return 'bg-emerald-800 text-emerald-50 font-bold'
      return n > 250 ? 'bg-md-surface-high text-md-on-surface-var' : 'bg-emerald-950 text-emerald-200'
    },
  },
  {
    // 89↺ (2026-11-09, user "89↺ chipi daamate superchartze"): first bar of EMA34 > EMA89 with low < EMA89 < close (backend/
    // ema_reclaim.py; b.e89r = close above EMA89 in %). EMA34_89_V1 H3 SUPPORTED on market-excess, but the A5 audit day-mean is
    // only +0.17 pp (KILL on +50 bp cost) and it adds nothing on validated edges (EDGE_X_89R_V1 0/2). Display only.
    key: 'e89r',
    label: '89↺',
    getSigs: (b) => (b.e89r != null ? ['89↺'] : []),
    sigTitle: (s, b) => `89↺ EMA89-ის შეხება და დაბრუნება: EMA34 > EMA89, low ჩავიდა EMA89-ის ქვემოთ, close დაბრუნდა ზემოთ `
      + `(+${b?.e89r} % EMA89-ზე მაღლა). ზრდადი ტრენდის შიგნით ჩავარდნაა.\n`
      + 'EMA34_89_V1: +0.37 ბაზარზე (14/18 წელი), მაგრამ ფაქტორის მოცილების შემდეგ მხოლოდ +0.17 pp (audit: KILL ხარჯზე). '
      + 'Coil-Floor / T1-RS-Dip / RTB-Base🏆RS / Atomic🏆RS💎-ზე არაფერს ამატებს, დაცდა კი აკლებს (EDGE_X_89R_V1 0/2).\n'
      + 'აღწერაა, ცალკე სიგნალი არ არის.',
    chipCls: () => 'bg-slate-700 text-slate-200',
  },
  {
    // 〰 RSI coil + 🌊 1H washout (2026-11-12, user "ki, chipad gaakete"): 1D RSI 20 bars inside 35-70, a push >= 55, a retest
    // below 50, then RSI back over 50 (RSI_COIL_RETEST_V1); 🌊 = the 1H RSI went under 25 during the 1D retest days (F6 of
    // RSI_COIL_MTF_V1; HOLDOUT read NULL by the bar but the same size). backend/rsi_coil.py; b.rc / b.rc_h1 / b.rc_wash. Display only.
    key: 'rcoil',
    label: '〰 RSI-C',
    // 2026-11-12 (user "chipze 4H damate"): 4H washout = min 4H RSI over the same days < 35.5 (RSI_COIL_4H_V1); 🌊🌊 = both.
    getSigs: (b) => (b.rc ? [b.rc_wash && b.rc_wash4 ? '〰🌊🌊' : b.rc_wash ? '〰🌊' : b.rc_wash4 ? '〰🌊₄' : '〰'] : []),
    sigTitle: (s, b) => `〰 RSI-ის შეკუმშვა: 1D RSI 20 დღე 35–70-ში, ჯერ ავიდა ≥55-მდე, მერე ჩამოვიდა 50-ის ქვემოთ (retest) და ახლა ისევ 50-ს ზემოთ დაიხურა.\n`
      + 'retest-ის დღეებში RSI-ის მინიმუმი — '
      + `1H: ${b?.rc_h1 ?? 'მონაცემი არ არის'}${b?.rc_h1 == null ? '' : b.rc_wash ? ' 🌊 (<25, გაირეცხა)' : ' (≥25)'} · `
      + `4H: ${b?.rc_h4 ?? 'მონაცემი არ არის'}${b?.rc_h4 == null ? '' : b.rc_wash4 ? ' 🌊 (<35.5, გაირეცხა)' : ' (≥35.5)'}\n`
      + 'კვლევა (Book60, ბაზართან შედარებით, 2004-12 / 2013-21 / 2022-26):\n'
      + '  〰 მარტო +0.14 (WEAK, ცნობილი ფაქტორები ხსნის)\n'
      + '  🌊🌊 ორივე გაირეცხა +0.41 / +0.40 / +0.39 — ყველაზე სტაბილური (აღწერა)\n'
      + '  🌊 მხოლოდ 1H +0.29 / +0.27 / +1.05 · 🌊₄ მხოლოდ 4H +0.34 / +0.21 / +0.32 · არცერთი −0.03 / +0.04 / +0.24\n'
      + '  1H-ის გაყოფა +0.35 / +0.30 / +0.29; 4H-ის +0.37 / +0.27 / +0.00. მინიშნებაა, დადასტურებული ფილტრი არ არის.',
    chipCls: (s) => (s.includes('🌊🌊') ? 'bg-cyan-800 text-cyan-50 font-bold' : s.includes('🌊') ? 'bg-cyan-950 text-cyan-200' : 'bg-slate-800 text-slate-300'),
  },
  {
    // 🔭 big-move odds (2026-12-13, user "ki, pirveli — 🔭 rigi aps davamate da csv-shic iyos"): count of 4 quiet axes (calming ATR, quiet
    // volume, no recent earnings, deep below the 52-week high) + the 20-year chance of a big up-move vs the ATR-quintile chance
    // (BIG_MOVE_ANATOMY_V1). backend/bigmove_odds.py; b.bm / b.bm_p / b.bm_exp / b.bm_x. Chip only at 3-4 axes and at 0 (half the odds).
    // ODDS, not a trade signal: more axes raised the odds but made a stop-trade worse (trade check, IGNITION_MAP_V1, LOUD_WINDOW_VETO_V1).
    key: 'bmodds',
    label: '🔭 BIG',
    getSigs: (b) => (b.bm == null ? [] : b.bm >= 3 ? [`🔭${b.bm}`] : b.bm === 0 ? ['🔭0'] : []),
    sigTitle: (s, b) => {
      const ax = String(b?.bm_ax ?? '').split(' ')
      const yes = (k) => (ax.includes(k) ? '✓' : '✗')
      return `🔭 დიდი ზრდის შანსი 20 დღეში (+25 % და ≥ 6 ATR): ${b?.bm_p ?? '—'} %. ამ ცვალებადობის აქციებისთვის ჩვეულებრივ ${b?.bm_exp ?? '—'} % `
        + `(×${b?.bm_x ?? '—'}).\n`
        + `წყნარი ღერძები ${b?.bm ?? '—'}/4:\n`
        + `  ${yes('ATR')} ცვალებადობა მშვიდდება: ATR 20 დღის წინანდელის ×${b?.bm_atrchg ?? '—'} (≤ 0.91)\n`
        + `  ${yes('VOL')} წყნარი მოცულობა: 10 დღის მაქსიმუმი საშუალოს ×${b?.bm_volmax ?? '—'} (≤ 1.51)\n`
        + `  ${yes('ERN')} ბოლო 10 დღეში ანგარიში არ ყოფილა\n`
        + `  ${yes('52W')} 52-კვირიან high-ზე ${b?.bm_off52 ?? '—'} % (≤ −39.9 %)\n`
        + '20 წელი (2004-26): 0 ღერძი ×0.48, 4 ღერძი ×1.31 ცვალებადობიდან მოსალოდნელთან; ძალიან ცვალებად აქციებზე კიბე თითქმის ბრტყელია.\n'
        + '⚠️ შანსია და არა სიგნალი: მეტი ღერძი = მეტი დიდი ზრდა, მაგრამ უარესი ვაჭრობა stop-ით (BIG_MOVE_ANATOMY_V1).'
    },
    chipCls: (s) => (s === '🔭4' ? 'bg-slate-700 text-slate-100 font-semibold' : s === '🔭3' ? 'bg-slate-800 text-slate-300' : 'bg-slate-900 text-slate-500'),
  },
  {
    // 🔺P(HL) (2026-11-04, user "superchartze da tableshic aucileblad"): on a real-time CANDIDATE higher low (low ≤ the last 3
    // lows and above the last CONFIRMED pivot low) — the 20-year chance this bar becomes a confirmed HL pivot, from its 3-bar
    // TZ+L sequence (backend/phl.py). Structure context only: EDGE_PROBABLE_HL_V1 = 0/3 NULL.
    key: 'phl',
    label: '🔺P(HL)',
    // HL{n}· — the number this low would get if it holds (hl_run = HLs since the last LL known at this bar, + 1; user 2026-12-09)
    getSigs: (b) => (b.phl != null ? [`HL${b.hl_run != null ? b.hl_run + 1 : ''}·${b.phl}%`] : []),
    sigTitle: (s, b) => `🔺 Candidate higher low — this bar is at/below the last 3 lows but above the last confirmed pivot low.\n`
      + (b?.hl_run != null ? `If it holds it becomes HL #${b.hl_run + 1} since the last lower low (LL).\n` : '')
      + `P(becomes a confirmed HL) ${b?.phl} % · P(HL and then a higher high) ${b?.phl_hh} % (20 y base 32 % / 20 %; `
      + `${b?.phl_n ? `${b.phl_n} past bars with this 3-bar sequence` : 'sequence unseen — base rate'}).\n`
      + 'Out of sample the ranking holds (top third → HL 46 %, bottom third 23 %), but buying on it does NOT pay: '
      + 'EDGE_PROBABLE_HL_V1 0/3 NULL, HL_EARLY_ENTRY_V1 0/3 NULL. Trend-structure context, not a signal. CSV: P_HL / P_HL_HH.',
    chipCls: (s) => {
      const v = Number((s.match(/(\d+)%$/) || [])[1])
      return v >= 40 ? 'bg-emerald-800 text-emerald-50 font-bold' : v >= 28 ? 'bg-slate-700 text-slate-200' : 'bg-rose-950 text-rose-300'
    },
  },
  {
    // 🛤 PATH (2026-12-09, user "superchartze chveneba gvinda namdvilad … tableshic rom chandes"): quality of the two legs of
    // LL → H1 → HL1 → H2 → HL2 on the bar the HL1 / HL2 becomes known (pivot + 3), with the 20-year share of such LLs that held the
    // next 120 bars (LL_HL1_PATH_V1 / LL_HL2_PATH_V1); 🛤✗LL = the first bar below the LL after an HL1. backend/swing_path.py.
    // Description only — trading the HL / the 50 % pullback did not beat a placebo (BOTTOM_STRUCT_TRADE_V1, PULLBACK_ENTRY_V1).
    key: 'spath',
    label: '🛤 PATH',
    // ↓ chips (2026-12-09) = the HH side: HH → LH1 → LH2, number = % of such HHs not exceeded for 120 bars (b.spath_t)
    getSigs: (b) => [...(b.spath ? [spathChip(b.spath)] : []), ...(b.spath_t ? [spathChipT(b.spath_t)] : [])],
    sigTitle: (s, b) => (s.startsWith('🛤↓') || s === '🛤✗HH' ? spathTitleT(b?.spath_t) : spathTitle(b?.spath)),
    chipCls: (s) => (s === '🛤✗HH' ? 'bg-sky-950 text-sky-300'
      : s.startsWith('🛤↓') ? (s.includes('✓✓') ? 'bg-orange-800 text-orange-50 font-bold'
        : /🛤↓(1✓|✓✗|✗✓)/.test(s) ? 'bg-orange-950 text-orange-200' : 'bg-slate-800 text-slate-300')
      : s.includes('LL') ? 'bg-rose-950 text-rose-300'
      : s.includes('✓✓') ? 'bg-emerald-800 text-emerald-50 font-bold'
      : /🛤(1✓|✓✗|✗✓)/.test(s) ? 'bg-emerald-950 text-emerald-200'
      : 'bg-slate-800 text-slate-300'),
  },
  {
    // 〽️ EW (2026-12-11, user "modi exla chvens apps vaswavlot fibonachi … calke xazi … romel fazaSi imyofeba … HH, LL, LH, HL …
    // tableshic"): automatic Elliott phase on a causal 2×ATR zigzag + the likely next swing (Elliott rule + its 2004-21 frequency,
    // data/elliott_table.json) + the Fibonacci zones and invalidation of the current leg — backend/elliott.py. Known at the bar's close.
    // Chip 1 = phase (▸ on the bar it starts), chip 2 = the next swing. Description only (FIB_SR_V1 0/2: Fib ≈ any swing level).
    key: 'ew',
    label: '〽️ EW',
    // k = the shared choice (lib/ewK.js): b.ew = 2×ATR, b.ew3 = 3×ATR, b.ewa = AUTO. 2026-12-12 v2 counting (backend/elliott_v2.py):
    // protected-swing corrections (m = 'corr'), count lock, contracting diagonals (dg), auto degree.
    getSigs: (b, prev, k = 2) => {
      const e = b[ewField(k)]
      if (!e) return []
      const abc = e.abc ? [`↺${e.abc}ABC`] : []
      if (!e.w) return abc
      const ph = `${e.d}${e.w}`
      const pe = prev?.[ewField(k)]
      const isNew = !pe || `${pe.d}${pe.w}` !== ph
      const nx = `${e.nx}${e.ok ? '✓' : e.guess ? '?' : ''}${!e.ok && e.p != null ? ` ${e.p}%` : ''}`
      return [`${isNew ? '▸' : ''}${ph}${e.dg ? '◇' : ''}${e.hg ? '⌛' : ''}${k === 0 && e.k ? ` ${e.k}×` : ''}`, nx, ...abc]
    },
    sigTitle: (s, b, k = 2) => {
      const e = b?.[ewField(k)]
      if (!e) return ''
      if (s.startsWith('↺')) {
        const up = e.abc === '↑'
        return `↺ ${up ? 'აღმავალი' : 'დაღმავალი'} 1-2-3 არ იყო იმპულსი: ტალღა 4 ამ ბარზე ტალღა 1-ის ზონაში შევიდა (მე-3 წესი დაირღვა).\n`
          + `ელიოტის მიხედვით ${up ? 'ზემოთ' : 'ქვემოთ'} წასული 3 ტალღა A-B-C კორექცია იყო — ე.ი. „3“ სინამდვილეში „C“ აღმოჩნდა `
          + `და დიდი მოძრაობა სავარაუდოდ ${up ? 'ქვემოთ' : 'ზემოთ'} გრძელდება. ცნობილია ამ ბარის დახურვაზე; აღწერაა, არა სიგნალი.`
      }
      if (!e.w) return ''
      const corr = e.m === 'corr'
      const cnt = corr
        ? (e.d === '↑' ? 'აღმავალი კორექცია დაღმავალ ტრენდში (A-B-C ზემოთ, იმპულსის გარეშე)' : 'დაღმავალი კორექცია აღმავალ ტრენდში (A-B-C ქვემოთ, იმპულსის გარეშე)')
        : (e.d === '↑' ? 'აღმავალი დათვლა (იმპულსი ზემოთ)' : 'დაღმავალი დათვლა (იმპულსი ქვემოთ)')
      const wave = (/[1-5]/.test(e.w) ? `იმპულსის ტალღა ${e.w}` : `კორექციის ტალღა ${e.w}`)
        + (e.dg ? ' · ◇ დიაგონალი (ტალღა 4 ტალღა 1-ის ზონაშია, მაგრამ ფორმა ვიწროვდება)' : '')
      const why = e.ok ? 'უკვე გადაწყვეტილია — ფასი წინა სვინგს გასცდა'
        : e.guess ? `ელიოტის წესი ამ ტალღისთვის არ არსებობს; ისტორიულად უფრო ხშირი${e.p != null ? ` — ${e.p}% (2004-21, ${e.np?.toLocaleString?.() ?? e.np} ბარი)` : ''}`
        : `ელიოტის მოლოდინი${e.p != null ? `; 2004-21-ში ასე დასრულდა ${e.p}% შემთხვევაში (${e.np?.toLocaleString?.() ?? e.np} ბარი)` : ''}`
      const fib = (e.fib ?? []).map(([l, v]) => `  ${l}: ${v}`).join('\n')
      return `〽️ ელიოტი — ავტომატური დათვლა (ზიგზაგი ${k === 0 ? `ავტო → ${e.k ?? 2}×ATR` : `${k}×ATR`}, მხოლოდ ამ ბარამდე ცნობილი სვინგები)\n`
        + `${cnt} · ${wave}${s.startsWith('▸') ? ' — ამ ბარზე დაიწყო' : ''}\n`
        + `შემდეგი სვინგი: ${e.nx} — ${why}\n`
        + (e.rv != null ? `მიმდინარე სვლის შემობრუნება: ${Math.round(e.rv * 100)}% დადასტურებამდე (${e.k ?? k}×ATR)`
          + (e.pr != null ? ` — ასეთ მომენტში სვლა თავის ბოლო ექსტრემუმს კიდევ გადააჭარბებს ${e.pr}%-ში (2004-21)` : '') + '\n' : '')
        + (e.hg ? '⌛ ეს სვლა სავარაუდოდ უკვე დასრულდა — ზიგზაგი ამას დაადასტურებს, როცა შემობრუნება 100%-ს მიაღწევს. '
          + 'ტალღის ნომერი მანამდე ძველია. (20 წელზე: ⌛ საშუალოდ 1 / 2 / 7 ბარით ადრე ჩნდება 2× / 3× / 5×-ზე; 25-34%-ში ჯერ ცრუ განგაშია.)\n' : '')
        + (e.inv != null ? `დათვლა უქმდება: ${e.inv}\n` : '')
        + (fib ? `ფიბონაჩის ზონები:\n${fib}\n` : '')
        + 'ეს ერთ-ერთი შესაძლო დათვლაა და არა სიგნალი. ფიბო დონეები ჩვეულებრივ სვინგის დონეებზე უკეთ არ მუშაობს (FIB_SR_V1). '
        + 'გრაფიკზე: 〽️ ღილაკი.'
    },
    chipCls: (s) => {
      if (s.startsWith('↺')) return s.includes('↑') ? 'bg-rose-950 text-rose-200 font-bold' : 'bg-emerald-950 text-emerald-200 font-bold'
      if (/^▸?[↑↓]/.test(s)) {
        const up = s.includes('↑')
        return s.startsWith('▸') ? (up ? 'bg-emerald-900 text-emerald-50 font-bold' : 'bg-rose-900 text-rose-50 font-bold') : 'text-slate-400'
      }
      return /^(HH|HL)/.test(s) ? 'text-emerald-300' : 'text-rose-300'
    },
  },
  furieRow('fu12', 12, 'furie12', 'bg-rose-800 text-rose-50'),
  {
    // 〰 FURIE (2026-11-04, user "calkeuli ubnebis aRwera … ramdenad emtxveva da ramdenia gadaxra"): the Churchill & Brown formulas
    // (Fourier · heat · wave · Bessel · Legendre · line) fitted to the last 32 bars — best formula (BIC), its R² (match), typical
    // deviation, the last bar's deviation in σ, and the out-of-sample skill. backend/furie.py. Click a bar → its curve on the chart.
    key: 'furie',
    label: '〰 FURIE',
    getSigs: (b) => (b.fu ? [`${FU_SYM[b.fu] ?? b.fu}${b.fu_r2}${Math.abs(b.fu_z) >= 2 ? (b.fu_z > 0 ? '↑' : '↓') : ''}`] : []),
    sigTitle: (s, b) => !b?.fu ? '' : `〰 FURIE — ბოლო 32 ბარის საუკეთესო ფორმულა: ${FU_NAME[b.fu]}\n`
      + `დამთხვევა R² ${b.fu_r2} % · ტიპური გადახრა ±${b.fu_rms} % · ბოლო ბარი ${b.fu_z > 0 ? '+' : ''}${b.fu_z}σ ფორმულიდან`
      + `${Math.abs(b.fu_z) >= 2 ? (b.fu_z > 0 ? ' (ზემოთ გაიქცა)' : ' (ქვემოთ ჩავარდა)') : ''}\n`
      + `${b.fu_per ? `რხევა: პერიოდი ${b.fu_per} ბარი · ფაზა ${FU_PH[b.fu_ph] ?? b.fu_ph}\n` : ''}`
      + `ყველა ფორმულის R²: ${Object.entries(b.fu_all || {}).map(([k, v]) => `${FU_SYM[k]}${k === '-' ? '' : k} ${v}`).join(' · ')}\n`
      + `პროგნოზის ტესტი: ფორმულა (${FU_NAME[b.fu_tr] ?? b.fu_tr}) მოვარგე პირველ 27 ბარს და გავაგრძელე ბოლო 5-ზე → skill ${b.fu_sk > 0 ? '+' : ''}${b.fu_sk} % `
      + `vs "ფასი უცვლელი" (> 0 = ფორმულამ გააგრძელა უკეთ).\n`
      + 'აღწერაა, არა სიგნალი: FOURIER_CYCLES_V1 — ციკლის ფაზით შესვლა უკუღმა მუშაობდა (Slutsky). დააჭირე ბარს → მრუდი chart-ზე. CSV: FURIE*.',
    chipCls: (s, b) => {
      const z = Math.abs(b?.fu_z ?? 0), r2 = b?.fu_r2 ?? 0
      if (z >= 2) return 'bg-amber-700 text-amber-50 font-bold'
      return r2 >= 90 ? 'bg-violet-800 text-violet-50' : r2 >= 70 ? 'bg-slate-700 text-slate-200' : 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  furieRow('fu64', 64, 'furie64', 'bg-emerald-800 text-emerald-50'),
  {
    // 〰 FURIE·128 (2026-11-04, user "32 da damatebit 128 … mati urtiertqmedebit"): the same formulas on the last 128 bars (fu2_*)
    // + the 32 × 128 interaction chip (fu_x): direction of both fitted curves at the bar and where the bar stands on both scales.
    key: 'furie128',
    label: '〰 FURIE·128',
    getSigs: (b) => [
      ...(b.fu2 ? [`${FU_SYM[b.fu2] ?? b.fu2}${b.fu2_r2}${Math.abs(b.fu2_z) >= 2 ? (b.fu2_z > 0 ? '↑' : '↓') : ''}`] : []),
      ...(b.fu_x ? [b.fu_x] : []),
    ],
    sigTitle: (s, b) => {
      if (!b?.fu2) return ''
      if (s === b.fu_x) {
        const d = { '↑': 'ზევით', '↓': 'ქვევით', '→': 'გვერდზე' }
        return `〰 32 × 128 ურთიერთქმედება: მოკლე მრუდი (32) მიდის ${d[s[0]]}, გრძელი (128) — ${d[s[1]]}`
          + `${s.startsWith('↓↑') ? ' → უკუსვლა ზრდის შიგნით' : s.startsWith('↑↓') ? ' → ასხლეტა ვარდნის შიგნით' : ''}\n`
          + `ბოლო ბარი: 32-ზე ${b.fu_z > 0 ? '+' : ''}${b.fu_z}σ · 128-ზე ${b.fu2_z > 0 ? '+' : ''}${b.fu2_z}σ`
          + `${s.includes('⇈') ? ' → ორივე მასშტაბზე ზემოთაა გაჭიმული' : s.includes('⇊') ? ' → ორივე მასშტაბზე ქვემოთაა ჩავარდნილი' : s.includes('⇅') ? ' → მოკლე გადახრა გრძელის საწინააღმდეგოა' : ''}\n`
          + `მრუდის დახრა ბოლო ბარზე: 32 → ${b.fu_sl} %/ბარი · 128 → ${b.fu2_sl} %/ბარი\n`
          + 'აღწერაა, გაუზომავი. დააჭირე ბარს → chart-ზე ორივე მრუდი (იისფერი 32, ცისფერი 128).'
      }
      return `〰 FURIE·128 — ბოლო 128 ბარის საუკეთესო ფორმულა: ${FU_NAME[b.fu2]}\n`
        + `დამთხვევა R² ${b.fu2_r2} % · ტიპური გადახრა ±${b.fu2_rms} % · ბოლო ბარი ${b.fu2_z > 0 ? '+' : ''}${b.fu2_z}σ ფორმულიდან\n`
        + `${b.fu2_per ? `რხევა: პერიოდი ${b.fu2_per} ბარი · ფაზა ${FU_PH[b.fu2_ph] ?? b.fu2_ph}\n` : ''}`
        + `ყველა ფორმულის R²: ${Object.entries(b.fu2_all || {}).map(([k, v]) => `${FU_SYM[k]} ${v}`).join(' · ')}\n`
        + `პროგნოზის ტესტი: (${FU_NAME[b.fu2_tr] ?? b.fu2_tr}) პირველ 123 ბარზე → ბოლო 5: skill ${b.fu2_sk > 0 ? '+' : ''}${b.fu2_sk} % vs "ფასი უცვლელი".`
    },
    chipCls: (s, b) => {
      if (s === b?.fu_x) return s.length > 2 ? 'bg-amber-700 text-amber-50 font-bold' : s.startsWith('↓↑') || s.startsWith('↑↓') ? 'bg-cyan-900 text-cyan-100' : 'bg-slate-700 text-slate-200'
      const z = Math.abs(b?.fu2_z ?? 0), r2 = b?.fu2_r2 ?? 0
      if (z >= 2) return 'bg-amber-700 text-amber-50 font-bold'
      return r2 >= 90 ? 'bg-cyan-800 text-cyan-50' : r2 >= 70 ? 'bg-slate-700 text-slate-200' : 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  {
    // 〰 FURIE ×4 (2026-11-04, user "otxive"): direction of the 12 · 32 · 64 · 128 fitted curves at the bar (short → long)
    // + ⇊k / ⇈k when k ≥ 2 scales see the bar ≥ 2σ below / above their curve (fu_x4).
    key: 'furiex4',
    label: '〰 FURIE ×4',
    getSigs: (b) => (b.fu_x4 ? [b.fu_x4, ...(b.fu_u64w ? ['⚠U64'] : [])] : []),
    sigTitle: (s, b) => {
      if (s === '⚠U64') return '⚠ U64 + 12↑32↑ — გვიანი შესვლის გაფრთხილება (აღწერა, არა სიგნალი).\n'
        + '64-ბარიანი მრუდი ჯერ ეცემა, მაგრამ ზევით იხრება („გრძელი U-შემობრუნება“), 12 და 32 კი უკვე ზევით მიდიან.\n'
        + 'FURIE_U64_V1 (2026-11-07, post-hoc): ამ მდგომარეობაში 60-დღიანი ჭარბი −0.30 / −0.20 / −0.27 (2004-12 / 2013-21 / 2022-26).\n'
        + 'ტესტირებული ვეტო არ არის — forward-ით უნდა შემოწმდეს. ჩარტზე: ⚠ ბარის ზემოთ, მდგომარეობის პირველ დღეს.'
      if (!b?.fu_x4) return ''
      const d = { '↑': 'ზევით', '↓': 'ქვევით', '→': 'გვერდზე' }
      const zs = [['12', b.fu12_z], ['32', b.fu_z], ['64', b.fu64_z], ['128', b.fu2_z]]
      return '〰 FURIE ×4 — მრუდების მიმართულება ბოლო ბარზე (მოკლე → გრძელი):\n'
        + [...s].slice(0, 4).map((c, i) => `${zs[i][0]} → ${d[c]} (${zs[i][1] > 0 ? '+' : ''}${zs[i][1]}σ)`).join(' · ') + '\n'
        + `${s.includes('⇊') ? `${s.slice(-1)} მასშტაბზე ბარი 2σ-ზე მეტით ქვემოთაა ჩავარდნილი\n` : s.includes('⇈') ? `${s.slice(-1)} მასშტაბზე ბარი 2σ-ზე მეტით ზემოთაა გაჭიმული\n` : ''}`
        + 'აღწერაა, გაუზომავი. დააჭირე ბარს → chart-ზე ოთხივე მრუდი (ვარდისფერი 12, იისფერი 32, მწვანე 64, ცისფერი 128) + ნარინჯისფერი 192 (≈ EMA34, row-ში არ შედის). CSV: FURIE_X4.'
    },
    chipCls: (s) => s === '⚠U64' ? 'bg-amber-950 text-amber-200'
      : s.length > 4 ? 'bg-amber-700 text-amber-50 font-bold'
      : /^↑+$/.test(s) ? 'bg-emerald-900 text-emerald-100' : /^↓+$/.test(s) ? 'bg-rose-950 text-rose-200' : 'bg-slate-700 text-slate-200',
  },
  {
    // 260523 family: AD-FRESH / AD-CLUSTER / WYC / PREBREAK / Pullback / Swing.
    // Matches the chips emitted by collectSignals() in ScannerDataGrid so the
    // ULTRA tab's Signals column and Superchart show the same event surface.
    key: '523',
    label: '523',
    // ⬇ ACC#n (2026-10-25, user "ACC#1 ACC#2 da zolis xazic"): numbered ACC_TR onsets (backend/acc_steps.py); the zone
    // line (onset low) is the chart's ⬇ ACC toggle. Display only — CHIP_CENSUS_V1 veto candidate, forward ACCTR_FWD_V1.
    // HL1, HL2 … after a lower low / LH1, LH2 … after a higher high (user 2026-12-09): the number comes from swing_conf.n
    // (backend number_swings — LL restarts the HL count, EQL is neutral, mirror for highs); wy523 itself keeps the plain chip
    getSigs: (b) => [...(b.acc_step ? [`ACC#${b.acc_step}`] : []), ...(b.wy523 ?? []).map(s => {
      if (s !== 'HL' && s !== 'LH') return s
      const r = (b.swing_conf ?? []).find(x => x.chip === s)
      return r?.n ? `${s}${r.n}` : s
    })],
    sigTitle: (s, b) => s.startsWith('ACC#')
      ? `⬇ ${s} — ACC_TR step ${b?.acc_step} (zone = this bar's low ${b?.acc_zone}). Research (descriptive): onsets did −2.9 (#1) / `
        + `−4.1 (#2) / −5.4 (#3+) pp vs control, ~70 % stopped out at −15 %; 93 % closed below the zone within 60 bars and fell a further `
        + `−30 % (median). Steps sit ~9 bars apart, a down-step ≈ −9 %; the big fall usually comes AFTER the last step. `
        + `A repeat is NOT a bottom. Veto candidate, forward read ACCTR_FWD_V1 ≥ 2027-10-01. CSV: ACC_STEP.`
      : (() => {
        // swing chips sit on the bar they became KNOWN (pivot + 3 bars), not on the pivot candle itself
        const base = s.replace(/^(HL|LH)\d+$/, '$1')
        const r = (b?.swing_conf ?? []).find(x => x.chip === base)
        if (!r) return s
        const side = /L$/.test(base) || base.startsWith('LL') ? 'low' : 'high'
        return `${s} — 3-3 pivot ${side} ${r.price} on ${r.piv_date}, confirmed on this bar (3 bars later: the label is `
          + `shown where it was really knowable).`
          + (r.n ? (base === 'HL' ? ` Higher low #${r.n} since the last lower low (LL).` : ` Lower high #${r.n} since the last higher high (HH).`)
            + ' The count restarts at every LL / HH (also LL·sHL / HH·sLH); an equal low / high (EQL / EQH) neither counts nor restarts it.'
            : '')
          + (r.ref_date ? (s === 'LL·sHL'
            ? ` Lower than the previous pivot low, but still above ${r.ref_price} (${r.ref_date}) — the low that launched the `
              + `last higher high, never broken since → internal LL, structural HL.`
            : ` Higher than the previous pivot high, but still below ${r.ref_price} (${r.ref_date}) — the high that launched `
              + `the last lower low, never broken since → internal HH, structural LH.`) : '')
          + ` Display only — no edge measured on swing labels.`
      })(),
    chipCls: (s) => {
      if (s.startsWith('ACC#')) return s === 'ACC#1' ? 'bg-orange-800 text-orange-50 font-bold ring-1 ring-orange-300'
        : 'bg-red-800 text-red-50 font-bold ring-1 ring-red-300'
      // AD / WYC bullish
      if (s === 'AD-CLU')   return 'bg-orange-800/80 text-orange-100 ring-1 ring-orange-400 font-bold'
      if (s === 'AD-FR')    return 'bg-orange-900 text-orange-300 font-semibold'
      if (s === 'SPRING')   return 'bg-emerald-800/80 text-emerald-100 ring-1 ring-emerald-400 font-bold'
      if (s === 'SOS')      return 'bg-emerald-900 text-emerald-300 font-semibold'
      // WYC bearish
      if (s === 'UTAD')     return 'bg-red-800/80 text-red-100 ring-1 ring-red-400 font-bold'
      if (s === 'SOW')      return 'bg-red-900 text-red-300 font-semibold'
      if (s === 'MKDN')     return 'bg-red-900/70 text-red-300'
      // WYC phase context
      if (s === 'MARKUP')   return 'bg-lime-900 text-lime-300 font-semibold'
      if (s === 'ACC_TR' || s === 'DIST_TR' || s === 'InTR')
                            return 'bg-slate-700 text-slate-200'
      // PREBREAK tiers
      if (s === 'PRIME★')   return 'bg-yellow-700 text-yellow-100 font-bold ring-1 ring-yellow-400'
      if (s === 'READY')    return 'bg-lime-800 text-lime-100 font-semibold ring-1 ring-lime-400'
      if (s === 'WATCH')    return 'bg-cyan-900 text-cyan-300'
      // Pullback / pivots
      if (s === 'LVBO')     return 'bg-sky-800 text-sky-100 font-semibold ring-1 ring-sky-400'
      if (s === 'WVF')      return 'bg-violet-900 text-violet-300 font-semibold'
      // measured league-worst (−7.90/pf 0.84) — red, not teal, since 2026-08-01
      if (s === 'W-PH')     return 'bg-red-900 text-red-300'
      if (s === 'PEN')      return 'bg-rose-900/50 text-rose-300'
      // PREBREAK extra sub-signals (synced with ULTRA)
      if (s === 'PP+RTV')   return 'bg-yellow-900/60 text-yellow-200 font-semibold'
      if (s === 'FLY-C')    return 'bg-lime-900/60 text-lime-200 font-semibold'
      if (s === 'FOLLOW')   return 'bg-green-900/60 text-green-200 font-semibold'
      // Swing classification
      if (/^HL\d*$/.test(s)) return 'bg-emerald-900/60 text-emerald-300 font-semibold'
      if (s === 'LL')       return 'bg-sky-900/60 text-sky-300'
      if (s === 'HH')       return 'bg-lime-900/40 text-lime-200'
      if (/^LH\d*$/.test(s)) return 'bg-red-900/60 text-red-300 font-semibold'
      // internal LL above the protected low = structural HL (and mirror) — green/red outline of the structure it keeps
      if (s === 'LL·sHL')   return 'bg-sky-900/60 text-sky-200 ring-1 ring-emerald-400 font-semibold'
      if (s === 'HH·sLH')   return 'bg-lime-900/40 text-lime-200 ring-1 ring-red-400 font-semibold'
      // equal pivot: same price as the previous pivot (counted as LL / LH) — double bottom / top, not a new extreme
      if (s === 'EQL' || s === 'EQH') return 'bg-slate-800 text-slate-300 ring-1 ring-slate-500'
      return 'bg-md-surface-high text-md-on-surface'
    },
  },
  {
    // 260529 Wyckoff V2 (accumulation cycle) + structure triggers — mirrors
    // ULTRA's "Wyckoff cycle (260529)" chips. Stages: SC→AR→ST→SPR→SOS/JAC→LPS,
    // EVR absorption, plus valid-TR triggers (tSPR/tSOS/tLPS/tEVR).
    key: 'wyck',
    label: 'WYCK',
    getSigs: (b) => b.wyck ?? [],
    chipCls: (s) => {
      if (s === 'SPR' || s === 'tSPR')   return 'bg-teal-800/80 text-teal-100 ring-1 ring-teal-400 font-bold'
      if (s === 'SOS' || s === 'tSOS')   return 'bg-green-800/80 text-green-100 ring-1 ring-green-400 font-bold'
      if (s === 'JAC')                   return 'bg-lime-800 text-lime-100 font-bold'
      if (s === 'LPS' || s === 'tLPS')   return 'bg-blue-900 text-blue-200 font-semibold'
      if (s === 'EVR' || s === 'tEVR')   return 'bg-fuchsia-900 text-fuchsia-300'
      if (s === 'SC')                    return 'bg-red-900 text-red-300'
      if (s === 'AR')                    return 'bg-orange-900 text-orange-300'
      if (s === 'ST')                    return 'bg-purple-900 text-purple-300'
      return 'bg-md-surface-high text-md-on-surface'
    },
  },
  {
    // PRICE × VOLUME — the TradingView "260921_PV_MULTI" script, ported. Nine ordinal shapes read
    // off the last 3-5 daily bars: DIV UPP UPR REV RUP VUP TURN UP4 RE2. Values from
    // /api/studio/pv-multi-marks merged by date (barsPv), 1d only.
    //
    // TWO ROWS, NOT A TOGGLE, for the same reason UDN★ has two: the script offers `close` and
    // `ohlc4` as the price source and they DISAGREE — measured over 2.15M firing sessions, the two
    // agree on only 52.7% of them. A toggle would hide exactly the half that is interesting.
    //
    // DESCRIPTIVE ONLY, and the evidence is specific: PV_MULTI_V1, sealed 2026-09-21, k = 9 →
    // 0 BUILD / 4 VETO_CANDIDATE / 5 NULL, with EVERY cell negative in MINE:
    //   REV −0.909/−0.686 (negative in all four MINE years, dsr_neg 1.000) · RE2 −0.689/−0.320 ·
    //   UPP −0.618/−0.573 (4/4 negative years) · RUP −0.350/−0.316 · the rest NULL.
    // The four VETOes are RECORDED, NOT APPLIED — they cover ~13.6% of bars and applying them is
    // an interaction question with its own k. Never a score input. The chip colour says so: the
    // four VETO codes are rose, the five NULL codes are neutral grey, and nothing here is green.
    key: 'pv',
    label: 'PV',
    getSigs: (b, _prev, src = 'o') => {
      const code = src === 'c' ? b.pv_c : b.pv_o
      return code ? [code] : []
    },
    sigTitle: (sig, b, src = 'o') => {
      const MEAN = {
        DIV:  'price fell 3 bars while volume rose 3 bars',
        UPP:  'price rose 3 bars while volume rose 3 bars',
        UPR:  'volume rose 3 bars and price is above its level 2 bars ago (clean UPP excluded)',
        REV:  'price and volume both fell 3 bars, then both turned up',
        RUP:  'volume contracted 3 bars with day-3 price above day-1, then price and volume turned up',
        VUP:  'volume fell 3 bars while price stayed above its level 2 bars ago',
        TURN: 'price declined then recovered 2 bars, with the script\'s volume turn structure',
        UP4:  'price rose 4 bars while volume expanded, rested, then re-expanded above the prior peak',
        RE2:  'price down-down-up while volume went up-down-up',
      }
      const VERDICT = {
        REV: 'VETO_CANDIDATE — −0.909 MINE / −0.686 VERIFY, negative in all 4 MINE years, dsr_neg 1.000',
        RE2: 'VETO_CANDIDATE — −0.689 MINE / −0.320 VERIFY, dsr_neg 1.000',
        UPP: 'VETO_CANDIDATE — −0.618 MINE / −0.573 VERIFY, negative in all 4 MINE years, dsr_neg 1.000',
        RUP: 'VETO_CANDIDATE — −0.350 MINE / −0.316 VERIFY, negative in all 4 MINE years, dsr_neg 0.996',
      }
      const other = src === 'c' ? b.pv_o : b.pv_c
      const otherName = src === 'c' ? 'ohlc4' : 'close'
      return `${sig} (price = ${src === 'c' ? 'close' : 'ohlc4'}) — ${MEAN[sig] || ''}\n`
           + `${otherName}: ${other || 'no shape'}${other && other !== sig ? '  ← the two sources disagree on this bar' : ''}\n\n`
           + `sealed verdict: ${VERDICT[sig] || 'NULL — no effect that replicated'}\n`
           + 'PV_MULTI_V1, k = 9: 0 BUILD / 4 VETO_CANDIDATE / 5 NULL, every cell negative in MINE.\n'
           + 'Descriptive only — recorded, not applied. Never a ranking input.'
    },
    // No green anywhere: the best of these nine was NULL and four are VETO candidates, so a colour
    // that reads as strength would contradict the evidence printed in the tooltip.
    chipCls: (s) => (['REV', 'RE2', 'UPP', 'RUP'].includes(s)
      ? 'bg-rose-900/60 text-rose-200 font-bold'
      : 'bg-md-surface-high text-md-on-surface-var'),
  },
  {
    // VOL ECHO — the TradingView "260925_VOL_ECHO" script ported at its defaults (vol_echo_build.py
    // → data/vol_echo_signals.parquet, /api/studio/vol-echo-marks merged by date as barsVe), 1d only.
    // VE echo · Q quiet in the zone · R low volume after a breakdown · ▲/▼ release (1-3) ·
    // BO▲/BOV▲ BD▼/BDV▼ breakout · ● spike (every spike bar) · ⛔QR▲ the QR_REL_V1 veto shape. 2026-11-23 (user: only what is
    // known at the bar's close): SPK is no longer drawn back onto the spike bar (Pine hindsight) — the first echo is said in VE's tooltip.
    // DESCRIPTIVE ONLY: every long study NULL (LONG_V1 0/274, LONG_2326 0/286, TRADE_V1 0/9);
    // QR_REL_V1 veto (−1.40 pp VERIFY when found) — ❌ NOT reproduced by AUDIT_ATR_V1 (−0.01 pp) — recorded, not applied.
    key: 've',
    label: 'ECHO',
    chipCols: 2,
    getSigs: (b) => {
      const out = []
      if (b.ve_echo) out.push('VE')
      if (b.ve_q) out.push('Q')
      if (b.ve_r) out.push('R')
      if (b.ve_rel_up) out.push(`▲${b.ve_rel_n ?? ''}`)
      if (b.ve_rel_dn) out.push(`▼${b.ve_rel_n ?? ''}`)
      if (b.ve_bov) out.push('BOV▲'); else if (b.ve_bo) out.push('BO▲')
      if (b.ve_bdv) out.push('BDV▼'); else if (b.ve_bd) out.push('BD▼')
      if (b.ve_qr_rel_veto) out.push('⛔QR▲')
      if (b.ve_spike && !b.ve_echo) out.push('●')
      return out
    },
    sigTitle: (sig, b) => {
      const base = b.ve_text ? `${b.ve_text}\n\n` : ''
      const T = {
        VE: `ECHO — volume within ±40% of an earlier spike, in the same price zone, ${b.ve_echo_gap ?? '?'} bars later (${b.ve_echo_col || ''}, ×${b.ve_echo_vr ?? '?'} of the spike's volume).${b.ve_spk ? ' First echo of that spike.' : ''}`,
        Q: 'QUIET — closes inside the armed echo zone on volume ≤ 0.8 × the 20-bar median.',
        R: 'R — volume ≤ 0.8 × median within 20 bars after BD▼ / BDV▼.',
        '●': 'Spike — volume ≥ 1.5 × the 20-bar median (the origin the script remembers).',
        '⛔QR▲': 'QR_REL_V1 veto — yesterday Q∧R, today the first ▲ release. ❌ NOT REPRODUCED (AUDIT_ATR_V1, 2026-09-29): on current data −0.01 pp all years (−0.53 2021-23 / +0.42 2024-26); the original −1.82 / −1.40 pp no longer holds. Recorded, NOT applied.',
      }
      const t = T[sig]
        || (sig.startsWith('▲') ? `RELEASE ▲${b.ve_rel_n} — green bar with volume > SMA20 after ${b.ve_rel_q} quiet bar(s).`
        : sig.startsWith('▼') ? `RELEASE ▼${b.ve_rel_n} — red bar with volume > SMA20 after ${b.ve_rel_q} quiet bar(s).`
        : sig.startsWith('BO') ? `${sig} — first green candle that opens AND closes above the zone, ${b.ve_bo_age} bars after the echo${sig === 'BOV▲' ? `, volume ×${b.ve_bov_x ?? '?'} of SMA20` : ''}.`
        : sig.startsWith('BD') ? `${sig} — first red candle that opens AND closes below the zone, ${b.ve_bo_age} bars after the echo${sig === 'BDV▼' ? `, volume ×${b.ve_bov_x ?? '?'} of SMA20` : ''}.`
        : '')
      return `${base}${t}\n\nDescriptive only — VOL_ECHO long studies NULL; the ⛔QR▲ veto did not reproduce in AUDIT_ATR_V1. Never a ranking input.`
    },
    chipCls: (s) => (
      s === 'VE' ? 'bg-cyan-900/60 text-cyan-200'
      : s === 'Q' ? 'bg-purple-900/60 text-purple-200'
      : s === 'R' ? 'bg-orange-900/60 text-orange-200'
      : s.startsWith('▲') ? 'bg-green-900/60 text-green-200'
      : s.startsWith('▼') ? 'bg-red-900/60 text-red-200'
      : s === 'BOV▲' ? 'bg-blue-950/80 text-blue-200 font-bold'
      : s === 'BO▲' ? 'bg-blue-900/60 text-blue-200'
      : s === 'BDV▼' ? 'bg-purple-950/80 text-fuchsia-200 font-bold'
      : s === 'BD▼' ? 'bg-fuchsia-900/60 text-fuchsia-200'
      : s === '⛔QR▲' ? 'bg-rose-900/70 text-rose-200 font-bold'
      : 'bg-md-surface-high text-md-on-surface-var'),
  },
  {
    // L-BAL — the TradingView "260906_LTF_L_COUNT" label, ported. Per 1D session, from its 26
    // 15m bars: UDN = effort line (L34+L3 vs L46), UDN+ = labelled 15m bars by their own candle;
    // then the agreement marks ★ divergence · ★★ conflict · ★★★ half-up · ○○○ half-down · XXX
    // double-neutral. First chip = the two letters ("U·D+"), then one chip per mark. Values come
    // from /api/studio/lbal-marks merged by date (barsLbal), 1d only. DESCRIPTIVE ONLY —
    // INTRADAY_EFFORT_BALANCE_V1 closed 16/16 NULL; never a score input.
    key: 'lbal',
    label: 'UDN★',
    // TWO ROWS, NOT A TOGGLE (user, 2026-09-10). The V and ALL counting modes are not two views of
    // the same number — they DISAGREE on individual bars, and the disagreement is the reading:
    // AMD 2026-03-30 is N·D+ ○○○ counting only volume-confirmed 15m bars, and D·D+ with no mark
    // counting all of them. A toggle shows one and hides the other, so the Superchart renders both
    // as independent rows (UDN★V / UDN★all) and the shared switch is left to the chart line and
    // the Ultra chips, which have their own copies of it.
    // The two letters print on EVERY session that has a state ("U·U+", "D·D+" included) — the
    // TradingView label prints both lines on every bar (user, 2026-09-06).
    getSigs: (b, _prev, mode = 'V') => {
      const udn = lbalPick(b, 'udn', mode), udnC = lbalPick(b, 'udn_c', mode)
      if (!udn) return []
      const out = [`${udn}·${udnC}+`]
      for (const m of String(lbalPick(b, 'marks', mode) || '').split(' ')) if (m) out.push(m)
      return out
    },
    sigTitle: (s, b, mode = 'V') => {
      const other = mode === 'V' ? 'ALL' : 'V'
      const P = (k) => lbalPick(b, k, mode), O = (k) => lbalPick(b, k, other)
      const head = (mode === 'V'
                      ? `V mode — only 15m bars with volume > SMA20 (${b.lbal_nv_bars ?? '?'} of ${b.lbal_n_bars ?? '?'})\n`
                      : `ALL mode — every labelled 15m bar (${b.lbal_n_bars ?? '?'} bars)\n`)
                 + `UDN (effort · L34+L3 vs L46) ${P('udn')} ${P('n_pos')}:${P('n_neg')}\n`
                 + `UDN+ (candle · labelled 15m bars) ${P('udn_c')} ${P('n_pos_c')}:${P('n_neg_c')}\n`
                 + `daily candle ${b.lbal_colour}\n`
                 + (O('text') ? `${other === 'V' ? 'V bars only' : 'all bars'}: ${O('text')}${O('marks') ? ' ' + O('marks') : ''}\n` : '')
      const meaning = {
        '★':   '★ divergence — UDN opposes the daily candle',
        '★★':  '★★ conflict — D & U+ / U & D+',
        '★★★': '★★★ half-up — U & N+ / N & U+',
        '○○○': '○○○ half-down — D & N+ / N & D+',
        'XXX': 'XXX double-neutral — N & N+',
      }
      const marks = P('marks')
      return head + (meaning[s] || (marks ? `marks: ${marks}` : 'lines agree with the candle — no mark'))
           + '\n\nDescriptive only (research family closed NULL).'
    },
    chipCls: (s) => {
      if (s === '★')   return 'bg-yellow-900/60 text-yellow-200 font-bold'
      if (s === '★★')  return 'bg-orange-900/60 text-orange-200 font-bold'
      if (s === '★★★' || s === '○○○') return 'bg-sky-900/60 text-sky-200 font-bold'
      if (s === 'XXX') return 'bg-md-surface-high text-gray-300'
      return 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  {
    // SHAPE × CONTEXT — the TradingView "260910_SHAPE_CTX" script, ported. One label per bar under
    // the Pine display priority (MTH > CL4 > MID > EXP > CON > LST > WRP) with the ↑↓ arrow on the
    // swallow shapes, then the context legs. Values from /api/studio/shapectx-marks merged by date
    // (barsShape), 1d only.
    //
    // DESCRIPTIVE ONLY, and the evidence is unusually specific here — four sealed families,
    // k = 21, 0 BUILD:
    //   · MOTHER_V1        4 NULL + 1 VETO; RSI<35 was the WORST cell, not the best → ⛔KNF
    //   · SHAPE_CLUSTER_V1 NO_CLUSTER was the BEST cell and 🎯🔁 the WORST, MONOTONE decay
    //   · SHAPE_GATE_V1    a cluster before a book edge does NOT damage it (NOT_A_SUPPRESSOR)
    //   · SWALLOW_DIR_V1   LST↑ = −0.63 MINE / −0.47 VERIFY, 0/4 yrs, DSR_neg 0.998 → a VETO
    // So 🎯🔁 is NOT a strength mark: more clustering measured worse. The only chip with
    // two-window evidence is ⛔LST↑, and it says do not buy. Never a score input.
    key: 'shape',
    label: 'SHAPE',
    chipCols: 2,          // a label + up to four legs; one per line made this the tallest row
    // The Pine prints a label ONLY on a bar where a shape fired (`show = anyShape and ...`), and the
    // legs 📍🧱🏆🎯🔁 are part of THAT label, not standalone marks. Emitting them on every bar put
    // 🧱🏆 on ~70% of columns (214 of 300) when any_shape is only ~16% of bars — visual noise, and a
    // silent divergence from the chart the row is supposed to mirror. Shape bars only.
    getSigs: (b) => {
      if (!b.shape || !b.shape_label) return []
      const out = [b.shape_label]
      if (b.shape_lstup_veto) out.push('⛔LST↑')
      if (b.shape_veto) out.push('⛔KNF')
      if (b.shape_grade === 2) out.push('💨')
      else if (b.shape_grade === 0) out.push('⛔dry')
      if (b.shape_sweet) out.push('✅swt')
      if (b.shape_floor) out.push('📍')
      if (b.shape_key) out.push('🧱')
      if (b.shape_rs) out.push('🏆')
      if (b.shape_by_fam) out.push('🎯')
      if (b.shape_by_den) out.push('🔁')
      return out
    },
    sigTitle: (s, b) => {
      const name = { MTH: 'MOTHER  b1 ⊂ q1 · b2 ⊂ q1 · close > q1 top',
                     CL4: 'COIL4  b1 ⊂ b2 · b2 touches q1 · close > q1 top',
                     MID: 'MIDNEST  b1 ⊂ b2 ⊃ b3', EXP: 'EXPAND  b1 ⊂ b2 ⊂ b3',
                     CON: 'CONTRACT  b2 ⊂ b1 · b3 ⊂ b2', LST: 'LASTNEST  b1 ⊂ b3 · b2 ⊂ b3',
                     WRP: 'WRAP  b1 ⊂ b3 (minus LASTNEST / EXPAND)' }[b.shape_code] || ''
      const head = (b.shape_label ? `${b.shape_label} — ${name}\n` : '')
        + (b.shape_can_dir
             ? `${b.shape_dir_up ? '↑ closed ABOVE' : b.shape_dir_dn ? '↓ closed BELOW' : 'flat'} the engulfed body\n`
             : '')
        + `effort ${b.shape_grade ?? '?'}/2${b.shape_vr != null ? ` · vol ${b.shape_vr.toFixed(2)}×avg20` : ''}\n`
        + `rsi ${b.shape_rsi != null ? Math.round(b.shape_rsi) : '?'} (${b.shape_band || '?'}) · pos ${b.shape_pos20 != null ? Math.round(b.shape_pos20 * 100) : '?'}% · touches ${b.shape_touches ?? 0}\n`
        + `🎯 families ${b.shape_cl_fam ?? 0}/3 · 🔁 bars ${b.shape_cl_bars ?? 0}/4  (10-bar window ending here)\n\n`
      const meaning = {
        '⛔LST↑': '⛔ LST↑ — a GREEN bar swallowing both prior bodies. The one shape cell with\n'
                + 'two-window evidence: −0.63 MINE / −0.47 VERIFY, 0 of 4 positive years,\n'
                + 'worst year −3.41, DSR_neg 0.998 over 29,911 trades. This is a VETO — do not buy it.',
        '⛔KNF': '⛔ KNIFE — MOTHER / COIL4 fired while rsi < 35. MOTHER_V1 measured this cell at\n'
              + '−3.54 / −2.04, 0 of 4 positive years: a breakout close while still deeply\n'
              + 'oversold is a dead cat, the opposite of the original hypothesis.',
        '🎯': '🎯 DIVERSITY — ≥3 of the 4 shape families in the last 10 bars.\n'
            + '⚠ NOT a strength mark here. SHAPE_CLUSTER_V1 measured the ladder MONOTONE and\n'
            + 'DOWNWARD: NO_CLUSTER −0.13 was the BEST cell, 🎯🔁 −0.68 the WORST (0/4 yrs).',
        '🔁': '🔁 DENSITY — ≥4 of the last 10 bars carried a shape.\n'
            + 'Measured no different from 🎯 (−0.27 vs −0.19): the two marks read differently on a\n'
            + 'chart but did not behave as different predictive axes.',
        '💨': '💨 absorbed — volume ≥1.5×avg20 on a range ≤1 ATR. The only SCORED axis in the script.',
        '⛔dry': '⛔ dry — volume <0.7×avg20.',
        '✅swt': '✅ the 2-3× inverted-U volume band (project_volume_magnitude).',
        '📍': '📍 FLOOR — close in the bottom 35% of the 20-bar range. CONTEXT ONLY:\n'
            + 'corr(pos20, rsi) = +0.908, so scoring it would score rsi twice.',
        '🧱': '🧱 KEY — ≥2 bars in the last 40 whose low sits within 0.5 ATR of the 20-bar low.',
        '🏆': '🏆 RS intact — close/SPY above its EMA200. Cross-sectional: a badge, not a per-chart score.',
      }
      return head + (meaning[s] || name || 'shape reading')
           + '\n\nDescriptive only — 4 sealed families, k = 21, 0 BUILD.'
    },
    chipCls: (s) => {
      if (s === '⛔LST↑' || s === '⛔KNF') return 'bg-red-900/70 text-red-100 font-bold'
      if (s === '🎯' || s === '🔁') return 'bg-md-surface-high text-gray-400'
      if (s === '💨') return 'bg-emerald-900/60 text-emerald-200'
      if (s === '⛔dry') return 'bg-md-surface-high text-red-300'
      if (s === '✅swt') return 'bg-emerald-900/40 text-emerald-300'
      if (/^(MTH|CL4|MID|EXP|CON|LST|WRP)/.test(s)) return 'bg-indigo-900/60 text-indigo-100 font-bold'
      return 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  {
    // L-VX — the TradingView "260906_WLNBB_L34_L46_VX_CHART" script, ported. The daily L34 / L46
    // graded V (volume > SMA20) · VL / VH (a lower TF echoes the plain / V label) · VX (15m AND
    // 60m both echo). Chip from tier V upward; the plain daily label is in the L row already.
    // Values from /api/studio/lvx-marks merged by date (barsLvx), 1d only. Descriptive only.
    key: 'lvx',
    label: 'L-VX',
    getSigs: (b) => (b.lvx_label && b.lvx_tier >= 1) ? [b.lvx_label] : [],
    sigTitle: (s, b) => {
      const lv = (n) => n === 2 ? 'H (an L·V bar inside)' : n === 1 ? 'L (a plain bar inside)' : '- (none)'
      return `${b.lvx_label} — daily ${b.lvx_fam}, volume > SMA20: ${b.lvx_v ? 'yes' : 'no'}\n`
           + `15m: ${lv(b.lvx_lv15)} · ${b.lvx_n15} plain / ${b.lvx_nv15} V bars of ${b.lvx_bars15}\n`
           + `60m: ${lv(b.lvx_lv1h)} · ${b.lvx_n1h} plain / ${b.lvx_nv1h} V bars of ${b.lvx_bars1h}\n`
           + `daily candle ${b.lvx_colour}\n\n`
           + 'V = daily volume > SMA20 · VL = one lower TF has a plain bar · VH = one lower TF has a V bar · '
           + 'VX = both 15m and 60m echo.\nDescriptive only (same standing as L-BAL).'
    },
    chipCls: (s) => {
      if (s === 'L34VX') return 'bg-lime-800/80 text-lime-200 font-bold ring-1 ring-lime-400'
      if (s === 'L34VH') return 'bg-green-800/80 text-green-200 font-bold'
      if (s.startsWith('L34')) return 'bg-green-900/70 text-green-300 font-semibold'
      if (s === 'L46VX') return 'bg-orange-800/80 text-orange-100 font-bold ring-1 ring-orange-400'
      if (s === 'L46VH') return 'bg-orange-900/80 text-orange-200 font-bold'
      return 'bg-red-900/70 text-red-300 font-semibold'
    },
  },
  {
    // OVD daily map — the TradingView "260904_OVD_4_VOLUME_LOGICS_DAILY_MAP" script ported for
    // display: OB opening build · RC prior-HV reclaim · CD close dominance · HO handoff (·30/·60)
    // · NM? near-miss proxy. From /api/studio/ovdmap-marks merged by date (barsOvd), 1d only.
    // Descriptive only — the sealed OVD research family closed 0 BUILD / 0 VETO.
    key: 'ovd',
    label: 'OVD',
    getSigs: (b) => String(b.ovdmap_tokens || '').split(' ').filter(Boolean),
    sigTitle: (s, b) => {
      const meaning = {
        'OB·30': 'Logic 1 · opening build — both opening 30m windows\' same-slot RVOL rose 3 sessions in a row',
        'OB·60': 'Logic 1 · opening build — opening-60m same-slot RVOL rose 3 sessions in a row',
        'RC·30': 'Logic 2 · prior-HV reclaim — both opening 30m windows ≥ the nearest HV-decline event (6..30 sessions back)',
        'RC·60': 'Logic 2 · prior-HV reclaim — opening 60m ≥ the nearest HV-decline event\'s opening 60m',
        'CD·30': 'Logic 3 · close dominance — 5-day decline, last-30m RVOL > 1, last 30m ≥ first 30m',
        'CD·60': 'Logic 3 · close dominance — 5-day decline, last-60m RVOL > 1, last 60m ≥ first 60m',
        'HO·30': 'Logic 4 · handoff — yesterday\'s heavy last 30m (in a decline) carried into today\'s first 30m (0.80..1.25×)',
        'HO·60': 'Logic 4 · handoff — yesterday\'s heavy last 60m (in a decline) carried into today\'s first 60m (0.80..1.25×)',
        'NM?':   'near-miss proxy — reclaim60 in [0.50, 0.75) and all four opening 15m slots RVOL > 1',
      }
      const f = (x) => (x == null ? '—' : Number(x).toFixed(2))
      return `${meaning[s] || s}\n\nrvO60 ${f(b.ovdmap_rv_o60)} · rvC60 ${f(b.ovdmap_rv_c60)} · `
           + (b.ovdmap_event_k ? `reclaim60 ${f(b.ovdmap_reclaim60)} (event ${b.ovdmap_event_k}d back)` : 'no HV event 6..30d back')
           + ` · handoff60 ${f(b.ovdmap_handoff60)}\nsame-slot RVOL = value / median of the last 20 full sessions\n\n`
           + 'Descriptive only — the sealed OVD research family closed 0 BUILD / 0 VETO.'
    },
    chipCls: (s) => {
      if (s.startsWith('OB')) return s.endsWith('60') ? 'bg-blue-900/70 text-blue-200 font-bold' : 'bg-cyan-900/70 text-cyan-200 font-semibold'
      if (s.startsWith('RC')) return s.endsWith('60') ? 'bg-green-900/70 text-green-200 font-bold' : 'bg-lime-900/70 text-lime-200 font-semibold'
      if (s.startsWith('CD')) return s.endsWith('60') ? 'bg-red-900/70 text-red-200 font-bold' : 'bg-orange-900/70 text-orange-200 font-semibold'
      if (s.startsWith('HO')) return s.endsWith('60') ? 'bg-violet-900/70 text-violet-200 font-bold' : 'bg-fuchsia-900/70 text-fuchsia-200 font-semibold'
      return 'bg-yellow-900/70 text-yellow-200 font-semibold'
    },
  },
  {
    // VOL7 — the TradingView "260829 • 7-Level Volume MR + Sigma" script ported for display. Chip 1
    // = "M4·σ5" (median-ratio level · sigma level) on EVERY bar, coloured by the MR level; then the
    // marks: Σ+/MR+ divergence, ▲+2 ▼−2 skips, ◆+3 ◆−3 big jumps, VB2, SHIFT↑/↓. M5/M6 are the
    // script's B/VB, not the WLNBB bucket. From /api/studio/vol7-marks (barsVol7), 1d only. Descriptive.
    key: 'vol7',
    label: 'VOL7',
    getSigs: (b) => {
      if (!b.vol7_label) return []
      const out = [b.vol7_label]
      for (const m of String(b.vol7_marks || '').split(' ')) if (m) out.push(m)
      return out
    },
    sigTitle: (s, b) => {
      const meaning = {
        'M0': 'extreme low volume — < 0.40× the 20-day median',
        'MR+': 'median-ratio level ≥ 2 above the sigma level (spiky window inflates σ)',
        'Σ+': 'sigma level ≥ 2 above the median-ratio level (quiet, uniform window makes σ tiny — σ-based labels over-rate this bar)',
        '▲+2': 'volume regime skipped UP two levels vs yesterday', '▼−2': 'volume regime skipped DOWN two levels vs yesterday',
        '◆+3': 'BIG volume jump UP (≥ 3 levels vs yesterday)', '◆−3': 'BIG volume jump DOWN (≥ 3 levels vs yesterday)',
        'VB2': 'new extreme-volume (M6) event ≥ 6 bars after the previous VB (VBs within 2 bars = one event)',
        'SHIFT↑': 'bullish regime shift — VB2 after a ≥ 3% 10-day decline, then a green close above the VB range within 5 bars',
        'SHIFT↓': 'bearish regime shift — VB2 after a ≥ 3% 10-day rise, then a red close below the VB range within 5 bars',
      }
      const f = (x, nd = 2) => (x == null ? '—' : Number(x).toFixed(nd))
      const head = `M${b.vol7_mr} = ${f(b.vol7_ratio)}× the 20-day median (M0 <0.4 · M1 <0.7 · M2 <1 · M3 <1.5 · M4 <2.5 · M5 <5 · M6 ≥5)\n`
                 + `σ${b.vol7_sg} = BB(volume,20,1) level (σ5 = +1σ..+2σ, σ6 ≥ +2σ) · consensus ${b.vol7_cons || '±1'}\n`
                 + `level vs yesterday ${b.vol7_trans > 0 ? '+' : ''}${b.vol7_trans ?? 0}` + (b.vol7_prior_move != null ? ` · prior 10d move ${f(b.vol7_prior_move, 1)}%` : '') + '\n'
      return head + (meaning[s] ? `\n${s}: ${meaning[s]}` : (b.vol7_mr >= 5 ? `\nM${b.vol7_mr} is the script's ${b.vol7_mr === 6 ? 'VB' : 'B'} — NOT the app's WLNBB bucket` : ''))
           + '\n\nDescriptive only; SHIFT is an unstudied setup marker.'
    },
    chipCls: (s, b) => {
      if (s === b.vol7_label) {
        const m = b.vol7_mr
        return m === 6 ? 'bg-red-900/70 text-red-200 font-bold' : m === 5 ? 'bg-orange-900/70 text-orange-200 font-bold'
             : m === 4 ? 'bg-yellow-900/50 text-yellow-200' : m === 0 ? 'bg-gray-800 text-gray-400' : 'bg-md-surface-high text-md-on-surface-var'
      }
      if (s === 'SHIFT↑') return 'bg-lime-800/80 text-lime-100 font-bold ring-1 ring-lime-400'
      if (s === 'SHIFT↓') return 'bg-red-800/80 text-red-100 font-bold ring-1 ring-red-400'
      if (s === 'VB2') return 'bg-purple-900/70 text-purple-200 font-bold'
      if (s === '◆+3') return 'bg-lime-800/80 text-lime-200 font-bold'
      if (s === '◆−3') return 'bg-red-800/80 text-red-200 font-bold'
      if (s === '▲+2') return 'bg-lime-900/70 text-lime-300'
      if (s === '▼−2') return 'bg-red-900/70 text-red-300'
      if (s === 'Σ+') return 'bg-orange-900/70 text-orange-200 font-semibold'
      if (s === 'MR+') return 'bg-cyan-900/70 text-cyan-200 font-semibold'
      return 'bg-gray-800 text-gray-400'
    },
  },
  {
    // V4 — flat baseline (user-directed FIRST PASS, 2026-09-23): 5 points per SIG_GROUPS entry
    // that fires on this bar, no weighting, no correlation control, UNMEASURED. Same catalog and
    // evaluator as the Ultra screener's V4 column (src/lib/v4Score.js) — not a second definition.
    // Placed directly after VOL7 (user's own placement).
    //
    // ⚠️ Not yet verified numerically identical to the Ultra screener for the same ticker/day —
    // see the caveat on barsV4 above. >45 = green is the user's OWN threshold for their OWN
    // all-5 weight map (restored 2026-09-24 after a one-day book-verdict trial —
    // research_out/V4_BOOK_WEIGHTS_V1.md). V4_HISTORY_V1 measured this map as a signal counter
    // with no forward-return ordering, so the colour is a preference, not an empirical zone.
    // Same cut as the Ultra screener's V4 column (ScannerDataGrid.jsx).
    key: 'v4',
    label: 'V4',
    // v4_score is often exactly 0 right now (every weight starts at 0) — a plain truthy
    // check would hide the chip on every such bar. Show it whenever a signal fired at all,
    // so the tooltip's fired-list stays visible while the user is still assigning weights.
    getSigs: (b) => (b.v4_fired_labels?.length ? [String(b.v4_score)] : []),
    sigTitle: (sig, b) => {
      const labels = (b.v4_fired_labels || []).join(' \u00b7 ')
      return `V4 = ${sig} (sum of per-signal weights, ${b.v4_fired_labels?.length ?? 0} signals fired today; `
           + `bullish +5 / bearish −5 / duplicates and composites 0 — src/lib/v4Weights.js)\n`
           + (labels ? `fired: ${labels}\n\n` : '\n')
           + 'Each fired signal above shows its label and current weight, e.g. "T2G(5)", "Z2G(-5)".'
    },
    chipCls: (sig, b) => (b?.v4_score > 45
      ? 'bg-green-900 text-green-300 font-mono font-bold ring-1 ring-green-500/60'
      : b?.v4_score < 0
        ? 'bg-red-950 text-red-300 font-mono'          // 2026-10-07: bearish signals now weigh −5
        : 'bg-md-surface-high text-md-on-surface-var font-mono'),
  },
  {
    // V4-U (user 2026-11-02: "erts scores V4, romelSIc Seva unikaluri signalebi, ara ganmeorebadi"): the same fired keys and
    // weights as V4, minus the votes that repeat another fired signal — twins vote once, a broad key nested ≥ 98 % around a
    // narrower fired key does not vote, and (UF, in the tooltip) one vote per co-occurrence family. src/lib/v4Score.js
    // v4Unique + src/lib/v4UniqueMap.json (research_out/v4u_v1/build_map.py, COOCCUR_V3). Display only until V4U_V1 is read.
    key: 'v4u',
    label: 'V4-U',
    getSigs: (b) => (b.v4u && b.v4u.fired ? [String(b.v4u.u100)] : []),
    sigTitle: (sig, b) => {
      const u = b.v4u || {}
      return `V4-U = ${u.u100} (V4 ${b.v4_score}): ${u.votes100} unique votes of ${u.fired} weighted signals fired\n`
           + `UF (one vote per family) = ${u.uf} from ${u.votesF} families\n`
           + (u.dropped?.length ? `not counted (a narrower fired signal already says it): ${u.dropped.join(' · ')}\n` : '')
           + 'Twins (same bars ≥ 98 %) count once. Display only — V4U_V1 compares V4-U with V4 on returns.'
    },
    chipCls: (sig, b) => (b?.v4u?.u100 > 30
      ? 'bg-green-900 text-green-300 font-mono font-bold ring-1 ring-green-500/60'
      : b?.v4u?.u100 < 0
        ? 'bg-red-950 text-red-300 font-mono'
        : 'bg-md-surface-high text-md-on-surface-var font-mono'),
  },
  {
    // V5 — TC score (user, 2026-10-22: "V4 zolis qvemodan V5 … TC da TC-W signalebis score, dadebitebs
    // yvels 5 punqti, uaryofitebs −5"). Flat: +5 per bullish token in 📶 TC and 📶 TC·W on this bar,
    // −5 per bearish one. Weekly tokens count only on the week's stamp bar, exactly where 📶W shows them.
    // UNMEASURED display score — TC_CONVERGENCE_V1 found no outcome effect from TC agreement (0/4).
    key: 'v5',
    label: 'V5',
    getSigs: (b) => {
      const n = (b.tc_bull?.length ?? 0) + (b.tc_bull_w?.length ?? 0) + (b.tc_bear?.length ?? 0) + (b.tc_bear_w?.length ?? 0)
      if (!n) return []
      const s = 5 * ((b.tc_bull?.length ?? 0) + (b.tc_bull_w?.length ?? 0) - (b.tc_bear?.length ?? 0) - (b.tc_bear_w?.length ?? 0))
      return [s > 0 ? `+${s}` : String(s)]
    },
    sigTitle: (sig, b) => {
      const f = (a) => (a?.length ? a.join(', ') : '—')
      return `V5 = ${sig}  (TC score: +5 per bullish, −5 per bearish 📶 TC / 📶 TC·W token on this bar)\n`
           + `daily  ↑ ${f(b.tc_bull)}\ndaily  ↓ ${f(b.tc_bear)}\nweekly ↑ ${f(b.tc_bull_w)}\nweekly ↓ ${f(b.tc_bear_w)}\n\n`
           + 'Unmeasured display score: TC_CONVERGENCE_V1 found no outcome effect from TC agreement (0/4).'
    },
    chipCls: (sig) => {
      const v = Number(sig)
      return v > 0 ? 'bg-green-900 text-green-300 font-mono font-bold'
           : v < 0 ? 'bg-red-950 text-red-300 font-mono font-bold'
           : 'bg-md-surface-high text-md-on-surface-var font-mono'
    },
  },
  {
    // V6-lean (2026-11-10, user "ki, V6-lean gegma momitane" → "ki, daluqe"; V6_LEAN_V1 seal 99ad5e0b2d1c0dcf, result 3b65acf):
    // pre-weighted, nothing fitted — 🏆 sector-RS held ≥ 21 days (anat_rs_age) + 🧊CF Coil-Floor + 🕐DR chip on the EDGE row (0-3).
    // H2 SUPPORTED: inside the day's edge pool V6 ≥ 2 beat the rest by +0.55 (2004-21, placebo p95 +0.45 — mostly the RS part);
    // H1 WEAK over RS alone. Display only; not wired into the Brain.
    key: 'v6',
    label: 'V6',
    getSigs: (b) => {
      const rs = (b.anat_rs_age ?? 0) >= 21, e = b.edges ?? [], cf = e.includes('🧊CF'), dr = e.includes('🕐DR')
      const n = rs + cf + dr
      return n ? [`${n}${rs ? '🏆' : ''}${cf ? '🧊' : ''}${dr ? '🕐' : ''}`] : []
    },
    sigTitle: (s, b) => {
      const age = b?.anat_rs_age ?? 0
      return `V6-lean = ${s[0]} / 3 — 🏆 RS ≥ 21 დღე ${age >= 21 ? `✓ (${age} დღე)` : age ? `✗ (ახალი RS, ${age} დღე — ახალი RS უარესია)` : '✗'} · 🧊 Coil-Floor ${s.includes('🧊') ? '✓' : '✗'} · 🕐 DR ${s.includes('🕐') ? '✓' : '✗'}\n`
        + 'წონები წინასწარ ფიქსირებულია (თითო +1), არაფერი არ არის მორგებული.\n'
        + 'V6_LEAN_V1 (2004-21, ბეჭდიანი): დღის edge-pool-ში V6 ≥ 2 დანარჩენზე +0.55 pp ბაზრის ზემოთ (MINE +0.49 / VERIFY +0.61, 14/18 წ.) — SUPPORTED, '
        + 'მაგრამ უმეტესი 🏆 RS-ის დამსახურებაა (placebo +0.28…+0.45). მარტო RS-თან შედარებით WEAK (+0.19, VERIFY −0.04).\n'
        + 'დონეები: 0 −0.18 · 1 +0.36 · 2 +0.49 · 3 +0.32 (3 < 2 — არა მონოტონური). საუკეთესო წყვილი 🏆+🧊 +0.56; 🕐 DR RS-ზე ≈ 0-ს ამატებს.\n'
        + 'ჩვენებაა, Brain-ში არ არის ჩართული.'
    },
    chipCls: (s) => s[0] === '1' ? 'bg-slate-800 text-slate-300' : 'bg-emerald-900 text-emerald-100 font-bold',
  },
  {
    // 🧩 LS — combined layer score under V5 (user, 2026-10-23: "LS superchartzec damimate V5 scores mere").
    // Per-bar percentile (0-100, that day among liquid names) of ONE frozen LightGBM over physics + VOL7 +
    // UDN★V + L-VX + OVD + T/Z/L (backend/layer_score.py, data/layer_score_hist.parquet). Model trained on 2021-10..2023-12 only (2026-10-23); bars up to ~2023-10
    // were in the TRAINING window (ls_ins) → shown dimmed/italic: those values are in-sample, not evidence.
    key: 'ls',
    label: '🧩LS',
    getSigs: (b) => (b.ls_pct == null ? [] : [String(b.ls_pct)]),
    sigTitle: (sig, b) => `🧩 LS ${sig}/100 — percentile among liquid names that day (model ${b.ls >= 0 ? '+' : ''}${b.ls} pp adj)\n`
      + 'One frozen model over physics ⚛ + VOL7 + UDN★V + L-VX + OVD + T/Z/L — a RANKING AID, not a buy signal.\n'
      + (b.ls_ins ? '⚠ IN-SAMPLE: this bar was inside the training window — the value is a fit, not evidence.'
                  : 'Out-of-sample bar (model trained on 2021-23 only; OOS 2024-26 spread +1.56 pp, mostly from avoiding the bottom quintile). Forward test LAYER_SCORE_FWD_V2 reads ≥ 2027-04-01.'),
    chipCls: (sig, b) => {
      const v = Number(sig)
      const base = v >= 80 ? 'bg-green-900 text-green-300 font-bold' : v >= 60 ? 'bg-emerald-950 text-emerald-300'
                 : v <= 20 ? 'bg-red-950 text-red-300' : 'bg-md-surface-high text-md-on-surface-var'
      return `${base} font-mono${b?.ls_ins ? ' italic opacity-60' : ' ring-1 ring-sky-500/50'}`
    },
  },
  {
    // 🧩 LSG — the user's own pick of display signals, one model (user, 2026-10-23: "LS davtovot rogorca da axali
    // striqoni gavaketot LSG sadac mxolod is signalebi Seva LS dan romlebsac getyvi"). UDN★V ★/★★/★★★/○○○ · VOL7
    // M·σ level, Σ+/MR+/=, ▲▼◆ · L34VX/L46VX · OVD OB·30/60, RC·30/60, NM? · physics TRANSITIONS prev→today on
    // R·regime, E, K, M, S + AD-FRESH ★ + gG1-3 + UTAD/SPRING · full T/Z/L. Trained 2021-10..2023-12 only
    // (backend/layer_score.py train-g). + ATR rank · log price · RSI (user, same day). OOS 2024-01..2026-07: spread
    // +1.72 [+1.37,+2.08] (without ATR/price/RSI it was +0.90), every year > 0, 28/31 months.
    key: 'lsg',
    label: '🧩LSG',
    getSigs: (b) => (b.lsg_pct == null ? [] : [String(b.lsg_pct)]),
    sigTitle: (sig, b) => `🧩 LSG ${sig}/100 — percentile among liquid names that day (model ${b.lsg >= 0 ? '+' : ''}${b.lsg} pp adj)\n`
      + 'Only the signals you picked: ATR rank · price · RSI · UDN★V ★/★★/★★★/○○○ · VOL7 M·σ, Σ+/MR+, ▲▼◆ · L34VX/L46VX · OVD OB/RC/NM? · '
      + 'physics transitions (R·regime, E, K, M, S) + AD ★ + gG + UTAD/SPRING · T/Z/L. A RANKING AID, not a buy signal.\n'
      + (b.ls_ins ? '⚠ IN-SAMPLE: this bar was inside the training window (2021-10..2023-12) — the value is a fit, not evidence.'
                  : 'Out-of-sample bar. OOS 2024-26: top-minus-bottom quintile +1.72 pp (2024 +1.5 · 2025 +2.9 · 2026 +0.2), 28/31 months > 0; '
                    + 'quintiles −1.01 / +0.23 / +0.32 / +0.31 / +0.71 — the bottom is the strongest part. 2026 Mar −4.0. Unsealed.'),
    chipCls: (sig, b) => {
      const v = Number(sig)
      const base = v >= 80 ? 'bg-green-900 text-green-300 font-bold' : v >= 60 ? 'bg-emerald-950 text-emerald-300'
                 : v <= 20 ? 'bg-red-950 text-red-300' : 'bg-md-surface-high text-md-on-surface-var'
      return `${base} font-mono${b?.ls_ins ? ' italic opacity-60' : ' ring-1 ring-violet-500/50'}`
    },
  },
  {
    // TURN·58 — descriptive turn-likelihood gauge (research_out/TURN_SET_V1.md, user "gaakete"
    // 2026-09-27). Only on a 10-bar low. Shown as "n/58": how many of the 58 keys that were
    // enriched at turns in MINE 2021-23 fired in the last 3 bars. Turn likelihood rises with n and
    // replicated in 2024-26, but as a TRADE it did not beat other 10-bar lows — so the colour
    // grades likelihood in neutral tones, never green, and it is never a score input.
    key: 'turn',
    label: 'TURN·58',
    getSigs: (b) => (b.turn_cand ? [`${b.turn_n}/58`] : []),
    sigTitle: (sig, b) => {
      const band = TURN_LIFT.find(([m]) => (b.turn_n ?? 0) >= m)
      return `TURN·58 = ${b.turn_n} of 58 turn-enriched signals in the last 3 bars (this bar is a 10-bar low)\n`
           + (band ? `2024-26: lows with ≥${band[0]} turned ${band[1]}× as often as an average 10-bar low\n`
                   : 'below 20: turn likelihood close to an average 10-bar low\n')
           + `\nmatched: ${(b.turn_keys || []).join(' · ') || '—'}\n\n`
           + '⚠️ Mostly re-states that a low was just printed: controlling for price location, ATR% AND a 10-bar low in t-3..t, TURN·58 ≈ 1.0 at every band (TZL_BOTTOM_SEQ_V1) — the lift above was measured without that control. '
           + 'As a trade these lows did not beat other 10-bar lows. Not a buy signal, never a score input.'
    },
    chipCls: (sig, b) => {
      const n = b?.turn_n ?? 0
      return n >= 28 ? 'bg-amber-900/70 text-amber-100 font-mono font-bold'
           : n >= 20 ? 'bg-amber-950/60 text-amber-200 font-mono'
           : n >= 10 ? 'bg-md-surface-high text-md-on-surface font-mono'
           : 'bg-md-surface-high text-md-on-surface-var font-mono opacity-70'
    },
  },
  {
    // ⟲ROW-TURN — per-row turn-zone tiers (research_out/ROWSEQ_V1.md, user "ki gaakete" 2026-09-28).
    // Each shown row's OWN 5-bar sequence scored with its MINE-selected features; ● = CONFIRMED
    // (MINE q95), ○ = EARLY (q80). ◆V∧M = VOL7 and MTF both confirmed. Turn-zone IDENTIFICATION
    // only: big-move prediction was NULL and same-day return ≈ 0 — neutral colours, never green,
    // never a score input. Frozen spec in lib/rowSeqSpec.json (JS↔research tier parity 100 %).
    key: 'rowseq',
    label: '⟲ROW',
    getSigs: (b) => {
      const t = b.rs_tiers; if (!t) return []
      const out = t.pair ? ['◆V∧M'] : []
      for (const r of ROW_ORDER) if (t[r] === 2) out.push(`${ROW_SHORT[r]}●`)
      for (const r of ROW_ORDER) if (t[r] === 1) out.push(`${ROW_SHORT[r]}○`)
      return out
    },
    sigTitle: (sig, b) => {
      const head = sig === '◆V∧M'
        ? `◆ VOL7 ∧ MTF both CONFIRMED — turn-zone lift ${PAIR_LIFT} (2024-26) after controlling for price location, ATR% and a recent 10-bar low (first published ${PAIR_LIFT_OLD} without the recent-low control). ~0.4 % of bars.`
        : (() => {
            const r = ROW_ORDER.find(x => sig.startsWith(ROW_SHORT[x]))
            return `${r} row turn sequence — ${sig.endsWith('●') ? 'CONFIRMED (top 5 % of MINE scores)' : 'EARLY (top 20 %)'}; confirmed-tier turn-zone lift ${ROW_LIFT[r]} (2024-26) after controlling for price location, ATR% and a recent 10-bar low (first published ${ROW_LIFT_OLD[r]}).`
          })()
      return head + '\n\n⚠️ Mostly re-states that a low was just printed: controlling for price location, ATR% AND a 10-bar low in t-3..t, these rows add ≈ nothing (lift ≈ 1.0-1.1; TZL_BOTTOM_SEQ_V1). '
           + 'Big-move prediction NULL, same-day return ≈ 0. Use: EDGE fires inside a ⟲ROW≥2 zone earned more per trade (timing, EDGE_IN_TURNZONE_V1). Not a buy signal, never a score input.'
    },
    chipCls: (sig) => (sig === '◆V∧M' ? 'bg-amber-800/80 text-amber-50 font-mono font-bold ring-1 ring-amber-400/60'
      : sig.endsWith('●') ? 'bg-amber-950/60 text-amber-200 font-mono font-semibold'
      : 'bg-md-surface-high text-md-on-surface-var font-mono opacity-80'),
  },
  {
    // TOP·58 — the best turn identifiers among the 58 TURN keys (research_out/TURN58_TOP_V1.md, user
    // "damimate eseni oriveshi" 2026-09-28). Pairs first (both keys on in t-2..t), then singles. All 20
    // passed on VERIFY as turn-zone IDENTIFIERS; only the 🕐DR pairs also showed a positive same-day
    // return (descriptive, not path-sim-tested) — they get the brighter chip. Never a score input.
    key: 'top58',
    label: 'TOP·58',
    getSigs: (b) => {
      const t = b.top58; if (!t) return []
      return [...TOP_PAIRS.filter(p => t.pairs.includes(p.code)).map(p => p.label),
              ...TOP_SINGLES.filter(x => t.singles.includes(x.code)).map(x => x.label)]
    },
    sigTitle: (sig) => {
      const p = TOP_PAIRS.find(x => x.label === sig); const x = TOP_SINGLES.find(y => y.label === sig)
      const it = p || x; if (!it) return undefined
      return `${p ? 'TOP pair' : 'TOP single'} ${sig} — on in the last 3 bars. Turn-zone lift ${it.lift} vs a bar with the same price location, ATR% and recent-low status (VERIFY 2024-26, corrected; first published 1.3-2.7 without the recent-low control). `
           + `Same-day return vs the day's other bars, ATR-matched (AUDIT_ATR_V1, VERIFY 2024-26): ${it.sd >= 0 ? '+' : ''}${it.sd.toFixed(2)} pp (descriptive).\n\n`
           + '⚠️ Mostly re-states that a low was just printed: controlling for price location, ATR% AND a 10-bar low in t-3..t, only the 🕐DR family keeps a real increment (1.2-1.33); the rest ≈ 1.0 (TZL_BOTTOM_SEQ_V1). Not path-sim-tested as a setup; not a buy signal, never a score input.'
    },
    chipCls: (sig) => {
      const p = TOP_PAIRS.find(x => x.label === sig)
      if (p && p.sd > 1) return 'bg-amber-700/80 text-amber-50 font-mono font-bold ring-1 ring-amber-300/60'
      if (p) return 'bg-amber-950/60 text-amber-200 font-mono font-semibold'
      return 'bg-md-surface-high text-md-on-surface-var font-mono opacity-80'
    },
  },
  {
    // 🏅 RANK_V1 (2026-09-07, sealed family, user OK): per bar, the fire's expected edge from the A state table
    // as a percentile of THAT day's fires across the universe (last 270 sessions of the warm frame). Bars with
    // no edge fire carry nothing. Values arrive on the bar itself (api_bar_signals), no separate fetch.
    key: 'rank',
    label: '🏅',
    getSigs: (b) => (b.rank_pct != null ? [String(b.rank_pct)] : []),
    sigTitle: (s, b) => `🏅 RANK ${b.rank_pct} — expected edge ${b.rank_edge >= 0 ? '+' : ''}${b.rank_edge} pp vs that day's median · family ${b.rank_fam} · ${b.rank_n} fires that day\n`
                      + 'RANK_V1 state table (family × RSI band × conso × RS × price).\n'
                      + '⚠️ აღწერითია, არ ალაგებს: დალუქულმა B შემოწმებამ (2026-11-19, ახალი ფანჯარა 08-05…08-24, 6,895 ტიკერ-დღე) რიგითობა უკუღმა აჩვენა — '
                      + 'Spearman −0.07, 0/14 დღე დადებითი, ზედა ათეული −4.5 pp საერთო ჯგუფთან. RANK_POOL_V1: ფაიერების შიგნით არაფერი ალაგებს. '
                      + 'ფაიერებს შორის არჩევისთვის ნუ გამოიყენებ.',
    chipCls: (s) => {
      const n = Number(s)
      if (n >= 90) return 'bg-yellow-700 text-yellow-100 font-bold ring-1 ring-yellow-400'
      if (n >= 75) return 'bg-green-900 text-green-200 font-semibold'
      if (n >= 50) return 'bg-md-surface-high text-md-on-surface-var'
      return 'bg-md-surface-high text-md-on-surface-var/50'
    },
  },
  {
    key: 'score',
    label: 'SCORE',
    getSigs: (b) => {
      const fbs = b.final_bull_score ?? 0
      const ss  = b.signal_score ?? 0
      const score = fbs > 0 ? fbs : ss
      // no display threshold (2026-07-18): SCORE = turbo_score (canonical alias), and the
      // separate turbo row was removed as a duplicate — so SCORE must show EVERY value.
      return score > 0 ? [score] : []
    },
    chipCls: (s) => {
      const n = Number(s)
      if (n >= 140) return 'bg-yellow-700 text-yellow-100 font-bold ring-1 ring-yellow-400'
      if (n >= 115) return 'bg-lime-800 text-lime-100 font-bold ring-1 ring-lime-400'
      if (n >= 90)  return 'bg-green-900 text-green-200 font-semibold'
      if (n >= 65)  return 'bg-teal-900 text-teal-300'
      return 'bg-md-surface-high text-md-on-surface-var'
    },
  },
  {
    key: 'prebreak_v3',
    label: 'V3',
    getSigs: (b) => {
      const v = b.prebreak_v3 ?? 0
      return v >= 8 ? [String(v)] : []
    },
    sigTitle: (s, b) => b?.prebreak_v3_reasons || `PreBreakout v3 = ${s}`,
    chipCls: (s) => {
      const n = Number(s)
      if (n >= 35) return 'bg-fuchsia-700 text-fuchsia-100 font-bold ring-1 ring-fuchsia-400'
      if (n >= 25) return 'bg-purple-800 text-purple-100 font-semibold'
      if (n >= 15) return 'bg-indigo-900 text-indigo-200'
      return 'bg-md-surface-high text-md-on-surface-var'
    },
  },
]


// Chip-style signal row (Z/T/L/FLY/... + SCORE/V3) — extracted so the score block can be
// rendered between the L and FLY rows in the screener's column order (2026-07-18).
function ChipRow({ row, bars, hide }) {
  return (
    <tr className="border-t border-white/[0.06] hover:bg-md-surface-high/20">
      <td
        className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                   text-right border-r border-white/[0.08] font-mono whitespace-nowrap"
        style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13, lineHeight: 1 }}>
        {row.label}
      </td>
      {bars.map((b, i) => {
        const sigs0 = row.getSigs(b, bars[i - 1])
        const sigs = hide?.length ? sigs0.filter(s => !hide.includes(s)) : sigs0
        return (
          <td key={i}
            className="px-0 py-px text-center border-r border-white/[0.05] align-top"
            style={{ width: CELL_W, minWidth: CELL_W }}>
            {/* `chipCols: 2` packs the chips two per line instead of one (user, 2026-09-10, for the
                SHAPE row: a label plus four legs was six lines tall and stretched the whole table,
                while one horizontal line would have been unreadable at 64 px). Rows that do not
                set it keep the original single column. */}
            <div className={row.chipCols === 2
                              ? 'grid grid-cols-2 gap-px justify-items-center'
                              : 'flex flex-col gap-px items-center'}>
              {sigs.map((s, si) => (
                <span key={s}
                  title={row.sigTitle ? row.sigTitle(s, b) : undefined}
                  // A 64 px cell splits into two ~32 px columns: that fits one glyph (📍🧱🏆🎯🔁) or a
                  // 3-character code, but not '⛔dry' / '⛔LST↑', which were being clipped. Two cases
                  // take the full width instead: the FIRST chip, which is the identity and should sit
                  // on its own line whether or not it carries an arrow (otherwise 'MID' and 'WRP↑'
                  // lay out differently), and anything wider than 3 glyphs.
                  // [...s].length, not s.length — an emoji is two UTF-16 units.
                  className={`px-1 py-px rounded border border-white/10 font-mono leading-none
                              ${row.chipCols === 2 && (si === 0 || [...s].length > 3) ? 'col-span-2' : ''} ${row.chipMark?.(s, b) ? row.chipMarkCls : row.chipCls(s, b)}`}
                  style={{ fontSize: row.chipCols === 2 ? 11 : 12 }}>
                  {row.chipMark?.(s, b) && <span className="mr-0.5 font-bold">{row.chipMark(s, b)}</span>}
                  {/[★☆]$/.test(s)
                    ? <>{s.slice(0, -1)}<span className="text-amber-300 font-bold" style={{ fontSize: '1.45em', lineHeight: 0.8, marginLeft: 1 }}>{s.slice(-1)}</span></>
                    : (row.chipLabel?.(s) ?? s)}
                </span>
              ))}
            </div>
          </td>
        )
      })}
    </tr>
  )
}

const BETA_ZONE_CLS = {
  ELITE:       'text-amber-200 font-bold',
  OPTIMAL:     'text-emerald-300 font-bold',
  BUY:         'text-blue-300 font-bold',
  WATCH:       'text-violet-300',
  BUILDING:    'text-yellow-400',
  EXTENDED:    'text-amber-400',
  SHORT_WATCH: 'text-red-400',
  NEUTRAL:     'text-md-on-surface-var/70',
}
const BETA_ZONE_SHORT = {
  ELITE: 'ELT', OPTIMAL: 'OPT', BUY: 'BUY', WATCH: 'WCH',
  BUILDING: 'BLD', EXTENDED: 'EXT', SHORT_WATCH: 'SHT', NEUTRAL: '',
}

function barsForTf(tf) {
  // Per-bar signal-matrix history depth. Bumped so the matrix shows ~300 bars of
  // history instead of ~150 (it used to stop ~7 months back on the daily view).
  //
  // 1d: 750 (2026-09-22) reverted back to 300 (2026-09-23, user: page loads too slowly). The
  // isolated /api/bar_signals timing was flat either way (300 -> 3.69s, 750 -> 3.58s — it always
  // recomputes over the full series), but barsForTf(f) also sizes the LIMIT on every one of the
  // parallel display-layer fetches this panel makes on load (LBAL/LVX/OVD/VOL7/SHAPE/PV/V4), so
  // 750 meant seven separate calls each asking for a wider slice, not one. That compounded cost
  // is what the user felt. 300 is back to being the trailing default rather than its own branch.
  return tf === '15m' ? 500 : ['30m', '1h'].includes(tf) ? 400 : tf === '4h' ? 300
       : tf === '1w' ? 260 : 300   // 1d/1w-other -> 300; 1w → 260 (~5 years)
}

function fmtDate(d, isIntraday) {
  if (typeof d === 'number') {
    if (isIntraday) return nyLabel(d)
    const dt = new Date(d * 1000)
    return `${dt.getMonth() + 1}/${dt.getDate()}`
  }
  return String(d).slice(5)
}

function MiniCandle({ b, globalMin, globalRange, h = MINI_H }) {
  const cx  = CELL_W / 2
  const bw  = 10
  const toY = (p) => h - ((p - globalMin) / globalRange) * (h - 2) - 1
  const isUp = b.close >= b.open
  const color = isUp ? '#22c55e' : '#ef4444'
  const bodyTop = Math.min(toY(b.open), toY(b.close))
  const bodyH   = Math.max(1, Math.abs(toY(b.open) - toY(b.close)))
  return (
    <svg width={CELL_W} height={h} style={{ display: 'block' }}>
      <line x1={cx} y1={toY(b.high)} x2={cx} y2={toY(b.low)}
            stroke={color} strokeWidth={0.8} />
      <rect x={cx - bw / 2} y={bodyTop} width={bw} height={bodyH} fill={color} />
    </svg>
  )
}


// ── Superchart row layouts (user 2026-10-09) ────────────────────────────────────────────────
// The matrix rows are a list of blocks (id, label, node). A layout = { order: [ids], hidden: [ids] }.
// Saved per browser in localStorage under SC_LAYOUT_KEY as { default: name|null, layouts: {name: layout} }.
// Rows that a saved layout does not know yet (added to the app later) keep their default place,
// right after the row that precedes them in the app's own order.
const SC_LAYOUT_KEY = 'sc_row_layouts_v1'
// Built-in presets (user 2026-10-24: "shen rasac fiqrob im tanmimdevrobit damilage … clode 261024"). Offered in every
// browser next to the user's own layouts; a saved layout with the same name always wins, nothing is overwritten.
// Order = what the sealed studies say matters, top first:
//   validated + acted on by the Brain: EDGE (↺) · ⚖️ (veto ≤1) · ⚖️W (booster ≥5) · BUY (🟢/⚠️ MTF echo) · 4H⏱ · 🏅
//   calibrated turn chance: 🔄+ · 🔄 · 🔄+W rank · 💥15m vol (no-vol-event veto) · CTX · ▽△ · UV3 · 🧩LSG
//   raw signal families after them; hidden = rows measured NULL (TC/TC·W 0/24, VBZ 0/8, U/DN as confirm, 15m colours,
//   PV multi, SHAPE, TURN·58/TOP·58/⟲ROW, V4/V5, RTB) or duplicates (🔄W under 🔄+W, 30m/1H copies) or retired scores.
const BUILTIN_LAYOUTS = {
  'Claude 261024': {
    order: ['edges', 'rowscore', 'evidence', 'evidencew', 'buy', 'h4', 'rita', 'e1', 'rank', 'turnplus', 'turnpct', 'turnplusw', 'volevt',
            'context', 'anat', 'uv3', 'lsg', 'td', 'z', 'l', 'conf', 'h1', 'wyck', '523', 'g', 'vabs', 'lbal', 'lvx',
            'ovd', 'vol7', 'phys', 'cisd', 'close', 'rsi', 'cci',
            'v15all', 'vol30', 'vol60', 'turnw', 'vbz', 'tc', 'tcw', 'turn30', 'turn30p', 'turn60', 'turn60p', 'ub',
            'bodywick', 'vrp', 'pv', 've', 'shape', 'v4', 'v5', 'ls', 'turn', 'rowseq', 'top58', 'score',
            'ultra_score', 'beta', 'v2', 'prebreak_v3', 'rtb', 'pf', 'cat', 'seq', 'ens', 'combo', 'ultra', 'vol',
            'wick', 'gog'],
    hidden: ['v15all', 'turnw', 'vbz', 'tc', 'tcw', 'ub', 'bodywick', 'vrp', 'pv', 've', 'shape', 'v4', 'v5', 'ls',
             'turn', 'rowseq', 'top58', 'score', 'ultra_score', 'beta', 'v2', 'prebreak_v3', 'rtb', 'pf', 'cat', 'seq',
             'ens', 'combo', 'ultra', 'vol', 'wick', 'gog'],
    shown: [],
  },
  // Unique (user 2026-11-02 "davtovot mxolod gansxvavebuli signalebi … ise rom ar davazianot Cveni table"): every row stays,
  // only the rows that REPEAT another one are hidden — the old scores that are hubs of the same candle (SCORE, ULT-score,
  // Pf, Cat, β, V3, v2, RTB; COOCCUR_V3 §7), V4 (replaced by V4-U, which counts each fact once) and the 30m/1H 🔄 copies
  // (≈ 🔄 / 🔄+, corr 0.998) and 🔄W (under 🔄+W). SVS shows once, in I (CTX repeats it). Nothing is deleted.
  'Unique 261102': {
    order: ['edges', 'rowscore', 'evidence', 'evidencew', 'buy', 'h4', 'rita', 'e1', 'rank', 'v4u', 'turnplus', 'turnpct', 'turnplusw',
            'volevt', 'context', 'anat', 'uv3', 'lsg', 'td', 'z', 'l', 'conf', 'h1', 'wyck', '523', 'g', 'vabs',
            'lbal', 'lvx', 'ovd', 'vol7', 'phys', 'cisd', 'close', 'rsi', 'cci', 'v15all', 'vol30', 'vol60', 'turnw', 'vbz',
            'tc', 'tcw', 'turn30', 'turn30p', 'turn60', 'turn60p', 'ub', 'bodywick', 'vrp', 'pv', 've', 'shape', 'v4', 'v5',
            'ls', 'turn', 'rowseq', 'top58', 'score', 'ultra_score', 'beta', 'v2', 'prebreak_v3', 'rtb', 'pf', 'cat', 'seq',
            'ens', 'combo', 'ultra', 'vol', 'wick', 'gog'],
    hidden: ['score', 'ultra_score', 'pf', 'cat', 'beta', 'prebreak_v3', 'v2', 'rtb', 'v4', 'turnw', 'turn30', 'turn30p',
            'turn60', 'turn60p'],
    shown: ['vol30', 'vol60'],             // 💥30m / 1H are their own signal (COOCCUR_V3: 3 % of pairs lift ≥ 2)
    hideChips: { context: ['SVS'] },
  },
}
function loadRowLayouts() {
  let x = null
  try {
    x = JSON.parse(localStorage.getItem(SC_LAYOUT_KEY) || 'null')
  } catch { /* storage blocked or corrupt — fall back to the app default */ }
  const st = (x && typeof x === 'object' && x.layouts) ? x : { default: null, layouts: {} }
  return { ...st, layouts: { ...BUILTIN_LAYOUTS, ...st.layouts } }
}
function saveRowLayouts(store) {
  try { localStorage.setItem(SC_LAYOUT_KEY, JSON.stringify(store)) } catch { /* ignore */ }
}
// Rows that start HIDDEN unless a layout opts them in (user 2026-10-12: 30m / 1H duplicate the 15m rows —
// TURN_TF_V1 / TURN_PLUS_TF_V1 / TURN_FINE_V1). A layout shows them only via its `shown` list, so a layout
// saved before this change keeps them off too. ☑ in ☰ turns them on.
const DEFAULT_HIDDEN_ROWS = new Set(['vol30', 'vol60', 'turn30', 'turn30p', 'turn60', 'turn60p'])
const rowHiddenSet = (layout) => {
  const h = new Set(layout?.hidden || []); const shown = new Set(layout?.shown || [])
  DEFAULT_HIDDEN_ROWS.forEach(id => { if (!shown.has(id)) h.add(id) })
  return h
}
function applyRowLayout(blocks, layout) {
  if (!layout || !Array.isArray(layout.order)) return blocks.filter(b => !rowHiddenSet(layout).has(b.id))
  const pos = new Map(layout.order.map((id, i) => [id, i]))
  const hidden = rowHiddenSet(layout)
  let last = -1
  return blocks
    .map((b, i) => {
      let p
      if (pos.has(b.id)) { p = pos.get(b.id); last = p } else { p = last + 0.0001 * (i + 1) }
      return [p, i, b]
    })
    .sort((a, b) => a[0] - b[0] || a[1] - b[1])
    .map(x => x[2])
    .filter(b => !hidden.has(b.id))
}

function RowLayoutEditor({ blocks, layout, store, onLayout, onStore, onClose }) {
  const ordered = applyRowLayout(blocks, { order: layout?.order || blocks.map(b => b.id), hidden: [], shown: [...DEFAULT_HIDDEN_ROWS] })
  const hidden = rowHiddenSet(layout)
  const shown = new Set(layout?.shown || [])
  const [drag, setDrag] = useState(null)
  const [name, setName] = useState('')
  const [pick, setPick] = useState(store.default || Object.keys(store.layouts)[0] || '')
  const commit = (ids, hid, sh = shown) => onLayout({ order: ids, hidden: [...hid].filter(id => !DEFAULT_HIDDEN_ROWS.has(id)), shown: [...sh] })
  const ids = ordered.map(b => b.id)
  const move = (from, to) => {
    if (to < 0 || to >= ids.length || from === to) return
    const a = ids.slice(); const [x] = a.splice(from, 1); a.splice(to, 0, x); commit(a, hidden)
  }
  const toggle = (id) => {
    if (DEFAULT_HIDDEN_ROWS.has(id)) { const sh = new Set(shown); sh.has(id) ? sh.delete(id) : sh.add(id); commit(ids, hidden, sh); return }
    const h = new Set(hidden); h.has(id) ? h.delete(id) : h.add(id); commit(ids, h)
  }
  const names = Object.keys(store.layouts)
  const saveAs = () => {
    const n = name.trim(); if (!n) return
    const st = { ...store, layouts: { ...store.layouts, [n]: { order: ids, hidden: [...hidden].filter(id => !DEFAULT_HIDDEN_ROWS.has(id)), shown: [...shown] } } }
    onStore(st); setPick(n); setName('')
  }
  const btn = 'px-2 py-0.5 rounded border border-white/15 bg-md-surface-high hover:bg-white/10 text-xs'
  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center bg-black/50 pt-16" onClick={onClose}>
      <div className="w-[420px] max-h-[80vh] flex flex-col rounded-lg border border-white/15 bg-md-surface-con shadow-2xl"
           onClick={e => e.stopPropagation()}>
        <div className="flex items-center justify-between px-3 py-2 border-b border-white/10">
          <span className="text-sm font-semibold">☰ ცხრილის რიგები</span>
          <button className={btn} onClick={onClose}>✕</button>
        </div>
        <div className="px-3 py-1 text-[11px] text-md-on-surface-var">
          გადაათრიე ან ↑↓ — თანმიმდევრობა · ☑ — ჩვენება/დამალვა. ცვლილება მაშინვე ჩანს.
        </div>
        <div className="overflow-y-auto px-2 pb-2 flex-1">
          {ordered.map((b, i) => (
            <div key={b.id} draggable
                 onDragStart={() => setDrag(i)} onDragOver={e => e.preventDefault()}
                 onDrop={() => { if (drag != null) move(drag, i); setDrag(null) }}
                 className={`flex items-center gap-2 px-2 py-0.5 rounded cursor-move hover:bg-white/5
                             ${drag === i ? 'opacity-40' : ''} ${hidden.has(b.id) ? 'text-md-on-surface-var/50' : ''}`}>
              <span className="text-md-on-surface-var/60 w-5 text-right text-[11px]">{i + 1}</span>
              <input type="checkbox" checked={!hidden.has(b.id)} onChange={() => toggle(b.id)} />
              <span className="flex-1 font-mono text-xs">{b.label}</span>
              <button className={btn} onClick={() => move(i, i - 1)} disabled={i === 0}>↑</button>
              <button className={btn} onClick={() => move(i, i + 1)} disabled={i === ordered.length - 1}>↓</button>
            </div>
          ))}
        </div>
        <div className="border-t border-white/10 px-3 py-2 flex flex-col gap-2 text-xs">
          <div className="flex items-center gap-2">
            <input value={name} onChange={e => setName(e.target.value)} placeholder="სახელი (მაგ. ჩემი)"
                   className="flex-1 px-2 py-0.5 rounded bg-md-surface border border-white/15" />
            <button className={btn} onClick={saveAs} disabled={!name.trim()}>💾 შენახვა</button>
          </div>
          {names.length > 0 && (
            <div className="flex items-center gap-2 flex-wrap">
              <select value={pick} onChange={e => setPick(e.target.value)}
                      className="px-1 py-0.5 rounded bg-md-surface border border-white/15">
                {names.map(n => <option key={n} value={n}>{n}{store.default === n ? ' ★' : ''}</option>)}
              </select>
              <button className={btn} onClick={() => pick && onLayout(store.layouts[pick])}>ჩატვირთვა</button>
              <button className={btn} onClick={() => pick && onStore({ ...store, default: pick })}>★ ნაგულისხმევად</button>
              <button className={btn} onClick={() => {
                if (!pick) return
                const { [pick]: _, ...rest } = store.layouts
                onStore({ default: store.default === pick ? null : store.default, layouts: rest })
                setPick(Object.keys(rest)[0] || '')
              }}>🗑</button>
            </div>
          )}
          <div className="flex items-center gap-2">
            <button className={btn} onClick={() => onLayout(null)}>↺ აპის საწყისი რიგი</button>
            {store.default && <span className="text-md-on-surface-var">ნაგულისხმევი: ★ {store.default}</span>}
            {store.default && <button className={btn} onClick={() => onStore({ ...store, default: null })}>★ მოხსნა</button>}
          </div>
        </div>
      </div>
    </div>
  )
}

export default function SuperchartPanel({
  initialTicker = 'AAPL', initialTf = '1d', initialTrade = null,
  onTickerChange, with1H = false,
  // chartExtra (2026-11-10, user "am ganyofilebebs minda rom supercharti qondet zustad"): a host tab (Bases, Triangles,
  // Spike-Zones, HV-Zones, Situations) passes its own chart overlays — overlayLines / noteMarks / clouds / zone props /
  // highlightTime / initialLimit / dbIntraday. Applied only while the Superchart still shows the host's ticker + tf.
  chartExtra = null,
}) {
  const [ticker, setTicker]       = useState(initialTicker)
  const [inputVal, setInputVal]   = useState(initialTicker)
  const [tf, setTf]               = useState(initialTf)
  // 📜 table history depth (user 2026-10-24: "konkretul tikerze mere Semezlos gazrda … 500, 1000, an 2000"). Remembered for
  // the ticker it was picked on only — another ticker opens at the fast default again.
  const [depthPick, setDepthPick] = useState({ ticker: null, n: null })
  const [bars, setBars]           = useState([])
  const [barsOf, setBarsOf]       = useState('')      // 'ticker|tf' the loaded bars belong to
  const [v2Map, setV2Map]         = useState({})   // date(YYYY-MM-DD) → {v2, band} from DB (daily only)
  // date → the bar's physics fields. Merged from the studio DB rather than recomputed in
  // /api/bar-signals: that endpoint derives its signals from OHLCV in-process, and a second
  // implementation of the physics there would drift from the stored columns the moment a
  // threshold moved — the same reason the chart strip and this row share one rule set.
  const [physMap, setPhysMap]     = useState({})
  // rare | ra | all — same three settings as the chart strip's ⚛ selector, because the
  // two surfaces share one rule and must share its control too.
  //
  // Defaults to 'all' — the full per-bar state, matching the Pine pane.
  //
  // I defaulted this to the sparse set twice and defended it twice: R/E/M are three-way
  // splits so "not the middle" is two thirds of every chart, S3 and K1 hold for weeks, and
  // a row that marks every bar marks nothing. All measured, all true, and all beside the
  // point — the row was asked for as a port of the Pine script, and the Pine script prints
  // every bar. Density is a reading preference and it is the reader's to set, not a
  // conclusion I get to bake in from a percentage table.
  //
  // PERSISTED, because it is a preference and not a per-visit decision. Held only in
  // component state it reset on every reload and every ticker change, so re-selecting it
  // each time reasonably read as the setting not working.
  // The key is versioned, and that is not decoration. Persistence was added while the
  // default was still the sparse set, so anyone using the row at that moment had '+RA'
  // written to storage — and a stored value beats a default. Changing the default then did
  // nothing at all for exactly the person who had asked for the change, which is the worst
  // possible audience for a no-op. Bumping the key retires those saved values once; every
  // choice made from here is kept.
  // ☰ row layout (user 2026-10-09): the active layout starts from the saved default, if any
  const [rowStore, setRowStoreState] = useState(loadRowLayouts)
  const [rowLayout, setRowLayout] = useState(() => {
    const st = loadRowLayouts()
    return st.default ? (st.layouts[st.default] ?? null) : null
  })
  const [rowEditorOpen, setRowEditorOpen] = useState(false)
  const rowBlocksRef = useRef([])
  const setRowStore = (st) => { setRowStoreState(st); saveRowLayouts(st) }
  const [ewK, pickEwK] = useEwK()                 // 〽️ EW 2× / 3× ATR (shared choice)
  const [physRowMode, setPhysRowMode] = useState(() => {
    try { return localStorage.getItem('sc_phys_mode_v2') || 'all' } catch { return 'all' }
  })
  useEffect(() => {
    try {
      localStorage.setItem('sc_phys_mode_v2', physRowMode)
      localStorage.removeItem('sc_phys_mode')
    } catch { /* private mode */ }
  }, [physRowMode])
  const [day1hMap, setDay1hMap]   = useState({})   // date(YYYY-MM-DD) → {up, hours[]} (with1H only)
  // date → lbal_* fields (UDN / UDN+ / marks) from /api/studio/lbal-marks (1d only). Kept as its
  // own map and merged like physMap: the fetch resolves independently of /api/bar_signals.
  const [lbalMap, setLbalMap]     = useState({})
  // No `useLbalMode()` here any more: the two UDN★ rows are FIXED to V and ALL, so this
  // panel no longer follows the shared switch. The switch still lives on the chart line
  // (CodeCandleChart) and on the Ultra chips, which do show one mode at a time.
  const [lvxMap, setLvxMap]       = useState({})   // date → lvx_* (daily L34/L46 V·VL·VH·VX), 1d only
  const [ovdMap, setOvdMap]       = useState({})   // date → ovdmap_* (OB/RC/CD/HO ·30/·60 · NM?), 1d only
  const [vol7Map, setVol7Map]     = useState({})   // date → vol7_* (M·σ levels, jumps, VB2, SHIFT), 1d only
  const [shapeMap, setShapeMap]   = useState({})   // date → shape_* (body-nest shape + context + cluster), 1d only
  const [pvMap, setPvMap]         = useState({})   // date → pv_* (nine price×volume shapes, both price sources), 1d only
  const [veMap, setVeMap]         = useState({})
  const [v4StoreMap, setV4StoreMap] = useState({})  // date → stored V4 fired keys (data/v4_signals.parquet), 1d only   // date → ve_* (VOL ECHO: VE · Q · R · ▲▼ · BO/BD · spike), 1d only
  const [loading, setLoading]     = useState(false)
  const [error, setError]         = useState(null)
  const [showStats, setShowStats] = useState(false)
  const [statsData, setStatsData] = useState(null)
  const [statsLoading, setStatsLoading] = useState(false)
  const [statsSort, setStatsSort] = useState('avg_5bar')
  const matrixRef  = useRef(null)
  const isIntraday = ['4h', '1h', '30m', '15m'].includes(tf)

  // 🟨 date link (user 2026-10-11): ONE selected bar shared by the matrix date header and the chart above.
  // Click a date → yellow column on the chart (scrolled into view); click a candle → that date's column is
  // outlined here (scrolled into view). Same date again or Esc clears it.
  const [selKey, setSelKey] = useState(null)
  const [selRect, setSelRect] = useState(null)
  const barKey = useCallback(d => (isIntraday
    ? (typeof d === 'number' ? d : Math.floor(new Date(String(d).replace(' ', 'T')).getTime() / 1000))
    : String(d).slice(0, 10)), [isIntraday])
  const selIdx = useMemo(() => (selKey == null ? -1 : bars.findIndex(b => barKey(b.date) === selKey)), [bars, selKey, barKey])
  // 🔬 range (user 2026-11-06): Shift+click a second date (1D) → every bar from the selected one to it goes to the Analytics console
  const [selEnd, setSelEnd] = useState(null)
  const [cloud, setCloud] = useState({ clouds: null, marks: null })   // ☁️ analytics situation clouds (SituationCloudBar)
  // ⚠ U64 + 12↑32↑ (FURIE_U64_V1 post-hoc, user 2026-11-07 "daamate"): amber ⚠ above the FIRST bar of each run of the state
  const u64Marks = useMemo(() => {
    if (isIntraday || !bars?.length) return null
    const out = []
    for (let i = 0; i < bars.length; i++) if (bars[i].fu_u64w && !bars[i - 1]?.fu_u64w) out.push({ time: bars[i].date, position: 'aboveBar', shape: 'circle', color: '#f59e0b', text: '⚠' })
    return out.length ? out : null
  }, [bars, isIntraday])
  const shiftRef = useRef(false)
  useEffect(() => {
    const d = e => { if (e.key === 'Shift') shiftRef.current = true }, u = e => { if (e.key === 'Shift') shiftRef.current = false }
    const b = () => { shiftRef.current = false }
    window.addEventListener('keydown', d); window.addEventListener('keyup', u); window.addEventListener('blur', b)
    return () => { window.removeEventListener('keydown', d); window.removeEventListener('keyup', u); window.removeEventListener('blur', b) }
  }, [])
  const selEndIdx = useMemo(() => (selEnd == null || selKey == null ? -1 : bars.findIndex(b => barKey(b.date) === selEnd)), [bars, selEnd, selKey, barKey])
  const rangeLo = selEndIdx >= 0 ? Math.min(selIdx, selEndIdx) : selIdx, rangeHi = selEndIdx >= 0 ? Math.max(selIdx, selEndIdx) : selIdx
  useEffect(() => { setSelKey(null); setSelEnd(null) }, [ticker, tf])
  useEffect(() => {
    if (selKey == null) return
    const h = e => { if (e.key === 'Escape') { setSelKey(null); setSelEnd(null) } }
    window.addEventListener('keydown', h)
    return () => window.removeEventListener('keydown', h)
  }, [selKey])
  const toggleSel = useCallback(key => {
    if (shiftRef.current && !isIntraday && selKey != null && key !== selKey) { setSelEnd(prev => (prev === key ? null : key)); return }
    setSelEnd(null); setSelKey(prev => (prev === key ? null : key))
  }, [isIntraday, selKey])
  // 〰 FURIE curve of the selected bar: the best formula over its 32-bar segment (solid) and what it said for the next FURIE_AHEAD
  // bars (dashed; 14 since 2026-11-08, user "Semdegi 14 bari chandes")
  // (dashed, where those bars exist) — /api/furie/fit
  const FURIE_AHEAD = 14
  const [furieFit, setFurieFit] = useState(null)
  // toggle (2026-11-08, user "furies mrudebis gamortva Semezlos") — remembered per browser; off = no /api/furie/fit calls either
  const [furieOn, setFurieOn] = useState(() => { try { return localStorage.getItem('superchart_furie') !== '0' } catch (_) { return true } })
  const toggleFurie = () => setFurieOn(v => { try { localStorage.setItem('superchart_furie', v ? '0' : '1') } catch (_) {} return !v })
  useEffect(() => {
    setFurieFit(null)
    if (!furieOn) return
    const b = selIdx >= 31 ? bars[selIdx] : null
    if (!b?.fu) return
    let dead = false
    const get = (n) => {
      if (selIdx < n - 1) return Promise.resolve(null)
      const seg = bars.slice(selIdx - n + 1, selIdx + 1)
      if (seg.some(x => !(x.close > 0))) return Promise.resolve(null)
      return fetch(`/api/furie/fit?ahead=${FURIE_AHEAD}&n=${n}&c=${seg.map(x => x.close).join(',')}`).then(r => r.json()).then(d => (d.error ? null : d)).catch(() => null)
    }
    // 192 (2026-11-09, user "192 mrudi chartze") ≈ EMA34 end slope (furie_rotation_case/EMA_MAP.json) — chart only, no row
    Promise.all([get(32), get(128), get(12), get(64), get(192)]).then(([d, d2, d12, d64, d192]) => { if (!dead && d) setFurieFit({ idx: selIdx, d, d2, d12, d64, d192 }) })
    return () => { dead = true }
  }, [selIdx, bars, furieOn])
  const furieOverlay = useMemo(() => {
    if (!furieOn || !furieFit || furieFit.idx !== selIdx) return null
    const curve = (d, color) => {
    const cv = d.curves[d.best]
    // past the last bar there is no date to hang the continuation on (user 2026-11-07: "last bar → no dashed lines") →
    // the next weekdays after the last bar (holidays ignored — it is a short sketch, not a calendar)
    const lastD = bars[bars.length - 1]?.date
    const future = (j) => {
      const t = new Date(`${String(lastD).slice(0, 10)}T00:00:00Z`)
      for (let s = 0; s < j;) { t.setUTCDate(t.getUTCDate() + 1); const wd = t.getUTCDay(); if (wd !== 0 && wd !== 6) s++ }
      return t.toISOString().slice(0, 10)
    }
    const pts = (from, to) => {
      const out = []
      for (let k = from; k < to; k++) {
        const bi = selIdx - (d.n - 1) + k
        if (cv.fit[k] == null) break
        out.push({ time: bi < bars.length ? bars[bi].date : future(bi - bars.length + 1), value: cv.fit[k] })
      }
      return out
    }
    const seg = pts(0, d.n), fwd = pts(d.n - 1, d.n + d.ahead)
    return [{ points: seg, color, width: 2, style: 0 },
      ...(fwd.length > 1 ? [{ points: fwd, color, width: 2, style: 2 }] : [])]
    }
    return [...(furieFit.d192 ? curve(furieFit.d192, 'rgba(253,186,116,0.85)') : []), ...(furieFit.d2 ? curve(furieFit.d2, 'rgba(103,232,249,0.85)') : []), ...(furieFit.d64 ? curve(furieFit.d64, 'rgba(110,231,183,0.85)') : []),
      ...curve(furieFit.d, 'rgba(196,181,253,0.95)'), ...(furieFit.d12 ? curve(furieFit.d12, 'rgba(251,113,133,0.95)') : [])]
  }, [furieFit, selIdx, bars, furieOn])
  // 🏛 TR frame on the chart (2026-11-08): each range's low / high (solid) and touch ceiling / floor (dotted), drawn from the bar its
  // AR was confirmed to its exit — the state known at each bar. Toggle under the chart's cloud bar.
  const [trFrame, setTrFrame] = useState(true)
  const trOverlay = useMemo(() => {
    if (!trFrame) return []
    const COL = { UP: 'rgba(56,135,229,0.85)', DOWN: 'rgba(235,104,52,0.85)', FLAT: 'rgba(160,158,150,0.85)' }
    const out = []; let seg = []
    const flush = () => {
      if (seg.length >= 2) {
        const c = COL[seg[0].tr_dir] || COL.FLAT
        out.push({ points: seg.map(b => ({ time: b.date, value: b.tr_hi })), color: c, width: 1, style: 0 })
        out.push({ points: seg.map(b => ({ time: b.date, value: b.tr_lo })), color: c, width: 1, style: 0 })
        const ce = seg.filter(b => b.tr_ceil != null), fl = seg.filter(b => b.tr_floor != null)
        if (ce.length >= 2) out.push({ points: ce.map(b => ({ time: b.date, value: b.tr_ceil })), color: c, width: 1, style: 1 })
        if (fl.length >= 2) out.push({ points: fl.map(b => ({ time: b.date, value: b.tr_floor })), color: c, width: 1, style: 1 })
      }
      seg = []
    }
    for (const b of bars) {
      if (b.tr_id == null) { flush(); continue }
      if (seg.length && seg[seg.length - 1].tr_id !== b.tr_id) flush()
      seg.push(b)
    }
    flush()
    return out
  }, [bars, trFrame])
  // 🚩 Focus setup on the candles: ①②③④ at the bars where the steps completed; during ③ the entry line (solid) and the stop (dashed),
  // each bar at the value known on that bar (the first ③ covers its own five pause bars)
  const [focusOn, setFocusOn] = useStoredFlag('superchart_focus')
  const [pullOn, setPullOn] = useStoredFlag('superchart_pullback')
  const [box7On, setBox7On] = useStoredFlag('superchart_box7')
  const [dbox7On, setDbox7On] = useStoredFlag('superchart_dbox7')
  const focus = useMemo(() => {
    const marks = [], lines = []              // a hollow ④ = the line broke on weak volume; the chain stays open for a full one
    if (!focusOn) return { marks, lines }
    const has = (b, k) => (b?.setup_marks ?? []).includes(k)
    for (const up of [true, false]) {
      const [vol, run, tight, flag] = up ? ['VOL-IN', 'RUN↑', 'TIGHT', 'FLAG'] : ['VOL-IN↓', 'RUN↓', 'TIGHT↓', 'FLAG↓']
      const color = up ? '#fde047' : '#fb7185'
      let seg = [], idle = 0, stop = null, shown = null
      const flush = () => {
        for (const [k, style] of [['line', 0], ['stop', 2]])
          if (seg.length >= 2) lines.push({ points: seg.map(p => ({ time: p.time, value: p[k] })), color, width: 2, style })
        seg = []; idle = 0
      }
      bars.forEach((b, i) => {
        const put = (n, hollow = false) => marks.push({ time: barKey(b.date), price: up ? b.low : b.high, below: up, n, color, hollow })
        if (has(b, vol)) { put(1); shown = null }
        if (has(b, run)) put(2)
        const fail = b.setup_lv?.[up ? 'VOL-FAIL↑' : 'VOL-FAIL↓']            // the other side's volume bar failed: arrow + its lost level
        if (fail) {
          put(up ? '↑' : '↓')
          const from = bars[Math.max(0, i - fail.w)]
          if (i > 0) lines.push({ points: [{ time: from.date, value: fail.level }, { time: b.date, value: fail.level }], color, width: 2, style: 1 })
        }
        const lv = b.setup_lv?.[tight]
        if (has(b, flag)) {
          const f = b.setup_lv?.[flag]
          put(4, f?.volx < 1.3)
          if (f && seg.length) seg.push({ time: b.date, line: f.line, stop: f.stop })
          flush()
        } else if (lv) {
          if (idle) flush()
          if (!seg.length) { if (lv.n !== shown) put(3); shown = lv.n; for (let j = Math.max(0, i - (lv.w || 5) + 1); j < i; j++) seg.push({ time: bars[j].date, line: lv.line, stop: lv.stop }) }
          seg.push({ time: b.date, line: lv.line, stop: lv.stop }); stop = lv.stop
        } else if (seg.length && (++idle > 5 || (up ? b.close < stop : b.close > stop))) flush()      // the line stays valid 5 bars after the pause
      })
      flush()
    }
    marks.sort((a, b) => (a.time < b.time ? -1 : a.time > b.time ? 1 : 0))
    return { marks, lines }
  }, [bars, focusOn, barKey])
  // Pullback P1 P2 P3 on the candles (2026-12-27, user): teal under the bar = up, orange above it = down; P2 with its old level (solid),
  // P3 with the 50 and 61.8 % lines (dotted)
  const pull = useMemo(() => {
    const marks = [], lines = []
    if (!pullOn) return { marks, lines }
    bars.forEach((b, i) => (b.step_row ?? []).forEach(([n, side, , lv]) => {
      if (n[0] !== 'P') return
      const color = side > 0 ? '#2dd4bf' : '#fb923c'
      marks.push({ time: barKey(b.date), price: side > 0 ? b.low : b.high, below: side > 0, n, color })
      if (lv && i > 0) for (const y of lv.at)
        lines.push({ points: [{ time: bars[Math.max(0, i - lv.back)].date, value: y }, { time: b.date, value: y }], color, width: 2, style: n === 'P2' ? 0 : 1 })
    }))
    return { marks, lines }
  }, [bars, pullOn, barKey])
  // BOX7 (amber, 1W and 1D) and DBOX7 (light blue, 1D) frames (2026-12-27 / 28, user): top and bottom of the narrow zone from its first week to the week that closes out of it; after the
  // seventh week every point is the edge known at that week's close
  const box7Lines = useMemo(() => {
    const out = []
    const day = (b) => String(b.date).slice(0, 10)
    const frames = (key, color) => {
      let zone = []                                              // the bars that carry this zone (1D: one per week)
      const draw = () => {
        if (!zone.length) return
        const first = zone[0][key], back = bars.findIndex(b => day(b) >= first[4])
        for (const k of [0, 1]) {
          const pts = zone.map(x => ({ time: x.date, value: x[key][k] }))
          if (back >= 0 && day(bars[back]) < day(zone[0])) pts.unshift({ time: bars[back].date, value: first[k] })
          if (pts.length > 1) out.push({ points: pts, color, width: 2, style: 0 })
        }
        zone = []
      }
      bars.forEach(b => {
        if (!b[key]) return
        if (zone.length && zone[0][key][4] !== b[key][4]) draw()
        zone.push(b)
        if (b[key][3] !== 0) draw()
      })
      draw()
    }
    if (box7On && (tf === '1w' || tf === '1d')) frames('box7', '#fbbf24')
    if (dbox7On && tf === '1d') frames('dbox7', '#7dd3fc')
    return out
  }, [bars, box7On, dbox7On, tf])
  // B↑ under / B↓ above the candle that closes out of the BOX7 zone (1D, 2026-12-31, user); on and off together with the BOX7 frame
  const boxOutMarks = useMemo(() => !box7On || tf !== '1d' ? [] : bars.filter(b => b.box7_out).map(b => {
    const up = b.box7_out[0] > 0
    return { time: barKey(b.date), price: up ? b.low : b.high, below: up, n: up ? 'B↑' : 'B↓', color: up ? '#67e8f9' : '#fda4af' }
  }), [bars, box7On, tf, barKey])
  // right after a ticker / timeframe switch the bars are still the previous chart's: their marks and lines would mix two time axes
  const barsReady = barsOf === `${ticker}|${tf}`
  const stepMarks = useMemo(() => {
    if (!barsReady) return []
    return [...focus.marks, ...pull.marks, ...boxOutMarks].sort((a, b) => (a.time < b.time ? -1 : a.time > b.time ? 1 : 0))
  }, [focus, pull, boxOutMarks, barsReady])
  const chartOverlay = useMemo(() => {
    if (!barsReady) return null
    const all = [...(furieOverlay || []), ...trOverlay, ...focus.lines, ...pull.lines, ...box7Lines]
    return all.length ? all : null
  }, [furieOverlay, trOverlay, focus, pull, box7Lines, barsReady])
  const onChartBarClick = useCallback(k => {
    let i = bars.findIndex(b => barKey(b.date) === k)
    if (i < 0 && isIntraday && typeof k === 'number') {          // the two feeds may stamp a bar differently
      let bd = Infinity
      bars.forEach((b, j) => { const d = Math.abs(barKey(b.date) - k); if (d < bd) { bd = d; i = j } })
      if (bd > 6 * 3600) i = -1
    }
    if (i >= 0) toggleSel(barKey(bars[i].date))
  }, [bars, barKey, isIntraday, toggleSel])
  useEffect(() => {
    const sc = matrixRef.current
    const row = sc?.querySelector('thead tr'); const th = selIdx >= 0 && row ? row.children[selIdx + 1] : null
    if (!th) { setSelRect(null); return }
    const a = row.children[rangeLo + 1] || th, z = row.children[rangeHi + 1] || th
    const left = a.offsetLeft, width = z.offsetLeft + z.offsetWidth - a.offsetLeft
    setSelRect({ left, width })
    const viewL = sc.scrollLeft + HDR_W, viewR = sc.scrollLeft + sc.clientWidth
    if (left < viewL || left + width > viewR)
      sc.scrollLeft = Math.max(0, left - HDR_W - (sc.clientWidth - HDR_W - width) / 2)
  }, [selIdx, rangeLo, rangeHi, bars])

  // Stats rows sorted by selected column
  const sortedStats = useMemo(() => {
    if (!statsData?.results) return []
    return Object.entries(statsData.results)
      .filter(([, v]) => (v.n ?? 0) >= 3 && !v.warning)
      .sort(([, a], [, b]) => (b[statsSort] ?? -999) - (a[statsSort] ?? -999))
  }, [statsData, statsSort])

  // Mini-candle global price range
  const { globalMin, globalRange } = useMemo(() => {
    if (!bars.length) return { globalMin: 0, globalRange: 1 }
    const lo = Math.min(...bars.map(b => b.low))
    const hi = Math.max(...bars.map(b => b.high))
    return { globalMin: lo, globalRange: (hi - lo) || 1 }
  }, [bars])

  // Notify parent so global chart follows Superchart ticker/tf
  useEffect(() => { onTickerChange?.(ticker, tf) }, [ticker, tf])

  // bars carrying their physics. Kept as a derived value rather than merged into `bars`
  // state: the two fetches resolve independently, and mutating the signal rows in place
  // would make the row that renders first show whichever arrived first.
  const barsPhys = useMemo(
    () => bars.map(b => ({ ...b, ...(physMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, physMap])
  const barsLbal = useMemo(
    () => bars.map(b => ({ ...b, ...(lbalMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, lbalMap])
  const barsLvx = useMemo(
    () => bars.map(b => ({ ...b, ...(lvxMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, lvxMap])
  const barsOvd = useMemo(
    () => bars.map(b => ({ ...b, ...(ovdMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, ovdMap])
  const barsVol7 = useMemo(
    () => bars.map(b => ({ ...b, ...(vol7Map[String(b.date).slice(0, 10)] || {}) })),
    [bars, vol7Map])
  const barsShape = useMemo(
    () => bars.map(b => ({ ...b, ...(shapeMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, shapeMap])
  const barsPv = useMemo(
    () => bars.map(b => ({ ...b, ...(pvMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, pvMap])
  const barsVe = useMemo(
    () => bars.map(b => ({ ...b, ...(veMap[String(b.date).slice(0, 10)] || {}) })),
    [bars, veMap])

  // V4 — per-signal WEIGHTS, user-directed (2026-09-23; revised from the flat first pass once
  // the user saw how many SIG_GROUPS entries repeat the same information). Every signal starts
  // at 0 (src/lib/v4Weights.js); reuses the Ultra screener's OWN filter catalog and the SAME
  // weight map (imported, not re-typed) so the two surfaces read one definition of "what a
  // signal is worth," not two that can drift apart.
  //
  // ⚠️ NOT YET VERIFIED IDENTICAL TO ULTRA. SIG_GROUPS was written against Ultra's scan row; this
  // merged bar shares the display-layer fields (SHAPE/PV/LBAL/LVX/OVD/VOL7 — same backend store,
  // guaranteed identical) but the "base" families read straight from /api/bar_signals, whose raw
  // sig_* naming differs from some UI-aliased keys (bias_up, vol_spike_5x, …) Ultra's scan row
  // carries after a backend rename table. Those specific predicates can under-fire here. See
  // src/lib/v4Score.js for the full caveat; a fix is a named follow-up, not done in this pass.
  // ▽△ anatomy verdict (AnatRow above, day1hMap) is Superchart-ONLY — it comes from
  // /api/day1h, a per-ticker 1H-decomposition fetch that Ultra's scan never makes (300
  // tickers × 1H history would be far too expensive for a screener pass). So x_anat_* can
  // score here but will simply never fire on the Ultra Screener's V4 column — a real,
  // permanent asymmetry, not a bug (2026-09-23, user confirmed wanting this added: "ki minda").
  const barsV4 = useMemo(
    () => bars.map(b => {
      const d = String(b.date).slice(0, 10)
      const anat = day1hMap[d]?.anat
      // physMap (2026-09-24): the ⚛ family (_ph_* — RA/E2/E★/K2/S3U/AD/SPRING⚛ …, ~35 pts of
      // the ICE 160-vs-100 gap) was never in this merge, so no physics signal could fire in V4
      // here while it fired on Ultra. physMap is the SAME studio-DB source Ultra reads.
      const merged = { ...b, ...(physMap[d] || {}), ...(shapeMap[d] || {}), ...(pvMap[d] || {}),
                       ...(lbalMap[d] || {}), ...(lvxMap[d] || {}), ...(ovdMap[d] || {}),
                       ...(vol7Map[d] || {}), ...(veMap[d] || {}),
                       anat_v: anat?.v, anat_s: anat?.s, anat_rs: anat?.rs }
      const _st = v4StoreMap[d]
      const _v = _st ? v4FromKeys(V4_ALL_GROUPS, V4_WEIGHTS, _st) : null
      const _k4 = v4Fired(V4_ALL_GROUPS, merged, 1).map(s => s.key)
      return { ...merged, v4_score: _v ? _v.score : v4Score(V4_ALL_GROUPS, V4_WEIGHTS, merged, 1),
               v4_fired_labels: _v ? _v.labels : v4FiredLabels(V4_ALL_GROUPS, V4_WEIGHTS, merged, 1),
               v4_src: _v ? 'store' : 'live',
               v4u: v4Unique(V4_WEIGHTS, _st || _k4, V4U_MAP),
               _v4keys: _k4 }
    }),
    [bars, physMap, shapeMap, pvMap, lbalMap, lvxMap, ovdMap, vol7Map, veMap, day1hMap, v4StoreMap])
  // TURN·58 (2026-09-27, research_out/TURN_SET_V1.md): on a 10-bar low, how many of the 58 keys
  // enriched at turns fired in t-2..t. Rides on barsV4 because it needs the same fired-key set.
  const barsTurn = useMemo(() => withTurnCount(barsV4), [barsV4])
  // ⟲ROW-TURN (2026-09-28, research_out/ROWSEQ_V1.md) — per-row turn-zone tiers; rides on barsV4 for _v4keys + phys_*.
  const barsRowSeq = useMemo(() => withRowSeq(barsV4), [barsV4])
  // TOP·58 (2026-09-28, research_out/TURN58_TOP_V1.md) — best singles/pairs of the 58 turn keys, t-2..t.
  const barsTop58 = useMemo(() => withTopPairs(barsV4), [barsV4])

  const loadSeq = useRef(0)
  const load = useCallback((t, f, n = barsForTf(f)) => {
    // Drop answers that arrive after a newer load (user 2026-10-30: a slow CAT-era response for the previous
    // ticker overwrote the table while the chart already showed the new one). A stale promise never settles,
    // so none of its setters run.
    const my = ++loadSeq.current
    const g = p => p.then(v => (my === loadSeq.current ? v : new Promise(() => {})),
                          e => (my === loadSeq.current ? Promise.reject(e) : new Promise(() => {})))
    setLoading(true)
    setError(null)
    g(api.barSignals(t, f, n))
      .then(data => {
        setBars(withDrama(withTrAr(data))); setBarsOf(`${t}|${f}`)
        setTimeout(() => {
          if (matrixRef.current)
            matrixRef.current.scrollLeft = matrixRef.current.scrollWidth
        }, 120)
      })
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
    // PreBreakout v2 is a DB enrichment (daily only) — fetch + merge by date.
    if (f === '1d') {
      g(api.studioBars(t, Math.max(400, n + 100)))
        .then(rows => {
          const m = {}
          const ph = {}
          for (const r of (rows || [])) {
            if (r?.date == null) continue
            const k = String(r.date).slice(0, 10)
            if (r.prebreak_v2 != null) m[k] = { v2: r.prebreak_v2, band: r.prebreak_v2_band }
            // EVERY phys_* column, copied by prefix rather than by a hand-written list.
            //
            // The list version carried seven fields — the ones the rare set happened to
            // need when it was written. phys_m, phys_c, phys_h and phys_s were never
            // fetched, so the 'all' mode read them, found undefined, and printed nothing:
            // it claimed to show the full per-bar state while silently missing four of its
            // nine lines, and the CSV export inherited the same hole. A hand-maintained
            // copy list goes stale the moment a column is added and fails by omission,
            // which is the failure mode nobody sees.
            const ps = {}
            for (const key in r) if (key.startsWith('phys_')) ps[key] = r[key]
            if (r.composite_full_suffix != null) ps.composite_full_suffix = r.composite_full_suffix
            if (r.full_suffix != null) ps.full_suffix = r.full_suffix
            ph[k] = ps
          }
          setV2Map(m); setPhysMap(ph)
        })
        .catch(() => { setV2Map({}); setPhysMap({}) })
    } else {
      setV2Map({}); setPhysMap({})
    }
    // L-BAL (UDN / UDN+ / ★ marks) + L-VX (graded daily L34/L46) — 1d only, merged by date.
    if (f === '1d') {
      g(api.lbalMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setLbalMap(m)
        })
        .catch(() => setLbalMap({}))
      g(api.lvxMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setLvxMap(m)
        })
        .catch(() => setLvxMap({}))
      g(api.ovdmapMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setOvdMap(m)
        })
        .catch(() => setOvdMap({}))
      g(api.vol7Marks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setVol7Map(m)
        })
        .catch(() => setVol7Map({}))
      g(api.shapectxMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setShapeMap(m)
        })
        .catch(() => setShapeMap({}))
      g(api.pvMultiMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setPvMap(m)
        })
        .catch(() => setPvMap({}))
      g(api.volEchoMarks(t, n + 20))
        .then(d => {
          const m = {}
          for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
          setVeMap(m)
        })
        .catch(() => setVeMap({}))
    } else {
      setLbalMap({}); setLvxMap({}); setOvdMap({}); setVol7Map({}); setShapeMap({}); setPvMap({}); setVeMap({})
    }
    // Stored V4 fired keys (2026-10-07, user: "ertnairad iyos") — the bar's V4 is scored from the nightly store when
    // it holds the date, so this row, the CSV and Ultra read the same keys. Live bars fall back to live evaluation.
    if (f === '1d') {
      g(api.v4Marks(t, n + 20))
        .then(d => { const m = {}; for (const r of (d?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r.v4_keys; setV4StoreMap(m) })
        .catch(() => setV4StoreMap({}))
    } else {
      setV4StoreMap({})
    }
    // Bottom-Anatomy + (with1H) 1H-decomposition — each day → its 1H bars + anatomy
    // verdict. Fetched on EVERY daily load so the ▽△ anatomy row shows on the main
    // Superchart too; the 1H-decomposition row itself renders only when with1H.
    if (f === '1d') {
      g(api.day1h(t, Math.max(300, n)))
        .then(d => {
          const m = {}
          for (const day of (d?.days ?? [])) m[day.date] = day
          setDay1hMap(m)
        })
        .catch(() => setDay1hMap({}))
    } else {
      setDay1hMap({})
    }
  }, [with1H])

  const statsSeq = useRef(0)
  const loadStats = useCallback((t, f) => {
    const my = ++statsSeq.current
    setStatsLoading(true)
    api.signalStats(t, f, [], false, 3).then(d => (my === statsSeq.current ? d : new Promise(() => {})),
                                                e => (my === statsSeq.current ? Promise.reject(e) : new Promise(() => {})))
      .then(d => setStatsData(d))
      .catch(() => setStatsData(null))
      .finally(() => setStatsLoading(false))
  }, [])

  // The matrix renders 300 bars because 300 columns is already more than anyone scrolls.
  // The CSV is not a screen, so it fetches the FULL history at click time instead of
  // inheriting that number. AAPL: 300 → 1255 bars, ~5s, and the chart's own 2000-bar
  // setting never had anything to do with either.
  const EXPORT_LIMIT = 5000        // bar-signals: no server cap, returns whatever exists
  const STUDIO_LIMIT = 2500        // /api/studio/bars rejects anything above this with 422
  const [csvBusy, setCsvBusy] = useState(false)

  const exportCsv = useCallback(async () => {
    if (!bars.length || csvBusy) return
    setCsvBusy(true)
    // Fall back to what is on screen if the wider fetch fails — a 300-bar export beats no
    // export, as long as it is the fallback and not the design.
    let src = bars, srcPhys = barsPhys
    // allSettled, NOT all. The first version awaited both together, so when studio/bars
    // rejected — it caps limit at 2500 and 422s above it — the whole thing fell into the
    // catch and the export silently shrank back to the 300 bars on screen. It looked like
    // the wider fetch had simply not been wired up. One optional enrichment failing must
    // not discard a request that succeeded.
    // 2026-09-10: the five display layers shipped since 2026-09-06 (L-BAL, L-VX, OVD, VOL7,
    // SHAPE) had Superchart ROWS but no CSV columns, so a year of them was invisible to any
    // analysis done outside the app. They live in per-date maps sized to the screen (~400 bars),
    // which is why they cannot simply be read off `bars` here — the export fetches its own full
    // history for each, exactly as it already does for physics. RANK is per-bar on the signal
    // rows themselves and needs no extra fetch. Each is independent: allSettled, and a failure
    // blanks its own columns instead of shrinking the export.
    const MARK_LIMIT = 5000
    const marksFor = (fn) => (tf === '1d' ? fn(ticker, MARK_LIMIT) : Promise.resolve({ marks: [] }))
    const [sigRes, physRes, lbalRes, lvxRes, ovdRes, vol7Res, shapeRes, pvRes, veRes, anatRes, v4Res] = await Promise.allSettled([
      api.barSignals(ticker, tf, EXPORT_LIMIT),
      tf === '1d' ? api.studioBars(ticker, STUDIO_LIMIT) : Promise.resolve([]),
      marksFor(api.lbalMarks), marksFor(api.lvxMarks), marksFor(api.ovdmapMarks),
      marksFor(api.vol7Marks), marksFor(api.shapectxMarks), marksFor(api.pvMultiMarks),
      marksFor(api.volEchoMarks),
      // ▽△ anatomy for the WHOLE history (2026-10-05) — the screen's day1hMap covers ~300 days only,
      // so without this the V4 anatomy keys (x_anat_*, 5 pts each) would silently stop scoring there.
      marksFor(api.anatomyHistory),
      marksFor(api.v4Marks),
    ])
    const markMap = (res) => {
      const m = {}
      if (res.status !== 'fulfilled') return m
      for (const r of (res.value?.marks ?? [])) if (r?.date) m[String(r.date).slice(0, 10)] = r
      return m
    }
    const mLbal = markMap(lbalRes), mLvx = markMap(lvxRes), mOvd = markMap(ovdRes)
    const mVol7 = markMap(vol7Res), mShape = markMap(shapeRes), mPv = markMap(pvRes), mVe = markMap(veRes)
    const mAnat = markMap(anatRes)
    const mV4 = markMap(v4Res)   // stored V4 fired keys — same source as the V4 row and Ultra
    const missing = [['L-BAL', lbalRes], ['L-VX', lvxRes], ['OVD', ovdRes], ['VOL7', vol7Res],
                     ['SHAPE', shapeRes], ['PV', pvRes], ['VOL_ECHO', veRes], ['ANATOMY', anatRes]].filter(([, r]) => r.status === 'rejected').map(([n]) => n)
    if (missing.length) setError(`CSV: ${missing.join(', ')} could not be fetched; those columns will be blank`)
    const full = sigRes.status === 'fulfilled' ? sigRes.value : null
    if (full?.length) {
      const ph = {}
      if (physRes.status === 'fulfilled') {
        for (const r of (physRes.value || [])) {
          if (r?.date == null) continue
          const ps = {}
          for (const key in r) if (key.startsWith('phys_')) ps[key] = r[key]
          if (r.composite_full_suffix != null) ps.composite_full_suffix = r.composite_full_suffix
          if (r.full_suffix != null) ps.full_suffix = r.full_suffix
          ph[String(r.date).slice(0, 10)] = ps
        }
      } else {
        // said out loud rather than exported as empty columns, which would read as
        // "this was never measured"
        setError(`CSV: physics could not be fetched (${physRes.reason}); PHYS_ columns will be blank`)
      }
      src = full
      srcPhys = full.map(b => ({ ...b, ...(ph[String(b.date).slice(0, 10)] || {}) }))
    } else if (sigRes.status === 'rejected') {
      setError(`CSV: full history fetch failed (${sigRes.reason}) — exporting the ${bars.length} bars on screen`)
    }
    try {
    const join = (arr) => (arr ?? []).join(' ')
    const headers = [
      'date','open','high','low','close','vol_bucket','turbo_score',
      'rtb_phase','rtb_total','rtb_transition',
      'rtb_build','rtb_turn','rtb_ready','rtb_late','rtb_bonus3',
      'dbg_context_ready','dbg_t4_ctx','dbg_t6_ctx','dbg_t4t6_activation_plus',
      'dbg_launch_cluster_count','dbg_pending_phase','dbg_pending_phase_count',
      'Z','T','L','F','FLY','G','B','Combo','ULT','VOL','VABS','WICK',
      // ── Text Summary
      'SETUP','CONTEXT','GOG_TIER','ALL_SIGNALS',
      // ── Primary Scores
      'GOG_SCORE','SIGNAL_SCORE','SIGNAL_BUCKET','RESEARCH_SCORE','REGIME',
      // ── New score system
      'CLEAN_ENTRY_SCORE','SHAKEOUT_ABSORB_SCORE','ROCKET_SCORE',
      'EXTRA_BULL_SCORE','EXPERIMENTAL_SCORE',
      'HARD_BEAR_SCORE','VOLATILITY_RISK_SCORE',
      'FINAL_BULL_SCORE','FINAL_REGIME','FINAL_SCORE_BUCKET',
      // ── Model booleans
      'MDL_UM_GOG1','MDL_BH_GOG1','MDL_F8_GOG1','MDL_F8_BCT','MDL_F8_LRP',
      'MDL_L22_BCT','MDL_L22_LRP','MDL_BE_GOG1','MDL_BO_GOG1','MDL_Z10_GOG1',
      'MDL_LOAD_GOG1','MDL_260_GOG1','MDL_RKT_GOG1','MDL_F8_SVS','MDL_F8_CONS',
      'MDL_L22_SQB','MDL_3UP_GOG1','MDL_BLUE_GOG1','MDL_BX_GOG1','MDL_UM_LRP',
      'HAS_ELITE_MODEL','HAS_BEAR_MODEL',
      // ── Backward compat
      'BEARISH_RISK_SCORE',
      // ── Score Sub-Components
      'GOG_BASE_SCORE','PREMIUM_CONTEXT_SCORE','LOAD_CONTEXT_SCORE','L_RECLAIM_SCORE',
      'COMPRESSION_CONTEXT_SCORE','SQ_BCT_SCORE','BASE_SETUP_SCORE','RAW_SUPPORT_SCORE',
      'RISK_PENALTY','RESEARCH_FORWARD_SCORE',
      // ── Setup / GOG booleans
      'A','SM','N','MX',
      'GOG1','GOG2','GOG3','G1P','G2P','G3P','G1L','G2L','G3L','G1C','G2C','G3C',
      // ── Context signals
      'LD','LDS','LDC','LDP','LRC','LRP','WRC','F8C','SQB','BCT','SVS',
      // ── Raw signals
      'LOAD','SQ','W','F8',
      'L34','L43','L64','L22',
      'VBO_UP','BO_UP','BE_UP','BX_UP',
      'T10','T11','T12','Z10','Z11','Z12','Z4','Z6','Z9',
      'F3','F4','F6','F11','4BF','SIG_260308','L88','UM','SVS_RAW','CONS',
      'BUY_HERE','ATR_BREAKOUT','BOLL_BREAKOUT','HILO_BUY','RTV','THREE_G','ROCKET',
      // ── Diagnostics
      'ALREADY_EXTENDED_FLAG',
      'PCT_CHANGE_3D','PCT_CHANGE_5D','PCT_CHANGE_10D',
      'PCT_FROM_20D_HIGH','PCT_FROM_20D_LOW','DIST_20D_HIGH','VOL_RATIO_20D',
      'DOLLAR_VOLUME','GAP_PCT',
      // ── BETA Score
      'BETA_SCORE','BETA_RAW','BETA_SETUP','BETA_MOMENTUM','BETA_EXCESS','BETA_ZONE','BETA_AUTO_BUY',
      // ── Forward returns
      'FWD_1D','FWD_3D','FWD_5D','FWD_10D','MAX_HIGH_5D','MAX_HIGH_10D',
      'HIT_5PCT_5D','HIT_10PCT_5D','HIT_5PCT_10D','HIT_10PCT_10D',
      // ── Next event
      'BARS_TO_VBO','BARS_TO_GOG',
      'VBO_W5','VBO_W10','GOG_W5','GOG_W10',
      'RET_TO_NEXT_VBO_CLOSE','RET_TO_NEXT_VBO_HIGH',
      'RET_TO_NEXT_GOG_CLOSE','RET_TO_NEXT_GOG_HIGH',
      // ── All TurboScan signal booleans
      // VABS
      'SIG_BEST','SIG_STRONG','SIG_VBO_DN',
      'SIG_NS_VABS','SIG_ND_VABS','SIG_SC','SIG_BC','SIG_ABS','SIG_CLM',
      // UltraV2
      'SIG_BEST_UP','SIG_FBO_UP','SIG_EB_UP','SIG_3UP',
      'SIG_FBO_DN','SIG_EB_DN','SIG_4BF_DN',
      // L sub
      'SIG_FRI34','SIG_FRI43','SIG_FRI64',
      'SIG_L555','SIG_L2L4','SIG_BLUE',
      'SIG_CCI','SIG_CCI0R','SIG_CCIB',
      'SIG_BO_DN','SIG_BX_DN','SIG_BE_DN',
      'SIG_RL','SIG_RH','SIG_PP',
      // G individual
      'SIG_G1','SIG_G2','SIG_G4','SIG_G6','SIG_G11',
      // B individual
      'SIG_B1','SIG_B2','SIG_B3','SIG_B4','SIG_B5','SIG_B6',
      'SIG_B7','SIG_B8','SIG_B9','SIG_B10','SIG_B11',
      // F individual
      'SIG_F1','SIG_F2','SIG_F3','SIG_F4','SIG_F5','SIG_F6',
      'SIG_F7','SIG_F8','SIG_F9','SIG_F10','SIG_F11',
      // FLY sub
      'SIG_FLY_ABCD','SIG_FLY_CD','SIG_FLY_BD','SIG_FLY_AD',
      // Wick sub
      'SIG_WK_UP','SIG_WK_DN','SIG_X1','SIG_X2','SIG_X1G','SIG_X3',
      // Combo sub
      'SIG_BIAS_UP','SIG_BIAS_DN','SIG_SVS','SIG_CONSO',
      'SIG_P2','SIG_P3','SIG_P50','SIG_P89','SIG_BUY','SIG_3G',
      // VA + vol
      'SIG_VA','SIG_VOL_5X','SIG_VOL_10X','SIG_VOL_20X',
      // TZ / state
      'SIG_TZ','SIG_T','SIG_Z',
      'SIG_TZ3','SIG_TZ2','SIG_TZ_FLIP',
      'SIG_CD','SIG_CA','SIG_CW','SIG_SEQ_BCONT',
      // ── NS/ND Delta (disambiguated from VABS)
      'SIG_NS_DELTA','SIG_ND_DELTA',
      // ── Meta family any-flags
      'SIG_ANY_F','SIG_ANY_B','SIG_ANY_P','SIG_ANY_D',
      'SIG_L_ANY','SIG_BE_ANY','SIG_GOG_PLUS','SIG_NOT_EXT',
      // ── Price vs EMA
      'PRICE_GT_20','PRICE_GT_50','PRICE_GT_89','PRICE_GT_200',
      'PRICE_LT_20','PRICE_LT_50','PRICE_LT_89','PRICE_LT_200',
      // ── RSI filters
      'RSI_LE_35','RSI_GE_70',
      // ── Source / cross-engine
      'YF_SOURCE','CROSS_2PLUS','CROSS_3PLUS','CROSS_4PLUS','EARLY_E',
      // ── P66/P55
      'SIG_P66','SIG_P55',
      // ── D-family PREDN
      'SIG_D66','SIG_D55','SIG_D89','SIG_D50','SIG_D3','SIG_D2',
      'U_SIG','DN_SIG','U_N','DN_N','UB_EARLY',
      // ── Delta extras
      'SIG_FLP_UP','SIG_ORG_UP','SIG_DD_UP_RED','SIG_D_UP_RED',
      'SIG_D_DN_GREEN','SIG_DD_DN_GREEN',
      // ── CISD
      'SIG_CISD_CPLUS','SIG_CISD_CPLUS_MINUS','SIG_CISD_CPLUS_MM',
      // ── PARA context
      'SIG_PARA_PREP','SIG_PARA_START','SIG_PARA_PLUS','SIG_PARA_RETEST',
      // ── 260523 / ULTRA signals (sync with ULTRA screener)
      'ad_fresh','ad_cluster',
      'wyc_phase','wyc_spring','wyc_sos','wyc_in_tr','wyc_sow',
      'prebreak_score','prebreak_prime','prebreak_ready','prebreak_watch',
      'pb_lvbo','pb_wvf_confirm','pb_stop_cause','pb_macro_penalty',
      // swing_type (stamped on the PIVOT bar = 3 bars before it is known) dropped 2026-11-23 — user: only what is known at
      // the bar's close. SWING_CONF carries the same swing on its confirmation bar.
      'SWING_CONF',
      // ── All scores (2026-07-18 — every score visible historically in the export)
      'ultra_score','ultra_score_band','ultra_score_v3','ultra_score_v3_band',
      'prebreak_v2','prebreak_v3','rev_buy','brk_buy','mtf_echo','mtf_score_conf','turn_echo_n','h4_rev_today','h1_rev_today','fly_fresh','EDGES', 'ZYY', 'SETUP_MARKS', 'FOCUS_PB', 'BOX7', 'BOX7_WEEKS', 'BOX7_LOW', 'BOX7_HIGH', 'BOX7_OUT', 'BOX7_OUT_LOW', 'BOX7_OUT_HIGH', 'DBOX7', 'DBOX7_DAYS', 'DBOX7_LOW', 'DBOX7_HIGH', 'POC', 'POC_SIDE', 'POC_DIST', 'EMA20_DEG', 'EMA50_DEG', 'EMA200_DEG', 'EMA_TURN', 'SEQ34', 'SEQ34_WIN', 'SEQ34_DSR', 'SEQ34_COARSE', 'SEQ34_PS_MED', 'SEQ_CTX', 'SEQ_CTX_UP', 'SEQ_ENS', 'SEQ_ENS_UP', 'CONF', 'CONF_TOP', 'CONF_EXT', 'CONF_EXT_TOP',
      // ── chart↔CSV parity (2026-07-21): everything the Superchart renders
      'L_SIG','L34_GRADE','BAR_BODY_WICK','BAR_GAP_RANGE','BAR_LINE5','SUFFIX','BUY_SCORE','RSI','CCI','PROFILE_SCORE','PROFILE_CAT','EDGE_GOLD',
      'SEQ_CTX_LAYER','SEQ_CTX_KIND','SEQ_CTX_MEAN','SEQ_CTX_SIG','SEQ_ENS_DETAIL',
      // ── ATR time-to-target forecast (2026-07-26): per-bar historical forecast for review
      ...FORECAST_CSV_HEADERS,
      'NO_VOL_EVENT',
      // 💥15m cell (2026-10-10; digit colours O>3 lime · C>1.3× own norm amber (C>5 without a norm) · M>3.3 sky, user): O / C / M ratios, Δ = M − C, ΔO = O − M, zone BLUE/ORANGE/FUCHSIA (lib/vol15.js)
      'VOL15_O','VOL15_C','VOL15_M','VOL15_D','VOL15_DO','VOL15_ZONE','VOL15_C_REL','VOL15_DU',
      'TURN_PCT','TURN_BASE','TURN_X','TURN_PLUS','TURN_PLUS_X',
      // 🔄W / 🔄+W (TURN_W_V1, 2026-10-24): weekly turn-chance RANK 1-10, on the week's last trading day only
      'TURN_W_RANK','TURN_PLUS_W_RANK',
      // ⚡/🌱 (HUMP_V1, 2026-10-24): days a rising run needed to reach +30 %, on that bar only
      'RUN30_DAYS',
      // 📌 PINNED (PINNED_NOTE_V1, 2026-10-25): 20-close range ≤ 3 % and ATR ≤ 1.5 % — a stock stuck to one price (pending deal)
      'PINNED',
      // ⬇ ACC_STEP (2026-10-25): ACC_TR step number on its onset bar (1, 2, 3 …)
      'ACC_STEP',
      // 🅡 RITA (2026-10-25): the user's three Pine indicators, space-separated codes (backend/rita.py)
      'RITA',
      // 🧩 STRUCT (2026-12-06): Struct marks of the bar, e.g. "▭△╲3↑" (backend/struct_signals.py)
      'STRUCT',
      // ⛓ ▭ CHAIN (2026-12-07): chain chips of the bar, e.g. "⛓4↗↑" (backend/struct_signals.py)
      'STRUCT_CHAIN',
      // ↩ BREAK_HOLD (2026-12-11): P(back across the level in 5 sessions) on swing HH / LL breaks and ▭ exits, e.g. "HH↩59 →↩41" (break_hold.py)
      'STRUCT_HOLD',
      // 🔺P(HL) (2026-11-04): candidate higher low → % chance of a confirmed HL / HL then HH (backend/phl.py), context only
      'P_HL','P_HL_HH',
      // 🛤 PATH (2026-12-09): leg quality on the HL1 / HL2 (and ↓ LH1 / LH2) confirmation bar + % that held 120 bars, e.g. "🛤✓✓74 🛤↓✓✗55" (swing_path.py)
      'PATH',
      // 〽️ EW (2026-12-11): automatic Elliott phase (↑3 …), likely next swing (HH✓ = decided), its 2004-21 %, invalidation (elliott.py)
      'EW','EW_NEXT','EW_P','EW_INV','EW_ABC','EW3','EW3_NEXT','EW3_P','EW3_INV','EW3_ABC','EWA','EWA_K','EWA_MODE','EWA_NEXT','EWA_P','EWA_INV',
      // 〰 FURIE (2026-11-04): best formula on the last 32 bars, R² %, deviation %, last-bar σ, out-of-sample skill %, period / phase
      'FURIE','FURIE_R2','FURIE_RMS','FURIE_Z','FURIE_SKILL','FURIE_PER','FURIE_PHASE',
      'FURIE128','FURIE128_R2','FURIE128_RMS','FURIE128_Z','FURIE128_SKILL','FURIE128_PER','FURIE128_PHASE','FURIE_X',
      'FURIE12','FURIE12_R2','FURIE12_RMS','FURIE12_Z','FURIE12_SKILL','FURIE64','FURIE64_R2','FURIE64_RMS','FURIE64_Z','FURIE64_SKILL','FURIE_X4',
      // 🕯 W2 (2026-11-04): opposite dominant wicks on two bars (↑↓ / ↓↑), bar-2 body vs bar-1 body, colours, wick %s, strict WP too
      'W2','W2_POS','W2_COL','W2_W1','W2_W2','W2_STRICT','UWR','ROW_A','ROW_B','ROW_C','ROW_A_DEC','ROW_B_DEC','ROW_C_DEC',
      // 📦 BOX (2026-11-08): wide high base — position third, first lower-third close, box high / low, range %, age
      'BOX','BOX_FIRST','BOX_HI','BOX_LO','BOX_RNG','BOX_AGE',
      // 〰 RSI coil (2026-11-12): 1D coil-retest signal, min 1H RSI over the retest days, 🌊 washout (< 25)
      'RCOIL','RCOIL_H1MIN','RCOIL_WASH','RCOIL_H4MIN','RCOIL_WASH4',
      'BIGMOVE_AXES','BIGMOVE_AX_LIST','BIGMOVE_P','BIGMOVE_EXP','BIGMOVE_X','BIGMOVE_ATRQ','BIGMOVE_ATRCHG','BIGMOVE_VOLMAX','BIGMOVE_OFF52',
      // 🏛 TR (2026-11-08): Wyckoff range — context, kind, low / high, touch ceiling / floor, third, age, the bar's events
      'TR_DIR','TR_KIND','TR_LO','TR_HI','TR_CEIL','TR_FLOOR','TR_POS','TR_AGE','TR_EV','TR_PHASE','TR_TYPE',
      // 📈 E1 (EARN_E123_V1, 2026-10-29): E1 / ER on earnings reaction days, the reaction in ATR over SPY, BMO / AMC
      'E1','E1_AR','E1_SESS',
      // ⚖️ EVIDENCE (BOTTOM_EVIDENCE_V1, 2026-10-13): count of agreeing axes in t-2..t and their letters (E C A M T V S Q)
      'EV_N','EV_AX',
      // ⚖️W (2026-10-24): weekly count — axes present on ANY day of the ISO week, on the week's last trading day only
      'EV_W_N','EV_W_AX',
      // ⛰ VBZ (2026-10-22): state vs the latest volume-peak body zone (A above · I inside · B below), flip ↑/↓, zone top/bot — descriptive (VBB_RETEST_V1 0/8)
      'VBZ_STATE','VBZ_FLIP','VBZ_TOP','VBZ_BOT',
      // 📶 TC (2026-10-22): Webull / Trading Central technical-signal mirror (backend/tc_events.py) — descriptive, TC_EVENTS_V1 0/24
      'TC_BULL','TC_BEAR','TC_BULL_W','TC_BEAR_W',
      // ▽△ + HL💪🏆 (2026-10-22, backend/anat_hl.py): verdict, score, 💪 SPY-RS, 🏆 sector-RS (+bench), higher-low-with-RS flag, its reference bottom and % above — display only, unmeasured
      'ANAT_V','ANAT_S','ANAT_RS','ANAT_RS_SEC','ANAT_RS_BENCH','ANAT_HL','ANAT_HL_REF','ANAT_HL_PCT',
      'ANAT_LL','ANAT_LL_REF','ANAT_LL_PCT',
      // 🌡️ macro VIX-up (2026-10-23): date-level report-only context (edge_replay.macro_vix_flags)
      'MACRO_VIX_UP','MASS_BOTTOM','MASS_BOTTOM_SHARE',
      // DU/PU/PUP/PUU/DUU/DUP (2026-10-14): the P/D EMA-cross family with RSI + follow-through context (backend/pd_seq.py)
      'PD_BULL','PD_BEAR',
      // ── 📐 oscillator divergence × 🏆RS (2026-07-28) — stored per bar so the history
      // accumulates in these exports. DIV_BUY/DIV_DEEP = the validated long tiers
      // (+2.58 / +3.34, 5/5yr); DIV_TOP = the suppressor (−2.94/pf0.85, "do not open a
      // long / consider exiting"). Rare by construction: ~0.16 buy and ~0.32 top fires
      // per ticker per YEAR, so most rows are legitimately 0.
      'DIV_BUY','DIV_DEEP','DIV_TOP',
      // the graduated funnel: 1 raw · 2 in-zone-but-RS-blocked · 3 signal · 4 deep. Stage 2 is
      // the near-miss — far more common than a completion, and the reason the row exists.
      'DIV_R_BULL_STAGE','DIV_R_BEAR_STAGE','DIV_C_BULL_STAGE','DIV_C_BEAR_STAGE',
      'DIV_PIVOT_RSI','DIV_PIVOT_CCI','DIV_RS_INTACT',
      // ── ⚛ physics, straight from the DB columns.
      // Exported RAW — every field on every bar, never the ⚛ row's display filter. The
      // filter is a reading aid for a screen; a CSV is for work done elsewhere, and a
      // export that silently dropped three quarters of the rows to match what was on
      // screen would be discovered as missing data long after the analysis was written.
      'PHYS_R','PHYS_REGIME','PHYS_M','PHYS_E','PHYS_K','PHYS_C','PHYS_H','PHYS_S',
      'PHYS_AD','PHYS_GAP_TRUE','PHYS_WYC','PHYS_LINE6',
      'PHYS_R_RAW','PHYS_M_RAW','PHYS_E_RAW','PHYS_K_X','PHYS_C_RAW','PHYS_H_RAW',
      'PHYS_E_RELEASE','PHYS_S_NET',
      // ── The five display layers shipped 2026-09-06..10. Every one of them is DESCRIPTIVE:
      // its research family closed NULL / 0 BUILD, and none feeds a score. They are exported so
      // the co-occurrence work can be done on them OUTSIDE the app — which is the whole reason
      // the gap was noticed.
      // L-BAL — 15m L-label balance of the session (INTRADAY_EFFORT_BALANCE_V1: 16/16 NULL)
      'LBAL_UDN','LBAL_UDN_C','LBAL_MARKS','LBAL_TEXT','LBAL_COLOUR','LBAL_NPOS','LBAL_NNEG',
      // L-VX — daily L34/L46 graded V · VL · VH · VX
      'LVX_LABEL','LVX_FAM','LVX_TIER','LVX_V','LVX_LV15','LVX_LV1H',
      // OVD daily map (sealed OVD family: 0 BUILD / 0 VETO)
      'OVD_TOKENS','OVD_RV_O60','OVD_RV_C60','OVD_RECLAIM60','OVD_HANDOFF60',
      // VOL7 — 7-level volume regime. M5/M6 are NOT the app's WLNBB B/VB bucket.
      'VOL7_LABEL','VOL7_MR','VOL7_SG','VOL7_RATIO','VOL7_CONS','VOL7_TRANS','VOL7_MARKS',
      // 🏅 RANK — per-bar on the signal rows already, no extra fetch
      'RANK_PCT','RANK_EDGE','RANK_FAM','RANK_N',
      // SHAPE × CONTEXT — 4 sealed families, k = 21, 0 BUILD. SHAPE_LSTUP_VETO is the ONE cell
      // with two-window evidence (LST↑ −0.63 MINE / −0.47 VERIFY, DSR_neg 0.998) and it is a
      // VETO. SHAPE_BY_FAM / SHAPE_BY_DEN are the 🎯 / 🔁 marks — measured MONOTONICALLY WORSE
      // with more clustering, so they are context, not strength.
      'SHAPE_CODE','SHAPE_ARROW','SHAPE_LABEL','SHAPE_GRADE','SHAPE_VR','SHAPE_ABSORB','SHAPE_DRY',
      'SHAPE_SWEET','SHAPE_POS20','SHAPE_FLOOR','SHAPE_TOUCHES','SHAPE_KEY','SHAPE_RS','SHAPE_RSI',
      'SHAPE_BAND','SHAPE_KNIFE_VETO','SHAPE_LSTUP_VETO','SHAPE_DIR_UP','SHAPE_DIR_DN',
      'SHAPE_CL_FAM','SHAPE_CL_BARS','SHAPE_BY_FAM','SHAPE_BY_DEN','SHAPE_MARK','SHAPE_LEGS',
      'SHAPE_MID','SHAPE_EXP','SHAPE_CON','SHAPE_LAST','SHAPE_WRAP','SHAPE_COIL','SHAPE_MOTH',
      // PRICE × VOLUME — the nine ordinal shapes, on BOTH price sources, because they agree on only
      // 52.7% of firing sessions. PV_MULTI_V1 sealed k = 9 → 0 BUILD / 4 VETO_CANDIDATE / 5 NULL,
      // every cell negative in MINE. PV_VETO_* marks the four (REV RE2 UPP RUP): recorded, NOT
      // applied. Never a ranking input.
      'PV_CLOSE','PV_OHLC4','PV_AGREE','PV_VETO_CLOSE','PV_VETO_OHLC4',
      // VOL ECHO — "260925_VOL_ECHO" at its defaults. Descriptive: every long study NULL. VE_SPK = first echo of a spike, on the echo bar (causal since 2026-11-23; was
      // hindsight on the spike bar). VE_QR_REL_VETO = the QR_REL_V1
      // veto shape (yesterday Q∧R, today the first ▲): confirmed, recorded, NOT applied.
      'VE_SPIKE','VE_SPK','VE_ECHO','VE_ECHO_GAP','VE_ECHO_NMATCH','VE_ECHO_COL','VE_ECHO_VR','VE_ECHO_HITS',
      'VE_Q','VE_QN','VE_R','VE_RN','VE_REL_UP','VE_REL_DN','VE_REL_N','VE_REL_Q',
      'VE_BO','VE_BD','VE_BOV','VE_BDV','VE_BO_AGE','VE_BOV_X',
      'VE_ZONE_ARMED','VE_ZONE_TOP','VE_ZONE_BOT','VE_ZONE_POS','VE_QR_REL_VETO',
      // ── V4 (2026-10-05, user: "V4 qulebi istoriulad csv-shi") — the SAME score the Superchart V4
      // row shows (v4Score over V4_ALL_GROUPS with V4_WEIGHTS, lookback 1), computed on EVERY exported
      // bar from the same merge barsV4 uses, but fed by the export's full-history fetches. V4_N = how
      // many catalog signals fired; V4_FIRED = their labels (weight > 0 ones carry the score).
      'V4_SCORE','V4_N','V4_FIRED',
    ]
    const ctx = (b, tok) => (b.context ?? []).includes(tok) ? 1 : 0
    const s = (b, k) => b[k] ?? 0
    // display-layer cells: a miss must export as empty / 0, never as a stale neighbour's value
    const B01 = (v) => (v ? 1 : 0)
    const NUM = (v, d = 2) => (v == null || Number.isNaN(Number(v)) ? '' : Number(v).toFixed(d))
    const _atrArr = computeAtr14(src)
    // physics lives in a separate fetch keyed by date; srcPhys is src already merged
    const _phys = Object.fromEntries(srcPhys.map(b => [b.date, b]))
    const rows = src.map((b, _bi) => [
      b.date,
      b.open?.toFixed(2), b.high?.toFixed(2), b.low?.toFixed(2), b.close?.toFixed(2),
      b.vol_bucket ?? '',
      b.turbo_score ?? 0,
      b.rtb_phase ?? '',
      b.rtb_total ?? 0,
      b.rtb_transition ?? '',
      b.rtb_build ?? 0,
      b.rtb_turn ?? 0,
      b.rtb_ready ?? 0,
      b.rtb_late ?? 0,
      b.rtb_bonus3 ?? 0,
      b.dbg_context_ready ? 1 : 0,
      b.dbg_t4_ctx ? 1 : 0,
      b.dbg_t6_ctx ? 1 : 0,
      b.dbg_t4t6_activation_plus ? 1 : 0,
      b.dbg_launch_cluster_count ?? 0,
      b.dbg_pending_phase ?? '',
      b.dbg_pending_phase_count ?? 0,
      b.tz?.startsWith('Z') ? b.tz : '',
      b.tz?.startsWith('T') ? b.tz : '',
      join(b.l),
      join(b.f),
      join(b.fly),
      join(b.g),
      join(b.b),
      join((b.combo ?? []).filter(s => !PREUP_SET.has(s))),
      join(b.ultra),
      join(b.vol),
      join(b.vabs),
      join(b.wick),
      // ── Text Summary
      join(b.setup), join(b.context), b.gog_tier ?? '', b.all_signals ?? '',
      // ── Primary Scores
      b.gog_score ?? 0,
      b.signal_score ?? 0, b.signal_bucket ?? '', b.research_score ?? 0, b.regime ?? '',
      // ── New score system
      b.clean_entry_score ?? 0, b.shakeout_absorb_score ?? 0, b.rocket_score ?? 0,
      b.extra_bull_score ?? 0, b.experimental_score ?? 0,
      b.hard_bear_score ?? 0, b.volatility_risk_score ?? 0,
      b.final_bull_score ?? 0, b.final_regime ?? '', b.final_score_bucket ?? '',
      // ── Model booleans
      b.mdl_um_gog1 ?? 0, b.mdl_bh_gog1 ?? 0, b.mdl_f8_gog1 ?? 0,
      b.mdl_f8_bct ?? 0,  b.mdl_f8_lrp ?? 0,
      b.mdl_l22_bct ?? 0, b.mdl_l22_lrp ?? 0, b.mdl_be_gog1 ?? 0,
      b.mdl_bo_gog1 ?? 0, b.mdl_z10_gog1 ?? 0,
      b.mdl_load_gog1 ?? 0, b.mdl_260_gog1 ?? 0, b.mdl_rkt_gog1 ?? 0,
      b.mdl_f8_svs ?? 0, b.mdl_f8_cons ?? 0,
      b.mdl_l22_sqb ?? 0, b.mdl_3up_gog1 ?? 0, b.mdl_blue_gog1 ?? 0,
      b.mdl_bx_gog1 ?? 0, b.mdl_um_lrp ?? 0,
      b.has_elite_model ?? 0, b.has_bear_model ?? 0,
      // ── Backward compat
      b.bearish_risk_score ?? 0,
      // ── Score Sub-Components
      b.gog_base_score ?? 0, b.premium_context_score ?? 0, b.load_context_score ?? 0,
      b.l_reclaim_score ?? 0, b.compression_context_score ?? 0, b.sq_bct_score ?? 0,
      b.base_setup_score ?? 0, b.raw_support_score ?? 0,
      b.risk_penalty ?? 0, b.research_forward_score ?? 0,
      // ── Setup / GOG booleans
      (b.setup ?? []).includes('A')  ? 1 : 0,
      (b.setup ?? []).includes('SM') ? 1 : 0,
      (b.setup ?? []).includes('N')  ? 1 : 0,
      (b.setup ?? []).includes('MX') ? 1 : 0,
      b.gog1 ?? 0, b.gog2 ?? 0, b.gog3 ?? 0,
      b.g1p ?? 0, b.g2p ?? 0, b.g3p ?? 0,
      b.g1l ?? 0, b.g2l ?? 0, b.g3l ?? 0,
      b.g1c ?? 0, b.g2c ?? 0, b.g3c ?? 0,
      // ── Context signals
      ctx(b,'LD'), ctx(b,'LDS'), ctx(b,'LDC'), ctx(b,'LDP'),
      ctx(b,'LRC'), ctx(b,'LRP'), ctx(b,'WRC'), ctx(b,'F8C'),
      ctx(b,'SQB'), ctx(b,'BCT'), ctx(b,'SVS'),
      // ── Raw signals
      b.raw_load ?? 0, b.raw_sq ?? 0, b.raw_w ?? 0, b.raw_f8 ?? 0,
      b.raw_l34 ?? 0, b.raw_l43 ?? 0, b.raw_l64 ?? 0, b.raw_l22 ?? 0,
      b.raw_vbo_up ?? 0, b.raw_bo_up ?? 0, b.raw_be_up ?? 0, b.raw_bx_up ?? 0,
      b.raw_t10 ?? 0, b.raw_t11 ?? 0, b.raw_t12 ?? 0,
      b.raw_z10 ?? 0, b.raw_z11 ?? 0, b.raw_z12 ?? 0,
      b.raw_z4 ?? 0, b.raw_z6 ?? 0, b.raw_z9 ?? 0,
      b.raw_f3 ?? 0, b.raw_f4 ?? 0, b.raw_f6 ?? 0, b.raw_f11 ?? 0,
      b.raw_bf4 ?? 0, b.raw_sig260308 ?? 0, b.raw_l88 ?? 0, b.raw_um ?? 0,
      b.raw_svs_raw ?? 0, b.raw_cons ?? 0,
      b.raw_buy_here ?? 0, b.raw_atr_brk ?? 0, b.raw_bb_brk ?? 0,
      b.raw_hilo_buy ?? 0, b.raw_rtv ?? 0, b.raw_three_g ?? 0, b.raw_rocket ?? 0,
      // ── Diagnostics
      b.already_extended ?? 0,
      b.pct_change_3d ?? '', b.pct_change_5d ?? '', b.pct_change_10d ?? '',
      b.pct_from_20d_high ?? '', b.pct_from_20d_low ?? '',
      b.distance_to_20d_high_pct ?? '', b.volume_ratio_20d ?? '',
      b.dollar_volume ?? '', b.gap_pct ?? '',
      // ── BETA Score
      b.beta_score ?? '', b.beta_raw ?? '', b.beta_setup ?? '', b.beta_momentum ?? '',
      b.beta_excess ?? '', b.beta_zone ?? '', b.beta_auto_buy ? 1 : 0,
      // ── Forward returns
      b.fwd_close_1d ?? '', b.fwd_close_3d ?? '', b.fwd_close_5d ?? '', b.fwd_close_10d ?? '',
      b.max_high_5d_pct ?? '', b.max_high_10d_pct ?? '',
      b.hit_5pct_5d ?? 0, b.hit_10pct_5d ?? 0, b.hit_5pct_10d ?? 0, b.hit_10pct_10d ?? 0,
      // ── Next event
      b.bars_to_next_vbo ?? '', b.bars_to_next_gog ?? '',
      b.vbo_within_5 ?? 0, b.vbo_within_10 ?? 0, b.gog_within_5 ?? 0, b.gog_within_10 ?? 0,
      b.ret_to_next_vbo_close ?? '', b.ret_to_next_vbo_high ?? '',
      b.ret_to_next_gog_close ?? '', b.ret_to_next_gog_high ?? '',
      // ── All TurboScan signal booleans
      s(b,'sig_best'), s(b,'sig_strong'), s(b,'sig_vbo_dn'),
      s(b,'sig_ns_vabs'), s(b,'sig_nd_vabs'), s(b,'sig_sc'), s(b,'sig_bc'), s(b,'sig_abs'), s(b,'sig_clm'),
      s(b,'sig_best_up'), s(b,'sig_fbo_up'), s(b,'sig_eb_up'), s(b,'sig_3up'),
      s(b,'sig_fbo_dn'), s(b,'sig_eb_dn'), s(b,'sig_4bf_dn'),
      s(b,'sig_fri34'), s(b,'sig_fri43'), s(b,'sig_fri64'),
      s(b,'sig_l555'), s(b,'sig_l2l4'), s(b,'sig_blue'),
      s(b,'sig_cci'), s(b,'sig_cci0r'), s(b,'sig_ccib'),
      s(b,'sig_bo_dn'), s(b,'sig_bx_dn'), s(b,'sig_be_dn'),
      s(b,'sig_rl'), s(b,'sig_rh'), s(b,'sig_pp'),
      s(b,'sig_g1'), s(b,'sig_g2'), s(b,'sig_g4'), s(b,'sig_g6'), s(b,'sig_g11'),
      s(b,'sig_b1'), s(b,'sig_b2'), s(b,'sig_b3'), s(b,'sig_b4'), s(b,'sig_b5'), s(b,'sig_b6'),
      s(b,'sig_b7'), s(b,'sig_b8'), s(b,'sig_b9'), s(b,'sig_b10'), s(b,'sig_b11'),
      s(b,'sig_f1'), s(b,'sig_f2'), s(b,'sig_f3'), s(b,'sig_f4'), s(b,'sig_f5'), s(b,'sig_f6'),
      s(b,'sig_f7'), s(b,'sig_f8'), s(b,'sig_f9'), s(b,'sig_f10'), s(b,'sig_f11'),
      s(b,'sig_fly_abcd'), s(b,'sig_fly_cd'), s(b,'sig_fly_bd'), s(b,'sig_fly_ad'),
      s(b,'sig_wk_up'), s(b,'sig_wk_dn'), s(b,'sig_x1'), s(b,'sig_x2'), s(b,'sig_x1g'), s(b,'sig_x3'),
      s(b,'sig_bias_up'), s(b,'sig_bias_dn'), s(b,'sig_svs'), s(b,'sig_conso'),
      s(b,'sig_p2'), s(b,'sig_p3'), s(b,'sig_p50'), s(b,'sig_p89'), s(b,'sig_buy'), s(b,'sig_3g'),
      s(b,'sig_va'), s(b,'sig_vol_5x'), s(b,'sig_vol_10x'), s(b,'sig_vol_20x'),
      s(b,'sig_tz'), s(b,'sig_t'), s(b,'sig_z'),
      s(b,'sig_tz3'), s(b,'sig_tz2'), s(b,'sig_tz_flip'),
      s(b,'sig_cd'), s(b,'sig_ca'), s(b,'sig_cw'), s(b,'sig_seq_bcont'),
      // ── NS/ND Delta
      s(b,'sig_ns_delta'), s(b,'sig_nd_delta'),
      // ── Meta flags
      s(b,'sig_any_f'), s(b,'sig_any_b'), s(b,'sig_any_p'), s(b,'sig_any_d'),
      s(b,'sig_l_any'), s(b,'sig_be_any'), s(b,'sig_gog_plus'), s(b,'sig_not_ext'),
      // ── Price vs EMA
      s(b,'sig_price_gt_20'), s(b,'sig_price_gt_50'),
      s(b,'sig_price_gt_89'), s(b,'sig_price_gt_200'),
      s(b,'sig_price_lt_20'), s(b,'sig_price_lt_50'),
      s(b,'sig_price_lt_89'), s(b,'sig_price_lt_200'),
      // ── RSI
      s(b,'sig_rsi_le_35'), s(b,'sig_rsi_ge_70'),
      // ── Source / cross
      s(b,'sig_yf_source'),
      s(b,'sig_cross_2plus'), s(b,'sig_cross_3plus'),
      s(b,'sig_cross_4plus'), s(b,'sig_early_e'),
      // ── P66/P55
      s(b,'sig_p66'), s(b,'sig_p55'),
      // ── D-family
      s(b,'sig_d66'), s(b,'sig_d55'), s(b,'sig_d89'),
      s(b,'sig_d50'), s(b,'sig_d3'),  s(b,'sig_d2'),
      b.u_sig ?? '', b.dn_sig ?? '', b.u_n || '', b.dn_n || '', b.ub_early || '',
      // ── Delta extras
      s(b,'sig_flp_up'),    s(b,'sig_org_up'),
      s(b,'sig_dd_up_red'), s(b,'sig_d_up_red'),
      s(b,'sig_d_dn_green'), s(b,'sig_dd_dn_green'),
      // ── CISD
      s(b,'sig_cisd_cplus'), s(b,'sig_cisd_cplus_minus'), s(b,'sig_cisd_cplus_mm'),
      // ── PARA context
      s(b,'sig_para_prep'), s(b,'sig_para_start'),
      s(b,'sig_para_plus'), s(b,'sig_para_retest'),
      // ── 260523 / ULTRA signals
      b.ad_fresh ? 1 : 0,
      b.ad_cluster ? 1 : 0,
      b.wyc_phase ?? '',
      b.wyc_spring ? 1 : 0,
      b.wyc_sos ? 1 : 0,
      b.wyc_in_tr ? 1 : 0,
      b.wyc_sow ? 1 : 0,
      b.prebreak_score ?? 0,
      b.prebreak_prime ? 1 : 0,
      b.prebreak_ready ? 1 : 0,
      b.prebreak_watch ? 1 : 0,
      b.pb_lvbo ? 1 : 0,
      b.pb_wvf_confirm ? 1 : 0,
      b.pb_stop_cause ? 1 : 0,
      b.pb_macro_penalty ? 1 : 0,
      // swing chip on the bar it became known (pivot + 3) incl. LL·sHL / HH·sLH; pivot date + price + protected level
      (b.swing_conf ?? []).map(r => `${r.chip}@${r.piv_date}:${r.price}${r.ref_date ? `>${r.ref_date}:${r.ref_price}` : ''}`).join(' '),
      // ── All scores (must stay in sync with the score headers above)
      b.ultra_score ?? '',
      b.ultra_score_band ?? '',
      b.ultra_score_v3 ?? '',
      b.ultra_score_v3_band ?? '',
      v2Map[String(b.date).slice(0, 10)]?.v2 ?? '',
      b.prebreak_v3 ?? '',
      b.rev_buy ? 1 : 0,
      b.brk_buy ? 1 : 0,
      b.mtf_echo === true ? 1 : (b.mtf_echo === false ? 0 : ''),
      b.mtf_score_conf ?? '',
      b.turn_echo_n ?? '',
      b.h4_rev_today ? 1 : 0,
      b.h1_rev_today ? 1 : 0,
      b.fly_fresh ? 1 : 0,
      join(b.edges),
      join(b.zyy),
      join(b.setup_marks),
      (b.step_row ?? []).map(([n, side]) => n + (side > 0 ? '↑' : '↓')).join(' '),
      !b.box7 ? '' : b.box7[3] || b.box7[2] === 7 ? box7Mark(b) : 'IN',
      b.box7?.[2] ?? '',
      b.box7?.[0] ?? '',
      b.box7?.[1] ?? '',
      box7Out(b),
      b.box7_out?.[1] ?? '',
      b.box7_out?.[2] ?? '',
      !b.dbox7 ? '' : b.dbox7[3] || b.dbox7[2] === 7 ? dbox7Mark(b) : 'IN',
      b.dbox7?.[2] ?? '',
      b.dbox7?.[0] ?? '',
      b.dbox7?.[1] ?? '',
      b.poc ?? '',
      b.poc_side ?? '',
      b.poc_dist ?? '',
      b.ema_ang?.[0] ?? '',
      b.ema_ang?.[1] ?? '',
      b.ema_ang?.[2] ?? '',
      Object.entries(b.ema_turn ?? {}).map(([n, t]) => `${n}${t[0] > 0 ? '⤴' : '⤵'}`).join(' '),
      b.seq34 ? b.seq34.seq : '',
      b.seq34?.win ?? '',
      b.seq34?.dsr ?? '',
      b.seq34?.coarse ? 1 : 0,
      b.seq34?.ps_med ?? '',
      b.seq_ctx ? `${b.seq_ctx.dir}:${b.seq_ctx.seq}` : '',
      b.seq_ctx?.up ?? '',
      b.seq_ens ? `${b.seq_ens.n_up}up/${b.seq_ens.n_dn}dn` : '',
      b.seq_ens?.up_avg ?? '',
      b.conf ?? '',
      b.conf_top ?? '',
      b.conf_ext ?? '',
      b.conf_ext_top ?? '',
      b.l_sig ?? '',
      b.l34_grade ?? '',
      b.bar_body_wick ?? '',
      b.bar_gap_range ?? '',
      b.bar_line5 ?? '',
      _phys[b.date]?.composite_full_suffix ?? _phys[b.date]?.full_suffix ?? '',
      b.buy_score ?? '',
      b.rsi ?? b.RSI ?? '',
      b.cci ?? b.CCI ?? '',
      b.profile_score ?? '',
      b.profile_category ?? '',
      (b.rev_buy && b.mtf_echo !== false && (b.edges ?? []).some(e => ['QZC', 'D+L1', 'RTB', 'RTB🟡', 'P55'].includes(e))) ? 1 : 0,
      b.seq_ctx?.layer ?? '',
      b.seq_ctx?.kind ?? '',
      b.seq_ctx?.mean ?? '',
      b.seq_ctx?.sig ?? '',
      b.seq_ens ? b.seq_ens.detail.map(v => `${v.layer}:${v.kind === 'tail' ? '~' : v.dir === 'up' ? '+' : '-'}${Math.round(v.up)}`).join('|') : '',
      ...forecastCsvCells(b.close > 0 ? _atrArr[_bi] / b.close : 0),
      b.no_vol_event ? 1 : 0,
      ...(() => { const v = vol15Row(b); return [b.vol_open_x ?? '', b.vol_close_x ?? '', b.vol_mid_x ?? '', v.dl ?? '', v.dlo ?? '', VOL15_ZONE_NAME[v.zone] ?? '', b.vol_close_rel ?? '', b.vol_open_x != null && b.vol_close_x != null ? +(b.vol_close_x - b.vol_open_x).toFixed(2) : ''] })(),
      b.turn_pct ?? '', b.turn_base ?? '', b.turn_x ?? '', b.turn_plus ?? '', b.turn_plus_x ?? '',
      b.turnw_rank ?? '', b.turnw_plus_rank ?? '',
      b.run30_days ?? '',
      b.pinned ? 1 : 0,
      b.acc_step ?? '',
      (b.rita ?? []).join(' '),
      (b.struct ?? []).map(structChip).join(' '),
      (b.st_chain ?? []).map(chainChip).join(' '),
      (b.hold ?? []).map(holdChip).join(' '),
      b.phl ?? '', b.phl_hh ?? '',
      [b.spath ? spathChip(b.spath) : '', b.spath_t ? spathChipT(b.spath_t) : ''].filter(Boolean).join(' '),
      b.ew?.w ? `${b.ew.d}${b.ew.w}${b.ew.hg ? '⌛' : ''}` : '', b.ew?.nx ? `${b.ew.nx}${b.ew.ok ? '✓' : b.ew.guess ? '?' : ''}` : '', b.ew?.w && !b.ew.ok ? (b.ew.p ?? '') : '', b.ew?.inv ?? '', b.ew?.abc ? `${b.ew.abc}ABC` : '',
      b.ew3?.w ? `${b.ew3.d}${b.ew3.w}${b.ew3.hg ? '⌛' : ''}` : '', b.ew3?.nx ? `${b.ew3.nx}${b.ew3.ok ? '✓' : b.ew3.guess ? '?' : ''}` : '', b.ew3?.w && !b.ew3.ok ? (b.ew3.p ?? '') : '', b.ew3?.inv ?? '', b.ew3?.abc ? `${b.ew3.abc}ABC` : '',
      b.ewa?.w ? `${b.ewa.d}${b.ewa.w}${b.ewa.dg ? '◇' : ''}${b.ewa.hg ? '⌛' : ''}` : '', b.ewa?.k ?? '', b.ewa?.m ?? '', b.ewa?.nx ? `${b.ewa.nx}${b.ewa.ok ? '✓' : b.ewa.guess ? '?' : ''}` : '', b.ewa?.w && !b.ewa.ok ? (b.ewa.p ?? '') : '', b.ewa?.inv ?? '',
      b.fu ?? '', b.fu_r2 ?? '', b.fu_rms ?? '', b.fu_z ?? '', b.fu_sk ?? '', b.fu_per ?? '', b.fu_ph ?? '',
      b.fu2 ?? '', b.fu2_r2 ?? '', b.fu2_rms ?? '', b.fu2_z ?? '', b.fu2_sk ?? '', b.fu2_per ?? '', b.fu2_ph ?? '', b.fu_x ?? '',
      b.fu12 ?? '', b.fu12_r2 ?? '', b.fu12_rms ?? '', b.fu12_z ?? '', b.fu12_sk ?? '', b.fu64 ?? '', b.fu64_r2 ?? '', b.fu64_rms ?? '', b.fu64_z ?? '', b.fu64_sk ?? '', b.fu_x4 ?? '',
      b.wk2 ?? '', b.wk2_pos ?? '', b.wk2_col ?? '', b.wk2_w1 ?? '', b.wk2_w2 ?? '', b.wk2 ? (b.wk2_strict ? 1 : 0) : '', b.uwr ? 1 : '', b.row_a ?? '', b.row_b ?? '', b.row_c ?? '', b.row_ad ?? '', b.row_bd ?? '', b.row_cd ?? '',
      b.box_pos ?? '', b.box_pos ? (b.box_first ? 1 : 0) : '', b.box_hi ?? '', b.box_lo ?? '', b.box_rng ?? '', b.box_age ?? '',
      b.rc ? 1 : '', b.rc_h1 ?? '', b.rc ? (b.rc_wash ? 1 : 0) : '', b.rc_h4 ?? '', b.rc ? (b.rc_wash4 ? 1 : 0) : '',
      b.bm ?? '', b.bm_ax ?? '', b.bm_p ?? '', b.bm_exp ?? '', b.bm_x ?? '', b.bm_q ?? '', b.bm_atrchg ?? '', b.bm_volmax ?? '', b.bm_off52 ?? '',
      b.tr_dir ?? (b.tr_wait ? b.tr_wait + '…' : ''), b.tr_kind ?? '', b.tr_lo ?? '', b.tr_hi ?? '', b.tr_ceil ?? '', b.tr_floor ?? '', b.tr_pos ?? '', b.tr_age ?? '', (b.tr_ev ?? []).join(' '), b.tr_phase ?? '', b.tr_type ?? '',
      (b.e1 ?? []).join(' '), b.e1_ar ?? '', b.e1_sess ?? '',
      b.ev_n ?? '', b.ev_ax ?? '',
      b.evw_n ?? '', b.evw_ax ?? '',
      b.vbz_state ?? '', b.vbz_flip ?? '', b.vbz_top ?? '', b.vbz_bot ?? '',
      (b.tc_bull ?? []).join(' '), (b.tc_bear ?? []).join(' '), (b.tc_bull_w ?? []).join(' '), (b.tc_bear_w ?? []).join(' '),
      b.anat_v ?? '', b.anat_s ?? '', b.anat_rs == null ? '' : (b.anat_rs ? 1 : 0), b.anat_rs_sec == null ? '' : (b.anat_rs_sec ? 1 : 0),
      b.anat_rs_bench ?? '', b.anat_hl ? 1 : 0, b.anat_hl_ref ?? '', b.anat_hl_pct ?? '',
      b.anat_ll ? 1 : 0, b.anat_ll_ref ?? '', b.anat_ll_pct ?? '',
      b.macro_vix_up ? 1 : 0, b.mass_bottom ? 1 : 0, b.mass_bottom_share ?? '',
      (b.pd_bull ?? []).join(' '), (b.pd_bear ?? []).join(' '),
      b.div_buy ? 1 : 0,
      b.div_deep ? 1 : 0,
      b.div_top ? 1 : 0,
      b.dvr_b ?? 0, b.dvr_t ?? 0, b.dvc_b ?? 0, b.dvc_t ?? 0,
      b.dv_rlo ?? b.dv_rhi ?? '', b.dv_clo ?? b.dv_chi ?? '',
      b.dv_rs == null ? '' : (b.dv_rs ? 1 : 0),
      ...(() => {
        const p = _phys[b.date] || {}
        return ['phys_r', 'phys_regime', 'phys_m', 'phys_e', 'phys_k', 'phys_c', 'phys_h',
                'phys_s', 'phys_ad', 'phys_gap_true', 'phys_wyc', 'phys_line6',
                'phys_r_raw', 'phys_m_raw', 'phys_e_raw', 'phys_k_x', 'phys_c_raw',
                'phys_h_raw', 'phys_e_release', 'phys_s_net'].map(k => p[k] ?? '')
      })(),
      // ── the five display layers, keyed by date from their own full-history fetches ──
      ...(() => {
        const d = String(b.date).slice(0, 10)
        const L = mLbal[d] || {}, X = mLvx[d] || {}, O = mOvd[d] || {}
        const V = mVol7[d] || {}, S = mShape[d] || {}
        return [
          L.lbal_udn ?? '', L.lbal_udn_c ?? '', L.lbal_marks ?? '', L.lbal_text ?? '',
          L.lbal_colour ?? '', L.lbal_n_pos ?? '', L.lbal_n_neg ?? '',
          X.lvx_label ?? '', X.lvx_fam ?? '', X.lvx_tier ?? '', B01(X.lvx_v),
          X.lvx_lv15 ?? '', X.lvx_lv1h ?? '',
          O.ovdmap_tokens ?? '', NUM(O.ovdmap_rv_o60), NUM(O.ovdmap_rv_c60),
          NUM(O.ovdmap_reclaim60), NUM(O.ovdmap_handoff60),
          V.vol7_label ?? '', V.vol7_mr ?? '', V.vol7_sg ?? '', NUM(V.vol7_ratio),
          V.vol7_cons ?? '', V.vol7_trans ?? '', V.vol7_marks ?? '',
          // 🏅 RANK rides on the signal row itself
          b.rank_pct ?? '', NUM(b.rank_edge), b.rank_fam ?? '', b.rank_n ?? '',
          S.shape_code ?? '', S.shape_arrow ?? '', S.shape_label ?? '',
          S.shape_grade ?? '', NUM(S.shape_vr), B01(S.shape_absorb), B01(S.shape_dry),
          B01(S.shape_sweet), NUM(S.shape_pos20, 3), B01(S.shape_floor),
          S.shape_touches ?? '', B01(S.shape_key), B01(S.shape_rs), NUM(S.shape_rsi, 1),
          S.shape_band ?? '', B01(S.shape_veto), B01(S.shape_lstup_veto),
          B01(S.shape_dir_up), B01(S.shape_dir_dn),
          S.shape_cl_fam ?? '', S.shape_cl_bars ?? '', B01(S.shape_by_fam), B01(S.shape_by_den),
          S.shape_mark ?? '', S.shape_legs ?? '',
          B01(S.shape_s_mid), B01(S.shape_s_exp), B01(S.shape_s_con), B01(S.shape_s_last),
          B01(S.shape_s_wrap), B01(S.shape_s_coil), B01(S.shape_s_moth),
          ...(() => { const P = mPv[d] || {}
            return [P.pv_c ?? '', P.pv_o ?? '', B01(P.pv_agree), B01(P.pv_veto_c), B01(P.pv_veto_o)] })(),
          ...(() => { const E = mVe[d] || {}
            return [B01(E.ve_spike), B01(E.ve_spk), B01(E.ve_echo), E.ve_echo_gap ?? '', E.ve_echo_nmatch ?? '',
                    E.ve_echo_col ?? '', NUM(E.ve_echo_vr), E.ve_echo_hits ?? '',
                    B01(E.ve_q), E.ve_qn ?? '', B01(E.ve_r), E.ve_rn ?? '',
                    B01(E.ve_rel_up), B01(E.ve_rel_dn), E.ve_rel_n ?? '', E.ve_rel_q ?? '',
                    B01(E.ve_bo), B01(E.ve_bd), B01(E.ve_bov), B01(E.ve_bdv), E.ve_bo_age ?? '', NUM(E.ve_bov_x),
                    B01(E.ve_zone_armed), NUM(E.ve_zone_top, 4), NUM(E.ve_zone_bot, 4), E.ve_zone_pos ?? '',
                    B01(E.ve_qr_rel_veto)] })(),
        ]
      })(),
      // ── V4: same merge order as barsV4 (bar · phys · shape · pv · lbal · lvx · ovd · vol7 · ve · anat)
      ...(() => {
        const d = String(b.date).slice(0, 10)
        const A = mAnat[d]
        const merged = { ...b, ...(_phys[b.date] || {}), ...(mShape[d] || {}), ...(mPv[d] || {}),
                         ...(mLbal[d] || {}), ...(mLvx[d] || {}), ...(mOvd[d] || {}),
                         ...(mVol7[d] || {}), ...(mVe[d] || {}),
                         anat_v: A?.anat_v ?? undefined, anat_s: A?.anat_s ?? undefined, anat_rs: A?.anat_rs ?? undefined }
        if (mV4[d]?.v4_keys) {
          const v = v4FromKeys(V4_ALL_GROUPS, V4_WEIGHTS, mV4[d].v4_keys)
          return [v.score, v.n, v.labels.join(' · ')]
        }
        const fired = v4Fired(V4_ALL_GROUPS, merged, 1)
        return [v4Score(V4_ALL_GROUPS, V4_WEIGHTS, merged, 1), fired.length,
                v4FiredLabels(V4_ALL_GROUPS, V4_WEIGHTS, merged, 1).join(' · ')]
      })(),
    ])
    // A header/cell count drift silently shifts every column after the break, and the CSV still
    // opens fine — it is discovered weeks later as "the data is wrong". Fail loudly instead.
    if (rows.length && rows[0].length !== headers.length) {
      const msg = `CSV column mismatch: ${headers.length} headers vs ${rows[0].length} cells — export aborted`
      console.error(msg, { headers: headers.length, cells: rows[0].length })
      setError(msg)
      setCsvBusy(false)
      return
    }
    // drop the removed score columns by NAME after the count check, so header and cells stay aligned
    const keep = headers.map(h => SHOW_OLD_SCORES || !OLD_SCORE_CSV_COLS.has(h))
    const csv = [headers, ...rows].map(r => r.filter((_, j) => keep[j]))
      .map(r => r.map(v => `"${String(v ?? '').replace(/"/g, '""')}"`).join(','))
      .join('\n')
    const blob = new Blob([csv], { type: 'text/csv' })
    const a = document.createElement('a')
    a.href = URL.createObjectURL(blob)
    a.download = `${ticker}_${tf}_signals.csv`
    a.click()
    URL.revokeObjectURL(a.href)
    } finally { setCsvBusy(false) }
  }, [bars, barsPhys, ticker, tf, v2Map, csvBusy])

  const depth = depthPick.ticker === ticker && depthPick.n ? depthPick.n : barsForTf(tf)
  useEffect(() => { load(ticker, tf, depth) }, [ticker, tf, depth, load])

  useEffect(() => {
    if (showStats) { setStatsData(null); loadStats(ticker, tf) }
  }, [ticker, tf])

  const handleSubmit = (e) => {
    e.preventDefault()
    const t = inputVal.trim().toUpperCase()
    if (t && t !== ticker) setTicker(t)
  }

  return (
    <div className="p-2 flex flex-col gap-2">
      {/* Controls */}
      <div className="flex items-center gap-2 flex-wrap">
        <form onSubmit={handleSubmit} className="flex gap-1">
          <input
            className="bg-md-surface-high text-md-on-surface text-sm px-2 py-1 rounded border border-white/[0.12] w-24 uppercase placeholder:text-md-on-surface-var/40 focus:outline-none focus:border-white/30 transition-colors"
            value={inputVal}
            onChange={e => setInputVal(e.target.value.toUpperCase())}
            placeholder="TICKER"
          />
          <button type="submit" className="text-xs px-3 py-1 bg-md-primary text-md-on-primary rounded font-medium hover:opacity-90 transition-opacity">
            Go
          </button>
        </form>
        <div className="flex gap-0.5 border border-white/[0.10] rounded p-0.5 bg-md-surface-con">
          {TF_OPTIONS.map(t => (
            <button key={t} onClick={() => setTf(t)}
              className={`text-xs px-2 py-1 rounded transition-colors
                ${tf === t ? 'bg-md-surface-high text-md-on-surface font-semibold' : 'text-md-on-surface-var hover:text-md-on-surface'}`}>
              {t}
            </button>
          ))}
        </div>
        <select value={depth} onChange={e => setDepthPick({ ticker, n: +e.target.value })}
          title="📜 how many bars of history the signal table shows for THIS ticker (300 is the fast default; 1000 / 2000 load slower — every layer is fetched to the same depth). Another ticker opens at the default again."
          className="text-xs px-1.5 py-1 rounded border border-white/[0.10] bg-md-surface-con text-md-on-surface-var hover:text-md-on-surface">
          {[...new Set([barsForTf(tf), 300, 500, 1000, 2000])].sort((a, b) => a - b).map(v => (
            <option key={v} value={v}>📜 {v}{v === barsForTf(tf) ? ' (default)' : ''}</option>
          ))}
        </select>
        <button
          onClick={() => {
            const next = !showStats
            setShowStats(next)
            if (next && !statsData) loadStats(ticker, tf)
          }}
          className={`text-xs px-2 py-1 rounded transition-colors border
            ${showStats
              ? 'bg-violet-900/60 border-violet-600/50 text-violet-200'
              : 'bg-md-surface-high border-white/[0.10] text-md-on-surface-var hover:text-md-on-surface'}`}>
          📊 Stats
        </button>
        {tf === '1d' && (
          <label className="flex items-center gap-1 text-xs text-md-on-surface-var"
                 title="How much of the ⚛ physics row to print. The database holds every physics field on EVERY bar — this only decides how much of it is shown. 'rare' marks the 6 uncommon events; 'all' prints the full per-bar state, the same thing the Pine pane draws.">
            <span>⚛</span>
            <select value={physRowMode} onChange={e => setPhysRowMode(e.target.value)}
              className="bg-md-surface-high border border-white/[0.10] rounded px-1 py-0.5
                         text-xs text-md-on-surface-var">
              <option value="rare">rare · 17%</option>
              <option value="ra">+RA · 38%</option>
              <option value="all">all bars</option>
            </select>
          </label>
        )}
        {bars.length > 0 && (
          <button
            onClick={exportCsv}
            disabled={csvBusy}
            title={`Download the FULL ${ticker} ${tf.toUpperCase()} history as CSV — not the ${bars.length} bars shown in the matrix, which is a display limit`}
            className="text-xs px-2 py-1 rounded border border-white/[0.10] bg-md-surface-high text-md-on-surface-var hover:text-md-on-surface transition-colors">
            {csvBusy ? '⬇ preparing…' : '⬇ CSV'}
          </button>
        )}
        {loading && <span className="text-xs text-md-on-surface-var/60 animate-pulse">loading…</span>}
        {error   && <span className="text-xs text-red-400">{error}</span>}
        {/* ⏱ ATR time-to-target forecast (2026-07-26): volatility-driven timing, OOS-calibrated.
            NOT a buy signal — expectation/stop-timing context. */}
        {bars.length > 14 && (() => {
          const _a = computeAtr14(bars); const _last = bars[bars.length - 1]
          const _ap = _last?.close > 0 ? _a[bars.length - 1] / _last.close : 0
          const _lo20 = Math.min(...bars.slice(-20).map(b => +b.low || Infinity))
          const _off = _ap > 0 && isFinite(_lo20) ? (_last.close - _lo20) / (_ap * _last.close) : null
          const _txt = fmtForecast(_ap, _off)
          return _txt ? (
            <span className="text-xs text-sky-300/80 ml-2"
              title="⏱ ATR time-to-target forecast — OOS-calibrated (TRAIN 2021-23 ≈ TEST 2024-26): typical days & hit-rate to reach ±X% given this stock's current volatility (ATR%). days ≈ (X/ATR)^0.67. σ off low = distance above the 20d low in ATR units. TIMING/expectation & stop-calibration context — NOT a directional buy signal (targets hit at ~base-rate; the edge lives in downside/path).">
              ⏱ {_txt}
            </span>
          ) : null
        })()}
        <VrpLine ticker={ticker} />
      </div>

      {/* Candlestick chart — DB codes on 1d, live feed on intraday.
          Journal trade overlay (signal/buy/sell) shows only while the chart is on the
          trade's own ticker — changing ticker clears it. */}
      {/* 2000 bars by default (2026-07-29). Scoped to the Superchart on purpose — raising
          CodeCandleChart's own default would also hit every scanner thumbnail and the
          MiniChartPopup, which only need a few hundred bars. */}
      <CatalystLine ticker={ticker} change={isIntraday || tf !== '1d' ? null : bars.length > 1 ? 100 * (bars[bars.length - 1].close / bars[bars.length - 2].close - 1) : null} />
      <SituationCloudBar ticker={ticker} intraday={isIntraday} onChange={setCloud} />
      <div className="flex items-center gap-2 text-[10px] text-slate-400 px-1 mb-0.5">
        <button onClick={() => setTrFrame(v => !v)} title="🏛 TR — Wyckoff-ის დიაპაზონის ჩარჩო გრაფიკზე: ცისფერი = ზრდის შემდეგ, ნარინჯისფერი = ვარდნის შემდეგ, ნაცრისფერი = გვერდითი; წერტილოვანი = შეხებებით ჭერი / ძირი"
          className={`px-1.5 py-0.5 rounded border ${trFrame ? 'border-sky-700 text-sky-200' : 'border-slate-700 text-slate-500'}`}>🏛 TR ჩარჩო {trFrame ? 'ჩართ.' : 'გამორთ.'}</button>
        <button onClick={toggleFurie} title="〰 FURIE — ბარზე დაჭერისას მისი ფორმულის მრუდები გრაფიკზე (12 · 32 · 64 · 128 · 192 ბარი, წყვეტილი = შემდეგი 14 ბარი; 192 ნარინჯისფერი ≈ EMA34). გამორთვა ბრაუზერში დაიმახსოვრება."
          className={`px-1.5 py-0.5 rounded border ${furieOn ? 'border-violet-700 text-violet-200' : 'border-slate-700 text-slate-500'}`}>〰 FURIE მრუდები {furieOn ? 'ჩართ.' : 'გამორთ.'}</button>
        <button onClick={() => setFocusOn(v => !v)} title="🚩 Focus setup — ① დიდი მოცულობა · ② სწრაფი დიდი ზრდა · ③ ვიწრო პაუზა · ④ გარღვევა (სავსე წრე = მოცულობით, ცარიელი = სუსტი მოცულობით). ყვითელი = ზრდა, ვარდისფერი = ვარდნა. ③-ზე მთლიანი ხაზი = შესვლა, წყვეტილი = სტოპი"
          className={`px-1.5 py-0.5 rounded border ${focusOn ? 'border-yellow-700 text-yellow-200' : 'border-slate-700 text-slate-500'}`}>🚩 Focus ①②③④ {focusOn ? 'ჩართ.' : 'გამორთ.'}</button>
        <button onClick={() => setPullOn(v => !v)} title="Pullback — P1 უკუსვლა EMA20-სა და EMA50-ს შორის და დაბრუნება · P2 გარღვეული დონე, უკან დაბრუნება და ჩაქუჩი (უწყვეტი ხაზი = დონე) · P3 უკუსვლა ფიბონაჩის ზონასთან და შთანთქმა (წერტილოვანი ხაზები = 50 % და 61.8 %). ფირუზისფერი სანთლის ქვემოთ = ზრდა, ნარინჯისფერი ზემოთ = ვარდნა. ადგილის აღნიშვნაა, სიგნალი არ არის."
          className={`px-1.5 py-0.5 rounded border ${pullOn ? 'border-teal-700 text-teal-200' : 'border-slate-700 text-slate-500'}`}>Pullback P1 P2 P3 {pullOn ? 'ჩართ.' : 'გამორთ.'}</button>
        {(tf === '1w' || tf === '1d') && <button onClick={() => setBox7On(v => !v)} title="BOX7 — ვიწრო ზონის ჩარჩო: 7 ან მეტი კვირა ერთ ვიწრო ზონაში. ნიშნები BOX7, BOX↑ და BOX↓ ცხრილის BOX7 ხაზშია. 1D-ზე B↑ სანთლის ქვემოთ და B↓ ზემოთ = პირველი დღიური დახურვა ზონის გარეთ. მხოლოდ ადგილის აღნიშვნაა, არა სიგნალი"
          className={`px-1.5 py-0.5 rounded border ${box7On ? 'border-amber-700 text-amber-200' : 'border-slate-700 text-slate-500'}`}>BOX7 ჩარჩო {box7On ? 'ჩართ.' : 'გამორთ.'}</button>}
        {tf === '1d' && <button onClick={() => setDbox7On(v => !v)} title="DBOX7 — დღიური ვიწრო ზონის ჩარჩო: 7 ან მეტი დღე ერთ ვიწრო ზონაში. ნიშნები DBOX7, DBOX↑ და DBOX↓ ცხრილის DBOX7 ხაზშია. მხოლოდ ადგილის აღნიშვნაა, არა სიგნალი"
          className={`px-1.5 py-0.5 rounded border ${dbox7On ? 'border-sky-700 text-sky-200' : 'border-slate-700 text-slate-500'}`}>DBOX7 ჩარჩო {dbox7On ? 'ჩართ.' : 'გამორთ.'}</button>}
      </div>
      {(() => {
        const ex = chartExtra && ticker === initialTicker && tf === initialTf ? chartExtra : null
        const { overlayLines: exL, noteMarks: exN, clouds: exC, cloudMarks: exM, highlightTime: exH, ...exRest } = ex || {}
        return (
          <CodeCandleChart ticker={ticker} tf={tf} height={420} showSector initialLimit={2000}
            highlightTime={selIdx >= 0 ? bars[selIdx].date : (exH ?? null)} onBarClick={onChartBarClick}
            overlayLines={exL?.length ? [...(chartOverlay || []), ...exL] : chartOverlay}
            clouds={exC?.length ? [...(cloud.clouds || []), ...exC] : cloud.clouds}
            cloudMarks={exM?.length ? [...(cloud.marks || []), ...exM] : cloud.marks} cloudMin={cloud.min || 0}
            noteMarks={exN?.length ? [...(u64Marks || []), ...exN] : u64Marks}
            stepMarks={stepMarks}
            tradeMarkers={initialTrade && initialTrade.ticker === ticker ? initialTrade : null} {...exRest} />
        )
      })()}

      {/* Matrix */}
      {bars.length > 0 && (
        <div className="bg-md-surface-con rounded-md-md border border-white/[0.08] overflow-hidden">
          <div
            ref={matrixRef}
            className="relative overflow-x-auto overflow-y-hidden"
          >
            {selKey != null && !isIntraday && rangeHi > rangeLo && (
              <button
                disabled={rangeHi - rangeLo + 1 > 60}
                onClick={() => {
                  try { sessionStorage.setItem('analytics_bar', JSON.stringify({ ticker, d: String(bars[rangeHi].date).slice(0, 10), d0: String(bars[rangeLo].date).slice(0, 10) })) } catch (_) {}
                  window.dispatchEvent(new CustomEvent('sachoki-open-tab', { detail: 'analytics' }))
                }}
                className="fixed bottom-4 right-4 z-50 px-3 py-2 rounded-lg bg-amber-700 hover:bg-amber-600 disabled:opacity-60 text-white text-[13px] shadow-lg"
                title="Analytics კონსოლი გაიხსნება ამ დიაპაზონის ანატომიით: რომელი მარკი რომელ ბარზე აინთო">
                🔬 {ticker} {String(bars[rangeLo].date).slice(5, 10)} → {String(bars[rangeHi].date).slice(5, 10)} ({rangeHi - rangeLo + 1} ბარი){rangeHi - rangeLo + 1 > 60 ? ' — მაქს. 60 ბარი' : ' — დიაპაზონი კონსოლში'}
              </button>
            )}
            {selKey != null && !isIntraday && !(rangeHi > rangeLo) && (
              <button
                onClick={() => {
                  try { sessionStorage.setItem('analytics_bar', JSON.stringify({ ticker, d: String(selKey).slice(0, 10) })) } catch (_) {}
                  window.dispatchEvent(new CustomEvent('sachoki-open-tab', { detail: 'analytics' }))
                }}
                className="fixed bottom-4 right-4 z-50 px-3 py-2 rounded-lg bg-sky-700 hover:bg-sky-600 text-white text-[13px] shadow-lg"
                title="Analytics კონსოლი გაიხსნება ამ ბარის ყველა მარკით: მონიშნე რომელიც გინდა და შეაფასე">
                🔬 {ticker} {String(selKey).slice(0, 10)} — მარკები კონსოლში
              </button>
            )}
            {selRect && (
              <div className="absolute top-0 bottom-0 pointer-events-none"
                   style={{ left: selRect.left, width: selRect.width, zIndex: 5, background: 'rgba(250,204,21,0.10)',
                            borderLeft: '2px solid rgba(250,204,21,0.8)', borderRight: '2px solid rgba(250,204,21,0.8)' }} />
            )}
            <table className="text-xs border-collapse" style={{ tableLayout: 'fixed' }}>
              <thead>
                {/* Mini-candle row removed 2026-07-29 (user). It scaled every bar to the
                    price range of the WHOLE visible window, so at the new 2000-bar default
                    the range is so wide that every candle collapses to a 1px dash — the
                    real chart above already shows this, properly zoomed. The MiniCandle
                    component and its globalMin/globalRange memo are kept: one line restores
                    it if the window ever goes back to a few hundred bars. */}
                {/* Date + vol bucket row */}
                <tr className="bg-md-surface">
                  <th style={{ width: HDR_W, minWidth: HDR_W }}
                      className="sticky left-0 z-10 bg-md-surface border-r border-white/[0.08]">
                    <button onClick={() => setRowEditorOpen(true)}
                            className="px-1 rounded text-md-on-surface-var hover:text-white hover:bg-white/10"
                            title="☰ რიგების თანმიმდევრობა / დამალვა / შენახვა">☰</button>
                    {rowEditorOpen && (
                      <RowLayoutEditor blocks={rowBlocksRef.current} layout={rowLayout} store={rowStore}
                                       onLayout={setRowLayout} onStore={setRowStore}
                                       onClose={() => setRowEditorOpen(false)} />
                    )}
                  </th>
                  {bars.map((b, i) => (
                    <th key={i} style={{ width: CELL_W, minWidth: CELL_W }}
                        onClick={() => toggleSel(barKey(b.date))}
                        title={(isIntraday ? 'ნიუ-იორკის დრო. ' : '') + 'დააჭირე — ეს დღე მოინიშნება გრაფიკზე (ისევ დაჭერა ან Esc — მოხსნა) · Shift+დაჭერა მეორე დღეზე — დიაპაზონი (1D)'}
                        className="font-normal px-0 py-0 text-center border-r border-white/[0.05] cursor-pointer hover:bg-white/[0.06]">
                      <div className="flex flex-col items-center gap-px pb-0.5">
                        <span className={i === selIdx || (rangeHi > rangeLo && i >= rangeLo && i <= rangeHi) ? 'text-yellow-300 font-bold font-mono' : 'text-md-on-surface-var/70 font-mono'} style={{ fontSize: 13 }}>
                          {/* ⛔ removed from the date header 2026-10-09 (user) — the 💥15m row carries it (red < 2.5×). */}
                          {fmtDate(b.date, isIntraday)}
                        </span>
                        <div className="rounded-sm"
                          style={{ width: 28, height: 2, backgroundColor: BUCKET_HEX[b.vol_bucket] ?? '#374151' }} />
                      </div>
                    </th>
                  ))}
                </tr>
              </thead>

              <tbody>
                {/* Rows are built as a list of blocks so the user can reorder / hide them and save named layouts
                   (☰ in the top-left corner, user 2026-10-09). The default order below is the app's own. */}
                {(() => {
                  const B = []
                  const add = (id, label, node) => B.push({ id, label, node })
                  /* z / T-D / L — then ALL score rows (screener column order), then the rest */
                  /* ⚛ density. The default marks only rare events, which is why a bar can look
                     empty: the DB holds every physics field on EVERY bar, and "all" prints the
                     full per-bar state the Pine pane shows. Nothing is missing — it is filtered. */
                  /* U/DN on top, right above Z (user 2026-10-09) */
                  /* 💥 intraday volume event on EVERY bar (user 2026-10-09; own row so it can be moved): biggest
                     15m bar ÷ the session's 15m average. The ⛔ in the date header is only the bottom cell. */
                  add('volevt', '💥 15m vol', (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                     text-right border-r border-white/[0.08] font-mono whitespace-nowrap"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
                          title="💥15m — ექვსი ციფრი (თანმიმდევრობა O · M · C · Δ · ΔO · Δu): O = გახსნა (პირველი 15 წთ ÷ შუა ბარების საშუალო) · M = დღის შუა · C = დახურვა · ΔO = O − M · Δu = C − O · Δ = M − C (2026-10-10-დან; მცირე/დადებითი Δ ხშირად შემობრუნების ბარია, იისფრად). დახურვა = ბოლო 15 წუთის მოცულობა ÷ დღის შუა ბარების საშუალო (დახურვის აუქციონი). დღის შუა = შუა ბარებიდან ყველაზე დიდი ÷ მათი საშუალო (ნამდვილი შიდადღიური მოვლენა). ძველი ერთი ციფრი (max ÷ avg) 81.5% დღეს უბრალოდ დახურვას ზომავდა. VOL15_SPLIT_V1: ორივე აღწერითია, ცალკე სიგნალი არ არის (2.4M ბარი).">💥15m</td>
                      {bars.map((b, i) => (
                        <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]"
                            style={{ width: CELL_W, minWidth: CELL_W }}>
                          {b.vol_close_x != null && (() => {
                            // Δ = M − C, ΔO = O − M and the 🟦/🟧/🟪 zone come from lib/vol15.js — the same
                            // definition the CSV and the Ultra filters use
                            const { dl, dlo, zone } = vol15Row(b)
                            const tip = (b.vol_open_x != null ? `გახსნა ${b.vol_open_x.toFixed(1)}× — პირველი 15 წუთის მოცულობა ÷ დღის შუა ბარების საშუალო\n` : '') +
                              `დახურვა ${b.vol_close_x.toFixed(1)}× — ბოლო 15 წუთის მოცულობა ÷ დღის შუა ბარების საშუალო (ტიპური ~5.7×)${b.vol_close_rel != null ? ` · ამ აქციის ნორმის ${b.vol_close_rel}×` : ''}\n` +
                              `დღის შუა ${b.vol_mid_x != null ? b.vol_mid_x.toFixed(1) : '—'}× — შუა ბარებიდან ყველაზე დიდი ÷ მათი საშუალო (ტიპური ~2.8×)\n` +
                              `Δ ${dl != null ? dl.toFixed(1) : '—'} = დღის შუა − დახურვა (ტიპური ~−3.3). მცირე/დადებითი Δ ≈ შემობრუნების ბარი: ` +
                              `|Δ|<0.5 → პივოტი ×1.18, Δ≥2 → პივოტ-მაქსიმუმი ×1.4 (6/6 წელი, აღწერითი — პივოტი 3 ბარის მერე დასტურდება).`
                            const ZBG = { f: 'bg-fuchsia-600', o: 'bg-orange-500', b: 'bg-blue-600', y: 'bg-yellow-600', r: 'bg-cyan-600' }
                            const ZTIP = { f: `🟪 Δ ≥ 0 (დღის შუა ≥ დახურვა) და C = ${b.vol_close_rel}× ნორმის < 0.8, 🟨-ის გარეთ — შემობრუნება ×1.17 (PURPLE_V5, 2024-26, ყველა წელი); მიმართულებას არ ამბობს`,
                                           y: '🟨 |Δ| ≤ 0.8 და |ΔO| ≤ 0.8 — შემობრუნება ×1.06 (ZONE_V4, სუსტი)',
                                           r: `🩵 ფარდობითი ლურჯი: O ≥ ${b.vol_open_qrel} და M ≥ ${b.vol_mid_qrel} (ამ აქციის საკუთარი 70-ე პერცენტილი, წინა 120 სესია) და C = ${b.vol_close_rel}× ნორმის < 0.8 — შემობრუნება ×1.28 (ZONE_V4, 2024-26, ყველა წელი); მიმართულებას არ ამბობს`,
                                           b: b.vol_close_rel != null ? `🟦 მძიმე გახსნა + ძლიერი დღის შუა + ჩვეულებრივზე მსუბუქი დახურვა (O ≥ 4.5, M ≥ 3, C = ${b.vol_close_rel}× ამ აქციის ნორმის < 0.8): პივოტი ×1.47 (ყველაზე სუსტი წელი ×1.42; მიმართულებას არ ამბობს)` : '🟦 მძიმე გახსნა + ძლიერი დღის შუა + არამძიმე დახურვა (O ≥ 4.5, M ≥ 3, C < 4 — ნორმა ჯერ არ არის, < 40 სესია): პივოტი ×1.40 (მიმართულებას არ ამბობს)' }
                            return (
                              <div className={`flex flex-col items-center gap-px font-mono leading-none ${zone ? ZBG[zone] + ' rounded py-0.5' : ''}`}
                                   style={{ fontSize: 12 }}
                                   title={zone ? `${ZTIP[zone]}${zone === 'b' ? ' — აღწერითი (პივოტი 3 ბარის მერე დასტურდება), ტრეიდის სიგნალი არ არის' : ' (ჩვენება, ტესტირებული სიგნალი არ არის)'}\n` + tip : tip}>
                                {b.vol_open_x != null && (
                                  <span className={zone ? 'text-white font-semibold' : b.vol_open_x > 3 ? 'text-lime-300 font-semibold' : 'text-md-on-surface-var'}>
                                    <span className="opacity-40" style={{ fontSize: 9 }}>O </span>{b.vol_open_x.toFixed(1)}</span>
                                )}
                                <span className={zone ? 'text-white font-semibold' : b.vol_mid_x != null && b.vol_mid_x > 3.3 ? 'text-sky-300 font-semibold' : 'text-md-on-surface-var'}>
                                  <span className="opacity-40" style={{ fontSize: 9 }}>M </span>{b.vol_mid_x != null ? b.vol_mid_x.toFixed(1) : '—'}</span>
                                <span className={zone ? 'text-white font-semibold' : (b.vol_close_rel != null ? b.vol_close_rel > 1.3 : b.vol_close_x > 5) ? 'text-amber-300 font-semibold' : 'text-md-on-surface-var'}>
                                  <span className="opacity-40" style={{ fontSize: 9 }}>C </span>{b.vol_close_x.toFixed(1)}</span>
                                <span className={zone ? 'text-white font-semibold' : dl == null ? 'text-md-on-surface-var' : dl >= 2 ? 'text-fuchsia-300 font-bold'
                                                : Math.abs(dl) < 0.5 ? 'text-fuchsia-400 font-semibold' : 'text-md-on-surface-var'}>
                                  <span className="opacity-40" style={{ fontSize: 9 }}>Δ </span>{dl != null ? dl.toFixed(1) : '—'}</span>
                                {/* ΔO = O − M (user 2026-10-10, flipped from M − O the same day): the opening 15 min vs the day's biggest middle bar,
                                    rounded like Δ. Display only, no colour, not tested. */}
                                {dlo != null && (
                                  <span className={zone ? 'text-white font-semibold' : 'text-md-on-surface-var'}
                                        title="ΔO = O − M: გახსნა მინუს დღის შუა მოვლენა">
                                    <span className="opacity-40" style={{ fontSize: 9 }}>ΔO </span>{dlo.toFixed(1)}</span>
                                )}
                                {/* Δu = C − O (user 2026-10-29, "kide Δu=C-O"): the closing 15 min vs the opening 15 min. Display only, no colour, not tested. */}
                                {b.vol_open_x != null && (
                                  <span className={zone ? 'text-white font-semibold' : 'text-md-on-surface-var'}
                                        title="Δu = C − O: დახურვა მინუს გახსნა">
                                    <span className="opacity-40" style={{ fontSize: 9 }}>Δu </span>{(b.vol_close_x - b.vol_open_x).toFixed(1)}</span>
                                )}
                              </div>
                            )
                          })()}
                        </td>
                      ))}
                    </tr>
                  ))
                  /* 🎨 every 15m colour the bar satisfies, side by side, no priority (user 2026-10-12): the 💥15m cell shows ONE
                     colour by priority; size (🟦 🩵) and shape (🟧 🟪 🟩) overlap, so this row shows all of them. Order 🟦 🩵 🟧 🟪 🟩. */
                  add('v15all', '🎨 15m ფერები', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono whitespace-nowrap"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="🎨 ამ ბარზე შესრულებული ყველა 15m ფერი, პრიორიტეტის გარეშე, თანმიმდევრობით 🟦 🩵 🟪 🟨. 💥15m უჯრა ერთ ფერს აჩვენებს (პრიორიტეტით); აქ ჩანს, რომელი ფერები ემთხვევა ერთმანეთს.">🎨</td>
                      {bars.map((b, i) => {
                        const fl = vol15Flags(b)
                        const SQ = [['b', '#2563eb', '🟦'], ['r', '#0891b2', '🩵'], ['f', '#c026d3', '🟪'], ['y', '#f5b301', '🟨']]
                        const on = fl ? SQ.filter(([k]) => fl[k]) : []
                        return (
                          <td key={i} className="px-0 py-0.5 text-center border-r border-white/[0.05]" style={{ width: CELL_W, minWidth: CELL_W }}
                              title={on.length ? on.map(x => x[2]).join(' ') : ''}>
                            <div className="flex items-center justify-center gap-[2px]">
                              {on.map(([k, col]) => <span key={k} className="inline-block rounded-[2px]" style={{ width: 10, height: 10, background: col }} />)}
                            </div>
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 💥30m / 💥1H (user 2026-10-11): the 💥15m cell rebuilt from the same 15m bars grouped into 30 / 60-minute
                     blocks. Same five lines and colour logic; thresholds frequency-matched to 15m (lib/vol15.js VOL_TH).
                     Display only — not tested against turns or returns. */
                  ;[['vol30', '💥30m', '30m', '30 წთ'], ['vol60', '💥1H', '1h', '1 სთ']].forEach(([rid, rlab, vtf, unit]) => add(rid, rlab, (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                     text-right border-r border-white/[0.08] font-mono whitespace-nowrap"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12, lineHeight: 1 }}
                          title={`${rlab} — 💥15m-ის იგივე ხუთი ციფრი (O · M · C · Δ · ΔO), ოღონდ იგივე 15m ბარები ${unit}-იან ბლოკებად დაჯგუფებული (სესიის პირველი ბარიდან; 1 სთ-ის ბოლო ბლოკი 15:30–16:00 ნახევარი საათია, ამიტომ C ბუნებრივად პატარაა). ზღვრები 15m-ის სიხშირეზეა მორგებული (2021-23): 🟦 O ≥ ${VOL_TH[vtf].O_blue}, M ≥ ${VOL_TH[vtf].M_blue}, C < 0.8× ნორმის · 🟧/🟪 |Δ| ≤ ${VOL_TH[vtf].dl_zone}${''} (🟧 + |ΔO| ≤ ${VOL_TH[vtf].dlo_zone}). მხოლოდ ჩვენება — შემობრუნებაზე/მოგებაზე არ შემოწმებულა.`}>{rlab}</td>
                      {bars.map((b, i) => {
                        const v = volTfRow(b, vtf), T = VOL_TH[vtf]
                        if (v.c == null) return <td key={i} className="border-r border-white/[0.05]" style={{ width: CELL_W, minWidth: CELL_W }} />
                        const ZBG = { f: 'bg-fuchsia-600', o: 'bg-orange-500', b: 'bg-blue-600' }
                        const zc = v.zone ? 'text-white font-semibold' : null
                        const f2 = x => (x == null ? '—' : x.toFixed(2))
                        return (
                          <td key={i} className="px-0 py-px text-center border-r border-white/[0.05]" style={{ width: CELL_W, minWidth: CELL_W }}>
                            <div className={`flex flex-col items-center gap-px font-mono leading-none ${v.zone ? ZBG[v.zone] + ' rounded py-0.5' : ''}`}
                                 style={{ fontSize: 11 }}
                                 title={`${rlab}: O ${f2(v.o)} · M ${f2(v.m)} · C ${f2(v.c)}${v.crel != null ? ` (ნორმის ${v.crel}×)` : ''} · Δ ${f2(v.dl)} · ΔO ${f2(v.dlo)} · Δu ${f2(v.o != null ? v.c - v.o : null)}` +
                                        (v.zone ? `\n${({ b: '🟦', o: '🟧', f: '🟪' })[v.zone]} — ჩვენება, ტესტირებული სიგნალი არ არის` : '')}>
                              {v.o != null && <span className={zc || (v.o > T.O_lime ? 'text-lime-300 font-semibold' : 'text-md-on-surface-var')}>
                                <span className="opacity-40" style={{ fontSize: 9 }}>O </span>{f2(v.o)}</span>}
                              <span className={zc || (v.m != null && v.m > T.M_sky ? 'text-sky-300 font-semibold' : 'text-md-on-surface-var')}>
                                <span className="opacity-40" style={{ fontSize: 9 }}>M </span>{f2(v.m)}</span>
                              <span className={zc || ((v.crel != null ? v.crel > 1.3 : v.c > T.C_amber_fallback) ? 'text-amber-300 font-semibold' : 'text-md-on-surface-var')}>
                                <span className="opacity-40" style={{ fontSize: 9 }}>C </span>{f2(v.c)}</span>
                              <span className={zc || (v.dl == null ? 'text-md-on-surface-var' : v.dl >= T.dl_hot ? 'text-fuchsia-300 font-bold'
                                              : Math.abs(v.dl) < T.dl_near ? 'text-fuchsia-400 font-semibold' : 'text-md-on-surface-var')}>
                                <span className="opacity-40" style={{ fontSize: 9 }}>Δ </span>{f2(v.dl)}</span>
                              {v.dlo != null && <span className={zc || 'text-md-on-surface-var'}>
                                <span className="opacity-40" style={{ fontSize: 9 }}>ΔO </span>{f2(v.dlo)}</span>}
                              {v.o != null && <span className={zc || 'text-md-on-surface-var'} title="Δu = C − O: დახურვა მინუს გახსნა">
                                <span className="opacity-40" style={{ fontSize: 9 }}>Δu </span>{f2(v.c - v.o)}</span>}
                            </div>
                          </td>
                        )
                      })}
                    </tr>
                  ))))
                  /* 🔄 TURN% (TURN_PCT_V1, 2026-10-11): chance the bar is a 3-bar pivot, high OR low. Location × 15m
                     state, one implementation (backend/turn_pct.py). Turn chance only — never a direction. */
                  add('turnpct', '🔄 TURN%', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="🔄 TURN% — chance this bar is a 3-bar turn point (pivot high OR low), at the close. Validated out of sample (2024-26): calibrated within ~1 pp, top decile turned 47 % vs a 20 % base. Most of the number is LOCATION (a new 10-day low/high already meets half of the pivot definition); ×N in the tooltip is what the 15m state adds. It never says which way.">🔄</td>
                      {bars.map((b, i) => {
                        const v = b.turn_pct
                        const cls = v == null ? '' : v >= 40 ? 'text-orange-300 font-bold' : v >= 30 ? 'text-amber-300 font-semibold'
                                  : v >= 20 ? 'text-md-on-surface' : 'text-md-on-surface-var/60'
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `🔄 TURN ${v}% — location base ${b.turn_base}% · 15m ×${b.turn_x}\nchance this bar is a 3-bar pivot (high OR low) — no direction`}>
                            {v == null ? '' : `${v}%`}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 🔄+ TURN%+ (TURN_BOOST_V1, 2026-10-11): TURN% + bar anatomy (close position in the range, range/ATR,
                     gap, wicks) + RSI/CCI + the 1H/4H state at the close, each crossed with the new-high/new-low side.
                     Same backend/turn_pct.py. Out of sample: top decile 58.7 % vs TURN%'s 46.9 %. Never a direction. */
                  add('turnplus', '🔄+ TURN%+', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="🔄+ TURN%+ — the same turn chance as 🔄, sharpened by the bar itself: where it closed in its range (a new high closing weak = top, a new low closing strong = bottom), its size vs ATR, gap and wicks, plus RSI/CCI and the 1H/4H state at the close. Validated 2024-26: calibrated within ~1 pp, top decile turned 58.7 % (🔄: 46.9 %), bottom decile 3.8 %. ×N in the tooltip = what these add over 🔄. It never says which way.">🔄+</td>
                      {bars.map((b, i) => {
                        const v = b.turn_plus
                        const cls = v == null ? '' : v >= 50 ? 'text-orange-300 font-bold' : v >= 35 ? 'text-amber-300 font-semibold'
                                  : v >= 20 ? 'text-md-on-surface' : 'text-md-on-surface-var/60'
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `🔄+ TURN ${v}% — 🔄 ${b.turn_pct ?? '–'}% × bar/RSI/1H ×${b.turn_plus_x}\n(location ${b.turn_base}% · 15m ×${b.turn_x})\nchance this bar is a 3-bar pivot (high OR low) — no direction`}>
                            {v == null ? '' : `${v}%`}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 🔄W / 🔄+W (TURN_W_V1, 2026-10-24, user "esenic damimate W monacemebad … rangi 1-10"): the 🔄 / 🔄+ design on
                     WEEKLY bars — the chance this WEEK is a 3-3 Williams pivot week (high OR low), shown as a RANK 1-10 on
                     the week's last trading day (unfinished week hidden). Both beat their controls on Brier in 2024, 2025
                     and 2026 but missed the 2 pp calibration bar (sealed FAIL), so only the ordering is shown. Observed
                     2024-26 rate per rank from research_out/turn_w_v1/RANKS.json. backend/turn_pct.py::weekly_turn */
                  add('turnw', '🔄 TURN W', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="🔄W — WEEKLY turn chance as a rank 1-10: how likely this week is a 3-week pivot (high OR low), from the weekly location (20-week range position, new 10-week low/high) and the week's volume vs its 10-week mean. On the week's last trading day; the current week is not shown. 2024-26: rank 1 → 5.1 % of weeks turned, rank 10 → 50.1 % (all weeks 19.4 %). A rank, not a probability (calibration missed by 3 pp). Never a direction.">🔄W</td>
                      {bars.map((b, i) => {
                        const v = b.turnw_rank
                        const cls = v == null ? '' : v >= 10 ? 'text-orange-300 font-bold' : v >= 8 ? 'text-amber-300 font-semibold'
                                  : v >= 5 ? 'text-md-on-surface' : 'text-md-on-surface-var/60'
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `🔄W rank ${v}/10 — in 2024-26 weeks of this rank were a 3-week pivot ${[5.1, 8.7, 9.6, 10.4, 14.9, 18.1, 21.9, 23.0, 30.1, 50.1][v - 1]}% of the time (all weeks 19.4%)\nweekly turn chance, ordering only — no direction`}>
                            {v == null ? '' : v}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  add('turnplusw', '🔄+ TURN W', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="🔄+W — 🔄W sharpened by the weekly bar itself (close position in the week's range, range vs weekly ATR, gap, wicks) and weekly RSI14 / CCI20, rank 1-10. 2024-26: rank 1 → 3.0 % of weeks turned, rank 10 → 62.4 % (all weeks 19.4 %). A rank, not a probability (calibration missed by 4 pp). Never a direction.">🔄+W</td>
                      {bars.map((b, i) => {
                        const v = b.turnw_plus_rank
                        const cls = v == null ? '' : v >= 10 ? 'text-orange-300 font-bold' : v >= 8 ? 'text-amber-300 font-semibold'
                                  : v >= 5 ? 'text-md-on-surface' : 'text-md-on-surface-var/60'
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `🔄+W rank ${v}/10 — in 2024-26 weeks of this rank were a 3-week pivot ${[3.0, 5.8, 7.3, 10.4, 12.0, 14.8, 18.7, 24.1, 35.2, 62.4][v - 1]}% of the time (all weeks 19.4%)\nweekly turn chance, ordering only — no direction`}>
                            {v == null ? '' : v}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* ⚖️ EVIDENCE (BOTTOM_EVIDENCE_V1, 2026-10-13): how many independent, separately validated axes agree in
                     t-2..t — E edge · C CONF>0 · A ▽△ 🔻💪 · M 4H∧1H echo · T 🔄+ (this bar) · V volume ≥2× · S spring/coil ·
                     Q EMA200+RS. On 482k new-low/retest bars (2024-26, read once) the count is a monotone bottom ladder:
                     0 → 6 % confirmed bottoms, 5+ → 25 %, ×1.26 [1.17, 1.35] with the candle held fixed, 5/5 years. Each axis
                     alone is ×1.01-1.09. Identification + veto, not alpha (xbook −16 pp at 0 → ≈0 at 5+). backend/evidence.py */
                  add('evidence', '⚖️ EVIDENCE', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="⚖️ EVIDENCE — how many independent validated axes agree in the last 3 bars (0-8): E edge fired · C CONF>0 · A ▽△ reversal+RS (🔻💪) · M 4H and 1H REV echo · T 🔄+ ≥50 or +25 jump (this bar only) · V volume ≥2× avg20 · S Wyckoff SPRING or 25-bar coil · Q above EMA200 with RS intact. BOTTOM_EVIDENCE_V1 (482k new-low/retest bars, 2024-26, read once): 0 axes → 6 % confirmed bottoms, 5+ → 25 %; ×1.26 [1.17, 1.35] with the candle held fixed, 5/5 years; each axis alone only ×1.01-1.09. It identifies and vetoes (0-1 = money lost), it is not alpha and never a direction.">⚖️</td>
                      {bars.map((b, i) => {
                        const v = b.ev_n
                        const cls = v == null ? '' : v >= 5 ? 'text-emerald-300 font-bold' : v === 4 ? 'text-amber-300 font-semibold'
                                  : v >= 2 ? 'text-md-on-surface-var' : 'text-rose-400/80'
                        const names = { E: 'EDGE', C: 'CONF>0', A: '▽△ 🔻💪', M: '4H∧1H echo', T: '🔄+', V: 'vol ≥2×', S: 'spring/coil', Q: 'EMA200+RS' }
                        const ax = (b.ev_ax || '').split('').map(k => names[k] || k).join(' · ')
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `⚖️ ${v}/8 axes agree (t-2..t)${ax ? ': ' + ax : ''}\n0 → 6 % bottoms · 5+ → 25 % (BOTTOM_EVIDENCE_V1) · identification/veto, not direction`}>
                            {v == null ? '' : v}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* ⚖️W (2026-10-24, user "kviris chartidan … rogorc gvaqvs eseni"): the WEEKLY evidence count — an axis counts
                     if it was present on ANY day of the ISO week, stamped on the week's last trading day (like 📶W); the
                     unfinished week is not shown. Same 8 axes as ⚖️. Descriptive: never measured on weekly. backend/evidence.py */
                  add('evidencew', '⚖️ EVIDENCE·W', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="⚖️W — WEEKLY evidence: how many of the same 8 axes (E edge · C CONF>0 · A ▽△ 🔻💪 · M 4H∧1H echo · T 🔄+ · V volume ≥2× · S spring/coil · Q EMA200+RS) were present on at least one day of the week. Shown on the week's last trading day; the current, unfinished week is not shown. Descriptive only — the ⚖️ ladder was measured on daily bars, never on weekly.">⚖️W</td>
                      {bars.map((b, i) => {
                        const v = b.evw_n
                        const cls = v == null ? '' : v >= 6 ? 'text-emerald-300 font-bold' : v >= 4 ? 'text-amber-300 font-semibold'
                                  : v >= 2 ? 'text-md-on-surface-var' : 'text-rose-400/80'
                        const names = { E: 'EDGE', C: 'CONF>0', A: '▽△ 🔻💪', M: '4H∧1H echo', T: '🔄+', V: 'vol ≥2×', S: 'spring/coil', Q: 'EMA200+RS' }
                        const ax = (b.evw_ax || '').split('').map(k => names[k] || k).join(' · ')
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : `⚖️W ${v}/8 axes present during this week${ax ? ': ' + ax : ''}\nweekly union of the daily axes · descriptive, unmeasured`}>
                            {v == null ? '' : v}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* ⛰ VBZ (2026-10-22, user "samive gaakete"): where the close sits vs the latest volume-PEAK body zone
                     (VB/B bucket bar that is the 20-bar volume high; zone = its body; life 90; a new peak within 5 bars
                     replaces it) — ▲ above · ■ inside · ▼ below, ⇅ on the bar the side changed. Port of the Pine
                     261021_VBB_RETEST. VBB_RETEST_V1 (sealed, 0/8): retests/flips carry no edge, the short side loses —
                     context only, never a score or veto input. backend/vbz.py */
                  add('vbz', '⛰ VBZ', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="⛰ VBZ — close vs the latest volume-PEAK body zone (a VB/B-volume bar that is the 20-bar volume high; zone = that bar's open-close body; life 90 bars; a new peak within 5 bars replaces it). ▲ above · ■ inside · ▼ below; ⇅ = the side changed on this bar (breakout / breakdown). Descriptive context only: VBB_RETEST_V1 (sealed) found no edge in retests or flips and the short side loses.">⛰</td>
                      {bars.map((b, i) => {
                        const st = b.vbz_state
                        const sym = st === 'A' ? '▲' : st === 'B' ? '▼' : st === 'I' ? '■' : ''
                        const cls = st === 'A' ? 'text-emerald-300' : st === 'B' ? 'text-rose-400' : st === 'I' ? 'text-amber-300' : ''
                        const fl = b.vbz_flip ? ' ⇅' : ''
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 11 }}
                              title={st ? `⛰ ${st === 'A' ? 'above' : st === 'B' ? 'below' : 'inside'} the latest peak zone ${b.vbz_bot ?? ''}–${b.vbz_top ?? ''}${b.vbz_flip ? ` · side changed ${b.vbz_flip} on this bar` : ''}` : ''}>
                            {sym}{fl}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 📶 TC (2026-10-22, user: "webullidan yvela signali … calke zoli"): the Webull / Trading Central
                     "Technical Signals" panel rebuilt from OHLC with TC's published parameters — indicator crosses
                     (MACD · MOM · CCI · STO · WPR · RSI · KST · MA21/50/200 · DMA · TMA · BB · GAP), candlesticks (2BR · KRB ·
                     ISL · EXH · HAM/SS · IB · OB · ENG · DOJI/DJG/DJD) and double bottom/top (DBT/DTP). Mirror for
                     co-occurrence / divergence study only: TC_EVENTS_V1 (sealed) 0/24 alone, no count ladder, and waiting
                     for a TC cluster after ⚖️≥4 costs −2.4 pp. backend/tc_events.py */
                  add('tc', '📶 TC', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="📶 TC — the Webull / Trading Central Technical Signals panel rebuilt from OHLC with Trading Central's own definitions (texts in research_out/webull_tc). Green = bullish, red = bearish; classic patterns carry qN = how many of TC's Criteria-that-Support are met. INDICATORS: MACD · MOM(10) · CCI±100 (CCIx = end of trend) · STO fast / SST slow (3 crossovers in 5 bars) · WPR · RSI 30/70 exit · KST short / MKST medium · MA21/50/200 cross (MA✓ = confirmed) · DMA 50×200 · DMA21 21×50 · TMA 4/9/18 · BB >2SD close · GAP. CANDLES: 2BR two-bar reversal · KRB key reversal · ISL island · EXH exhaustion · HAM hammer · SS shooting star · IHM inverted hammer · HGM hanging man · GRV gravestone · IB inside · OB outside (OB qN / IB qN = how many of TC's Criteria-that-Support are met — OB q0-5: wider 2nd bar · sharp 5-bar inbound trend ≥ 2 ATR · also covers bar t-2 · higher volume · close in the third away from the prior trend; IB q0-4: sharp inbound trend · wide 1st bar ≥ 1.5 ATR · 2nd bar ≤ 50 % · lower volume; OBIB_QUALITY_V1: q does NOT order outcomes — high-q OB↑ even slightly worse, IB↑ flat) · ENG engulfing. CLASSIC: DBT/DTP double · TBT/TTP triple · HSB/HST head&shoulders · ACT/DCT asc/desc triangle · SCT symmetrical · BTW/TTW bottom/top triangle-wedge · CWB/CWS continuation wedge · RBT/RTP rounded · UBO/DBO breakout · MGB/MGT megaphone · DMB/DMT diamond · CDM continuation diamond · FLG flag · PNT pennant. Descriptive mirror: TC_EVENTS_V1 found no edge in the indicator events, their count, or in waiting for them (−2.4 pp after an ⚖️≥4 bottom)">📶</td>
                      {bars.map((b, i) => {
                        const bl = b.tc_bull ?? [], br = b.tc_bear ?? []
                        // every token shown, wrapping inside the cell (user 2026-10-22: "+N"-is magivrad yvela signali chandes)
                        const show = (arr) => arr.join(' ')
                        return (
                          <td key={i} className="px-0 py-0.5 text-center border-r border-white/[0.05] font-mono leading-tight"
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 9 }}
                              title={(bl.length || br.length) ? `📶 TC\nbull: ${bl.join(', ') || '—'}\nbear: ${br.join(', ') || '—'}` : ''}>
                            {bl.length > 0 && <div className="text-emerald-300">{show(bl, 2)}</div>}
                            {br.length > 0 && <div className="text-rose-400">{show(br, 2)}</div>}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 📶 TC·W (2026-10-22): the WEEKLY Webull / Trading Central events (same definitions on ISO-week bars),
                     shown on the week's last trading day; an unfinished week is never shown (it would repaint). */
                  add('tcw', '📶 TC·W', (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title="📶 TC·W — WEEKLY Webull / Trading Central events: the same indicator, candlestick and classic-pattern definitions as the 📶 TC row, computed on weekly bars and stamped on the week's last trading day (Webull's 'Weekly' entries). The current, unfinished week is not shown.">📶W</td>
                      {bars.map((b, i) => {
                        const bl = b.tc_bull_w ?? [], br = b.tc_bear_w ?? []
                        // every token shown, wrapping inside the cell (user 2026-10-22: "+N"-is magivrad yvela signali chandes)
                        const show = (arr) => arr.join(' ')
                        return (
                          <td key={i} className="px-0 py-0.5 text-center border-r border-white/[0.05] font-mono leading-tight"
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 9 }}
                              title={(bl.length || br.length) ? `📶 TC weekly\nbull: ${bl.join(', ') || '—'}\nbear: ${br.join(', ') || '—'}` : ''}>
                            {bl.length > 0 && <div className="text-emerald-300">{show(bl, 2)}</div>}
                            {br.length > 0 && <div className="text-rose-400">{show(br, 2)}</div>}
                          </td>
                        )
                      })}
                    </tr>
                  )))
                  /* 🔄30m / 🔄1H (TURN_TF_V1, 2026-10-11): TURN% on the 💥30m / 💥1H cells — location × that cell's state,
                     backend/turn_pct.py tf_turn_pct. VERIFY 2024-26: about as good as 🔄 (15m); all three together add
                     only a little. Turn chance only, never a direction. */
                  ;[['turn30', '🔄30m', 'turn30', false], ['turn30p', '🔄+30m', 'turn30', true], ['turn60', '🔄1H', 'turn60', false], ['turn60p', '🔄+1H', 'turn60', true]].forEach(([rid, rlab, fk, isP]) => add(rid, rlab, (tf === '1d' && (
                    <tr className="border-t border-white/[0.06]">
                      <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1 text-right border-r border-white/[0.08] font-mono whitespace-nowrap"
                          style={{ width: HDR_W, minWidth: HDR_W, fontSize: 12 }}
                          title={isP
                            ? `${rlab} — იგივე 🔄+ TURN%+ (ბარის ანატომია + RSI/CCI + 1H/4H), ოღონდ საფუძვლად ${fk === 'turn30' ? '🔄30m' : '🔄1H'} უდევს. შემოწმებული 2024-26-ზე: ზედა 10% → 58.7% — და თითქმის იგივე რიცხვია, რაც 🔄+ (კორელაცია 0.998, საშუალოდ ~0.3 pp სხვაობა). მიმართულებას არ ამბობს.`
                            : `${rlab} — იგივე 🔄 TURN%, ოღონდ ${rlab === '🔄30m' ? '💥30m' : '💥1H'} სტრიქონის მდგომარეობით (15m-ის ნაცვლად). შემოწმებული 2024-26-ზე: მარტო თითქმის ისეთივეა, როგორც 🔄 (ზედა 10% → ~47% vs საშუალო 20%); სამივე ერთად 15m-ს მხოლოდ ცოტას ამატებს. მიმართულებას არ ამბობს.`}>{rlab}</td>
                      {bars.map((b, i) => {
                        const v = b[isP ? `${fk}_plus` : `${fk}_pct`]
                        const cls = v == null ? '' : v >= (isP ? 50 : 40) ? 'text-orange-300 font-bold' : v >= (isP ? 35 : 30) ? 'text-amber-300 font-semibold'
                                  : v >= 20 ? 'text-md-on-surface' : 'text-md-on-surface-var/60'
                        return (
                          <td key={i} className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                              style={{ width: CELL_W, minWidth: CELL_W, fontSize: 12 }}
                              title={v == null ? '' : isP
                                ? `${rlab} ${v}% — ${fk === 'turn30' ? '🔄30m' : '🔄1H'} ${b[`${fk}_pct`] ?? '–'}% × bar/RSI/1H ×${b[`${fk}_plus_x`]} (🔄+ 15m: ${b.turn_plus ?? '–'}%)\nchance this bar is a 3-bar pivot (high OR low) — no direction`
                                : `${rlab} ${v}% — location ${b.turn_base ?? '–'}% · ${rlab.slice(2)} ×${b[`${fk}_x`]} (🔄 15m: ${b.turn_pct ?? '–'}%)\nchance this bar is a 3-bar pivot (high OR low) — no direction`}>
                            {v == null ? '' : `${v}%`}
                          </td>
                        )
                      })}
                    </tr>
                  ))))
                  add('ub', 'U/DN', (ROWS.filter(r => r.key === 'ub').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('z', 'Z', ROWS.filter(r => r.key === 'z').map(row => <ChipRow key={row.key} row={row} bars={bars} />))
                  add('td', 'T/D', ROWS.filter(r => r.key === 'td').map(row => <ChipRow key={row.key} row={row} bars={bars} />))
                  add('tzw', 'TZ W', (tf === '1d' && ROWS.filter(r => r.key === 'tzw').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('tzm', 'TZ M', (tf === '1d' && ROWS.filter(r => r.key === 'tzm').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('tz4h', 'TZ 4H', (tf === '1d' && ROWS.filter(r => r.key === 'tz4h').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('tz1h', 'TZ 1H', (tf === '1d' && ROWS.filter(r => r.key === 'tz1h').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('qbox', '🤫 ყუთი', (tf === '1d' && ROWS.filter(r => r.key === 'qbox').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('l', 'L', ROWS.filter(r => r.key === 'l').map(row => <ChipRow key={row.key} row={row} bars={bars} />))
                  /* ▭ sits directly under L, where it was asked for. Reads bars, not
                     barsPhys — bar_body_wick comes from /api/bar_signals already. */
                  add('bodywick', '▭ body/wick', (ROWS.filter(r => r.key === 'bodywick').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  /* Studio's other exact-bar lines (user 2026-11-01): suffix (studio DB → barsPhys, 1D), gap/range, line5 */
                  add('sfx', 'SFX suffix', (tf === '1d' && ROWS.filter(r => r.key === 'sfx').map(row => <ChipRow key={row.key} row={row} bars={barsPhys} />)))
                  add('gaprng', 'G/R gap/range', (ROWS.filter(r => r.key === 'gaprng').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('line5', 'L5 line5', (ROWS.filter(r => r.key === 'line5').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  /* VOL7 directly under ▭, in ⟂ CISD's old place (user 2026-10-09) */
                  add('vol7', 'VOL7', (tf === '1d' && ROWS.filter(r => r.key === 'vol7').map(row => <ChipRow key={row.key} row={row} bars={barsVol7} />)))
                  add('phys', '⚛ physics', (tf === '1d' && ROWS.filter(r => r.key === 'phys').map(row => (
                  <ChipRow key={row.key} bars={barsPhys}
                           row={{ ...row,
                                  // The control sits ON the row it governs. It was only in the
                                  // toolbar at the top of the page, while this row is below the
                                  // chart — so at the moment you are looking at an empty row and
                                  // wondering why, the thing that explains it is off screen. An
                                  // invisible filter reads as missing data, and did.
                                  label: (
                                    <span onClick={() => setPhysRowMode(
                                            m => m === 'rare' ? 'ra' : m === 'ra' ? 'all' : 'rare')}
                                          className="cursor-pointer select-none hover:text-md-on-surface"
                                          title={`⚛ physics — showing ${
                                            physRowMode === 'rare' ? 'rare events only (17% of bars)'
                                            : physRowMode === 'ra' ? 'rare events + absorbed effort (38%)'
                                            : 'the FULL per-bar state, as the Pine pane draws it'
                                          }. Click to cycle: rare → +RA → all. The database holds every physics field on EVERY bar; this only decides how much is printed.`}>
                                      {/* The mode is spelled out, not encoded. '· : ⋯' told
                                          you a setting existed and not which one you were in,
                                          so there was no way to tell "already on all" from
                                          "the click did nothing" — and the click target was
                                          one character wide in a narrow sticky column. */}
                                      ⚛<span className="text-[9px] ml-0.5 px-1 py-px rounded
                                                        bg-white/10 text-md-on-surface-var">
                                        {physRowMode === 'rare' ? 'rare' : physRowMode === 'ra' ? '+RA' : 'all'}
                                      </span>
                                    </span>
                                  ),
                                  getSigs: (b, prev) => row.getSigs(b, prev, physRowMode) }} />
                ))))
                  /* ⏱ TtRow removed 2026-07-26 (user: adds nothing) — within ONE ticker the ATR%
                     bucket is stable, so the per-bar row is ~constant (AMD +108% breakout sat at
                     "13d" throughout). The forecast's value is CROSS-SECTIONAL (Ultra ⏱ column,
                     fast vs slow names) + the current-state header line — those stay. */
                  /* 📐 DivFunnelRow and ⛔ VolRow removed from the matrix 2026-07-29 (user).
                     Both components are kept intact — restoring either is one line. Nothing
                     is lost analytically: the divergence masks still drive the Ultra 📐
                     column, the Superchart CSV (DIV_BUY / DIV_R_BULL_STAGE / …) and the
                     Replay board, and the no-volume-event flag still renders as the ⛔ badge
                     on the candle itself plus the ⛔ vol-adjacency veto in the edge gates. */
                  add('vrp', '⚖️ VRP', <VrpRow bars={bars} ticker={ticker} />)
                  add('anat', '▽△ anatomy', <AnatRow bars={bars} hoursMap={day1hMap} />)
                  add('h1', '1H', (with1H && <Row1H bars={bars} hoursMap={day1hMap} />))
                  /* PV — the nine ordinal price×volume shapes, directly ABOVE UDN★ (user,
                     2026-09-22). 1d only. Two rows for the two price sources, which agree on only
                     52.7% of firing sessions. Descriptive: PV_MULTI_V1 k = 9 → 0 BUILD / 4 VETO /
                     5 NULL, every cell negative in MINE; the four VETOes are recorded, not applied. */
                  add('pv', 'PV·C / PV·O', (tf === '1d' && ROWS.filter(r => r.key === 'pv').map(row => (
                  ['c', 'o'].map(src => (
                    <ChipRow key={`${row.key}-${src}`} bars={barsPv}
                             row={{ ...row,
                                    label: (
                                      <span title={src === 'c'
                                        ? 'PRICE × VOLUME, price = CLOSE. Nine ordinal shapes from the last 3-5 daily bars. Shown beside the ohlc4 row because the two sources disagree on 47% of hits.'
                                        : 'PRICE × VOLUME, price = OHLC4 — the Pine default. Nine ordinal shapes from the last 3-5 daily bars.'}>
                                        PV·{src === 'c' ? 'C' : 'O'}
                                      </span>
                                    ),
                                    getSigs: (b, prev) => row.getSigs(b, prev, src),
                                    sigTitle: (sig, b) => row.sigTitle(sig, b, src) }} />
                  ))
                ))))
                  /* ECHO — VOL_ECHO marks, directly below the PV rows. 1d only. Descriptive; the
                     ⛔QR▲ chip is the one confirmed VETO (QR_REL_V1), recorded, not applied. */
                  add('ve', 'ECHO', (tf === '1d' && ROWS.filter(r => r.key === 've').map(row => (
                  <ChipRow key={row.key} row={row} bars={barsVe} />
                ))))
                  /* UDN★ — L-BAL agreement marks, directly above SCORE (user, 2026-09-06). 1d only:
                     the row is a per-SESSION decomposition of the daily bar into its 15m bars. */
                  add('lbal', 'UDN★ V / all', (tf === '1d' && ROWS.filter(r => r.key === 'lbal').map(row => (
                  // Both counting modes side by side rather than one behind a switch: they
                  // disagree bar by bar, and seeing the disagreement is the point (user,
                  // 2026-09-10). The shared V/all toggle still lives on the chart line and the
                  // Ultra chips; it no longer governs these two rows, which are fixed.
                  ['V', 'ALL'].map(m => (
                    <ChipRow key={`${row.key}-${m}`} bars={barsLbal}
                             row={{ ...row,
                                    label: (
                                      <span title={m === 'V'
                                        ? '★ L-BAL, V count — only 15m bars whose volume > SMA20 (the TradingView setting). UDN = effort (L34+L3 vs L46), UDN+ = the labelled bars by their own candle.'
                                        : '★ L-BAL, ALL count — every labelled 15m bar. Shown next to the V row because the two disagree on individual bars, and the disagreement is the reading.'}>
                                        UDN★{m === 'V' ? 'V' : 'all'}
                                      </span>
                                    ),
                                    getSigs: (b, prev) => row.getSigs(b, prev, m),
                                    sigTitle: (sig, b) => row.sigTitle(sig, b, m) }} />
                  ))
                ))))
                  /* SHAPE × CONTEXT — the body-nest shape + its context legs + the two cluster
                     axes, directly under UDN★ (user, 2026-09-10). 1d only. Descriptive: 4 sealed
                     families, k = 21, 0 BUILD; ⛔LST↑ is the one chip with two-window evidence. */
                  add('shape', 'SHAPE', (tf === '1d' && ROWS.filter(r => r.key === 'shape').map(row => <ChipRow key={row.key} row={row} bars={barsShape} />)))
                  /* L-VX — graded daily L34/L46, between UDN★ and SCORE (user, 2026-09-06). 1d only. */
                  add('lvx', 'L-VX', (tf === '1d' && ROWS.filter(r => r.key === 'lvx').map(row => <ChipRow key={row.key} row={row} bars={barsLvx} />)))
                  /* OVD daily map — opening / closing 15m volume logics, above SCORE (user, 2026-09-06). 1d only. */
                  add('ovd', 'OVD', (tf === '1d' && ROWS.filter(r => r.key === 'ovd').map(row => <ChipRow key={row.key} row={row} bars={barsOvd} />)))
                  /* VOL7 — 7-level volume regime (M·σ, jumps, VB2, SHIFT), above SCORE (user, 2026-09-07). 1d only. */
                  /* V4 — flat baseline score, directly after VOL7 (user, 2026-09-23). 1d only. FIRST
                     PASS / UNMEASURED — see the caveat on barsV4 above and in v4Score.js. */
                  add('v4', 'V4', (tf === '1d' && ROWS.filter(r => r.key === 'v4').map(row => <ChipRow key={row.key} row={row} bars={barsV4} />)))
                  add('v4u', 'V4-U', (tf === '1d' && ROWS.filter(r => r.key === 'v4u').map(row => <ChipRow key={row.key} row={row} bars={barsV4} />)))
                  /* V5 — TC score directly under V4 (user, 2026-10-22): +5 per bullish, −5 per bearish 📶 TC / 📶 TC·W token. 1d only. */
                  add('v5', 'V5', (tf === '1d' && ROWS.filter(r => r.key === 'v5').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  /* 🧩 LS — HIDDEN 2026-10-23 (user: "LS daahaide yvelgan marto LSG datove"). The row definition, the
                     backend scoring and its forward seal (LAYER_SCORE_FWD_V2) stay; set SHOW_LS = true to bring it back. */
                  add('ls', '🧩LS', (SHOW_LS && tf === '1d' && ROWS.filter(r => r.key === 'ls').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  /* 🧩 LSG — the user's own picked-signal score, directly under LS (user, 2026-10-23). 1d only. */
                  add('lsg', '🧩LSG', (tf === '1d' && ROWS.filter(r => r.key === 'lsg').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('turn', 'TURN·58', (tf === '1d' && ROWS.filter(r => r.key === 'turn').map(row => <ChipRow key={row.key} row={row} bars={barsTurn} />)))
                  add('rowseq', '⟲ROW', (tf === '1d' && ROWS.filter(r => r.key === 'rowseq').map(row => <ChipRow key={row.key} row={row} bars={barsRowSeq} />)))
                  add('top58', 'TOP·58', (tf === '1d' && ROWS.filter(r => r.key === 'top58').map(row => <ChipRow key={row.key} row={row} bars={barsTop58} />)))
                  /* 🏅 RANK_V1 — percentile of that day's edge fires (sealed A table), above SCORE (user, 2026-09-07). 1d only. */
                  add('rank', '🏅 RANK', (tf === '1d' && ROWS.filter(r => r.key === 'rank').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('score', 'SCORE', SHOW_OLD_SCORES && (ROWS.filter(r => r.key === 'score').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('ultra_score', 'ULTRA', SHOW_OLD_SCORES && (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    ULTRA
                  </td>
                  {bars.map((b, i) => {
                    const s = Math.round(b.ultra_score ?? 0)
                    const cls = s >= 80 ? 'text-lime-300 font-bold'
                              : s >= 65 ? 'text-green-400 font-bold'
                              : s >= 50 ? 'text-yellow-400'
                              : s >= 30 ? 'text-md-on-surface'
                              : s > 0   ? 'text-md-on-surface-var'
                              : 'text-gray-700'
                    return (
                      <td key={i} title={b.ultra_score_reasons || (s ? `ULTRA ${s}` : '')}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {s > 0 ? s : ''}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('uv3', 'UV3', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-cyan-300/90 px-1
                                 text-right border-r border-white/[0.08] font-mono font-semibold"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}
                      title="ULTRA Score v3 — reweighted ranker (per-bar CORE: oversold RSI + price-zone + earners; the live 🏆RS/🎯cluster/🎋TLS bonuses are omitted historically). Peaks in the oversold-reversal zone, fades into a breakout.">
                    UV3
                  </td>
                  {bars.map((b, i) => {
                    const s = Math.round(b.ultra_score_v3 ?? 0)
                    const band = b.ultra_score_v3_band
                    const cls = band === 'A' ? 'text-green-300 font-bold'
                              : band === 'B' ? 'text-lime-300 font-semibold'
                              : band === 'C' ? 'text-amber-300'
                              : s > 0        ? 'text-md-on-surface-var'
                              : 'text-gray-700'
                    return (
                      <td key={i}
                        title={Array.isArray(b.ultra_score_v3_reasons) ? b.ultra_score_v3_reasons.join(' · ') : (s ? `UV3 ${s}` : '')}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {s > 0 ? s : ''}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('buy', 'BUY', (
                                <tr className="border-t border-white/[0.12]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono font-semibold"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}
                      title="Validated BUY flags (6yr path-sim). 🟢 REV = bounce off oversold (min-5 RSI<38, RSI 30-55, up bar) + LOW beta ≤13 → +1.05%/win~50%/5-6yr — shown GREEN only when the 4H/1H also printed the turn (⏱️MTF echo, +1.09…+1.17%/6-6yr). ⚠️ = same REV but NO intraday echo — validated VETO (−1.07%/win39, 0/6yr): skip. 🔵 BRK = RSI crosses 50 up + LOW turbo ≤28 → +0.58%/5-6yr. DIGITS 0-3 = on days where the 1D buy_score≥60, how many intraday TFs (4H/1H/15M) also print buy_score≥60 (D or D-1): 0=red HARD SKIP (−2.10%/med−10.2/win36, 0/6yr) · 1-3 tradeable (+1.3…+1.6%, 5-6/6yr) — the whole edge is 0↔1. CIRCLED ①②③ = turn-echo: a loose daily up-turn (no depth needed, the AMD-type case) where N/3 intraday TFs printed the strict REV-turn (echo≥1 +0.7…+1.05%/5-6yr; zero-echo turns −1.40%/win39/0-6yr are simply not marked). High momentum scores are the trap — these buy the beaten-down turn, not the run.">
                    BUY
                  </td>
                  {bars.map((b, i) => (
                    <td key={i}
                      title={b.rev_buy
                        ? (b.mtf_echo === false
                          ? '⚠️ REV-buy WITHOUT 4H/1H echo — validated VETO (no-echo group: −1.07%/win39, 0/6yr). The intraday never printed the oversold-turn → the daily turn is likely shallow/fake. Skip.'
                          : b.mtf_echo === true
                            ? '🟢 REV-buy + ⏱️MTF echo — 4H/1H also printed the oversold-turn (echo group +1.09…+1.17%/win46, 6/6yr)'
                            : '🟢 REV-buy — oversold bounce + low beta (intraday echo data unavailable for this bar)')
                        : b.brk_buy ? '🔵 BRK-buy — RSI>50 cross + low turbo'
                        : b.mtf_score_conf != null
                          ? (b.mtf_score_conf === 0
                            ? '0/3 — 1D buy_score≥60 but NO intraday TF (4H/1H/15M) confirms ≥60 — validated HARD SKIP (−2.10%/med−10.2/win36, 0/6yr)'
                            : `${b.mtf_score_conf}/3 intraday TFs confirm the good 1D buy_score (≥1 confirmed → +1.3…+1.6%, 5-6/6yr; the big edge is 0↔1)`)
                          : b.turn_echo_n
                            ? `①②③ turn-echo: daily up-turn (no depth needed) where ${b.turn_echo_n}/3 intraday TFs printed the strict REV-turn on D or D-1 (echo≥1 → +0.7…+1.05%, 5/6yr; a turn with ZERO echo = −1.40%/win39, 0/6yr). The AMD-type shallow-dip turn marker.`
                            : ''}
                      className="px-0 py-0.5 text-center border-r border-white/[0.05]"
                      style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                      {b.rev_buy ? (b.mtf_echo === false ? '⚠️' : '🟢')
                        : b.brk_buy ? '🔵'
                        : b.mtf_score_conf != null ? (
                          <span className={`font-mono font-bold ${
                            b.mtf_score_conf === 0 ? 'text-red-400'
                            : b.mtf_score_conf === 1 ? 'text-amber-300'
                            : b.mtf_score_conf === 2 ? 'text-lime-300'
                            : 'text-green-300'}`}>{b.mtf_score_conf}</span>
                        ) : b.turn_echo_n ? (
                          <span className="text-cyan-300 font-bold" style={{ fontSize: 22, lineHeight: 1 }}>
                            {b.turn_echo_n === 1 ? '①' : b.turn_echo_n === 2 ? '②' : '③'}
                          </span>
                        ) : ''}
                    </td>
                  ))}
                </tr>
                  ))
                  /* 4H intraday-leads row — the early-entry trigger existed inside this daily bar */
                  add('h4', '4H⏱', (
                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-cyan-400/90 px-1
                                 text-right border-r border-white/[0.08] font-mono font-semibold"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}
                      title="⏱ intraday-leads (validated 2026-07-19, lead4h.py, n=244k matched pairs): ▲ = a 4H REV-trigger fired DURING this daily bar — the early intraday entry existed. Entering on the 4H trigger instead of waiting for the daily close: +0.84pp mean, 6/6yr incl 2022 (fill advantage +0.70%). △ = only the 1H fired. On breakout mornings this is the validated early entry — open the 4H view and take the trigger.">
                    4H⏱
                  </td>
                  {bars.map((b, i) => (
                    <td key={i}
                      title={b.h4_rev_today ? '▲ 4H REV-trigger fired during this daily bar — early entry beat the daily close by +0.84pp mean (6/6yr). Switch to the 4H view for the exact bar.'
                        : b.h1_rev_today ? '△ 1H REV-trigger fired during this daily bar (4H stayed silent)' : ''}
                      className="px-0 py-0.5 text-center border-r border-white/[0.05]"
                      style={{ fontSize: 14, width: CELL_W, minWidth: CELL_W }}>
                      {b.h4_rev_today ? <span className="text-cyan-300 font-bold">▲</span>
                        : b.h1_rev_today ? <span className="text-cyan-500/70">△</span> : ''}
                    </td>
                  ))}
                </tr>
                  ))
                  add('beta', 'β', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    β
                  </td>
                  {bars.map((b, i) => {
                    const sc   = b.beta_score
                    const zone = b.beta_zone ?? 'NEUTRAL'
                    const auto = b.beta_auto_buy
                    if (!sc) return <td key={i} style={{ width: CELL_W, minWidth: CELL_W }} className="border-r border-white/[0.05]" />
                    const cls = BETA_ZONE_CLS[zone] ?? 'text-md-on-surface-var'
                    return (
                      <td key={i}
                        className={`px-0 py-px text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}
                        title={`BETA ${sc} · ${zone}${auto ? ' · AUTO-BUY ★' : ''}`}>
                        <div className="flex flex-col items-center leading-none gap-px">
                          <span>{sc}{auto ? '★' : ''}</span>
                          <span style={{ fontSize: 11 }} className="text-md-on-surface-var font-mono">
                            {BETA_ZONE_SHORT[zone] ?? ''}
                          </span>
                        </div>
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('v2', 'v2', SHOW_OLD_SCORES && (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    v2
                  </td>
                  {bars.map((b, i) => {
                    const e = v2Map[String(b.date).slice(0, 10)]
                    if (!e || e.v2 == null) return (
                      <td key={i} style={{ width: CELL_W, minWidth: CELL_W }}
                          className="border-r border-white/[0.05]" />
                    )
                    const cls = e.band === 'BUY' ? 'text-green-300 font-bold'
                              : e.band === 'HOT' ? 'text-amber-300 font-bold'
                              : 'text-md-on-surface-var'
                    return (
                      <td key={i}
                        className={`px-0 py-px text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}
                        title={`PreBreakout v2 = ${e.v2} · ${e.band}`}>
                        <div className="flex flex-col items-center leading-none gap-px">
                          <span>{e.v2}</span>
                          {e.band !== 'WATCH' && (
                            <span className="leading-none" style={{ fontSize: 10 }}>
                              {e.band === 'BUY' ? 'B' : 'H'}
                            </span>
                          )}
                        </div>
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('prebreak_v3', 'V3', SHOW_OLD_SCORES && (ROWS.filter(r => r.key === 'prebreak_v3').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  add('rtb', 'rtb', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    rtb
                  </td>
                  {bars.map((b, i) => {
                    const ph = b.rtb_phase
                    if (!ph || ph === '0') return (
                      <td key={i} style={{ width: CELL_W, minWidth: CELL_W }}
                          className="border-r border-white/[0.05]" />
                    )
                    const bgCls =
                      ph === 'C' ? 'bg-lime-700/80 text-lime-100 ring-1 ring-lime-500' :
                      ph === 'B' ? 'bg-sky-800/80  text-sky-200  ring-1 ring-sky-600' :
                      ph === 'A' ? 'bg-gray-700    text-md-on-surface' :
                      /* D */      'bg-orange-800/70 text-orange-200'
                    const isTransition = b.rtb_transition && b.rtb_transition.includes('TO')
                    return (
                      <td key={i}
                        className="px-0 py-px text-center border-r border-white/[0.05]"
                        style={{ width: CELL_W, minWidth: CELL_W }}
                        title={b.rtb_transition ? `${ph} — ${b.rtb_transition} (${b.rtb_total})` : `Phase ${ph} (${b.rtb_total})`}>
                        <div className="flex flex-col items-center gap-px">
                          <span className={`inline-block font-bold px-0.5 rounded font-mono leading-none ${bgCls} ${isTransition ? 'ring-2' : ''}`}
                            style={{ fontSize: 13 }}>
                            {ph}
                          </span>
                          <span className="font-mono text-md-on-surface-var leading-none" style={{ fontSize: 11 }}>
                            {b.rtb_total > 0 ? b.rtb_total.toFixed(0) : ''}
                          </span>
                        </div>
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('close', 'close', (
                                <tr className="border-t border-white/[0.08]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    close
                  </td>
                  {bars.map((b, i) => {
                    const prev = i > 0 ? bars[i - 1].close : b.close
                    const up   = b.close >= prev
                    return (
                      <td key={i}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono
                                    ${up ? 'text-green-400' : 'text-red-400'}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {b.close >= 1000 ? b.close.toFixed(0)
                          : b.close >= 100 ? b.close.toFixed(1)
                          : b.close.toFixed(2)}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('rsi', 'RSI', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    RSI
                  </td>
                  {bars.map((b, i) => {
                    const v = b.rsi ?? b.RSI
                    if (v == null || v === 0) return <td key={i} style={{ width: CELL_W, minWidth: CELL_W }} className="border-r border-white/[0.05]" />
                    const cls = v <= 35 ? 'text-lime-300 font-bold' : v >= 70 ? 'text-red-400 font-bold' : 'text-md-on-surface-var'
                    return (
                      <td key={i}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {Math.round(v)}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('cci', 'CCI', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    CCI
                  </td>
                  {bars.map((b, i) => {
                    const v = b.cci ?? b.CCI
                    if (v == null) return <td key={i} style={{ width: CELL_W, minWidth: CELL_W }} className="border-r border-white/[0.05]" />
                    const cls = v >= 100 ? 'text-lime-300 font-bold' : v <= -100 ? 'text-red-400 font-bold' : 'text-md-on-surface-var'
                    return (
                      <td key={i}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {Math.round(v)}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('pf', 'Pf', (
                                <tr className="border-t border-white/[0.06]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    Pf
                  </td>
                  {bars.map((b, i) => {
                    const v = b.profile_score
                    if (!v) return <td key={i} style={{ width: CELL_W, minWidth: CELL_W }} className="border-r border-white/[0.05]" />
                    const cls = v >= 20 ? 'text-lime-300 font-bold' : v >= 12 ? 'text-yellow-400' : 'text-md-on-surface-var'
                    return (
                      <td key={i}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] font-mono ${cls}`}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {v}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  add('cat', 'Cat', (
                                <tr className="border-t border-white/[0.08]">
                  <td className="sticky left-0 z-10 bg-md-surface-con text-md-on-surface-var px-1
                                 text-right border-r border-white/[0.08] font-mono"
                      style={{ width: HDR_W, minWidth: HDR_W, fontSize: 13 }}>
                    Cat
                  </td>
                  {bars.map((b, i) => {
                    const cat = b.profile_category
                    // 💠 TRIPLE (2026-07-21, user request — surfaced in the Cat row): red-L34 +
                    // 🟢REV + ▲4H on ONE bar (+2.05%/PF1.29, TRAIN≈TEST). Takes the cell over.
                    const triple = b.l_sig === 'L34' && Number(b.close) < Number(b.open) && b.rev_buy && b.h4_rev_today
                    if (triple) return (
                      <td key={i} style={{ width: CELL_W, minWidth: CELL_W }}
                        className="border-r border-white/[0.05] text-center"
                        title="💠 TRIPLE — წითელი L34 + 🟢REV + ▲4H ერთ ბარზე: 20 წელზე +0.17 % (მარტო REV-ზე +0.24 pp, 14/18 წელი, მედიანა −2.07) — სუსტი უპირატესობა; ძველი +2.05 % მხოლოდ 2021-26-ის ციფრი იყო (TRIPLE_HIST_V1)">
                        <span style={{ fontSize: 14 }}>💠</span>
                      </td>
                    )
                    // ● whisper (2026-07-21, RGTI 09-08 case): strong bullish seq-context
                    // (⤴ up>=60, era-consistent cell) + an intraday echo on the SAME bar.
                    const whisper = b.seq_ctx?.dir === 'up' && (b.seq_ctx?.up ?? 0) >= 60
                      && ((b.turn_echo_n ?? 0) > 0 || (b.mtf_score_conf ?? 0) > 0 || b.h4_rev_today || b.h1_rev_today)
                    if (whisper) return (
                      <td key={i} style={{ width: CELL_W, minWidth: CELL_W }}
                        className="border-r border-white/[0.05] text-center"
                        title={`● whisper — strong seq-context ⤴${Math.round(b.seq_ctx.up)} (${b.seq_ctx.seq}) + intraday echo on the same bar (the RGTI-0908 shape: coil flagged before ignition)`}>
                        <span className="text-teal-300" style={{ fontSize: 13 }}>●</span>
                      </td>
                    )
                    if (!cat || cat === 'WATCH') return <td key={i} style={{ width: CELL_W, minWidth: CELL_W }} className="border-r border-white/[0.05]" />
                    const cls =
                      cat === 'SWEET_SPOT' ? 'text-green-300 font-bold' :
                      cat === 'BUILDING'   ? 'text-yellow-400' :
                      cat === 'LATE'       ? 'text-amber-500' : 'text-md-on-surface-var/70'
                    const label =
                      cat === 'SWEET_SPOT' ? '⭐' :
                      cat === 'BUILDING'   ? '↑' :
                      cat === 'LATE'       ? '⚠' : ''
                    return (
                      <td key={i}
                        className={`px-0 py-0.5 text-center border-r border-white/[0.05] ${cls}`}
                        title={cat}
                        style={{ fontSize: 13, width: CELL_W, minWidth: CELL_W }}>
                        {label}
                      </td>
                    )
                  })}
                </tr>
                  ))
                  /* the remaining signal families */
                  /* Every row rendered explicitly ABOVE this line must also be excluded HERE, or
                     this catch-all silently draws it a second time at the bottom — it already did
                     that once for 'phys'. Caught again 2026-09-23: 'pv' (2026-09-22) and 'v4'
                     (2026-09-23) were both added with their own dedicated render line and BOTH
                     were missing from this list, so PV·C/PV·O and V4 were each rendering twice. */
                  for (const row of ROWS.filter(r => !['ub', 'z', 'td', 'tzw', 'tzm', 'tz4h', 'tz1h', 'qbox', 'l', 'score', 'prebreak_v3', 'phys', 'bodywick', 'sfx', 'gaprng', 'line5', 'cisd', 'lbal', 'lvx', 'ovd', 'vol7', 'rank', 'shape', 'pv', 've', 'v4', 'v4u', 'v5', 'ls', 'lsg', 'turn', 'rowseq', 'top58'].includes(r.key)))
                    add(row.key, typeof row.label === 'string' ? row.label : row.key, row.key === 'ew'
                      ? <ChipRow key={row.key} bars={bars} hide={rowLayout?.hideChips?.[row.key]}
                                 row={{ ...row,
                                        // 2× / 3× ATR switch ON the row (shared with the chart button and Ultra)
                                        label: (
                                          <span onClick={() => pickEwK(nextEwK(ewK))}
                                                className="cursor-pointer select-none hover:text-md-on-surface"
                                                title={`〽️ EW — ზიგზაგი: ${ewKName(ewK)}. დააჭირე → ${ewKName(nextEwK(ewK))} (იგივე არჩევანი გრაფიკზე და Ultra-ში). 3× = ორჯერ გრძელი ტალღები და ორჯერ ნაკლები ცვლილება; A = უდიდესი ზიგზაგი, რომლის მიმდინარე სვლა ⌛-ში არ არის. ⌛ = სვლა სავარაუდოდ უკვე დასრულდა, ჯერ დაუდასტურებელია.`}>
                                            〽️ EW<span className="text-[9px] ml-0.5 px-1 py-px rounded bg-white/10 text-md-on-surface-var">{ewKLabel(ewK)}</span>
                                          </span>
                                        ),
                                        getSigs: (b, prev) => row.getSigs(b, prev, ewK),
                                        sigTitle: (s, b) => row.sigTitle(s, b, ewK) }} />
                      : <ChipRow key={row.key} row={row} bars={bars} hide={rowLayout?.hideChips?.[row.key]} />)
                  /* ULTRA row — computed per-bar (independent confluence ranking) */
                  /* UV3 row — ULTRA Score v3, reweighted ranker (oversold + price + earners) */
                  /* RTB v4 phase row */
                  /* BETA Score row */
                  /* Close price row */
                  /* RSI row */
                  /* CCI row */
                  /* Pf Score row */
                  /* ⟂ CISD moved to the very bottom (user 2026-10-09) */
                  add('cisd', '⟂ CISD', (ROWS.filter(r => r.key === 'cisd').map(row => <ChipRow key={row.key} row={row} bars={bars} />)))
                  rowBlocksRef.current = B.map(b => ({ id: b.id, label: b.label }))
                  return applyRowLayout(B, rowLayout).map(b => <Fragment key={b.id}>{b.node}</Fragment>)
                })()}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* ── Signal Statistics Panel ── */}
      {showStats && (
        <div className="bg-md-surface-con rounded-md-md border border-white/[0.08] overflow-hidden">
          <div className="flex items-center gap-3 px-3 py-2 border-b border-white/[0.07] bg-md-surface">
            <span className="text-xs font-semibold text-violet-300">Signal Performance — {ticker} {tf.toUpperCase()}</span>
            <span className="text-xs text-md-on-surface-var">avg max-high over next N bars · sorted by</span>
            {statsLoading && <span className="text-xs text-md-on-surface-var animate-pulse ml-auto">loading…</span>}
          </div>

          {statsLoading ? (
            <div className="p-6 text-xs text-md-on-surface-var/70 text-center animate-pulse">Computing stats for all signals…</div>
          ) : !statsData || statsData.error ? (
            <div className="p-4 text-xs text-red-400">Could not load stats — {statsData?.error ?? 'unknown error'}</div>
          ) : sortedStats.length === 0 ? (
            <div className="p-4 text-xs text-md-on-surface-var">Not enough data (need ≥3 occurrences per signal)</div>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-xs border-collapse">
                <thead>
                  <tr className="border-b border-white/[0.07] bg-md-surface text-md-on-surface-var select-none">
                    <th className="text-left px-3 py-1.5 sticky left-0 bg-md-surface font-normal">Signal</th>
                    {[
                      ['n',         'N',     'occurrences'],
                      ['bull_rate', 'Bull%', 'next bar closed higher'],
                      ['avg_1bar',  '+1bar', 'avg % close next bar'],
                      ['avg_3bar',  'max3',  'avg max-high over 3 bars'],
                      ['avg_5bar',  'max5',  'avg max-high over 5 bars ★'],
                      ['mae_3',     'DD3',   'avg max drawdown over 3 bars'],
                      ['false_rate','False%','% fires with no gain over 3 bars'],
                    ].map(([col, label, title]) => (
                      <th key={col}
                        title={title}
                        onClick={() => setStatsSort(col)}
                        className={`text-right px-2 py-1.5 cursor-pointer whitespace-nowrap font-normal hover:text-white transition-colors
                          ${statsSort === col ? 'text-violet-300 bg-violet-950/40' : ''}`}>
                        {label}{statsSort === col ? ' ▼' : ''}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {sortedStats.map(([key, st], idx) => {
                    const label = statsData.labels?.[key] ?? key
                    return (
                      <tr key={key}
                        className={`border-b border-white/[0.06] hover:bg-md-surface-high/30 ${idx === 0 && statsSort === 'avg_5bar' ? 'bg-violet-950/20' : ''}`}>
                        <td className="px-3 py-1 sticky left-0 bg-md-surface-con text-md-on-surface whitespace-nowrap font-mono" style={{ fontSize: 13 }}>
                          {label}
                        </td>
                        <td className="px-2 py-1 text-right font-mono text-md-on-surface-var">{st.n}</td>
                        <td className={`px-2 py-1 text-right font-mono
                          ${st.bull_rate >= 0.65 ? 'text-lime-300' : st.bull_rate >= 0.55 ? 'text-green-400' : st.bull_rate >= 0.45 ? 'text-yellow-400' : 'text-red-400'}`}>
                          {Math.round(st.bull_rate * 100)}%
                        </td>
                        <td className={`px-2 py-1 text-right font-mono ${st.avg_1bar > 0 ? 'text-green-400' : 'text-red-400'}`}>
                          {st.avg_1bar > 0 ? '+' : ''}{st.avg_1bar?.toFixed(1)}%
                        </td>
                        <td className={`px-2 py-1 text-right font-mono ${st.avg_3bar > 1.5 ? 'text-green-400' : st.avg_3bar > 0 ? 'text-md-on-surface' : 'text-md-on-surface-var/70'}`}>
                          {st.avg_3bar > 0 ? '+' : ''}{st.avg_3bar?.toFixed(1)}%
                        </td>
                        <td className={`px-2 py-1 text-right font-mono font-semibold
                          ${statsSort === 'avg_5bar' ? 'bg-violet-950/20' : ''}
                          ${st.avg_5bar > 4 ? 'text-lime-300' : st.avg_5bar > 2 ? 'text-green-400' : st.avg_5bar > 0 ? 'text-md-on-surface' : 'text-md-on-surface-var/70'}`}>
                          {st.avg_5bar > 0 ? '+' : ''}{st.avg_5bar?.toFixed(1)}%
                        </td>
                        <td className="px-2 py-1 text-right font-mono text-red-400/80">
                          {st.mae_3?.toFixed(1)}%
                        </td>
                        <td className={`px-2 py-1 text-right font-mono
                          ${st.false_rate < 0.25 ? 'text-green-400' : st.false_rate < 0.4 ? 'text-yellow-400' : 'text-red-400'}`}>
                          {Math.round(st.false_rate * 100)}%
                        </td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
              <div className="px-3 py-2 text-xs text-md-on-surface-var/70">
                {statsData.bars} bars analysed · signals with &lt;3 occurrences hidden · click column header to re-sort
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  )
}
