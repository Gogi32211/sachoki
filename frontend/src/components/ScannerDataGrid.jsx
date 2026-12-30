import { useState, useEffect, useReducer } from 'react'
import { useEwK, nextEwK, ewKLabel } from '../lib/ewK'
import { pwlHas } from './PersonalWatchlistPanel'
import SharedSignalChip from './SignalChip'
import SignalChipList from './SignalChipList'
import TickerCell from './TickerCell'
import TableScrollContainer from './TableScrollContainer'
import { requestGex, getGex, subscribeGex } from '../gexStore'
import { getAnatomy } from '../anatomyStore'
import { BuzzCell, WhyCell } from './Catalyst'
import { atrForecast } from '../atrForecast'

// ── ▽△ Bottom-Anatomy cell — latest-bar verdict from the shared universe map
// (../anatomyStore, one server-cached fetch). 🔻 structural bottom / 🔻💪 durable
// (RS-intact) / 🔺 continues. A DETECTOR (1.37× lift), not a trade signal.
function AnatScanCell({ ticker }) {
  const a = getAnatomy(ticker)
  if (!a) return <span className="text-gray-700">·</span>
  // LL💪🏆 / HL💪🏆 (2026-10-22): undercut / higher low of the earlier 💪🏆 bottom with RS intact (backend/anat_hl.py).
  const llTip = a.ll_age != null
    ? `LL💪🏆 ${a.ll_age === 0 ? 'today' : a.ll_age + ' bar(s) ago (' + a.ll_date + ')'} — the 💪🏆 bottom undercut the earlier 💪🏆 bottom of ${a.ll_ref} (${a.ll_pct}%) with RS still intact. HL_RS_V1 comparison arm: +1.92 VERIFY / +1.00 MINE vs a random entry — a LEAD; forward test LL_RS_FWD_V1 (read ≥ 2027-04-01).`
    : ''
  const llTag = a.ll_age != null
    ? <span className="ml-0.5 px-0.5 rounded text-[9px] font-bold" style={{ background: '#15803d', color: '#f0fdf4' }} title={llTip}>LL{a.ll_age ? `·${a.ll_age}d` : ''}</span>
    : null
  const hlTag = a.hl
    ? <span className="ml-0.5 px-0.5 rounded text-[9px] font-bold" style={{ background: '#0e7490', color: '#ecfeff' }}
        title={`HL💪🏆 today — higher low (+${a.hl_pct}%) above the 💪🏆 bottom of ${a.hl_ref}. HL_RS_V1: +1.03 VERIFY / +0.45 MINE vs random (PASS), but weaker than an undercut (LL); the higher the HL the weaker.`}>HL</span>
    : a.hl_age != null   // HL💪🏆 within the last 5 bars (2026-10-23)
      ? <span className="ml-0.5 px-0.5 rounded text-[9px] font-bold" style={{ background: '#155e75', color: '#cffafe' }}
          title={`HL💪🏆 ${a.hl_age} bar(s) ago (${a.hl_date}) — higher low (+${a.hl5_pct}%) above the 💪🏆 bottom of ${a.hl5_ref}.`}>HL·{a.hl_age}d</span>
      : null
  const tag = (llTag || hlTag) ? <>{hlTag}{llTag}</> : null
  if (!a.v) return tag || <span className="text-gray-700">·</span>
  if (a.v === 'rev')
    return <>{<span className="font-mono text-[10px] font-bold whitespace-nowrap"
      title={`🔻${a.rs ? '💪 durable (RS-intact)' : ' structural'} bottom-anatomy · score ${a.s}/8${a.rs ? ' — RS separates the tradeable subset' : ' — structure only, lower precision'}`}
      style={{ color: a.rs ? '#fbbf24' : '#fdba74' }}>{a.rs ? '🔻💪' : '🔻'}{a.s}</span>}{tag}</>
  if (a.v === 'shake')
    return <>{<span className="font-mono text-[10px] font-bold whitespace-nowrap" style={{ color: '#c4b5fd' }}
      title={`🌀 shakeout/spring — bearish-engulf at held floor + late hi-vol T-reversal at the close (the tell 🔻 misses). Intraday-only signal. score ${a.s}`}>🌀{a.s}</span>}{tag}</>
  if (a.v === 'cont')
    return <>{<span className="font-mono text-[10px] font-bold text-emerald-300 whitespace-nowrap"
      title={`🔺 continuation / markup · score ${a.s}`}>🔺</span>}{tag}</>
  return tag || <span className="text-gray-700">·</span>
}

// 🧩 LS Ultra column HIDDEN 2026-10-23 (user: "LS daahaide yvelgan marto LSG datove"); set true to restore.
const SHOW_LS = false
// Score · ULTRA · V2 · V3 columns REMOVED 2026-10-23 (user: "ultra screeneridan da superchartidan aseve csv failidan minda
// amiRo saertod es monacemebi"). The values are still computed (sorting / BUY mode / filters read them); set true to restore.
const SHOW_OLD_SCORES = false

// ── 🧩 LS cell — combined layer-score percentile (backend/layer_score.py), carried in the ▽△ map.
function LsScanCell({ ticker }) {
  const a = getAnatomy(ticker)
  if (!a || a.ls_pct == null) return <span className="text-gray-700">·</span>
  const p = a.ls_pct
  const col = p >= 80 ? '#34d399' : p >= 60 ? '#a7f3d0' : p <= 20 ? '#fca5a5' : '#9ca3af'
  return <span className="font-mono text-[10px] font-bold" style={{ color: col }}
    title={`🧩 LS ${p}/100 on ${a.ls_date} (model output ${a.ls >= 0 ? '+' : ''}${a.ls} pp adj). Physics + VOL7 + UDN★V + L-VX + OVD + T/Z/L in one frozen model trained on 2021-23 only — a ranking aid under forward test (LAYER_SCORE_FWD_V2, read ≥ 2027-04-01), not a buy signal.`}>{p}</span>
}

// ── 🧩 LSG cell — the user's picked-signal score percentile (backend/layer_score.py train-g), carried in the ▽△ map.
function LsgScanCell({ ticker }) {
  const a = getAnatomy(ticker)
  if (!a || a.lsg_pct == null) return <span className="text-gray-700">·</span>
  const p = a.lsg_pct
  const col = p >= 80 ? '#34d399' : p >= 60 ? '#a7f3d0' : p <= 20 ? '#fca5a5' : '#9ca3af'
  return <span className="font-mono text-[10px] font-bold" style={{ color: col }}
    title={`🧩 LSG ${p}/100 on ${a.ls_date} (model output ${a.lsg >= 0 ? '+' : ''}${a.lsg} pp adj). Your picked signals in one model trained on 2021-23 only — a ranking aid under forward test (LSG_FWD_V1, read ≥ 2027-04-01), not a buy signal. Low (≤ 20) is the strongest reading out of sample.`}>{p}</span>
}

// ── 💠 GEX cell — options context per row: regime + directional LEAN (from
// max-pain/wall location, NOT gamma — gamma is regime) + IV. Shared lazy store
// (../gexStore) so the SORT comparator reads the same cache. Blank on non-optionable.
function GexScanCell({ ticker }) {
  const [, force] = useReducer(x => x + 1, 0)
  useEffect(() => { requestGex(ticker); return subscribeGex(force) }, [ticker])
  const g = getGex(ticker)
  if (g === undefined || g === null) return <span className="text-gray-700">·</span>
  if (!g.available) return <span className="text-gray-800" title="no options chain">–</span>
  const neg = g.regime === 'negative'
  const lean = g.lean
  const arrow = lean === 'up' ? '↑' : lean === 'down' ? '↓' : '→'
  const arrowCls = lean === 'up' ? 'text-emerald-300' : lean === 'down' ? 'text-rose-300' : 'text-md-on-surface-var/50'
  // ⚖️ VRP — IV vs ATR-realized vol dissonance (descriptive, forward-only like all GEX)
  const vrpTxt = g.vrp != null
    ? ` · ⚖️VRP ${g.vrp} (IV ${g.atm_iv}% vs realized ${g.rv_atr}%) ${g.vrp_state === 'EVENT-PRICED' ? '— options EXPENSIVE, a move is priced in; historically realised vol then RISES (+12 pp / 20 d)' : g.vrp_state === 'COMPLACENT' ? '— stock moved far MORE than options price in; historically vol then CALMS (−10 pp / 20 d)' : '— normal range (0.65-1.35), no signal'}`
    : ''
  const vrpMark = g.vrp_state === 'EVENT-PRICED' ? <span className="text-amber-300" style={{ fontSize: 9 }}>⚖️</span>
                : g.vrp_state === 'COMPLACENT' ? <span className="text-violet-300" style={{ fontSize: 9 }}>⚖️</span> : null
  return (
    <span className="font-mono text-[10px] whitespace-nowrap"
      title={`GEX ${g.regime}-γ · lean ${lean} (${g.lean_score}) · ATM IV ${g.atm_iv ?? '—'}% · max-pain ${g.max_pain ?? '—'} · put/call wall ${g.put_wall ?? '—'}/${g.call_wall ?? '—'}${g.near ? ' · hugging ' + g.near : ''}${vrpTxt} — LOCATION bias, unvalidated`}>
      <span title={neg ? 'negative gamma — dealers amplify (trend/volatile)' : 'positive gamma — dealers dampen (range/pin)'}>{neg ? '⚡' : '🛡'}</span>
      <b className={arrowCls}>{arrow}</b>
      <span className="text-md-on-surface-var/60"> {g.atm_iv != null ? Math.round(g.atm_iv) : ''}</span>
      {vrpMark}
    </span>
  )
}

// ⚖️ VRP cell — IV ÷ ATR-realized vol from the same lazy gexStore (2026-07-26).
// Descriptive + forward-only (no IV history) — a dissonance gauge, not a signal.
function VrpScanCell({ ticker }) {
  const [, force] = useReducer(x => x + 1, 0)
  useEffect(() => { requestGex(ticker); return subscribeGex(force) }, [ticker])
  const g = getGex(ticker)
  if (g === undefined || g === null) return <span className="text-gray-700">·</span>
  if (!g.available || g.vrp == null) return <span className="text-gray-800" title="no options / IV">–</span>
  const cls = g.vrp_state === 'EVENT-PRICED' ? 'text-amber-300 font-bold'
            : g.vrp_state === 'COMPLACENT' ? 'text-violet-300 font-bold'
            : 'text-md-on-surface-var/60'
  return (
    <span className={`font-mono text-[10px] ${cls}`}
      title={`⚖️ VRP ${g.vrp} — IV ${g.atm_iv}% vs ATR-realized ${g.rv_atr}% · ${g.vrp_state === 'EVENT-PRICED' ? 'EVENT-PRICED (≥1.35): options expensive, a move is priced in (earnings/news) — historically realised vol then rises (+12 pp / 20 d); not a veto' : g.vrp_state === 'COMPLACENT' ? 'COMPLACENT (≤0.65): the stock moved far more than options price in — historically vol then calms (−10 pp / 20 d); no direction signal' : 'balanced'} — descriptive, forward-only`}>
      {g.vrp.toFixed(2)}
    </span>
  )
}

// ── Colour helpers (shared) ───────────────────────────────────────────────────
const TZ_STRONG = new Set(['T4','T6','T1G','T2G'])
const TZ_BEAR   = new Set(['Z4','Z6','Z1G','Z2G','Z1','Z2','Z3','Z5','Z7','Z9','Z10','Z11','Z12'])


// ── measured ZONE colours (2026-08-01) ──────────────────────────────────────────────
// Each ranker pays only inside ITS OWN zone (band shapes on 3.9M bars, ladder path-sim
// validated — hits>=4: +2.14/6-6yr). Colour = where the value sits relative to that zone:
//   green  = inside the paying zone          gray = below it (nothing measured there)
//   orange = slightly past it (weakens)      red  = deep past it (measured NEGATIVE)
// The old "higher = brighter" colouring painted the survivorship trap as best.
function zoneCls(v, z) {
  if (v == null || v === '') return 'text-gray-700'
  if (v >= z.g[0] && v <= z.g[1]) return 'text-emerald-300 font-semibold'
  if (z.r && v >= z.r) return 'text-red-400'
  if (z.o && v > z.o[0] && v <= z.o[1]) return 'text-orange-300'
  return 'text-md-on-surface-var/50'
}
const ZONES = {
  ultra: { g: [9, 22],  o: [22, 26], r: null },  // >26 is sub-zone but measured mildly + → gray
  uv3:   { g: [25, 1e9], o: null,    r: null },  // genuinely monotone: no "too much" exists
  buy:   { g: [39, 57], o: [57, 66], r: 66 },
  v2:    { g: [11, 13], o: [13, 18], r: 18 },    // 25-44 measured −1.23: deep red territory
  v3:    { g: [4, 5],   o: [5, 15],  r: 15 },
  turbo: { g: [9, 15],  o: [15, 25], r: 25 },
}

function scoreColor(s) {
  if (s >= 65) return 'text-lime-300 font-bold'
  if (s >= 50) return 'text-yellow-300 font-semibold'
  if (s >= 35) return 'text-blue-300'
  if (s >= 20) return 'text-md-on-surface'
  return 'text-md-on-surface-var/70'
}

function ultraScoreCls(s) {
  if (s == null) return 'text-gray-700'
  if (s >= 90) return 'text-emerald-200 font-extrabold'
  if (s >= 80) return 'text-emerald-300 font-bold'
  if (s >= 65) return 'text-teal-300 font-semibold'
  if (s >= 50) return 'text-yellow-200/90'
  return 'text-md-on-surface-var'
}

function ultraBandV2Label(s, fallback) {
  if (s == null) return fallback || ''
  if (s >= 90) return 'A+'
  if (s >= 80) return 'A'
  if (s >= 65) return 'B'
  if (s >= 50) return 'C'
  return 'D'
}

function betaZoneCls(zone) {
  switch (zone) {
    case 'ELITE':       return 'text-amber-200 font-bold'
    case 'OPTIMAL':     return 'text-emerald-300 font-bold'
    case 'BUY':         return 'text-blue-300 font-semibold'
    case 'WATCH':       return 'text-violet-300'
    case 'BUILDING':    return 'text-yellow-400'
    case 'EXTENDED':    return 'text-amber-400'
    case 'SHORT_WATCH': return 'text-red-400'
    default:            return 'text-md-on-surface-var/70'
  }
}

function gogTierCls(tier) {
  if (!tier) return ''
  if (tier.endsWith('P')) return 'bg-green-800 text-green-100 ring-1 ring-green-400 font-bold'
  if (tier.endsWith('L')) return 'bg-emerald-800 text-emerald-100 ring-1 ring-emerald-400'
  if (tier.endsWith('C')) return 'bg-teal-800 text-teal-100 ring-1 ring-teal-400'
  return 'bg-fuchsia-800 text-fuchsia-100 ring-1 ring-fuchsia-400'
}

function ctxTokCls(tok) {
  if (tok === 'LDP' || tok === 'LRP') return 'bg-green-900 text-green-200 font-semibold'
  if (tok === 'LDC' || tok === 'LRC') return 'bg-teal-900 text-teal-200'
  if (tok === 'LDS' || tok === 'LD')  return 'bg-cyan-900 text-cyan-300'
  if (tok === 'BCT')                  return 'bg-blue-900 text-blue-200 font-semibold'
  if (tok === 'SQB')                  return 'bg-blue-900 text-blue-300'
  return 'bg-md-surface-high text-md-on-surface-var'
}

const CTX_PRIO = [
  ['ctx_ldp','LDP'],['ctx_lrp','LRP'],
  ['ctx_ldc','LDC'],['ctx_lrc','LRC'],
  ['ctx_lds','LDS'],['ctx_ld','LD'],
  ['ctx_bct','BCT'],['ctx_sqb','SQB'],
  ['ctx_wrc','WRC'],['ctx_f8c','F8C'],['ctx_svs','SVS'],
]
function ctxTokens(r) {
  return CTX_PRIO.filter(([k]) => r[k]).map(([, t]) => t)
}

function scoreCls(n) {
  if (n >= 120) return 'text-yellow-300 font-bold'
  if (n >= 100) return 'text-lime-300 font-bold'
  if (n >= 80)  return 'text-green-300 font-semibold'
  if (n >= 60)  return 'text-teal-300'
  return 'text-md-on-surface-var'
}

// 🎲 score-hits — backend key → short label for the cell tooltip (see compute_score_hits)
const _HIT_LABEL = {
  ultra_score_v3: 'UV3', ultra_score: 'ULTRA', buy_score: 'BUY',
  prebreak_v2: 'V2', prebreak_v3: 'V3', conf_n: 'CONF-n',
}

const fmt = (v, d = 2) => v == null ? '—' : Number(v).toFixed(d)

// ── Row left-border by profile category ──────────────────────────────────────
function profileBorderCls(cat) {
  switch (cat) {
    case 'SWEET_SPOT':  return 'border-l-2 border-l-emerald-500'
    case 'WATCH':       return 'border-l-2 border-l-yellow-500'
    case 'SHORT_WATCH': return 'border-l-2 border-l-red-500'
    case 'BUILDING':    return 'border-l-2 border-l-blue-500'
    default:            return 'border-l-2 border-l-transparent'
  }
}

// ── T/Z cell chip — delegates to the shared SignalChip so colors match Superchart
function TZChip({ label }) {
  return <SharedSignalChip signal={label} size="sm" />
}

// ── StatusChip for profile category ──────────────────────────────────────────
function StatusChip({ cat }) {
  const cfgMap = {
    SWEET_SPOT:  'bg-emerald-900/50 text-emerald-300 text-[10px] px-1 py-0.5 rounded',
    WATCH:       'bg-yellow-900/50 text-yellow-300 text-[10px] px-1 py-0.5 rounded',
    BUILDING:    'bg-blue-900/40 text-blue-300 text-[10px] px-1 py-0.5 rounded',
    SHORT_WATCH: 'bg-red-900/40 text-red-400 text-[10px] px-1 py-0.5 rounded',
  }
  const cls = cfgMap[cat] || 'bg-md-surface-high text-md-on-surface-var text-[10px] px-1 py-0.5 rounded'
  const short = { SWEET_SPOT: 'SWEET', WATCH: 'WATCH', BUILDING: 'BUILD', SHORT_WATCH: 'SHORT' }
  return <span className={cls}>{short[cat] || cat}</span>
}

// ── Collect all active signals for a row in priority order ───────────────────
// type: 'bull' | 'bear' | 'info'
export function collectSignals(r) {
  const sigs = []
  const bull = (label, priority) => sigs.push({ label, priority, type: 'bull' })
  const bear = (label, priority) => sigs.push({ label, priority, type: 'bear' })
  const info = (label, priority) => sigs.push({ label, priority, type: 'info' })

  // VABS / Vol
  if (r.vol_spike_20x) info('V×20', 10)
  else if (r.vol_spike_10x) info('V×10', 9)
  else if (r.vol_spike_5x)  info('V×5', 8)
  if (r.best_sig)   bull('BEST★', 10)
  if (r.strong_sig && !r.best_sig) bull('STR', 7)
  if (r.vbo_up)     bull('VBO↑', 7)
  if (r.abs_sig)    bull('ABS', 6)
  if (r.load_sig)   bull('LD', 5)
  if (r.climb_sig)  bull('CLB', 5)

  // Delta
  if (r.d_spring)      bull('dSPR', 9)
  if (r.d_blast_bull)  bull('ΔΔ↑', 8)
  else if (r.d_surge_bull) bull('Δ↑', 7)
  if (r.d_strong_bull) bull('B/S↑', 6)
  if (r.d_absorb_bull) bull('Ab↑', 5)

  // Combo
  if (r.rocket)    bull('🚀', 10)
  if (r.buy_2809)  bull('BUY', 8)
  if (r.para_plus) bull('PARA+', 9)
  else if (r.para_start) bull('PARA', 8)
  if (r.smx)       info('SMX', 7)
  if (r.akan_sig)  info('A', 7)
  if (r.smx_sig)   info('SM', 7)
  if (r.nnn_sig)   info('N', 7)
  if (r.mx_sig)    info('MX', 7)
  if (r.gog_sig)   bull('GOG', 7)
  if (r.rs_strong) bull('RS+', 7)
  else if (r.rs)   bull('RS', 6)
  if (r.fly_abcd)  bull('ABCD', 8)
  if (r.sig_l88)   bull('L88', 6)

  // TZ transitions
  if (r.tz_bull_flip) bull('TZ→3', 8)
  else if (r.tz_attempt) bull('TZ→2', 7)

  // Wyckoff
  if (r.ns) info('NS', 6)
  if (r.sq) info('SQ', 5)

  // L-signals
  if (r.fri34) bull('FRI34', 7)
  else if (r.fri43) bull('FRI43', 7)
  if (r.l34 && !r.fri34) bull('L34', 6)
  if (r.be_up) bull('BE↑', 6)

  // Breakout
  if (r.best_long)  bull('BEST↑', 9)
  else if (r.fbo_bull) bull('FBO↑', 7)
  if (r.x2g_wick) bull('X2G', 8)

  // PREUP
  if (r.preup66)      bull('P66', 6)
  else if (r.preup55) bull('P55', 5)
  else if (r.preup89) bull('P89', 5)
  else if (r.preup3)  bull('P3', 4)

  // B signals (B1–B11) intentionally NOT shown — retired from display per user.
  // Still computed in the backend (feeds CA/CD/CW combos), just never rendered.

  // G signals
  for (const k of ['g1','g2','g4','g6','g11']) {
    if (r[k]) { bull(k.toUpperCase(), 4); break }
  }

  // 260523 — AD / WYC / PREBREAK / Pullback events
  // High-conviction reversal markers first.
  if (r.ad_cluster) bull('AD-CLU', 9)
  else if (r.ad_fresh) bull('AD-FR', 8)
  if (r.wyc_spring) bull('SPRING', 9)
  if (r.wyc_sos)    bull('SOS', 8)
  // Wyckoff macro phase context (only emit non-NEUTRAL)
  const wyp = r.wyc_phase
  if (wyp && wyp !== 'NEUTRAL') {
    if (wyp === 'MARKUP')      bull('MARKUP', 6)
    else if (wyp === 'MKDN')   bear('MKDN', 6)
    else if (wyp === 'ACC_TR') info('ACC_TR', 5)
    else if (wyp === 'DIST_TR')info('DIST_TR', 5)
    else if (wyp === 'UTAD')   bear('UTAD', 7)
  }
  if (r.wyc_in_tr) info('InTR', 4)
  if (r.wyc_sow)   bear('SOW', 6)
  // PREBREAK score tier
  if (r.prebreak_prime)      bull('PRIME★', 9)
  else if (r.prebreak_ready) bull('READY', 7)
  else if (r.prebreak_watch) bull('WATCH', 5)
  // Pullback-miner per-bar events
  if (r.pb_lvbo)         bull('LVBO', 7)
  if (r.pb_wvf_confirm)  bull('WVF', 6)
  // W-PH flipped bull→bear 2026-08-01: measured as the WORST signal of the entire 46-chip
  // league — median −7.90, win 37.3, pf 0.84, 3/6 years (n=3,189, path-sim $21-377). It was
  // rendered green with priority 6, i.e. actively inviting. Kept visible as a warning.
  if (r.pb_stop_cause)   bear('W-PH', 6)
  if (r.pb_macro_penalty) bear('PEN', 4)
  // Swing classification (HL/LL/HH/LH)
  const st = r.swing_type
  if (st === 'HL') bull('HL', 5)
  else if (st === 'LL') bull('LL', 4)
  else if (st === 'HH') info('HH', 4)
  else if (st === 'LH') bear('LH', 5)

  // ★ L-BAL agreement marks (15m L-label balance vs the daily candle; Ultra DB scan only, from
  // _enrich_lbal). BOTH counting modes, suffixed V / a: measured over 3.65 M sessions they differ
  // on 55.0 % of the marks and invert outright on 13.0 %, so showing "whichever the switch is on"
  // hid a contradictory reading most of the time. DESCRIPTIVE — the research family closed
  // 16/16 NULL — so these stay neutral `info` badges at the lowest priority, never bull/bear.
  for (const m of String(r.lbal_marks || '').split(' ')) if (m) info(m + 'V', 1)
  for (const m of String(r.lbal_all_marks || '').split(' ')) if (m) info(m + 'a', 1)
  // L-VX — the daily L34 / L46 graded V · VL · VH · VX (Ultra DB scan only, from _enrich_lvx). Shown
  // from tier V upward; the plain daily label is already the L34 badge above. Descriptive only.
  if (r.lvx_label && r.lvx_tier >= 1) info(r.lvx_label, 2)
  // OVD daily-map tokens (OB/RC/CD/HO ·30/·60 · NM?) — descriptive, one badge per token
  if (r.ovdmap_tokens) for (const t of String(r.ovdmap_tokens).split(' ')) if (t) info(t, 2)
  // VOL7 — the M·σ level pair when the MR level is M5/M6 (the script's B/VB, not the WLNBB bucket),
  // plus its marks (Σ+/MR+, ▲▼◆ jumps, VB2, SHIFT). Descriptive only.
  if (r.vol7_mr >= 5 && r.vol7_label) info(r.vol7_label, 2)
  if (r.vol7_marks) for (const t of String(r.vol7_marks).split(' ')) if (t) info(t, 2)
  // SHAPE × CONTEXT — the body-nest shape label (Ultra DB scan only, from _enrich_shapectx).
  // DESCRIPTIVE: four sealed families, k = 21, 0 BUILD, so the shape itself is a neutral `info`
  // badge. The two VETOes are the exception — they are the only cells with measured evidence, and
  // both say "do not buy", so they render bear. 🎯 / 🔁 are deliberately NOT badged here: the
  // measurement had them MONOTONICALLY WORSE, and a badge would read as a strength mark.
  if (r.shape_label) info(r.shape_label, 2)
  if (r.shape_lstup_veto) bear('⛔LST↑', 6)
  if (r.shape_veto) bear('⛔KNF', 6)

  sigs.sort((a, b) => b.priority - a.priority)
  return sigs
}

// ── Small neutral badge (used outside Signals column) ─────────────────────────
function SmallBadge({ label, cls = '' }) {
  return (
    <span className={`text-[10px] px-1 py-0.5 rounded bg-md-surface-high text-md-on-surface-var ${cls}`}>
      {label}
    </span>
  )
}

// ── StarBtn ───────────────────────────────────────────────────────────────────
function StarBtn({ ticker, tf, onToggle }) {
  const [saved, setSaved] = useState(() => pwlHas(ticker, tf))
  return (
    <button
      title={saved ? 'Remove from watchlist' : 'Save to watchlist'}
      className={`text-sm transition-colors ${saved ? 'text-yellow-400' : 'text-gray-700 hover:text-yellow-400'}`}
      onClick={e => {
        e.stopPropagation()
        onToggle?.()
        setSaved(s => !s)
      }}>
      ★
    </button>
  )
}

// ── Row expansion detail panel ────────────────────────────────────────────────
function ExpandedRow({ r, colSpan }) {
  const allSigs = collectSignals(r)
  const ctx = ctxTokens(r)

  return (
    <tr className="bg-md-surface-con/80 border-b border-white/[0.06]">
      <td colSpan={colSpan} className="px-4 py-3">
        <div className="grid grid-cols-2 gap-4 text-[11px] md:grid-cols-3 lg:grid-cols-4">

          {/* All signals */}
          <div>
            <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">All Signals</div>
            <SignalChipList signals={allSigs.map(s => s.label)} mode="table" />
          </div>

          {/* GOG / Context */}
          {(r.gog_tier || ctx.length > 0 || (r.signal_score ?? 0) > 0) && (
            <div>
              <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">GOG / Context</div>
              <div className="flex flex-wrap gap-0.5">
                {r.gog_tier && (
                  <span className={`text-[10px] px-1.5 py-0.5 rounded ${gogTierCls(r.gog_tier)}`}>{r.gog_tier}</span>
                )}
                {ctx.map(tok => (
                  <span key={tok} className={`text-[10px] px-1 py-0.5 rounded ${ctxTokCls(tok)}`}>{tok}</span>
                ))}
                {(r.signal_score ?? 0) > 0 && (
                  <span className={`font-mono text-[10px] ${scoreCls(r.signal_score)}`}>{r.signal_score}</span>
                )}
              </div>
            </div>
          )}

          {/* Score breakdown */}
          <div>
            <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">Score Breakdown</div>
            <div className="space-y-0.5 text-md-on-surface-var">
              {r.turbo_score != null && (
                <div>Turbo: <span className={scoreColor(r.turbo_score)}>{fmt(r.turbo_score, 1)}</span></div>
              )}
              {SHOW_OLD_SCORES && r.ultra_score != null && (
                <div>Ultra: <span className={ultraScoreCls(r.ultra_score)}>{r.ultra_score}</span>
                  {' '}<span className="text-md-on-surface-var/60 text-[9px]">
                    {r.ultra_score_band_v2 || ultraBandV2Label(r.ultra_score, r.ultra_score_band) || ''}
                  </span>
                </div>
              )}
              {r.beta_score > 0 && (
                <div>Beta: <span className={betaZoneCls(r.beta_zone)}>{r.beta_score} {r.beta_zone}</span></div>
              )}
              {r.rtb_phase && r.rtb_phase !== '0' && (
                <div>RTB: Phase {r.rtb_phase} · {(r.rtb_total ?? 0).toFixed(0)}</div>
              )}
              {r.profile_score != null && (
                <div>Profile: {r.profile_score} {r.profile_category || ''}</div>
              )}
            </div>
          </div>

          {/* EMA levels */}
          <div>
            <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">EMA Levels</div>
            <div className="space-y-0.5 font-mono text-md-on-surface-var">
              {r.ema20  > 0 && <div>EMA20: ${fmt(r.ema20)}</div>}
              {r.ema50  > 0 && <div>EMA50: ${fmt(r.ema50)}</div>}
              {r.ema89  > 0 && <div>EMA89: ${fmt(r.ema89)}</div>}
              {r.ema200 > 0 && <div>EMA200: ${fmt(r.ema200)}</div>}
            </div>
          </div>

          {/* RSI / CCI / Volume */}
          <div>
            <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">Indicators</div>
            <div className="space-y-0.5 font-mono text-md-on-surface-var">
              <div>RSI: <span className={r.rsi <= 35 ? 'text-lime-400' : r.rsi >= 70 ? 'text-red-400' : ''}>{r.rsi != null ? fmt(r.rsi, 0) : '—'}</span></div>
              <div>CCI: <span className={r.cci >= 100 ? 'text-lime-400' : r.cci <= -100 ? 'text-red-400' : ''}>{r.cci != null ? fmt(r.cci, 0) : '—'}</span></div>
              {r.avg_vol > 0 && (
                <div>Vol: {r.avg_vol >= 1_000_000 ? `${(r.avg_vol/1_000_000).toFixed(1)}M`
                  : r.avg_vol >= 1_000 ? `${Math.round(r.avg_vol/1_000)}K`
                  : Math.round(r.avg_vol)}</div>
              )}
            </div>
          </div>

          {/* ABR / ULTRA enrichment (if present) */}
          {r.abr?.category && (
            <div>
              <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">ABR</div>
              <div className="space-y-0.5 text-md-on-surface-var">
                <div>Category: <span className={
                  r.abr.category === 'A'  ? 'text-emerald-300' :
                  r.abr.category === 'B+' ? 'text-cyan-300' :
                  r.abr.category === 'B'  ? 'text-blue-300' :
                  r.abr.category === 'R'  ? 'text-red-400' : ''
                }>{r.abr.category}</span></div>
                {r.abr.med10d_pct  != null && <div>Med10d: {r.abr.med10d_pct}</div>}
                {r.abr.fail10d_pct != null && <div>Fail10d: {r.abr.fail10d_pct}</div>}
                {r.abr.action_hint && <div>Hint: {r.abr.action_hint}</div>}
              </div>
            </div>
          )}

          {/* Pullback */}
          {r.pullback?.evidence_tier && (
            <div>
              <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">Pullback</div>
              <div className="text-md-on-surface-var space-y-0.5">
                <div>{r.pullback.evidence_tier}</div>
                {r.pullback.pattern_key && <div>Key: {r.pullback.pattern_key}</div>}
                {r.pullback.score != null && <div>Score: {r.pullback.score}</div>}
                {r.pullback.median_10d_return != null && <div>Med10d: {r.pullback.median_10d_return}</div>}
              </div>
            </div>
          )}

          {/* Rare Reversal */}
          {r.rare_reversal?.evidence_tier && (
            <div>
              <div className="text-md-on-surface-var/70 mb-1 font-semibold uppercase tracking-wide text-[9px]">Rare Reversal</div>
              <div className="text-md-on-surface-var space-y-0.5">
                <div>{r.rare_reversal.evidence_tier}</div>
                {r.rare_reversal.base4_key && <div>Key: {r.rare_reversal.base4_key}</div>}
                {r.rare_reversal.score != null && <div>Score: {r.rare_reversal.score}</div>}
                {r.rare_reversal.median_10d_return != null && <div>Med10d: {r.rare_reversal.median_10d_return}</div>}
              </div>
            </div>
          )}

        </div>
      </td>
    </tr>
  )
}

// ── Skeleton loading row ───────────────────────────────────────────────────────
function SkeletonRow({ colSpan }) {
  return (
    <tr className="border-b border-white/[0.06] animate-pulse">
      {Array.from({ length: colSpan }).map((_, i) => (
        <td key={i} className="px-2 py-2">
          <div className="h-3 bg-md-surface-high/60 rounded" style={{ width: i === 2 ? '70%' : i === 3 ? '40%' : '60%' }} />
        </td>
      ))}
    </tr>
  )
}

// ─────────────────────────────────────────────────────────────────────────────
// MAIN COMPONENT
// ─────────────────────────────────────────────────────────────────────────────

/**
 * ScannerDataGrid
 *
 * Props:
 *   results        - array of scanner rows (already filtered + sorted by parent)
 *   onSelectTicker - fn(ticker) called when row is clicked
 *   onWatchlistToggle - fn(row) called when star is clicked
 *   localTf        - current timeframe string (for watchlist key)
 *   pickedTickers  - Set of selected ticker strings
 *   onTogglePicked - fn(ticker, e) toggle row checkbox
 *   sortBy         - current sort column key
 *   sortDir        - 'asc' | 'desc'
 *   onSort         - fn(col) toggle sort
 *   isLoading      - bool: show skeleton
 *   error          - string: show error state
 *   effectiveScoreCol - column key to use for score display
 *   universe       - current universe key (for split column)
 *   variant        - 'ultra' | 'turbo' (controls extra columns)
 *   onPickAll      - fn(checked) select/deselect all
 *   allPicked      - bool: header checkbox state
 */
export default function ScannerDataGrid({
  results = [],
  onSelectTicker,
  onWatchlistToggle,
  localTf = '1d',
  pickedTickers = new Set(),
  onTogglePicked,
  sortBy,
  sortDir,
  onSort,
  isLoading = false,
  error = null,
  effectiveScoreCol = 'turbo_score',
  universe = 'sp500',
  variant = 'turbo',
  pmData = {},
  pmSession = null,        // pre | regular | post | closed — post / closed → the PM% column is after-hours (AH%)
  onPickAll,
  allPicked = false,
  handleRowEnter,
  handleRowLeave,
  pinned = false,          // single-row strip (header hidden) shown above the chart
}) {
  // Row click selects the ticker (switches the top chart) — no inline expansion.

  // Number of columns for colSpan calculation
  // ultra adds: ULTRA + UV3 + 🎲 + BUY + EDGE + PM + ⏱ + ⚖️ columns (+8 vs turbo); split adds Split column (+1)
  // 📐 divergence is added for BOTH variants (it sits after T/Z, which turbo also has)
  const baseColCount = (variant === 'ultra' ? 33 + (SHOW_LS ? 1 : 0) : 16) - (SHOW_OLD_SCORES ? 0 : (variant === 'ultra' ? 4 : 3)) + 1 + 1 + 1 + 1 + 1 + (variant === 'ultra' ? 4 : 0)  // +1 🛤 PATH (2026-12-09) · +3 SFX·G/R·L5 (2026-11-01) · ultra 31 = +1 🧩LS (2026-10-23); +1 V4 (2026-09-23), +1 U/DN (2026-10-09), +1 🔄 TURN% (2026-10-11), +1 🔄+ TURN%+, +1 ⚖️ EVIDENCE (2026-10-13)
  const colCount = (universe === 'split' || universe === 'zone') ? baseColCount + 1 : baseColCount

  const [ewK, pickEwK] = useEwK()                 // 〽️ EW 2× / 3× ATR (shared choice)
  const SortTh = ({ col, children, cls = '' }) => (
    <th
      className={`px-2 py-1.5 font-medium cursor-pointer select-none hover:text-white transition-colors whitespace-nowrap ${cls}`}
      onClick={() => onSort?.(col)}>
      {children}{sortBy === col ? (sortDir === 'desc' ? ' ↓' : ' ↑') : ''}
    </th>
  )

  return (
    <div className={pinned ? 'overflow-x-auto' : 'overflow-auto flex-1'}>
      <table className="w-full border-collapse text-xs">
        {!pinned && (
        <thead className="sticky top-0 z-10 bg-md-surface-con text-md-on-surface-var text-left [&>tr>th]:shadow-[0_1px_0_0_rgba(255,255,255,0.07)]">
          <tr>
            {/* Checkbox col */}
            <th className="px-2 py-1.5 w-5 sticky left-0 z-20 bg-md-surface-con">
              <input type="checkbox" className="accent-indigo-500 cursor-pointer"
                title="Select/deselect all visible"
                checked={allPicked}
                onChange={e => onPickAll?.(e.target.checked)} />
            </th>
            {/* Star col */}
            <th className="px-1 py-1.5 w-5 sticky left-[28px] z-20 bg-md-surface-con font-medium text-md-on-surface-var" title="Watchlist">★</th>
            {/* Ticker */}
            <SortTh col="ticker" cls="sticky left-[52px] z-20 bg-md-surface-con min-w-[72px] max-w-[100px]">Ticker</SortTh>
            {/* Score */}
            {SHOW_OLD_SCORES && <SortTh col="turbo_score" cls="text-right min-w-[50px]">Score</SortTh>}
            {/* ULTRA Score — only in ultra variant */}
            {SHOW_OLD_SCORES && variant === 'ultra' && (
              <SortTh col="ultra_score" cls="text-right min-w-[50px]" title="ULTRA Score — independent confluence ranking">ULTRA</SortTh>
            )}
            {/* UV3 — ULTRA Score v3, the reweighted ranker (NOT the PreBreakout V3 column) */}
            {variant === 'ultra' && (
              <SortTh col="ultra_score_v3" cls="text-right min-w-[46px]" title="ULTRA Score v3 (2026-07-18) — reweighted ranker: oversold(RSI) + price-zone($21-89) + earners(BX↑/STR/absorb) + 🏆RS/🎯cluster/🎋TLS. Ranks forward return (Spearman +0.08 vs the old score's −0.00, 6yr path-sim); DEMOTES the overbought/extended names the old ULTRA tops. Own bands A≥60/B≥45/C≥30. Hover a value for reasons.">UV3</SortTh>
            )}
            {/* V4 — per-signal WEIGHTS (user-directed, 2026-09-23): every signal starts at 0
                (src/lib/v4Weights.js) and the user fills weights in incrementally. Placed right
                after the three calibrated scores on purpose — no colour band is the tell that
                nothing here is validated yet, whatever the weights end up being. */}
            {variant === 'ultra' && (
              <SortTh col="v4_score" cls="text-right min-w-[42px]" title="V4 (2026-09-23, user-directed weights) — sum of per-signal points from src/lib/v4Weights.js over every SIG_GROUPS chip that fires TODAY. Most signals are still 0; the user is assigning weights one at a time. UNMEASURED: this is a running total, not a validated ranker. Hover a value to see which signals fired and their current weight.">V4</SortTh>
            )}
            {/* 🎚 row scores A / B / C (2026-11-29, user) — frozen per-row points, backend/row_score.py; sorts by A */}
            {variant === 'ultra' && (
              <SortTh col="row_a" cls="text-center min-w-[64px]" title="🎚 A·B·C — new row scores (2026-11-29): every Superchart row's chips (and 2-4-bar sequences inside a row) carry frozen points −2…+2 from how often the stock itself rose after them in 2004-21; score = sum of row votes. A = price 20 days later, B = −8 % stop, C = +10 % / −7 %. Colour = today's decile (green 10, red 1). 2022-26 (not used for the points, but seen when the v3 set was chosen): A top − bottom decile +2.31 % per 20 days, 5/5 years; B +0.90, C +0.65. Descriptive; the sealed forward test ROW_SCORE_FWD_V1 runs on 2026-12 → 2027-11 (read 2028-01). Not a Brain gate.">🎚A·B·C</SortTh>
            )}
            {/* 🛤 PATH (2026-12-09, user "ki, svetic daamate ultra tableshi") — the LL → HL1 → HL2 path open at the scan date */}
            {variant === 'ultra' && (
              <SortTh col="spath" cls="text-center min-w-[52px]" title="🛤 PATH — the path LL → H1 → HL1 → H2 → HL2 open today (≤ 120 bars after its HL, LL not broken). ✓ / ✗ = leg 1 (LL → H1 ≥ 4 ATR and the pullback to HL1 < 50 %) · leg 2 (H2 > H1 and the pullback to HL2 < 50 %); 1✓ / 1✗ = only the HL1 so far. Number = % of such LLs that held the next 120 bars over 20 years (✓✓ 74 · ✓✗ 64 · ✗✓ 59 · ✗✗ 39 · 1✓ 58 · 1✗ 31); ·Nd = bars since the HL. ↓ (orange) = the HH side, HH → LH1 → LH2: % of such HHs not exceeded for 120 bars (↓✓✓ 74 · ↓✓✗ 55 · ↓✗✓ 58 · ↓✗✗ 32 · ↓1✓ 48 · ↓1✗ 22). Sorts by the LL-side %. Description only — buying the HL / pullback did not beat a placebo.">🛤</SortTh>
            )}
              {variant === 'ultra' && (
                <SortTh col="ew" cls="text-center min-w-[64px]" title="〽️ EW — automatic Elliott count at the last bar (causal 2×ATR zigzag; Superchart 〽️ EW row). Top = 1D, bottom = 1W. ↑ / ↓ = up / down count, 1-5 = impulse wave, A-B-C = correction; then the likely next swing: HH / HL / LH / LL with its 2004-21 frequency (✓ = already decided, ? = no Elliott rule for this wave). Sorts ↑ counts first. Description only — one possible count, not an entry or exit."><span title="〽️ EW — automatic Elliott count at the last bar (Superchart 〽️ EW row). Top = 1D, bottom = 1W; ↑/↓ count, 1-5 impulse, A-B-C correction, then the likely next swing with its 2004-21 frequency (✓ decided, ? no Elliott rule). Description only.">〽️</span><button onClick={e => { e.stopPropagation(); pickEwK(nextEwK(ewK)) }} className="ml-1 px-1 rounded bg-white/10 text-[9px] font-mono hover:text-white" title="zigzag size: click to switch 2×ATR → 3×ATR → A (auto: the largest of 2/3/5×ATR whose count is past wave 2) — same choice as the Superchart row and chart">{ewKLabel(ewK)}</button></SortTh>
              )}
            {/* 🎲 — score AGREEMENT: how many rankers sit in their own measured good zone */}
            {variant === 'ultra' && (
              <SortTh col="score_hits" cls="text-center min-w-[40px]" title="🎲 SCORE-HITS (2026-07-27) — how many of our 6 rankers sit in THEIR OWN measured good zone (UV3-core >25 · ULTRA 9-22 · BUY 39-57 · V2 11-13 · V3 4-5 · CONF-n ≥5). UV3-core = UV3 without the 🏆RS/🎯cluster/🎋TLS/💥vol axes — the value the zone was derived on (SCORE_AUDIT_V1, 2026-09-07: with the axes the zone fired on 52% of rows instead of 6% and the served hits≥4 tier did not hold in 2025-26). Note these are NOT 'high is good': ULTRA and BUY are inverted-U, and high V2 is the single worst cell in the system (med −3.80). Each component alone is near-worthless — the AGREEMENT is the edge. Full 6yr path-sim: hits 0→5 = −1.06 · −0.67 · +0.00 · +1.05 · +2.12 · +3.79 (monotone); hits≥4 = 6/6yr with BOTH bear years positive. Zones picked on 2021-23 only and the ladder HELD out-of-sample on 2024-26 (+0.43 → +3.54, pf 2.28). hits=5 is rare (~400/yr universe-wide) — that rarity is the point.">🎲</SortTh>
            )}
            {/* BUY — validated zone buy-flags */}
            {variant === 'ultra' && (
              <SortTh col="buy_flag" cls="text-center min-w-[44px]" title="Validated BUY flag (6yr path-sim). 🟢REV = bounce off oversold (min-5 RSI<38, RSI 30-55, up bar) + LOW beta ≤13 → +1.04%/win44/PF1.15/+8.4σ/4-6yr. 🔵BRK = RSI crosses 50 up + up bar + LOW turbo ≤28 → +0.57%/+2.1σ (weaker). Both long-only (lose in bear years). Sort to group the fires.">BUY</SortTh>
            )}
            {/* EDGE — validated Edge-board setup fires (last 5 bars) */}
            {variant === 'ultra' && (<>
              <SortTh col="edge_n" cls="text-center min-w-[52px]" title="✅ EDGE fires — validated Edge-board setups on the last 5 bars, from the SAME edge_replay masks the backtest uses. Plain code (G3, QZC, 🎯3…) = fired TODAY; 'G3·2d' = 2 bars ago. Sorts by today's fire count.">EDGE</SortTh>
              <SortTh col="rank_pct" cls="text-center min-w-[40px]" title="🏅 RANK (RANK_V1, 2026-09-07) — percentile of today's edge fires by the expected edge of the RANK_V1 state table (100 = highest). DESCRIPTIVE ONLY — it does not rank: the sealed B read (2026-11-19, unseen window 08-05…08-24, 6,895 ticker-days) came out INVERTED — Spearman −0.07, 0/14 days positive, top decile −4.5 pp vs the pool; RANK_POOL_V1: nothing ranks inside the pool. Do not use it to choose between fires. Hover: expected edge (pp vs the day's median), driving family, fires that day.">🏅</SortTh>
              <SortTh col="seq" cls="text-center min-w-[46px]" title="🧬 frozen-OOS 2-4-bar robust sequence completed TODAY (tier OOS✓ · OOS win≥55% · ps_med>0; bright ≥60; mined 2021-23, verified 2024-26). Number = OOS win%. 🏆 = DSR≥0.6 selection-proof. Sort: ⤴/🎲/🧬 by win% first, then empty, ⤵ suppressors last (lowest up% at the very bottom).">SEQ</SortTh>
              <SortTh col="conf_score" cls="text-center min-w-[46px]" title="CONF — all-vs-all confluence score: 889 dual-gate-qualified signal pairs on the LATEST bar (85 lookahead PP+RTV cells dropped 2026-10-11; bands ≥10 / ≤−17 keep the old top/bottom shares). Original ladder D9 +4.01 / D0 −3.04 was in-sample; CONF_OOS_V1: the bottom tail (VETO) holds out of sample, the top tail does not. Hover a value for the driving cells.">CONF</SortTh>
              <SortTh col="gex" cls="text-center min-w-[52px]" title="💠 GEX — options dealer context (liquid names only; lazy-loaded). ⚡=negative gamma (dealers amplify = trend/volatile) · 🛡=positive gamma (dampen = range/pin). Arrow = LOCATION lean from max-pain + walls (↑ support/put-wall · ↓ resistance/call-wall/below-max-pain · → flat). Number = ATM IV%. SORT groups by lean_score (↑ up-lean first desc); sorting fetches GEX for all shown rows. UNVALIDATED context, not a buy signal.">💠GEX</SortTh>
              <SortTh col="anat" cls="text-center min-w-[48px]" title="▽△ Bottom-Anatomy (nested 1D→1H→15m) — LATEST bar. 🔻 = structural bottom (held/tested floor + multi-TF Z-absorption + intraday reversal; 1.37× lift / 76% recall vs random swing-lows). 🔻💪 = + RS-intact = the durable/tradeable subset (path-sim +). 🔺 = continuation/markup. Number = anatomy score /8. A DETECTOR, not a trade signal (necessary-not-sufficient). Sort groups 🔻💪 → 🔻 → 🔺.">▽△</SortTh>
              {SHOW_LS && <SortTh col="ls" cls="text-center min-w-[40px]" title="🧩 LS — layer score (2026-10-23): ONE frozen LightGBM over every display layer — physics ⚛ + VOL7 + UDN★V + L-VX + OVD + T/Z/L (incl. the 2 previous bars) — predicting the ATR-matched book-exit return. Cell = today's PERCENTILE among liquid ($8+, $3M/day) names (100 = best). Trained on 2021-10..2023-12 ONLY (2026-10-23: a model trained to 2026-07 inverted out of sample, −3.2 pp). Out of sample 2024-01..2026-07 this model's top-minus-bottom quintile was +1.56 pp (2024 +1.1 · 2025 +2.7 · 2026 +0.4); most of it is AVOIDING the bottom quintile (−1.06), the top is only mildly better. A RANKING AID, not a buy signal. Forward test LAYER_SCORE_FWD_V2 reads ≥ 2027-04-01. Blank = illiquid or not scored.">🧩LS</SortTh>}
              <SortTh col="lsg" cls="text-center min-w-[40px]" title="🧩 LSG — the user's own picked signals in ONE model (2026-10-23): ATR rank · price · RSI · UDN★V ★/★★/★★★/○○○ · VOL7 M·σ level, Σ+/MR+, ▲▼◆ · L34VX/L46VX · OVD OB/RC/NM? · physics transitions (R·regime, E, K, M, S) + AD ★ + gG + UTAD/SPRING · T/Z/L. Cell = today's PERCENTILE among liquid ($8+, $3M/day) names (100 = best). Trained on 2021-10..2023-12 only. Out of sample 2024-01..2026-07 top-minus-bottom quintile +1.72 pp (2024 +1.5 · 2025 +2.9 · 2026 +0.2) — selection-inflated, the signal list was picked after seeing it; the bottom quintile (−1.0) is the strongest part. A RANKING AID, not a buy signal. Forward test LSG_FWD_V1 reads ≥ 2027-04-01.">🧩LSG</SortTh>
              <SortTh col="atr_pct" cls="text-center min-w-[50px]" title="⏱ ATR time-to-target forecast (OOS-calibrated, TRAIN 2021-23 ≈ TEST 2024-26): typical (median) days for THIS stock to move +10%, given its current ATR% (stored bars.atr_14, nightly-enriched). Cell = 'days · hit%' (hit = % that reach +10% within 90 bars). Hover shows −10% stop-timing too. days ≈ (10/ATR%)^0.67 — pure volatility law. TIMING/expectation context, NOT a buy signal (targets hit at ~base-rate; the edge lives in downside). Sort (desc) = fastest movers first.">⏱+10%</SortTh>
              <SortTh col="vrp" cls="text-center min-w-[46px]" title="⚖️ VRP — options implied vol (ATM IV) ÷ ATR-realized vol. Calibrated on the live cross-section of 40 liquid names (p25 0.77 · MEDIAN 0.81 · p75 1.31) — note ATR is range-based so 'fair' sits near 0.8, not 1.0. ≥1.35 EVENT-PRICED (amber): options expensive, a move is already priced in (earnings/news); if nothing happens IV deflates. ≤0.65 COMPLACENT (violet): the stock moved far MORE than options price in. In between = the normal state. VRP_HIST_V1 (2024-11..2026-07, 480 names, IV rebuilt from EOD option prices): realised vol moves TOWARD implied — after COMPLACENT it CONTRACTS (−10 pp over 20 d vs balanced), after EVENT-PRICED it EXPANDS (+12 pp); no reliable direction signal (COMPLACENT −0.50 weak, EVENT +0.63 not a veto). Lazy-loaded with 💠GEX (liquid names only); sorting fetches all shown rows — desc = most EVENT-PRICED first, asc = most COMPLACENT first. DESCRIPTIVE + forward-only (no IV history; accumulating in gex_edge_log) — NOT a validated signal.">⚖️VRP</SortTh>
            </>)}
            {/* BETA */}
            <SortTh col="beta_score" cls="text-center min-w-[60px]" title="BETA Score — non-linear quality rank">BETA</SortTh>
            {/* V2 — PreBreakout v2 (data-derived, OOS-validated) */}
            {SHOW_OLD_SCORES && <SortTh col="prebreak_v2" cls="text-center min-w-[52px]" title="PreBreakout v2 — data-derived, OOS-validated breakout-probability. BUY=sweet spot, HOT=overbought/lottery, WATCH=avoid">V2</SortTh>}
            {/* V3 — simple additive pre-breakout cluster (0..50, heuristic) */}
            {SHOW_OLD_SCORES && <SortTh col="prebreak_v3" cls="text-center min-w-[44px]" title="PreBreakout v3 — additive signal cluster 0..50 (FLY/ULT/ABS+BC/SVS/CONSO/PhaseD/WICK/LOAD/SQ). Hover a value for the reasons. Heuristic, not OOS-validated.">V3</SortTh>}
            {/* RTB */}
            <SortTh col="rtb_total" cls="text-center min-w-[40px]">RTB</SortTh>
            {/* T/Z */}
            <SortTh col="tz_sig" cls="text-center min-w-[44px]">T/Z</SortTh>
            {/* SFX · G/R · L5 — the Studio exact-bar codes, same as the Superchart rows (user 2026-11-01) */}
            {variant === 'ultra' && <>
              <SortTh col="tz_wlnbb_full_suffix" cls="text-center min-w-[40px]" title="SFX — the latest bar's full suffix code (Studio 'suffix' slot, Superchart SFX row). Candle descriptor, not a measured signal.">SFX</SortTh>
              <SortTh col="tz_wlnbb_bar_gap_range" cls="text-center min-w-[44px]" title="G/R — gap/range code of the latest bar (Studio 'gap/rng' slot, Superchart G/R row): gap class G1-G3 from the previous close, then the range class. Candle descriptor, not a measured signal.">G/R</SortTh>
              <SortTh col="tz_wlnbb_bar_line5" cls="text-center min-w-[60px]" title="L5 — the TZ script's 5th label line on the latest bar (Studio 'l5' slot, Superchart L5 row). Candle descriptor, not a measured signal.">L5</SortTh>
            </>}
            {/* 🔄 TURN% — chance the latest bar is a 3-bar pivot (TURN_PCT_V1, 2026-10-11) */}
            <SortTh col="turn_pct" cls="text-center min-w-[40px]" title="🔄 TURN% — შანსი, რომ დღევანდელი ბარი შემობრუნების წერტილია (3-ბარიანი პივოტი, ძირი ან მწვერვალი). ადგილმდებარეობა × 15m მდგომარეობა; შემოწმებული 2024-26-ზე (ზედა 10% → 47% vs საშუალო 20%). მიმართულებას არ ამბობს.">🔄</SortTh>
            {/* 🔄+ TURN%+ — TURN% + bar anatomy + RSI/CCI + 1H/4H (TURN_BOOST_V1, 2026-10-11) */}
            <SortTh col="turn_plus" cls="text-center min-w-[40px]" title="🔄+ TURN%+ — იგივე შემობრუნების შანსი, დაზუსტებული თვითონ ბარით: სად დაიხურა დიაპაზონში (ახალი მაქსიმუმი სუსტი დახურვით = მწვერვალი, ახალი მინიმუმი ძლიერი დახურვით = ძირი), ზომა ATR-თან, გეპი, ჩრდილები + RSI/CCI + 1H/4H მდგომარეობა დახურვისას. შემოწმებული 2024-26-ზე: ზედა 10% → 58.7% (🔄-ს 46.9%), ქვედა 10% → 3.8%. მიმართულებას არ ამბობს.">🔄+</SortTh>
            {/* ⚖️ EVIDENCE — agreeing validated axes (BOTTOM_EVIDENCE_V1, 2026-10-13) */}
            <SortTh col="ev_n" cls="text-center min-w-[36px]" title="⚖️ EVIDENCE — რამდენი დამოუკიდებელი, ცალკე ვალიდირებული ღერძი ეთანხმება ბოლო ბარს (0-8): E edge · C CONF>0 · A ▽△ 🔻💪 · M 4H∧1H echo · T 🔄+ ≥50 · V მოცულობა ≥2× · S spring · Q EMA200+RS. 482k ახალი-მინიმუმის/retest ბარზე (2024-26, ერთხელ წაკითხული): 0 ღერძი → 6 % ფსკერი, 5+ → 25 %; ×1.26 სანთლის ფიქსაციით, 5/5 წელი; ცალკე თითო მხოლოდ ×1.01-1.09. ცნობა და ვეტო (0-1 = ფული იკარგება), არა ალფა, არა მიმართულება. სკრინერში ბოლო ბარით ითვლება (edge 2 ბარამდე), ამიტომ Superchart-ზე ოდნავ მეტი შეიძლება იყოს.">⚖️</SortTh>
            {/* U/DN — EMA cross × EMA stack (ema_ub.py, 2026-10-09) */}
            <SortTh col="u_sig" cls="text-center min-w-[44px]" title="U1–U9 / DN1–DN9 — სხეულმა EMA გადაჭრა (1 = EMA9+20 · 2 = EMA50 · 3 = EMA89/200 ფარგლებში), დახარისხებული EMA-წყობით. U: 1-3 ტრენდი ქვემოთ · 4-6 ზემოთ, მთლიანი · 7-9 ზემოთ, უკუსვლაში. DN: 1-3 ტრენდი ზემოთ · 4-6 ქვემოთ, მთლიანი · 7-9 ქვემოთ, ასხლეტაში. მეტი ციფრი = ამ მიმართულების უფრო ძლიერი კონტექსტი.">U/DN</SortTh>
            {/* 📐 divergence × RS — Ultra has no L column (L lives in the Signals chips), so this
                sits right after T/Z, the closest analogue of the Superchart TZ/L block */}
            <SortTh col="div_sort" cls="text-center min-w-[46px]" title="📐 DIVERGENCE × 🏆RS (validated 2026-07-28) — the last 5 bars. 🟢 = price made a LOWER low while RSI made a HIGHER low, with relative strength still INTACT and RSI<45: absorbed selling in a name whose leadership never broke → +2.58%/win56/PF1.65, 5/5yr, worst year +1.4. 🟢⁺ = the deep tier (RSI<40) → +3.34%/win58/PF1.75. Monotone across five oversold cuts (35/40/45/50/55), TRAIN 2022-23 +2.84 ≈ TEST 2024-26 +2.26 (no era tilt), DSR 1.000 vs a 32-variant family, only 17% overlap with edges we already own — and it REPLICATES on CCI, so it is momentum exhaustion rather than an RSI artifact. 🔻 = the MIRROR and a SUPPRESSOR, never a short: price made a HIGHER high while RSI made a LOWER high and RS is BROKEN (RSI>65). Holding a long through it returns −2.94%/win43/PF0.85, positive in only 2 of 6 years — do not open a long, consider exiting. NOTE naked divergence WITHOUT the 🏆RS gate is worthless (−0.64, worse than its own opposite cell) and deeper oversold makes it WORSE — the RS side is what separates a quality dip from a falling knife. '·2d' = fired 2 bars ago.">📐</SortTh>
            {/* Category */}
            <th className="px-2 py-1.5 font-medium text-center min-w-[60px]">Cat</th>
            {/* Signals — all chips shown, may wrap or grow row height */}
            <th className="px-2 py-1.5 font-medium min-w-[180px]">Signals</th>
            {/* ABR */}
            <th className="px-2 py-1.5 font-medium text-center min-w-[36px]">ABR</th>
            {/* RSI */}
            <SortTh col="rsi" cls="text-right min-w-[36px]">RSI</SortTh>
            {/* CCI */}
            <SortTh col="cci" cls="text-right min-w-[44px]">CCI</SortTh>
            {/* Price */}
            <SortTh col="last_price" cls="text-right min-w-[64px]">Price</SortTh>
            {/* % */}
            <SortTh col="change_pct" cls="text-right min-w-[52px]">%</SortTh>
            {/* Real-time intraday % (ultra only) */}
            {variant === 'ultra' && (
              <SortTh col="rt_chg_pct" cls="text-right min-w-[64px] text-sky-300"
                title="RT%: real-time regular-session % change vs prev close (Massive snapshot) · live during market hours, full-day move after close · refreshes every 15 min">
                RT%
              </SortTh>
            )}
            {/* Pre-market (ultra only) */}
            {variant === 'ultra' && (
              <SortTh col="pm_chg_pct" cls="text-right min-w-[72px] text-violet-300">
                {/* SortTh drops `title`, so the tooltip rides on the label itself */}
                <span title={(pmSession === 'post' || pmSession === 'closed')
                  ? "AH% — after-hours: ბოლო გარიგება წინა სესიის დახურვის შემდეგ (16:00–20:00 ET), იმავე დღის დახურვასთან. ბაზარი დახურულია — ციფრი არ შეიცვლება premarket-ის დაწყებამდე (ორშ–პარ 04:00 ET = 13:00 თბილისი)"
                  : "PM% — pre-market: ბოლო გარიგება 04:00–09:30 ET, წინა დახურვასთან · ახლდება 15 წუთში ერთხელ · — = PM გარიგება ჯერ არ ყოფილა"}>
                  {(pmSession === 'post' || pmSession === 'closed') ? 'AH%' : 'PM%'}
                </span>
              </SortTh>
            )}
            {/* why it may be moving + mentions (ultra only, 2026-12-30) */}
            {variant === 'ultra' && (<>
              <SortTh col="why" cls="text-left min-w-[120px]">
                <span title="მიზეზი — რა მოხდა წინა დახურვის შემდეგ: ვაჭრობის შეჩერება, SEC-ის საბუთი ან კომპანიის განცხადება. ეს შესაძლო მიზეზია და არა ყიდვის სიგნალი.">მიზეზი</span>
              </SortTh>
              <SortTh col="buzz" cls="text-right min-w-[84px]">
                <span title="განხილვა — რამდენჯერ ახსენეს Reddit-ზე ბოლო 24 საათში და წინა 24 საათში. მხოლოდ რაოდენობაა და არა დადებითი ან უარყოფითი აზრი.">💬 განხილვა</span>
              </SortTh>
            </>)}
            {/* Split (only for split universe) */}
            {universe === 'split' && (
              <th className="px-2 py-1.5 font-medium text-amber-300 min-w-[64px]" title="Split ratio + phase">Split</th>
            )}
            {/* Zone (only for zone universe) */}
            {universe === 'zone' && (
              <th className="px-2 py-1.5 font-medium text-emerald-300 min-w-[120px]"
                  title="Position inside the active HV zone · spike× · age">Zone</th>
            )}
          </tr>
        </thead>
        )}

        <tbody>
          {/* Loading skeleton */}
          {isLoading && results.length === 0 && (
            Array.from({ length: 8 }).map((_, i) => (
              <SkeletonRow key={i} colSpan={colCount} />
            ))
          )}

          {/* Error state */}
          {error && !isLoading && (
            <tr>
              <td colSpan={colCount} className="px-4 py-8 text-center text-red-400">
                {error}
              </td>
            </tr>
          )}

          {/* Empty state */}
          {!isLoading && !error && results.length === 0 && (
            <tr>
              <td colSpan={colCount} className="px-4 py-10 text-center text-md-on-surface-var">
                No tickers match current filters. Try relaxing filters.
              </td>
            </tr>
          )}

          {/* Data rows */}
          {results.map((r, rowIdx) => {
            const sc = r[effectiveScoreCol] ?? r.turbo_score ?? 0
            const isEven = rowIdx % 2 === 0
            const rowBg = isEven ? 'bg-md-surface-con' : ''

            // Collect all signals — every chip is shown in the Signals column.
            const allSigs = collectSignals(r)

            const chg = r.change_pct ?? 0

            return [
              <tr key={r.ticker}
                className={`border-b border-white/[0.06] cursor-pointer transition-colors
                  hover:bg-white/5
                  ${rowBg}
                  ${profileBorderCls(r.profile_category)}`}
                onClick={() => onSelectTicker?.(r.ticker, r, { variant, effectiveScoreCol, universe, localTf, pmData })}
              >

                {/* Checkbox */}
                <td className={`px-2 py-1 w-5 sticky left-0 z-10 ${isEven ? 'bg-md-surface-con' : 'bg-md-surface'}`}
                  onClick={e => e.stopPropagation()}>
                  <input type="checkbox" className="accent-indigo-500 cursor-pointer"
                    checked={pickedTickers.has(r.ticker)}
                    onChange={e => onTogglePicked?.(r.ticker, e)} />
                </td>

                {/* Star */}
                <td className={`px-1 py-1 w-5 sticky left-[28px] z-10 ${isEven ? 'bg-md-surface-con' : 'bg-md-surface'}`}>
                  <StarBtn ticker={r.ticker} tf={localTf} onToggle={() => onWatchlistToggle?.(r)} />
                </td>

                {/* Ticker — compact symbol-only cell. Hover here (not the whole row) opens the mini chart. */}
                <td className={`px-2 py-1 sticky left-[52px] z-10 ${isEven ? 'bg-md-surface-con' : 'bg-md-surface'}`}
                    title={[r.ticker, r.sector || r.vol_bucket].filter(Boolean).join(' · ')}
                    onMouseEnter={handleRowEnter ? (e => handleRowEnter(e, r)) : undefined}
                    onMouseLeave={handleRowLeave || undefined}>
                  <TickerCell
                    symbol={r.ticker}
                    company={r.company || r.name}
                    sector={r.sector || r.vol_bucket}
                    compact
                  />
                  {r.data_source === 'yfinance' && (
                    <span className="text-[8px] text-orange-400/60 ml-0.5">yf</span>
                  )}
                </td>

                {/* Score (BUY score when effectiveScoreCol='buy_score': V2+RSI+volB, two-sided veto) */}
                {SHOW_OLD_SCORES && <td className="px-2 py-1 text-right"
                  title={r.buy_tag === 'EXTENDED' ? 'RSI≥60 — overextended, worst forward zone (veto-capped)'
                       : r.buy_tag === 'KNIFE' ? 'RSI<28 — falling-knife zone (guard-capped)'
                       : `Score: ${sc}`}>
                  <span className={`font-mono text-xs ${effectiveScoreCol === 'buy_score'
                    ? zoneCls(sc, ZONES.buy) : zoneCls(sc, ZONES.turbo)}`}>{fmt(sc, 0)}</span>
                  {effectiveScoreCol === 'buy_score' && r.buy_tag && (
                    <div className={`text-[8px] leading-tight font-semibold ${r.buy_tag === 'EXTENDED' ? 'text-red-400' : 'text-amber-400'}`}>
                      {r.buy_tag === 'EXTENDED' ? '🔴EXT' : '🔪KNIFE'}
                    </div>
                  )}
                </td>}

                {/* ULTRA Score */}
                {SHOW_OLD_SCORES && variant === 'ultra' && (
                  <td className="px-2 py-1 text-right"
                    title={r.ultra_score_reasons || (r.ultra_score != null ? `ULTRA ${r.ultra_score}` : '')}>
                    {r.ultra_score != null ? (
                      <span className={`font-mono text-xs ${zoneCls(r.ultra_score, ZONES.ultra)}`}>{r.ultra_score}</span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* UV3 — ULTRA Score v3 (reweighted ranker) */}
                {variant === 'ultra' && (
                  <td className="px-2 py-1 text-right"
                    title={Array.isArray(r.ultra_score_v3_reasons) ? r.ultra_score_v3_reasons.join(' · ')
                      : (r.ultra_score_v3_reasons || (r.ultra_score_v3 != null ? `UV3 ${r.ultra_score_v3}` : ''))}>
                    {r.ultra_score_v3 != null && r.ultra_score_v3 !== '' ? (
                      <span className={`font-mono text-xs ${zoneCls(r.ultra_score_v3, ZONES.uv3)}`}>{r.ultra_score_v3}</span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* V4 — the user's OWN weight map (v4Weights.js, every chosen key = 5) with the
                    user's OWN >45 = green cut (2026-09-24: "damibrune chemi gaketebuli score V4"
                    — restored after a one-day trial of a book-verdict map, kept in research_out/
                    V4_BOOK_WEIGHTS_V1.md). NOT the app's empirical zone-colour convention:
                    V4_HISTORY_V1 measured this map as a signal COUNTER with no forward-return
                    ordering (rank IC +0.004, ≥45 = baseline). Same cut on Superchart's V4 row.
                    Tooltip lists every fired signal with its weight. */}
                {variant === 'ultra' && (
                  <td className="px-2 py-1 text-right"
                    title={r.v4_score != null
                      ? `V4 = ${r.v4_score} (sum of per-signal weights, ${r.v4_fired_labels?.length ?? 0} signals fired today)`
                        + (r.v4_fired_labels?.length ? `\nfired: ${r.v4_fired_labels.join(' · ')}` : '')
                      : ''}>
                    {r.v4_score != null ? (
                      <span className={`font-mono text-xs ${
                        r.v4_score > 45 ? 'text-green-400 font-bold' : r.v4_score < 0 ? 'text-red-400' : 'text-md-on-surface-var/70'
                      }`}>{r.v4_score}</span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* 🎚 row scores A / B / C — colour by today's decile */}
                {variant === 'ultra' && (
                  <td className="px-1 py-1 text-center font-mono text-[11px] whitespace-nowrap"
                    title={r.row_a != null ? `🎚 A ${r.row_a} (decile ${r.row_ad}/10) · B ${r.row_b} (${r.row_bd}/10) · C ${r.row_c} (${r.row_cd}/10) · ${r.row_date ?? ''}` : ''}>
                    {r.row_a != null ? (
                      <span>
                        <span className={r.row_ad === 10 ? 'text-emerald-300 font-bold' : r.row_ad === 9 ? 'text-emerald-400/80' : r.row_ad <= 2 ? 'text-rose-300' : 'text-md-on-surface-var/80'}>{r.row_a}</span>
                        <span className="text-md-on-surface-var/40"> · </span>
                        <span className={r.row_bd >= 9 ? 'text-emerald-400/70' : r.row_bd <= 2 ? 'text-rose-300/70' : 'text-md-on-surface-var/60'}>{r.row_b}</span>
                        <span className="text-md-on-surface-var/40"> · </span>
                        <span className={r.row_cd >= 9 ? 'text-emerald-400/70' : r.row_cd <= 2 ? 'text-rose-300/70' : 'text-md-on-surface-var/60'}>{r.row_c}</span>
                      </span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* 🛤 PATH — LL side (green) and ↓ HH side (orange): leg quality + % that held 120 bars, bars since the HL / LH */}
                {variant === 'ultra' && (
                  <td className="px-1 py-1 text-center font-mono text-[11px] whitespace-nowrap"
                    title={[r.spath ? `🛤 LL side: ${r.spath.st === 2 ? 'HL2' : 'HL1'} confirmed ${r.spath.conf} (${r.spath.age} bars ago), LL ${r.spath.ll} · `
                      + `leg 1 ${r.spath.s1 ? '✓' : '✗'}${r.spath.st === 2 ? ` · leg 2 ${r.spath.s2 ? '✓' : '✗'}` : ''} → ${r.spath.p} % of such LLs held 120 bars` : '',
                      r.spath_t ? `🛤↓ HH side: ${r.spath_t.st === 2 ? 'LH2' : 'LH1'} confirmed ${r.spath_t.conf} (${r.spath_t.age} bars ago), HH ${r.spath_t.hh} · `
                      + `leg 1 ${r.spath_t.s1 ? '✓' : '✗'}${r.spath_t.st === 2 ? ` · leg 2 ${r.spath_t.s2 ? '✓' : '✗'}` : ''} → ${r.spath_t.p} % of such HHs were not exceeded for 120 bars` : '',
                      (r.spath || r.spath_t) ? 'Description only, not an entry or exit.' : ''].filter(Boolean).join('\n')}>
                    {r.spath || r.spath_t ? (
                      <span>
                        {r.spath && (<>
                          <span className={r.spath.st === 2 && r.spath.s1 && r.spath.s2 ? 'text-emerald-300 font-bold'
                            : r.spath.s1 || r.spath.s2 ? 'text-emerald-400/80' : 'text-rose-300/70'}>
                            {r.spath.st === 2 ? `${r.spath.s1 ? '✓' : '✗'}${r.spath.s2 ? '✓' : '✗'}` : `1${r.spath.s1 ? '✓' : '✗'}`}{r.spath.p}
                          </span>
                          <span className="text-md-on-surface-var/40">·{r.spath.age}d</span>
                        </>)}
                        {r.spath && r.spath_t && <span className="text-md-on-surface-var/30"> </span>}
                        {r.spath_t && (<>
                          <span className={r.spath_t.st === 2 && r.spath_t.s1 && r.spath_t.s2 ? 'text-orange-300 font-bold'
                            : r.spath_t.s1 || r.spath_t.s2 ? 'text-orange-300/80' : 'text-md-on-surface-var/60'}>
                            ↓{r.spath_t.st === 2 ? `${r.spath_t.s1 ? '✓' : '✗'}${r.spath_t.s2 ? '✓' : '✗'}` : `1${r.spath_t.s1 ? '✓' : '✗'}`}{r.spath_t.p}
                          </span>
                          <span className="text-md-on-surface-var/40">·{r.spath_t.age}d</span>
                        </>)}
                      </span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* 〽️ EW — 1D (top) and 1W (bottom) automatic Elliott phase + likely next swing */}
                {variant === 'ultra' && (
                  <td className="px-1 py-1 text-center font-mono text-[11px] whitespace-nowrap leading-tight"
                    title={['1d', '1w'].filter(tf => r.ew?.[tf]).map(tf => {
                      const e = r.ew[tf]
                      return `${tf.toUpperCase()}${e.k ? ` (${e.k}×ATR)` : ''}: ${e.d === '↑' ? 'up' : 'down'} ${e.m === 'corr' ? 'correction against the protected swing (A-B-C, no impulse)' : 'count'}, wave ${e.w}${e.dg ? ' ◇ diagonal' : ''}${e.hg ? ` ⌛ (the running leg is probably over: reversal ${Math.round((e.rv ?? 0) * 100)} % of K×ATR, it resumes only ${e.pr ?? '?'} % of the time)` : ''} since ${e.since} (${e.age} ${tf === '1d' ? 'bars' : 'weeks'}) · `
                        + `next swing ${e.nx}${e.ok ? ' — already decided' : e.p != null ? ` — ${e.p} % in 2004-21${e.guess ? ' (no Elliott rule, the more frequent one)' : ''}` : ''} · `
                        + `count fails at ${e.inv}`
                    }).concat(r.ew ? ['Description only — one possible count.'] : []).join('\n')}>
                    {r.ew ? (
                      <div className="flex flex-col items-center">
                        {['1d', '1w'].map(tf => {
                          const e = r.ew[tf]
                          if (!e) return <span key={tf} className="text-gray-700">{tf === '1w' ? 'W —' : '—'}</span>
                          const good = e.nx === 'HH' || e.nx === 'HL'
                          return (
                            <span key={tf} className={tf === '1w' ? 'text-md-on-surface-var/70' : ''}>
                              {tf === '1w' && <span className="text-md-on-surface-var/40">W </span>}
                              <span className={e.d === '↑' ? 'text-emerald-300' : 'text-rose-300'}>{e.d}{e.w}{e.dg ? '◇' : ''}{e.hg ? '⌛' : ''}</span>
                              <span className={good ? 'text-emerald-400/80' : 'text-rose-400/80'}>·{e.nx}{e.ok ? '✓' : e.guess ? '?' : ''}</span>
                              {!e.ok && e.p != null && <span className="text-md-on-surface-var/50"> {e.p}</span>}
                            </span>
                          )
                        })}
                      </div>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* 🎲 — score-hits: agreement count across the 6 rankers' own good zones */}
                {variant === 'ultra' && (
                  <td className="px-1 py-1 text-center"
                    title={Array.isArray(r.score_hits_which) && r.score_hits_which.length
                      ? `in-zone: ${r.score_hits_which.map(k => _HIT_LABEL[k] || k).join(' · ')}`
                      : 'no ranker in its good zone'}>
                    {r.score_hits != null ? (
                      <span className={`font-mono text-xs ${
                        r.score_hits >= 5 ? 'text-green-300 font-semibold'
                        : r.score_hits === 4 ? 'text-lime-300'
                        : r.score_hits === 3 ? 'text-amber-300'
                        : 'text-md-on-surface-var/40'}`}>{r.score_hits}</span>
                    ) : <span className="text-gray-700">—</span>}
                  </td>
                )}

                {/* BUY — validated buy-flags + MTF confirmations (same language as Superchart) */}
                {variant === 'ultra' && (
                  <td className="px-1 py-1 text-center whitespace-nowrap"
                    title={r.rev_buy
                      ? (r.mtf_echo === false
                        ? '⚠️ REV-buy WITHOUT 4H/1H echo — validated VETO (−1.07%/win39, 0/6yr): skip'
                        : '🟢 REV-buy + intraday echo (+1.09…+1.17%, 6/6yr)')
                      : r.brk_buy ? '🔵 BRK-buy — RSI>50 cross + low turbo (+0.57%, weaker)'
                      : r.mtf_score_conf != null
                        ? (r.mtf_score_conf === 0
                          ? '0/3 — 1D buy_score≥60 but NO intraday TF confirms — HARD SKIP (−2.10%/win36, 0/6yr)'
                          : `${r.mtf_score_conf}/3 intraday TFs confirm the good 1D buy_score (+1.3…+1.6%, 5-6/6yr)`)
                      : r.turn_echo_n
                        ? `①②③ turn-echo: ${r.turn_echo_n}/3 intraday TFs printed the REV-turn on this up-turn (+0.7…+1.05%, 5/6yr)`
                        : ''}>
                    {r.rev_buy ? (r.mtf_echo === false ? '⚠️' : '🟢')
                      : r.brk_buy ? '🔵'
                      : r.mtf_score_conf != null ? (
                        <span className={`font-mono font-bold ${
                          r.mtf_score_conf === 0 ? 'text-red-400'
                          : r.mtf_score_conf === 1 ? 'text-amber-300'
                          : r.mtf_score_conf === 2 ? 'text-lime-300'
                          : 'text-green-300'}`}>{r.mtf_score_conf}</span>
                      ) : r.turn_echo_n ? (
                        <span className="text-cyan-300 font-bold" style={{ fontSize: 16 }}>
                          {r.turn_echo_n === 1 ? '①' : r.turn_echo_n === 2 ? '②' : '③'}
                        </span>
                      ) : <span className="text-gray-700">·</span>}
                    {r.h4_rev_today && (r.rev_buy || r.brk_buy || r.mtf_score_conf != null || r.turn_echo_n)
                      ? <span className="text-cyan-300 font-bold ml-0.5" title="▲ 4H REV-trigger fired inside this daily bar — early intraday entry existed (+0.84pp vs waiting for the close, 6/6yr)">▲</span>
                      : null}
                  </td>
                )}

                {/* EDGE — validated Edge-board setup fires (last 5 bars, backtest-identical masks) */}
                {variant === 'ultra' && (<>
                  <td className="px-1 py-1 text-center whitespace-nowrap"
                    title={(r.edges ?? []).length
                      ? `Edge fires (≤5 bars): ${r.edges.join(' · ')} — plain code = today`
                      : 'No Edge-board setup fired on the last 5 bars'}>
                    {(r.edges ?? []).length ? (
                      <span className="inline-flex gap-0.5 flex-wrap justify-center">
                        {r.edges.slice(0, 3).map(e => (
                          <span key={e}
                            className={`px-1 rounded font-mono text-[10px] leading-tight ${e.includes('·')
                              ? 'bg-emerald-950 text-emerald-400/70'
                              : r.edge_rev && ['QZC', 'D+L1', 'RTB', 'P55'].includes(e)
                                ? 'bg-amber-600 text-amber-50 font-bold ring-1 ring-amber-300'
                                : 'bg-emerald-800 text-emerald-100 font-semibold ring-1 ring-emerald-400/60'}`}
                            title={r.edge_rev && ['QZC', 'D+L1', 'RTB', 'P55'].includes(e)
                              ? `EDGE🟢 premium: ${e} + same-bar 🟢REV (QZC +2.69% · D+L1 +3.46% · RTB +2.04% 6/6yr · P55 +1.89%)`
                              : undefined}>
                            {e}
                          </span>
                        ))}
                        {r.edges.length > 3 && <span className="text-emerald-300 text-[10px]">+{r.edges.length - 3}</span>}
                      </span>
                    ) : <span className="text-gray-700">·</span>}
                  </td>
                  {/* 🏅 RANK_V1 — percentile of today's fires by expected edge (sealed A table) */}
                  <td className="px-1 py-1 text-center whitespace-nowrap"
                    title={r.rank_pct != null
                      ? `🏅 RANK ${r.rank_pct} — expected edge ${r.rank_edge >= 0 ? '+' : ''}${r.rank_edge} pp vs the day's median · driving family ${r.rank_fam} · ${r.rank_n} fires that day\nDescriptive only: on unseen data (B read 2026-11-19) the order was INVERTED (0/14 days) — not a ranking.`
                      : 'No edge fire today → no rank'}>
                    {r.rank_pct != null ? (
                      <span className={`font-mono font-bold ${
                        r.rank_pct >= 90 ? 'text-yellow-300'
                        : r.rank_pct >= 75 ? 'text-green-300'
                        : r.rank_pct >= 50 ? 'text-md-on-surface-var'
                        : 'text-md-on-surface-var/50'}`}>{r.rank_pct}</span>
                    ) : <span className="text-gray-700">·</span>}
                  </td>
                  <td className="text-center"
                    title={r.seq34
                      ? `🧬 frozen-OOS ${r.seq34.depth}-bar ${r.seq34.coarse ? 'COARSE (no-L token, ~6× denser) ' : 'exact '}sequence completed TODAY: ${r.seq34.seq} — OOS win ${r.seq34.win}% · ps_med +${r.seq34.ps_med}%${(r.seq34.dsr ?? 0) >= 0.6 ? ' · 🏆 DSR≥0.6 selection-proof' : ''}`
                      : 'no verified 2-4-bar sequence completed today'}>
                    <span className="inline-flex gap-0.5 justify-center">
                      {r.seq34 && (
                        <span className={`px-1 rounded font-mono text-[10px] leading-tight font-semibold ${(r.seq34.dsr ?? 0) >= 0.6
                          ? 'bg-violet-600 text-violet-50 font-bold ring-1 ring-violet-300'
                          : (r.seq34.win ?? 0) >= 60
                            ? 'bg-violet-800 text-violet-100 ring-1 ring-violet-400/60'
                            : 'bg-violet-950 text-violet-300/80'}`}>
                          {`🧬${r.seq34.coarse ? '°' : ''}${(r.seq34.dsr ?? 0) >= 0.6 ? '🏆' : ''}${Math.round(r.seq34.win)}`}
                        </span>
                      )}
                      {r.seq_ctx && (
                        <span className={`px-1 rounded font-mono text-[10px] leading-tight font-bold ${r.seq_ctx.kind === 'tail'
                          ? 'bg-amber-700 text-amber-50 ring-1 ring-amber-300'
                          : r.seq_ctx.dir === 'up'
                          ? ((r.seq_ctx.up ?? 0) >= 60
                              ? 'bg-teal-400 text-teal-950 ring-2 ring-teal-100'
                              : 'bg-teal-700 text-teal-50 ring-1 ring-teal-300')
                          : 'bg-rose-800 text-rose-100 ring-1 ring-rose-400'}`}
                          title={`${r.seq_ctx.kind === 'tail' ? '🎲 TAIL (rare-but-fat: mean +' + r.seq_ctx.mean + '%)' : r.seq_ctx.dir === 'up' ? '⤴ BOOSTER' : '⤵ SUPPRESSOR'} context for ${r.seq_ctx.sig.toUpperCase()} [layer ${r.seq_ctx.layer ?? 'TZ'}]: ${r.seq_ctx.seq} → fwd-20 up ${r.seq_ctx.up}% (baseline ${r.seq_ctx.base_up}%, lift ${r.seq_ctx.lift > 0 ? '+' : ''}${r.seq_ctx.lift}pp, n=${r.seq_ctx.n})`}>
                          {`${r.seq_ctx.kind === 'tail' ? '🎲' : r.seq_ctx.dir === 'up' ? '⤴' : '⤵'}${Math.round(r.seq_ctx.up)}`}
                        </span>
                      )}
                      {!r.seq34 && !r.seq_ctx && <span className="text-gray-700">·</span>}
                    </span>
                  </td>
                  <td className="px-1 py-1 text-center"
                    title={r.conf_score != null ? `CONF ${r.conf_score} — ${r.conf_top ?? ''}`
                      : r.conf_ext != null ? `CONF~ ${r.conf_ext} (info-ტიერი — sub-threshold, არავალიდირებული) — ${r.conf_ext_top ?? ''}`
                      : 'no qualified confluence cells on the latest bar'}>
                    {r.conf_score != null ? (
                      <span className={`px-1 rounded font-mono text-[11px] font-semibold ${r.conf_score >= 10
                        ? 'bg-emerald-500 text-emerald-950 font-bold ring-1 ring-emerald-200'
                        : r.conf_score >= 6 ? 'bg-emerald-800 text-emerald-100'
                        : r.conf_score >= 2 ? 'text-teal-300'
                        : r.conf_score <= -17 ? 'bg-red-600 text-red-50 font-bold ring-1 ring-red-200'
                        : r.conf_score <= -7 ? 'bg-rose-900 text-rose-200'
                        : 'text-md-on-surface-var'}`}>
                        {r.conf_score}
                      </span>
                    ) : r.conf_ext != null ? (
                      <span className="px-1 rounded font-mono text-[11px] text-zinc-500">{r.conf_ext}</span>
                    ) : <span className="text-gray-700">·</span>}
                  </td>
                  {/* 💠 GEX — options dealer context (lazy, liquid names only) */}
                  <td className="px-2 py-1 text-center"><GexScanCell ticker={r.ticker} /></td>
                  {/* ▽△ Bottom-Anatomy verdict (latest bar, shared universe map) */}
                  <td className="px-2 py-1 text-center"><AnatScanCell ticker={r.ticker} /></td>
                  {/* 🧩 LS layer score — today's percentile (rides the ▽△ map) */}
                  {SHOW_LS && <td className="px-2 py-1 text-center"><LsScanCell ticker={r.ticker} /></td>}
                  {/* 🧩 LSG — the user's picked-signal score, today's percentile (rides the ▽△ map) */}
                  <td className="px-2 py-1 text-center"><LsgScanCell ticker={r.ticker} /></td>
                  {/* ⏱ ATR time-to-target forecast — computed in-cell from r.atr_pct (bars.atr_14) */}
                  {(() => {
                    const _f = r.atr_pct > 0 ? atrForecast(r.atr_pct) : null
                    return (
                      <td className="px-2 py-1 text-center"
                        title={_f
                          ? `⏱ ATR ${_f.atrPct}% → +10% typically ~${_f.up10.days}d (hit ${_f.up10.hit}% within 90 bars) · +25% ~${_f.up25.days}d · −10% ~${_f.dn10.days}d (stop-timing). OOS-calibrated volatility law — timing context, not a buy signal.`
                          : 'no ATR data'}>
                        {/* ⛔ no intraday volume event today — validated across all 29 TZ/L codes */}
                        {r.no_vol_event ? (
                          <span className="text-red-400/90" style={{ fontSize: 10, marginRight: 2 }}
                            title="⛔ NO intraday volume event today — the biggest 15m bar never reached 2.5× that session's own average. Validated across ALL 29 TZ/L signal codes: on such a day EVERY signal's median falls 4-8 points (Z9 −8.0, T1 −7.1; only Z11 resists). Rare (~3% of days) but severe → distrust today's signals on this name.">⛔</span>
                        ) : null}
                        {_f ? (
                          <span className="font-mono text-xs text-sky-300/90">{_f.up10.days}d<span className="text-sky-500/60 text-[10px]">·{_f.up10.hit}%</span></span>
                        ) : <span className="text-slate-600">—</span>}
                      </td>
                    )
                  })()}
                  {/* ⚖️ VRP — IV vs ATR-realized vol dissonance (lazy gexStore) */}
                  <td className="px-2 py-1 text-center"><VrpScanCell ticker={r.ticker} /></td>
                </>)}

                {/* BETA */}
                <td className="px-2 py-1 text-center"
                  title={r.beta_zone ? `BETA ${r.beta_score} · ${r.beta_zone}${r.beta_auto_buy ? ' ★AUTO-BUY' : ''}` : 'No BETA data'}>
                  {r.beta_score > 0 ? (
                    <div className="leading-none">
                      <span className={`font-mono text-xs ${betaZoneCls(r.beta_zone)}`}>
                        {r.beta_auto_buy ? '★ ' : ''}{r.beta_score}
                      </span>
                      <div className={`text-[9px] ${betaZoneCls(r.beta_zone)} opacity-80`}>{r.beta_zone}</div>
                    </div>
                  ) : <span className="text-gray-700">—</span>}
                </td>

                {/* V2 — PreBreakout v2 (same size as Score/ULTRA) */}
                {SHOW_OLD_SCORES && <td className="px-2 py-1 text-center"
                  title={r.prebreak_v2 != null ? `PreBreakout v2 = ${r.prebreak_v2} (≈breakout probability) · ${r.prebreak_v2_band}` : 'No v2 data'}>
                  {r.prebreak_v2 != null ? (
                    <div className="leading-none">
                      <span className={`font-mono text-xs font-semibold ${zoneCls(r.prebreak_v2, ZONES.v2)}`}>{r.prebreak_v2}</span>
                      {r.prebreak_v2_band !== 'WATCH' && (
                        <div className={`text-[9px] opacity-80 ${r.prebreak_v2_band === 'BUY' ? 'text-green-300' : 'text-amber-300'}`}>
                          {r.prebreak_v2_band}
                        </div>
                      )}
                    </div>
                  ) : <span className="text-gray-700">—</span>}
                </td>}

                {/* V3 — additive pre-breakout cluster (0..50) + reasons on hover */}
                {SHOW_OLD_SCORES && <td className="px-2 py-1 text-center"
                  title={r.prebreak_v3 ? `PreBreakout v3 = ${r.prebreak_v3}/50 · ${r.prebreak_v3_reasons || ''}` : 'No v3 signals'}>
                  {r.prebreak_v3 ? (
                    <span className={`font-mono text-xs font-semibold ${zoneCls(r.prebreak_v3, ZONES.v3)}`}>{r.prebreak_v3}</span>
                  ) : <span className="text-gray-700">—</span>}
                </td>}

                {/* RTB — now carries the Wyckoff-faithful phase (w2_state) with the event mark.
                    A=SC/AR · B=ST · C=SPRING (money, green) · D=SOS/LPS (markup/breakout, muted). */}
                <td className="px-2 py-1 text-center"
                  title={r.rtb_phase ? `Phase ${r.rtb_phase}${r.rtb_mark ? ' · ' + r.rtb_mark : ''}${
                    r.rtb_phase === 'C' ? ' (SPRING — buy the shakeout, the money phase)' :
                    r.rtb_phase === 'D' ? ' (SOS/LPS markup/breakout — validated weak, chasing)' :
                    r.rtb_phase === 'A' ? ' (SC/AR stopping action — watch with oversold)' :
                    r.rtb_phase === 'B' ? ' (ST — building the range)' : ''}` : ''}>
                  {r.rtb_phase && r.rtb_phase !== '0' ? (
                    <div className="leading-none">
                      <span className={`inline-block font-bold text-[10px] px-1 rounded ${
                        r.rtb_phase === 'C' ? 'bg-emerald-700/80 text-emerald-100 ring-1 ring-emerald-400' :
                        r.rtb_phase === 'A' ? 'bg-amber-800/70 text-amber-200' :
                        r.rtb_phase === 'B' ? 'bg-gray-700/60 text-gray-300' :
                        'bg-orange-900/40 text-orange-300/70'
                      }`}>{r.rtb_phase}</span>
                      {r.rtb_mark && (
                        <div className="text-[8px] text-md-on-surface-var/70 mt-0.5">{r.rtb_mark}</div>
                      )}
                    </div>
                  ) : <span className="text-gray-700">—</span>}
                </td>

                {/* T/Z */}
                <td className="px-2 py-1 text-center">
                  {r.tz_sig ? (
                    <TZChip label={r.tz_sig} />
                  ) : <span className="text-gray-700">—</span>}
                  {r.vol3t5_match && (
                    <div
                      title={`T5·Vol↑↑↑: T5+3bar rising vol+RSI drop ${r.vol3t5_drop}pt · RSI ${r.vol3t5_rsi}${r.vol3t5_age > 0 ? ` · ${r.vol3t5_age}d ago` : ''} · absorption+recovery`}
                      className="mt-0.5 text-[9px] font-bold px-1 rounded border leading-tight text-teal-300 border-teal-700 bg-teal-950/60">
                      📈T5·Vol
                    </div>
                  )}
                  {r.vol3t9_match && (
                    <div
                      title={`T9·Vol↑↑↑: T9+3bar rising vol · RSI ${r.vol3t9_rsi}${r.vol3t9_age > 0 ? ` · ${r.vol3t9_age}d ago` : ''} · ${r.vol3t9_tier === 'premium' ? 'RSI30-35 PREMIUM (exp+1.43%)' : 'base RSI25-40'}`}
                      className={`mt-0.5 text-[9px] font-bold px-1 rounded border leading-tight ${
                        r.vol3t9_tier === 'premium' ? 'text-sky-200 border-sky-500 bg-sky-950/60' : 'text-sky-400 border-sky-700 bg-sky-950/40'
                      }`}>
                      📈T9·Vol{r.vol3t9_tier === 'premium' ? '★' : ''}
                    </div>
                  )}
                  {r.vol3t12_match && (
                    <div
                      title={`T12·Vol↑↑↑: T12+3bar rising vol+RSI drop · RSI ${r.vol3t12_rsi}${r.vol3t12_age > 0 ? ` · ${r.vol3t12_age}d ago` : ''} · ${r.vol3t12_tier}`}
                      className={`mt-0.5 text-[9px] font-bold px-1 rounded border leading-tight ${
                        r.vol3t12_tier === 'premium' ? 'text-violet-200 border-violet-500 bg-violet-950/60' :
                        r.vol3t12_tier === 'hi-rsi'  ? 'text-violet-300 border-violet-600 bg-violet-950/50' :
                        r.vol3t12_tier === 'hi-2bar' ? 'text-purple-300 border-purple-700 bg-purple-950/50' :
                                                       'text-slate-400 border-slate-700 bg-slate-950/60'
                      }`}>
                      📈T12·Vol{r.vol3t12_tier === 'premium' ? '★' : r.vol3t12_tier === 'hi-rsi' ? '·R' : r.vol3t12_tier === 'hi-2bar' ? '·2↓' : ''}
                    </div>
                  )}
                </td>

                {/* SFX · G/R · L5 — Studio exact-bar codes (user 2026-11-01) */}
                {variant === 'ultra' && <>
                  <td className="px-1 py-1 text-center font-mono text-[10px] text-slate-300 whitespace-nowrap">
                    {r.tz_wlnbb_full_suffix || <span className="text-gray-700">—</span>}
                  </td>
                  <td className={`px-1 py-1 text-center font-mono text-[10px] whitespace-nowrap ${
                    /^G3/.test(r.tz_wlnbb_bar_gap_range || '') ? 'text-amber-300' : /^G[12]/.test(r.tz_wlnbb_bar_gap_range || '') ? 'text-slate-200' : 'text-slate-400'}`}>
                    {r.tz_wlnbb_bar_gap_range || <span className="text-gray-700">—</span>}
                  </td>
                  <td className="px-1 py-1 text-center font-mono text-[10px] text-slate-300 whitespace-nowrap">
                    {r.tz_wlnbb_bar_line5 || <span className="text-gray-700">—</span>}
                  </td>
                </>}

                {/* 🔄 TURN% */}
                <td className="px-1 py-1 text-center whitespace-nowrap font-mono text-[11px]"
                    title={r.turn_pct != null ? `🔄 ${r.turn_pct}% — location ${r.turn_base}% · 15m ×${r.turn_x} · no direction` : ''}>
                  {r.turn_pct != null
                    ? <span className={r.turn_pct >= 40 ? 'text-orange-300 font-bold' : r.turn_pct >= 30 ? 'text-amber-300 font-semibold' : r.turn_pct >= 20 ? 'text-md-on-surface' : 'text-gray-500'}>{r.turn_pct}%</span>
                    : <span className="text-gray-700">—</span>}
                </td>

                {/* 🔄+ TURN%+ */}
                <td className="px-1 py-1 text-center whitespace-nowrap font-mono text-[11px]"
                    title={r.turn_plus != null ? `🔄+ ${r.turn_plus}% — 🔄 ${r.turn_pct}% × bar/RSI/1H ×${r.turn_plus_x} · no direction` : ''}>
                  {r.turn_plus != null
                    ? <span className={r.turn_plus >= 50 ? 'text-orange-300 font-bold' : r.turn_plus >= 35 ? 'text-amber-300 font-semibold' : r.turn_plus >= 20 ? 'text-md-on-surface' : 'text-gray-500'}>{r.turn_plus}%</span>
                    : <span className="text-gray-700">—</span>}
                </td>

                {/* ⚖️ EVIDENCE */}
                <td className="px-1 py-1 text-center whitespace-nowrap font-mono text-[11px]"
                    title={r.ev_n != null ? `⚖️ ${r.ev_partial ? 'at least ' : ''}${r.ev_n}/8 axes agree${r.ev_ax ? ': ' + r.ev_ax : ''} · 0 → 6 % bottoms, 5+ → 25 % · identification/veto, not direction${r.ev_partial ? '\n≥ = a FLOOR: the screener row cannot read CONF / 1H echo / volume until enriched — open the Superchart for the exact count' : ' (last bar; edges within 2 bars)'}` : ''}>
                  {r.ev_n != null
                    ? <span className={r.ev_n >= 5 ? 'text-emerald-300 font-bold' : r.ev_n === 4 ? 'text-amber-300 font-semibold' : r.ev_n >= 2 ? 'text-md-on-surface' : r.ev_partial ? 'text-gray-500' : 'text-rose-400/80'}>{r.ev_partial ? `≥${r.ev_n}` : r.ev_n}</span>
                    : <span className="text-gray-700">—</span>}
                </td>

                {/* U/DN */}
                <td className="px-2 py-1 text-center whitespace-nowrap">
                  {r.u_sig || r.dn_sig ? [r.u_sig && (r.u_n ? `${r.u_sig}/${r.u_n}` : r.u_sig) + (r.ub_early ? '~' : ''),
                                          r.dn_sig && (r.dn_n ? `${r.dn_sig}/${r.dn_n}` : r.dn_sig) + (r.ub_early ? '~' : '')].filter(Boolean).map(c => {
                    const n = Number(c.split('/')[0].replace(/\D/g, ''))
                    const cls = c.startsWith('U')
                      ? (n >= 7 ? 'bg-emerald-700 text-emerald-50 font-bold' : n >= 4 ? 'bg-emerald-900 text-emerald-300' : 'bg-gray-800 text-emerald-500')
                      : (n >= 7 ? 'bg-red-700 text-red-50 font-bold' : n >= 4 ? 'bg-red-900 text-red-300' : 'bg-gray-800 text-red-400')
                    return <span key={c} className={`text-[10px] px-1 rounded ${cls}`}>{c}</span>
                  }) : <span className="text-gray-700">—</span>}
                </td>

                {/* 📐 divergence × RS */}
                <td className="px-1 py-1 text-center whitespace-nowrap">
                  {r.div_top != null ? (
                    <span className="font-mono text-[11px] px-1 rounded border text-red-200 border-red-500 bg-red-950/60"
                      title={`🔻 bearish divergence + RS BROKEN + RSI>65${r.div_rsi_hi ? ` (pivot RSI ${r.div_rsi_hi})` : ''} — a higher price high on failing momentum AND failing leadership. Long return from here: −2.94%/win 43%/PF 0.85, positive in 2 of 6 years. Do not open a long; consider exiting.${r.div_top > 0 ? ` Fired ${r.div_top} bar(s) ago.` : ' Fired today.'}`}>
                      🔻{r.div_top > 0 ? `·${r.div_top}d` : ''}</span>
                  ) : r.div_buy != null ? (
                    <span className={`font-mono text-[11px] px-1 rounded border ${r.div_deep
                        ? 'text-green-200 border-green-400 bg-green-950/70 font-semibold'
                        : 'text-emerald-300 border-emerald-700 bg-emerald-950/60'}`}
                      title={`${r.div_deep ? '🟢⁺ DEEP tier (RSI<40): +3.34%/win58/PF1.75, 5/5yr, worst +1.5.' : '🟢 bullish divergence + 🏆RS intact + RSI<45: +2.58%/win56/PF1.65, 5/5yr, worst +1.4.'}${r.div_rsi_lo ? ` Pivot RSI ${r.div_rsi_lo}.` : ''} Price made a lower low, RSI made a higher low, relative strength held.${r.div_buy > 0 ? ` Fired ${r.div_buy} bar(s) ago.` : ' Fired today.'}`}>
                      {r.div_deep ? '🟢⁺' : '🟢'}{r.div_buy > 0 ? `·${r.div_buy}d` : ''}</span>
                  ) : <span className="text-gray-700">—</span>}
                </td>

                {/* Category */}
                <td className="px-2 py-1 text-center">
                  {r.profile_category ? (
                    <StatusChip cat={r.profile_category} />
                  ) : <span className="text-gray-700">—</span>}
                </td>

                {/* Signals — every chip rendered, wraps inside cell. No static "+N more". */}
                <td className="px-2 py-1 align-middle">
                  <SignalChipList signals={allSigs.map(s => s.label)} mode="table" />
                </td>

                {/* ABR */}
                <td className="px-2 py-1 text-center">
                  {r.abr?.category && r.abr.category !== 'UNKNOWN' ? (
                    <span className={`text-[10px] font-mono ${
                      r.abr.category === 'A'  ? 'text-emerald-300' :
                      r.abr.category === 'B+' ? 'text-cyan-300' :
                      r.abr.category === 'B'  ? 'text-blue-300' :
                      r.abr.category === 'R'  ? 'text-red-400' :
                      'text-md-on-surface-var'
                    }`}>{r.abr.category}</span>
                  ) : <span className="text-[10px] text-md-on-surface-var/50 italic">n/a</span>}
                </td>

                {/* RSI */}
                <td className={`px-2 py-1 text-right font-mono text-xs ${
                  r.rsi <= 35 ? 'text-lime-400' : r.rsi >= 70 ? 'text-red-400' : 'text-md-on-surface-var'
                }`}>
                  {r.rsi != null ? fmt(r.rsi, 0) : '—'}
                </td>

                {/* CCI */}
                <td className={`px-2 py-1 text-right font-mono text-xs ${
                  r.cci >= 100 ? 'text-lime-400' : r.cci <= -100 ? 'text-red-400' : 'text-md-on-surface-var'
                }`}>
                  {r.cci != null ? fmt(r.cci, 0) : '—'}
                </td>

                {/* Price */}
                <td className="px-2 py-1 text-right font-mono text-xs text-md-on-surface">
                  ${fmt(r.last_price)}
                </td>

                {/* % change */}
                <td className={`px-2 py-1 text-right font-mono text-xs ${chg >= 0 ? 'text-lime-400' : 'text-red-400'}`}>
                  {chg >= 0 ? '+' : ''}{fmt(chg)}%
                </td>

                {/* Real-time intraday % (ultra only) */}
                {variant === 'ultra' && (() => {
                  const pm = pmData[r.ticker]
                  const pct = pm?.rt_chg_pct
                  if (pct == null) {
                    return <td className="px-2 py-1 text-right font-mono text-xs text-gray-600">—</td>
                  }
                  const clr = pct >= 0 ? 'text-sky-300' : 'text-rose-400'
                  return (
                    <td className={`px-2 py-1 text-right font-mono text-xs ${clr}`}
                        title={`RT: ${pm.rt_price != null ? '$' + pm.rt_price + ' ' : ''}(${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%) vs prev close`}>
                      {pct >= 0 ? '+' : ''}{pct.toFixed(2)}%
                    </td>
                  )
                })()}

                {/* Pre-market % (ultra only) */}
                {variant === 'ultra' && (() => {
                  const pm = pmData[r.ticker]
                  if (!pm || pm.pm_price == null) {
                    return <td className="px-2 py-1 text-right font-mono text-xs text-gray-600">—</td>
                  }
                  const pct = pm.pm_chg_pct
                  const clr = pct == null ? 'text-gray-500'
                            : pct >= 0   ? 'text-violet-300'
                            :              'text-rose-400'
                  return (
                    <td className={`px-2 py-1 text-right font-mono text-xs ${clr}`}
                        title={`${(pmSession === 'post' || pmSession === 'closed') ? 'AH' : 'PM'}: $${pm.pm_price}${pct != null ? ` (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)` : ''}`}>
                      {pct != null ? `${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%` : `$${pm.pm_price}`}
                    </td>
                  )
                })()}

                {variant === 'ultra' && (<>
                  <WhyCell ticker={r.ticker} change={r.change_pct} />
                  <BuzzCell ticker={r.ticker} />
                </>)}

                {/* Split */}
                {universe === 'split' && (
                  <td className="px-2 py-1 text-center font-mono text-xs">
                    {r.split_date ? (() => {
                      const ph = r.split_phase || ''
                      const wave = r.split_wave || ''
                      const doff = r.split_days_offset ?? 0
                      const dLabel = doff === 0 ? 'D0' : doff > 0 ? `D+${doff}` : `D${doff}`
                      return (
                        <span className="text-md-on-surface-var">
                          {r.split_ratio} <span className="opacity-60">{wave}</span> <span>{dLabel}</span>
                        </span>
                      )
                    })() : '—'}
                  </td>
                )}
                {/* Zone — position-in-band gauge + spike× + age */}
                {universe === 'zone' && (
                  <td className="px-2 py-1 font-mono text-xs">
                    {(r.zone_low != null && r.zone_high != null) ? (() => {
                      const pos  = Math.max(0, Math.min(1, r.zone_pos ?? 0.5))   // 0=floor 1=ceil
                      const bull = r.zone_dir === 'bull'
                      const dotCls = bull ? 'bg-emerald-400' : 'bg-rose-400'
                      return (
                        <div className="flex items-center gap-1.5" title={`zone ${r.zone_low}–${r.zone_high} · spike ${r.zone_mult}× · ${r.zone_age_days}d old · close ${(pos*100).toFixed(0)}% up the band`}>
                          <div className="relative h-1.5 w-14 rounded bg-white/10">
                            <div className="absolute top-1/2 -translate-y-1/2 -translate-x-1/2 h-2.5 w-1.5 rounded-sm"
                                 style={{ left: `${pos*100}%` }}>
                              <div className={`h-full w-full rounded-sm ${dotCls}`} />
                            </div>
                          </div>
                          <span className="text-emerald-300/80">×{r.zone_mult}</span>
                          <span className="text-md-on-surface-var/60">{r.zone_age_days}d</span>
                        </div>
                      )
                    })() : '—'}
                  </td>
                )}
              </tr>
            ]
          })}
        </tbody>
      </table>
    </div>
  )
}
