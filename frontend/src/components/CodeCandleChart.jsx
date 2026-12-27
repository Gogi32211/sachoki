import { useEffect, useRef, useState, useCallback } from 'react'
import { StepBadges } from './stepBadges'
import { useEwK, nextEwK, ewKLabel, ewKName } from '../lib/ewK'
import { zoneColor as zColor } from '../utils/zoneColors'
import { createChartEx } from 'lightweight-charts'
import { NyTimeScale, nyTick, crosshairTime } from '../utils/nyTime'
import { api } from '../api'
import { lbalPick } from '../lbalMode'
import MarketTimeChart from './MarketTimeChart'

// Volume-bucket colours (shared palette)
const BUCKET_HEX = { W: '#c3c0d3', L: '#0099ff', N: '#ffd000', B: '#e48100', VB: '#b02020' }
const BAR_OPTIONS = [120, 200, 300, 500, 1000, 2000, 5000]
// PT preview families, in the order their research was frozen. 'ALL' is a view mode, not a
// family — it never merges the families, it just draws each one's own marks together.
const PT_FAMILIES = ['T5', 'T9', 'T3', 'T1']

const fmtDate = (d) => String(d ?? '').slice(0, 10)

// L-BAL overlay line — the TradingView "260906_LTF_L_COUNT" label, ported. Per 1D session:
// UDN (effort · 15m L34+L3 vs L46) · UDN+ (labelled 15m bars by their own candle) as two dim
// letters, then the agreement marks in the script's own colours: ★ divergence (yellow),
// ★★ conflict (orange), ★★★ half-up / ○○○ half-down (sky), XXX double-neutral (grey).
// Descriptive only — INTRADAY_EFFORT_BALANCE_V1 closed 16/16 NULL; never a ranking input.
const LBAL_COLOR = { '★': '#ffd600', '★★': '#ff6d00', '★★★': '#00b0ff', '○○○': '#00b0ff', 'XXX': '#9ca3af' }
// Printed only on sessions that carry a mark: a bar whose two lines agree with its candle gets
// nothing, exactly as the Pine label adds these lines only when a state fires. The two letters
// are ALWAYS printed with the marks ("D·D+ ★", "U·D+ ★★") — the TradingView label shows both
// lines on every bar, and the user asked for that reading back (2026-09-06, after briefly
// hiding repeated letters).
//
// BOTH counting modes are printed, V first then all (user, 2026-09-10). They are not two views of
// one number: measured over 3,652,833 sessions the marks differ on 55.0 % and the UDN letters
// invert outright on 13.0 %. A switch showing one of them hid a contradictory reading on most
// bars, so the line carries both and labels which is which.
const lbalOne = (h, mode) => {
  const udn = lbalPick(h, 'udn', mode), udnC = lbalPick(h, 'udn_c', mode), mk = lbalPick(h, 'marks', mode)
  if (!udn) return ''
  const marks = String(mk || '').split(' ').filter(Boolean)
    .map(m => `<span style="color:${LBAL_COLOR[m] || '#fff'};font-weight:700;">${m}</span>`).join(' ')
  return `<span style="opacity:.55;">${mode === 'V' ? 'V' : 'a'}</span> `
       + `<span style="opacity:.7;">${udn}·${udnC}+</span>${marks ? ' ' + marks : ''}`
}
const lbalLineHtml = (h) => {
  const v = lbalOne(h, 'V'), a = lbalOne(h, 'ALL')
  if (!v && !a) return ''
  return [v, a].filter(Boolean).join('<span style="opacity:.3;"> │ </span>')
}

// L-VX overlay line — the "260906_WLNBB_L34_L46_VX_CHART" Pine script, ported: the daily L34 / L46
// graded V (volume > SMA20) · VL / VH (a lower TF echoes the plain / V label) · VX (15m AND 60m
// both echo). Printed from tier V upward in the script's own colour ladder; the plain daily
// L34 / L46 already sits in the code line. Descriptive only — never a ranking input.
const LVX_COLOR = {
  L34V: '#00e676', L34VL: '#00c853', L34VH: '#00ff9c', L34VX: '#64dd17',
  L46V: '#ff1744', L46VL: '#d50000', L46VH: '#ff6d00', L46VX: '#ff3d00',
}
const lvxLineHtml = (h) => {
  if (!h?.lvx_label || !(h.lvx_tier >= 1)) return ''
  return `<span style="color:${LVX_COLOR[h.lvx_label] || '#fff'};font-weight:700;">${h.lvx_label}</span>`
}

// OVD daily-map overlay line — the "260904_OVD_4_VOLUME_LOGICS_DAILY_MAP" Pine script ported for
// display: OB opening build · RC prior-HV reclaim · CD close dominance · HO close→open handoff
// (·30 / ·60 windows) · NM? near-miss proxy, in the script's marker colours. Descriptive only —
// the sealed OVD research family closed 0 BUILD / 0 VETO.
const OVD_COLOR = {
  'OB·30': '#00e5ff', 'OB·60': '#2962ff', 'RC·30': '#c6ff00', 'RC·60': '#00c853',
  'CD·30': '#ff9800', 'CD·60': '#ff1744', 'HO·30': '#e040fb', 'HO·60': '#7c4dff', 'NM?': '#ffea00',
}
const ovdLineHtml = (h) => {
  if (!h?.ovdmap_tokens) return ''
  return String(h.ovdmap_tokens).split(' ').filter(Boolean)
    .map(t => `<span style="color:${OVD_COLOR[t] || '#fff'};font-weight:700;">${t}</span>`).join(' ')
}

// VOL7 overlay line — the "260829 • 7-Level Volume MR + Sigma" Pine script ported for display:
// "M4·σ5" = median-ratio level (primary) · sigma level (comparison), then the marks in the script's
// marker colours (Σ+/MR+ divergence, ▲+2 ▼−2 skips, ◆+3 ◆−3 big jumps, VB2, SHIFT↑/↓). Printed when a
// mark fires or the MR level is M5/M6 (the script's B/VB — NOT the app's WLNBB bucket). Descriptive only.
const VOL7_MARK_COLOR = {
  'M0': '#9e9e9e', 'MR+': '#00e5ff', 'Σ+': '#ff9100', '▲+2': '#c6ff00', '▼−2': '#ff5252', '◆+3': '#76ff03', '◆−3': '#ff1744',
  'VB2': '#ce93d8', 'SHIFT↑': '#76ff03', 'SHIFT↓': '#ff1744',
}
const VOL7_LEVEL_COLOR = ['#9e9e9e', '#5c6bc0', '#26c6da', '#66bb6a', '#ffee58', '#ff9800', '#ff1744']
const vol7LineHtml = (h) => {
  if (!h?.vol7_label) return ''
  const marks = String(h.vol7_marks || '').split(' ').filter(Boolean)
  if (!marks.length && !(h.vol7_mr >= 5)) return ''
  const lvl = `<span style="color:${VOL7_LEVEL_COLOR[h.vol7_mr] || '#fff'};font-weight:${h.vol7_mr >= 5 ? 700 : 400};opacity:${h.vol7_mr >= 5 ? 1 : .75};">${h.vol7_label}</span>`
  const mk = marks.map(m => `<span style="color:${VOL7_MARK_COLOR[m] || '#fff'};font-weight:700;">${m}</span>`).join(' ')
  return mk ? `${lvl} ${mk}` : lvl
}
const isIntradayTf = (tf) => ['30m', '15m', '1h', '4h'].includes(tf)
const isDbTf       = (tf) => tf === '1d' || tf === '1w'

// Empty bars of right-edge padding so the latest candle isn't pinned to the
// right border (easier to read the most recent bars). fitContent() alone glues
// the last bar to the edge, so we fit then extend the logical range rightward.
const RIGHT_PAD_BARS = 4
const fitContentPadded = (chart) => {
  const ts = chart?.timeScale?.()
  if (!ts) return
  ts.fitContent()
  const r = ts.getVisibleLogicalRange()
  if (r) ts.setVisibleLogicalRange({ from: r.from, to: r.to + RIGHT_PAD_BARS })
}

// The app scales everything with CSS `zoom` on <body> (index.css, 1.15). lightweight-charts maps the mouse
// with clientX − getBoundingClientRect(), which under CSS zoom lands ~15 % right of the pointer, growing with
// distance from the chart's left edge (user 2026-10-11: "cursor does not match the click"). The chart
// layers therefore sit in a wrapper zoomed back to 1 and are sized ×Z, so they look the same and the
// crosshair / clicks land exactly under the pointer.
const bodyZoom = () => {
  try { return parseFloat(getComputedStyle(document.body).zoom) || 1 } catch { return 1 }
}

// lightweight-charts requires STRICTLY ascending, unique timestamps — drop any
// adjacent duplicate (intraday feeds occasionally repeat a bar's timestamp).
const dedupeByTime = (arr) => {
  const out = []
  let last
  for (const x of arr) { if (x.time === last) continue; out.push(x); last = x.time }
  return out
}

// ═══════════════════════════════════════════════════════════════════════════════
// Unified candlestick chart used everywhere a price chart appears.
//
// HYBRID data source (decided with the user, 2026-05-31):
//   • tf === '1d'  → Studio DB (api.studioBars) → full 6-line code overlay
//                    (these are the EXACT codes the Sequence Builder matches).
//                    Falls back to live signals if the ticker isn't in the DB.
//   • intraday / weekly → live signals (api.signals) → signal arrow markers,
//                    no code overlay (those codes only exist for daily DB bars).
//
// Props let each host configure the chrome:
//   showToolbar     header row (title · legend · codes toggle · bar selector)
//   showBarSelector the 120-1000 dropdown inside the toolbar
//   showFooter      the "data straight from DB" caption
//   showSector      fetch + show the sector chip in the title
//   interactive     allow pan / zoom (off for hover popups)
//   bare            render ONLY the chart body (no toolbar/footer/border) —
//                   for hosts that supply their own header (screener popups)
// ═══════════════════════════════════════════════════════════════════════════════
export default function CodeCandleChart({
  ticker,
  tf = '1d',
  height = 460,
  initialLimit = 300,
  showToolbar = true,
  showBarSelector = true,
  showFooter = false,
  showSector = false,
  interactive = true,
  bare = false,
  codes = false,         // initial state of the code overlay — OFF by default; toggle on when needed
  // The four display-layer lines start OFF everywhere (user, 2026-09-07: "superchartis chatvirtvisas
  // eseni gatishuli iyos yvela defoltad"); each has its own toolbar checkbox. Hover previews pass false explicitly.
  lbal = false,          // ★ L-BAL line (UDN·UDN+ + marks)
  lvx = false,           // L-VX line (L34/L46 V·VL·VH·VX)
  ovd = false,           // OVD daily-map line (OB/RC/CD/HO ·30/·60 · NM?)
  vol7 = false,          // VOL7 line (M·σ levels, jumps, VB2, SHIFT)
  onChartReady,
  zoneMarkers,           // [{date, rel}] — external markers to draw on bars (for HV-Zones panel)
  tradeMarkers,          // {signal_date, open_date, close_date, entry, exit} — focused journal trade
  tradeHistory,          // [{open_date, close_date, pnl}] — ALL journal trades on this ticker (B/S arrows)
  zoneSource = 'hv',     // 'hv' (cyan) | 'gann' (amber) | 'spike' (🔁 Spike-Zones) | 'spikert' (↩️ spike-bar retest) — which zone overlay to draw
  zoneQuery = '',        // query string appended to the zone fetch (Spike-Zones passes its scan parameters)
  dbIntraday = false,    // 1h / 4h from the Studio tf DB instead of the live feed (Spike-Zones 1H)
  sidePanelExtras = null,// optional JSX rendered in the fullscreen side panel
                         // (parent supplies its own settings/controls)
  highlightTime = null,  // Superchart date link: a bar's date ('YYYY-MM-DD' / intraday stamp) → yellow column
  onBarClick,            // (key) => … — a click on a candle reports its time ('YYYY-MM-DD' or unix seconds)
  overlayLines = null,   // [{points: [{time, value}], color, width, style, title}] — straight segments drawn by the parent (△ Triangles)
  clouds = null,         // ☁️ [{start, end, color, edge, label}] — analytics situation zones, shaded behind the candles (1D)
  cloudMarks = null,     // ☁️ [{time, color, text}] — the situation's code fires (inside / outside a zone)
  noteMarks = null,      // [{time, position, shape, color, text}] — small parent-supplied notes (⚠ U64 late-entry warning)
  stepMarks = null,      // [{time, price, below, n, color, hollow}] — numbered circles (🚩 Focus ①②③④), drawn by StepBadges
  cloudMin = 0,          // ☁️ 0 = every cloud full height; K ≥ 1 = one thin lane per situation on top + full-height shade where ≥ K overlap
}) {
  const containerRef = useRef(null)
  const badgesRef = useRef(null)                 // StepBadges of the current series
  const overlayRef   = useRef(null)
  const chartRef     = useRef(null)
  const seriesRef    = useRef(null)
  const volRef       = useRef(null)
  const signalsRef   = useRef([])           // [{time, low, high, isBull, neutral, lines, vol}]
  const showCodesRef = useRef(codes)
  // ⚛ physics strip — ONE line per bar, not a stack. Follows the 260814_PHYS script's own
  // default: only bars where something is NOT normal. Every bar carries physics, so drawing
  // all of them would paper the chart with RN·C1·H1·M1·E1·K0 and hide the ones that matter.
  const showPhysRef = useRef(false)
  // ★ L-BAL line (UDN·UDN+ + agreement marks) — on by default, 1d DB charts only. The map is
  // keyed by date and tagged with its ticker so a slow fetch can never paint the previous
  // ticker's marks onto the rows of the next one.
  const showLbalRef = useRef(lbal)
  const lbalRef = useRef({ ticker: null, map: {} })
  const showLvxRef = useRef(lvx)
  const lvxRef = useRef({ ticker: null, map: {} })
  const showOvdRef = useRef(ovd)
  const ovdRef = useRef({ ticker: null, map: {} })
  const showVol7Ref = useRef(vol7)
  const vol7Ref = useRef({ ticker: null, map: {} })
  const tickerRef = useRef(null)
  const rowsRef = useRef([])
  const zoneLinesRef = useRef([])           // active priceLines for HV-zone overlay
  const tradeLinesRef = useRef([])          // active priceLines for journal entry/exit overlay
  const histLinesRef = useRef([])           // grey/white history overlay (HV + Gann, merged)
  const volClassLinesRef = useRef([])       // VB (red) / W (grey-dotted) volume-class overlay
  const candlesRef   = useRef([])           // base candles (no zone colors) — re-recolored on zone change
  const [hvZones, setHvZones] = useState([]) // for tiny "HV-Zone" info badge
  const [showZones, setShowZones] = useState(true)
  const [dataTick, setDataTick] = useState(0) // bumps after each setData → re-applies markers (data-load clears them)
  // Independent history pickers — user can show grey HV history and lime Gann
  // pivots at the same time on ANY chart, regardless of zoneSource.
  const [historyHvTier,   setHistoryHvTier]   = useState(0)   // 0/2/5/10 vol multiple
  const [historyGannTier, setHistoryGannTier] = useState(0)   // 0/5/10/20 pivot radius
  const [historyHvCount,   setHistoryHvCount]   = useState(0)
  const [historyGannCount, setHistoryGannCount] = useState(0)
  // When on, draw ONLY the white confluence lines (HV ∩ Gann) and hide the grey
  // HV-only / Gann-only lines — de-clutters the chart to just the strong levels.
  const [confluenceOnly, setConfluenceOnly] = useState(false)
  // Volume-class overlays — lines at high/low of VB ("Very Big") and W ("Weak")
  // bars. Independent toggles, both can be on. VB = red solid, W = grey dotted.
  const [showVB, setShowVB] = useState(false)
  const [showW,  setShowW]  = useState(false)
  const [vbCount, setVbCount] = useState(0)
  const [showVBb, setShowVBb] = useState(false)   // VB bars, BODY edges (open/close) instead of wicks — additive mode (2026-10-21)
  const [vbbCount, setVbbCount] = useState(0)
  const [showB, setShowB] = useState(false)       // B-bucket (SMA20+σ) BODY zones, lighter (2026-10-22)
  const [bCount, setBCount] = useState(0)
  const [peakOnly, setPeakOnly] = useState(false) // only bars that are the 20-bar volume high, a new peak within 5 bars replaces the previous (Pine 261021_VBB_RETEST)
  const [wCount,  setWCount]  = useState(0)
  // "Recent N" limiter — draw only the most recent N occurrences of EACH
  // overlay signal (HV / Gann / VB / W). 0 = show all (default).
  const [recentN, setRecentN] = useState(0)
  // Insider buys (SEC Form 4, open-market purchases) — gold ★ marker on the bar.
  const [showInsider,  setShowInsider]  = useState(false)
  const [insiderMarks, setInsiderMarks] = useState([])
  const [insiderLoading, setInsiderLoading] = useState(false)
  // Capit→Atom historical markers — 🔥 capitulation + ⚛ atomic gap-up overlays.
  const [showCapitAtom,    setShowCapitAtom]    = useState(false)
  const [capitAtomMarks,   setCapitAtomMarks]   = useState(null)   // {capit:[], atom:[]}
  const [capitAtomLoading, setCapitAtomLoading] = useState(false)
  // (2026-08-04) The five legacy sequence overlays — T-Z-T4 · T-T-T6 · T1-seq · T3·35 ·
  // T9·35 — were REMOVED after a path-sim audit: every variant had a negative median and
  // failed the 4/6-year gate; two were backwards (the shipped RSI≥60 gate on T-Z-T4 and
  // the RSI<35 gate on T3 both made their base signal WORSE). See check_legacy_seq.py.
  // Edge-board setup markers — where the validated Edge setups fired (spring/g3/core/family).
  const [showEdge,    setShowEdge]    = useState(false)
  const [showSeq5,    setShowSeq5]    = useState(false)  // 🟡 the five 2026-08-04 sequence edges
  const [seqMarks,    setSeqMarks]    = useState(null)   // [{date, code}]
  const [edgeMarks,   setEdgeMarks]   = useState(null)   // [{date, setup}]
  // PT5 · Preview T5 — HISTORICAL research preview over the frozen T5 research. NOT a new
  // trading rule, NOT forward validation. Default shows only signal_session <= 2026-08-20
  // (the official prospective cutoff); post-cutoff is OBSERVATIONAL MODE behind its own toggle.
  const [showPt5,   setShowPt5]   = useState(false)
  const [ptFamily,  setPtFamily]  = useState('T5')    // T5|T9|T3|T1|ALL
  const [ptMeta,    setPtMeta]    = useState(null)    // server-derived phase availability
  const [pt5Post,   setPt5Post]   = useState(false)   // "Show post-cutoff PT5" — default OFF
  const [pt5Marks,  setPt5Marks]  = useState(null)
  const [pt5Hover,  setPt5Hover]  = useState(null)    // crosshair-selected PT5 detail
  const pt5MapRef = useRef({})
  // 🌀 SC-SUPER markers — bars where an Edge setup fired in the Wyckoff SC zone (±5% support).
  const [showScSuper, setShowScSuper] = useState(false)
  const [scSuperMarks, setScSuperMarks] = useState(null) // [{date, setup}] filtered to sc_super
  // 📐 MTF-EMA markers — SMX/RGTI multi-tf EMA-stack fires (15m·1h·4h geometry, EOD).
  const [showMtfEma, setShowMtfEma] = useState(false)
  const [mtfEmaMarks, setMtfEmaMarks] = useState(null)   // [{date, variant}]
  const [edgeLoading, setEdgeLoading] = useState(false)
  // Pre-pump setup markers — orange triangle above bar when setup score fires.
  const [showPumpSetup,    setShowPumpSetup]    = useState(false)
  const [pumpSetupMarks,   setPumpSetupMarks]   = useState(null)   // {marks:[]}
  const [pumpSetupLoading, setPumpSetupLoading] = useState(false)
  // 🗺 Landscape — volume-at-price mode as a line, and bars with thin air overhead.
  // Ships WITH its measured verdict: no standalone edge (FREE FLIGHT died twice at the declared
  // gate). It is drawn because the nine lines do not carry it — position R² 0.086 out of sample
  // — and because "worthless alone" is not "worthless": this book's MTF-EMA stack and 🏆RS gate
  // are both weak standalone and useful as conditioners. Whether a void conditions an edge is
  // the measurement that comes next; the overlay is how one would notice it.
  const [showLand, setShowLand] = useState(false)
  const [landData, setLandData] = useState(null)
  const [landLoading, setLandLoading] = useState(false)
  const landLinesRef = useRef([])
  // Zone events overlay — EXIT/RETEST markers (+ T/Z-flip ✓) from the Zone Edge analysis.
  const [showZoneEvents, setShowZoneEvents] = useState(false)
  const [zoneEvents, setZoneEvents] = useState([])
  // Fibonacci overlays — macro (5Y low→high) and swing (visible range). Two buttons.
  const [showFibMacro, setShowFibMacro] = useState(false)
  const [showFibSwing, setShowFibSwing] = useState(false)
  const fibLinesRef = useRef([])
  // 🏛 13F institutional holders (SEC 13F, quarterly) — table under the chart. Descriptive only (CROWD_13F_V1 / CROWD_RESID_V1 NULL).
  const [show13f, setShow13f] = useState(false)
  const [inst13f, setInst13f] = useState(null)
  useEffect(() => {
    if (!show13f || !ticker) { setInst13f(null); return }
    let dead = false
    fetch(`/api/journal/inst13f/${encodeURIComponent(ticker)}?n=12`).then(r => r.json())
      .then(d => { if (!dead) setInst13f(d?.rows || []) }).catch(() => { if (!dead) setInst13f([]) })
    return () => { dead = true }
  }, [ticker, show13f])
  // 💠 GEX (options gamma-exposure) level overlay — isolated options module (2026-07-22).
  const [showGex, setShowGex] = useState(false)
  const [gexInfo, setGexInfo] = useState(null)   // {available, regime, atm_iv, ...} for the badge
  const [gexExp, setGexExp] = useState('')       // '' = aggregate ≤45DTE · else a YYYY-MM-DD expiry
  const gexLinesRef = useRef([])
  // 📐 price cone (CONE_CAL_V1 calibrated 2026-12-20): 50 % / 80 % ranges 5..30 sessions ahead
  const [showCone, setShowCone] = useState(false)
  const [coneInfo, setConeInfo] = useState(null)
  const coneSeriesRef = useRef([])

  // Gann parallel grid overlay
  const [showGannGrid, setShowGannGrid] = useState(false)
  const [gannGridLoading, setGannGridLoading] = useState(false)
  const gannGridSeriesRef = useRef([])
  const [showTrendlines, setShowTrendlines] = useState(false)
  const [tlLoading, setTlLoading] = useState(false)
  const [tlHeadline, setTlHeadline] = useState(null)
  const tlSeriesRef = useRef([])
  const ovlSeriesRef = useRef([])           // △ parent overlayLines
  // 🧩 Structure layer (2026-12-06): base box ▭ + △ triangle + ╲ sloped pivot lines and one mark listing what broke together
  const [showStruct, setShowStruct] = useState(false)
  const [structWin, setStructWin] = useState(() => { try { return Number(localStorage.getItem('chart.structWin')) || 3 } catch { return 3 } })
  const [structLoading, setStructLoading] = useState(false)
  const [structMarks, setStructMarks] = useState([])
  // 〽️ EW (2026-12-11, user "vaswavlot fibonachi … calke grafikzec iyos gamoCenis saShualeba"): today's automatic Elliott count —
  // zigzag pivots with HH / HL / LH / LL, the current count's wave numbers, Fibonacci zones, the invalidation line and the likely
  // next swing (backend/elliott.py, /api/elliott). 1D and 1W. Pivots sit on their pivot bars = today's view; per-bar history is the
  // Superchart 〽️ EW row (known at each bar's close). Description only.
  const [showEW, setShowEW] = useState(false)
  const [showMT, setShowMT] = useState(false)     // ⏱ market-time panel (volume clock, 2026-12-12)
  const volsRef = useRef([])                        // the volume rows of the loaded bars (for ⏱)
  const [ewK, pickEwK] = useEwK()                  // 2× / 3× ATR, shared with the Superchart row and Ultra
  const [ew, setEw] = useState(null)
  const ewLinesRef = useRef([])
  const ewSeriesRef = useRef(null)
  const ewZigRef = useRef(null)
  const structSeriesRef = useRef([])
  // ⬇ ACC_TR step zones (2026-10-25): dashed segment at each ACC_TR onset's low, until the next step (or 60 bars)
  const [showAcc, setShowAcc] = useState(false)
  const accSeriesRef = useRef([])

  // Fullscreen toggle — wraps chart + side data panel.
  const [fullscreen, setFullscreen] = useState(false)
  useEffect(() => {
    if (!fullscreen) return
    const onKey = e => { if (e.key === 'Escape') setFullscreen(false) }
    window.addEventListener('keydown', onKey)
    document.body.style.overflow = 'hidden'
    return () => {
      window.removeEventListener('keydown', onKey)
      document.body.style.overflow = ''
    }
  }, [fullscreen])
  // Explicitly resize the chart on fullscreen change — autoSize sometimes
  // misses the layout transition (CSS hasn't applied yet on the same tick).
  useEffect(() => {
    if (!chartRef.current || !containerRef.current) return
    const apply = () => {
      const el = containerRef.current
      if (!el || !chartRef.current) return
      try {
        chartRef.current.applyOptions({ width: el.clientWidth, height: el.clientHeight })
        fitContentPadded(chartRef.current)
      } catch {}
    }
    const r1 = requestAnimationFrame(apply)
    const t1 = setTimeout(apply, 60)   // catch any late CSS transition
    const t2 = setTimeout(apply, 200)
    return () => { cancelAnimationFrame(r1); clearTimeout(t1); clearTimeout(t2) }
  }, [fullscreen])

  // Re-apply zone colors over the stored candles. Trigger-bar = colored
  // candle/border/wick; everything else uses the default green/red.
  const applyZoneColors = useCallback((zones) => {
    const series = seriesRef.current
    if (!series || !candlesRef.current.length) return
    if (!zones?.length) { try { series.setData(candlesRef.current) } catch {} ; return }
    const colorByDate = new Map()
    // intraday candles key on unix seconds; zone dates come as 'YYYY-MM-DD HH:MM' UTC
    const k = typeof candlesRef.current[0]?.time === 'number'
      ? (d) => Math.floor(Date.parse(String(d).replace(' ', 'T').slice(0, 16) + ':00Z') / 1000) : (d) => d
    for (const z of zones) {
      if (z.trigger_date) colorByDate.set(k(z.trigger_date), z._color)
      for (const d of (z.spike_dates || [])) colorByDate.set(k(d), z._color)   // Spike-Zones: every episode bar
    }
    const recoloured = candlesRef.current.map(c => {
      const col = colorByDate.get(c.time)
      return col ? { ...c, color: col, borderColor: col, wickColor: col } : c
    })
    try { series.setData(recoloured) } catch {}
  }, [])
  const [limit, setLimit]     = useState(initialLimit)
  const [showCodes, setShowCodes] = useState(codes)
  const [showPhys, setShowPhys] = useState(false)
  const [showLbal, setShowLbal] = useState(lbal)    // ★ L-BAL line (UDN·UDN+ + marks), 1d only
  const [lbalN, setLbalN] = useState(null)          // sessions with an L-BAL state on this chart
  const [showLvx, setShowLvx] = useState(lvx)       // L-VX line (L34/L46 V·VL·VH·VX), 1d only
  const [lvxN, setLvxN] = useState(null)            // graded (tier ≥ V) sessions on this chart
  const [showOvd, setShowOvd] = useState(ovd)       // OVD daily-map line, 1d only
  const [ovdN, setOvdN] = useState(null)            // token days on this chart
  const [showVol7, setShowVol7] = useState(vol7)    // VOL7 line, 1d only
  const [vol7N, setVol7N] = useState(null)          // printed VOL7 bars on this chart
  const [physMode, setPhysMode] = useState('rare')   // rare | ra | all
  const [error, setError]     = useState(null)
  const [loading, setLoading] = useState(false)
  const [meta, setMeta]       = useState(null) // {n, dmin, dmax, src}
  const [sector, setSector]   = useState(null)
  const [coName, setCoName]   = useState(null) // company full name, same /api/ticker-info call

  const intraday = isIntradayTf(tf)
  const useDb    = isDbTf(tf) || (dbIntraday && (tf === '1h' || tf === '4h'))   // 1d + 1w → Studio DB; intraday → live signals

  // The strip. Normal values are dropped on purpose: RN·C1·H1·M1·E1·K0 is the majority of bars
  // and printing it is the same as printing nothing, except it costs the reader attention.
  // Wyckoff shows only its EVENTS — MARKUP/MKDN sit on most bars and are regime, not signal.
  // EVENTS are printed on the bar they happen. REGIMES are printed on the bar they CHANGE.
  //
  // The first draft ignored that distinction and put a strip on 1,307 of 1,309 bars: K1
  // (|stretch| ≥ 1 ATR) and S3 (full EMA alignment) persist for weeks, so printing them every
  // bar restates the same fact hundreds of times and buries the events between them. A strip
  // that marks every bar marks nothing.
  // WHAT GOES IN THE STRIP WAS MEASURED, NOT GUESSED. Density over sp500, 8.7M bars:
  //
  //     S3 full resonance   57.1%      K1 ordinary stretch  45.6%
  //     E2 or ★             32.5%      RA absorbed effort   24.9%
  //     M2 heavy trend      19.6%      AD ★/★★/★A            6.8%
  //     gap G3               3.7%      K2 past the limit     3.6%
  //     E★ release           2.5%      Wyckoff events        1.9%
  //
  // R, E and M are three-way splits around a rolling median, so "not the middle" is two thirds
  // of every chart by construction — they are not extremes. S3 and K1 are regimes that hold for
  // weeks, and printing their transitions is no better: K oscillates across ±1 ATR every few
  // bars, so its transitions are as frequent as the bars themselves. Three drafts each papered
  // 77-93% of the chart before this was measured rather than estimated.
  //
  // DEFAULT = the rare set, 16.8% of bars — roughly one strip per week of trading:
  //     E★ release · K2 past the elastic limit · AD flip · G3 gap · Wyckoff event
  // "+RA" adds absorbed effort (24.9%) → 38.2%, because it is the book's first confluence law
  // and is worth seeing even though it is common. "all" shows everything.
  const physStrip = (r, prev, mode) => {
    if (!r) return ''
    const all = mode === 'all'
    const p = []
    // rare events — always
    if ((r.phys_e || '').includes('★')) p.push(r.phys_e)
    if ((r.phys_k || '').startsWith('K2')) p.push(r.phys_k)
    if (r.phys_ad) p.push(r.phys_ad)
    if (r.phys_gap_true === 'G3') p.push('gG3')
    if (['SPRING', 'SPRING★', 'UTAD', 'SOS★'].includes(r.phys_wyc)) p.push(r.phys_wyc)
    // absorbed effort — common, and the one common state worth the space
    if (r.phys_r === 'RA' && (mode === 'ra' || all)) {
      p.push('RA' + (r.phys_regime ? '·' + r.phys_regime : ''))
    }
    if (all) {
      const chg = (f) => !prev || r[f] !== prev[f]
      if (r.phys_r && r.phys_r !== 'RA') p.push(r.phys_r + (r.phys_regime ? '·' + r.phys_regime : ''))
      if (r.phys_m) p.push(r.phys_m)
      if (r.phys_e && !r.phys_e.includes('★')) p.push(r.phys_e)
      if (r.phys_k && !r.phys_k.startsWith('K2')) p.push(r.phys_k)
      if (r.phys_c) p.push(r.phys_c)
      if (r.phys_h) p.push(r.phys_h)
      if (r.phys_s && chg('phys_s')) p.push(r.phys_s)
      if (r.phys_gap_true && r.phys_gap_true !== 'G3') p.push('g' + r.phys_gap_true)
    }
    return p.join(' ')
  }

  // colour by what dominates, same priority the Pine pane uses
  const physColor = (r) => {
    if (!r) return '#93c5fd'
    if (r.phys_e_release) return '#c084fc'                       // spring released
    if ((r.phys_k || '').startsWith('K2')) return '#f87171'       // past the elastic limit
    if (r.phys_e === 'E2') return '#fbbf24'                       // loaded
    if (r.phys_s === 'S3U') return '#4ade80'
    if (r.phys_s === 'S3D') return '#fca5a5'
    if (r.phys_m === 'M2') return '#60a5fa'                       // heavy fast trend
    return '#93c5fd'
  }

  // ── per-bar 6-line code overlay (positioned imperatively from the coordinate
  //    API so it tracks pan / zoom / resize). Only populated for DB (1d) data. ──
  const renderOverlay = useCallback(() => {
    const ov = overlayRef.current, chart = chartRef.current, series = seriesRef.current
    if (!ov || !chart || !series) return
    ov.innerHTML = ''
    if (!showCodesRef.current && !showPhysRef.current && !showLbalRef.current && !showLvxRef.current && !showOvdRef.current && !showVol7Ref.current) return
    const ts = chart.timeScale()
    const fz = Math.round(12 * bodyZoom())
    for (const s of signalsRef.current) {
      const x = ts.timeToCoordinate(s.time)
      if (x == null) continue
      const below = s.isBull || s.neutral
      const y = series.priceToCoordinate(below ? s.low : s.high)
      if (y == null) continue
      const el = document.createElement('div')
      el.style.cssText =
        'position:absolute;text-align:center;line-height:1.1;font-family:ui-monospace,monospace;'
        + `font-size:${fz}px;white-space:nowrap;pointer-events:none;padding:1px 3px;border-radius:3px;`
        + 'background:rgba(3,7,18,0.55);color:#ffffff;'
      el.style.left = x + 'px'
      el.style.top  = y + 'px'
      el.style.transform = below
        ? 'translate(-50%, 10px)'
        : 'translate(-50%, calc(-100% - 10px))'
      const codeHtml = showCodesRef.current
        ? s.lines.map((l, i) =>
            `<div style="${i === 0 ? 'font-weight:700;' : 'opacity:.9;'}">${l}</div>`).join('')
          + (s.vol ? `<div style="font-weight:700;">${s.vol}</div>` : '')
        : ''
      const physHtml = (showPhysRef.current && s.phys)
        ? `<div style="color:${s.physColor};letter-spacing:-.2px;">${s.phys}</div>` : ''
      const lbalHtml = (showLbalRef.current && s.lbal)
        ? `<div style="letter-spacing:-.2px;">${s.lbal}</div>` : ''
      const lvxHtml = (showLvxRef.current && s.lvx)
        ? `<div style="letter-spacing:-.2px;">${s.lvx}</div>` : ''
      const ovdHtml = (showOvdRef.current && s.ovd)
        ? `<div style="letter-spacing:-.2px;">${s.ovd}</div>` : ''
      const vol7Html = (showVol7Ref.current && s.vol7)
        ? `<div style="letter-spacing:-.2px;">${s.vol7}</div>` : ''
      if (!codeHtml && !physHtml && !lbalHtml && !lvxHtml && !ovdHtml && !vol7Html) continue
      el.innerHTML = codeHtml + physHtml + lbalHtml + lvxHtml + ovdHtml + vol7Html
      ov.appendChild(el)
    }
  }, [])

  // Merge the L-BAL, L-VX and OVD maps into the overlay objects. A bar that carries no code line
  // still gets an overlay object when it has a state, so the lines print on every session the way
  // the TradingView labels do. Safe to call before any fetch has returned.
  const applyLbal = useCallback(() => {
    const pick = (ref) => (ref.current.ticker && ref.current.ticker === tickerRef.current) ? ref.current.map : {}
    const m = pick(lbalRef), mx = pick(lvxRef), mo = pick(ovdRef), mv = pick(vol7Ref)
    const rows = rowsRef.current || []
    if (rows.length) {
      const have = new Map(signalsRef.current.map(s => [s.time, s]))
      for (const r of rows) {
        const time = fmtDate(r.date)
        const hit = m[time], hx = mx[time], ho = mo[time], hv = mv[time]
        const lb = hit ? lbalLineHtml(hit) : '', lx = hx ? lvxLineHtml(hx) : '', lo = ho ? ovdLineHtml(ho) : '', lv = hv ? vol7LineHtml(hv) : ''
        const s = have.get(time)
        if (s) { s.lbal = lb; s.lvx = lx; s.ovd = lo; s.vol7 = lv; continue }
        if (!lb && !lx && !lo && !lv) continue
        const ns = { time, low: +r.low, high: +r.high, isBull: +r.close >= +r.open, neutral: true,
                     lines: [], vol: '', phys: '', physColor: '', lbal: lb, lvx: lx, ovd: lo, vol7: lv }
        signalsRef.current.push(ns); have.set(time, ns)
      }
    }
    renderOverlay()
  }, [renderOverlay])

  // optional sector chip + company full name (one call, backend-cached)
  useEffect(() => {
    if (!showSector || !ticker) { setSector(null); setCoName(null); return }
    api.tickerInfo(ticker)
      .then(d => {
        setSector(d?.sector || null)
        // the API falls back to the ticker itself when it has no name — don't echo it
        setCoName(d?.name && d.name !== ticker ? d.name : null)
      })
      .catch(() => {})
  }, [ticker, showSector])

  // ↕ price-axis wheel zoom state (user 2026-12-10): the manual price range while the scale is stretched / squeezed
  const priceZoomRef = useRef({ range: null })

  // init chart once
  useEffect(() => {
    if (!containerRef.current) return
    const chart = createChartEx(containerRef.current, new NyTimeScale(), {
      autoSize: true,
      layout: { background: { color: '#030712' }, textColor: '#9ca3af', fontSize: Math.round(12 * bodyZoom()) },
      grid: { vertLines: { visible: false }, horzLines: { visible: false } },
      crosshair: { mode: 1 },
      rightPriceScale: { borderColor: '#374151' },
      timeScale: { borderColor: '#374151', timeVisible: intraday, tickMarkFormatter: nyTick },
      localization: { timeFormatter: crosshairTime },
      width: containerRef.current.clientWidth || 600,
      height,
      handleScroll: interactive,
      handleScale: interactive,
    })
    const series = chart.addCandlestickSeries({
      upColor: '#22c55e', downColor: '#ef4444',
      borderUpColor: '#22c55e', borderDownColor: '#ef4444',
      wickUpColor: '#22c55e', wickDownColor: '#ef4444',
    })
    const vol = chart.addHistogramSeries({
      priceFormat: { type: 'volume' }, priceScaleId: 'vol', color: '#374151',
    })
    chart.priceScale('vol').applyOptions({ scaleMargins: { top: 0.85, bottom: 0 } })
    chart.timeScale().subscribeVisibleLogicalRangeChange(() => renderOverlay())

    // ↕ price-axis zoom like TradingView (user 2026-12-10: "rogor tradinviewshi … fasis zolshi ori titit zemot qvemot mozraobisas
    // grafikic iSleba mchidrovdeba"): a two-finger / wheel scroll OVER THE PRICE SCALE stretches or squeezes the chart vertically
    // around the middle of the view (log scale: around the geometric middle); double-click on the price scale = back to auto-fit.
    // The wheel anywhere else keeps the library's time zoom. Range is fed through autoscaleInfoProvider so panning keeps it.
    const pzProvider = (orig) => {
      const r = priceZoomRef.current.range
      return r ? { priceRange: { minValue: r.lo, maxValue: r.hi } } : orig()
    }
    series.applyOptions({ autoscaleInfoProvider: pzProvider })
    const overPriceAxis = (e) => {
      const el = containerRef.current
      if (!el) return false
      const rect = el.getBoundingClientRect()
      let psw = 0
      try { psw = chart.priceScale('right').width() } catch { return false }
      const w = el.clientWidth || rect.width
      return w > 0 && (e.clientX - rect.left) / rect.width >= (w - psw) / w
    }
    const onPriceWheel = (e) => {
      if (!interactive || !overPriceAxis(e) || Math.abs(e.deltaY) < Math.abs(e.deltaX)) return
      e.preventDefault(); e.stopPropagation()
      const ps = chart.priceScale('right'); const opt = ps.options()
      let H = 0
      try { H = chart.paneSize().height } catch { H = (containerRef.current?.clientHeight || 0) - chart.timeScale().height() }
      if (!(H > 0)) return
      const mt = opt.scaleMargins?.top ?? 0.2, mb = opt.scaleMargins?.bottom ?? 0.1
      // the range the provider must return to reproduce the CURRENT view (also after a drag on the axis)
      let hi = series.coordinateToPrice(mt * H), lo = series.coordinateToPrice((1 - mb) * H)
      if (hi == null || lo == null || !(hi > lo)) return
      const dy = e.deltaMode === 1 ? e.deltaY * 16 : e.deltaY
      const f = Math.exp(Math.max(-80, Math.min(80, dy)) * 0.004)          // up = stretch, down = squeeze
      if (opt.mode === 1 && lo > 0) {
        const mid = Math.sqrt(lo * hi), half = Math.log(hi / lo) / 2 * f
        lo = mid * Math.exp(-half); hi = mid * Math.exp(half)
      } else {
        const mid = (lo + hi) / 2, half = (hi - lo) / 2 * f
        lo = mid - half; hi = mid + half
      }
      priceZoomRef.current.range = { lo, hi }
      ps.applyOptions({ autoScale: true })
      series.applyOptions({ autoscaleInfoProvider: (o) => pzProvider(o) })   // new identity → the scale recomputes now
    }
    const onPriceDblClick = (e) => {
      if (!overPriceAxis(e) || !priceZoomRef.current.range) return
      priceZoomRef.current.range = null
      chart.priceScale('right').applyOptions({ autoScale: true })
      series.applyOptions({ autoscaleInfoProvider: (o) => pzProvider(o) })
    }
    const pzEl = containerRef.current
    pzEl.addEventListener('wheel', onPriceWheel, { passive: false, capture: true })
    pzEl.addEventListener('dblclick', onPriceDblClick, true)

    chartRef.current = chart
    seriesRef.current = series
    volRef.current = vol
    onChartReady?.(chart)

    // ResizeObserver: chart canvas itself is handled by lightweight-charts'
    // autoSize:true; we only need to re-position the code overlays.
    const ro = new ResizeObserver(() => requestAnimationFrame(renderOverlay))
    ro.observe(containerRef.current)

    return () => {
      pzEl.removeEventListener('wheel', onPriceWheel, { capture: true }); pzEl.removeEventListener('dblclick', onPriceDblClick, true)
      ro.disconnect(); chart.remove(); onChartReady?.(null)
    }
    // height / interactive are fixed per mount; tf-driven options are applied below
  }, [])  // eslint-disable-line react-hooks/exhaustive-deps

  // 🟨 Superchart date link (user 2026-10-11): `highlightTime` paints a translucent yellow column over that
  // bar and scrolls it into view (zoom kept); a click on a candle reports its time through `onBarClick`.
  // Hosts that pass neither (scanner thumbnails, popups) are unaffected.
  const hlRef = useRef(null)
  const hlTimeRef = useRef(null)
  const onBarClickRef = useRef(onBarClick)
  onBarClickRef.current = onBarClick
  const intradayRef = useRef(intraday)
  intradayRef.current = intraday
  const renderHighlight = useCallback(() => {
    const el = hlRef.current, chart = chartRef.current
    if (!el) return
    const t = hlTimeRef.current
    const x = (t != null && chart) ? chart.timeScale().timeToCoordinate(t) : null
    if (x == null) { el.style.display = 'none'; return }
    const w = Math.max(6, chart.timeScale().options().barSpacing || 6)
    el.style.display = 'block'; el.style.left = (x - w / 2) + 'px'; el.style.width = w + 'px'
  }, [])
  useEffect(() => {
    // resolve the requested date to a candle of THIS chart — intraday takes the nearest bar, because the
    // chart feed and the Superchart rows can stamp the same bar differently
    const cs = candlesRef.current
    let t = null
    if (highlightTime != null && cs.length) {
      if (intraday) {
        const want = typeof highlightTime === 'number' ? highlightTime
          : Math.floor(new Date(String(highlightTime).replace(' ', 'T')).getTime() / 1000)
        let best = null, bd = Infinity
        for (const c of cs) { const d = Math.abs(c.time - want); if (d < bd) { bd = d; best = c.time } }
        t = bd <= 6 * 3600 ? best : null
      } else {
        const want = String(highlightTime).slice(0, 10)
        t = cs.some(c => c.time === want) ? want : null
      }
    }
    hlTimeRef.current = t
    const chart = chartRef.current
    if (chart && t != null) {
      const ts = chart.timeScale(), r = ts.getVisibleLogicalRange()
      const i = cs.findIndex(c => c.time === t)
      if (r && i >= 0 && (i < r.from + 1 || i > r.to - 1)) {
        const half = (r.to - r.from) / 2
        ts.setVisibleLogicalRange({ from: i - half, to: i + half })
      }
    }
    renderHighlight()
  }, [highlightTime, dataTick, intraday, renderHighlight])
  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const ts = chart.timeScale()
    const onRange = () => renderHighlight()
    const onClick = (p) => {
      // lightweight-charts hands the time back as a string, a {year,month,day} or a unix number depending
      // on what the series held first (a 1h → 1d switch on the same chart returns numbers) — normalise to
      // the chart's own tf: 'YYYY-MM-DD' on daily+, unix seconds intraday.
      const t = p?.time
      let k = typeof t === 'number' ? t : typeof t === 'string' ? t.slice(0, 10)
        : t && t.year ? `${t.year}-${String(t.month).padStart(2, '0')}-${String(t.day).padStart(2, '0')}` : null
      if (k != null && !intradayRef.current && typeof k === 'number') k = new Date(k * 1000).toISOString().slice(0, 10)
      if (k != null && intradayRef.current && typeof k === 'string') k = Math.floor(Date.parse(k + 'T00:00:00Z') / 1000)
      if (k != null) onBarClickRef.current?.(k)
    }
    ts.subscribeVisibleLogicalRangeChange(onRange)
    chart.subscribeClick(onClick)
    const ro = new ResizeObserver(() => requestAnimationFrame(renderHighlight))
    if (containerRef.current) ro.observe(containerRef.current)
    return () => {
      try { ts.unsubscribeVisibleLogicalRangeChange(onRange); chart.unsubscribeClick(onClick) } catch {}
      ro.disconnect()
    }
  }, [renderHighlight])

  // ☁️ analytics situation clouds (user 2026-11-06): days on which an observable structure held, as shaded columns behind
  // the candles; redrawn on scroll / zoom / resize like the yellow date column. Daily times only ('YYYY-MM-DD').
  const cloudsRef = useRef(null)
  const cloudsDataRef = useRef(null)
  const cloudMinRef = useRef(cloudMin)
  const renderClouds = useCallback(() => {
    const el = cloudsRef.current, chart = chartRef.current
    if (!el) return
    el.innerHTML = ''
    const zs = cloudsDataRef.current, cs = candlesRef.current
    if (!zs?.length || !chart || !cs.length || typeof cs[0].time !== 'string') return
    const ts = chart.timeScale(), w = Math.max(3, ts.options().barSpacing || 6)
    const lb = t => { let lo = 0, hi = cs.length; while (lo < hi) { const m = (lo + hi) >> 1; if (cs[m].time < t) lo = m + 1; else hi = m } return lo }
    const K = cloudMinRef.current || 0
    const span = z => { const i0 = lb(z.start), ub = lb(z.end), i1 = ub < cs.length && cs[ub].time === z.end ? ub : ub - 1; return [i0, i1] }
    const box = (i0, i1) => {
      if (i0 >= cs.length || i1 < 0 || i1 < i0) return null
      const x0 = ts.timeToCoordinate(cs[i0].time), x1 = ts.timeToCoordinate(cs[i1].time)
      return x0 == null || x1 == null ? null : [x0 - w / 2, x1 - x0 + w]
    }
    const label = (d, text, color) => {
      const t = document.createElement('div'); t.textContent = text
      t.style.cssText = `position:absolute;top:4px;left:4px;font:600 11px system-ui;color:${color};white-space:nowrap`
      d.appendChild(t)
    }
    if (!K) {
      for (const z of zs) {
        const b = box(...span(z)); if (!b) continue
        const d = document.createElement('div')
        d.style.cssText = `position:absolute;top:0;bottom:0;left:${b[0]}px;width:${b[1]}px;background:${z.color};border-top:3px solid ${z.edge}`
        if (z.label && b[1] > 40) label(d, z.label, z.edge)
        el.appendChild(d)
      }
      return
    }
    // ∑ overlap mode: count distinct situations (lanes) per bar, shade the runs with count ≥ K, lanes as thin strips on top
    const lanes = Math.max(0, ...zs.map(z => z.lane ?? 0)) + 1, LH = 5, top0 = 2 + lanes * (LH + 2)
    const cover = Array.from({ length: lanes }, () => new Uint8Array(cs.length))
    for (const z of zs) {
      const [i0, i1] = span(z); if (i0 >= cs.length || i1 < i0) continue
      cover[z.lane ?? 0].fill(1, Math.max(0, i0), Math.min(cs.length, i1 + 1))
      const b = box(i0, i1); if (!b) continue
      const d = document.createElement('div')
      d.style.cssText = `position:absolute;top:${2 + (z.lane ?? 0) * (LH + 2)}px;height:${LH}px;left:${b[0]}px;width:${b[1]}px;background:${z.edge};border-radius:2px;opacity:.9`
      el.appendChild(d)
    }
    let i = 0
    while (i < cs.length) {
      let n = 0; for (const c of cover) n += c[i]
      if (n < K) { i++; continue }
      let j = i, mx = n
      while (j + 1 < cs.length) { let m = 0; for (const c of cover) m += c[j + 1]; if (m < K) break; j++; mx = Math.max(mx, m) }
      const b = box(i, j)
      if (b) {
        const d = document.createElement('div')
        d.style.cssText = `position:absolute;top:${top0}px;bottom:0;left:${b[0]}px;width:${b[1]}px;background:rgba(130,170,255,0.13);border-top:2px solid #82AAFF`
        if (b[1] > 22) label(d, `∑${mx}`, '#c7d7ff')
        el.appendChild(d)
      }
      i = j + 1
    }
  }, [])
  useEffect(() => { cloudsDataRef.current = clouds; cloudMinRef.current = cloudMin; renderClouds() }, [clouds, cloudMin, dataTick, renderClouds])
  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const ts = chart.timeScale(), on = () => renderClouds()
    ts.subscribeVisibleLogicalRangeChange(on)
    const ro = new ResizeObserver(() => requestAnimationFrame(renderClouds))
    if (containerRef.current) ro.observe(containerRef.current)
    return () => { try { ts.unsubscribeVisibleLogicalRangeChange(on) } catch {} ro.disconnect() }
  }, [renderClouds])

  // load data when ticker / tf / limit changes
  useEffect(() => {
    if (!seriesRef.current || !ticker) return
    let cancelled = false
    setError(null); setLoading(true)
    chartRef.current.applyOptions({ timeScale: { timeVisible: intraday } })
    // clear any stale overlay/markers immediately so a tf switch never shows old codes
    signalsRef.current = []
    if (overlayRef.current) overlayRef.current.innerHTML = ''

    // ── live-signals path (intraday, weekly, or DB-miss fallback) ──
    const loadSignals = (effTf) => api.signals(ticker, effTf, limit).then((rows) => {
      if (cancelled) return
      const intra = isIntradayTf(effTf)
      const toTime = (r) => {
        const d = r.date ?? r.Datetime ?? r.Date
        if (!d) return null
        if (intra) {
          if (typeof d === 'number') return d          // epoch seconds
          const ms = new Date(String(d).replace(' ', 'T')).getTime()
          return isNaN(ms) ? null : Math.floor(ms / 1000)
        }
        return String(d).slice(0, 10)
      }
      const candles = dedupeByTime(rows.filter(r => r.close != null && toTime(r))
        .map(r => ({ time: toTime(r), open: +r.open, high: +r.high, low: +r.low, close: +r.close }))
        .sort((a, b) => (a.time < b.time ? -1 : a.time > b.time ? 1 : 0)))
      const volumes = dedupeByTime(rows.filter(r => r.volume != null && toTime(r))
        .map(r => ({ time: toTime(r), value: +r.volume, color: BUCKET_HEX[r.vol_bucket] ?? '#374151' }))
        .sort((a, b) => (a.time < b.time ? -1 : a.time > b.time ? 1 : 0)))
      // Build the SAME white code overlay from the live feed (no arrows). The
      // full 6-line suffix/body-wick/gap/line5 are DB-enrichment only, so live
      // bars show the lines we have: TZ (sig_name) · L (l_combo) · vol bucket.
      const sigOverlay = []
      for (const r of rows) {
        const t = toTime(r)
        if (t == null || r.close == null) continue
        const tz = r.sig_id > 0 ? (r.sig_name || '') : ''
        const lc = r.l_combo && r.l_combo !== 'NONE' ? r.l_combo : ''
        if (!tz && !lc) continue
        sigOverlay.push({
          time: t, low: +r.low, high: +r.high,
          isBull: !!r.is_bull, neutral: !tz,
          lines: [tz, lc].filter(Boolean), vol: r.vol_bucket || '',
        })
      }
      signalsRef.current = sigOverlay
      candlesRef.current = candles
      seriesRef.current.setData(candles)
      seriesRef.current.setMarkers([])
      setDataTick(t => t + 1)            // re-apply overlay markers after this data load
      volRef.current?.setData(volumes)
      volsRef.current = volumes
      // If zones already loaded before candles, recolour the triggers now.
      if (hvZones?.length) applyZoneColors(hvZones)
      priceZoomRef.current.range = null   // ↕ a new ticker / timeframe starts auto-fitted
      chartRef.current.priceScale('right').applyOptions({ autoScale: true })
      fitContentPadded(chartRef.current)
      requestAnimationFrame(renderOverlay)
      const dmin = candles.length ? fmtDate(rows[0]?.date ?? rows[0]?.Datetime ?? rows[0]?.Date) : null
      setMeta(candles.length ? { n: candles.length, src: 'live', dmin: null, dmax: null } : null)
    })

    // ── DB path (1d) → candles + full 6-line code overlay ──
    // DB timestamps are UTC; intraday candles key on unix seconds, daily+ on 'YYYY-MM-DD'
    const tkey = (d) => intraday ? Math.floor(Date.parse(String(d).replace(' ', 'T').slice(0, 19) + 'Z') / 1000) : fmtDate(d)
    const loadStudio = () => (tf === '1w' ? api.studioWeeklyBars(ticker, limit) : tf === '1d' ? api.studioBars(ticker, limit) : api.studioBars(ticker, limit, tf)).then((rows) => {
      if (cancelled) return
      const byTime = {}
      for (const r of rows) {
        if (r.close == null) continue
        const time = tkey(r.date)
        if (!byTime[time]) byTime[time] = r
      }
      const asc = Object.keys(byTime).sort().map(t => byTime[t])   // unix seconds are all 10 digits → string sort is fine
      if (!asc.length) return loadSignals('1d')      // ticker not in DB → live fallback
      // build a signal-overlay object from a row (DB or live forming bar)
      const mkSig = (r, prev) => {
        const time = tkey(r.date)
        const tz = r.t_sig || r.z_sig
        const suffix = r.composite_full_suffix || r.full_suffix || ''
        const phys = physStrip(r, prev, physMode)
        if (!(tz || r.l_sig || suffix) && !phys) return null
        const lines = [
          tz ? `${tz}${r.l_sig || ''}` : (r.l_sig || ''),
          suffix, r.bar_body_wick || '', r.bar_gap_range || '', r.bar_line5 || '',
        ].filter(Boolean)
        return { time, low: +r.low, high: +r.high, isBull: !!r.t_sig, neutral: !tz, lines,
                 vol: r.vol_bucket || '', phys, physColor: physColor(r) }
      }
      const candles = [], volumes = [], signals = []
      for (let i = 0; i < asc.length; i++) {
        const r = asc[i]
        const time = tkey(r.date)
        candles.push({ time, open: +r.open, high: +r.high, low: +r.low, close: +r.close })
        volumes.push({ time, value: +r.volume || 0, color: BUCKET_HEX[r.vol_bucket] ?? '#374151' })
        const s = mkSig(r, asc[i - 1]); if (s) signals.push(s)
      }
      signalsRef.current = signals
      rowsRef.current = asc
      candlesRef.current = candles
      seriesRef.current.setData(candles)
      seriesRef.current.setMarkers([])
      setDataTick(t => t + 1)            // re-apply overlay markers after this data load
      volRef.current?.setData(volumes)
      volsRef.current = volumes
      if (hvZones?.length) applyZoneColors(hvZones)
      priceZoomRef.current.range = null   // ↕ a new ticker / timeframe starts auto-fitted
      chartRef.current.priceScale('right').applyOptions({ autoScale: true })
      fitContentPadded(chartRef.current)
      applyLbal()                        // ★ L-BAL line, if its map already arrived for this ticker
      requestAnimationFrame(() => { try { fitContentPadded(chartRef.current); renderOverlay() } catch {} })
      setMeta({ n: asc.length, src: 'db', dmin: fmtDate(asc[0].date), dmax: fmtDate(asc[asc.length - 1].date) })

      // ── append today's LIVE forming bar (Massive, 15-min delayed) ──────────
      // Only while the US regular session is open; backend returns [] otherwise.
      const lastDate = fmtDate(asc[asc.length - 1].date)
      if (intraday) return                // the live tail is daily-only
      api.studioLiveTail(ticker, lastDate).then((res) => {
        if (cancelled || !res?.bars?.length) return
        for (const r of res.bars) {
          if (r.close == null) continue
          const time = fmtDate(r.date)
          seriesRef.current.update({ time, open: +r.open, high: +r.high, low: +r.low, close: +r.close })
          volRef.current?.update({ time, value: +r.volume || 0, color: BUCKET_HEX[r.vol_bucket] ?? '#374151' })
          const s = mkSig(r); if (s) signalsRef.current.push(s)
        }
        const lr = res.bars[res.bars.length - 1]
        fitContentPadded(chartRef.current)
        requestAnimationFrame(() => { try { renderOverlay() } catch {} })
        setMeta(m => m ? { ...m, live: true, dmax: fmtDate(lr.date) } : m)
      }).catch(() => {})
    })

    const p = useDb ? loadStudio() : loadSignals(tf)
    p.catch((e) => { if (!cancelled) setError(e.message) })
     .finally(() => { if (!cancelled) setLoading(false) })

    return () => { cancelled = true }
  }, [ticker, tf, limit, useDb, intraday, renderOverlay, applyLbal])

  // toggle codes on/off
  useEffect(() => { showCodesRef.current = showCodes; renderOverlay() }, [showCodes, renderOverlay])
  useEffect(() => { showPhysRef.current = showPhys; renderOverlay() }, [showPhys, renderOverlay])
  useEffect(() => { showLbalRef.current = showLbal; renderOverlay() }, [showLbal, renderOverlay])
  // shared V / all counting mode — both sets are already on every row, so a switch is a re-merge
  // The ★ L-bal line prints BOTH counting modes, so it no longer depends on the shared switch and
  // does not need to re-apply when one is chosen elsewhere.
  useEffect(() => { applyLbal() }, [applyLbal])
  useEffect(() => { showLvxRef.current = showLvx; renderOverlay() }, [showLvx, renderOverlay])
  useEffect(() => { showOvdRef.current = showOvd; renderOverlay() }, [showOvd, renderOverlay])
  useEffect(() => { showVol7Ref.current = showVol7; renderOverlay() }, [showVol7, renderOverlay])

  // VOL7 fetch — same shape and the same stale-ticker guard as the other three
  useEffect(() => {
    vol7Ref.current = { ticker: null, map: {} }
    if (!showVol7 || !ticker || tf !== '1d' || !useDb) { setVol7N(null); applyLbal(); return }
    let dead = false
    api.vol7Marks(ticker, limit + 20)
      .then(d => {
        if (dead) return
        const m = {}
        for (const r of (d?.marks || [])) if (r?.date && r.vol7_label) m[fmtDate(r.date)] = r
        vol7Ref.current = { ticker, map: m }
        setVol7N(Object.values(m).filter(r => r.vol7_marks || r.vol7_mr >= 5).length)
        applyLbal()
      })
      .catch(() => { if (!dead) { vol7Ref.current = { ticker, map: {} }; setVol7N(0); applyLbal() } })
    return () => { dead = true }
  }, [ticker, tf, limit, useDb, showVol7, applyLbal])

  // OVD daily-map fetch — same shape and the same stale-ticker guard as the other two
  useEffect(() => {
    ovdRef.current = { ticker: null, map: {} }
    if (!showOvd || !ticker || tf !== '1d' || !useDb) { setOvdN(null); applyLbal(); return }
    let dead = false
    api.ovdmapMarks(ticker, limit + 20)
      .then(d => {
        if (dead) return
        const m = {}
        for (const r of (d?.marks || [])) if (r?.date && r.ovdmap_tokens) m[fmtDate(r.date)] = r
        ovdRef.current = { ticker, map: m }
        setOvdN(Object.keys(m).length)
        applyLbal()
      })
      .catch(() => { if (!dead) { ovdRef.current = { ticker, map: {} }; setOvdN(0); applyLbal() } })
    return () => { dead = true }
  }, [ticker, tf, limit, useDb, showOvd, applyLbal])

  // L-VX fetch — same shape and the same stale-ticker guard as the L-BAL fetch below
  useEffect(() => {
    lvxRef.current = { ticker: null, map: {} }
    if (!showLvx || !ticker || tf !== '1d' || !useDb) { setLvxN(null); applyLbal(); return }
    let dead = false
    api.lvxMarks(ticker, limit + 20)
      .then(d => {
        if (dead) return
        const m = {}
        for (const r of (d?.marks || [])) if (r?.date && r.lvx_label) m[fmtDate(r.date)] = r
        lvxRef.current = { ticker, map: m }
        setLvxN(Object.values(m).filter(r => r.lvx_tier >= 1).length)
        applyLbal()
      })
      .catch(() => { if (!dead) { lvxRef.current = { ticker, map: {} }; setLvxN(0); applyLbal() } })
    return () => { dead = true }
  }, [ticker, tf, limit, useDb, showLvx, applyLbal])

  // ★ L-BAL fetch — 1d DB charts only. The map is cleared synchronously first, so a chart that
  // re-renders before the response arrives shows no marks rather than the previous ticker's.
  tickerRef.current = ticker
  useEffect(() => {
    lbalRef.current = { ticker: null, map: {} }
    if (!showLbal || !ticker || tf !== '1d' || !useDb) { setLbalN(null); applyLbal(); return }
    let dead = false
    api.lbalMarks(ticker, limit + 20)
      .then(d => {
        if (dead) return
        const m = {}
        for (const r of (d?.marks || [])) if (r?.date && (r.lbal_udn || r.lbal_all_udn)) m[fmtDate(r.date)] = r
        lbalRef.current = { ticker, map: m }
        setLbalN(Object.keys(m).length)
        applyLbal()
      })
      .catch(() => { if (!dead) { lbalRef.current = { ticker, map: {} }; setLbalN(0); applyLbal() } })
    return () => { dead = true }
  }, [ticker, tf, limit, useDb, showLbal, applyLbal])
  // physAll changes what mkSig BUILDS, not just what renderOverlay draws, so the strips are
  // rebuilt from the rows already held rather than refetched.
  useEffect(() => {
    if (!rowsRef.current?.length) return
    for (const s2 of signalsRef.current) {
      const i = rowsRef.current.findIndex(x => fmtDate(x.date) === s2.time)
      if (i >= 0) {
        s2.phys = physStrip(rowsRef.current[i], rowsRef.current[i - 1], physMode)
        s2.physColor = physColor(rowsRef.current[i])
      }
    }
    renderOverlay()
  }, [physMode, renderOverlay])

  // Combined HV + Gann history overlay. Both sources are grey by default; when
  // a price level appears in BOTH (within rounding tolerance), it's drawn
  // white to highlight the confluence.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    // Clear existing
    for (const ln of histLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    histLinesRef.current = []
    setHistoryHvCount(0); setHistoryGannCount(0)
    if (!ticker || tf !== '1d') return
    if (!historyHvTier && !historyGannTier) return
    let dead = false
    const firstDate = candlesRef.current?.[0]?.time
    const fromQ = firstDate ? `&from_date=${firstDate}` : ''
    const fetches = []
    if (historyHvTier > 0)   fetches.push(
      fetch(`/api/hv-zones/history/${ticker}?vol_min=${historyHvTier}&limit=5000${fromQ}`)
        .then(r => r.json()).then(d => ({ kind: 'hv',   zones: d?.zones || [] })))
    if (historyGannTier > 0) fetches.push(
      fetch(`/api/gann-zones/history/${ticker}?pivot=${historyGannTier}&limit=5000${fromQ}`)
        .then(r => r.json()).then(d => ({ kind: 'gann', zones: d?.zones || [] })))
    Promise.all(fetches).then(results => {
      if (dead) return
      // Bucket prices by rounded key so HV-bound and Gann-pivot at the same
      // level coalesce. 2 decimals for >$5, 4 for <$5 (penny precision).
      const toKey = (p) => p >= 5 ? p.toFixed(2) : p.toFixed(4)
      // Keep only the most recent N occurrences per source when limiter is on.
      const recent = (arr) => recentN > 0
        ? [...arr].sort((a, b) => String(a.trigger_date).localeCompare(String(b.trigger_date))).slice(-recentN)
        : arr
      const bucket = new Map()                     // key → { price, hv: bool, gann: bool }
      for (const r of results) {
        const zs = recent(r.zones)
        if (r.kind === 'hv')   setHistoryHvCount(zs.length)
        else                   setHistoryGannCount(zs.length)
        for (const z of zs) {
          for (const p of [z.zone_high, z.zone_low]) {
            const k = toKey(p)
            const ex = bucket.get(k) || { price: p, hv: false, gann: false }
            ex[r.kind] = true
            bucket.set(k, ex)
          }
        }
      }
      // Style per source:
      //   HV only         → grey dashed   (lineStyle 2 — "-----")
      //   Gann only       → grey dotted   (lineStyle 1 — closest to "-.-.-")
      //   Confluence      → white solid   (lineStyle 0 — strongest)
      for (const e of bucket.values()) {
        const both = e.hv && e.gann
        if (confluenceOnly && !both) continue       // de-clutter: keep only white confluences
        const style = both ? 0 : (e.gann ? 1 : 2)
        const color = both ? '#ffffff' : '#64748b'
        histLinesRef.current.push(series.createPriceLine({
          price: e.price,
          color,
          lineWidth: both ? 2 : 1,
          lineStyle: style,
          axisLabelVisible: false,
        }))
      }
    }).catch(() => {})
    return () => { dead = true }
  }, [ticker, tf, historyHvTier, historyGannTier, limit, recentN, confluenceOnly])

  // Volume-class overlay — horizontal lines at the [low, high] of every VB
  // ("Very Big" volume) and/or W ("Weak" volume) bar over the chart range.
  // VB = red solid, W = grey sparse-dotted (distinct from HV dashed / Gann dotted).
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    for (const ln of volClassLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    volClassLinesRef.current = []
    setVbCount(0); setWCount(0); setVbbCount(0); setBCount(0)
    if (!ticker || tf !== '1d') return
    if (!showVB && !showW && !showVBb && !showB) return
    let dead = false
    const firstDate = candlesRef.current?.[0]?.time
    const fromQ = firstDate ? `&from_date=${firstDate}` : ''
    const fetches = []
    const peakQ = peakOnly ? '&peak=20&supersede=5' : ''
    if (showVB || showVBb) fetches.push(
      fetch(`/api/vol-class/history/${ticker}?cls=VB&limit=5000${fromQ}${peakQ}`)
        .then(r => r.json()).then(d => ({ cls: 'VB', zones: d?.zones || [] })))
    if (showB) fetches.push(
      fetch(`/api/vol-class/history/${ticker}?cls=B&limit=5000${fromQ}${peakQ}`)
        .then(r => r.json()).then(d => ({ cls: 'B', zones: d?.zones || [] })))
    if (showW)  fetches.push(
      fetch(`/api/vol-class/history/${ticker}?cls=W&limit=5000${fromQ}`)
        .then(r => r.json()).then(d => ({ cls: 'W', zones: d?.zones || [] })))
    Promise.all(fetches).then(results => {
      if (dead) return
      // VB = red-400 solid (matches legend's red VB badge); W = gray-400
      // sparse-dotted (legend grey, but a 4th line-style so it never reads as
      // an HV/Gann grey line).
      const STYLE = {
        VB:  { color: '#f87171', lineStyle: 0, lineWidth: 1 },
        VBb: { color: '#fb923c', lineStyle: 2, lineWidth: 1 },   // body edges: orange dashed, so wick and body lines never read as one
        B:   { color: '#facc15', lineStyle: 1, lineWidth: 1 },   // B-bucket body edges: yellow dotted, lighter than VB
        W:   { color: '#9ca3af', lineStyle: 4, lineWidth: 1 },
      }
      const recent = (arr) => recentN > 0
        ? [...arr].sort((a, b) => String(a.trigger_date).localeCompare(String(b.trigger_date))).slice(-recentN)
        : arr
      const draw = (zs, s, hiKey, loKey) => {
        for (const z of zs) {
          for (const p of [z[hiKey], z[loKey]]) {
            if (p == null) continue
            volClassLinesRef.current.push(series.createPriceLine({
              price: p, color: s.color, lineWidth: s.lineWidth,
              lineStyle: s.lineStyle, axisLabelVisible: false,
            }))
          }
        }
      }
      for (const r of results) {
        const zs = recent(r.zones)
        if (r.cls === 'VB') {
          if (showVB)  { setVbCount(zs.length);  draw(zs, STYLE.VB,  'zone_high', 'zone_low') }
          if (showVBb) { setVbbCount(zs.length); draw(zs, STYLE.VBb, 'body_high', 'body_low') }
        } else if (r.cls === 'B') {
          setBCount(zs.length); draw(zs, STYLE.B, 'body_high', 'body_low')
        } else {
          setWCount(zs.length); draw(zs, STYLE.W, 'zone_high', 'zone_low')
        }
      }
    }).catch(() => {})
    return () => { dead = true }
  }, [ticker, tf, showVB, showVBb, showB, showW, peakOnly, limit, recentN])

  // Pump setup fetch — historical bars where pre-pump score >= 4.
  useEffect(() => {
    if (!showPumpSetup || !ticker || !isDbTf(tf)) { setPumpSetupMarks(null); setPumpSetupLoading(false); return }
    let dead = false
    setPumpSetupLoading(true)
    fetch(`/api/studio/pump-setup/${ticker}?min_score=4`)
      .then(r => r.json())
      .then(d => { if (!dead) setPumpSetupMarks(d) })
      .catch(() => { if (!dead) setPumpSetupMarks(null) })
      .finally(() => { if (!dead) setPumpSetupLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showPumpSetup])

  // Edge fetch — all historical Edge-board setup fires for the ticker (1D only).
  useEffect(() => {
    if (!showEdge || !ticker || tf !== '1d') { setEdgeMarks(null); setEdgeLoading(false); return }
    let dead = false
    setEdgeLoading(true)
    fetch(`/api/studio/edge-marks/${ticker}`)
      .then(r => r.json())
      .then(d => { if (!dead) setEdgeMarks(d?.marks || []) })
      .catch(() => { if (!dead) setEdgeMarks([]) })
      .finally(() => { if (!dead) setEdgeLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showEdge])

  // PT5 fetch — 1D only; the endpoint hard-filters to <= 2026-08-20 unless observational mode
  useEffect(() => {
    if (!showPt5 || !ticker || tf !== '1d') { setPt5Marks(null); pt5MapRef.current = {}; setPt5Hover(null); return }
    let dead = false
    // ONE endpoint for every family, T5 included. T5 used to be routed to the legacy
    // /pt5-marks route, which still expected the pre-unification column names and so
    // returned nothing once pt5_signals.parquet was rebuilt in the shared schema.
    const q = `include_post_cutoff=${pt5Post ? 'true' : 'false'}`
    const fams = ptFamily === 'ALL' ? PT_FAMILIES : [ptFamily]
    Promise.all(fams.map(f =>
      fetch(`/api/studio/pt-marks/${f}/${ticker}?${q}`).then(r => r.json())
        .then(d => ({ f, d })).catch(() => ({ f, d: null }))))
      .then(res => {
        if (dead) return
        // family is carried on every mark so ALL mode can colour and group them; in
        // single-family mode this is the same value for every row.
        const marks = res.flatMap(({ f, d }) =>
          (d?.marks || []).map(x => ({ ...x, family: f })))
        marks.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0))
        setPt5Marks(marks)
        // a date can carry a mark from several families at once, so the hover map holds
        // a LIST — dropping the collision would silently hide families in ALL mode
        const m = {}
        for (const x of marks) (m[x.date] = m[x.date] || []).push(x)
        pt5MapRef.current = m
        setPtMeta(ptFamily === 'ALL' ? null : (res[0]?.d?.meta || null))
      })
      .catch(() => { if (!dead) { setPt5Marks([]); pt5MapRef.current = {} } })
    return () => { dead = true }
  }, [ticker, tf, showPt5, pt5Post, ptFamily])

  // PT5 hover detail — crosshair over a PT5 bar surfaces the frozen-structure breakdown
  useEffect(() => {
    const chart = chartRef.current
    if (!chart || !showPt5) { setPt5Hover(null); return }
    const onMove = (param) => {
      const t = param?.time
      const key = typeof t === 'string' ? t.slice(0, 10)
        : typeof t === 'number' ? new Date(t * 1000).toISOString().slice(0, 10)
        : t && t.year ? `${t.year}-${String(t.month).padStart(2, '0')}-${String(t.day).padStart(2, '0')}` : null
      const hit = key ? pt5MapRef.current[key] : null
      // the map holds a list per date; the panel details the first and names the rest
      setPt5Hover(hit && hit.length ? { date: key, ...hit[0], all: hit } : null)
    }
    chart.subscribeCrosshairMove(onMove)
    return () => { try { chart.unsubscribeCrosshairMove(onMove) } catch {} }
  }, [showPt5, pt5Marks])

  // 🟡 Seq-edges fetch — the five user-built sequence setups (1D only).
  useEffect(() => {
    if (!showSeq5 || !ticker || tf !== '1d') { setSeqMarks(null); return }
    let dead = false
    fetch(`/api/studio/seq-marks/${ticker}`)
      .then(r => r.json())
      .then(d => { if (!dead) setSeqMarks(d?.marks || []) })
      .catch(() => { if (!dead) setSeqMarks([]) })
    return () => { dead = true }
  }, [ticker, tf, showSeq5])

  // 🌀 SC-SUPER fetch — the SC-zone subset of the Edge fires (1D only).
  useEffect(() => {
    if (!showScSuper || !ticker || tf !== '1d') { setScSuperMarks(null); return }
    let dead = false
    fetch(`/api/studio/edge-marks/${ticker}`)
      .then(r => r.json())
      .then(d => { if (!dead) setScSuperMarks((d?.marks || []).filter(m => m.sc_super)) })
      .catch(() => { if (!dead) setScSuperMarks([]) })
    return () => { dead = true }
  }, [ticker, tf, showScSuper])

  // 🗺 Landscape fetch — one ticker, computed fresh so the chart cannot disagree with a
  // stale parquet.
  useEffect(() => {
    if (!showLand || !ticker || tf !== '1d') { setLandData(null); return }
    let dead = false
    setLandLoading(true)
    fetch(`/api/studio/landscape/${ticker}?limit=400`)
      .then(r => r.json())
      .then(d => { if (!dead) setLandData(d?.error ? null : d) })
      .catch(() => { if (!dead) setLandData(null) })
      .finally(() => { if (!dead) setLandLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showLand])

  // the volume-mode price line — the equilibrium price actually traded at, rather than a
  // smoothing constant. Redrawn on every data load, cleared when the overlay is off.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    for (const l of landLinesRef.current) { try { series.removePriceLine(l) } catch {} }
    landLinesRef.current = []
    const mode = landData?.mode_line
    if (!showLand || !mode?.length) return
    const last = mode[mode.length - 1]
    try {
      landLinesRef.current.push(series.createPriceLine({
        price: last.price, color: '#38bdf8', lineWidth: 1, lineStyle: 2,
        axisLabelVisible: true, title: '🗺 vol mode',
      }))
    } catch {}
  }, [showLand, landData, dataTick])

  // 📐 MTF-EMA fetch — SMX/RGTI multi-tf EMA-stack fires (1D only; heavy — lazy).
  useEffect(() => {
    if (!showMtfEma || !ticker || tf !== '1d') { setMtfEmaMarks(null); return }
    let dead = false
    fetch(`/api/studio/mtf-ema-marks/${ticker}`)
      .then(r => r.json())
      .then(d => { if (!dead) setMtfEmaMarks(d?.marks || []) })
      .catch(() => { if (!dead) setMtfEmaMarks([]) })
    return () => { dead = true }
  }, [ticker, tf, showMtfEma])

  // Capit→Atom fetch — all historical B+ capit + atomic weak-close gap-up dates from Studio DB.
  useEffect(() => {
    if (!showCapitAtom || !ticker || !isDbTf(tf)) { setCapitAtomMarks(null); setCapitAtomLoading(false); return }
    let dead = false
    setCapitAtomLoading(true)
    fetch(`/api/studio/capit-atom-marks/${ticker}`)
      .then(r => r.json())
      .then(d => { if (!dead) setCapitAtomMarks(d) })
      .catch(() => { if (!dead) setCapitAtomMarks(null) })
      .finally(() => { if (!dead) setCapitAtomLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showCapitAtom])

  // Insider-buy fetch — SEC Form 4 open-market purchases (gold ★ on the bar).
  // Stored in state and merged into the markers layer below (one setMarkers call
  // owns the series, so insider markers must live alongside the zone markers).
  useEffect(() => {
    if (!showInsider || !ticker || tf !== '1d') { setInsiderMarks([]); setInsiderLoading(false); return }
    let dead = false
    const firstDate = candlesRef.current?.[0]?.time
    // ensure=1 → backend lazily fetches this ticker's last-year Form 4 from SEC
    // (cached after first view), so no universe-wide backfill is needed.
    const q = new URLSearchParams({ ensure: '1' })
    if (firstDate) q.set('from_date', firstDate)
    setInsiderLoading(true)
    fetch(`/api/journal/insider/marks/${ticker}?${q}`)
      .then(r => r.json())
      .then(d => { if (!dead) setInsiderMarks(d?.marks || []) })
      .catch(() => { if (!dead) setInsiderMarks([]) })
      .finally(() => { if (!dead) setInsiderLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showInsider, limit])

  // Fibonacci overlays — macro (5Y) and/or swing (visible range). Violet lines,
  // each labelled with its ratio; macro solid, swing dashed.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    for (const ln of fibLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    fibLinesRef.current = []
    if (!ticker || tf !== '1d') return
    if (!showFibMacro && !showFibSwing) return
    let dead = false
    const firstDate = candlesRef.current?.[0]?.time
    const jobs = []
    if (showFibMacro) jobs.push(
      fetch(`/api/fib/levels/${ticker}?mode=macro`).then(r => r.json())
        .then(d => ({ mode: 'macro', d })))
    if (showFibSwing) jobs.push(
      fetch(`/api/fib/levels/${ticker}?mode=swing${firstDate ? `&from_date=${firstDate}` : ''}`).then(r => r.json())
        .then(d => ({ mode: 'swing', d })))
    Promise.all(jobs).then(results => {
      if (dead) return
      for (const { mode, d } of results) {
        const color = mode === 'macro' ? '#a78bfa' : '#c4b5fd'
        const style = mode === 'macro' ? 0 : 2
        for (const lv of (d?.levels || [])) {
          fibLinesRef.current.push(series.createPriceLine({
            price: lv.price, color, lineWidth: 1, lineStyle: style,
            axisLabelVisible: false, title: `fib ${lv.label}${mode === 'swing' ? ' sw' : ''}`,
          }))
        }
      }
    }).catch(() => {})
    return () => { dead = true }
  }, [ticker, tf, showFibMacro, showFibSwing, limit])

  // 💠 GEX levels — dealer gamma-exposure lines from the options chain (gamma-flip,
  // power-zone, call/put walls, max-pain). Live/15-min-delayed; drawn like Fib.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    for (const ln of gexLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    gexLinesRef.current = []
    if (!showGex || !ticker) { setGexInfo(null); return }
    let dead = false
    const expQ = gexExp ? `&expiration=${gexExp}` : ''
    fetch(`/api/gex/${ticker}?max_dte=45${expQ}`).then(r => r.json()).then(d => {
      if (dead) return
      setGexInfo(d)
      if (!d || !d.available) return
      const L = [
        ['power_zone', d.power_zone, '#fbc02d', 0, 'PZ'],       // yellow — strongest magnet
        ['gamma_flip', d.gamma_flip, '#ff9800', 0, 'γflip'],    // orange — regime line
        ['call_wall',  d.call_wall,  '#ef5350', 2, 'CallWall'], // red dashed — resistance
        ['put_wall',   d.put_wall,   '#26a69a', 2, 'PutWall'],  // teal dashed — support
        ['max_pain',   d.max_pain,   '#90a4ae', 2, 'MaxPain'],  // grey dashed — pin
      ]
      for (const [key, price, color, style, label] of L) {
        if (price == null) continue
        gexLinesRef.current.push(series.createPriceLine({
          price, color, lineWidth: key === 'power_zone' ? 2 : 1, lineStyle: style,
          axisLabelVisible: false, title: `💠${label}`,
        }))
      }
    }).catch(() => { if (!dead) setGexInfo({ available: false }) })
    return () => { dead = true }
  }, [ticker, showGex, gexExp])

  // reset expiration selection when the ticker changes (expirations are per-symbol)
  useEffect(() => { setGexExp('') }, [ticker])

  // 📐 Cone — calibrated range of the close 5..30 sessions ahead (backend cone_api.py). A RANGE, not a direction:
  // 80 % band (q10–q90, dashed) and 50 % band (q25–q75, solid), median dotted. Validated at 20 and 30 sessions.
  useEffect(() => {
    const chart = chartRef.current
    for (const s of coneSeriesRef.current) { try { chart?.removeSeries(s) } catch {} }
    coneSeriesRef.current = []
    if (!chart || !showCone || !ticker || tf !== '1d') { setConeInfo(null); return }
    let dead = false
    fetch(`/api/cone/${ticker}`).then(r => r.json()).then(d => {
      if (dead) return
      if (!d || !d.path) { setConeInfo({ error: d?.detail || 'no data' }); return }
      setConeInfo(d)
      const L = [
        ['10', 'rgba(245,158,11,0.75)', 2, 1], ['90', 'rgba(245,158,11,0.75)', 2, 1],
        ['25', 'rgba(251,191,36,0.95)', 0, 1], ['75', 'rgba(251,191,36,0.95)', 0, 1],
        ['50', 'rgba(203,213,225,0.45)', 1, 1],
      ]
      for (const [q, color, style, width] of L) {
        const s = chart.addLineSeries({ color, lineWidth: width, lineStyle: style, priceLineVisible: false,
          lastValueVisible: q !== '50', crosshairMarkerVisible: false, title: q === '50' ? '' : `📐${q}` })
        s.setData([{ time: d.as_of, value: d.close }, ...d.path.map(p => ({ time: p.date, value: p.q[q] }))])
        coneSeriesRef.current.push(s)
      }
    }).catch(() => { if (!dead) setConeInfo({ error: 'fetch failed' }) })
    return () => { dead = true }
  }, [ticker, tf, showCone, limit])

  // Gann parallel grid — ascending (red) + descending (cyan) line series.
  // MUST use log scale — geometric % steps are straight lines only in log space.
  useEffect(() => {
    const chart = chartRef.current
    for (const s of gannGridSeriesRef.current) { try { chart.removeSeries(s) } catch {} }
    gannGridSeriesRef.current = []
    if (!chart) return
    if (!showGannGrid) {
      // restore linear scale
      try { chart.priceScale('right').applyOptions({ mode: 0 }) } catch {}
      return
    }
    if (!ticker) return
    // switch to log scale so geometric lines appear straight
    try { chart.priceScale('right').applyOptions({ mode: 1 }) } catch {}
    setGannGridLoading(true)
    let dead = false
    fetch(`/api/studio/gann-grid/${ticker}?tf=${tf}&up_asc=20&dn_asc=12&up_dn=20&dn_dn=12`)
      .then(r => r.json())
      .then(d => {
        if (dead) return
        const addLine = (points, color) => {
          if (!points || points.length < 2) return
          const s = chart.addLineSeries({
            color, lineWidth: 1, lineStyle: 0,
            priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false,
          })
          s.setData(points)
          gannGridSeriesRef.current.push(s)
        }
        for (const ln of (d.ascending  || [])) addLine(ln.points, 'rgba(220,50,50,0.5)')
        for (const ln of (d.descending || [])) addLine(ln.points, 'rgba(0,191,255,0.5)')
      })
      .catch(() => {})
      .finally(() => { if (!dead) setGannGridLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showGannGrid])

  // 📉 Auto-trendlines — pivot-based sloped resistance/support lines (percent-tolerance,
  // relevance-filtered; backend trendlines.py). Drawn like the gann grid but in LINEAR
  // space (each line is a straight 2-point segment from its anchor to today).
  useEffect(() => {
    const chart = chartRef.current
    for (const s of tlSeriesRef.current) { try { chart.removeSeries(s) } catch {} }
    tlSeriesRef.current = []
    setTlHeadline(null)
    if (!chart || !showTrendlines || !ticker) return
    if (tf !== '1d' && tf !== '1w') return   // daily/weekly only
    setTlLoading(true)
    let dead = false
    fetch(`/api/trendlines/${ticker}?tf=${tf}&limit=${Math.max(limit, 500)}`)
      .then(r => r.json())
      .then(d => {
        if (dead) return
        setTlHeadline(d.headline || null)
        for (const ln of (d.lines || [])) {
          if (!ln.points || ln.points.length < 2) continue
          const color = ln.side === 'res'
            ? (ln.slope_dir === 'down' ? 'rgba(244,63,94,0.85)' : 'rgba(251,146,60,0.75)')
            : 'rgba(52,211,153,0.8)'
          const s = chart.addLineSeries({
            color, lineWidth: ln.broke ? 1 : 2, lineStyle: ln.broke ? 2 : 0,
            priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false,
          })
          s.setData(ln.points)
          tlSeriesRef.current.push(s)
        }
      })
      .catch(() => {})
      .finally(() => { if (!dead) setTlLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showTrendlines, limit])

  // 🧩 Structure layer — /api/structure: ▭ base box (floor/ceiling until the exit), △ triangle lines, ╲ sloped pivot lines
  // (LuxAlgo-style, length 14, ATR slope) that broke or are still live. Marks are added in the markers effect below.
  useEffect(() => {
    const chart = chartRef.current
    for (const s of structSeriesRef.current) { try { chart.removeSeries(s) } catch {} }
    structSeriesRef.current = []
    setStructMarks([])
    if (!chart || !showStruct || !ticker || (tf !== '1d' && tf !== '1w')) return
    setStructLoading(true)
    let dead = false
    const add = (pts, color, width, style) => {
      if (!pts || pts.length < 2 || pts[0].time === pts[pts.length - 1].time) return
      const s = chart.addLineSeries({ color, lineWidth: width, lineStyle: style, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false })
      s.setData(pts.map(p => ({ time: String(p.time).slice(0, 10), value: p.value })))
      structSeriesRef.current.push(s)
    }
    fetch(`/api/structure/${ticker}?tf=${tf}&lookback=${Math.min(Math.max(limit, 1000), 2500)}&window=${structWin}`)
      .then(r => r.json())
      .then(d => {
        if (dead) return
        const BOX = { up: 'rgba(52,211,153,0.75)', down: 'rgba(251,113,133,0.75)', inside: 'rgba(147,197,253,0.8)' }
        for (const b of (d.boxes || [])) {
          const end = b.break_date || b.end, col = BOX[b.status] || BOX.inside
          add([{ time: b.start, value: b.floor }, { time: end, value: b.floor }], col, 2, 0)
          add([{ time: b.start, value: b.ceil }, { time: end, value: b.ceil }], col, 2, 0)
        }
        // △ lines solid; △↺ = the broken triangle's opposite line, extended (dashed): bright when price crossed it, faint when not
        for (const p of (d.triangles || [])) for (const ln of (p.lines || []))
          add(ln.points, ln.ext ? (ln.hit ? 'rgba(196,181,253,0.8)' : 'rgba(196,181,253,0.35)') : 'rgba(196,181,253,0.85)', 1, ln.ext ? 2 : 0)
        for (const ln of (d.tl || [])) add(ln.points, ln.side === 'upper' ? 'rgba(45,212,191,0.55)' : 'rgba(251,146,60,0.5)', 1, ln.broke ? 2 : 0)
        setStructMarks(d.marks || [])
      })
      .catch(() => {})
      .finally(() => { if (!dead) setStructLoading(false) })
    return () => { dead = true }
  }, [ticker, tf, showStruct, structWin, limit])

  // △ parent-supplied straight segments (Triangles tab: upper / lower line of each pattern). Intraday stamps → unix seconds.
  // 〽️ EW fetch (1D / 1W)
  useEffect(() => {
    if (!showEW || !ticker || (tf !== '1d' && tf !== '1w')) { setEw(null); return }
    let dead = false
    fetch(`/api/elliott/${ticker}?tf=${tf}&k=${ewK}&limit=${Math.max(300, limit || 700)}`)
      .then(r => r.json()).then(d => { if (!dead) setEw(d) })
      .catch(() => { if (!dead) setEw(null) })
    return () => { dead = true }
  }, [ticker, tf, showEW, limit, ewK])
  // 〽️ EW drawing: the count as a blue zigzag line, Fibonacci zones (violet dashed) and the invalidation price (red)
  useEffect(() => {
    const series = seriesRef.current, chart = chartRef.current
    if (!series || !chart) return
    for (const ln of ewLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    ewLinesRef.current = []
    if (ewSeriesRef.current) { try { chart.removeSeries(ewSeriesRef.current) } catch {} ; ewSeriesRef.current = null }
    if (ewZigRef.current) { try { chart.removeSeries(ewZigRef.current) } catch {} ; ewZigRef.current = null }
    if (!showEW || !ew) return
    // the whole zigzag (thin) — every pivot of the visible span joined, ending at the current leg's running extreme
    const zig = (ew.zig || []).map(z => ({ time: z.date, value: z.price }))
    if (zig.length >= 2) {
      const zs = chart.addLineSeries({ color: 'rgba(148,163,184,0.75)', lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
        crosshairMarkerVisible: false })
      zs.setData(zig)
      ewZigRef.current = zs
    }
    const c = ew?.count
    if (!c) return
    for (const [lab, v] of (c.fib || [])) {
      ewLinesRef.current.push(series.createPriceLine({ price: v, color: '#a78bfa', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: lab }))
    }
    if (c.inv != null) {
      ewLinesRef.current.push(series.createPriceLine({ price: c.inv, color: '#f87171', lineWidth: 1, lineStyle: 1, axisLabelVisible: true, title: '✕ დათვლა უქმდება' }))
    }
    const pts = (c.waves || []).map(w => ({ time: w.date, value: w.price }))
    if (pts.length >= 2) {
      const ls = chart.addLineSeries({ color: 'rgba(96,165,250,0.9)', lineWidth: 2, priceLineVisible: false, lastValueVisible: false,
        crosshairMarkerVisible: false })
      ls.setData(pts)
      ewSeriesRef.current = ls
    }
  }, [ew, showEW, dataTick])

  const overlayKey = JSON.stringify(overlayLines || [])
  useEffect(() => {
    const chart = chartRef.current
    for (const s of ovlSeriesRef.current) { try { chart.removeSeries(s) } catch {} }
    ovlSeriesRef.current = []
    if (!chart || !overlayLines?.length) return
    // the Superchart's intraday bars already carry epoch seconds (parsing them as text gave NaN and an 'Invalid Date' axis, 2026-12-27)
    const tk = (d) => typeof d === 'number' ? d : isIntradayTf(tf) ? Math.floor(Date.parse(String(d).replace(' ', 'T').slice(0, 19) + 'Z') / 1000) : String(d).slice(0, 10)
    for (const ln of overlayLines) {
      const pts = (ln.points || []).map(p => ({ time: tk(p.time), value: p.value }))
      if (pts.length < 2 || pts[0].time === pts[pts.length - 1].time) continue
      const s = chart.addLineSeries({
        color: ln.color || 'rgba(251,146,60,0.9)', lineWidth: ln.width ?? 2, lineStyle: ln.style ?? 0,
        priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, title: ln.title || '',
      })
      s.setData(pts)
      ovlSeriesRef.current.push(s)
    }
  }, [overlayKey, ticker, tf, limit])

  // ⬇ ACC_TR step zones — /api/acc-steps: #1 orange, #2+ red; dashed (a zone that usually breaks, not a support).
  useEffect(() => {
    const chart = chartRef.current
    for (const s of accSeriesRef.current) { try { chart.removeSeries(s) } catch {} }
    accSeriesRef.current = []
    if (!chart || !showAcc || !ticker || tf !== '1d') return
    let dead = false
    fetch(`/api/acc-steps/${ticker}`)
      .then(r => r.json())
      .then(d => {
        if (dead) return
        for (const st of (d.steps || [])) {
          if (!st.points || st.points.length < 2 || st.points[0].time === st.points[1].time) continue
          const s = chart.addLineSeries({
            color: st.step === 1 ? 'rgba(251,146,60,0.9)' : 'rgba(239,68,68,0.9)', lineWidth: 2, lineStyle: 2,
            priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false,
            title: `ACC#${st.step}`,
          })
          s.setData(st.points)
          accSeriesRef.current.push(s)
        }
      })
      .catch(() => {})
    return () => { dead = true }
  }, [ticker, tf, showAcc, limit])

  // Zone-events overlay — fetch EXIT/RETEST events for this ticker (Zone Edge).
  useEffect(() => {
    if (!showZoneEvents || !ticker || tf !== '1d') { setZoneEvents([]); return }
    let dead = false
    const firstDate = candlesRef.current?.[0]?.time
    const fromQ = firstDate ? `&from_date=${firstDate}` : ''
    fetch(`/api/zone-events/ticker/${ticker}?vol_min=5${fromQ}`)
      .then(r => r.json())
      .then(d => { if (!dead) setZoneEvents(d?.events || []) })
      .catch(() => { if (!dead) setZoneEvents([]) })
    return () => { dead = true }
  }, [ticker, tf, showZoneEvents, limit])

  // External zone-classification markers (one per bar with relation to HV-zone)
  // merged with trigger-bar markers (per-zone colored to match its lines).
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    const REL = {
      inside:      { color: '#22c55e', position: 'belowBar', shape: 'circle',   text: 'IN' },
      cross:       { color: '#eab308', position: 'belowBar', shape: 'square',   text: 'CR' },
      touch_below: { color: '#22d3ee', position: 'belowBar', shape: 'arrowUp',  text: 'TB' },
      touch_above: { color: '#f472b6', position: 'aboveBar', shape: 'arrowDown',text: 'TA' },
    }
    const markers = []
    // 1) Classification markers — relation to zones, on every bar after the trigger.
    for (const b of (zoneMarkers || [])) {
      const m = REL[b.rel]
      if (!m) continue
      markers.push({ time: b.date, ...m })
    }
    // 2) Trigger-bar markers — square ABOVE the bar in the same color as the zone.
    for (const z of (hvZones || [])) {
      if (!z?.trigger_date) continue
      markers.push({
        time: z.trigger_date,
        position: 'aboveBar', shape: 'square', color: z._color,
        text: `Z${z._idx || ''}${z.kind ? ' ' + z.kind[0].toUpperCase() : ''} TRIG`,
      })
    }
    // 2b) Pre-pump setup markers — triangle above bar, color by score tier
    for (const m of (pumpSetupMarks?.marks || [])) {
      if (!m?.date) continue
      const color = m.score >= 10 ? '#f97316' : m.score >= 6 ? '#facc15' : '#94a3b8'
      const label = m.score >= 10 ? `🔥${m.score}` : m.score >= 6 ? `⚡${m.score}` : `·${m.score}`
      markers.push({ time: m.date, position: 'aboveBar', shape: 'arrowUp', color, text: label })
    }
    // 2g) Edge-board setup markers — ABOVE bar (entries), colored per setup.
    //     Absorption bars (l43base/l22absorb) are CONTEXT, not entries → drawn BELOW
    //     the bar as small circles (the validated pre-absorption booster fuel).
    for (const m of (edgeMarks || [])) {
      if (!m?.date) continue
      if (m.setup === 'l43base' || m.setup === 'l22absorb') {
        const ab = m.setup === 'l43base' ? ['#22c55e', '🟢L43'] : ['#f59e0b', '🧱L22']
        markers.push({ time: m.date, position: 'belowBar', shape: 'circle', color: ab[0], text: ab[1] })
        continue
      }
      const cfg = {
        spring: ['#2dd4bf', '🌀SPR'], g3: ['#84cc16', '⚡G3'],
        core:   ['#38bdf8', '✅CORE'], family: ['#a78bfa', '🎯Z→T11'],
      }[m.setup] || ['#94a3b8', m.setup]
      markers.push({ time: m.date, position: 'aboveBar', shape: 'arrowDown', color: cfg[0], text: cfg[1] })
    }
    // 2g2) 🟡 sequence-edge markers (2026-08-04 builds) — ABOVE bar, amber family.
    for (const m of (seqMarks || [])) {
      if (!m?.date) continue
      const short = { '🌉Z1G4🟡': '🌉Z1G4', '🧲Z9HL🟡': '🧲Z9HL', '🌉v2🟡': '🌉v2',
                      '🧺SEQ🟡': '🧺SEQ', '👑Z1G🟡': '👑Z1G' }[m.code] || m.code
      markers.push({ time: m.date, position: 'aboveBar', shape: 'arrowDown', color: '#fbbf24', text: short })
    }
// 2g3) PT5 · Preview T5 — below bar so the canonical T5 marker above stays untouched.
    //      PT5 base gray · PT5·1H violet · PT5·15 cyan · PT5+ (both) green. Classification,
    //      not ranking: no Z/θ/outcome is displayed on the marker.
    for (const m of (pt5Marks || [])) {
      if (!m?.date) continue
      // the PT5 colour ladder, reused verbatim for every family: STRONG green ·
      // 1H violet · 15M cyan · BASE grey. The family prefix comes from the class id,
      // so nothing here decides what a class MEANS.
      const fam = (m.cls || 'PT5_BASE').split('_')[0]
      const kind = (m.cls || 'PT5_BASE').slice(fam.length + 1)
      // OPERATIONAL marks are the current-bar layer read from the mutable store. They are
      // NOT sealed research and NOT forward evidence, so they never borrow the sealed
      // ladder's colours or its square: amber hollow circle, trailing '?'.
      if (m.layer === 'OPERATIONAL') {
        markers.push({ time: m.date, position: 'belowBar', shape: 'circle',
                       color: '#f59e0b', text: fam + '?' })
        continue
      }
      const cfg = { STRONG: ['#22c55e', fam + '+'], '1H': ['#a78bfa', fam + '·1H'],
                    '15M': ['#22d3ee', fam + '·15'], BASE: ['#94a3b8', fam] }[kind]
                  || ['#94a3b8', fam]
      markers.push({ time: m.date, position: 'belowBar', shape: 'square', color: cfg[0], text: cfg[1] })
    }
        // 2h) 🌀 SC-SUPER markers — Edge fires in the Wyckoff SC zone (±5% support), below bar, sky.
    for (const m of (scSuperMarks || [])) {
      if (!m?.date) continue
      markers.push({ time: m.date, position: 'belowBar', shape: 'circle', color: '#38bdf8', text: '🌀SC' })
    }
    // 2i) 📐 MTF-EMA markers — SMX/RGTI multi-tf EMA-stack fires, above bar, colored per variant.
    for (const m of (mtfEmaMarks || [])) {
      if (!m?.date) continue
      const cfg = { K0: ['#22d3ee', 'K0'], SMX: ['#84cc16', 'SMX'], ORANGE: ['#f97316', 'ORG'], UP: ['#3b82f6', 'UP'],
                    UPUP: ['#6366f1', 'UP2'], UPUPUP: ['#8b5cf6', 'UP3'], LL: ['#a855f7', 'LL'] }[m.variant] || ['#94a3b8', m.variant]
      markers.push({ time: m.date, position: 'aboveBar', shape: 'circle', color: cfg[0], text: '📐' + cfg[1] })
    }
    // 2c) 🗺 Landscape — mark only the void-above bars (the FREE FLIGHT cell). Text carries the
    //     token so the state is readable, not just coloured.
    for (const m of (showLand ? (landData?.marks || []) : [])) {
      if (!m?.free_flight) continue
      markers.push({ time: m.date, position: 'aboveBar', shape: 'circle', color: '#38bdf8',
        text: `🗺${m.token}` })
    }
    // 3) Capit→Atom markers — 🔥 capit (red below) + ⚛ atom (violet below, 🔥 if post-capit)
    for (const c of (capitAtomMarks?.capit || [])) {
      if (!c?.date) continue
      markers.push({ time: c.date, position: 'belowBar', shape: 'circle', color: '#ef4444',
        text: `🔥${c.l_sig}` })
    }
    for (const a of (capitAtomMarks?.atom || [])) {
      if (!a?.date) continue
      markers.push({ time: a.date, position: 'belowBar', shape: 'arrowUp',
        color: a.post_capit ? '#f97316' : '#8b5cf6',
        text: a.post_capit ? `🔥${a.t_sig}` : `⚛${a.t_sig}` })
    }
    // 3b) 2nd P66 markers — cyan arrowUp above bar (Capit→Atom→P66 setup)
    for (const p of (capitAtomMarks?.p66 || [])) {
      if (!p?.date) continue
      markers.push({ time: p.date, position: 'aboveBar', shape: 'arrowUp', color: '#22d3ee',
        text: '⚡P66' })
    }
    // 4) Insider-buy markers — gold ★ above the bar. Text shows insider count
    //    when a cluster (>1) bought that day.
    for (const ib of (insiderMarks || [])) {
      if (!ib?.date) continue
      markers.push({
        time: ib.date,
        position: 'aboveBar', shape: 'circle', color: '#fbbf24',
        text: ib.n_insiders > 1 ? `★${ib.n_insiders}` : '★',
      })
    }
    // 4) Zone EXIT/RETEST events (Zone Edge). ✓ suffix = T/Z flipped up after.
    const ZEV = {
      exit_up:   { position: 'aboveBar', shape: 'arrowUp',   color: '#34d399', t: 'X↑' },
      exit_down: { position: 'belowBar', shape: 'arrowDown', color: '#fb7185', t: 'X↓' },
      retest:    { position: 'belowBar', shape: 'circle',    color: '#fbbf24', t: 'RT' },
    }
    for (const ev of (zoneEvents || [])) {
      const m = ZEV[ev.event_type]
      if (!m) continue
      markers.push({ time: ev.event_date, position: m.position, shape: m.shape,
        color: ev.tz_flip ? m.color : m.color + '80',
        text: m.t + (ev.tz_flip ? '✓' : '') })
    }
    // 5a) Journal TRADE HISTORY — every other trade on this ticker, compact B/S arrows
    //     (win = green, loss = red). The focused trade (below) keeps the full labels.
    const focusKey = tradeMarkers?.open_date
    for (const h of (tradeHistory || [])) {
      if (h.open_date === focusKey) continue
      const win = (h.pnl ?? 0) >= 0
      if (h.open_date)
        markers.push({ time: h.open_date, position: 'belowBar', shape: 'arrowUp', color: win ? '#16a34a99' : '#16a34a66', text: 'B' })
      if (h.close_date)
        markers.push({ time: h.close_date, position: 'aboveBar', shape: 'arrowDown', color: win ? '#10b98199' : '#fb718599', text: 'S' })
    }
    // 5b) Focused journal TRADE — signal bar + BUY (entry) + SELL (exit), full labels.
    if (tradeMarkers) {
      const tm = tradeMarkers
      if (tm.signal_date)
        markers.push({ time: tm.signal_date, position: 'belowBar', shape: 'circle', color: '#a78bfa', text: '⚡SIG' })
      if (tm.open_date)
        markers.push({ time: tm.open_date, position: 'belowBar', shape: 'arrowUp', color: '#22c55e',
          text: `BUY${tm.entry != null ? ' $' + tm.entry : ''}` })
      if (tm.close_date)
        markers.push({ time: tm.close_date, position: 'aboveBar', shape: 'arrowDown', color: '#fb7185',
          text: `SELL${tm.exit != null ? ' $' + tm.exit : ''}` })
    }
    // ☁️ the situation's code fires: ▲ under the bar, coloured by inside / outside a cloud
    for (const m of (cloudMarks || [])) markers.push({ time: m.time, position: 'belowBar', shape: 'arrowUp', color: m.color, text: m.text })
    for (const m of (noteMarks || [])) markers.push({ time: m.time, position: m.position || 'aboveBar', shape: m.shape || 'circle', color: m.color, text: m.text })
    // 🧩 structure breaks: bright when a box / triangle is among them, faint when only a ╲ line broke
    for (const m of (structMarks || [])) {
      const up = m.dir === 'up'
      markers.push({ time: m.date, position: up ? 'belowBar' : 'aboveBar', shape: up ? 'arrowUp' : 'arrowDown',
        color: m.structure ? (up ? '#34d399' : '#fb7185') : (up ? 'rgba(45,212,191,0.45)' : 'rgba(251,146,60,0.45)'),
        text: m.structure ? m.text : '' })
    }
    // 〽️ EW: HH / HL / LH / LL on today's zigzag pivots (with the wave number when the pivot is in the current count) and, on the
    // running extreme of the current leg, the wave in progress + the likely next swing
    if (showEW && ew) {
      // every pivot: the wave the count gave it on its confirmation bar (fixed, never relabelled) + HH / HL / LH / LL;
      // blue = it was counted in an ↑ count, orange = in a ↓ count, grey = no valid count then
      for (const p of (ew.pivots || [])) {
        const txt = [p.wave, p.hl].filter(Boolean).join('·')
        if (!txt) continue
        markers.push({ time: p.date, position: p.kind === 1 ? 'aboveBar' : 'belowBar', shape: 'circle',
          color: p.wd === '↑' ? '#60a5fa' : p.wd === '↓' ? '#fb923c' : '#94a3b8', text: txt })
      }
      // ↺ABC: on the bar a wave 4 entered wave 1's zone — the "1-2-3" was an A-B-C (known on that bar)
      for (const a of (ew.abc || [])) {
        markers.push({ time: a.date, position: a.d === '↑' ? 'aboveBar' : 'belowBar', shape: 'square', color: '#facc15',
          text: `↺ ${a.d}1-2-3 = ABC` })
      }
      const c = ew.count
      const tw = c?.waves?.at(-1)
      if (c && tw?.tentative) {
        const n = c.waves.length - 1
        const isHigh = (c.d === '↑') === (n % 2 === 1)
        markers.push({ time: tw.date, position: isHigh ? 'aboveBar' : 'belowBar', shape: isHigh ? 'arrowDown' : 'arrowUp',
          color: '#60a5fa', text: `${c.d}${tw.label}${c.hg ? '⌛' : '…'} → ${c.nx}${c.ok ? '✓' : c.guess ? '?' : ''}${!c.ok && c.p != null ? ' ' + c.p + '%' : ''}` })
      }
    }
    // setMarkers needs chronological order, else lightweight-charts warns.
    markers.sort((a, b) => String(a.time).localeCompare(String(b.time)))
    try { series.setMarkers(markers) } catch {}
    if (stepMarks?.length && badgesRef.current?.series !== series) {
      badgesRef.current = new StepBadges(bodyZoom())
      try { series.attachPrimitive(badgesRef.current) } catch { badgesRef.current = null }
    }
    const onSide = {}
    for (const m of markers) { const k = `${m.time}|${m.position}`; onSide[k] = (onSide[k] || 0) + 1 }
    badgesRef.current?.set((stepMarks || []).map(m => ({ ...m, skip: onSide[`${m.time}|${m.below ? 'belowBar' : 'aboveBar'}`] || 0 })))
  }, [zoneMarkers, hvZones, insiderMarks, zoneEvents, capitAtomMarks, edgeMarks, seqMarks, scSuperMarks, pumpSetupMarks, tradeMarkers, tradeHistory, pt5Marks, cloudMarks, noteMarks, stepMarks, structMarks, showEW, ew, dataTick])

  // Journal trade price lines — horizontal entry (green) / exit (red) levels.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    for (const ln of tradeLinesRef.current) { try { series.removePriceLine(ln) } catch {} }
    tradeLinesRef.current = []
    const tm = tradeMarkers
    if (!tm) return
    if (tm.entry != null) tradeLinesRef.current.push(series.createPriceLine({
      price: tm.entry, color: '#22c55e', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: 'entry' }))
    if (tm.exit != null) tradeLinesRef.current.push(series.createPriceLine({
      price: tm.exit, color: '#fb7185', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: 'exit' }))
  }, [tradeMarkers])

  // ── HV-Zone overlay (drawn only on the 1d DB chart) ──────────────────────
  // Two horizontal lines per zone (zone_low / zone_high) using lightweight-
  // charts createPriceLine. They auto-track pan/zoom and stay above candles.
  useEffect(() => {
    const series = seriesRef.current
    if (!series) return
    // clear any prior zones first (also on ticker switch)
    for (const ln of zoneLinesRef.current) {
      try { series.removePriceLine(ln) } catch {}
    }
    zoneLinesRef.current = []
    setHvZones([])
    if (!showZones || !ticker || (tf !== '1d' && !String(zoneSource).startsWith('spike'))) return   // Spike-Zones also run on 1h / 1w
    let dead = false
    const isGann = zoneSource === 'gann'
    const isRt = zoneSource === 'spikert'
    const isSpike = zoneSource === 'spike' || isRt
    const url = isRt ? `/api/spike-zones/retest/${ticker}${zoneQuery}`
      : isSpike ? `/api/spike-zones/zones/${ticker}${zoneQuery}`
      : isGann ? `/api/gann-zones/zones/${ticker}` : `/api/zone-retest/zones/${ticker}`
    const labelTop = isRt ? 'RT-top' : isSpike ? 'Spike-top' : isGann ? 'Gann-top' : 'HV-top'
    const labelBot = isRt ? 'RT-bot' : isSpike ? 'Spike-bot' : isGann ? 'Gann-bot' : 'HV-bot'
    fetch(url).then(r => r.json()).then(d => {
      if (dead) return
      const zones = d?.zones || []
      const coloured = zones.map((z, i) => ({ ...z, _source: zoneSource, _color: zColor(i), _idx: i + 1 }))
      setHvZones(coloured)
      applyZoneColors(coloured)             // recolor trigger candles
      zones.forEach((z, i) => {
        const color = zColor(i)
        const kindTag = z.kind ? z.kind.toUpperCase().slice(0,3) + ' ' : ''
        const titlePref = `Z${i + 1} `
        zoneLinesRef.current.push(series.createPriceLine({
          price: z.zone_high, color, lineWidth: 1, lineStyle: 2,
          axisLabelVisible: true, title: `${titlePref}${kindTag}${labelTop} ${z.trigger_date}`,
        }))
        zoneLinesRef.current.push(series.createPriceLine({
          price: z.zone_low, color, lineWidth: 1, lineStyle: 2,
          axisLabelVisible: true, title: `${titlePref}${kindTag}${labelBot}`,
        }))
      })
    }).catch(() => {})
    return () => { dead = true }
  }, [ticker, tf, zoneSource, zoneQuery, showZones])

  const chartBody = (
    <div className={fullscreen ? 'relative flex-1 min-h-0' : 'relative'}>
      {/* PT hover detail — provenance is stated, never implied. No "strong buy", no
          "validated signal": the mark says what the research state IS. */}
      {showPt5 && pt5Hover && (
        <div className="absolute left-2 top-2 z-20 rounded border border-emerald-700/60 bg-gray-950/95 px-2.5 py-2 text-[10px] leading-4 font-mono text-gray-200 shadow-lg pointer-events-none max-w-[270px]">
          {pt5Hover.layer === 'OPERATIONAL' ? (
            <div className="text-amber-300 font-bold">
              Preview {pt5Hover.family || ptFamily} · OPERATIONAL current-bar · {pt5Hover.date}
              <div className="font-normal text-amber-200/80">
                past this family's sealed boundary — read from the current mutable store
              </div>
            </div>
          ) : (
            <div className="text-emerald-300 font-bold">
              Preview {pt5Hover.family || ptFamily} · Historical 1H research match · {pt5Hover.date}
            </div>
          )}
          {(pt5Hover.all || []).length > 1 && (
            <div className="mt-0.5 text-gray-400">also on this bar:&nbsp;
              <span className="text-emerald-200">
                {pt5Hover.all.slice(1).map(x => x.family).join(' · ')}</span>
              <div className="text-gray-500">separate families, not one stronger signal</div>
            </div>
          )}
          <div className="mt-1 text-gray-400">1D:&nbsp;<span className="text-gray-100">{pt5Hover.family || ptFamily} ✓</span></div>
          <div className="mt-0.5 text-gray-400">1H structures:</div>
          {(pt5Hover.family || ptFamily) === 'T5'
            ? [['H1_A', 'BUY→L5'], ['H1_B', 'VOL_W→L46x'], ['H1_C', 'L43→T2'], ['H1_D', 'BUY→Z2']].map(([k, n]) => (
                <div key={k} className="pl-2">{n.padEnd(12, ' ')} {(pt5Hover.h1 || '').includes(k)
                  ? <span className="text-emerald-300">✓</span> : <span className="text-gray-600">–</span>}</div>
              ))
            : ((pt5Hover.h1_names || '').split(',').filter(Boolean).map((n, i) => (
                <div key={i} className="pl-2 text-emerald-300">{n}</div>
              )).concat((pt5Hover.h1_names ? [] : [
                <div key="none" className="pl-2 text-gray-600">– none</div>]))
              )}
          <div className="mt-0.5 text-gray-400">15m opening hour:</div>
          {pt5Hover.m15_state === 'UNAVAILABLE' && (
            <div className="pl-2 text-amber-300/80">UNAVAILABLE — phase not built
              <div className="text-gray-500">(not the same as "no match")</div>
            </div>
          )}
          {pt5Hover.m15_state !== 'UNAVAILABLE' && (
            <div className="pl-2">matched clusters: <span className="text-cyan-300">{pt5Hover.m15_n}</span></div>
          )}
          {(pt5Hover.m15_reps || '').split(';').filter(Boolean).slice(0, 4).map((r, i) => (
            <div key={i} className="pl-2 text-cyan-200/80 truncate">{r}</div>
          ))}
          {pt5Hover.m15_n > 4 && <div className="pl-2 text-gray-500">… +{pt5Hover.m15_n - 4} more</div>}
          {pt5Hover.xr !== undefined && (
            <>
              <div className="mt-0.5 text-gray-400">Cross-resolution:</div>
              <div className="pl-2">VOL_W ↔ VA {pt5Hover.xr
                ? <span className="text-amber-300">✓</span> : <span className="text-gray-600">–</span>}</div>
            </>
          )}
          <div className="mt-1 pt-1 border-t border-white/10 text-gray-400">
            <div>Layer:&nbsp;<span className={pt5Hover.layer === 'OPERATIONAL'
              ? 'text-amber-300' : 'text-emerald-300'}>
              {pt5Hover.layer === 'OPERATIONAL' ? 'OPERATIONAL PREVIEW' : 'HISTORICAL SEALED'}
            </span></div>
            <div>Evidence state:&nbsp;<span className="text-gray-200">
              {pt5Hover.provenance === 'HISTORICAL' ? 'historical characterization'
                : pt5Hover.provenance === 'FORWARD_SOURCE_HOLD' ? 'forward source HOLD'
                : pt5Hover.provenance || 'historical characterization'}</span></div>
            {pt5Hover.layer === 'OPERATIONAL' && (
              <div className="text-amber-200/70">
                not forward evidence · does not backfill if the source later qualifies
                <div className="text-gray-500">1H structures UNEVALUATED — not "no match"</div>
              </div>
            )}
            <div>Forward validated:&nbsp;<span className="text-gray-200">no</span></div>
            <div>Tradeability:&nbsp;<span className="text-gray-200">not established</span></div>
          </div>
        </div>
      )}
      <div className={fullscreen ? 'relative w-full h-full' : 'relative w-full'} style={{ zoom: 1 / bodyZoom() }}>
        <div ref={containerRef}
             className={fullscreen ? 'w-full h-full' : 'w-full'}
             style={fullscreen ? undefined : { height: Math.round(height * bodyZoom()) }} />
        <div ref={cloudsRef} className="absolute inset-0 overflow-hidden pointer-events-none" style={{ zIndex: 2 }} />
        <div ref={hlRef} className="absolute top-0 bottom-0 pointer-events-none"
             style={{ display: 'none', zIndex: 3, background: 'rgba(250,204,21,0.16)',
                      borderLeft: '1px solid rgba(250,204,21,0.75)', borderRight: '1px solid rgba(250,204,21,0.75)' }} />
        <div ref={overlayRef} className="absolute inset-0 overflow-hidden pointer-events-none" style={{ zIndex: 4 }} />
      </div>
      {loading && !meta && (
        <div className="absolute inset-0 flex items-center justify-center text-md-on-surface-var text-xs animate-pulse pointer-events-none">
          loading…
        </div>
      )}
    </div>
  )

  // ── bare: chart body only (host supplies its own header) ──
  if (bare) return chartBody

  // Reflect the ACTUAL data source (a 1d ticker missing from the DB falls back
  // to the live feed, which still renders white codes — just the lines it has).
  const srcIsDb = meta ? meta.src === 'db' : useDb

  const legend = (
    <div className="hidden md:flex items-center gap-1.5 text-xs text-md-on-surface-var">
      {Object.entries(BUCKET_HEX).map(([k, v]) => (
        <span key={k} className="flex items-center gap-0.5">
          <span className="inline-block w-2.5 h-2.5 rounded-sm" style={{ backgroundColor: v }} />
          <span className="font-mono">{k}</span>
        </span>
      ))}
    </div>
  )

  const inner = (
    <div className={fullscreen
        ? 'flex-1 flex flex-col bg-md-surface-con overflow-hidden'
        : 'bg-md-surface-con rounded-xl border border-md-outline-var'}>
      {showToolbar && (
        <div className="flex items-center justify-between px-4 py-2 border-b border-md-outline-var gap-3 flex-wrap">
          <span className="font-semibold text-sm">
            <a href={`https://www.tradingview.com/chart/?symbol=${encodeURIComponent(ticker || '')}`}
               target="_blank" rel="noopener noreferrer"
               title={`Open ${ticker} on TradingView`}
               className="hover:text-sky-300 hover:underline decoration-dotted underline-offset-2">
              {ticker}<span className="ml-0.5 text-[9px] align-super opacity-60">↗</span>
            </a>
            {coName && (
              <span className="ml-1.5 text-xs font-normal text-md-on-surface-var" title={coName}>
                {coName.length > 34 ? coName.slice(0, 33) + '…' : coName}
              </span>
            )}
            <span className="text-md-on-surface-var font-normal"> {srcIsDb ? `· DB (Studio) · ${tf}` : `· ${tf} · live`}</span>
            {meta?.live && <span className="ml-1 text-[10px] text-lime-400 font-semibold" title="Today's forming bar appended live from Massive (15-min delayed)">+live</span>}
            {sector && (
              <span className="ml-2 text-xs font-normal text-md-on-surface-var bg-md-surface-high px-1.5 py-0.5 rounded">{sector}</span>
            )}
            {meta && (
              <span className="ml-2 text-xs text-md-on-surface-var">
                {meta.n} bars{meta.dmin ? ` · ${meta.dmin} → ${meta.dmax}` : ''}
              </span>
            )}
            {hvZones.length > 0 && (() => {
              const gann = zoneSource === 'gann', rt = zoneSource === 'spikert', spike = zoneSource === 'spike' || rt
              const cls = gann ? 'text-amber-300 bg-amber-950/60 ring-amber-700/50'
                : spike ? 'text-fuchsia-300 bg-fuchsia-950/60 ring-fuchsia-700/50' : 'text-cyan-300 bg-cyan-950/60 ring-cyan-700/50'
              const icon = gann ? '📐' : rt ? '↩️' : spike ? '🔁' : '🎯'
              const label = gann ? 'Gann-Zone' : rt ? 'Spike-Retest' : spike ? 'Spike-Zone' : 'HV-Zone'
              return <span className={`ml-2 text-[10px] font-semibold px-1.5 py-0.5 rounded ring-1 ${cls}`}
                    title={hvZones.map((z, i) => `Z${i+1}${z.kind?` (${z.kind})`:''}: $${z.zone_low}-$${z.zone_high} · trig ${z.trigger_date}${z.trigger_vol_mult?` (vol×${z.trigger_vol_mult})`:''}`).join('\n')}>
                {icon} {label} × {hvZones.length}
              </span>
            })()}
          </span>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-2 min-w-0 max-w-full">
            {(<>
              <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                     title="Show the chart code on every signal bar">
                <input type="checkbox" checked={showCodes} onChange={e => setShowCodes(e.target.checked)} />
                <span>codes</span>
              </label>
              <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                title={'⚛ physics strip — one line per bar: R·regime · C · H · M · E · K · S · AD · gap · Wyckoff events.\n\nNormal values (RN C1 H1 M1 E1 K0) are hidden, as in the 260814_PHYS script: they sit on most bars and printing them hides the ones that matter. Tick “all” to see them.\n\nColour: violet = spring released · red = past the elastic limit · amber = loaded · green/red = full resonance · blue = heavy trend.\n\ngG1/gG2/gG3 is the CORRECTED gap class — the stored bar_gap_range measures from the previous close and overstates on 49.5% of gaps.'}>
                <input type="checkbox" checked={showPhys} onChange={e => setShowPhys(e.target.checked)} />
                <span>⚛ phys</span>
              </label>
              {showPhys && (
                <select value={physMode} onChange={e => setPhysMode(e.target.value)}
                  title="how much of the tape to print — the percentages are measured over 8.7M sp500 bars"
                  className="bg-md-surface-high border border-md-outline-var rounded text-[10px] px-1 py-0.5 text-md-on-surface-var">
                  <option value="rare">rare · 17%</option>
                  <option value="ra">+RA · 38%</option>
                  <option value="all">all</option>
                </select>
              )}
              {tf === '1d' && useDb && (
                <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                  title={'★ L-BAL — the TradingView 260906_LTF_L_COUNT label, ported. One line per session, from its 15m bars. '
                       + 'The V / all chip is the counting mode (V = only bars with volume > SMA20, as on the TradingView chart; all = every labelled bar):\n'
                       + 'UDN = effort (15m L34+L3 vs L46) · UDN+ = labelled 15m bars by their own candle → letters shown only when the two lines differ ("U·D+").\n'
                       + 'Then the agreement marks: ★ divergence (UDN opposes the daily candle) · ★★ conflict (D & U+ / U & D+) · '
                       + '★★★ half-up (U & N+ / N & U+) · ○○○ half-down (D & N+ / N & D+) · XXX double-neutral.\n\n'
                       + 'DESCRIPTIVE ONLY — research family INTRADAY_EFFORT_BALANCE_V1 closed 16/16 NULL: the effort direction adds '
                       + 'nothing measurable to the candle. Never a ranking input.'}>
                  <input type="checkbox" checked={showLbal} onChange={e => setShowLbal(e.target.checked)} />
                  <span>★ L-bal{showLbal && lbalN != null ? ` ${lbalN}` : ''}</span>
                </label>
              )}
              {tf === '1d' && useDb && (
                <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                  title={'L-VX — the TradingView 260906_WLNBB_L34_L46_VX_CHART script, ported. The daily L34 / L46 graded:\n'
                       + 'V = daily volume > SMA20 · VL = a lower TF (15m or 60m) has a plain L34/L46 bar inside the day · '
                       + 'VH = a lower TF has an L34V/L46V bar inside · VX = BOTH 15m and 60m echo (script default "Any confirmation on both TFs").\n'
                       + 'Printed from V upward in the script\'s colour ladder; the plain daily label is already in the code line.\n\n'
                       + 'DESCRIPTIVE ONLY — never a ranking input.'}>
                  <input type="checkbox" checked={showLvx} onChange={e => setShowLvx(e.target.checked)} />
                  <span>L-VX{showLvx && lvxN != null ? ` ${lvxN}` : ''}</span>
                </label>
              )}
              {tf === '1d' && useDb && (
                <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                  title={'OVD — the TradingView 260904_OVD_4_VOLUME_LOGICS_DAILY_MAP script ported for display. Same-slot 15m RVOL '
                       + '(median of the last 20 full sessions):\n'
                       + 'OB·30/60 opening build (RVOL rising 3 sessions) · RC·30/60 prior-HV reclaim (≥ the nearest HV-decline event 6..30 sessions back) · '
                       + 'CD·30/60 close dominance (5-day decline, heavy last 30/60m ≥ first 30/60m) · HO·30/60 handoff (yesterday\'s heavy close carried into today\'s open, 0.80..1.25×) · '
                       + 'NM? near-miss proxy.\n\nDESCRIPTIVE ONLY — the sealed OVD research family closed 0 BUILD / 0 VETO. Never a ranking input.'}>
                  <input type="checkbox" checked={showOvd} onChange={e => setShowOvd(e.target.checked)} />
                  <span>OVD{showOvd && ovdN != null ? ` ${ovdN}` : ''}</span>
                </label>
              )}
              {tf === '1d' && useDb && (
                <label className="flex items-center gap-1 text-xs text-md-on-surface-var cursor-pointer select-none"
                  title={'VOL7 — the TradingView "260829 • 7-Level Volume MR + Sigma" script ported for display (daily bars only).\n'
                       + 'M0..M6 = volume / 20-day MEDIAN (<0.4 · 0.7 · 1 · 1.5 · 2.5 · 5×; M5 = script B, M6 = script VB — NOT the app\'s WLNBB B/VB). '
                       + 'σ0..σ6 = the BB(volume,20,1) sigma model, shown as "M4·σ5". Σ+ / MR+ = the two models differ by ≥ 2 levels.\n'
                       + '▲+2 ▼−2 = level skip vs yesterday · ◆+3 ◆−3 = big jump · VB2 = new extreme-volume event ≥ 6 bars after the previous · '
                       + 'SHIFT↑/↓ = VB2 after a ≥3% 10-day move, then a close beyond the VB range within 5 bars.\n'
                       + 'Printed when a mark fires or the level is M5/M6.\n\nDESCRIPTIVE ONLY — never a ranking input; SHIFT is an unstudied setup marker.'}>
                  <input type="checkbox" checked={showVol7} onChange={e => setShowVol7(e.target.checked)} />
                  <span>VOL7{showVol7 && vol7N != null ? ` ${vol7N}` : ''}</span>
                </label>
              )}
            </>)}
            {/* Recent-N limiter — draw only the last N occurrences of EACH signal */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Show only the most recent N occurrences of each enabled overlay signal (HV / Gann / VB / W). Blank = all.">
              <span className="mr-0.5 text-md-on-surface-var">🕒 last</span>
              <input type="number" min="0" value={recentN || ''} placeholder="all"
                onChange={e => setRecentN(Math.max(0, parseInt(e.target.value, 10) || 0))}
                className="w-9 px-1 py-0.5 rounded bg-md-surface border border-white/10 text-center text-md-on-surface" />
            </div>
            {/* Grey HV history picker */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Grey overlay: historical HV-spike zones (vol×N+) over the chart range.">
              <span className="mr-0.5" style={{ color: '#64748b' }}>📊</span>
              {[2, 5, 10].map(v => (
                <button key={v} onClick={() => setHistoryHvTier(historyHvTier === v ? 0 : v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    historyHvTier === v
                      ? 'bg-slate-600/60 text-slate-100 border-slate-400'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  ×{v}
                </button>
              ))}
              {historyHvTier > 0 && historyHvCount > 0 && (
                <span className="ml-0.5 text-slate-400">{historyHvCount}</span>
              )}
            </div>
            {/* Gann pivot picker (also grey lines; confluences with HV → white) */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Grey overlay: historical Gann pivots (swing highs/lows). Where a Gann pivot coincides with an HV-history level, the line is drawn WHITE to mark the confluence.">
              <span className="mr-0.5" style={{ color: '#64748b' }}>📐</span>
              {[5, 10, 20].map(v => (
                <button key={v} onClick={() => setHistoryGannTier(historyGannTier === v ? 0 : v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    historyGannTier === v
                      ? 'bg-slate-600/60 text-slate-100 border-slate-400'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  ±{v}
                </button>
              ))}
              {historyGannTier > 0 && historyGannCount > 0 && (
                <span className="ml-0.5 text-slate-400">{historyGannCount}</span>
              )}
            </div>
            {/* Confluence-only toggle — needs both HV + Gann on; hides grey lines, keeps white */}
            {historyHvTier > 0 && historyGannTier > 0 && (
              <button onClick={() => setConfluenceOnly(v => !v)}
                title="Show ONLY the white confluence levels (where an HV-history zone and a Gann pivot land on the same price) — hides the grey HV-only and Gann-only lines to de-clutter."
                className={`px-1.5 py-0.5 rounded font-mono border text-[10px] ${
                  confluenceOnly
                    ? 'bg-white/90 text-black border-white'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                ⚪ only
              </button>
            )}
            {/* Volume-class picker — VB (red) / W (grey) bar high+low levels */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Draw horizontal lines at the high AND low of every VB (Very Big volume — red) and W (Weak/dried-up volume — grey) bar over the chart range. VBb = the same VB bars at their BODY edges (open/close, orange dashed).">
              <span className="mr-0.5" style={{ color: '#f87171' }}>🔊</span>
              <button onClick={() => setShowVB(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showVB
                    ? 'bg-red-900/50 text-red-200 border-red-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                VB
              </button>
              {showVB && vbCount > 0 && <span className="text-red-300">{vbCount}</span>}
              <button onClick={() => setShowVBb(v => !v)}
                title="VB bars, BODY edges: lines at max(open,close) and min(open,close) of every VB bar (orange dashed). The VB button draws the wick-to-wick high/low; this one is additive and can be on together with it."
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showVBb
                    ? 'bg-orange-900/50 text-orange-200 border-orange-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                VBb
              </button>
              {showVBb && vbbCount > 0 && <span className="text-orange-300">{vbbCount}</span>}
              <button onClick={() => setShowB(v => !v)}
                title="B-volume bars (one bucket below VB: volume ≥ SMA20 + 1σ), BODY edges — yellow dotted. Additive; combine with 'peak' to keep only the real volume peaks."
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showB
                    ? 'bg-yellow-900/50 text-yellow-200 border-yellow-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                B
              </button>
              {showB && bCount > 0 && <span className="text-yellow-300">{bCount}</span>}
              <button onClick={() => setPeakOnly(v => !v)}
                title="PEAK only: keep VB / VBb / B lines only for bars whose volume is the highest of the last 20 bars, and let a new peak within 5 bars replace the previous one (the Pine 261021_VBB_RETEST filter) — a few real levels instead of every big-volume bar. Descriptive: VBB_RETEST_V1 found no edge in retests of these zones."
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  peakOnly
                    ? 'bg-sky-900/50 text-sky-200 border-sky-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                ⛰
              </button>
              <button onClick={() => setShowW(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showW
                    ? 'bg-slate-600/60 text-slate-100 border-slate-400'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                W
              </button>
              {showW && wCount > 0 && <span className="text-slate-400">{wCount}</span>}
            </div>
            {/* Capit→Atom historical markers — 🔥 capit red / ⚛ atom violet / 🔥 post-capit orange */}
            {isDbTf(tf) && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="Show all historical Capit (🔥 red) and Atom (⚛ violet / 🔥 orange=post-capit) signals from the Studio DB.">
                <button onClick={() => setShowCapitAtom(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showCapitAtom
                      ? 'bg-orange-900/50 text-orange-200 border-orange-500'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  {capitAtomLoading ? '⏳' : '🔥'} Capit
                </button>
                {showCapitAtom && !capitAtomLoading && capitAtomMarks && (
                  <span className="text-orange-300">
                    {capitAtomMarks.capit?.length ?? 0}c·{capitAtomMarks.atom?.length ?? 0}a
                    {(capitAtomMarks.p66?.length ?? 0) > 0 && (
                      <span className="text-cyan-400 ml-0.5">·{capitAtomMarks.p66.length}P66</span>
                    )}
                  </span>
                )}
              </div>
            )}
            {/* Edge-board setup markers — spring/g3/core/family fires (above bar) */}
            {tf === '1d' && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="Edge: where the validated Edge-board setups fired. 🌀SPR Wyckoff spring (teal) · ⚡G3 gap-reclaim (lime) · ✅CORE weak-close gap-up (sky) · 🎯Z→T11 oversold-reversal family (violet). 1D only.">
                <button onClick={() => setShowEdge(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showEdge
                      ? 'bg-teal-900/50 text-teal-200 border-teal-500'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  {edgeLoading ? '⏳' : '🎯'} Edge
                </button>
                {showEdge && !edgeLoading && edgeMarks && (
                  <span className="text-teal-300">{edgeMarks.length}</span>
                )}
              </div>
            )}
            {/* 🟡 sequence-edge markers — the five 2026-08-04 user builds (above bar, amber) */}
            {tf === '1d' && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="🟡 Seq: the five sequence edges built 2026-08-04 — 🌉Z1G→T4 · 🧲Z9-HL · 🌉v2 Z1G→T3/T6 · 🧺SEQ-20 · 👑Z1G-CROWN. WATCH-tier; 1D only.">
                <button onClick={() => setShowSeq5(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showSeq5
                      ? 'bg-amber-900/50 text-amber-200 border-amber-400'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  👑 Seq
                </button>
                {showSeq5 && seqMarks && (
                  <span className="text-amber-300">{seqMarks.length}</span>
                )}
              </div>
            )}
            {/* PT5 · Preview T5 — historical research preview; not forward validation */}
            {tf === '1d' && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="PT5 · Preview T5 — historical lower-timeframe T5 structure. Marks canonical 1D T5 days whose FROZEN 1H (BUY→L5 · VOL_W→L46x · L43→T2 · BUY→Z2) and/or frozen opening-hour 15m survivor-cluster medoids matched. Historical preview only — NOT forward validated, no outcome shown. Default hides dates after the 2026-08-20 validation cutoff.">
                <button onClick={() => setShowPt5(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showPt5
                      ? 'bg-emerald-900/50 text-emerald-200 border-emerald-500'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  PT
                </button>
                {showPt5 && (
                  <span className="flex items-center gap-0.5 ml-0.5">
                    {[...PT_FAMILIES, 'ALL'].map(f => (
                      <button key={f} onClick={() => setPtFamily(f)}
                        title={f === 'ALL'
                          ? 'Show every PT family at once. Each mark keeps its own family prefix and colour ladder; a bar carrying several families gets one mark per family.'
                          : `PT preview over the frozen ${f} research`}
                        className={`px-1 py-0.5 rounded font-mono border ${
                          ptFamily === f
                            ? 'bg-emerald-900/60 text-emerald-200 border-emerald-500'
                            : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                        {f}
                      </button>
                    ))}
                  </span>
                )}
                {showPt5 && pt5Marks && (
                  // MARKS, not bars. In ALL mode one bar can carry several families, so
                  // the count is a sum of per-family marks and must not be read as a
                  // number of trading days.
                  <span className="text-emerald-300"
                        title={`${pt5Marks.length} marks on ${
                          new Set(pt5Marks.map(m => m.date)).size} distinct bars`}>
                    {pt5Marks.length} marks
                  </span>
                )}
                {showPt5 && ptMeta?.phases && !ptMeta.phases.M15 && (
                  <span className="text-amber-300/80 font-mono"
                        title={"15M and STRONG are UNAVAILABLE for this family - its 15m localization phase has not been built yet. UNAVAILABLE is not the same as 'no signal': nothing has been looked at."}>
                    15M -
                  </span>
                )}
                {showPt5 && (
                  <button onClick={() => setPt5Post(v => !v)}
                    title={"OBSERVATIONAL MODE\nViewing post-cutoff PT5 episodes breaks human outcome blindness.\nIt does not change the machine forward-validation ledger,\nbut observations must not be used to modify the frozen validation design.\nDefault OFF."}
                    className={`px-1 py-0.5 rounded font-mono border ${
                      pt5Post
                        ? 'bg-rose-900/60 text-rose-200 border-rose-500'
                        : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                    ⚠︎post
                  </button>
                )}
              </div>
            )}
            {/* 🌀 SC-SUPER markers — Edge fires in the Wyckoff SC zone (±5% support), below bar */}
            {tf === '1d' && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="🌀 SC-SUPER: Edge fires that occurred within ±5% of the Wyckoff range support (the SC accumulation floor). Validated median-lifting tier. 1D only.">
                <button onClick={() => setShowScSuper(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showScSuper
                      ? 'bg-sky-900/50 text-sky-200 border-sky-400'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  🌀 SC
                </button>
                {showScSuper && scSuperMarks && (
                  <span className="text-sky-300">{scSuperMarks.length}</span>
                )}
              </div>
            )}
            {/* 📐 MTF-EMA markers — SMX/RGTI multi-tf EMA-stack fires, above bar */}
            {tf === '1d' && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="📐 MTF-EMA: SMX/RGTI multi-timeframe EMA-stack fires (15m·1h·4h geometry, EOD-evaluated). K0 cyan (earliest, family best) · SMX lime · ORG orange · UP/UP2/UP3 blue · LL purple. 1D only.">
                <button onClick={() => setShowMtfEma(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showMtfEma
                      ? 'bg-lime-900/50 text-lime-200 border-lime-400'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  📐 EMA
                </button>
                {showMtfEma && mtfEmaMarks && (
                  <span className="text-lime-300">{mtfEmaMarks.length}</span>
                )}
              </div>
            )}
            {/* 🗺 Landscape — volume-mode line + void-above bars. The badge carries the
                verdict, because a marker with no verdict beside it reads as a setup. */}
            {isDbTf(tf) && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title={'Volume-at-price landscape: dashed line = the volume MODE (where trade actually happened, a more defensible equilibrium than an EMA); 🗺 markers = bars far above the mode with thin air overhead.\n\nNO STANDALONE EDGE — measured twice, Δ −0.004 vs the same position without the void, and the whole above-the-mode family runs +0.12 against +0.34 for all bars. Shown because the nine lines do not carry it (R² 0.086) and because weak-alone is not worthless: whether a void CONDITIONS an existing edge is not yet measured.'}>
                <button onClick={() => setShowLand(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showLand
                      ? 'bg-sky-900/50 text-sky-200 border-sky-500'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  {landLoading ? '⏳' : '🗺'} Land
                </button>
                {showLand && !landLoading && landData && (
                  <span className="text-sky-300" title="bars with thin air overhead">
                    {landData.marks.filter(m => m.free_flight).length}
                    <span className="text-md-on-surface-var/60"> · no edge</span>
                  </span>
                )}
              </div>
            )}
            {/* Pre-pump setup markers — orange/yellow triangles above bar when score fires */}
            {isDbTf(tf) && (
              <div className="flex items-center gap-0.5 text-[10px]"
                   title="Pre-pump setup score markers. 🔥score≥10 orange / ⚡score≥6 yellow / ·score≥4 gray. Based on vol spike + VSA absorption + L3 signal.">
                <button onClick={() => setShowPumpSetup(v => !v)}
                  className={`px-1.5 py-0.5 rounded font-mono border ${
                    showPumpSetup
                      ? 'bg-orange-900/50 text-orange-200 border-orange-500'
                      : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                  {pumpSetupLoading ? '⏳' : '⚡'} Pump
                </button>
                {showPumpSetup && !pumpSetupLoading && pumpSetupMarks && (
                  <span className="text-orange-300">
                    {pumpSetupMarks.count ?? 0}
                    <span className="text-slate-400 ml-0.5">
                      ({(pumpSetupMarks.marks ?? []).filter(m => m.score >= 10).length}🔥
                      {(pumpSetupMarks.marks ?? []).filter(m => m.score >= 6 && m.score < 10).length}⚡)
                    </span>
                  </span>
                )}
              </div>
            )}
            {/* Insider buys — SEC Form 4 open-market purchases, gold ★ on the bar */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Mark bars with SEC Form 4 insider BUYS (open-market purchases). ★N = N distinct insiders bought that day.">
              <button onClick={() => setShowInsider(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showInsider
                    ? 'bg-amber-900/50 text-amber-200 border-amber-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                {insiderLoading ? '⏳' : '★'} Insider
              </button>
              {showInsider && !insiderLoading && (
                <span className="text-amber-300">{insiderMarks.length}</span>
              )}
            </div>
            {/* 🏛 13F — institutional holders per quarter, table under the chart */}
            <button onClick={() => setShow13f(v => !v)}
              title="13F institutional holders per quarter: how many 13F filers hold it, share of all 13F filers, quarterly change; public = quarter end + 45 days. Descriptive only."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                show13f
                  ? 'bg-sky-900/40 text-sky-200 border-sky-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              🏛 13F
            </button>
            {/* HV/Gann Zone lines toggle */}
            {tf === '1d' && (
              <button onClick={() => setShowZones(v => !v)}
                title="Show/hide HV-Zone / Gann-Zone price lines on chart"
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                  showZones
                    ? 'bg-cyan-900/50 text-cyan-200 border-cyan-600'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                🎯 Zones
              </button>
            )}
            {/* Zone EXIT/RETEST events (Zone Edge) — RT/X↑/X↓ markers, ✓ = T/Z flip */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Zone Edge events: RT=retest, X↑/X↓=exit. ✓ = T/Z flipped up in the 3 bars after (the edge). Zones from vol≥5 spikes.">
              <button onClick={() => setShowZoneEvents(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showZoneEvents
                    ? 'bg-sky-900/50 text-sky-200 border-sky-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                ⊏⊐ Zone evt
              </button>
              {showZoneEvents && zoneEvents.length > 0 && <span className="text-sky-300">{zoneEvents.length}</span>}
            </div>
            {/* Fibonacci — macro 5Y (solid) + swing/visible (dashed), violet */}
            <div className="flex items-center gap-0.5 text-[10px]"
                 title="Fibonacci retracement levels. Fib 5Y = last 5 years low→high (macro support/resistance). Fib swg = visible range. See if zones/events cluster on these lines.">
              <span className="mr-0.5" style={{ color: '#a78bfa' }}>𝑭</span>
              <button onClick={() => setShowFibMacro(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showFibMacro
                    ? 'bg-violet-900/50 text-violet-200 border-violet-500'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                5Y
              </button>
              <button onClick={() => setShowFibSwing(v => !v)}
                className={`px-1.5 py-0.5 rounded font-mono border ${
                  showFibSwing
                    ? 'bg-violet-900/50 text-violet-200 border-violet-400'
                    : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                swg
              </button>
            </div>
            {/* 〽️ EW — automatic Elliott count (1D / 1W): HH/HL, waves, Fibonacci zones, invalidation, likely next swing */}
            {(tf === '1d' || tf === '1w') && (
              <button onClick={() => setShowEW(v => !v)}
                title={`〽️ ელიოტის ავტომატური დათვლა (1D / 1W, ზიგზაგი ${ewKName(ewK)}${ewK === 0 && ew?.k_atr ? ` → ${ew.k_atr}×ATR` : ''}; v2: კორექცია ტრენდის საწინააღმდეგოდ = A-B-C, ◇ = დიაგონალი): ყველა პივოტზე ტალღის ნომერი / ასო (რაც დათვლამ მას დადასტურების დღეს მიანიჭა — ლურჯი = ↑ დათვლა, ნარინჯისფერი = ↓) და HH / HL / LH / LL; '
                  + 'თხელი ხაზი = მთელი ზიგზაგი, მსხვილი ლურჯი = მიმდინარე დათვლა; 1 → 2 → 1 → 2 გამეორება = ოვერლაპი, იმპულსი არ ჩანს (დიაპაზონი). '
                  + 'ფიბონაჩის ზონები (იისფერი), დათვლის გაუქმების ხაზი (წითელი) და სავარაუდო შემდეგი სვინგი ბოლო ბარზე. '
                  + 'ეს დღევანდელი დათვლაა; ბარ-ბარ ისტორია (რაც თითოეულ ბარზე იყო ცნობილი) — Superchart-ის 〽️ EW რიგი. აღწერაა, არა სიგნალი.`}
                className={`px-1.5 py-0.5 rounded font-mono border text-[10px] ${
                  showEW ? 'bg-blue-900/50 text-blue-200 border-blue-400'
                         : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                〽️ EW{showEW && ew?.count ? ` ${ew.count.d}${ew.count.w}${ew.count.hg ? '⌛' : ''}` : ''}
              </button>
            )}
            {(tf === '1d' || tf === '1w') && (
              <button onClick={() => pickEwK(nextEwK(ewK))}
                title={`〽️ EW ზიგზაგის ზომა: ახლა ${ewKName(ewK)}${ewK === 0 && ew?.k_atr ? ` → ${ew.k_atr}×` : ''}. დააჭირე → ${ewKName(nextEwK(ewK))} (იგივე არჩევანი Superchart-ის რიგში და Ultra-ში).`}
                className={`-ml-1 px-1 py-0.5 rounded font-mono border text-[10px] ${
                  showEW ? 'bg-blue-900/30 text-blue-200 border-blue-400/60' : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
                {ewKLabel(ewK)}{ewK === 0 && ew?.k_atr ? `${ew.k_atr}` : ''}
              </button>
            )}
            {/* ⏱ market time — the same bars on the volume clock (Clark): candle width = V / V̄, noise cone in market time */}
            <button onClick={() => setShowMT(v => !v)}
              title="⏱ ბაზრის დრო — იგივე ბარები ბაზრის საკუთარ საათზე: სანთლის სიგანე = მოცულობა / წინა 50 ბარის საშუალო (intraday √). Clark-ის შემოწმება: 1D-ზე „მსხვილი კუდები“ ~7-ჯერ მცირდება (ექსცესი 14.1 → 2.0). კონუსი = ±1σ / ±2σ ხმაური ბაზრის დროში ანკერიდან (დააჭირე სანთელს). ფერები: ყვითელი შთანთქმა · ლურჯი მსუბუქი სვლა · თეთრი იმპულსი. აღწერაა, არა სიგნალი."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showMT ? 'bg-violet-900/40 text-violet-200 border-violet-400'
                       : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              ⏱ დრო
            </button>
            {/* Gann parallel grid — ascending red + descending cyan */}
            <button onClick={() => setShowGannGrid(v => !v)}
              title="Gann parallel grid — ascending (red) + descending (cyan) channels from all-time low→high"
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showGannGrid
                  ? 'bg-amber-900/40 text-amber-300 border-amber-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              {gannGridLoading ? '⏳' : '⬡'} Gann
            </button>
            {/* 📉 auto-trendlines — rose = descending resistance · orange = rising resistance ·
                emerald = support; dashed = already broken. Headline chip answers "below/inside/above". */}
            <button onClick={() => setShowTrendlines(v => !v)}
              title="Auto trendlines (pivot pairs, percent tolerance, relevance-filtered): rose = descending resistance, orange = rising resistance, emerald = support. Dashed = broken. 1d/1w only."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showTrendlines
                  ? 'bg-rose-900/40 text-rose-300 border-rose-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              {tlLoading ? '⏳' : '📉'} TL
            </button>
            {/* 🧩 structure layer — box + triangle + sloped pivot lines together, one mark per break listing what broke */}
            <button onClick={() => setShowStruct(v => !v)}
              title={"🧩 Structure v2 (causal — the same algorithm as the TradingView script 261206 Structure Confluence): ▭ base box (Bases-tab detector run at every bar) + △ triangle (Triangles-tab rules, searched as the bars come, ≥ 8 touches) + ╲ sloped pivot lines (LuxAlgo-style, 14 bars, ATR slope).\nMark on the bar where the last piece broke, listing every same-direction break of the last N bars: ▭△╲ 3. Never drawn before it was known, never revised.\nBright = a box or triangle broke; faint arrow = only a ╲ line. Reading layer — a causal exit says nothing about direction (2021-26 audit). 1d/1w."}
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showStruct
                  ? 'bg-violet-900/40 text-violet-200 border-violet-400'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              {structLoading ? '⏳' : '🧩'} Struct
            </button>
            {showStruct && (
              <select value={structWin} title="window: breaks of the same direction counted together within this many bars"
                onChange={e => { const v = Number(e.target.value); setStructWin(v); try { localStorage.setItem('chart.structWin', String(v)) } catch {} }}
                className="px-1 py-0.5 rounded text-[10px] font-mono border bg-md-surface text-md-on-surface-var border-white/10">
                {[3, 5, 10].map(v => <option key={v} value={v}>{v}b</option>)}
              </select>
            )}
            {/* ⬇ ACC_TR step zones (dashed; #1 orange, #2+ red) — display only, veto candidate */}
            <button onClick={() => setShowAcc(v => !v)}
              title="ACC_TR steps: a dashed line at each Wyckoff ACC_TR onset's low (#1 orange, #2+ red), until the next step or 60 bars. Research: 93 % close below it within 60 bars and fall a further −30 % (median) — a zone that usually breaks, not a support. 1d only."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showAcc
                  ? 'bg-red-900/40 text-red-300 border-red-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              ⬇ ACC
            </button>
            {showTrendlines && tlHeadline && (
              <span className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                tlHeadline.vs_desc_resistance === 'above' ? 'bg-emerald-900/40 text-emerald-300 border-emerald-600'
                : tlHeadline.vs_desc_resistance === 'inside' ? 'bg-amber-900/40 text-amber-300 border-amber-600'
                : 'bg-md-surface text-md-on-surface-var border-white/15'}`}
                title={`vs best descending resistance @ ${tlHeadline.line_value} (touches ${tlHeadline.touches}${tlHeadline.broke ? ', broken' : ''})`}>
                {tlHeadline.vs_desc_resistance === 'above' ? '↑ above' : tlHeadline.vs_desc_resistance === 'inside' ? '≈ testing' : '↓ below'} desc-R
              </span>
            )}
            {/* 💠 GEX — options gamma-exposure levels (PZ=yellow magnet · γflip=orange regime ·
                CallWall=red R · PutWall=teal S · MaxPain=grey pin). Options plan only. */}
            <button onClick={() => setShowGex(v => !v)}
              title="GEX — dealer gamma-exposure levels from the live options chain: Power Zone (strongest magnet), Gamma Flip (regime line), Call Wall (resistance), Put Wall (support), Max Pain (pin). Options data, 15-min delayed."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showGex
                  ? 'bg-yellow-900/40 text-yellow-300 border-yellow-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              💠 GEX
            </button>
            {/* 📐 Cone — calibrated 20/30-session price range (CONE_CAL_V1) */}
            <button onClick={() => setShowCone(v => !v)}
              title="📐 Cone — where the close is likely to be 5-30 sessions ahead. 80 % band = dashed, 50 % band = solid. Calibrated on 20 years (2013-21 and 2022-26: the 80 % band held 79.5-80 % of outcomes at 20 and 30 sessions). Too narrow in market crashes (2008: 73 %). A RANGE, not a direction. 1D only."
              className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                showCone
                  ? 'bg-amber-900/40 text-amber-200 border-amber-500'
                  : 'bg-md-surface text-md-on-surface-var border-white/10 hover:text-white'}`}>
              📐 Cone
            </button>
            {showCone && coneInfo && (coneInfo.error
              ? <span className="text-[10px] text-md-on-surface-var/70">{tf !== '1d' ? '1D only' : coneInfo.error}</span>
              : coneInfo.summary && (
                <span className="text-[10px] font-mono text-amber-200/90"
                  title={`σ ${coneInfo.sigma_daily_pct}%/day · from 52w high ${coneInfo.state?.dd52_pct}% · ${coneInfo.state?.above_sma200 ? 'above' : 'below'} SMA200 · as of ${coneInfo.as_of} · 50 % band: 20d $${coneInfo.summary[20]?.p50?.[0]}–$${coneInfo.summary[20]?.p50?.[1]}, 30d $${coneInfo.summary[30]?.p50?.[0]}–$${coneInfo.summary[30]?.p50?.[1]}`}>
                  {[20, 30].map(h => {
                    const x = coneInfo.summary[h]; if (!x) return null
                    const f = v => v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2)
                    return <span key={h} className="mr-1.5">{h}d 80%: ${f(x.p80[0])}–${f(x.p80[1])} <span className="text-md-on-surface-var">({x.p80_pct[0]}/+{x.p80_pct[1]}%)</span></span>
                  })}
                  {coneInfo.touch?.h?.['20'] && (() => {
                    const T = coneInfo.touch.h
                    const tip = ['20', '30'].map(h => T[h] && `${h}d touch: ` + ['10', '20', '30'].map(X => `↑+${X}% ${T[h][X].up}% · ↓−${X}% ${T[h][X].dn}%`).join(' | ')).filter(Boolean).join('\n')
                      + `\nTOUCH_CAL_V1: calibrated ±1 pp for σ < 4 %/day${coneInfo.touch.warn ? '; THIS stock σ ≥ 4 %/day → may be off ±5 pp (era-dependent)' : ''}. Not a direction forecast.`
                    return (
                      <span className="ml-1 text-md-on-surface-var" title={tip}>
                        20d touch ↑+20% <span className="text-emerald-300/90">{T['20']['20'].up}%</span> · ↓−20% <span className="text-rose-300/90">{T['20']['20'].dn}%</span>
                        {coneInfo.touch.warn && <span className="ml-1 text-amber-300/90">⚠ ±5pp</span>}
                      </span>)
                  })()}
                </span>))}
            {showGex && gexInfo && (gexInfo.available
              ? <span className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${
                  gexInfo.regime === 'negative' ? 'bg-rose-900/40 text-rose-300 border-rose-600'
                  : 'bg-emerald-900/40 text-emerald-300 border-emerald-600'}`}
                  title={`net GEX ${(gexInfo.net_gex/1e9).toFixed(2)}B · ${gexInfo.n_contracts} contracts · OI ${gexInfo.total_oi?.toLocaleString?.()} · lean ${gexInfo.lean} (${gexInfo.lean_score}) from max-pain ${gexInfo.max_pain} / walls ${gexInfo.put_wall}–${gexInfo.call_wall} — LOCATION bias, unvalidated context`}>
                  {gexInfo.regime === 'negative' ? '⚡ neg-γ' : '🛡 pos-γ'}
                  {gexInfo.lean && gexInfo.lean !== 'flat' && (
                    <b className={gexInfo.lean === 'up' ? 'text-emerald-300' : 'text-rose-300'}> {gexInfo.lean === 'up' ? '↑' : '↓'}</b>
                  )}
                  {' · IV '}{gexInfo.atm_iv ?? '—'}%
                </span>
              : <span className="px-1.5 py-0.5 rounded text-[10px] font-mono border bg-md-surface text-md-on-surface-var/60 border-white/10"
                  title="No options chain for this ticker, or the Options plan is off.">
                  no options
                </span>)}
            {/* 💠 expiration selector — pick one expiry (like OptionFlow) or aggregate ≤45DTE */}
            {showGex && gexInfo?.available_expirations?.length > 0 && (
              <select value={gexExp} onChange={e => setGexExp(e.target.value)}
                title="Options expiration used for the GEX levels. '≤45DTE' aggregates every near-term expiry; pick one to see that expiration's walls/gamma alone."
                className="bg-md-surface border border-yellow-700/40 rounded px-1 py-0.5 text-[10px] font-mono text-yellow-200/90 focus:outline-none focus:border-yellow-500">
                <option value="">≤45DTE (agg)</option>
                {gexInfo.available_expirations.map(e => (
                  <option key={e.date} value={e.date}>{e.date} · {e.dte}DTE</option>
                ))}
              </select>
            )}
            {legend}
            {showBarSelector && (
              <select value={limit} onChange={e => setLimit(Number(e.target.value))}
                className="bg-md-surface border border-md-outline-var rounded-lg px-2 py-1 text-xs text-md-on-surface">
                {BAR_OPTIONS.map(n => <option key={n} value={n}>{n} bars</option>)}
              </select>
            )}
            {loading && <span className="text-xs text-md-on-surface-var animate-pulse">loading…</span>}
            {error && <span className="text-xs text-red-400">{error}</span>}
            <button onClick={() => setFullscreen(f => !f)}
              title={fullscreen ? 'Exit fullscreen (Esc)' : 'Open chart fullscreen with side data'}
              className="ml-1 px-1.5 py-0.5 rounded text-xs hover:bg-white/10 text-md-on-surface-var">
              {fullscreen ? '✕' : '⛶'}
            </button>
          </div>
        </div>
      )}
      {chartBody}
      {show13f && <Inst13fTable rows={inst13f} ticker={ticker} />}
      {showMT && <MarketTimeChart candles={candlesRef.current} volumes={volsRef.current} tf={tf} tick={dataTick} highlightTime={highlightTime} />}
      {showFooter && (
        <div className="px-4 py-1.5 text-[11px] text-md-on-surface-var border-t border-md-outline-var">
          {srcIsDb
            ? 'Data straight from Studio DB — full 6-line code shown on every signal bar (toggle “codes”). These are the exact codes the Sequence Builder matches. May differ from your TradingView chart’s feed.'
            : 'Live feed (ticker not in the Studio DB or intraday) — codes show TZ · L · vol bucket only; the full 6-line suffix/body/gap/line5 exist for daily DB tickers.'}
        </div>
      )}
    </div>
  )

  // STABLE wrapper in BOTH modes so React never unmounts `inner` (and the chart
  // canvas inside it) when toggling fullscreen. Non-fullscreen uses `contents`
  // so the wrapper is invisible to layout; fullscreen becomes a fixed overlay
  // with the chart on the left and the contextual data sidebar on the right.
  return (
    <div className={fullscreen ? 'fixed inset-0 z-[60] flex bg-md-surface' : 'contents'}>
      {inner}
      {fullscreen && (
        <FullscreenSidePanel ticker={ticker} hvZones={hvZones} candles={candlesRef.current}
                             historyHvTier={historyHvTier} historyHvCount={historyHvCount}
                             historyGannTier={historyGannTier} historyGannCount={historyGannCount}
                             zoneSource={zoneSource} extras={sidePanelExtras}
                             confluenceOnly={confluenceOnly}
                             showInsider={showInsider} insiderMarks={insiderMarks}
                             insiderLoading={insiderLoading} />
      )}
    </div>
  )
}

function FullscreenSidePanel({ ticker, hvZones, candles, historyHvTier, historyHvCount, historyGannTier, historyGannCount, zoneSource, extras, confluenceOnly, showInsider, insiderMarks, insiderLoading }) {
  const last = candles?.length ? candles[candles.length - 1] : null
  const lastN = candles ? candles.slice(-15).reverse() : []
  const isGann = zoneSource === 'gann'
  const fmtMoney = (v) => v >= 1e6 ? `$${(v / 1e6).toFixed(2)}M` : v >= 1e3 ? `$${(v / 1e3).toFixed(0)}K` : `$${Math.round(v)}`
  const insiderTotal = (insiderMarks || []).reduce((s, m) => s + (m.total_value || 0), 0)
  // "isDirector,isOfficer" → "Director, Officer"; "isTenPercentOwner" → "10% Owner"
  const fmtRole = (t) => !t ? '' : t.split(',').map(s => s.trim().replace(/^is/, '')
    .replace('TenPercentOwner', '10% Owner').replace(/([a-z])([A-Z])/g, '$1 $2')).filter(Boolean).join(', ')
  return (
    <div className="w-[380px] shrink-0 border-l border-white/10 bg-md-surface-high overflow-y-auto">
      <div className="p-3 border-b border-white/10 sticky top-0 bg-md-surface-high z-10">
        <div className="text-lg font-bold">{ticker}</div>
        {last && (
          <div className="text-xs text-md-on-surface-var mt-1 font-mono">
            <span className="mr-3">${last.close?.toFixed(2)}</span>
            <span className="mr-3">O ${last.open?.toFixed(2)}</span>
            <span className="mr-3">H ${last.high?.toFixed(2)}</span>
            <span>L ${last.low?.toFixed(2)}</span>
          </div>
        )}
      </div>

      {/* Insider buys (SEC Form 4) — who bought what & how much, per date */}
      {showInsider && (
        <div className="p-3 border-b border-white/5">
          <div className="text-xs font-semibold mb-2 uppercase tracking-wide text-amber-300 flex items-center justify-between">
            <span>★ Insider buys {!insiderLoading && `(${insiderMarks?.length || 0})`}</span>
            {!insiderLoading && insiderTotal > 0 && (
              <span className="text-amber-200 font-mono normal-case">{fmtMoney(insiderTotal)} total</span>
            )}
          </div>
          {insiderLoading
            ? <div className="text-xs text-md-on-surface-var/60 italic">⏳ loading SEC Form 4…</div>
            : (!insiderMarks || !insiderMarks.length)
              ? <div className="text-xs text-md-on-surface-var/60 italic">no open-market buys in range</div>
              : [...insiderMarks].reverse().map((m, i) => (
                <div key={i} className="mb-2 pb-2 border-b border-white/5 last:border-0">
                  <div className="flex items-baseline justify-between text-xs font-mono mb-0.5">
                    <span className="text-amber-300 font-bold">★ {m.date}</span>
                    <span className="text-amber-200">{fmtMoney(m.total_value)}</span>
                  </div>
                  {(m.txs || []).map((t, k) => (
                    <div key={k} className="text-[11px] text-md-on-surface-var flex items-baseline justify-between gap-2 pl-3">
                      <span className="truncate" title={`${t.insider}${t.title ? ' — ' + fmtRole(t.title) : ''}`}>
                        {t.insider}{t.title ? <span className="text-md-on-surface-var/50"> · {fmtRole(t.title)}</span> : ''}
                      </span>
                      <span className="font-mono shrink-0">
                        {t.shares.toLocaleString()} sh{t.price ? ` @ $${t.price.toFixed(2)}` : ''}
                      </span>
                    </div>
                  ))}
                </div>
              ))}
        </div>
      )}

      {/* Parent-supplied settings (e.g. Gann lookback selector) */}
      {extras && (
        <div className="p-3 border-b border-white/5">
          <div className="text-xs font-semibold mb-2 uppercase tracking-wide text-md-on-surface-var">Settings</div>
          {extras}
        </div>
      )}

      {/* Active zones */}
      <div className="p-3 border-b border-white/5">
        <div className="text-xs font-semibold mb-1 uppercase tracking-wide text-md-on-surface-var">
          Active {isGann ? 'Gann' : 'HV'} zones ({hvZones?.length || 0})
        </div>
        {(!hvZones || !hvZones.length)
          ? <div className="text-xs text-md-on-surface-var/60 italic">none</div>
          : hvZones.map((z, i) => (
            <div key={i} className="text-xs font-mono mb-1 flex items-baseline gap-2"
                 style={{ color: z._color }}>
              <span className="font-bold">Z{i + 1}</span>
              <span>${z.zone_low} – ${z.zone_high}</span>
              <span className="text-md-on-surface-var">{z.trigger_date}</span>
              {z.trigger_vol_mult && <span className="text-amber-300">×{z.trigger_vol_mult}</span>}
              {z.kind && <span className={z.kind==='top'?'text-rose-300':'text-emerald-300'}>{z.kind}</span>}
              {z.direction && <span className={z.direction==='bull'?'text-emerald-400':'text-rose-400'}>{z.direction==='bull'?'▲':'▼'}</span>}
            </div>
          ))}
      </div>

      {/* History summary — both overlays can be on at once; confluence = white */}
      {(historyHvTier > 0 || historyGannTier > 0) && (
        <div className="p-3 border-b border-white/5 text-xs space-y-0.5 font-mono"
             style={{ color: '#94a3b8' }}>
          {!confluenceOnly && historyHvTier > 0 && <div>📊 HV history ×{historyHvTier}+: {historyHvCount}</div>}
          {!confluenceOnly && historyGannTier > 0 && <div>📐 Gann pivots ±{historyGannTier}: {historyGannCount}</div>}
          {historyHvTier > 0 && historyGannTier > 0 && (
            <div className="text-white">⚪ White = confluence (same price level in both){confluenceOnly ? ' · confluence-only' : ''}</div>
          )}
        </div>
      )}

      {/* Recent bars table */}
      <div className="p-3">
        <div className="text-xs font-semibold mb-1 uppercase tracking-wide text-md-on-surface-var">
          Recent bars (last 15)
        </div>
        <table className="w-full text-[11px] font-mono">
          <thead><tr className="text-md-on-surface-var border-b border-white/10">
            <th className="text-left px-1 py-0.5">Date</th>
            <th className="text-right px-1 py-0.5">O</th>
            <th className="text-right px-1 py-0.5">H</th>
            <th className="text-right px-1 py-0.5">L</th>
            <th className="text-right px-1 py-0.5">C</th>
            <th className="text-right px-1 py-0.5">Δ%</th>
          </tr></thead>
          <tbody>{lastN.map((b, i) => {
            const prev = lastN[i + 1]
            const ch = prev ? ((b.close - prev.close) / prev.close * 100) : null
            const dCls = ch == null ? 'text-md-on-surface-var' : ch >= 0 ? 'text-emerald-400' : 'text-rose-400'
            return (
              <tr key={b.time} className="border-b border-white/5">
                <td className="px-1 py-0.5">{b.time}</td>
                <td className="px-1 py-0.5 text-right">{b.open?.toFixed(2)}</td>
                <td className="px-1 py-0.5 text-right">{b.high?.toFixed(2)}</td>
                <td className="px-1 py-0.5 text-right">{b.low?.toFixed(2)}</td>
                <td className="px-1 py-0.5 text-right">{b.close?.toFixed(2)}</td>
                <td className={`px-1 py-0.5 text-right ${dCls}`}>{ch == null ? '—' : `${ch>=0?'+':''}${ch.toFixed(2)}`}</td>
              </tr>
            )
          })}</tbody>
        </table>
      </div>
    </div>
  )
}


function Inst13fTable({ rows, ticker }) {
  const sgn = (v, d = 0) => (v == null ? '—' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(d)}`)
  const tone = (v) => (v == null ? 'text-md-on-surface-var' : v >= 0 ? 'text-emerald-300' : 'text-rose-300')
  return (
    <div className="px-4 py-2 border-t border-md-outline-var text-xs">
      <div className="flex items-baseline gap-2 mb-1">
        <span className="font-semibold text-md-on-surface">🏛 13F institutions · {ticker}</span>
        <span className="text-md-on-surface-var">holders = 13F filers holding it · share = holders / all 13F filers · public = quarter end + 45 d · descriptive only</span>
      </div>
      {rows == null ? <div className="text-md-on-surface-var">loading…</div>
        : rows.length === 0 ? <div className="text-md-on-surface-var">no 13F data for this ticker</div>
        : <table className="font-mono"><thead><tr className="text-md-on-surface-var">
            <th className="text-left font-normal pr-4">quarter</th><th className="text-left font-normal pr-4">public</th>
            <th className="text-right font-normal pr-4">holders</th><th className="text-right font-normal pr-4">Δ</th>
            <th className="text-right font-normal pr-4">share</th><th className="text-right font-normal">Δ pp</th>
          </tr></thead><tbody>{rows.map((x, i) => (
            <tr key={i}>
              <td className="pr-4">{x.quarter.slice(0, 7)}</td>
              <td className="pr-4 text-md-on-surface-var">{x.public_from}</td>
              <td className="pr-4 text-right">{x.holders.toLocaleString()}</td>
              <td className={`pr-4 text-right ${tone(x.d_holders)}`}>{sgn(x.d_holders)}</td>
              <td className="pr-4 text-right">{x.share_pct.toFixed(1)}%</td>
              <td className={`text-right ${tone(x.d_share_pp)}`}>{sgn(x.d_share_pp, 2)}</td>
            </tr>))}</tbody></table>}
    </div>
  )
}
