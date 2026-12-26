import { useState, useEffect, useRef, useCallback, lazy, Suspense } from 'react'
// ── Eager: always-present layout + always-mounted scan panels ─────────────────
import TickerInput from './components/TickerInput'
import WatchlistPanel from './components/WatchlistPanel'
import CodeCandleChart from './components/CodeCandleChart'
import ScannerDataGrid from './components/ScannerDataGrid'
import AppSidebar from './components/AppSidebar'
import TradingDashboardPanel from './components/TradingDashboardPanel'   // landing tab
import TurboScanPanel from './components/TurboScanPanel'                 // kept mounted
import UltraScanPanel from './components/UltraScanPanel'                 // kept mounted

// ── Lazy: conditionally-rendered tab panels (code-split out of main bundle) ───
const PredictorPanel        = lazy(() => import('./components/PredictorPanel'))
const ScannerPanel          = lazy(() => import('./components/ScannerPanel'))
const CombinedScanPanel     = lazy(() => import('./components/CombinedScanPanel'))
const TZLStatsPanel         = lazy(() => import('./components/TZLStatsPanel'))
const HowItWorksPanel       = lazy(() => import('./components/HowItWorksPanel'))
const AdminPanel            = lazy(() => import('./components/AdminPanel'))
const SignalCorrelPanel     = lazy(() => import('./components/SignalCorrelPanel'))
const TickerAnalysisPanel   = lazy(() => import('./components/TickerAnalysisPanel'))
const PersonalWatchlistPanel= lazy(() => import('./components/PersonalWatchlistPanel'))
const SuperchartPanel       = lazy(() => import('./components/SuperchartPanel'))
const BrainPanel            = lazy(() => import('./components/BrainPanel'))
const AnalyticsConsole      = lazy(() => import('./components/AnalyticsConsole'))
import MineJobBadge from './components/MineJobBadge'
import SystemBusyBar from './components/SystemBusyBar'
const SetupsBoardPanel      = lazy(() => import('./components/SetupsBoardPanel'))
const AtomicScanPanel       = lazy(() => import('./components/AtomicScanPanel'))
const AtomicJournalPanel    = lazy(() => import('./components/AtomicJournalPanel'))
const CapitJournalPanel     = lazy(() => import('./components/CapitJournalPanel'))
const CapitAtomJournalPanel = lazy(() => import('./components/CapitAtomJournalPanel'))
const EdgeReplayPanel       = lazy(() => import('./components/EdgeReplayPanel'))
const SeqRulesPanel         = lazy(() => import('./components/SeqRulesPanel'))
const SectorAnalysisPanel   = lazy(() => import('./components/SectorAnalysisPanel'))
const ReplayPanel           = lazy(() => import('./components/ReplayPanel'))
const BlindReplayPanel      = lazy(() => import('./components/BlindReplayPanel'))
// Analytic Studio · semantics island (TypeScript, strict). Additive: nothing existing changes.
const N0Screen              = lazy(() => import('./studio/pages/N0Screen').then(m => ({ default: m.N0Screen })))
// 🔬 Research — one home for the measurement work. It hosts ComboLabScreen, the column
// breakdown and the sequence builder rather than each living at its own level.
const ResearchPanel         = lazy(() => import('./components/ResearchPanel'))
const TZWLNBBPanel          = lazy(() => import('./components/TZWLNBBPanel'))
const TZIntelligencePanel   = lazy(() => import('./components/TZIntelligencePanel'))
const RareReversalPanel     = lazy(() => import('./components/RareReversalPanel'))
const SequenceScanPanel     = lazy(() => import('./components/SequenceScanPanel'))
const PortfolioPanel        = lazy(() => import('./components/PortfolioPanel'))
const VtJournalPanel        = lazy(() => import('./components/VtJournalPanel'))
const ChartObsPanel         = lazy(() => import('./components/ChartObsPanel'))
const UltraPumpResearchPanel= lazy(() => import('./components/UltraPumpResearchPanel'))
const StudioPanel           = lazy(() => import('./components/StudioPanel'))
const QlibPanel             = lazy(() => import('./components/QlibPanel'))
const AiJournalPanel        = lazy(() => import('./components/AiJournalPanel'))
const ComboLabPanel         = lazy(() => import('./components/ComboLabPanel'))
const IndustryPulsePanel    = lazy(() => import('./components/IndustryPulsePanel'))
const HVZonesPanel          = lazy(() => import('./components/HVZonesPanel'))
const FocusSetupPanel       = lazy(() => import('./components/FocusSetupPanel'))
const Ema200HoldPanel       = lazy(() => import('./components/Ema200HoldPanel'))
const SpikeZonesPanel       = lazy(() => import('./components/SpikeZonesPanel'))
const SituationScanPanel    = lazy(() => import('./components/SituationScanPanel'))
const StudiesPanel          = lazy(() => import('./components/StudiesPanel'))
const TrianglesPanel        = lazy(() => import('./components/TrianglesPanel'))
const BasesPanel            = lazy(() => import('./components/BasesPanel'))
const GannZonesPanel        = lazy(() => import('./components/GannZonesPanel'))
const ZoneEdgePanel         = lazy(() => import('./components/ZoneEdgePanel'))
const CompanyIntelPanel     = lazy(() => import('./components/CompanyIntelPanel'))
const PumpLogPanel          = lazy(() => import('./components/PumpLogPanel'))
const EdgeBoardPanel        = lazy(() => import('./components/EdgeBoardPanel'))
const GlobalMarketsPanel    = lazy(() => import('./components/GlobalMarketsPanel'))

// ── localStorage helpers ──────────────────────────────────────────────────────
const LS = {
  get: (key, fallback) => {
    try { const v = localStorage.getItem(key); return v !== null ? JSON.parse(v) : fallback }
    catch { return fallback }
  },
  set: (key, val) => {
    try { localStorage.setItem(key, JSON.stringify(val)) } catch {}
  },
}

// ── Navigation structure (grouped) ───────────────────────────────────────────
const TAB_GROUPS = [
  {
    label: 'Main',
    tabs: [
      { id: 'dashboard',  label: '🏠 Dashboard' },
      { id: 'brain',      label: '🧠 Brain' },
      { id: 'analytics',  label: '🔬 Analytics' },
      { id: 'edge',       label: '✅ Edge' },
      { id: 'edgereplay', label: '🔁 Edge Replay' },
      { id: 'seqrules',   label: '🧬 Robust Seqs' },
      { id: 'turbo',      label: '⚡ Turbo' },
      { id: 'ultra',      label: '🧬 Ultra' },
      { id: 'superchart', label: '📋 Superchart' },
      { id: 'day1h',      label: '📊 1D←1H' },
      { id: 'setups',     label: '🎯 Setups' },
      { id: 'focus',      label: '🚩 Focus Setup' },
      { id: 'ema200hold', label: '📏 E200✓' },
      { id: 'atomic',     label: '⚛️ Atomic' },
      { id: 'atomicjournal', label: '⚛️📓 Atomic Jrnl' },
      { id: 'capitjournal', label: '💥📓 Capit Jrnl' },
      { id: 'capitatomjournal', label: '🔥📓 Capit→Atom Jrnl' },
    ],
  },
  {
    label: 'Signals',
    tabs: [
      { id: 'scanner',      label: '🎯 T/Z Scanner' },
      { id: 'sequences',    label: '🔢 Sequences' },
      { id: 'tzwlnbb',      label: '📡 TZ/WLNBB' },
      { id: 'rarereversal', label: '🔄 Rare Rev.' },
      { id: 'chartobs',     label: '👁 Obs' },
      { id: 'predictor',    label: '🔮 Predictor' },
      { id: 'combined',     label: '◐ Combined' },
    ],
  },
  {
    label: 'Research',
    tabs: [
      { id: 'analyze',        label: '🔍 Analyze' },
      { id: 'sigreplay',      label: '🧪 Pump Research' },
      { id: 'pumplog',        label: '🔥 Pump Log' },
      { id: 'replay',         label: '🔬 Replay' },
      { id: 'blindreplay',    label: '🙈 Blind Replay' },
      { id: 'tzlstats',       label: '📈 T/Z × L Stats' },
      { id: 'corr',           label: '📊 Corr' },
      { id: 'tzintelligence', label: '🧠 TZ Intel' },
    ],
  },
  {
    label: 'Market',
    tabs: [
      { id: 'sectors', label: '🌐 Sectors' },
      { id: 'globalmkts', label: '🌍 FX·Metals·Crypto' },
      { id: 'pulse',   label: '📡 Industry Pulse' },
      { id: 'hvzones', label: '🎯 HV-Zones' },
      { id: 'spikezones', label: '🔁 Spike-Zones' },
      { id: 'sitscan', label: '☁️ Situations' },
      { id: 'triangles', label: '△ Triangles' },
      { id: 'bases', label: '📦 Bases' },
      { id: 'gannzones', label: '📐 Gann Zones' },
      { id: 'zoneedge', label: '📊 Zone Edge' },
      { id: 'companyintel', label: '🏢 Company Intel' },
    ],
  },
  {
    label: 'Portfolio',
    tabs: [
      { id: 'watchlist', label: '⭐ Watchlist' },
      { id: 'portfolio', label: '💼 Portfolio' },
      { id: 'vtjournal', label: '⚖️ VT · 📒 ჟურნალი' },
    ],
  },
  {
    label: 'Analytics',
    tabs: [
      { id: 'studio',    label: '📊 Studio' },
      { id: 'studies',   label: '📊 კვლევები' },
      { id: 'semantics', label: '🔬 Semantics' },
      { id: 'research',  label: '🔬 Research'    },
      { id: 'qlib',      label: '🧪 QLIB' },
      { id: 'combolab',  label: '🧬 Combo Lab' },
      { id: 'aijournal', label: '🤖 AI Journal' },
    ],
  },
  {
    label: 'System',
    tabs: [
      { id: 'howitworks', label: '❔ How It Works' },
      { id: 'admin',      label: '⚙ Admin' },
    ],
  },
]

const TABS = TAB_GROUPS.flatMap(g => g.tabs)
const VALID_TAB_IDS = new Set(TABS.map(t => t.id))
const TF_OPTIONS = ['1w', '1d', '4h', '1h', '30m', '15m']

// Tabs that manage their own chart or don't need the global chart
// superchart now embeds its own unified CodeCandleChart, so hide the global one there
const NO_CHART_TABS = new Set(['vtjournal', 'blindreplay', 'turbo', 'dashboard', 'brain', 'analytics', 'studio', 'superchart', 'day1h', 'qlib', 'aijournal', 'pulse', 'combolab', 'hvzones', 'focus', 'ema200hold', 'spikezones', 'sitscan', 'studies', 'triangles', 'bases', 'gannzones', 'zoneedge', 'setups', 'atomic', 'atomicjournal', 'capitjournal', 'capitatomjournal', 'pumplog', 'edge', 'semantics', 'research', 'companyintel'])

export default function App() {
  const [watchlist, setWatchlist] = useState(
    () => LS.get('watchlist', ['AAPL', 'TSLA', 'NVDA'])
  )
  const [selected, setSelected] = useState(
    () => LS.get('selected_ticker', 'AAPL')
  )
  // Full screener row for `selected` (signals + stats shown above the chart); null when selected from a non-grid source
  const [selectedRow, setSelectedRow] = useState(null)
  const [selectedMeta, setSelectedMeta] = useState(null)  // grid config to replay the row identically
  const [tf, setTf] = useState(
    () => LS.get('tf', '1d')
  )
  const [activeTab, setActiveTab] = useState(() => {
    const saved = LS.get('active_tab', 'dashboard')
    return VALID_TAB_IDS.has(saved) ? saved : 'dashboard'
  })
  const [analyzeChart, setAnalyzeChart] = useState({ ticker: null, tf: '1d' })
  const [scTicker, setScTicker] = useState(null)
  const [chartTrade, setChartTrade] = useState(null)   // journal trade → signal/buy/sell overlay on superchart
  const [scTf, setScTf]         = useState('1d')
  const chartInstanceRef        = useRef(null)
  const [chartReady, setChartReady] = useState(false)
  const [sidebarCollapsed, setSidebarCollapsed] = useState(
    () => LS.get('sidebar_collapsed', false)
  )
  const [mobileSidebarOpen, setMobileSidebarOpen] = useState(false)

  const handleChartReady = useCallback((chart) => {
    chartInstanceRef.current = chart
    setChartReady(!!chart)
  }, [])

  useEffect(() => { LS.set('watchlist', watchlist) }, [watchlist])
  useEffect(() => { LS.set('selected_ticker', selected) }, [selected])
  useEffect(() => { LS.set('tf', tf) }, [tf])
  useEffect(() => { LS.set('active_tab', activeTab) }, [activeTab])
  useEffect(() => { LS.set('sidebar_collapsed', sidebarCollapsed) }, [sidebarCollapsed])

  // 🔬 other panels can open a tab (Superchart bar → Analytics console)
  useEffect(() => {
    const h = e => { if (e.detail) setActiveTab(e.detail) }
    window.addEventListener('sachoki-open-tab', h)
    return () => window.removeEventListener('sachoki-open-tab', h)
  }, [])

  // Cmd/Ctrl + B toggles sidebar collapsed state
  useEffect(() => {
    const onKey = (e) => {
      if ((e.metaKey || e.ctrlKey) && (e.key === 'b' || e.key === 'B')) {
        e.preventDefault()
        setSidebarCollapsed(v => !v)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const handleSelect       = (ticker, row = null, meta = null) => { setSelected(ticker); setSelectedRow(row); setSelectedMeta(meta) }
  const handleAddTicker    = (t) => setWatchlist(prev => [...new Set([...prev, t.toUpperCase()])])
  const handleRemoveTicker = (t) => setWatchlist(prev => prev.filter(x => x !== t))
  const handleOpenChart    = useCallback((ticker, trade = null) => {
    setSelected(ticker)
    setChartTrade(trade && trade.ticker ? trade : (trade ? { ...trade, ticker } : null))
    setActiveTab('superchart')
  }, [])

  // ☁️ analytics → open a ticker on the Superchart (🌊 situation scanner)
  useEffect(() => {
    const h = e => { if (e.detail?.ticker) handleOpenChart(e.detail.ticker) }
    window.addEventListener('sachoki-open-chart', h)
    return () => window.removeEventListener('sachoki-open-chart', h)
  }, [handleOpenChart])

  const chartTicker =
    activeTab === 'superchart' && scTicker           ? scTicker :
    activeTab === 'analyze'    && analyzeChart.ticker ? analyzeChart.ticker :
    selected
  const chartTf =
    activeTab === 'superchart' && scTicker           ? scTf :
    activeTab === 'analyze'    && analyzeChart.ticker ? analyzeChart.tf :
    tf

  const activeTabLabel = TABS.find(t => t.id === activeTab)?.label || ''

  return (
    <div className="min-h-screen flex bg-md-surface text-md-on-surface">
      {/* ── Left sidebar navigation ──────────────────────────────────────── */}
      <AppSidebar
        groups={TAB_GROUPS}
        activeTab={activeTab}
        onSelectTab={setActiveTab}
        collapsed={sidebarCollapsed}
        onToggleCollapsed={() => setSidebarCollapsed(v => !v)}
        mobileOpen={mobileSidebarOpen}
        onCloseMobile={() => setMobileSidebarOpen(false)}
      />

      {/* ── Right column: trading control top bar + content ──────────────── */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="sticky top-0 z-30 flex items-center gap-3 px-3 md:px-4 h-14 shadow-md-2 bg-md-surface-high shrink-0">
          {/* Mobile hamburger */}
          <button
            onClick={() => setMobileSidebarOpen(true)}
            aria-label="Open menu"
            className="md:hidden p-1.5 rounded-md-sm text-md-on-surface-var hover:bg-white/5"
          >
            <svg width="20" height="20" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
              <path d="M3 6h14M3 10h14M3 14h14" />
            </svg>
          </button>

          {/* Brand (visible only on mobile — sidebar header shows it on desktop) */}
          <div className="flex md:hidden items-center gap-2 shrink-0">
            <span className="text-base font-semibold tracking-tight text-md-primary">Sachoki</span>
          </div>

          {/* Current page label */}
          <div className="hidden md:flex items-center gap-2 shrink-0">
            <span className="text-sm font-medium text-md-on-surface truncate max-w-[200px]">
              {activeTabLabel}
            </span>
            <span className="text-[10px] text-md-on-surface-var/70">v4.8.116</span>
          </div>

          {/* Timeframe segmented control */}
          <div className="flex rounded-md-sm overflow-hidden border border-md-outline-var shrink-0">
            {TF_OPTIONS.map((t, i) => (
              <button
                key={t}
                onClick={() => setTf(t)}
                className={[
                  'px-2.5 sm:px-3 py-1.5 text-xs font-medium transition-colors duration-100',
                  i > 0 ? 'border-l border-md-outline-var' : '',
                  tf === t
                    ? 'bg-md-primary-container text-md-on-primary-container'
                    : 'text-md-on-surface-var hover:bg-white/5',
                ].join(' ')}
              >
                {t}
              </button>
            ))}
          </div>

          {/* Ticker input */}
          <div className="flex-1 min-w-0 max-w-sm">
            <TickerInput
              watchlist={watchlist}
              onAdd={handleAddTicker}
              onRemove={handleRemoveTicker}
              tf={tf}
              onTfChange={setTf}
            />
          </div>

          {/* Selected ticker pill (desktop) */}
          {selected && (
            <div className="hidden lg:flex items-center gap-1.5 px-2 py-1 rounded-md-sm bg-md-surface-con border border-md-outline-var">
              <span className="text-[10px] text-md-on-surface-var">Sel</span>
              <span className="text-xs font-mono font-semibold text-md-on-surface">{selected}</span>
            </div>
          )}
        </header>
        <SystemBusyBar />

        {/* ── Content area ───────────────────────────────────────────────── */}
        <main className="flex flex-col gap-3 p-3 flex-1 min-w-0">
        {/* Global chart — hidden on dashboard and turbo tabs */}
        {!NO_CHART_TABS.has(activeTab) && (
          <div style={{ minHeight: '340px' }}>
            {selectedRow && selectedRow.ticker === chartTicker && selectedMeta && (
              <div className="mb-2 rounded-xl border border-md-outline-var bg-md-surface-con overflow-hidden">
                <ScannerDataGrid
                  pinned
                  results={[selectedRow]}
                  variant={selectedMeta.variant}
                  effectiveScoreCol={selectedMeta.effectiveScoreCol}
                  universe={selectedMeta.universe}
                  localTf={selectedMeta.localTf}
                  pmData={selectedMeta.pmData}
                  onSelectTicker={handleSelect}
                />
              </div>
            )}
            <CodeCandleChart
              ticker={chartTicker}
              tf={chartTf}
              height={380}
              showSector
              showFooter={false}
              onChartReady={handleChartReady}
            />
          </div>
        )}

        {/* Tab content */}
        <div className="min-h-[400px]">
         <Suspense fallback={<div className="flex items-center justify-center py-20 text-md-on-surface-var text-sm animate-pulse">loading…</div>}>
          {activeTab === 'dashboard' && (
            <TradingDashboardPanel
              onSelectTicker={handleSelect}
              onAddToWatchlist={handleAddTicker}
              watchlistTickers={watchlist}
              onOpenChart={handleOpenChart}
            />
          )}

          {/* Always-mounted: preserve scan results on tab switch */}
          <div style={{ display: activeTab === 'turbo' ? 'block' : 'none' }}>
            <TurboScanPanel onSelectTicker={handleSelect} />
          </div>
          <div style={{ display: activeTab === 'ultra' ? 'block' : 'none' }}>
            <UltraScanPanel onSelectTicker={handleSelect} />
          </div>

          {activeTab === 'watchlist'      && <PersonalWatchlistPanel watchlistTickers={watchlist} onSelectTicker={handleSelect} onAddTicker={handleAddTicker} onRemoveTicker={handleRemoveTicker} />}
          {activeTab === 'semantics'      && <N0Screen />}
          {activeTab === 'research'       && <ResearchPanel />}
          {activeTab === 'combined'       && <CombinedScanPanel tf={tf} onSelectTicker={handleSelect} />}
          {activeTab === 'predictor'      && <PredictorPanel ticker={selected} tf={tf} />}
          {activeTab === 'scanner'        && <ScannerPanel tf={tf} onSelectTicker={handleSelect} />}
          {activeTab === 'tzlstats'       && <TZLStatsPanel ticker={selected} tf={tf} />}
          {activeTab === 'corr'           && <SignalCorrelPanel />}
          {activeTab === 'superchart'     && <SuperchartPanel initialTicker={selected} initialTf={tf} initialTrade={chartTrade} onTickerChange={(t, f) => { setScTicker(t); setScTf(f) }} />}
          {activeTab === 'day1h'          && <SuperchartPanel key="sc1h" initialTicker={selected} initialTf="1d" with1H onTickerChange={(t, f) => { setScTicker(t); setScTf(f) }} />}
          {activeTab === 'brain'          && <BrainPanel onSelectTicker={handleSelect} onOpenChart={handleOpenChart} />}
          {activeTab === 'analytics'      && <AnalyticsConsole />}
          {activeTab === 'sectors'        && <SectorAnalysisPanel onSelectTicker={handleSelect} />}
          {activeTab === 'globalmkts'     && <GlobalMarketsPanel onOpenChart={handleOpenChart} />}
          {activeTab === 'analyze'        && <TickerAnalysisPanel onAddToWatchlist={handleAddTicker} onChartChange={setAnalyzeChart} />}
          {activeTab === 'replay'         && <ReplayPanel />}
          {activeTab === 'blindreplay'    && <BlindReplayPanel />}
          {activeTab === 'tzwlnbb'        && <TZWLNBBPanel />}
          {activeTab === 'tzintelligence' && <TZIntelligencePanel onSelectTicker={handleSelect} />}
          {activeTab === 'rarereversal'   && <RareReversalPanel />}
          {activeTab === 'sequences'      && <SequenceScanPanel />}
          {activeTab === 'howitworks'     && <HowItWorksPanel />}
          {activeTab === 'portfolio'      && <PortfolioPanel />}
          {activeTab === 'vtjournal'      && <VtJournalPanel />}
          {activeTab === 'chartobs'       && <ChartObsPanel onSelectTicker={handleSelect} />}
          {activeTab === 'sigreplay'      && <UltraPumpResearchPanel />}
          {activeTab === 'pumplog'        && <PumpLogPanel />}
          {activeTab === 'studio'         && <StudioPanel />}
          {activeTab === 'qlib'           && <QlibPanel />}
          {activeTab === 'aijournal'      && <AiJournalPanel />}
          {activeTab === 'combolab'       && <ComboLabPanel />}
          {activeTab === 'pulse'          && <IndustryPulsePanel />}
          {activeTab === 'hvzones'        && <HVZonesPanel />}
          {activeTab === 'focus'          && <FocusSetupPanel />}
          {activeTab === 'ema200hold'     && <Ema200HoldPanel />}
          {activeTab === 'spikezones'     && <SpikeZonesPanel />}
          {activeTab === 'sitscan'        && <SituationScanPanel />}
          {activeTab === 'studies'        && <StudiesPanel />}
          {activeTab === 'triangles'      && <TrianglesPanel />}
          {activeTab === 'bases'          && <BasesPanel />}
          {activeTab === 'gannzones'      && <GannZonesPanel />}
          {activeTab === 'zoneedge'       && <ZoneEdgePanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'companyintel'   && <CompanyIntelPanel onSelectTicker={handleSelect} />}
          {activeTab === 'edge'           && <EdgeBoardPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'edgereplay'     && <EdgeReplayPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'seqrules'       && <SeqRulesPanel onSelectTicker={(t) => handleSelect(t)} />}
          {activeTab === 'setups'         && <SetupsBoardPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'atomic'         && <AtomicScanPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'atomicjournal'  && <AtomicJournalPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'capitjournal'   && <CapitJournalPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'capitatomjournal' && <CapitAtomJournalPanel onSelectTicker={handleOpenChart} />}
          {activeTab === 'admin'          && <AdminPanel />}
         </Suspense>
        </div>
        </main>
      </div>
      <MineJobBadge hidden={activeTab === 'analytics'} />
    </div>
  )
}
