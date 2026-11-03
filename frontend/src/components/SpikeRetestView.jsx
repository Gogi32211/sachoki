import { useState, useEffect, useMemo } from 'react'
import CodeCandleChart from './CodeCandleChart'

// ↩️ Spike-bar retest — a volume spike, price leaves ABOVE the spike candle, comes back into it within N bars and
// CLOSES above it again (user, 2026-11-03). Watchlist only — SPIKE_RETEST_V1 (20 y) = 0/3 NULL.
const REL = {
  above:  { color: '#38bdf8', shape: '↑', label: 'AB', text: 'today’s close is above the spike candle' },
  inside: { color: '#22c55e', shape: '●', label: 'IN', text: 'today’s close is back inside the spike candle' },
  below:  { color: '#f472b6', shape: '↓', label: 'BL', text: 'today’s close is below the spike candle (retest failed later)' },
}
const SORTS = {
  recent: { label: 'newest retest', fn: (a, b) => a.bars_since_retest - b.bars_since_retest || b.spike_mult - a.spike_mult },
  spike:  { label: 'spike vol×',    fn: (a, b) => b.spike_mult - a.spike_mult },
  depth:  { label: 'deepest retest', fn: (a, b) => b.retest_depth_pct - a.retest_depth_pct },
  run:    { label: 'run above',     fn: (a, b) => b.run_above_pct - a.run_above_pct },
  quiet:  { label: 'quiet retest',  fn: (a, b) => (a.retest_vol_mult ?? 9) - (b.retest_vol_mult ?? 9) },
}
// per-timeframe option lists (bars) — shared with SpikeZonesPanel. 4h: 2 bars a session, 1h: ~7, 1w: ~4.3 bars a month.
// gap = spikes ≤ gap bars apart are one episode (zones) · rtGap = the same for the retest's spike candle (backend MERGE_GAP_TF / RT_GAP_TF)
export const SPIKE_TF = {
  '1d': { label: '1D', perMonth: 21, lookback: [120, 180, 250], lookbackDef: 180, span: [20, 40, 60], spanDef: 40,
          within: [5, 10, 20], withinDef: 10, recent: [1, 3, 5, 10, 20], recentDef: 5, atr: [0, 1, 2, 4], atrDef: 1, gap: 5, rtGap: 2 },
  '4h': { label: '4H', perMonth: 42, lookback: [120, 250, 500], lookbackDef: 250, span: [20, 40, 80], spanDef: 40,
          within: [4, 6, 10], withinDef: 6, recent: [1, 2, 4, 10], recentDef: 2, atr: [0, 0.5, 1, 2], atrDef: 0.5, gap: 2, rtGap: 1 },
  '1h': { label: '1H', perMonth: 147, lookback: [350, 700, 1050], lookbackDef: 700, span: [70, 140, 280], spanDef: 140,
          within: [7, 14, 35], withinDef: 14, recent: [1, 7, 14, 35], recentDef: 7, atr: [0, 0.3, 0.5, 1], atrDef: 0.3, gap: 7, rtGap: 3 },
  '1w': { label: '1W', perMonth: 4.3, lookback: [52, 104, 156], lookbackDef: 104, span: [8, 13, 26], spanDef: 13,
          within: [2, 4, 8], withinDef: 4, recent: [1, 2, 4, 8], recentDef: 2, atr: [0, 2, 4, 8], atrDef: 2, gap: 2, rtGap: 1 },
}
// "≈ 5 mo" / "≈ 2 d" next to a bar count
export const approx = (tf, n) => {
  const m = n / SPIKE_TF[tf].perMonth
  if (m >= 1.5) return `≈${Math.round(m)} mo`
  if (tf === '1h' || tf === '4h') return `≈${Math.max(1, Math.round(n / (tf === '1h' ? 7 : 2)))} d`
  if (tf === '1w') return `${n} wk`
  return `≈${Math.max(1, Math.round(m * 4.3))} wk`
}
const sel = 'px-1.5 py-0.5 text-[11px] rounded bg-md-surface-high border border-white/10 text-md-on-surface'
const fmtPct = (v) => v == null ? '—' : `${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%`

export default function SpikeRetestView({ switcher, tf = '1d' }) {
  const cfg = SPIKE_TF[tf]
  const [params, setParams] = useState({ vol_x: 3, within: cfg.withinDef, recent: cfg.recentDef, zone: 'range' })
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [loading, setLoading] = useState(false)
  const [selected, setSelected] = useState(null)
  const [relF, setRelF] = useState({ above: true, inside: true, below: false })
  const [candle, setCandle] = useState('any')          // spike candle colour: any | green | red
  const [minRun, setMinRun] = useState(2)              // % the price went above the candle before coming back
  const [allowUnder, setAllowUnder] = useState(true)   // retest wick may pierce the whole candle
  const [minPrice, setMinPrice] = useState(1)
  const [minDv, setMinDv] = useState(0.5)
  const [minAtr, setMinAtr] = useState(cfg.atrDef)     // ATR % of THIS tf's bar
  const [hideSeam, setHideSeam] = useState(true)
  const [sortKey, setSortKey] = useState('recent')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)

  const qs = `?vol_x=${params.vol_x}&within=${params.within}&recent=${params.recent}&zone=${params.zone}&tf=${tf}`
  const chartQs = `?vol_x=${params.vol_x}&within=${params.within}&zone=${params.zone}&tf=${tf}`
  useEffect(() => {
    let dead = false
    setLoading(true); setErr(null)
    fetch(`/api/spike-zones/retest${qs}`).then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
      .finally(() => !dead && setLoading(false))
    return () => { dead = true }
  }, [qs])

  const rows = useMemo(() => {
    const arr = (data?.rows || []).filter(r =>
      relF[r.rel]
      && (candle === 'any' || (candle === 'green') === r.spike_green)
      && r.run_above_pct >= minRun && (allowUnder || !r.undercut)
      && r.close >= minPrice && (r.dollar_vol_m ?? 0) >= minDv && (r.atr_pct ?? 0) >= minAtr
      && (!hideSeam || !r.seam)
      && (!search || r.ticker.includes(search.toUpperCase())))
    return arr.sort(SORTS[sortKey].fn)
  }, [data, relF, candle, minRun, allowUnder, minPrice, minDv, minAtr, hideSeam, sortKey, search])

  useEffect(() => {
    if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker)
  }, [rows, selected])

  const tickers = [...new Set(rows.map(r => r.ticker))]
  const copy = () => {
    navigator.clipboard?.writeText(tickers.join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  }
  const setP = (k, num = true) => (e) => setParams(p => ({ ...p, [k]: num ? Number(e.target.value) : e.target.value }))
  const selRows = rows.filter(r => r.ticker === selected)

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[420px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          {switcher}
          <div className="text-xs text-md-on-surface-var">
            {loading ? 'scanning…' : data ? `as-of ${data.as_of} · ${tickers.length} tickers · ${rows.length} retests (of ${data.count})` : ''}
          </div>
          <div className="text-[10px] text-md-on-surface-var leading-snug">
            სპაიკი → ფასი სპაიკ-სანთლის ზემოთ გავიდა → დაბრუნდა სანთელში (retest) და ზემოთ დაიხურა.
            სადამკვირვებლო სიაა, არა სიგნალი: 20 წლის ტესტი SPIKE_RETEST_V1 = 0/3 NULL (საშუალოდ ≈ ბაზარი, მედიანა −3 %).
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>spike ≥ <select className={sel} value={params.vol_x} onChange={setP('vol_x')}>
              {[2, 3, 5].map(v => <option key={v} value={v}>×{v}</option>)}</select></label>
            <label title="the retest must come ≤ N bars after the spike">within <select className={sel} value={params.within} onChange={setP('within')}>
              {cfg.within.map(v => <option key={v} value={v}>{v} bars ({approx(tf, v)})</option>)}</select></label>
            <label title="the retest bar is among the last N bars">retest in last <select className={sel} value={params.recent} onChange={setP('recent')}>
              {cfg.recent.map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label title="range = spike candle high–low · body = open–close">zone <select className={sel} value={params.zone} onChange={setP('zone', false)}>
              <option value="range">high–low</option><option value="body">body</option></select></label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            {Object.entries(REL).map(([k, v]) => (
              <button key={k} title={v.text} onClick={() => setRelF(s => ({ ...s, [k]: !s[k] }))}
                className={`px-1.5 py-0.5 rounded text-[10px] font-mono border ${relF[k] ? 'bg-md-surface-high border-white/30' : 'opacity-40 bg-md-surface border-white/10'}`}
                style={relF[k] ? { color: v.color } : {}}>{v.shape} {v.label}</button>
            ))}
            <label>candle <select className={sel} value={candle} onChange={e => setCandle(e.target.value)}>
              <option value="any">any</option><option value="green">green</option><option value="red">red</option></select></label>
            <label title="how far the price went above the spike candle before it came back">run ≥ <select className={sel} value={minRun} onChange={e => setMinRun(Number(e.target.value))}>
              {[0, 2, 5, 10].map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
            <label className="flex items-center gap-1" title="the retest wick may go below the whole spike candle (the close still ends above it)">
              <input type="checkbox" checked={allowUnder} onChange={e => setAllowUnder(e.target.checked)} />wick below ok</label>
          </div>
          <div className="flex flex-wrap gap-1.5 items-center text-[11px] text-md-on-surface-var">
            <label>$ ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[0, 1, 2, 5, 10, 21].map(v => <option key={v} value={v}>{v}</option>)}</select></label>
            <label>$vol ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[0, 0.5, 1, 5, 20].map(v => <option key={v} value={v}>{v}M</option>)}</select></label>
            <label title={`ATR of one ${cfg.label} bar as % of price — hides $10 SPAC shells`}>ATR ≥ <select className={sel} value={minAtr} onChange={e => setMinAtr(Number(e.target.value))}>
              {cfg.atr.map(v => <option key={v} value={v}>{v}%</option>)}</select></label>
            <label className="flex items-center gap-1" title="an open ≥ 3× or ≤ ⅓ of the prior close in the window — an unadjusted split suspect">
              <input type="checkbox" checked={hideSeam} onChange={e => setHideSeam(e.target.checked)} />hide split?</label>
            <label>sort <select className={sel} value={sortKey} onChange={e => setSortKey(e.target.value)}>
              {Object.entries(SORTS).map(([k, v]) => <option key={k} value={k}>{v.label}</option>)}</select></label>
          </div>
          <div className="flex gap-1.5">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="Search ticker…"
              className="flex-1 px-2 py-1 text-xs rounded bg-md-surface-high border border-white/10 text-md-on-surface placeholder-md-on-surface-var/50" />
            <button onClick={copy} disabled={!tickers.length} title="copy the filtered tickers (comma-separated) for a TradingView watchlist"
              className="px-2 py-1 text-[11px] rounded border border-white/15 bg-md-surface-high hover:bg-white/10">
              {copied ? '✓ copied' : `📋 ${tickers.length}`}</button>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs font-mono">{err}</div>}
          {rows.map(r => {
            const rel = REL[r.rel]
            const isSel = r.ticker === selected
            return (
              <div key={`${r.ticker}-${r.spike_date}`} onClick={() => setSelected(r.ticker)}
                className={`px-3 py-1.5 cursor-pointer border-b border-white/5 hover:bg-white/5 ${isSel ? 'bg-violet-900/30 border-l-2 border-l-violet-500' : ''}`}>
                <div className="flex items-baseline gap-2">
                  <span className="font-bold text-emerald-300">{r.ticker}</span>
                  <span className={`text-[10px] font-mono ${r.spike_green ? 'text-emerald-400' : 'text-rose-400'}`} title="spike candle volume ÷ 20-day average">×{r.spike_mult} spike</span>
                  <span className="text-[10px] font-mono text-amber-300" title="bars since the retest bar">RT {r.bars_since_retest === 0 ? 'today' : `${r.bars_since_retest}b ago`}</span>
                  <span style={{ color: rel.color }} className="text-[10px] font-mono" title={rel.text}>{rel.shape} {rel.label} {r.rel !== 'inside' ? fmtPct(r.dist_pct) : ''}</span>
                  <span className="text-[10px] text-md-on-surface-var ml-auto">${r.close}</span>
                </div>
                <div className="mt-0.5 text-[10px] text-md-on-surface-var font-mono">
                  ${r.zone_low}–${r.zone_high} · spike {r.spike_date} → RT {r.retest_date} (+{r.bars_to_retest}b) · run +{r.run_above_pct}%
                </div>
                <div className="text-[10px] text-md-on-surface-var/70 truncate">
                  depth {r.retest_depth_pct}%{r.undercut ? ' (wick below)' : ''} · RT vol× {r.retest_vol_mult} · ATR {r.atr_pct}% · ${r.dollar_vol_m}M/d{r.sector ? ` · ${r.sector}` : ''}{r.seam ? ' · ⚠ split?' : ''}
                </div>
              </div>
            )
          })}
          {data && !rows.length && !loading && <div className="p-4 text-xs text-md-on-surface-var italic">No tickers match filters.</div>}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3">
        {selected ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap">
              <span className="text-lg font-bold text-emerald-300">{selected}</span>
              <span className="text-xs text-md-on-surface-var">{selRows[0]?.name}</span>
              {selRows.map(z => (
                <span key={z.spike_date} className="text-[11px] font-mono text-fuchsia-300">
                  ${z.zone_low}–${z.zone_high} · spike {z.spike_date} ×{z.spike_mult} → RT {z.retest_date} · depth {z.retest_depth_pct}%
                </span>
              ))}
            </div>
            <div className="rounded-lg overflow-hidden border border-white/10 mb-3">
              <CodeCandleChart key={tf} ticker={selected} tf={tf} dbIntraday initialLimit={2000}
                height={520} zoneSource="spikert" zoneQuery={chartQs} showBarSelector={false} />
            </div>
            <div className="text-[11px] text-md-on-surface-var leading-relaxed">
              სპაიკი = მოცულობა ≥ ×{params.vol_x} {tf === '1h' || tf === '4h' ? 'სესიის იმავე ბარის (1-ლი, 2-ე…) ბოლო 20 სესიის საშუალოზე (პირველი ბარი ყოველთვის მძიმეა)' : '20-ბარიან საშუალოზე'} (≤ {cfg.rtGap} ბარით დაშორებული სპაიკები ერთია, აიღება ყველაზე დიდი) ·
              ზონა = სპაიკ-სანთლის {params.zone === 'body' ? 'სხეული (open–close)' : 'high–low'} ·
              retest = სპაიკიდან ≤ {params.within} ბარში, მას შემდეგ რაც close ზონის ზემოთ იყო, ბარის low ზონის ზედა კიდეს შეეხო და close ისევ ზემოთ დარჩა;
              თუ მანამდე close ზონის ქვემოთ ჩავიდა, მოვლენა არ ითვლება ·
              depth = რამდენად ღრმად შევიდა low სანთელში (0 % = ზედა კიდე, 100 % = ქვედა) · run = რამდენით ავიდა სანთლის ზემოთ retest-მდე ·
              ფერადი სანთლები = სპაიკი და retest ბარი (ჩარტზე ბოლო 250 ბარის ბოლო 3 მოვლენა).
            </div>
          </>
        ) : (
          <div className="text-sm text-md-on-surface-var italic">{loading ? 'Scanning…' : 'Pick a ticker on the left.'}</div>
        )}
      </div>
    </div>
  )
}
