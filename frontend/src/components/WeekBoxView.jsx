import { useState, useEffect, useMemo, lazy, Suspense } from 'react'
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))

// BOX7 — daily list (user 2026-12-27, RGTI Jul-Sep 2025 / AMD Feb-Apr 2026): weekly closes that stand 7+ weeks in a narrow zone, and the zones
// left up or down in the last 4 weeks. Backend: backend/week_box.py, the same rule as BOX7 / BOX↑ / BOX↓ on the Superchart. Watchlist only.
const sel = 'px-1.5 py-1 text-xs rounded bg-md-surface-high border border-white/15 text-md-on-surface'
const pct = v => `${v > 0 ? '+' : ''}${v}%`
const dm = d => `${d.slice(8, 10)}.${d.slice(5, 7)}`
const px = v => Number(v).toFixed(v < 1 ? 4 : 2)
const SIDES = [[0, 'ზონაშია'], [1, 'BOX↑'], [-1, 'BOX↓']]
const SORTS = { width: ['ვიწრო ჯერ', (a, b) => a.width_pct - b.width_pct], weeks: ['დიდხანს მდგომი', (a, b) => b.weeks - a.weeks],
  top: ['თავთან ახლოს', (a, b) => b.pos - a.pos], bottom: ['ფსკერთან ახლოს', (a, b) => a.pos - b.pos],
  ago: ['ახალი გარღვევა', (a, b) => (a.ago ?? 9) - (b.ago ?? 9) || a.width_pct - b.width_pct], dv: ['ბრუნვა', (a, b) => b.dollar_vol_m - a.dollar_vol_m] }

export default function WeekBoxView({ switcher }) {
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [selected, setSelected] = useState(null)
  const [side, setSide] = useState(0)
  const [minPrice, setMinPrice] = useState(8)
  const [minDv, setMinDv] = useState(10)
  const [width, setWidth] = useState(35)
  const [flat, setFlat] = useState(false)                    // zones under 5 % wide: mostly takeover targets and SPACs
  const [sort, setSort] = useState('width')
  const [search, setSearch] = useState('')
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    let dead = false
    fetch('/api/week-box').then(r => r.json())
      .then(d => { if (!dead) { d.error ? setErr(d.error) : setData(d) } })
      .catch(e => !dead && setErr(String(e)))
    return () => { dead = true }
  }, [])

  const all = useMemo(() => (data?.rows || []).filter(r => r.close >= minPrice && r.dollar_vol_m >= minDv && r.width_pct <= width && (flat || r.width_pct >= 5)
    && (!search || r.ticker.includes(search.toUpperCase()))), [data, minPrice, minDv, width, flat, search])
  const rows = useMemo(() => all.filter(r => r.side === side).sort(SORTS[sort][1]), [all, side, sort])
  useEffect(() => { if (rows.length && !rows.some(r => r.ticker === selected)) setSelected(rows[0].ticker) }, [rows, selected])
  const cur = rows.find(r => r.ticker === selected)
  const copy = () => navigator.clipboard?.writeText(rows.map(r => r.ticker).join(',')).then(() => { setCopied(true); setTimeout(() => setCopied(false), 1500) })
  const place = p => p > 67 ? 'თავთან' : p < 33 ? 'ფსკერთან' : 'შუაში'

  return (
    <div className="flex h-[calc(100vh-118px)] min-h-[500px] overflow-hidden">
      <div className="w-[400px] shrink-0 border-r border-white/10 flex flex-col">
        <div className="p-3 border-b border-white/10 space-y-2">
          {switcher}
          <div className="text-xs text-md-on-surface-var">{data ? `${data.as_of}-ის დახურვა${data.week_done ? '' : ' · მიმდინარე კვირა ჯერ არ ითვლება'}` : err ? '' : 'ითვლება…'}</div>
          <div className="text-xs text-md-on-surface-var leading-snug">
            ფასი 7 ან მეტი კვირა ერთ ვიწრო ზონაში დგას. BOX↑ და BOX↓ = კვირა ზონის გარეთ დაიხურა, ბოლო 4 კვირა. 2004–2026: ზონების 55 % ზემოთ გაირღვა,
            BOX↑-ის შემდეგ 8 კვირაში საშუალოდ +0.2 %, ჩვეულებრივ კვირაში +0.9 %. სადამკვირვებლო სიაა, არა სავაჭრო სიგნალი.
          </div>
          <div className="flex gap-3 text-sm">
            {SIDES.map(([k, t]) => (
              <button key={k} onClick={() => setSide(k)} aria-pressed={side === k}
                className={side === k ? 'font-bold text-md-on-surface underline underline-offset-4' : 'text-md-on-surface-var hover:text-md-on-surface'}>
                {t} {data ? all.filter(r => r.side === k).length : ''}</button>
            ))}
          </div>
          <div className="flex flex-wrap gap-2 items-center text-xs text-md-on-surface-var">
            <label>ფასი ≥ <select className={sel} value={minPrice} onChange={e => setMinPrice(Number(e.target.value))}>
              {[1, 3, 8, 21, 89].map(v => <option key={v} value={v}>${v}</option>)}</select></label>
            <label>ბრუნვა დღეში ≥ <select className={sel} value={minDv} onChange={e => setMinDv(Number(e.target.value))}>
              {[1, 5, 10, 50].map(v => <option key={v} value={v}>${v}M</option>)}</select></label>
            <label>სიგანე ≤ <select className={sel} value={width} onChange={e => setWidth(Number(e.target.value))}>
              {[10, 15, 20, 35, 50, 999].map(v => <option key={v} value={v}>{v === 999 ? 'ყველა' : `${v}%`}</option>)}</select></label>
            <label className="flex items-center gap-1" title="ასე ვიწრო ზონა ძირითადად აქვს კომპანიას, რომელსაც ყიდულობენ, ან SPAC-ს">
              <input type="checkbox" checked={flat} onChange={e => setFlat(e.target.checked)} />5 %-ზე ვიწროც</label>
            <label>რიგი <select className={sel} value={sort} onChange={e => setSort(e.target.value)}>
              {Object.entries(SORTS).map(([k, x]) => <option key={k} value={k}>{x[0]}</option>)}</select></label>
          </div>
          <div className="flex gap-2">
            <input value={search} onChange={e => setSearch(e.target.value)} placeholder="ტიკერი…" className={`flex-1 ${sel}`} />
            <button onClick={copy} disabled={!rows.length} title="ტიკერების კოპირება TradingView-ს სიისთვის" className={`${sel} hover:bg-white/10`}>
              {copied ? '✓ დაკოპირდა' : `📋 ${rows.length}`}</button>
          </div>
        </div>
        <div className="flex-1 overflow-y-auto">
          {err && <div className="p-3 text-rose-300 text-xs">სია ვერ ჩაიტვირთა: {err}</div>}
          {data && !rows.length && <div className="p-3 text-xs text-md-on-surface-var">არცერთი აქცია ამ ფილტრით</div>}
          {rows.map(r => (
            <button key={r.ticker} onClick={() => setSelected(r.ticker)}
              className={`block w-full text-left px-3 py-1.5 border-b border-white/5 hover:bg-white/5 ${r.ticker === selected ? 'bg-white/10' : ''}`}>
              <div className="flex items-baseline gap-2 text-sm">
                <span className="font-bold text-md-on-surface">{r.ticker}</span>
                <span className="text-xs text-md-on-surface">{r.weeks} კვირა · სიგანე {r.width_pct}%</span>
                <span className="ml-auto text-xs text-md-on-surface-var">${px(r.close)}</span>
              </div>
              <div className="text-xs text-md-on-surface">ზონა {px(r.low)}–{px(r.high)} · {r.side
                ? `გაირღვა ${dm(r.broke)} · მას შემდეგ ${pct(r.since_pct)}`
                : r.running ? `ახლა ${r.running > 0 ? 'ზემოთაა' : 'ქვემოთაა'}, კვირა ჯერ არ დახურულა` : `ფასი ${place(r.pos)}`}</div>
              <div className="text-xs text-md-on-surface-var">{dm(r.start)}-დან{r.report ? ` · ანგარიში ≈ ${r.report}` : ''}{r.seam ? ' · ⚠ შესაძლოა სპლიტი' : ''}</div>
            </button>
          ))}
        </div>
      </div>
      <div className="flex-1 min-w-0 overflow-y-auto p-3">
        {cur ? (
          <>
            <div className="mb-2 flex items-baseline gap-3 flex-wrap text-sm">
              <span className="text-lg font-bold text-md-on-surface">{cur.ticker}</span>
              <span className="text-md-on-surface-var">{cur.name}{cur.sector ? ` · ${cur.sector}` : ''}</span>
            </div>
            <Suspense fallback={<div className="text-sm text-md-on-surface-var p-2">Superchart იტვირთება…</div>}>
              <SuperchartPanel key={cur.ticker} initialTicker={cur.ticker} initialTf="1w" />
            </Suspense>
          </>
        ) : <div className="text-sm text-md-on-surface-var">{err ? '' : data ? 'ამ ფილტრით აქცია არ არის.' : 'ითვლება…'}</div>}
      </div>
    </div>
  )
}
