import { useEffect, useMemo, useState } from 'react'
import { api } from '../api'
import { lazy, Suspense } from 'react'
// 2026-11-10 (user "am ganyofilebebs minda rom supercharti qondet zustad"): the full Superchart replaces the tab's own chart;
// the tab's overlays go in through chartExtra. Lazy — SuperchartPanel is the app's heaviest chunk.
const SuperchartPanel = lazy(() => import('./SuperchartPanel'))
const SC_FALLBACK = <div className="text-[11px] text-md-on-surface-var p-2">Superchart იტვირთება…</div>
import { COLORS, wordsOf, termsOf, nameOf, useSituationZones, buildClouds } from './SituationCloudBar'

// ☁️ Situations scan (user 2026-11-07: "like Spike-Zones, but for our saved analytics situations — pick them, the tickers that
// are in those zones NOW appear, chart on the right"). Left: pick saved ⭐ situations / combinations (≤ 8) → every ticker
// in ≥ K of them on the last lake day (+ streak, + the saved code firing today); right: the chart with their clouds.
// Descriptive watchlist — the ∑ overlap was NOT stronger in the 20-year by-year read (2026-11-07).
const KEY = 'sitscan.picked', MAX = 8
const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || '[]') } catch (_) { return [] } }

export default function SituationScanPanel() {
  const [favs, setFavs] = useState(null)
  const [sel, setSel] = useState(load)
  const [today, setToday] = useState({})        // id → /situation-today result
  const [kmin, setKmin] = useState(1)
  const [fresh, setFresh] = useState(0)          // streak ≤ N days (0 = any)
  const [codeOnly, setCodeOnly] = useState(false)
  const [q, setQ] = useState('')
  const [ticker, setTicker] = useState(null)
  useEffect(() => { api.analyticsSaved().then(v => setFavs((v.favourites || []).filter(f => f.words?.length))).catch(() => setFavs([])) }, [])
  useEffect(() => { try { localStorage.setItem(KEY, JSON.stringify(sel)) } catch (_) {} }, [sel])
  const picked = useMemo(() => (favs ? sel.map(id => favs.find(f => f.id === id)).filter(Boolean) : []), [favs, sel])
  // one /situation-today per picked situation (cached here per id)
  useEffect(() => {
    picked.filter(f => !today[f.id]).forEach(f => {
      setToday(t => ({ ...t, [f.id]: { loading: true } }))
      api.analyticsSituationToday(wordsOf(f), termsOf(f)).then(v => setToday(t => ({ ...t, [f.id]: v })))
        .catch(e => setToday(t => ({ ...t, [f.id]: { error: String(e) } })))
    })
  }, [picked])  // eslint-disable-line react-hooks/exhaustive-deps

  const rows = useMemo(() => {
    const m = new Map()
    picked.forEach((f, i) => (today[f.id]?.rows || []).forEach(r => {
      const x = m.get(r.ticker) || { ticker: r.ticker, sits: [], codes: [] }
      if (r.situation) x.sits.push({ id: f.id, i, streak: r.streak })
      if (r.code) x.codes.push({ id: f.id, i })
      m.set(r.ticker, x)
    }))
    const s = q.trim().toUpperCase()
    return [...m.values()].map(x => ({ ...x, n: x.sits.length, minStreak: x.sits.length ? Math.min(...x.sits.map(z => z.streak)) : null }))
      .filter(x => x.n >= kmin && (!fresh || (x.minStreak != null && x.minStreak <= fresh)) && (!codeOnly || x.codes.length) && (!s || x.ticker.includes(s)))
      .sort((a, b) => b.n - a.n || b.codes.length - a.codes.length || (a.minStreak ?? 999) - (b.minStreak ?? 999) || a.ticker.localeCompare(b.ticker))
  }, [picked, today, kmin, fresh, codeOnly, q])
  useEffect(() => { if (rows.length && !rows.some(r => r.ticker === ticker)) setTicker(rows[0].ticker) }, [rows])  // eslint-disable-line react-hooks/exhaustive-deps

  const res = useSituationZones(ticker, picked, false)
  const { clouds, marks } = useMemo(() => buildClouds(picked, res), [picked, res])
  const tog = id => setSel(s => s.includes(id) ? s.filter(x => x !== id) : (s.length >= MAX ? [...s.slice(1), id] : [...s, id]))
  const loading = picked.some(f => today[f.id]?.loading)
  const day = picked.map(f => today[f.id]?.day).find(Boolean)
  const errs = picked.filter(f => today[f.id]?.error)
  const color = i => COLORS[i % COLORS.length].edge
  const openSuper = t => {
    try { localStorage.setItem('superchart_clouds', JSON.stringify(sel.slice(0, MAX))) } catch (_) {}
    window.dispatchEvent(new CustomEvent('sachoki-open-chart', { detail: { ticker: t } }))
  }

  return (
    <div className="flex gap-4 p-4 text-sm text-md-on-surface min-h-full bg-md-surface">
      {/* left: situations + tickers */}
      <div className="w-[420px] shrink-0 flex flex-col gap-3">
        <div className="text-base font-semibold">☁️ სიტუაციები — ვინ არის ახლა</div>
        <div className="rounded-xl bg-md-surface-con border border-md-outline-var p-3">
          <div className="text-xs text-md-on-surface-var mb-2">შენახული სიტუაციები (ანალიტიკა → 📁) · აირჩიე ≤ {MAX}</div>
          {!favs && <div className="text-md-on-surface-var">იტვირთება…</div>}
          {favs && !favs.length && <div className="text-md-on-surface-var">შენახული სიტუაცია ჯერ არ არის — ანალიტიკა → ⛏ შედეგი → ☆</div>}
          <div className="max-h-[220px] overflow-auto -mx-1">
            {(favs || []).map(f => {
              const i = sel.indexOf(f.id), on = i >= 0, t = today[f.id]
              return <button key={f.id} onClick={() => tog(f.id)} aria-pressed={on}
                className={`w-full flex items-center gap-2 text-left px-2 py-1 rounded-lg ${on ? 'bg-md-surface-high' : 'hover:bg-md-surface-high'}`}
                title={wordsOf(f).map(w => `${w.ka}${w.lag ? ` ~${w.lag}დ` : ''}`).join(' ∧ ')}>
                <span className="shrink-0" style={{ width: 10, height: 10, borderRadius: 3, background: on ? color(i) : 'transparent', border: `1.5px solid ${on ? color(i) : '#5b5b70'}` }} />
                <span className="font-mono w-9 shrink-0">{f.id}</span>
                <span className="truncate flex-1 text-md-on-surface-var">{nameOf(f)}</span>
                {on && <span className="text-[11px] text-md-on-surface-var whitespace-nowrap">{t?.loading ? '…' : t?.error ? '—' : `${(t?.rows || []).filter(r => r.situation).length} ახლა`}</span>}
              </button>
            })}
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="text-md-on-surface-var">ერთად ≥</span>
          <span className="inline-flex rounded-lg border border-md-outline-var overflow-hidden">
            {Array.from({ length: Math.max(1, picked.length) }, (_, j) => j + 1).map(k =>
              <button key={k} onClick={() => setKmin(k)} aria-pressed={kmin === k}
                className={`px-2 py-1 ${kmin === k ? 'bg-md-primary-container text-md-on-primary-container' : 'text-md-on-surface-var hover:text-md-on-surface'}`}>{k}</button>)}
          </span>
          <select value={fresh} onChange={e => setFresh(+e.target.value)} title="რამდენი დღეა ზედიზედ სიტუაციაშია (ახალი შესვლა = პატარა რიცხვი)"
            className="bg-md-surface border border-md-outline-var rounded-lg px-2 py-1">
            {[[0, 'ნებისმიერი ხანი'], [1, 'დღეს შევიდა'], [3, '≤ 3 დღე'], [5, '≤ 5 დღე'], [10, '≤ 10 დღე']].map(([v, l]) => <option key={v} value={v}>{l}</option>)}
          </select>
          <button onClick={() => setCodeOnly(!codeOnly)} aria-pressed={codeOnly}
            className={`px-2 py-1 rounded-lg border ${codeOnly ? 'bg-md-primary-container text-md-on-primary-container border-md-primary-container' : 'border-md-outline-var text-md-on-surface-var'}`}>▲ კოდი დღეს</button>
          <input value={q} onChange={e => setQ(e.target.value)} placeholder="ტიკერი…" className="w-24 bg-md-surface border border-md-outline-var rounded-lg px-2 py-1" />
        </div>
        <div className="text-xs text-md-on-surface-var">{day ? `ბოლო დღე ${day} · ` : ''}{loading ? 'ითვლება…' : `${rows.length} ტიკერი`}{errs.length ? ` · ${errs.map(f => f.id).join(', ')}: შეცდომა` : ''}</div>
        <div className="rounded-xl bg-md-surface-con border border-md-outline-var overflow-auto max-h-[calc(100vh-430px)] min-h-[200px]">
          {!picked.length ? <div className="p-3 text-md-on-surface-var">აირჩიე სიტუაცია ზემოთ.</div> : !rows.length && !loading ? <div className="p-3 text-md-on-surface-var">ამ ფილტრით დღეს არავინაა.</div> :
            <table className="w-full">
              <thead><tr className="text-[11px] text-md-on-surface-var text-left"><th className="px-3 py-2">ტიკერი</th><th className="px-2">∑</th><th className="px-2">სიტუაციები · დღე</th><th className="px-2">▲</th></tr></thead>
              <tbody>{rows.slice(0, 400).map(x =>
                <tr key={x.ticker} onClick={() => setTicker(x.ticker)} onDoubleClick={() => openSuper(x.ticker)}
                  className={`cursor-pointer border-t border-md-outline-var ${ticker === x.ticker ? 'bg-md-primary-container' : 'hover:bg-md-surface-high'}`}
                  title="დაჭერა → ჩარტი მარჯვნივ · ორმაგი დაჭერა → Superchart (იგივე ღრუბლებით)">
                  <td className="px-3 py-1.5 font-mono font-semibold">{x.ticker}</td>
                  <td className="px-2">{x.n}</td>
                  <td className="px-2">{x.sits.map(z => <span key={z.id} className="mr-2 whitespace-nowrap" style={{ color: color(z.i) }}>{z.id}<span className="text-md-on-surface-var"> {z.streak}დ</span></span>)}</td>
                  <td className="px-2">{x.codes.map(z => <span key={z.id} className="mr-1" style={{ color: color(z.i) }}>{z.id}</span>)}</td>
                </tr>)}</tbody>
            </table>}
          {rows.length > 400 && <div className="p-2 text-[11px] text-md-on-surface-var">ნაჩვენებია 400 / {rows.length} — გაამკაცრე ფილტრი</div>}
        </div>
        <div className="text-[11px] text-md-on-surface-var leading-relaxed">
          „Nდ“ = რამდენი დღეა ზედიზედ ამ სიტუაციაში · ▲ = სიტუაციის შენახული კოდი დღეს გაეშვა ·
          აღწერაა, არა ყიდვის სიგნალი (20-წლიანი წაკითხვით რამდენიმე სიტუაციის თანხვედრა უფრო ძლიერი არ იყო).
        </div>
      </div>

      {/* right: chart with the picked situations' clouds */}
      <div className="flex-1 min-w-0">
        {ticker ? <>
          <div className="flex flex-wrap items-center gap-3 mb-2">
            <span className="text-lg font-semibold font-mono">{ticker}</span>
            {picked.map((f, i) => { const r = res[f.id]; return r && !r.error &&
              <span key={f.id} className="text-xs whitespace-nowrap" style={{ color: color(i) }}>{f.id} <span className="text-md-on-surface-var">{r.zones.length} ზონა{r.open ? ' · ● ღიაა' : ''}{r.fires.length ? ` · ▲ ${r.fires_in}/${r.fires.length} შიგნით` : ''}</span></span> })}
            <button onClick={() => openSuper(ticker)} className="ml-auto text-md-primary hover:underline text-xs">Superchart →</button>
          </div>
          <div className="rounded-xl overflow-hidden border border-md-outline-var">
            <Suspense fallback={SC_FALLBACK}>
              <SuperchartPanel key={ticker} initialTicker={ticker} initialTf="1d" chartExtra={{ clouds, cloudMarks: marks }} />
            </Suspense>
          </div>
        </> : <div className="text-md-on-surface-var italic p-4">{picked.length ? (loading ? 'ითვლება…' : 'აირჩიე ტიკერი მარცხნივ.') : 'აირჩიე სიტუაციები მარცხნივ.'}</div>}
      </div>
    </div>
  )
}
