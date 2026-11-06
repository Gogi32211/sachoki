import { useEffect, useState } from 'react'
import { api } from '../api'
import { getMineJob, setMineJob } from '../lib/mineJob'

// ⛏ floating progress of a running bar-miner job on every page except Analytics (where the full panel shows it)
export default function MineJobBadge({ hidden }) {
  const [j, setJ] = useState(null)
  useEffect(() => {
    let alive = true, t = null
    const tick = async () => {
      const id = getMineJob()
      if (!id) { alive && setJ(null) } else {
        try { const v = await api.analyticsJob(id, 1); if (alive) setJ(v.state === 'gone' ? null : v) } catch (_) {}
      }
      if (alive) t = setTimeout(tick, getMineJob() ? 2000 : 5000)
    }
    tick(); const h = () => { clearTimeout(t); tick() }
    window.addEventListener('sachoki-mine-job', h)
    return () => { alive = false; clearTimeout(t); window.removeEventListener('sachoki-mine-job', h) }
  }, [])
  if (hidden || !j) return null
  const p = j.params || {}; const run = j.state === 'running'
  const open = () => window.dispatchEvent(new CustomEvent('sachoki-open-tab', { detail: 'analytics' }))
  return (
    <div className="fixed bottom-4 right-4 z-50 w-80 rounded-lg border border-amber-700/70 bg-slate-900/95 shadow-xl p-2 text-[12px] text-slate-200">
      <div className="flex items-center gap-2">
        <b>⛏ {p.ticker} {p.d0 ? `${p.d0.slice(5)}→` : ''}{p.d}</b><span className="text-slate-400">{p.mode === '2021' ? '2021+' : '20 წ.'}</span>
        <span className={`ml-auto font-mono ${run ? 'text-amber-300' : j.state === 'done' ? 'text-emerald-300' : 'text-red-300'}`}>{run ? `${j.pct}%` : j.state === 'done' ? '✓ მზადაა' : j.state === 'cancelled' ? '⏹ შეჩერდა' : '✗ შეცდომა'}</span>
      </div>
      {run && <div className="h-1.5 rounded bg-slate-800 mt-1 overflow-hidden"><div className="h-full bg-amber-500 transition-all" style={{ width: `${j.pct}%` }} /></div>}
      <div className="font-mono text-[10px] text-slate-400 truncate mt-1">{j.log?.[j.log.length - 1]}</div>
      <div className="flex gap-2 mt-1">
        <button onClick={open} className="px-2 py-0.5 rounded border border-sky-700 text-sky-200 hover:bg-sky-900/40">გახსნა</button>
        {run && <button onClick={() => api.analyticsJobCancel(j.id)} className="px-2 py-0.5 rounded border border-red-800 text-red-200 hover:bg-red-950/40">⏹ შეჩერება</button>}
        {!run && <button onClick={() => setMineJob(null)} className="ml-auto px-2 py-0.5 rounded border border-slate-700 text-slate-400 hover:bg-slate-800">✖</button>}
      </div>
    </div>
  )
}
