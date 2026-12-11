// 〽️ EW swing size (2026-12-11, user "orive varianti gaakete da asarchvad mqondes 2 atr da 3 atr"; 2026-12-12 + auto): one shared
// choice for the Superchart row, the chart button and the Ultra column / filters — localStorage + a window event keep every open
// view in step. 2 = 2×ATR (b.ew), 3 = 3×ATR (b.ew3), 0 = AUTO (b.ewa: the largest of 2 / 3 / 5×ATR whose count is past wave 2).
import { useEffect, useState } from 'react'

const KEY = 'sc_ew_k'
const norm = (v) => (String(v) === '3' ? 3 : String(v) === '0' ? 0 : 2)
export const readEwK = () => { try { return norm(localStorage.getItem(KEY)) } catch { return 2 } }
export const ewField = (k) => (k === 3 ? 'ew3' : k === 0 ? 'ewa' : 'ew')
export const nextEwK = (k) => (k === 2 ? 3 : k === 3 ? 0 : 2)
export const ewKLabel = (k) => (k === 0 ? 'A' : `${k}×`)
export const ewKName = (k) => (k === 0 ? 'ავტო (2/3/5×ATR — უდიდესი, სადაც დათვლა ტალღა 2-ს გასცდა)' : `${k}×ATR`)

export function useEwK() {
  const [k, setK] = useState(readEwK)
  useEffect(() => {
    const f = (e) => setK(norm(e.detail))
    window.addEventListener('ew-k', f)
    return () => window.removeEventListener('ew-k', f)
  }, [])
  const pick = (v) => {
    try { localStorage.setItem(KEY, String(v)) } catch { /* private mode */ }
    window.dispatchEvent(new CustomEvent('ew-k', { detail: v }))
  }
  return [k, pick]
}
