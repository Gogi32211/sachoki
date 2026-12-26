// Numbered circles on the candles (2026-12-27, user "es cifrebic wreshi odnav didi zomit dawero rom gamochndes, cudad vxedav"): the library's own
// marker text has one small size for the whole chart, so the digits are drawn here: a filled circle with a dark bold digit, or only the
// ring (hollow) for a weak step. Circles that would touch each other are moved further from the candle.
// marks: [{ time, price, below, n, color, hollow, skip }] — price = the bar's low / high, skip = other markers already on that side of the bar
export class StepBadges {
  constructor(zoom = 1) { this.z = zoom; this.marks = [] }
  attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this.update = requestUpdate }
  detached() { this.chart = this.series = this.update = null }
  set(marks) { this.marks = marks; this.update?.() }
  updateAllViews() {}
  paneViews() {
    return [{ zOrder: () => 'top', renderer: () => ({ draw: target => target.useMediaCoordinateSpace(({ context, mediaSize }) => this.draw(context, mediaSize.width)) }) }]
  }
  draw(ctx, width) {
    if (!this.chart || !this.series) return
    const R = 10 * this.z, placed = []
    ctx.save()
    ctx.font = `bold ${Math.round(15 * this.z)}px ui-sans-serif, system-ui, sans-serif`
    ctx.textAlign = 'center'; ctx.textBaseline = 'middle'
    for (const m of this.marks) {
      const x = this.chart.timeScale().timeToCoordinate(m.time), y0 = this.series.priceToCoordinate(m.price)
      if (x == null || y0 == null || x < -R || x > width + R) continue
      const dir = m.below ? 1 : -1
      let y = y0 + dir * (R + 7 * this.z + m.skip * 34 * this.z)
      for (let hit = true, k = 0; hit && k < 6; k++) {
        hit = placed.find(p => Math.hypot(p.x - x, p.y - y) < 2 * R + 2)
        if (hit) y = hit.y + dir * (2 * R + 3)
      }
      placed.push({ x, y })
      ctx.beginPath(); ctx.arc(x, y, R, 0, 2 * Math.PI)
      ctx.fillStyle = m.hollow ? '#030712' : m.color; ctx.fill()
      ctx.lineWidth = 2 * this.z; ctx.strokeStyle = m.hollow ? m.color : '#030712'; ctx.stroke()
      ctx.fillStyle = m.hollow ? m.color : '#030712'
      ctx.fillText(String(m.n), x, y + this.z)
    }
    ctx.restore()
  }
}
