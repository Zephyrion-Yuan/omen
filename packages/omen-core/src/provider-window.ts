import type { Outcome } from './types.js'

export type Window = {
  width: number
  successes: number
  until_ms: number
  epoch: number
  probing: number
}
export const initialWindow = (width: number): Window => ({
  width,
  successes: 0,
  until_ms: 0,
  epoch: 0,
  probing: 0,
})
export function feedback(
  w: Window,
  result: Outcome,
  epoch: number,
  now = Date.now(),
  ceiling = 1000,
): Window {
  const limited = result.fault === 'limit' || result.fault === 'overload'
  // All requests in one burst share an epoch. Late replies cannot repeatedly
  // halve or reopen the window, but a longer Retry-After is binding.
  if (epoch !== w.epoch) {
    return limited && result.delay
      ? { ...w, until_ms: Math.max(w.until_ms, now + result.delay), probing: 1 }
      : w
  }
  if (limited)
    return {
      width: Math.max(1, Math.floor(Math.min(ceiling, w.width) / 2)),
      successes: 0,
      until_ms: Math.max(w.until_ms, now + Math.max(1000, result.delay ?? 3000)),
      probing: 1,
      epoch: w.epoch + 1,
    }
  if (result.fault || !result.verified || result.uncertain || now < w.until_ms) return w
  if (w.probing) return { ...w, probing: 0, until_ms: 0, successes: 0 }
  const grow = w.successes + 1 >= w.width
  return {
    ...w,
    width: grow ? Math.min(ceiling, w.width + 1) : w.width,
    successes: grow ? 0 : w.successes + 1,
  }
}
