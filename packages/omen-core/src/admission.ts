import type { Limits, Endpoint, RepoFacts, WorkspaceLease } from './types.js'
import { estimate, memoryAvailable, type Charge } from './resources.js'
import type { Task } from './storage/store.js'

// One ledger per scheduler tick. Durable outbox reservations are reloaded after
// restart. Account for committed but not yet resident memory exactly once.
export class Admission {
  private remaining: number
  memoryBlocked = false
  private starts = 0
  private writers = 0
  constructor(
    readonly limits: Limits,
    active: Charge[],
    available = memoryAvailable(),
  ) {
    let budget = limits.workerBudgetMiB,
      headroom = available - limits.hostReserveMiB
    for (const c of active) {
      budget -= Math.max(c.reserved, c.measured)
      headroom -= Math.max(0, c.reserved - c.measured)
      if (c.starting) this.starts++
      if (c.writer) this.writers++
    }
    this.remaining = Math.min(budget, headroom)
  }
  canRun(e: Endpoint, writer: boolean, increment?: number) {
    if (
      (increment === undefined && this.starts >= this.limits.maxColdStarts) ||
      (writer && this.writers >= this.limits.maxWriters)
    )
      return false
    if ((increment ?? estimate(this.limits, e, writer)) > this.remaining) {
      this.memoryBlocked = true
      return false
    }
    return true
  }
  reserve(e: Endpoint, writer: boolean, increment?: number) {
    if (increment === undefined) this.starts++
    if (writer) this.writers++
    this.remaining -= increment ?? estimate(this.limits, e, writer)
  }
  get starved() {
    return this.memoryBlocked || this.remaining < 256
  }
  get writersFull() {
    return this.writers >= this.limits.maxWriters
  }
}

export type ScanState = {
  cursor: number
  sweepScanned: number
}

// Bounded fair sliding scan (P1-06): advances cursor by actual inspected count rather than
// resetting prematurely when candidate batches fill up, preventing head-of-line starvation
// when memory-blocked or resource-blocked tasks sit ahead of runnable tasks.
export function admitWithSlidingScan(
  pending: Task[],
  count: number,
  state: ScanState,
  canConsider: (t: Task) => 'ok' | 'skip',
  prepare: (t: Task) => { task: string; work: WorkspaceLease; facts?: RepoFacts } | undefined,
  admitBatch: (
    batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[],
    remaining: number,
  ) => number,
): { admitted: number; continueSweep: boolean } {
  const n = pending.length
  if (n === 0 || count <= 0) {
    state.cursor = 0
    state.sweepScanned = 0
    return { admitted: 0, continueSweep: false }
  }
  const chunkCandidates = Math.min(n, Math.max(32, count * 4))
  const tickInspectBudget = Math.min(n, Math.max(256, count * 8))
  let totalAdmitted = 0
  let totalInspected = 0

  while (totalAdmitted < count && totalInspected < tickInspectBudget) {
    const start = state.cursor % n
    const batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[] = []
    let inspectedThisChunk = 0
    const remainingBudget = tickInspectBudget - totalInspected
    while (inspectedThisChunk < remainingBudget && batch.length < chunkCandidates) {
      const t = pending[(start + inspectedThisChunk) % n]
      inspectedThisChunk++
      if (canConsider(t) === 'skip') continue
      const item = prepare(t)
      if (item) batch.push(item)
    }
    totalInspected += inspectedThisChunk
    state.sweepScanned += inspectedThisChunk
    state.cursor = state.sweepScanned >= n ? 0 : (start + inspectedThisChunk) % n
    if (batch.length) {
      const got = admitBatch(batch, count - totalAdmitted)
      totalAdmitted += got
      if (got > 0) state.sweepScanned = 0
    }
    if (state.sweepScanned >= n) {
      state.cursor = 0
      state.sweepScanned = 0
      return { admitted: totalAdmitted, continueSweep: false }
    }
  }
  return {
    admitted: totalAdmitted,
    continueSweep: totalAdmitted === 0 && state.sweepScanned > 0 && state.sweepScanned < n,
  }
}
