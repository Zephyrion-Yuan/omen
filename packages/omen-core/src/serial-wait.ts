import type { Client } from './ipc.js'
import type { BatchWait, Query } from './types.js'

// Agy can queue several blocking tool calls from one model turn, then dispatch
// them serially. Scope hints to runs submitted on this stdio connection and repo.
// The client's explicit after always wins: a hint never consumes its result.
type Tracked = { repo: string; key: string; hint: number; snapshotUntil: number }
export class SerialWaits {
  private tracked = new Map<string, Tracked>()
  constructor(
    private client: Pick<Client, 'call'>,
    private now = () => performance.now(),
  ) {}

  remember(repo: string, key: string, result: { run?: string; seq?: number; state?: string }) {
    if (
      !result.run ||
      !['queued', 'running'].includes(result.state ?? '') ||
      this.tracked.has(result.run)
    )
      return
    if (this.tracked.size >= 256) this.tracked.delete(this.tracked.keys().next().value!)
    this.tracked.set(result.run, { repo, key, hint: result.seq ?? 0, snapshotUntil: 0 })
  }
  async wait(a: Query | BatchWait, signal?: AbortSignal) {
    const call = (query: Query | BatchWait) => this.client.call('wait', query, signal)
    if ('runs' in a) {
      const out = await call(a)
      const remaining = new Set(out.next?.runs ?? [])
      for (const run of a.runs) {
        if (!remaining.has(run)) this.tracked.delete(run)
        else {
          const item = this.tracked.get(run)
          if (item) item.hint = Math.max(item.hint, out.next?.cursors?.[run] ?? 0)
        }
      }
      return out
    }
    if (!a.ms || a.mode !== 'any' || a.targets || (a.run && a.key !== undefined)) return call(a)
    const run = a.run ?? [...this.tracked].find(([, v]) => v.key === a.key)?.[0]
    const item = run && this.tracked.get(run)
    if (!run || !item) return call(a)

    const peers = [...this.tracked].filter(([id, v]) => id !== run && v.repo === item.repo)
    const deadline = this.now() + a.ms
    const snapshot = () => call({ ...a, ms: 0 })
    const coalesced = item.snapshotUntil > this.now()
    item.snapshotUntil = 0
    let out
    if (coalesced || peers.length) {
      out = await snapshot()
      if (!out.complete && !out.ready?.length && out.run) {
        if (coalesced) out.yielded = true
        else {
          const cursors = Object.fromEntries(peers.map(([id, v]) => [id, v.hint]))
          cursors[run] = a.after
          const batch = await call({
            runs: [run, ...peers.map(([id]) => id)],
            cursors,
            mode: 'any',
            ms: Math.max(1, Math.ceil(deadline - this.now())),
          })
          out = await snapshot()
          const alsoReady = new Set<string>()
          for (const row of batch.ready) {
            if (row.run === run) continue
            const peer = this.tracked.get(row.run)
            if (peer) peer.hint = Math.max(peer.hint, row.seq)
            alsoReady.add(row.run)
          }
          if (alsoReady.size) out.alsoReady = [...alsoReady]
          if (!out.complete && !out.ready?.length) {
            if (batch.expired) out.expired = true
            else out.yielded = true
          }
        }
      }
    } else out = await call(a)
    if (out.complete) this.tracked.delete(run)
    else if (out.seq) item.hint = Math.max(item.hint, out.seq)
    // After one blocking request, let the next queued call per sibling return
    // its own snapshot immediately. Never extend the window with those calls.
    if (!coalesced) {
      const until = this.now() + 1000
      for (const [, peer] of peers) peer.snapshotUntil = until
    }
    return out
  }
}
