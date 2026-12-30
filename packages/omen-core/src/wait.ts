import { check, err } from './paths.js'
import type { BatchWait, Query } from './types.js'
import type { Store } from './storage/store.js'
import { fill } from './tokens.js'

type Request = BatchWait | Query
type Reply = (id: string, result: unknown, error?: string) => void
type Subscription = { request: Request; timer: NodeJS.Timeout; inline: boolean }
const pageSize = 32
const terminal = "('succeeded','failed','cancelled','accepted','blocked','reconcile')"

// A response and its cursors must describe the same committed snapshot.
// SAVEPOINT starts a deferred read and does not contend for the WAL writer.
function snapshot<T>(db: Store, read: () => T) {
  db.db.exec('SAVEPOINT wait_snapshot')
  try {
    return read()
  } finally {
    db.db.exec('RELEASE wait_snapshot')
  }
}

type ResultRow = {
  run: string
  epoch: number
  task: string
  name: string
  state: string
  seq: number
  at: number
  ref: string | null
  reason: string | null
  summary: string | null
  stopReason: string | null
  recoveryHint: string | null
  externalEvidence: string | null
}

export function queryBatch(db: Store, a: BatchWait, force = false) {
  const watch = JSON.stringify(a.runs.map((run) => [run, a.cursors?.[run] ?? 0]))
  const batch = snapshot(db, () => {
    const runs = db.rows(
      `SELECT r.id AS run, r.paused,
      coalesce((SELECT max(seq) FROM events WHERE run=r.id),0) AS seq,
      EXISTS(SELECT 1 FROM tasks WHERE run=r.id AND phase NOT IN ${terminal}) AS active
      FROM json_each(?) w JOIN runs r ON r.id=json_extract(w.value,'$[0]')`,
      watch,
    ) as { run: string; paused: number; seq: number; active: number }[]
    if (runs.length !== a.runs.length) {
      const found = new Set(runs.map((r) => r.run))
      throw Error('Unknown run: ' + a.runs.find((id) => !found.has(id)))
    }
    for (const r of runs) check((a.cursors?.[r.run] ?? 0) <= r.seq, 'Future cursor for ' + r.run)
    const complete = runs.every((r) => !r.active)
    if (!complete && !force && a.mode === 'all') return
    // Deliver only the latest terminal transition for each currently finished
    // task. An unrelated pause/adopt event must not replay an old answer.
    const rows = db.rows(
      `WITH hits AS (
        SELECT e.run,e.task,max(e.seq) AS seq
        FROM json_each(?) w CROSS JOIN events e INDEXED BY by_run
        JOIN tasks t ON t.id=e.task AND t.run=e.run AND t.phase=e.kind
        WHERE e.run=json_extract(w.value,'$[0]') AND e.seq>json_extract(w.value,'$[1]')
          AND e.kind IN ${terminal}
        GROUP BY e.run,e.task ORDER BY seq LIMIT ?
      )
      SELECT h.run,r.epoch,h.task,t.name,t.phase AS state,h.seq,e.at,
        json_extract(t.data,'$.ref') AS ref,substr(json_extract(t.data,'$.reason'),1,256) AS reason,
        json_extract(t.data,'$.stopReason') AS stopReason,
        json_extract(t.data,'$.recoveryHint') AS recoveryHint,
        CASE WHEN json_extract(t.data,'$.possiblyExternal')
          THEN json_extract(t.data,'$.externalEvidence') END AS externalEvidence,
        json_extract(t.data,'$.summary') AS summary
      FROM hits h JOIN tasks t ON t.id=h.task JOIN events e ON e.seq=h.seq
      JOIN runs r ON r.id=h.run ORDER BY h.seq`,
      watch,
      pageSize + 1,
    ) as ResultRow[]
    if (!complete && !force && !rows.length) return
    return { runs, complete, rows }
  })
  if (!batch) return
  const { runs, complete, rows } = batch
  const more = rows.length > pageSize
  if (more) rows.pop()
  // The global sequence is monotonic. Never acknowledge a row on a later page.
  const boundary = more ? rows.at(-1)!.seq : Infinity
  const remaining = runs.filter((r) => r.active || r.seq > boundary)
  // No need to echo 256 UUIDs twice when most runs have no result yet.
  const progress = new Map(rows.map((r) => [r.run, r.seq]))
  const cursors: Record<string, number> = {}
  for (const r of remaining) {
    const seq = progress.get(r.run) ?? a.cursors?.[r.run]
    if (seq) cursors[r.run] = seq
  }
  const summaries = fill(
    rows.map((r) => r.summary ?? ''),
    512,
  )
  const ready = rows.map((r, i) => ({
    run: r.run,
    epoch: r.epoch,
    task: r.task,
    name: r.name,
    seq: r.seq,
    state: r.state,
    at: r.at,
    ...(r.ref ? { ref: r.ref } : {}),
    ...(r.reason ? { reason: r.reason } : {}),
    ...(!['succeeded', 'accepted'].includes(r.state) && {
      ...(r.stopReason && { stopReason: r.stopReason }),
      ...(r.recoveryHint && { recoveryHint: r.recoveryHint }),
      ...(r.externalEvidence && { externalEvidence: r.externalEvidence }),
    }),
    ...(summaries[i] ? { summary: summaries[i] } : {}),
  }))
  const paused = runs.filter((r) => r.active && r.paused).map((r) => r.run)
  return {
    complete: complete && !more,
    ready,
    ...(paused.length ? { paused } : {}),
    ...(more ? { more: true, settled: complete } : {}),
    ...(remaining.length
      ? {
          next: {
            runs: remaining.map((r) => r.run),
            cursors,
            mode: a.mode,
            // Drain a timed-out all-mode backlog immediately, then suggest a
            // blocking continuation instead of looping on ms: 0.
            ms: more && !complete && a.mode === 'all' ? 0 : a.ms || 120000,
          },
        }
      : {}),
  }
}

function compact(value: any) {
  if (!value.complete || value.state !== 'succeeded') return value
  return {
    run: value.run,
    epoch: value.epoch,
    seq: value.seq,
    state: value.state,
    ...(value.summary
      ? { summary: value.summary, reviewRounds: value.reviewRounds }
      : { results: Object.fromEntries(value.ready.map((r: any) => [r.name, r.summary])) }),
  }
}

// One durable event tail for the scheduler. A wait set has exactly one timer,
// regardless of how many runs it covers. Subscriptions disappear on disconnect.
export class WaitHub {
  private readonly pending = new Map<string, Subscription>()
  private readonly watchers = new Map<string, Set<string>>()
  private seq = 0
  private scheduled = false
  private calls = 0
  private batchCalls = 0
  private blockingCalls = 0
  private batchRuns = 0
  private expired = 0
  private emptyExpired = 0
  private cancelled = 0
  private readonly ages: number[] = []
  private samples = 0
  constructor(
    private db: Store,
    private reply: Reply,
  ) {}

  private head(): number {
    return this.db.row('SELECT coalesce(max(seq),0) AS seq FROM events').seq
  }
  private ids(a: Request) {
    return 'runs' in a ? a.runs : a.run ? [a.run] : []
  }
  private read(a: Request, force: boolean) {
    if ('runs' in a) return queryBatch(this.db, a, force)
    const out = snapshot(this.db, () => this.db.query(a))
    if (!('complete' in out) || force || out.complete || (a.mode === 'any' && out.ready?.length))
      return out
  }
  wait(id: string, a: Request, inline = false) {
    this.calls++
    if ('runs' in a) {
      this.batchCalls++
      this.batchRuns += a.runs.length
    } else if (a.key !== undefined) {
      check(a.run === undefined, 'Specify key or run, not both')
      const saved = this.db.row('SELECT response FROM requests WHERE k=?', 'run:' + a.key)
      if (!saved) return this.reply(id, { found: false, state: 'not_found' })
      a = { ...a, run: JSON.parse(saved.response).run }
    }
    const deadline = performance.now() + a.ms
    // Take the watermark BEFORE the first read to close the check/subscribe gap.
    if (!this.pending.size && a.ms) this.seq = this.head()
    const out = this.read(a, !a.ms)
    if (out) return this.deliver(id, a, out, inline, false)
    this.blockingCalls++
    const timer = setTimeout(
      () => this.refresh(id, true),
      Math.max(0, deadline - performance.now()),
    )
    this.pending.set(id, { request: a, inline, timer })
    for (const run of this.ids(a)) {
      let bucket = this.watchers.get(run)
      if (!bucket) this.watchers.set(run, (bucket = new Set()))
      bucket.add(id)
    }
  }
  private remove(id: string) {
    const w = this.pending.get(id)
    if (!w) return false
    this.pending.delete(id)
    clearTimeout(w.timer)
    for (const run of this.ids(w.request)) {
      const bucket = this.watchers.get(run)!
      bucket.delete(id)
      if (!bucket.size) this.watchers.delete(run)
    }
    return true
  }
  abort(id: string) {
    if (this.remove(id)) this.cancelled++
  }
  private deliver(id: string, a: Request, out: any, inline: boolean, deadline: boolean) {
    const expired =
      deadline && !out.complete && !out.settled && !(a.mode === 'any' && out.ready?.length)
    if (expired) {
      this.expired++
      if (!out.ready?.length) this.emptyExpired++
      out.expired = true
    }
    if ('runs' in a) {
      const now = Date.now()
      for (const row of out.ready) this.ages[this.samples++ % 512] = Math.max(0, now - row.at)
    }
    this.reply(id, inline ? compact(out) : out)
  }
  private refresh(id: string, deadline: boolean) {
    const w = this.pending.get(id)
    if (!w) return
    try {
      const out = this.read(w.request, deadline)
      if (!out) return
      this.remove(id)
      this.deliver(id, w.request, out, w.inline, deadline)
    } catch (e) {
      this.remove(id)
      this.reply(id, null, err(e))
    }
  }
  // Store.event may run inside a savepoint. Defer delivery until its synchronous
  // outer transaction has committed and recheck the durable tail after rollbacks.
  notify(run: string) {
    if (this.scheduled || !this.watchers.has(run)) return
    this.scheduled = true
    queueMicrotask(() => {
      this.scheduled = false
      try {
        this.flush()
      } catch (e) {
        console.error('Wait notification:', err(e))
      }
    })
  }
  flush() {
    if (!this.pending.size) return
    const to = this.head()
    if (to === this.seq) return
    const affected = new Set<string>()
    const rows = this.db.rows(
      `SELECT run,max(kind IN ${terminal}) AS ended
       FROM events WHERE seq>? AND seq<=? GROUP BY run`,
      this.seq,
      to,
    )
    this.seq = to
    for (const { run, ended } of rows) {
      for (const id of this.watchers.get(run) ?? []) {
        // Batch cursors move only on terminal transitions. A warm-up, status
        // change or progress event cannot satisfy a batch wait.
        if (ended || !('runs' in this.pending.get(id)!.request)) affected.add(id)
      }
    }
    for (const id of affected) this.refresh(id, false)
  }
  metrics() {
    const ages = [...this.ages].sort((a, b) => a - b)
    const percentile = (q: number) => (ages.length ? ages[Math.ceil(q * ages.length) - 1] : null)
    return {
      calls: this.calls,
      batchCalls: this.batchCalls,
      meanBatchSize: this.batchCalls ? this.batchRuns / this.batchCalls : 0,
      blockingCalls: this.blockingCalls,
      emptyTimeoutRate: this.blockingCalls ? this.emptyExpired / this.blockingCalls : 0,
      active: this.pending.size,
      watchedRuns: this.watchers.size,
      expired: this.expired,
      emptyExpired: this.emptyExpired,
      cancelled: this.cancelled,
      batchDeliveryAgeMs: {
        samples: ages.length,
        p50: percentile(0.5),
        p90: percentile(0.9),
        over60s: ages.filter((n) => n > 60000).length,
      },
    }
  }
}
