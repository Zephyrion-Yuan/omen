import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { createInterface } from 'node:readline'
import type { Job, Outcome } from '../types.js'
import { prepareFailure, check } from '../paths.js'
import { VERSION } from '../version.js'
import { buildReaderProfile, readerSandboxMatches } from '../policy.js'
import { quotaFor, units } from '../accounting.js'
import { deltaIdentity, needsAttribution, routingId, toolEvent } from '../tool-events.js'
import { classify, disconnectSignal, serverRequest } from './engines.js'
type Frame = Record<string, any>
type Counts = Record<string, number>

function counts(raw: Frame | undefined): Counts | undefined {
  const keys = ['inputTokens', 'cachedInputTokens', 'outputTokens', 'reasoningOutputTokens', 'totalTokens']
  const fields = keys.filter((k) => raw?.[k] !== undefined)
  if (fields.length && fields.every((k) => units(raw![k]) !== undefined))
    return Object.fromEntries(fields.map((k) => [k, raw![k]]))
}

function withTotal(c?: Counts): Counts | undefined {
  if (c && c.inputTokens !== undefined && c.outputTokens !== undefined && c.totalTokens === undefined)
    return { ...c, totalTokens: c.inputTokens + c.outputTokens }
  return c
}

function reportedCounts(c: Counts | undefined, includeTotal: boolean) {
  if (!c || includeTotal) return c
  const { totalTokens, ...rest } = c
  return rest
}

function inconsistentTotal(c?: Counts) {
  return c?.inputTokens !== undefined && c.outputTokens !== undefined && c.totalTokens !== undefined &&
    c.totalTokens !== c.inputTokens + c.outputTokens
}

function completeUsage(c: Counts) {
  return c.inputTokens !== undefined && c.outputTokens !== undefined && !inconsistentTotal(c) &&
    (c.cachedInputTokens === undefined || c.cachedInputTokens <= c.inputTokens)
}

class AttemptUsage {
  constructor(private readonly job: Job) {
    const persisted = this.previous
    if (persisted) {
      this.baselines.push(persisted)
      this.sawTotalTokens = job.previousUsage?.totalTokens !== undefined
      this.broken = inconsistentTotal(persisted)
    }
  }
  private cumulative: Counts = {}
  private latestHasTotal = false
  private estimated?: Counts
  private watermark?: Counts
  private sawTotalTokens = false
  private get previous() {
    return withTotal(this.watermark ?? (this.job.session ? counts(this.job.previousUsage) : undefined))
  }
  // Persist a refreshed total once reported, but keep the latest frame's shape for attempt usage.
  get usageCumulative() {
    return reportedCounts(this.watermark, this.sawTotalTokens)
  }
  get usage() {
    return reportedCounts(this.estimated ?? (this.watermark && this.cumulative), this.latestHasTotal)
  }
  private baselineMissing = false
  private broken = false
  private unconfirmedReset = false
  private segmentUnresolved = false
  private minRequired: Counts = {}
  private lastAccepted?: { total: Counts; last: Counts }
  private lastRawTotal?: Counts
  private lastGenPrev?: Counts
  private lastWasFirst = false
  private cacheExpected = false
  private baselineKeys = new Set<string>()
  private baselines: Counts[] = []
  private seenEventIds = new Set<string | number>()
  private seen = new Set<string>()
  private retiredSeen = new Set<string>()
  private segmentTotals: Counts[] = []
  private retiredTotals: Counts[] = []

  private get unresolved() {
    return this.segmentUnresolved || Object.keys(this.minRequired).length > 0
  }
  get reliable() {
    return this.seen.size > 0 && !this.baselineMissing && !this.broken && !this.unconfirmedReset && !this.unresolved
  }
  invalidate() {
    this.baselineMissing = true
  }
  private duplicate(eventId?: string | number) {
    // Notification IDs span counter resets. Snapshot values can repeat in a new segment.
    if (eventId === undefined) return false
    if (this.seenEventIds.has(eventId)) return true
    this.seenEventIds.add(eventId)
    return false
  }
  private snapshot(snapshot: Frame) {
    const total = counts(snapshot?.total), last = counts(snapshot?.last)
    this.sawTotalTokens ||= total?.totalTokens !== undefined
    const normalized = { total: withTotal(total), last: withTotal(last) }
    const consistent = total && !inconsistentTotal(total) && !inconsistentTotal(last)
    return {
      ...normalized,
      rawTotal: total,
      key: JSON.stringify(consistent ? normalized : { total, last }),
      hasReportedTotal: (total ?? last)?.totalTokens !== undefined,
    }
  }
  recordBaseline(snapshot: Frame, eventId?: string | number) {
    if (this.duplicate(eventId)) return
    const { key, total, last } = this.snapshot(snapshot)
    this.baselineKeys.add(key)
    const prev = this.previous
    this.watermark = prev
    if (inconsistentTotal(total) || inconsistentTotal(last)) this.broken = true
    if (!total) return
    this.baselines.push(total)
    if (prev && Object.keys(total).some((k) => total[k] < prev[k])) {
      this.broken = true
      return
    }
    this.watermark = { ...prev, ...total }
  }
  private matchesProjection(total: Counts, history: Counts[]) {
    const keys = Object.keys(total)
    return history.some((baseline) => {
      const shared = keys.filter((k) => baseline[k] !== undefined)
      const hasTotals = shared.includes('inputTokens') && shared.includes('outputTokens')
      return (shared.length === keys.length || hasTotals) && shared.every((k) => total[k] === baseline[k])
    })
  }
  // Only accepted cumulative output growth can cover generation since the last report.
  update(snapshot: Frame, eventId?: string | number): boolean {
    if (this.duplicate(eventId)) return false
    const { key, total, rawTotal, last, hasReportedTotal } = this.snapshot(snapshot)
    const prev = this.previous
    if (this.job.session && !prev && !total) this.invalidate()
    const next = total ?? last
    if (!next) {
      this.segmentUnresolved = true
      return false
    }
    const reset = total && prev && Object.keys(total).some((k) => total[k] < prev[k])
    // Two generations can have identical last counts. Only totals can be deduplicated by value.
    const byValue = total !== undefined && eventId === undefined
    // Replayed totals can mimic a reset, and a retired snapshot can mimic new growth.
    if (
      byValue &&
      (this.retiredSeen.has(key) ||
        this.matchesProjection(total, this.baselines) ||
        this.matchesProjection(total, this.retiredTotals) ||
        (reset && this.matchesProjection(total, this.segmentTotals)))
    ) {
      this.unconfirmedReset = true
      return false
    }
    // Once counters reset, no later snapshot can repair the preceding segment.
    if (reset && this.unresolved) this.broken = true
    if (reset && !Object.keys(total).every((k) => last?.[k] === total[k])) this.unconfirmedReset = true
    const first = !this.seen.size
    if (byValue && (this.seen.has(key) || (first && this.baselineKeys.has(key)))) return false
    if (reset) {
      for (const k of this.seen) this.retiredSeen.add(k)
      for (const snapshot of this.segmentTotals) this.retiredTotals.push(snapshot)
      this.segmentTotals = []
      this.seen.clear()
      this.minRequired = {}
    }
    this.seen.add(key)
    this.latestHasTotal = hasReportedTotal
    if (total) this.segmentTotals.push(total)
    this.cacheExpected ||= prev?.cachedInputTokens !== undefined || (last?.cachedInputTokens ?? 0) > 0
    // A correction may enrich last, but must preserve every previously reported counter.
    const prior = this.lastAccepted
    const correction = !reset && prior && total && rawTotal && last &&
      total.inputTokens !== undefined && total.inputTokens === prior.total.inputTokens &&
      total.outputTokens !== undefined && total.outputTokens === prior.total.outputTokens &&
      Object.keys(rawTotal).some((k) => this.lastRawTotal?.[k] === undefined) &&
      Object.keys(prior.last).every((k) => last[k] === prior.last[k])
    this.lastAccepted = total && last ? { total, last } : undefined
    this.lastRawTotal = rawTotal
    if (!correction) {
      this.lastWasFirst = first && !reset
      this.lastGenPrev = reset ? undefined : prev
    }
    for (const [k, n] of Object.entries(last ?? {})) {
      if (n <= 0 || (correction && prior.last[k] !== undefined)) continue
      const floor = Math.max(this.minRequired[k] ?? 0, this.lastGenPrev?.[k] ?? 0)
      if (total?.[k] === undefined || total[k] < floor + n) this.minRequired[k] = floor + n
    }
    if (!total) {
      // Legacy last-only frames are estimates. A later total supersedes them.
      this.segmentUnresolved = true
      this.estimated ??= { ...this.cumulative }
      for (const [k, n] of Object.entries(next)) this.estimated[k] = (this.estimated[k] ?? 0) + n
      return false
    }
    this.estimated = undefined
    let outputGrew = false
    for (const [k, n] of Object.entries(total)) {
      let baseline = reset ? 0 : prev?.[k] ?? (this.job.session ? undefined : 0)
      if (baseline === undefined) {
        // Only the first generation can reveal the pre-turn watermark.
        if (this.lastWasFirst && last?.[k] !== undefined && last[k] <= n) baseline = n - last[k]
        else {
          this.invalidate()
          baseline = n
        }
      }
      const growth = n - baseline
      if (k === 'outputTokens') outputGrew = growth > 0
      this.cumulative[k] = (this.cumulative[k] ?? 0) + growth
      if (!reset && this.minRequired[k] !== undefined && n >= this.minRequired[k]) delete this.minRequired[k]
    }
    // Keep omitted watermarks for later deltas, but require fresh billable fields to settle.
    this.cumulative = withTotal(this.cumulative)!
    this.segmentUnresolved = inconsistentTotal(last) || !completeUsage(total) || !completeUsage(this.cumulative) ||
      (this.cacheExpected && total.cachedInputTokens === undefined)
    this.watermark = reset ? total : { ...prev, ...total }
    return outputGrew
  }
}

const codexDisconnect = /(?:http)?connection ?failed|network ?error|disconnected/i

function turnFailure(error: Frame): Partial<Outcome> {
  const failure = classify(error)
  const signal = disconnectSignal(error, codexDisconnect)
  if (!signal && failure.fault !== 'transport') return failure
  const reason = signal && disconnectSignal({ message: failure.reason }, codexDisconnect) !== signal
    ? signal + ' - ' + failure.reason : failure.reason
  return { ...failure, fault: 'transport', reason, uncertain: true }
}

type Call = {
  j: Job
  emit: (f: Frame) => void
  resolve: (out: Outcome) => void
  started?: () => void
  thread?: string
  turn?: string
  priorTurns?: Set<string>
  priorItems?: Set<string>
  latestPriorTurn?: string
  answer: string
  denied?: boolean
  callback?: ReturnType<typeof serverRequest>
  fault?: ReturnType<typeof turnFailure>
  disconnectFault?: ReturnType<typeof turnFailure>
  tokens: AttemptUsage
  uncoveredGeneration?: boolean
  uncoveredStream?: boolean
  pendingOutputCoverage?: boolean
  startedGenItems: Set<string>
  completedGenItems: Set<string>
  seenLifecycle: Set<string | number>
  activity: NonNullable<Outcome['activity']>
  activeFinalItemId?: string
  activeFinalOrder: number
  messageOrder: Map<string, number>
  messagePhase?: Map<string, string>
  seenDeltaIds?: Set<string>
  nextMessageOrder: number
  turnCompleted?: boolean
  quota?: Outcome['quota']
  cancelled?: boolean
  interrupting?: boolean
  turnSubmitted?: boolean
}
function unattributed(c: Call, method: string) {
  if (method === 'thread/tokenUsage/updated') c.tokens.invalidate()
  c.emit({ method: 'omen/unattributedEvent' })
}
function usageEventId(x: Frame, a: Frame) {
  const id = x.eventId ?? a.eventId ?? a.id ?? x.seq
  return typeof id === 'number' || (typeof id === 'string' && id.length) ? id : undefined
}
function isNonFinalPhase(phase: unknown) {
  return typeof phase === 'string' && phase !== 'final_answer'
}
function clearAnswer(c: Call) {
  c.answer = ''
  c.activity.finalMessageCompletedAt = undefined
  c.activity.finalAnswerChars = 0
}
function recordPhase(c: Call, id: unknown, phase: unknown) {
  if (typeof id !== 'string' || !id || typeof phase !== 'string') return
  c.messagePhase ??= new Map()
  if (isNonFinalPhase(c.messagePhase.get(id))) return
  c.messagePhase.set(id, phase)
  // A later phase can disqualify a previously unphased completion.
  if (isNonFinalPhase(phase) && id === c.activeFinalItemId) clearAnswer(c)
}
function isAnswer(item: Frame, c: Call, envelopePhase: unknown) {
  return item?.type === 'agentMessage' && typeof item.text === 'string' &&
    !isNonFinalPhase(envelopePhase) && !isNonFinalPhase(item.phase) && !isNonFinalPhase(c.messagePhase?.get(item.id))
}
function messageOrder(c: Call, id?: string) {
  if (typeof id !== 'string') return ++c.nextMessageOrder
  if (!c.messageOrder.has(id)) c.messageOrder.set(id, ++c.nextMessageOrder)
  return c.messageOrder.get(id)!
}
function startFinal(c: Call, id?: string) {
  // A phased delta or completion can introduce an item before its start.
  const order = messageOrder(c, id)
  if (order < c.activeFinalOrder) return false
  if (order === c.activeFinalOrder) return true
  c.activeFinalOrder = order
  c.activeFinalItemId = id
  clearAnswer(c)
  c.activity.stage = 'drafting_final'
  return true
}
function genType(type: unknown) {
  return type === 'agentMessage' || type === 'reasoning' || type === 'plan'
}
function seenGeneration(c: Call, id: unknown) {
  return typeof id === 'string' && (c.startedGenItems.has(id) || c.completedGenItems.has(id))
}
function markGeneration(c: Call, stream: boolean) {
  c.pendingOutputCoverage = false
  c.uncoveredGeneration = true
  if (stream) c.uncoveredStream = true
}
function recordGeneration(c: Call, item: Frame, start: boolean, eventId: unknown) {
  const stable = typeof eventId === 'number' || (typeof eventId === 'string' && eventId.length > 0)
  // Completion can follow the usage that already covered this item's start and deltas.
  if (!seenGeneration(c, item.id) && !(stable && c.seenLifecycle.has(eventId))) markGeneration(c, start)
  if (stable) c.seenLifecycle.add(eventId)
  if (typeof item.id === 'string' && item.id) {
    const items = start ? c.startedGenItems : c.completedGenItems
    items.add(item.id)
  }
}
function activity(c: Call, x: Frame, a: Frame) {
  const now = Date.now(), state = c.activity, item = a.item, method = String(x.method)
  const delta = method === 'item/agentMessage/delta', id = a.itemId ?? item?.id
  const generationDelta = delta || method === 'item/plan/delta' || /^item\/reasoning\/.*Delta$/i.test(method)
  state.lastHeartbeatAt = now
  if (delta) {
    recordPhase(c, id, a.phase)
    recordPhase(c, id, item?.phase)
    if (c.completedGenItems.has(id)) return
  } else if (method === 'item/started' || method === 'item/completed') {
    recordPhase(c, item?.id, a.phase)
    recordPhase(c, item?.id, item?.phase)
    if (c.turnSubmitted && genType(item?.type))
      recordGeneration(c, item, method === 'item/started', x.eventId ?? a.eventId)
    if (method === 'item/started' && item?.type === 'agentMessage' && typeof item.id === 'string')
      messageOrder(c, item.id)
  }
  if (generationDelta && typeof a.delta === 'string' && a.delta) {
    const eventId = deltaIdentity(x, a)
    if (eventId !== undefined) {
      c.seenDeltaIds ??= new Set()
      if (c.seenDeltaIds.has(eventId)) return
      c.seenDeltaIds.add(eventId)
    }
    if (c.turnSubmitted) markGeneration(c, true)
  }
  if (!delta && toolEvent(method, a)) {
    state.lastCommandAt = now
    state.stage = method === 'item/completed' ? 'reasoning' : 'tool'
  } else if (item?.type === 'reasoning' || method.includes('reasoning')) {
    state.stage = 'reasoning'
  } else if (item?.type === 'agentMessage' && !delta) {
    if (method === 'item/started' && item.phase === 'final_answer' && !isNonFinalPhase(c.messagePhase?.get(item.id)))
      startFinal(c, item.id)
    if (method === 'item/completed' && isAnswer(item, c, a.phase) && startFinal(c, item.id)) {
      c.answer = item.text
      state.finalMessageCompletedAt = now
    }
  } else if (delta && typeof a.delta === 'string') {
    if (isNonFinalPhase(c.messagePhase?.get(id))) return
    state.lastTextDeltaAt = now
    const final = a.phase === 'final_answer' || item?.phase === 'final_answer'
    if (final && id) startFinal(c, id)
    if (c.activeFinalItemId ? id === c.activeFinalItemId : final) {
      state.finalMessageCompletedAt = undefined
      state.stage = 'drafting_final'
      state.finalAnswerChars = (state.finalAnswerChars ?? 0) + a.delta.length
    }
  }
}

// The sole stdout reader dispatches responses synchronously. In particular the
// thread binding is installed before consuming notifications in the same chunk.
export class CodexMux {
  private sequence = 0
  private initialized = false
  private dead = false
  private pendingRpc = new Map<number, { call?: Call; reply: (x: Frame) => void }>()
  private calls = new Map<string, Call>()
  private threads = new Map<string, Call>()
  private turns = new Map<string, Call>()
  constructor(
    private p: ChildProcessWithoutNullStreams,
    private cwd = '/work',
    private fatal: (s: string) => void = () => {},
  ) {}
  private send(frame: Frame) {
    this.p.stdin.write(JSON.stringify(frame) + '\n')
  }
  private rpc(method: string, params: Frame, reply: (x: Frame) => void, call?: Call) {
    const id = ++this.sequence
    this.pendingRpc.set(id, { call, reply })
    this.send({ id, method, params })
  }
  run(j: Job, emit: Call['emit'], started?: () => void): Promise<Outcome> {
    // R47 P1-07: If a queued lane reaches the mux after protocol EOF, zero turn was submitted —
    // return `prepareFailure` directly so reservations refund with zero uncertain billing!
    if (this.dead) {
      return Promise.resolve(prepareFailure('Codex channel closed before turn submission'))
    }
    check(!this.calls.has(j.attempt), 'Unavailable Codex channel')
    return new Promise((resolve) => {
      const c: Call = {
        j, emit, started, resolve, answer: '', tokens: new AttemptUsage(j),
        startedGenItems: new Set(), completedGenItems: new Set(), seenLifecycle: new Set(),
        messageOrder: new Map(), nextMessageOrder: 0, activeFinalOrder: 0,
        activity: { stage: 'reasoning', finalAnswerChars: 0 },
      }
      this.calls.set(j.attempt, c)
      if (this.initialized) this.begin(c)
      else if (!this.sequence) {
        this.rpc('initialize', { clientInfo: { name: 'omen', version: VERSION } }, (x) => {
          check(!x.error, 'Codex initialization failed')
          this.initialized = true
          this.send({ method: 'initialized', params: {} })
          for (const call of [...this.calls.values()]) this.begin(call)
        })
        void this.read()
      }
    })
  }
  private begin(c: Call) {
    if (c.cancelled) return this.finish(c, prepareFailure('Cancelled before turn'))
    const { j } = c,
      e = j.endpoint
    // macOS Seatbelt cannot be nested (`sandbox_apply` fails EPERM when already confined).
    // When running under Omen's outer Apple Seatbelt kernel sandbox, disable Codex's nested
    // seatbelt wrapper while Omen's outer Seatbelt enforces kernel RO/RW + network isolation.
    const outerDarwinSeatbelt =
      process.platform === 'darwin' && process.env.OMEN_DARWIN_SEATBELT === '1'
    this.rpc(
      j.session ? 'thread/resume' : 'thread/start',
      {
        ...(j.session ? { threadId: j.session } : {}),
        cwd: this.cwd,
        model: e.model,
        approvalPolicy: 'never',
        ...(outerDarwinSeatbelt
          ? { sandbox: 'danger-full-access' }
          : j.workspace.writer
            ? { sandbox: 'workspace-write' }
            : { config: buildReaderProfile() }),
      },
      (x) => {
        // R45 P1-05 & R46 P1-05: Any cancellation or RPC error BEFORE `turn/start` is definitively
        // pre-submission — return `prepareFailure` so reservations refund with zero billing/reconcile!
        if (c.cancelled) return this.finish(c, prepareFailure('Cancelled before turn'))
        if (x.error) {
          const failure = classify(x.error)
          return this.finish(c, {
            ...prepareFailure(failure.reason ?? 'Codex session setup failed'),
            stopReason: failure.fault === 'auth' ? 'auth_failed' : undefined,
          })
        }
        const r = x.result,
          sid = routingId(r?.threadId, r?.thread?.id)
        if (
          !sid ||
          this.threads.has(sid) ||
          (j.session && sid !== j.session) ||
          r.cwd !== this.cwd ||
          r.model !== e.model
        )
          return this.finish(c, prepareFailure(Error('Codex session mismatch')))
        const sandboxOk = outerDarwinSeatbelt
          ? r.sandbox?.type === 'dangerFullAccess'
          : j.workspace.writer
            ? r.sandbox?.type === 'workspaceWrite' && r.sandbox.networkAccess !== true
            : readerSandboxMatches(r)
        if (r.approvalPolicy !== 'never' || !sandboxOk)
          return this.finish(c, prepareFailure(Error('Codex policy mismatch')))
        this.threads.set(sid, c)
        c.thread = sid
        if (j.session && Array.isArray(r.thread?.turns)) {
          c.priorTurns = new Set<string>()
          c.priorItems = new Set<string>()
          for (const turn of r.thread.turns) {
            if (Array.isArray(turn?.items)) {
              for (const item of turn.items)
                if (typeof item?.id === 'string' && item.id.trim()) c.priorItems.add(item.id)
            }
            if (typeof turn?.id !== 'string' || !turn.id.trim()) continue
            c.priorTurns.add(turn.id)
            c.latestPriorTurn = turn.id
          }
        }
        if (c.cancelled) return this.finish(c, prepareFailure('Cancelled before turn'))
        c.started?.()
        c.turnSubmitted = true
        this.rpc(
          'turn/start',
          {
            threadId: sid,
            input: [{ type: 'text', text: j.goal }],
            ...(e.effort ? { effort: e.effort } : {}),
          },
          (v) => {
            if (v.error) return this.finish(c, turnFailure(v.error))
            this.bind(c, routingId(v.result.turnId, v.result.turn?.id))
          },
          c,
        )
      },
      c,
    )
  }
  private bind(c: Call, id: string | null | undefined) {
    check(id && (!c.turn || c.turn === id), 'Invalid turn identity')
    c.turn = id
    c.priorTurns = undefined
    c.latestPriorTurn = undefined
    this.turns.set(JSON.stringify([c.thread, id]), c)
    if (c.cancelled) this.cancel(c.j.attempt)
  }
  cancel(attempt: string) {
    const c = this.calls.get(attempt)
    if (!c) return
    c.cancelled = true
    if (!c.turnSubmitted) {
      this.finish(c, prepareFailure('Cancelled before turn'))
      return
    }
    if (!c.thread || !c.turn || c.interrupting) return
    c.interrupting = true
    this.rpc(
      'turn/interrupt',
      { threadId: c.thread, turnId: c.turn },
      (x) => {
        if (x.error) this.fatal('Codex interrupt rejected')
      },
      c,
    )
  }
  private finish(c: Call, extra: Partial<Outcome> = {}) {
    this.calls.delete(c.j.attempt)
    if (c.thread) this.threads.delete(c.thread)
    if (c.turn) this.turns.delete(JSON.stringify([c.thread, c.turn]))
    for (const [id, p] of this.pendingRpc) if (p.call === c) this.pendingRpc.delete(id)
    const abnormal = extra.fault !== undefined || extra.stopReason === 'engine_interrupted' ||
      extra.stopReason === 'user_cancelled' || c.cancelled
    c.resolve({
      answer: c.answer,
      session: c.thread,
      model: c.j.endpoint.model,
      usage: c.tokens.usage,
      usageCumulative: c.tokens.usageCumulative,
      usageReliable: c.tokens.reliable && !c.uncoveredStream && !(abnormal && c.uncoveredGeneration),
      activity: c.activity,
      turnCompleted: c.turnCompleted,
      stopReason: extra.fault === 'host_lost' ? 'host_lost' : extra.fault === 'auth' ? 'auth_failed'
        : c.cancelled ? 'user_cancelled' : !extra.fault ? 'completed' : undefined,
      ...(c.activity.finalAnswerChars && !c.activity.finalMessageCompletedAt
        ? { recoveryHint: 'Inspect the unverified draft with omen_read(ref, part: "partial").' }
        : {}),
      quota: c.quota,
      ...extra,
      ...(c.denied ? { fault: 'policy' as const } : {}),
    })
  }
  private frame(x: Frame) {
    const a = x.params ?? {}
    if (x.id !== undefined && !x.method) {
      const pending = this.pendingRpc.get(x.id)
      this.pendingRpc.delete(x.id)
      if (pending?.call) pending.call.activity.lastHeartbeatAt = Date.now()
      pending?.reply(x)
      return
    }
    const thread = routingId(a.threadId, a.thread?.id, a.item?.threadId, a.item?.thread?.id),
      turn = routingId(a.turnId, a.turn?.id, a.item?.turnId, a.item?.turn?.id)
    const c = thread ? this.threads.get(thread) : undefined
    // Never forward an unscoped payload. Flag only the lanes it could belong to.
    if (!thread && needsAttribution(x.method, a)) {
      for (const call of this.calls.values())
        if (call.turnSubmitted) unattributed(call, x.method)
    } else if (c && turn === null && needsAttribution(x.method, a)) {
      unattributed(c, x.method)
    }
    if (x.id !== undefined && x.method) {
      const req = serverRequest(x.method)
      const target =
        c ?? (thread === undefined && this.calls.size === 1 ? this.calls.values().next().value : undefined)
      if (target && turn !== null && (!turn || !target.turn || target.turn === turn)) {
        target.activity.lastHeartbeatAt = Date.now()
        if (req.fault === 'policy') target.denied = true
        else if (
          target.callback?.fault !== 'auth' &&
          (target.callback?.fault !== 'input' || req.fault === 'auth')
        )
          target.callback = req
      }
      this.send({ id: x.id, error: { code: req.code, message: req.fault } })
      return
    }
    if (x.method === 'account/rateLimits/updated') {
      // Unscoped updates describe this host's single account, never another host.
      for (const t of this.calls.values())
        if ((thread === undefined || t === c) && (turn === undefined || t.turn === turn)) {
          t.activity.lastHeartbeatAt = Date.now()
          t.quota = quotaFor(t.j.endpoint, a)
        }
      return
    }
    if (!c || turn === null) return
    if (turn && c.turn && this.turns.get(JSON.stringify([thread, turn])) !== c) return
    // A resumed thread can replay items even after the new turn binds.
    if (c.j.session && c.turn && /^item\//i.test(x.method) &&
      (turn === undefined || c.priorItems?.has(a.item?.id) || c.priorItems?.has(a.itemId)))
      return unattributed(c, x.method)
    if (x.method === 'turn/started') this.bind(c, turn)
    if (turn && !c.turn) {
      // Resume history must not bind the new attempt's journal to a prior turn.
      if (x.method === 'thread/tokenUsage/updated' && c.priorTurns?.has(turn)) {
        if (turn === c.latestPriorTurn) c.tokens.recordBaseline(a.tokenUsage, usageEventId(x, a))
      } else if (needsAttribution(x.method, a)) unattributed(c, x.method)
      return
    }
    if (!c.turn && x.method !== 'thread/tokenUsage/updated' && needsAttribution(x.method, a))
      return unattributed(c, x.method)
    if (x.method === 'turn/completed' && Array.isArray(a.turn?.items)) {
      const scoped = a.turn.items.filter((item: Frame) =>
        !c.priorItems?.has(item?.id) &&
        routingId(c.thread, item?.threadId, item?.thread?.id) !== null &&
        routingId(c.turn, item?.turnId, item?.turn?.id) !== null)
      if (scoped.length !== a.turn.items.length) {
        unattributed(c, x.method)
        a.turn.items = scoped
      }
    }
    c.emit(x)
    activity(c, x, a)
    if (x.method === 'thread/tokenUsage/updated') {
      const eventId = usageEventId(x, a)
      if (c.j.session && turn === undefined) {
        // After binding, a turnless report could still be delayed resume history.
        if (c.turn) c.tokens.invalidate()
        else c.tokens.recordBaseline(a.tokenUsage, eventId)
      } else {
        // A same-segment billing correction can confirm growth without adding more output.
        if (c.tokens.update(a.tokenUsage, eventId)) c.pendingOutputCoverage = true
        if (c.pendingOutputCoverage && c.tokens.reliable)
          c.uncoveredStream = c.uncoveredGeneration = c.pendingOutputCoverage = false
      }
    }
    if (x.method === 'error') {
      const errFault = turnFailure(a)
      if (errFault.uncertain) c.disconnectFault ??= errFault
      if (!a.willRetry && !c.fault?.uncertain) c.fault = errFault
    }
    if (x.method === 'turn/completed' && c.turn && c.turn === a.turn?.id) {
      c.turnCompleted = ['completed', 'interrupted', 'failed'].includes(a.turn.status)
      if (isNonFinalPhase(a.phase)) {
        recordPhase(c, c.activeFinalItemId, a.phase)
        clearAnswer(c)
      }
      if (Array.isArray(a.turn.items)) {
        for (const item of a.turn.items) {
          recordPhase(c, item?.id, item?.phase ?? a.phase)
          if (genType(item?.type) && !seenGeneration(c, item.id)) markGeneration(c, false)
        }
        const final = a.turn.status === 'completed' && a.turn.items.findLast((item: Frame) => isAnswer(item, c, a.phase))
        if (final) {
          c.answer = final.text
          c.activity.finalMessageCompletedAt ??= Date.now()
        }
      }
      if (a.turn.status !== 'completed' || c.cancelled) {
        const failure = a.turn.error ? turnFailure(a.turn.error) : undefined
        const uncertain = failure?.uncertain ? failure : c.fault?.uncertain ? c.fault : c.disconnectFault
        if (a.turn.status === 'interrupted' || c.cancelled)
          return this.finish(c, {
            fault: 'task', reason: 'Codex turn interrupted', ...uncertain,
            stopReason: c.cancelled ? 'user_cancelled' : 'engine_interrupted',
          })
        return this.finish(
          c,
          uncertain ?? c.fault ?? (c.callback ? { fault: c.callback.fault } : failure ?? classify({})),
        )
      }
      if (c.callback && (!c.answer || ['input', 'auth'].includes(c.callback.fault ?? '')))
        return this.finish(c, { fault: c.callback.fault })
      c.activity.stage = 'completed'
      this.finish(c)
    }
  }
  private async read() {
    try {
      for await (const line of createInterface({ input: this.p.stdout, crlfDelay: Infinity })) {
        check(Buffer.byteLength(line) <= 16 * 1024 * 1024, 'Oversized Codex frame')
        if (line.trim()) this.frame(JSON.parse(line))
      }
    } catch {}
    this.dead = true
    this.fatal('Codex protocol closed')
    for (const c of [...this.calls.values()])
      this.finish(
        c,
        !c.turnSubmitted
          ? prepareFailure('Codex protocol closed before turn submission')
          : {
              fault: 'host_lost',
              reason: 'Codex protocol closed',
              uncertain: true,
              possiblyExternal: true,
              externalEvidence: 'host_lost: Codex protocol closed',
            },
      )
  }
}
