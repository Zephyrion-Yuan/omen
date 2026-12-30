import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { createInterface } from 'node:readline'
import type { Job, Outcome } from '../types.js'
import { prepareFailure, check } from '../paths.js'
import { VERSION } from '../version.js'
import { buildReaderProfile, readerSandboxMatches } from '../policy.js'
import { quotaFor, units } from '../accounting.js'
import { needsAttribution, toolEvent } from '../tool-events.js'
import { classify, serverRequest } from './engines.js'
type Frame = Record<string, any>
type Counts = Record<string, number>

function counts(raw: Frame | undefined): Counts | undefined {
  const keys = ['inputTokens', 'cachedInputTokens', 'outputTokens', 'reasoningOutputTokens', 'totalTokens']
  const fields = keys.filter((k) => raw?.[k] !== undefined)
  if (fields.length && fields.every((k) => units(raw![k]) !== undefined))
    return Object.fromEntries(fields.map((k) => [k, raw![k]]))
}

function completeUsage({ inputTokens, cachedInputTokens, outputTokens, totalTokens }: Counts) {
  return inputTokens !== undefined && outputTokens !== undefined &&
    (cachedInputTokens === undefined || cachedInputTokens <= inputTokens) &&
    (totalTokens === undefined || totalTokens === inputTokens + outputTokens)
}

class AttemptUsage {
  constructor(private readonly job: Job) {}
  private cumulative: Counts = {}
  private estimated?: Counts
  watermark?: Counts
  private get previous() {
    return this.watermark ?? (this.job.session ? counts(this.job.previousUsage) : undefined)
  }
  get usage() {
    return this.estimated ?? (this.watermark && this.cumulative)
  }
  private baselineMissing = false
  private broken = false
  private segmentUnresolved = false
  private cacheExpected = false
  private seenEventIds = new Set<string | number>()
  private seen = new Set<string>()

  get reliable() {
    return this.seen.size > 0 && !this.baselineMissing && !this.broken && !this.segmentUnresolved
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
  recordBaseline(snapshot: Frame, eventId?: string | number) {
    if (!this.duplicate(eventId)) this.watermark = { ...this.previous, ...counts(snapshot?.total) }
  }
  update(snapshot: Frame, eventId?: string | number) {
    if (this.duplicate(eventId)) return
    const total = counts(snapshot?.total), last = counts(snapshot?.last)
    const prev = this.previous
    if (this.job.session && !prev && !total) this.invalidate()
    const next = total ?? last
    if (!next) {
      this.segmentUnresolved = true
      return
    }
    const reset = total && prev && Object.keys(total).some((k) => total[k] < prev[k])
    // Once counters reset, no later snapshot can repair the preceding segment.
    if (reset && (this.segmentUnresolved || !Object.keys(total).every((k) => last?.[k] === total[k])))
      this.broken = true
    const key = JSON.stringify({ total, last })
    if (eventId === undefined && this.seen.has(key)) return
    const first = !this.seen.size
    if (reset) this.seen.clear()
    this.seen.add(key)
    this.cacheExpected ||= prev?.cachedInputTokens !== undefined || (last?.cachedInputTokens ?? 0) > 0
    if (!total) {
      // Legacy last-only frames are estimates. A later total supersedes them.
      this.segmentUnresolved = true
      this.estimated ??= { ...this.cumulative }
      for (const [k, n] of Object.entries(next)) this.estimated[k] = (this.estimated[k] ?? 0) + n
      return
    }
    this.estimated = undefined
    for (const [k, n] of Object.entries(total)) {
      let baseline = reset ? 0 : prev?.[k]
      if (this.job.session && baseline === undefined) {
        // Only the first generation can reveal the pre-turn watermark.
        if (first && last?.[k] !== undefined && last[k] <= n) baseline = n - last[k]
        else {
          this.invalidate()
          baseline = n
        }
      }
      this.cumulative[k] = (this.cumulative[k] ?? 0) + (n - (baseline ?? 0))
    }
    // Keep omitted watermarks for later deltas, but require fresh billable fields to settle.
    const shortGrowth = !reset && prev && last && Object.keys(total).some((k) =>
      prev[k] !== undefined && last[k] !== undefined && total[k] - prev[k] < last[k])
    if (!completeUsage(total) || !completeUsage(this.cumulative) || shortGrowth ||
        (this.cacheExpected && total.cachedInputTokens === undefined))
      this.segmentUnresolved = true
    else if (!reset) this.segmentUnresolved = false
    this.watermark = reset ? total : { ...prev, ...total }
  }
}

const disconnect = /ECONNRESET|ECONNABORTED|EPIPE|ETIMEDOUT|socket hang up|stream closed|connection (?:reset|closed)|network error|disconnected|unexpected EOF/i

function turnFailure(error: Frame): Partial<Outcome> {
  const failure = classify(error)
  const e = error.error ?? error
  const signal = disconnect.exec([e.code, e.errorCode, e.data?.code, e.message, failure.reason].join(' '))
  if (!signal && failure.fault !== 'transport') return failure
  const reason = signal && !disconnect.test(failure.reason ?? '') ? signal[0] + ' - ' + failure.reason : failure.reason
  return { ...failure, fault: 'transport', reason, uncertain: true }
}

// Distinguish an absent scope from a malformed or contradictory one.
function routingId(...candidates: unknown[]) {
  const id = candidates.find((v) => v !== undefined)
  if (id === undefined) return
  return typeof id === 'string' && id.trim() && candidates.every((v) => v === undefined || v === id) ? id : null
}

type Call = {
  j: Job
  emit: (f: Frame) => void
  resolve: (out: Outcome) => void
  started?: () => void
  thread?: string
  turn?: string
  answer: string
  denied?: boolean
  callback?: ReturnType<typeof serverRequest>
  fault?: ReturnType<typeof turnFailure>
  disconnectFault?: ReturnType<typeof turnFailure>
  tokens: AttemptUsage
  activity: NonNullable<Outcome['activity']>
  activeFinalItemId?: string
  finalItems?: Set<string>
  seenMessages?: Set<string>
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
function isAnswer(item: Frame) {
  return item?.type === 'agentMessage' && item.phase !== 'commentary' && typeof item.text === 'string'
}
function startFinal(c: Call, id?: string) {
  // A phased delta can introduce an item before its start notification.
  if (id) {
    if (c.finalItems?.has(id)) return
    c.finalItems ??= new Set()
    c.finalItems.add(id)
  }
  c.activeFinalItemId = id
  c.answer = ''
  c.activity.finalAnswerChars = 0
  c.activity.finalMessageCompletedAt = undefined
  c.activity.stage = 'drafting_final'
}
function activity(c: Call, method: string, a: Frame) {
  const now = Date.now(), state = c.activity, item = a.item
  state.lastHeartbeatAt = now
  if (method === 'item/started' && item?.type === 'agentMessage' && typeof item.id === 'string') {
    c.seenMessages ??= new Set()
    c.seenMessages.add(item.id)
  }
  if (method !== 'item/agentMessage/delta' && toolEvent(method, a)) {
    state.lastCommandAt = now
    state.stage = method === 'item/completed' ? 'reasoning' : 'tool'
  } else if (item?.type === 'reasoning' || method.includes('reasoning')) {
    state.stage = 'reasoning'
  } else if (item?.type === 'agentMessage' && method !== 'item/agentMessage/delta') {
    if (method === 'item/started' && item.phase === 'final_answer') startFinal(c, item.id)
    if (method === 'item/completed' && isAnswer(item)) {
      if (c.activeFinalItemId && item.id !== c.activeFinalItemId &&
          (c.seenMessages?.has(item.id) || c.finalItems?.has(item.id))) return
      startFinal(c, item.id)
      c.answer = item.text
      state.finalMessageCompletedAt = now
    }
  } else if (method === 'item/agentMessage/delta' && typeof a.delta === 'string') {
    state.lastTextDeltaAt = now
    const id = a.itemId ?? item?.id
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
    c.resolve({
      answer: c.answer,
      session: c.thread,
      model: c.j.endpoint.model,
      usage: c.tokens.usage,
      usageCumulative: c.tokens.watermark,
      usageReliable: c.tokens.reliable,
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
    const thread = routingId(a.threadId, a.thread?.id, a.item?.threadId),
      turn = routingId(a.turnId, a.turn?.id, a.item?.turnId)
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
    if (x.method === 'turn/started') this.bind(c, turn)
    if (turn && !c.turn) {
      if (needsAttribution(x.method, a)) unattributed(c, x.method)
      return
    }
    c.emit(x)
    activity(c, String(x.method), a)
    if (x.method === 'thread/tokenUsage/updated') {
      const id = x.eventId ?? a.eventId ?? a.id ?? x.seq
      const eventId = typeof id === 'number' || (typeof id === 'string' && id.length) ? id : undefined
      if (c.j.session && !c.turn && !turn) c.tokens.recordBaseline(a.tokenUsage, eventId)
      else c.tokens.update(a.tokenUsage, eventId)
    }
    if (x.method === 'error') {
      const errFault = turnFailure(a.error || a)
      if (errFault.uncertain) c.disconnectFault ??= errFault
      if (!a.willRetry && !c.fault?.uncertain) c.fault = errFault
    }
    if (x.method === 'turn/completed' && c.turn && c.turn === a.turn?.id) {
      c.turnCompleted = ['completed', 'interrupted', 'failed'].includes(a.turn.status)
      if (a.turn.status === 'completed' && Array.isArray(a.turn.items)) {
        const final = a.turn.items.findLast(isAnswer)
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
