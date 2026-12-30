import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import type { Job, Outcome } from '../types.js'
import { atomicFast, check, err, prepareFailure } from '../paths.js'
import { agyPolicy } from '../policy.js'
import { needsAttribution, toolEvent } from '../tool-events.js'
import { VERSION } from '../version.js'
import { classify, disconnectSignal, promptFailure, rejection, withTransportUncertainty } from './engines.js'

export const AGY_UPGRADE =
  'Agy requires ACP v1 with session management. Run "agy update" and restart Omen.'
export const MAX_RECORD = 16 * 1024 * 1024
const SETUP_MS = 20000
type Frame = Record<string, any>
type ToolIdentity = { tool?: string; kind?: string; remote: boolean }
type Pending = {
  resolve: (value: Frame) => void
  reject: (e: Error) => void
  timer?: NodeJS.Timeout
}
type Lane = {
  emit: (event: Frame) => void
  answer: string
  lastAnswer: string
  transcript: string
  segmentBreak: boolean
  tools: Map<string, ToolIdentity>
  denied: number
  fault?: Outcome['fault']
  disconnectReason?: string
  oversized?: boolean
  oversizeError?: string
  sessionId?: string
  promptId?: number
  cancelTimer?: NodeJS.Timeout
}

function extractUsage(raw: unknown): Record<string, number> | undefined {
  if (!raw || typeof raw !== 'object') return undefined
  const u = raw as Frame
  if (
    !Number.isSafeInteger(u.inputTokens) ||
    u.inputTokens < 0 ||
    !Number.isSafeInteger(u.outputTokens) ||
    u.outputTokens < 0
  )
    return undefined
  const usage: Record<string, number> = {
    input_tokens: u.inputTokens,
    output_tokens: u.outputTokens,
  }
  if (Number.isSafeInteger(u.cachedReadTokens) && u.cachedReadTokens >= 0)
    usage.cache_read_tokens = u.cachedReadTokens
  return usage
}

function finalizeAnswer(lane: Lane): { answer: string; transcript?: string } {
  const hasCurrent = lane.answer.trim().length > 0
  const raw = hasCurrent ? lane.answer : lane.lastAnswer || lane.answer
  const multiSegment = raw !== lane.transcript
  const answer = multiSegment && raw.trim().length > 0 ? raw.trim() : raw
  // Text deltas already carry the narration. Keep a full transcript artifact only
  // when the answer and its duplicate together fit the ACP text budget.
  if (answer !== lane.transcript && answer.length + lane.transcript.length <= MAX_RECORD)
    return { answer, transcript: lane.transcript }
  return { answer }
}
class RpcError extends Error {
  constructor(readonly detail: Frame) {
    super(String(detail.message ?? 'Agy RPC error').slice(0, 400))
  }
}

// ACP reads settings.json rather than the print-mode --settings argument.
// Both sandbox backends supply a private, disposable HOME for the engine.
export function agyAcpArgs(web: boolean) {
  const darwin = process.platform === 'darwin' && process.env.OMEN_DARWIN_SEATBELT === '1'
  check(darwin || homedir() === '/home/omen', 'Agy ACP requires an isolated Omen HOME')
  const settings = join(homedir(), '.gemini/antigravity-cli')
  mkdirSync(settings, { recursive: true, mode: 0o700 })
  atomicFast(join(settings, 'settings.json'), JSON.stringify(agyPolicy(false, web)))
  return [
    'acp',
    '--disable-telemetry',
    '--include-default-customizations=false',
    ...(darwin ? [] : ['--sandbox']),
  ]
}

// A single JSON-RPC reader owns the pipe. RPC ids correlate replies; session ids
// route notifications and client callbacks, including callbacks racing cancellation.
export class AgyMux {
  private nextId = 0
  private readonly pending = new Map<number, Pending>()
  private readonly sessions = new Map<string, Lane>()
  private readonly seen = new Set<string>()
  private readonly attempts = new Set<string>()
  private ready?: Promise<void>
  private failure?: Error
  private draining = false
  private initialized = false

  constructor(
    private readonly child: ChildProcessWithoutNullStreams,
    private readonly cwd = '/work',
    private readonly fatal: (reason: string) => void = () => {},
  ) {
    child.stdin.on('error', (e) => this.fail(e))
    void this.read()
  }

  private drain(reason: string) {
    if (this.draining) return
    this.draining = true
    this.fatal(reason)
  }
  private fail(error: Error) {
    if (this.failure) return
    this.failure = error
    for (const p of this.pending.values()) {
      clearTimeout(p.timer)
      p.reject(error)
    }
    this.pending.clear()
    this.drain(error.message)
  }
  private send(frame: Frame) {
    if (this.failure) throw this.failure
    this.child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\n')
  }
  private rpc(method: string, params: Frame, ms = SETUP_MS, lane?: Lane): Promise<Frame> {
    const id = ++this.nextId
    return new Promise((resolve, reject) => {
      const p: Pending = { resolve, reject }
      this.pending.set(id, p)
      try {
        this.send({ id, method, params })
      } catch (e) {
        this.pending.delete(id)
        throw e
      }
      if (lane) lane.promptId = id
      if (ms > 0)
        p.timer = setTimeout(() => {
          this.pending.delete(id)
          const reason = 'Agy ' + method + ' timed out'
          this.drain(reason)
          reject(Error(reason))
        }, ms)
    })
  }
  private async initialize() {
    const r = await this.rpc('initialize', {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: 'omen', version: VERSION },
    })
    const caps = r.agentCapabilities?.sessionCapabilities
    check(r.protocolVersion === 1 && caps?.close && caps.resume, AGY_UPGRADE)
    this.initialized = true
  }
  private async read() {
    try {
      let buf = ''
      this.child.stdout.setEncoding('utf8')
      for await (const chunk of this.child.stdout) {
        buf += chunk
        let end: number
        while ((end = buf.indexOf('\n')) !== -1) {
          const line = buf.slice(0, end)
          buf = buf.slice(end + 1)
          check(Buffer.byteLength(line) <= MAX_RECORD, 'Oversized Agy frame')
          if (line.trim()) this.frame(JSON.parse(line))
        }
        check(buf.length <= MAX_RECORD, 'Oversized Agy frame')
      }
      throw Error('Agy ACP stream closed')
    } catch (e) {
      this.fail(Error(err(e)))
    }
  }
  private frame(x: Frame) {
    check(x?.jsonrpc === '2.0', 'Invalid Agy JSON-RPC frame')
    if (!x.method) {
      const p = this.pending.get(x.id)
      if (!p) return
      this.pending.delete(x.id)
      clearTimeout(p.timer)
      if (x.error) p.reject(new RpcError(x.error))
      else if (!x.result || typeof x.result !== 'object')
        p.reject(Error('Malformed Agy RPC result'))
      else p.resolve(x.result)
      return
    }
    const sid = x.params?.sessionId
    const lane = this.sessions.get(sid)
    if (x.id !== undefined) {
      if (x.method === 'session/request_permission') {
        if (lane && !lane.oversized) lane.denied++
        this.send({ id: x.id, result: { outcome: { outcome: 'cancelled' } } })
      } else {
        if (lane && !lane.oversized) lane.fault = 'unsupported_tool'
        this.send({ id: x.id, error: { code: -32601, message: 'Client capability unavailable' } })
      }
      return
    }
    if (x.method !== 'session/update') return
    const u = x.params?.update
    if (!u) return
    const toolCall = u.sessionUpdate === 'tool_call' || u.sessionUpdate === 'tool_call_update'
    if (typeof sid !== 'string' || !sid.trim()) {
      if (toolCall || needsAttribution(String(u.sessionUpdate ?? ''), u)) {
        for (const active of this.sessions.values())
          if (active.promptId !== undefined && this.pending.has(active.promptId))
            active.emit({ type: 'omen/unattributedEvent' })
      }
      return
    }
    if (lane?.promptId === undefined || !this.pending.has(lane.promptId)) return
    if (u.sessionUpdate === 'error') {
      lane.disconnectReason ??= disconnectSignal(u.error || u)
      return
    }
    if (lane.oversized) return
    if (u.sessionUpdate === 'agent_message_chunk' && u.content?.type === 'text') {
      check(typeof u.content.text === 'string', 'Invalid Agy response chunk')
      if (lane.transcript.length + u.content.text.length > MAX_RECORD) {
        lane.oversized = true
        lane.oversizeError = 'Oversized Agy answer'
        lane.transcript = ''
        lane.answer = ''
        lane.lastAnswer = ''
        // The prompt reply acknowledges cancellation and can still carry billable usage.
        this.cancel(sid, lane)
        return
      }
      lane.transcript += u.content.text
      if (lane.segmentBreak) {
        if (lane.answer.trim()) lane.lastAnswer = lane.answer
        lane.answer = ''
        lane.segmentBreak = false
      }
      lane.answer += u.content.text
      lane.emit({ type: 'agy.text.delta', sessionID: sid, data: { delta: u.content.text } })
    } else if (toolCall) {
      lane.segmentBreak = true
      const id = u.toolCallId
      const prior = typeof id === 'string' ? lane.tools.get(id) : undefined
      const type = 'agy.tool.' + (u.status ?? 'update')
      // A later local label cannot clear evidence of an external or unknown call.
      const { tool, kind } = prior?.remote ? prior : {
        tool: u._meta?.antigravity?.toolName ?? u.name ?? u.title ?? prior?.tool,
        kind: u.kind === undefined ? prior?.kind : u.kind,
      }
      const remote = Boolean(prior?.remote || u.remote === true || u.plugin ||
        u._meta?.remote === true || u._meta?.plugin || toolEvent(type, { ...u, tool, kind })?.external)
      if (typeof id === 'string' && id) lane.tools.set(id, { tool, kind, remote })
      const error = u.rawOutput?.error ?? u.error
      if (
        rejection(error) ||
        u.status === 'denied' ||
        (u.status === 'failed' &&
          rejection({
            type: 'TOOL_ERROR',
            message:
              u.content
                ?.filter?.((v: Frame) => v.type === 'content')
                .map((v: Frame) => v.content?.text)
                .join(' ') ?? String(u.rawOutput ?? ''),
          }))
      )
        lane.denied++
      lane.emit({
        type,
        sessionID: sid,
        data: { tool, toolCallID: id, kind, status: u.status, ...(remote ? { remote: true } : {}) },
      })
    } else if (u.sessionUpdate === 'plan') {
      lane.segmentBreak = true
    }
  }

  private cancel(sid: string, lane: Lane) {
    const id = lane.promptId
    if (!id || !this.pending.has(id) || lane.cancelTimer) return
    try {
      this.send({ method: 'session/cancel', params: { sessionId: sid } })
    } catch (e) {
      // Overflow cancellation is best effort. A prompt reply can already be in flight.
      if (!lane.oversized) return this.fail(Error(err(e)))
    }
    lane.cancelTimer = setTimeout(() => {
      const p = this.pending.get(id)
      if (!p) return
      this.pending.delete(id)
      if (!lane.oversized) this.drain('Agy cancellation unacknowledged')
      p.reject(Error('Agy cancellation unacknowledged'))
    }, 2500)
  }
  async run(
    j: Job,
    emit: Lane['emit'],
    started?: () => void,
    signal?: AbortSignal,
  ): Promise<Outcome> {
    if (signal?.aborted) return prepareFailure('Cancelled before Agy prompt')
    if (this.draining) return prepareFailure(this.initialized ? 'Agy host draining' : AGY_UPGRADE)
    check(!j.workspace.writer && !this.attempts.has(j.attempt), 'Invalid Agy reader attempt')
    this.attempts.add(j.attempt)
    const lane: Lane = {
      emit,
      answer: '',
      lastAnswer: '',
      transcript: '',
      segmentBreak: false,
      tools: new Map(),
      denied: 0,
    }
    // A cancelled new/resume request may still allocate a session. Let its
    // bounded setup finish and close that session, without stalling other lanes.
    let cancelled!: (value: Outcome) => void
    const beforePrompt = new Promise<Outcome>((resolve) => {
      cancelled = resolve
    })
    const abort = () => {
      if (!lane.promptId) cancelled(prepareFailure('Cancelled before Agy prompt'))
      else if (lane.sessionId) this.cancel(lane.sessionId, lane)
    }
    signal?.addEventListener('abort', abort, { once: true })
    try {
      const out = await Promise.race([this.turn(j, lane, started, signal), beforePrompt])
      return out.fault ? withTransportUncertainty(out, lane.disconnectReason) : out
    } finally {
      signal?.removeEventListener('abort', abort)
    }
  }

  private async turn(
    j: Job,
    lane: Lane,
    started?: () => void,
    signal?: AbortSignal,
  ): Promise<Outcome> {
    try {
      try {
        await (this.ready ??= this.initialize())
      } catch {
        this.drain(AGY_UPGRADE)
        return prepareFailure(AGY_UPGRADE)
      }
      signal?.throwIfAborted()
      const r = await this.rpc(j.session ? 'session/resume' : 'session/new', {
        cwd: this.cwd,
        mcpServers: [],
        ...(j.session ? { sessionId: j.session } : {}),
      })
      const sessionId = r.sessionId
      if (
        typeof sessionId !== 'string' ||
        !/^[\w-]{1,140}$/.test(sessionId) ||
        this.seen.has(sessionId) ||
        (j.session && sessionId !== j.session)
      ) {
        this.fail(Error('Agy session identity mismatch'))
        return prepareFailure('Agy session identity mismatch')
      }
      lane.sessionId = sessionId
      this.seen.add(sessionId)
      this.sessions.set(sessionId, lane)
      // Limit the lifetime of a warm process without ever rebinding retired ids.
      if (this.seen.size >= 1024) this.drain('Agy host session rotation')
      signal?.throwIfAborted()
      if (!Array.isArray(r.models?.availableModels)) {
        this.drain(AGY_UPGRADE)
        return prepareFailure(AGY_UPGRADE)
      }
      const modelId = j.endpoint.model
      check(
        r.models.availableModels.some((m: Frame) => m.modelId === modelId),
        'Agy model unavailable: ' + modelId + '. Refresh with omen models sync.',
      )
      await this.rpc('session/set_mode', { sessionId, modeId: 'plan' })
      signal?.throwIfAborted()
      await this.rpc('session/set_model', { sessionId, modelId })
      if (j.endpoint.effort) {
        signal?.throwIfAborted()
        await this.rpc('session/set_config_option', {
          sessionId,
          configId: 'thought_level',
          value: j.endpoint.effort,
        })
      }
      signal?.throwIfAborted()
      if (this.failure) throw this.failure
      check(!lane.denied && !lane.fault, 'Agy setup requested an unsupported permission')
      lane.emit({ type: 'agy.routed', sessionID: sessionId })
      signal?.throwIfAborted()
      const prompt = this.rpc(
        'session/prompt',
        {
          sessionId,
          prompt: [{ type: 'text', text: j.goal }],
        },
        0,
        lane,
      )
      started?.()
      const result = await prompt
      const usage = extractUsage(result.usage)
      const { answer, transcript } = finalizeAnswer(lane)
      const out: Outcome = {
        session: sessionId,
        answer,
        model: modelId,
        ...(transcript ? { transcript } : {}),
        ...(usage ? { usage } : {}),
      }
      if (lane.denied)
        return { ...out, deniedOps: lane.denied, fault: 'policy', reason: 'Agy permission denied' }
      if (lane.oversized)
        return {
          answer: '',
          fault: 'task',
          reason: lane.oversizeError ?? 'Oversized Agy answer',
          ...(lane.sessionId ? { session: lane.sessionId } : {}),
          ...(usage ? { usage } : {}),
        }
      if (lane.fault) return { ...out, fault: lane.fault, reason: 'Unsupported ACP client request' }
      if (signal?.aborted || result.stopReason !== 'end_turn') {
        const interrupted = !signal?.aborted && ['cancelled', 'interrupted'].includes(result.stopReason)
        return {
          ...out, fault: 'task', reason: 'Agy stopped: ' + String(result.stopReason),
          stopReason: interrupted ? 'engine_interrupted' : undefined,
        }
      }
      return out
    } catch (e) {
      const rpcFault = lane.promptId && e instanceof RpcError ? promptFailure(e.detail) : undefined
      if (e instanceof RpcError && e.detail.code === -32601) {
        this.drain(AGY_UPGRADE)
        if (!rpcFault?.uncertain && !lane.disconnectReason) return prepareFailure(AGY_UPGRADE)
      }
      if (!lane.promptId) {
        // ACP can require sign-in during session/new, before any billable prompt.
        if (
          e instanceof RpcError &&
          (e.detail.code === -32000 || classify(e.detail).fault === 'auth')
        )
          return { ...prepareFailure(e), fault: 'auth' }
        return prepareFailure(e)
      }
      const failure: Outcome = rpcFault ?? {
        answer: '', fault: 'host_lost', reason: err(e), uncertain: !!(j.repo?.network || j.workspace.writer),
      }
      const transportReason = failure.uncertain ? failure.reason : undefined
      if (lane.denied)
        return withTransportUncertainty({
          answer: '', fault: 'policy', deniedOps: lane.denied, reason: 'Agy permission denied',
        }, transportReason)
      if (lane.oversized)
        return withTransportUncertainty({
          answer: '',
          fault: 'task',
          reason: lane.oversizeError ?? 'Oversized Agy answer',
          ...(lane.sessionId ? { session: lane.sessionId } : {}),
        }, transportReason)
      return failure
    } finally {
      const sid = lane.sessionId
      clearTimeout(lane.cancelTimer)
      this.attempts.delete(j.attempt)
      if (sid) {
        this.sessions.delete(sid)
        if (!this.failure) {
          try {
            await this.rpc('session/close', { sessionId: sid }, 1500)
          } catch {
            this.drain('Agy session cleanup failed')
          }
        }
      }
    }
  }
}
