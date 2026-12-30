import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { createInterface } from 'node:readline'
import { dirname, join } from 'node:path'
import type { ActualAttribution, ContextEvidence, Job, Outcome } from '../types.js'
import { check, err, prepareFailure } from '../paths.js'
import { VERSION } from '../version.js'
import {
  cleanupSealedBundleDir,
  enforceGeminiContextEvidence,
  prepareGeminiContext,
  readBoundedGeminiOutput,
  type PreparedGeminiContext,
} from '../gemini-context.js'
import { classify } from './engines.js'

type Frame = Record<string, any>
type Emit = (f: Frame) => void

// Inline answers are JSON-escaped in both the tool payload and the JSON-RPC envelope.
export const MAX_FRAME_BYTES = 64 * 1024 * 1024
const CANCEL_TIMEOUT_MS = 4000
const MAX_RUN_TIMEOUT_MS = 86_400_000
const TERMINAL_STATUSES = new Set([
  'completed',
  'failed',
  'cancelled',
  'stale',
  'timeout',
  'needs_input',
])

function extractErrorMessage(p: Record<string, any>, fallback: string): string {
  if (typeof p.error === 'string' && p.error) return p.error
  if (p.error && typeof p.error === 'object') {
    if (typeof p.error.message === 'string' && p.error.message) return p.error.message
    if (typeof p.error.error === 'string' && p.error.error) return p.error.error
    if (typeof p.error.status === 'string' && p.error.status) return p.error.status
    if (p.error.code !== undefined && p.error.code !== null && String(p.error.code)) {
      return String(p.error.code)
    }
    try {
      const s = JSON.stringify(p.error)
      if (s && s !== '{}') return s.slice(0, 400)
    } catch {}
  }
  if (typeof p.message === 'string' && p.message) return p.message
  return fallback
}

export function extractTopLevelJsonRpcId(line: string): number | undefined {
  const n = line.length
  const isWs = (c: number) => c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d
  let i = 0
  while (i < n && isWs(line.charCodeAt(i))) i++
  if (i >= n || line.charCodeAt(i) !== 0x7b /* '{' */) return undefined
  i++

  let depth = 1
  let expectKey = true

  while (i < n) {
    const ch = line.charCodeAt(i)
    if (ch === 0x22 /* '"' */) {
      const start = i + 1
      i++
      let hasEscape = false
      while (i < n) {
        const c = line.charCodeAt(i)
        if (c === 0x5c /* '\\' */) {
          hasEscape = true
          i += 2
        } else if (c === 0x22 /* '"' */) {
          break
        } else {
          i++
        }
      }
      if (i >= n) return undefined
      const end = i
      i++

      if (depth === 1 && expectKey) {
        let isIdKey =
          !hasEscape &&
          end - start === 2 &&
          line.charCodeAt(start) === 0x69 /* 'i' */ &&
          line.charCodeAt(start + 1) === 0x64 /* 'd' */
        if (!isIdKey && hasEscape && end - start <= 12) {
          try {
            isIdKey = JSON.parse(line.slice(start - 1, end + 1)) === 'id'
          } catch {
            return undefined
          }
        }
        while (i < n && isWs(line.charCodeAt(i))) i++
        if (i >= n || line.charCodeAt(i) !== 0x3a /* ':' */) return undefined
        i++
        expectKey = false

        if (isIdKey) {
          while (i < n && isWs(line.charCodeAt(i))) i++
          const numStart = i
          while (i < n) {
            const c = line.charCodeAt(i)
            if (c >= 0x30 /* '0' */ && c <= 0x39 /* '9' */) i++
            else break
          }
          if (i === numStart) return undefined
          if (i - numStart > 1 && line.charCodeAt(numStart) === 0x30 /* '0' */) return undefined
          if (i >= n) return undefined
          const delim = line.charCodeAt(i)
          if (delim !== 0x2c /* ',' */ && delim !== 0x7d /* '}' */ && !isWs(delim)) {
            return undefined
          }
          const val = Number(line.slice(numStart, i))
          return Number.isSafeInteger(val) && val >= 0 ? val : undefined
        }
      }
      continue
    }

    if (ch === 0x7b /* '{' */ || ch === 0x5b /* '[' */) {
      depth++
    } else if (ch === 0x7d /* '}' */ || ch === 0x5d /* ']' */) {
      depth--
      if (depth === 0) break
    } else if (ch === 0x2c /* ',' */) {
      if (depth === 1) expectKey = true
    } else if (ch === 0x3a /* ':' */) {
      if (depth === 1) expectKey = false
    }
    i++
  }

  return undefined
}

export function parseToolPayload(resp: any): Record<string, any> {
  if (!resp || typeof resp !== 'object') {
    return {
      ok: false,
      error: 'Malformed MCP response',
      _envelopeRpcError: false,
      _envelopeRpcCode: undefined,
      _envelopeMalformed: true,
      _envelopeToolError: false,
    }
  }
  if (resp.error !== undefined && resp.error !== null) {
    const e = resp.error
    const rpcCode = typeof e === 'object' ? e.code : undefined
    const status = typeof e === 'object' && e.status !== undefined ? e.status : undefined
    const message =
      typeof e === 'string'
        ? e
        : typeof e === 'object' && typeof e.message === 'string' && e.message
          ? e.message
          : typeof e === 'object' && e.code !== undefined
            ? `MCP RPC error ${String(e.code)}`
            : 'MCP JSON-RPC error'
    return {
      ok: false,
      error: message,
      ...(typeof e === 'object' ? { errorDetail: e } : {}),
      ...(status !== undefined ? { status } : {}),
      _envelopeRpcError: true,
      _envelopeRpcCode: rpcCode,
      _envelopeMalformed: false,
      _envelopeToolError: false,
    }
  }
  const isToolError = Boolean(resp.result?.isError)
  const content = resp.result?.content
  if (!Array.isArray(content) || content.length === 0 || typeof content[0]?.text !== 'string') {
    return {
      ok: false,
      error: 'Missing MCP tool payload text',
      _envelopeRpcError: false,
      _envelopeRpcCode: undefined,
      _envelopeMalformed: true,
      _envelopeToolError: isToolError,
    }
  }
  try {
    const parsed = JSON.parse(content[0].text)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      if (isToolError) {
        return {
          ok: false,
          error: content[0].text.trim().slice(0, 400) || 'MCP tool error',
          _envelopeRpcError: false,
          _envelopeRpcCode: undefined,
          _envelopeMalformed: false,
          _envelopeToolError: true,
        }
      }
      return {
        ok: false,
        error: 'Malformed MCP tool payload JSON',
        _envelopeRpcError: false,
        _envelopeRpcCode: undefined,
        _envelopeMalformed: true,
        _envelopeToolError: false,
      }
    }
    const nestedErrorObj =
      parsed.error && typeof parsed.error === 'object' ? parsed.error : undefined
    if (isToolError) {
      return {
        ...parsed,
        ...(nestedErrorObj ? { errorDetail: nestedErrorObj } : {}),
        ok: false,
        error: extractErrorMessage(parsed, 'MCP tool error'),
        _envelopeRpcError: false,
        _envelopeRpcCode: undefined,
        _envelopeMalformed: false,
        _envelopeToolError: true,
      }
    }
    return {
      ...parsed,
      ...(nestedErrorObj
        ? {
            errorDetail: nestedErrorObj,
            error: extractErrorMessage(parsed, 'MCP tool error'),
          }
        : {}),
      _envelopeRpcError: false,
      _envelopeRpcCode: undefined,
      _envelopeMalformed: false,
      _envelopeToolError: false,
    }
  } catch {
    return {
      ok: false,
      error: isToolError
        ? content[0].text.trim().slice(0, 400) || 'MCP tool error'
        : 'Malformed MCP tool payload JSON',
      _envelopeRpcError: false,
      _envelopeRpcCode: undefined,
      _envelopeMalformed: !isToolError,
      _envelopeToolError: isToolError,
    }
  }
}

export function classifyGeminiError(obj: any): Pick<Outcome, 'fault' | 'reason' | 'delay'> {
  const isObj = Boolean(obj && typeof obj === 'object')
  const nestedError = isObj && obj.error && typeof obj.error === 'object' ? obj.error : undefined
  const detail =
    isObj && obj.errorDetail && typeof obj.errorDetail === 'object' ? obj.errorDetail : undefined
  const message =
    typeof obj === 'string'
      ? obj
      : typeof obj?.error === 'string' && obj.error
        ? obj.error
        : typeof obj?.message === 'string' && obj.message
          ? obj.message
          : typeof nestedError?.message === 'string' && nestedError.message
            ? nestedError.message
            : typeof detail?.message === 'string' && detail.message
              ? detail.message
              : ''
  const code = isObj
    ? (obj.errorCode ??
      obj.code ??
      nestedError?.errorCode ??
      nestedError?.code ??
      detail?.errorCode ??
      detail?.code)
    : undefined
  const toNumericHttpStatus = (...vals: unknown[]): number => {
    for (const v of vals) {
      if (typeof v === 'number' && Number.isFinite(v) && v >= 100 && v <= 599) return v
      if (typeof v === 'string' && /^\d+$/.test(v.trim())) {
        const n = Number(v)
        if (n >= 100 && n <= 599) return n
      }
    }
    return NaN
  }
  const status = isObj
    ? toNumericHttpStatus(
        obj.httpStatus,
        obj.statusCode,
        obj.status,
        nestedError?.httpStatus,
        nestedError?.statusCode,
        nestedError?.status,
        nestedError?.code,
        detail?.httpStatus,
        detail?.statusCode,
        detail?.status,
        detail?.code,
      )
    : NaN
  const symbolicStatus = isObj
    ? [obj.status, nestedError?.status, detail?.status].find(
        (v) => typeof v === 'string' && v.trim() !== '',
      )
    : undefined
  const retryAfter = isObj
    ? (obj.retryAfter ?? nestedError?.retryAfter ?? detail?.retryAfter)
    : undefined
  const retryAfterMs = isObj
    ? (obj.retryAfterMs ?? nestedError?.retryAfterMs ?? detail?.retryAfterMs)
    : undefined
  const delayNum = Number(
    retryAfterMs ??
      (retryAfter !== undefined
        ? Number.isFinite(Number(retryAfter))
          ? Number(retryAfter) * 1000
          : Date.parse(String(retryAfter)) - Date.now()
        : NaN),
  )
  const delay = Number.isFinite(delayNum) && delayNum > 0 ? delayNum : undefined
  const reason = String(message || code || symbolicStatus || 'Unknown Gemini error').slice(0, 400)
  const combined = [
    typeof obj === 'string' ? obj : undefined,
    isObj && typeof obj.error === 'string' ? obj.error : undefined,
    isObj ? obj.message : undefined,
    isObj ? obj.errorCode : undefined,
    isObj ? obj.code : undefined,
    isObj ? obj.status : undefined,
    nestedError?.message,
    nestedError?.errorCode,
    nestedError?.code,
    nestedError?.status,
    detail?.message,
    detail?.errorCode,
    detail?.code,
    detail?.status,
  ]
    .filter((v) => v !== undefined && v !== null && String(v) !== '')
    .join(' ')

  // Other numeric Gemini RPC codes (e.g. 1061) are not HTTP statuses.
  const rpcCode = typeof obj?.errorCode === 'number' ? String(obj.errorCode) : obj?.errorCode
  if (
    status === 429 ||
    rpcCode === '429' ||
    /\bGemini RPC error \(429\)/.test(message) ||
    /\bHTTP\s*429\b|\bRESOURCE_EXHAUSTED\b|rate[\s_-]?limit/i.test(combined)
  ) {
    return { fault: 'limit', reason, ...(delay ? { delay } : {}) }
  }
  if (
    status === 502 ||
    status === 503 ||
    status === 504 ||
    ['502', '503', '504'].includes(rpcCode) ||
    /\bGemini RPC error \(50[234]\)/.test(message) ||
    /\bHTTP\s*(?:502|503|504)\b|\bUNAVAILABLE\b|\bOVERLOADED\b/i.test(combined)
  ) {
    return { fault: 'overload', reason, ...(delay ? { delay } : {}) }
  }
  if (
    status === 401 ||
    status === 403 ||
    /\bHTTP\s*(?:401|403)\b|auth_expired|\bUNAUTHENTICATED\b/i.test(combined)
  ) {
    return { fault: 'auth', reason, ...(delay ? { delay } : {}) }
  }
  return classify({
    message,
    code,
    errorCode: isObj ? (obj.errorCode ?? nestedError?.errorCode ?? detail?.errorCode) : undefined,
    status: Number.isFinite(status) ? status : symbolicStatus,
    retryAfter,
    retryAfterMs,
  })
}

type PendingRpc = {
  resolve: (frame: Frame) => void
  reject: (e: Error) => void
}

type Call = {
  j: Job
  emit: Emit
  resolve: (out: Outcome) => void
  settled: boolean
  submitted: boolean
  accepted: boolean
  cancelled: boolean
  cloudStoppedConfirmed: boolean
  runRpcId?: number
  pendingCancelTimer?: NodeJS.Timeout
  bundleDir?: string
  sessionId?: string
  runId?: string
  conversationId?: string
  webUrl?: string
  contextEvidence?: ContextEvidence
  cancelPromise?: Promise<void>
  lookupTerminal?: () => Promise<void>
  cleanupAbort?: () => void
}

const bestSession = (c: Call) => c.conversationId || c.sessionId

// gemini_run wraps validation errors and ambiguous failures in the same tool-error code.
function isPreDispatchError(error: string): boolean {
  return (
    /^Context bundle is \d+\.\d+ MB \(exceeds maxBundleBytes \d+\.\d+ MB[;)]/.test(error) ||
    /^Unknown model "[^"]+"\.(?: Available: .+)? Or pass auto \/ 16-hex modeId\.$/.test(error) ||
    /^Unsupported model "[^"]+"\.?$/.test(error) ||
    /^Unsupported reasoningEffort "[^"]+"\. Use: auto, low, medium, high\.$/.test(error) ||
    error === 'model: invalid string' ||
    error === 'reasoningEffort: expected one of low, medium, high, auto' ||
    error.startsWith('Unsupported binary file (contains NUL bytes): ')
  )
}

function recordContextDelivery(ev: ContextEvidence, response: Frame) {
  const context = response.resolved?.context ?? response.context
  const delivery =
    response.contextDelivery ?? response.resolved?.contextDelivery ?? context?.contextDelivery
  // The wait item's own 'truncated' flag describes output, not input context.
  if (context?.truncated || delivery?.truncated) ev.truncated = true
  for (const stats of [response, context, delivery]) {
    if (!stats) continue
    if (['none', 'media', 'inline', 'bundle'].includes(stats.mode)) ev.mode = stats.mode
    for (const key of [
      'sentFiles', 'unchangedFiles', 'bundleBytes', 'inlinedFiles', 'inlineEncodedBytes', 'uploadedFiles',
    ] as const) {
      if (typeof stats[key] === 'number') ev[key] = stats[key]
    }
    const files = stats.filesDelivered ?? stats.delivered?.files
    const bytes = stats.bytesDelivered ?? stats.delivered?.bytes
    if (typeof files === 'number') ev.filesDelivered = files
    if (typeof bytes === 'number') ev.bytesDelivered = bytes
  }
}

export class GeminiMux {
  private sequence = 0
  private initialized = false
  private initPromise?: Promise<void>
  private dead = false
  private pendingRpc = new Map<number, PendingRpc>()
  private calls = new Map<string, Call>()

  constructor(
    private p: ChildProcessWithoutNullStreams,
    private cwd = '/work',
    private dataDir = '/tmp/omen-gemini-state',
    private fatal: (s: string) => void = () => {},
  ) {
    void this.read()
  }

  private send(frame: Frame) {
    this.p.stdin.write(JSON.stringify(frame) + '\n')
  }

  private rpcWithId(method: string, params: Frame): { id: number; promise: Promise<Frame> } {
    const id = ++this.sequence
    if (this.dead) {
      return { id, promise: Promise.reject(Error('Gemini MCP protocol closed')) }
    }
    const promise = new Promise<Frame>((resolve, reject) => {
      this.pendingRpc.set(id, { resolve, reject })
      try {
        this.send({ jsonrpc: '2.0', id, method, params })
      } catch (e) {
        this.pendingRpc.delete(id)
        reject(e instanceof Error ? e : Error(String(e)))
      }
    })
    return { id, promise }
  }

  private rpc(method: string, params: Frame): Promise<Frame> {
    return this.rpcWithId(method, params).promise
  }

  private ensureInitialized(): Promise<void> {
    if (this.initialized) return Promise.resolve()
    if (this.dead) return Promise.reject(Error('Gemini MCP protocol closed'))
    if (!this.initPromise) {
      const p = (async () => {
        const resp = await this.rpc('initialize', {
          protocolVersion: '2025-11-25',
          capabilities: {},
          clientInfo: { name: 'omen', version: VERSION },
        })
        if (resp.error) {
          const msg =
            typeof resp.error === 'string'
              ? resp.error
              : resp.error.message || 'Gemini MCP initialize failed'
          throw Error(msg)
        }
        this.send({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} })
        this.initialized = true
      })()
      p.catch(() => {
        if (this.initPromise === p) this.initPromise = undefined
      })
      this.initPromise = p
    }
    return this.initPromise
  }

  private clearPendingCancelTimer(c: Call) {
    if (c.pendingCancelTimer) {
      clearTimeout(c.pendingCancelTimer)
      c.pendingCancelTimer = undefined
    }
  }

  private settle(c: Call, outcome: Outcome) {
    if (c.settled) return
    c.settled = true
    this.clearPendingCancelTimer(c)
    this.calls.delete(c.j.attempt)
    c.cleanupAbort?.()
    c.cleanupAbort = undefined
    if (c.bundleDir) {
      const dir = c.bundleDir
      c.bundleDir = undefined
      try {
        cleanupSealedBundleDir(dir)
      } catch {}
    }
    const session = outcome.session || bestSession(c)
    c.resolve(session && !outcome.session ? { ...outcome, session } : outcome)
  }

  private async callTool(name: string, args: Frame, bounded = false) {
    const { id, promise } = this.rpcWithId('tools/call', { name, arguments: args })
    if (!bounded) return promise
    let timer: NodeJS.Timeout | undefined
    try {
      return await Promise.race([
        promise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(Error(name + ' timed out')), CANCEL_TIMEOUT_MS)
          timer.unref?.()
        }),
      ])
    } finally {
      if (timer) clearTimeout(timer)
      this.pendingRpc.delete(id)
    }
  }

  private async sendCancelRpc(c: Call) {
    const sid = c.sessionId
    if (!sid || this.dead) return
    try {
      const resp = await this.callTool('gemini_cancel', { sessionIds: [sid] }, true)
      const payload = parseToolPayload(resp)
      if (c.settled || payload.ok === false || !Array.isArray(payload.items)) return
      const item = payload.items.find((it: Frame) => it?.sessionId === sid && it.runId === c.runId)
      if (c.runId && item?.cloudStopped === true) c.cloudStoppedConfirmed = true
      if (typeof item?.webUrl === 'string' && item.webUrl && !c.webUrl) c.webUrl = item.webUrl
      // A session-level signal warrants a snapshot. Only an exact pair can supply the answer.
      if (payload.items.some((it: Frame) => it?.sessionId === sid && it.status === 'already-terminal')) {
        await c.lookupTerminal?.()
      }
    } catch {
      // A failed cancellation or snapshot cannot confirm a cloud stop.
    }
  }

  private requestCancel(
    c: Call,
    reason = 'Gemini turn cancelled',
    fault: Outcome['fault'] = 'task',
  ): Promise<void> {
    if (c.cancelPromise) return c.cancelPromise
    c.cancelPromise = (async () => {
      await this.sendCancelRpc(c)
      this.settle(c, {
        answer: '',
        fault: c.cloudStoppedConfirmed ? 'task' : fault,
        uncertain: !c.cloudStoppedConfirmed,
        reason,
        ...(c.webUrl ? { webUrl: c.webUrl } : {}),
        ...(bestSession(c) ? { session: bestSession(c) } : {}),
        ...(c.contextEvidence ? { contextEvidence: c.contextEvidence } : {}),
      })
    })()
    return c.cancelPromise
  }

  cancel(attempt: string) {
    const c = this.calls.get(attempt)
    if (!c || c.settled) return
    c.cancelled = true
    if (!c.submitted) {
      this.settle(c, prepareFailure('Cancelled before submission'))
      return
    }
    if (c.sessionId) {
      void this.requestCancel(c)
      return
    }
    if (c.runRpcId !== undefined && !c.pendingCancelTimer) {
      if (!this.dead) {
        try {
          this.send({
            jsonrpc: '2.0',
            method: 'notifications/cancelled',
            params: { requestId: c.runRpcId, reason: 'Cancelled by Omen' },
          })
        } catch {}
      }
      c.pendingCancelTimer = setTimeout(() => {
        c.pendingCancelTimer = undefined
        if (c.settled || c.sessionId) return
        this.settle(c, {
          answer: '',
          fault: 'task',
          uncertain: true,
          reason: 'Gemini cancellation timed out while submission pending',
          ...(c.webUrl ? { webUrl: c.webUrl } : {}),
          ...(bestSession(c) ? { session: bestSession(c) } : {}),
          ...(c.contextEvidence ? { contextEvidence: c.contextEvidence } : {}),
        })
      }, CANCEL_TIMEOUT_MS)
      c.pendingCancelTimer.unref?.()
    }
  }

  async run(
    j: Job,
    emit: Emit,
    started?: () => void,
    signal?: AbortSignal,
  ): Promise<Outcome> {
    check(
      !j.workspace.writer && j.repo.network,
      'Gemini engine is read-only and requires network authorization',
    )
    check(!this.calls.has(j.attempt), 'Unavailable Gemini channel')
    if (this.dead) {
      return prepareFailure('Gemini MCP closed before submission')
    }
    if (signal?.aborted) {
      return prepareFailure('Cancelled before submission')
    }

    const attemptBundleDir = join(this.dataDir, 'inputs', j.attempt)
    let prepared: PreparedGeminiContext
    try {
      prepared = prepareGeminiContext({
        cwd: this.cwd,
        context: j.context,
        role: j.role,
        requireContext: j.requireContext,
        bundleDir: attemptBundleDir,
        preparedDiff: j.preparedDiffPath
          ? {
              path: j.preparedDiffPath,
              expectedSha256: j.preparedDiffSha256,
              source: j.preparedDiffSource,
              allowedDir: process.env.OMEN_GEMINI_INPUTS_DIR || '/run/omen/gemini-inputs',
            }
          : undefined,
        resuming: Boolean(j.session),
        expectedWriter: j.expectedWriter
          ? {
              digest: j.expectedWriter.digest,
              base:
                j.expectedWriter.workspace.kind === 'git'
                  ? j.expectedWriter.workspace.base
                  : undefined,
              copyBaseDir:
                j.expectedWriter.workspace.kind === 'copy'
                  ? join(dirname(j.expectedWriter.workspace.path), 'base')
                  : undefined,
            }
          : undefined,
      })
    } catch (e) {
      return prepareFailure(e)
    }

    const contextEvidence: ContextEvidence = { ...prepared.evidence }

    return new Promise<Outcome>((resolve) => {
      const c: Call = {
        j,
        emit,
        resolve,
        settled: false,
        submitted: false,
        accepted: false,
        cancelled: false,
        cloudStoppedConfirmed: false,
        bundleDir: prepared.bundleDir,
        contextEvidence,
      }
      this.calls.set(j.attempt, c)

      if (signal) {
        const onAbort = () => this.cancel(j.attempt)
        c.cleanupAbort = () => signal.removeEventListener('abort', onAbort)
        if (signal.aborted) {
          this.cancel(j.attempt)
          return
        }
        signal.addEventListener('abort', onAbort, { once: true })
      }

      void (async () => {
        try {
          try {
            const init = this.ensureInitialized()
            if (signal) {
              let onInitAbort: (() => void) | undefined
              try {
                await Promise.race([
                  init,
                  new Promise<never>((_, reject) => {
                    if (signal.aborted || c.cancelled) {
                      reject(Error('Cancelled before submission'))
                      return
                    }
                    onInitAbort = () => reject(Error('Cancelled before submission'))
                    signal.addEventListener('abort', onInitAbort, { once: true })
                  }),
                ])
              } finally {
                if (onInitAbort) signal.removeEventListener('abort', onInitAbort)
              }
            } else {
              await init
            }
          } catch (e) {
            if (c.settled) return
            this.settle(
              c,
              prepareFailure(
                signal?.aborted || c.cancelled ? 'Cancelled before submission' : e,
              ),
            )
            return
          }

          if (c.settled) return
          if (this.dead) {
            this.settle(c, prepareFailure('Gemini MCP closed before submission'))
            return
          }
          if (signal?.aborted || c.cancelled) {
            this.settle(c, prepareFailure('Cancelled before submission'))
            return
          }

          const bundleFiles = Array.isArray(prepared.bundleFiles) ? prepared.bundleFiles : []
          const useBundle = Boolean(prepared.bundleDir && bundleFiles.length > 0)
          const runTimeoutMs = Math.min(
            MAX_RUN_TIMEOUT_MS,
            Math.max(1000, Number.isFinite(j.timeout) ? j.timeout : 60000),
          )
          const runArgs: Record<string, any> = {
            prompt: (prepared.extraPromptPrefix ?? '') + j.goal,
            cwd: useBundle ? prepared.bundleDir : this.cwd,
            model: j.endpoint.model,
            ...(j.endpoint.effort ? { reasoningEffort: j.endpoint.effort } : {}),
            ...(useBundle
              ? { files: bundleFiles }
              : {
                  ...(prepared.files.length ? { files: prepared.files } : {}),
                  ...(prepared.gitDiff ? { gitDiff: prepared.gitDiff } : {}),
                }),
            ...(j.session ? { sessionId: j.session } : {}),
            waitMs: 0,
            timeoutMs: runTimeoutMs,
          }

          // R1-01: Establish submission fence IMMEDIATELY BEFORE writing gemini_run over stdin.
          c.submitted = true
          started?.()
          if (c.settled) return
          if (c.cancelled || signal?.aborted) {
            this.settle(c, {
              answer: '',
              fault: 'task',
              uncertain: false,
              reason: 'Gemini turn cancelled',
              ...(c.webUrl ? { webUrl: c.webUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              contextEvidence,
            })
            return
          }
          const { id: runRpcId, promise: runRpc } = this.rpcWithId('tools/call', {
            name: 'gemini_run',
            arguments: runArgs,
          })
          c.runRpcId = runRpcId

          const runResp = await runRpc
          this.clearPendingCancelTimer(c)

          const payload = parseToolPayload(runResp)
          if (c.settled) {
            // R1-09: If gemini_run accepted after pending-cancel timed out, still cancel the remote turn.
            if (
              c.cancelled &&
              payload.ok !== false &&
              typeof payload.sessionId === 'string' &&
              payload.sessionId
            ) {
              c.sessionId = payload.sessionId
              if (typeof payload.runId === 'string' && payload.runId) c.runId = payload.runId
              void this.requestCancel(c)
            }
            return
          }

          if (payload.ok === false) {
            if (typeof payload.sessionId === 'string' && payload.sessionId && !c.sessionId) {
              c.sessionId = payload.sessionId
            }
            if (typeof payload.runId === 'string' && payload.runId && !c.runId) {
              c.runId = payload.runId
            }
            if (
              typeof payload.conversationId === 'string' &&
              payload.conversationId &&
              !c.conversationId
            ) {
              c.conversationId = payload.conversationId
            }
            if (typeof payload.webUrl === 'string' && payload.webUrl && !c.webUrl) {
              c.webUrl = payload.webUrl
            }
            const hasRunEvidence = Boolean(payload.runId || payload.status)
            const hasAnyAcceptedCoords = Boolean(
              payload.sessionId || payload.runId || payload.conversationId || payload.status,
            )
            const rejectedBeforeRun =
              payload.code === 'tool-error' &&
              !hasAnyAcceptedCoords &&
              typeof payload.error === 'string' &&
              isPreDispatchError(payload.error)
            // activeRunId identifies the previous turn.
            const pendingStop = payload.code === 'pending-cloud-stop' && !hasRunEvidence
            if (rejectedBeforeRun || pendingStop) {
              this.settle(c, {
                ...prepareFailure(payload.error || 'Previous Gemini turn still pending cloud stop'),
                uncertain: false,
                contextEvidence,
              })
              return
            }
            if (
              payload.code === 'auth_expired' &&
              !payload._envelopeRpcError &&
              !payload._envelopeMalformed &&
              !hasAnyAcceptedCoords
            ) {
              this.settle(c, {
                answer: '',
                fault: 'auth',
                prepareFailed: true,
                uncertain: false,
                reason: payload.error || 'Gemini auth expired',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }
            if (
              (payload.code === 'capacity-full' || payload.code === 'session-busy') &&
              !payload._envelopeRpcError &&
              !payload._envelopeMalformed &&
              !hasRunEvidence
            ) {
              this.settle(c, {
                answer: '',
                fault: 'transport',
                localBackpressure: true,
                delay: 1500,
                uncertain: false,
                reason: payload.error || payload.code,
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }
            if (
              c.cancelled &&
              payload._envelopeRpcError === true &&
              payload._envelopeRpcCode === -32800
            ) {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: false,
                reason: payload.error || 'Gemini turn cancelled',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }
            if (
              (payload._envelopeRpcError === true && payload._envelopeRpcCode === -32602) ||
              (!payload._envelopeRpcError &&
                !payload._envelopeMalformed &&
                !payload._envelopeToolError &&
                (payload.code === 'invalid_arguments' || payload.code === 'invalid_input') &&
                !hasAnyAcceptedCoords)
            ) {
              this.settle(c, {
                answer: '',
                ...classifyGeminiError(payload),
                uncertain: false,
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }
            if (c.cancelled) {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: true,
                reason: payload.error || 'Gemini turn cancelled',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }
            this.settle(c, {
              answer: '',
              ...classifyGeminiError(payload),
              uncertain: true,
              ...(c.webUrl ? { webUrl: c.webUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              contextEvidence,
            })
            return
          }

          const sessionId = typeof payload.sessionId === 'string' ? payload.sessionId : ''
          const runId = typeof payload.runId === 'string' ? payload.runId : ''
          const conversationId =
            typeof payload.conversationId === 'string' ? payload.conversationId : undefined
          const webUrl = typeof payload.webUrl === 'string' ? payload.webUrl : undefined

          if (!sessionId || !runId) {
            if (sessionId && !c.sessionId) c.sessionId = sessionId
            if (conversationId && !c.conversationId) c.conversationId = conversationId
            if (webUrl && !c.webUrl) c.webUrl = webUrl
            this.settle(c, {
              answer: '',
              fault: 'transport',
              uncertain: true,
              reason: 'Gemini run response missing sessionId or runId',
              ...(c.webUrl ? { webUrl: c.webUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              contextEvidence,
            })
            return
          }

          c.accepted = true
          c.sessionId = sessionId
          c.runId = runId
          c.conversationId = conversationId
          c.webUrl = webUrl

          recordContextDelivery(contextEvidence, payload)

          const poll = async (waitMs: number) => {
            const snapshot = waitMs === 0
            const waitResp = await this.callTool('gemini_wait', {
              targets: [{ sessionId, runId }],
              mode: 'all',
              waitMs,
              includeOutput: true,
            }, snapshot)
            if (c.settled) return

            const waitPayload = parseToolPayload(waitResp)
            const items = Array.isArray(waitPayload.items) ? waitPayload.items : []
            const item = items.find((it: Frame) => it?.sessionId === sessionId && it.runId === runId)
            if (snapshot && (waitPayload.ok === false || !TERMINAL_STATUSES.has(item?.status))) return
            if (waitPayload.ok === false) {
              if (c.cancelPromise) {
                await c.cancelPromise
                if (c.settled) return
              }
              if (waitPayload.code === 'auth_expired') {
                this.settle(c, {
                  answer: '',
                  fault: 'auth',
                  uncertain: true,
                  reason: waitPayload.error || 'Gemini auth expired',
                  ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                  ...(bestSession(c) ? { session: bestSession(c) } : {}),
                  contextEvidence,
                })
                return
              }
              this.settle(c, {
                answer: '',
                ...classifyGeminiError(waitPayload),
                uncertain: true,
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }

            if (!item) {
              if (c.cancelPromise) {
                await c.cancelPromise
                if (c.settled) return
              }
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason: 'Gemini wait response missing matching sessionId/runId',
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                contextEvidence,
              })
              return
            }

            if (item.status === 'not-found') {
              if (c.cancelPromise) {
                await c.cancelPromise
                if (c.settled) return
              }
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason: 'Gemini run not found',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }

            if (typeof item.webUrl === 'string' && item.webUrl) {
              c.webUrl = item.webUrl
            }
            if (
              typeof item.conversationId === 'string' &&
              item.conversationId.startsWith('c_') &&
              item.conversationId !== c.conversationId
            ) {
              c.conversationId = item.conversationId
              emit({
                type: 'gemini.routed',
                sessionId,
                runId,
                conversationId: c.conversationId,
                webUrl: c.webUrl,
              })
            }

            emit({
              type: 'gemini.progress',
              sessionId,
              runId,
              status: item.status,
              phase: item.phase,
            })

            if (!TERMINAL_STATUSES.has(item.status)) {
              if (waitPayload.waitExpired === false) {
                await new Promise<void>((r) => {
                  const t = setTimeout(r, 50)
                  t.unref?.()
                })
              }
              return
            }

            // A published terminal result wins a same-tick cancel. An unconfirmed
            // stop can still be confirmed by an outstanding exact-pair cancellation.
            c.lookupTerminal = undefined
            const stopped = item.cloudStopped === true || c.cloudStoppedConfirmed
            if (
              !snapshot && !stopped && c.cancelPromise &&
              (item.status === 'cancelled' || item.status === 'timeout')
            ) return c.cancelPromise

            const itemWebUrl = c.webUrl || item.webUrl || webUrl
            const actual = item.actual as ActualAttribution | undefined

            if (item.status === 'completed') {
              let fullText: string
              if (item.truncated === true) {
                try {
                  fullText = readBoundedGeminiOutput(
                    item.outputPath,
                    join(this.dataDir, 'outputs'),
                  )
                } catch (e) {
                  this.settle(c, {
                    answer: '',
                    fault: 'task',
                    uncertain: true,
                    reason: 'Gemini full output unreadable: ' + err(e),
                    ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                    ...(bestSession(c) ? { session: bestSession(c) } : {}),
                    actual,
                    contextEvidence,
                  })
                  return
                }
              } else {
                fullText = typeof item.output === 'string' ? item.output : ''
              }

              recordContextDelivery(contextEvidence, item)
              const outcome: Outcome = {
                answer: fullText,
                uncertain: false,
                session: c.conversationId || item.conversationId || sessionId,
                model: j.endpoint.model,
                resumable: Boolean(c.conversationId || item.conversationId),
                actual,
                webUrl: itemWebUrl,
                contextEvidence,
              }
              this.settle(c, enforceGeminiContextEvidence(j, outcome))
              return
            }

            if (item.status === 'needs_input') {
              this.settle(c, {
                answer: '',
                fault: 'input',
                uncertain: false,
                reason:
                  (item.blockingCard?.summary || 'Gemini requires user input') +
                  (itemWebUrl ? ' (' + itemWebUrl + ')' : ''),
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                actual,
                contextEvidence,
              })
              return
            }

            if (item.status === 'cancelled') {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: !stopped,
                ...(stopped && !c.cancelled ? { stopReason: 'engine_interrupted' } : {}),
                reason: 'Gemini turn cancelled',
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }

            if (item.status === 'timeout' || item.status === 'stale') {
              const confirmedTimeout = item.status === 'timeout' && stopped
              this.settle(c, {
                answer: '',
                fault: confirmedTimeout ? 'task' : 'transport',
                uncertain: !confirmedTimeout,
                ...(confirmedTimeout && !c.cancelled ? { stopReason: 'engine_interrupted' } : {}),
                reason:
                  item.error ||
                  (item.status === 'stale' ? 'Gemini turn became stale' : 'Gemini turn timed out'),
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                contextEvidence,
              })
              return
            }

            if (item.errorCode === 'auth_expired') {
              this.settle(c, {
                answer: '',
                fault: 'auth',
                uncertain: true,
                reason: item.error || 'Gemini auth expired',
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                actual,
                contextEvidence,
              })
              return
            }
            if (item.errorCode === 'empty_response') {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: true,
                reason: item.error || 'Gemini completed without returning any text',
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(bestSession(c) ? { session: bestSession(c) } : {}),
                actual,
                contextEvidence,
              })
              return
            }
            this.settle(c, {
              answer: '',
              ...classifyGeminiError(item),
              uncertain: true,
              ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              actual,
              contextEvidence,
            })
            return
          }
          c.lookupTerminal = () => poll(0)
          emit({
            type: 'gemini.routed',
            sessionId,
            runId,
            conversationId,
            webUrl,
          })

          const deadline = Date.now() + runTimeoutMs
          while (!c.settled && !this.dead) {
            if (c.cancelled || signal?.aborted) {
              await this.requestCancel(c)
              return
            }
            const remainingMs = deadline - Date.now()
            if (remainingMs <= 0) {
              await this.requestCancel(c, 'Gemini turn timed out', 'transport')
              return
            }

            await poll(Math.min(25000, Math.max(1000, remainingMs)))
          }
        } catch (e) {
          if (c.settled) return
          if (!c.submitted) {
            this.settle(c, prepareFailure(e))
          } else {
            this.settle(c, {
              answer: '',
              fault: 'transport',
              uncertain: true,
              reason: err(e),
              ...(c.webUrl ? { webUrl: c.webUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              contextEvidence,
            })
          }
        }
      })()
    })
  }

  private frame(x: Frame) {
    if (x.id !== undefined && !x.method) {
      const pending = this.pendingRpc.get(x.id)
      if (pending) {
        this.pendingRpc.delete(x.id)
        pending.resolve(x)
      }
      return
    }
    if (x.id !== undefined && x.method) {
      if (x.method === 'ping') {
        try {
          this.send({ jsonrpc: '2.0', id: x.id, result: {} })
        } catch {}
      } else {
        try {
          this.send({
            jsonrpc: '2.0',
            id: x.id,
            error: { code: -32601, message: 'Method not found' },
          })
        } catch {}
      }
    }
  }

  private async read() {
    try {
      for await (const line of createInterface({ input: this.p.stdout, crlfDelay: Infinity })) {
        if (Buffer.byteLength(line) > MAX_FRAME_BYTES) {
          const id = extractTopLevelJsonRpcId(line)
          if (id !== undefined) {
            const pending = this.pendingRpc.get(id)
            if (pending) {
              this.pendingRpc.delete(id)
              pending.reject(Error('Oversized Gemini MCP frame'))
              continue
            }
          }
          throw Error('Oversized Gemini MCP frame')
        }
        if (line.trim()) this.frame(JSON.parse(line))
      }
    } catch {}
    this.dead = true
    this.fatal('Gemini MCP protocol closed')
    const closedErr = Error('Gemini MCP protocol closed')
    for (const [id, pending] of this.pendingRpc) {
      this.pendingRpc.delete(id)
      pending.reject(closedErr)
    }
    for (const c of [...this.calls.values()]) {
      this.settle(
        c,
        !c.submitted
          ? prepareFailure('Gemini MCP closed before submission')
          : {
              answer: '',
              fault: 'host_lost',
              uncertain: true,
              reason: 'Gemini MCP protocol closed',
              ...(c.webUrl ? { webUrl: c.webUrl } : {}),
              ...(bestSession(c) ? { session: bestSession(c) } : {}),
              ...(c.contextEvidence ? { contextEvidence: c.contextEvidence } : {}),
            },
      )
    }
  }
}
