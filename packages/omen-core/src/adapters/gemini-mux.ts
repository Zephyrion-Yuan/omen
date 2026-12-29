import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { rmSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { dirname, join } from 'node:path'
import type { ActualAttribution, ContextEvidence, Job, Outcome } from '../types.js'
import { check, err, prepareFailure } from '../paths.js'
import { VERSION } from '../version.js'
import {
  prepareGeminiContext,
  readBoundedGeminiOutput,
  type PreparedGeminiContext,
} from '../gemini-context.js'
import { classify } from './engines.js'

type Frame = Record<string, any>
type Emit = (f: Frame) => void

const MAX_FRAME_BYTES = 4 * 1024 * 1024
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

export function parseToolPayload(resp: any): Record<string, any> {
  if (!resp || typeof resp !== 'object') {
    return { ok: false, error: 'Malformed MCP response' }
  }
  if (resp.error !== undefined && resp.error !== null) {
    const e = resp.error
    const message =
      typeof e === 'string'
        ? e
        : typeof e === 'object' && typeof e.message === 'string' && e.message
          ? e.message
          : typeof e === 'object' && e.code !== undefined
            ? `MCP RPC error ${String(e.code)}`
            : 'MCP JSON-RPC error'
    return { ok: false, error: message }
  }
  const content = resp.result?.content
  if (!Array.isArray(content) || content.length === 0 || typeof content[0]?.text !== 'string') {
    return { ok: false, error: 'Missing MCP tool payload text' }
  }
  try {
    const parsed = JSON.parse(content[0].text)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      if (resp.result?.isError === true) {
        return { ok: false, error: content[0].text.trim().slice(0, 400) || 'MCP tool error' }
      }
      return { ok: false, error: 'Malformed MCP tool payload JSON' }
    }
    if (resp.result?.isError === true && parsed.ok !== false) {
      return {
        ...parsed,
        ok: false,
        error: typeof parsed.error === 'string' && parsed.error ? parsed.error : 'MCP tool error',
      }
    }
    return parsed
  } catch {
    if (resp.result?.isError === true) {
      return { ok: false, error: content[0].text.trim().slice(0, 400) || 'MCP tool error' }
    }
    return { ok: false, error: 'Malformed MCP tool payload JSON' }
  }
}

export function classifyGeminiError(obj: any): Pick<Outcome, 'fault' | 'reason' | 'delay'> {
  const isObj = Boolean(obj && typeof obj === 'object')
  const nested = isObj && obj.error && typeof obj.error === 'object' ? obj.error : undefined
  const message =
    typeof obj === 'string'
      ? obj
      : typeof obj?.error === 'string' && obj.error
        ? obj.error
        : typeof obj?.message === 'string' && obj.message
          ? obj.message
          : typeof nested?.message === 'string' && nested.message
            ? nested.message
            : ''
  const code = isObj
    ? (obj.errorCode ?? obj.code ?? nested?.errorCode ?? nested?.code)
    : undefined
  const statusRaw = isObj
    ? (obj.httpStatus ?? obj.status ?? obj.statusCode ?? nested?.httpStatus ?? nested?.status)
    : undefined
  const status =
    typeof statusRaw === 'number' ||
    (typeof statusRaw === 'string' && /^\d+$/.test(statusRaw.trim()))
      ? Number(statusRaw)
      : NaN
  const retryAfter = isObj ? (obj.retryAfter ?? nested?.retryAfter) : undefined
  const retryAfterMs = isObj ? (obj.retryAfterMs ?? nested?.retryAfterMs) : undefined
  const delayNum = Number(
    retryAfterMs ??
      (retryAfter !== undefined
        ? Number.isFinite(Number(retryAfter))
          ? Number(retryAfter) * 1000
          : Date.parse(String(retryAfter)) - Date.now()
        : NaN),
  )
  const delay = Number.isFinite(delayNum) && delayNum > 0 ? delayNum : undefined
  const reason = String(message || code || 'Unknown Gemini error').slice(0, 400)
  const combined = [code, message]
    .filter((v) => v !== undefined && v !== null && String(v) !== '')
    .join(' ')

  if (
    status === 429 ||
    /\bHTTP\s*429\b|\bRESOURCE_EXHAUSTED\b|rate[\s_-]?limit/i.test(combined)
  ) {
    return { fault: 'limit', reason, ...(delay ? { delay } : {}) }
  }
  if (
    status === 502 ||
    status === 503 ||
    status === 504 ||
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
    status: Number.isFinite(status) ? status : undefined,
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
  cleanupAbort?: () => void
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
        rmSync(dir, { recursive: true, force: true })
      } catch {}
    }
    c.resolve(outcome)
  }

  private sendCancelRpc(c: Call): Promise<void> {
    const sid = c.sessionId
    if (!sid || this.dead) return Promise.resolve()
    return (async () => {
      let timer: NodeJS.Timeout | undefined
      try {
        const rpcPromise = this.rpc('tools/call', {
          name: 'gemini_cancel',
          arguments: { sessionIds: [sid] },
        })
        rpcPromise.catch(() => {})
        const resp = await Promise.race([
          rpcPromise,
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(Error('Gemini cancel timed out')), CANCEL_TIMEOUT_MS)
            timer.unref?.()
          }),
        ])
        const payload = parseToolPayload(resp)
        if (payload.ok !== false && Array.isArray(payload.items)) {
          const item =
            payload.items.find((it: any) => it?.sessionId === sid) ?? payload.items[0]
          if (item?.cloudStopped === true) {
            c.cloudStoppedConfirmed = true
          }
          if (typeof item?.webUrl === 'string' && item.webUrl && !c.webUrl) {
            c.webUrl = item.webUrl
          }
        }
      } catch {
        // Leave c.cloudStoppedConfirmed = false so outcome is marked uncertain: true.
      } finally {
        if (timer) clearTimeout(timer)
      }
    })()
  }

  private requestCancel(
    c: Call,
    reason = 'Gemini turn cancelled',
    fault: Outcome['fault'] = 'task',
    forceUncertain = false,
  ): Promise<void> {
    if (c.cancelPromise) return c.cancelPromise
    c.cancelPromise = (async () => {
      await this.sendCancelRpc(c)
      this.settle(c, {
        answer: '',
        fault,
        uncertain: forceUncertain ? true : !c.cloudStoppedConfirmed,
        reason,
        ...(c.webUrl ? { webUrl: c.webUrl } : {}),
        ...(c.conversationId ? { session: c.conversationId } : {}),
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
          ...(c.conversationId ? { session: c.conversationId } : {}),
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
      try {
        rmSync(attemptBundleDir, { recursive: true, force: true })
      } catch {}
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
            prompt: j.goal,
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
            if (payload.code === 'auth_expired') {
              this.settle(c, {
                answer: '',
                fault: 'auth',
                uncertain: false,
                reason: payload.error || 'Gemini auth expired',
                contextEvidence,
              })
              return
            }
            if (payload.code === 'capacity-full' || payload.code === 'session-busy') {
              this.settle(c, {
                answer: '',
                fault: 'transport',
                localBackpressure: true,
                delay: 1500,
                uncertain: false,
                reason: payload.error || payload.code,
                contextEvidence,
              })
              return
            }
            if (c.cancelled) {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: false,
                reason: payload.error || 'Gemini turn cancelled',
                contextEvidence,
              })
              return
            }
            this.settle(c, {
              answer: '',
              ...classifyGeminiError(payload),
              uncertain: false,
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
            this.settle(c, {
              answer: '',
              fault: 'transport',
              uncertain: true,
              reason: 'Gemini run response missing sessionId or runId',
              ...(webUrl ? { webUrl } : {}),
              ...(conversationId ? { session: conversationId } : {}),
              contextEvidence,
            })
            return
          }

          c.accepted = true
          c.sessionId = sessionId
          c.runId = runId
          c.conversationId = conversationId
          c.webUrl = webUrl

          const resolvedCtx = payload.resolved?.context
          if (typeof resolvedCtx?.inlineEncodedBytes === 'number') {
            contextEvidence.inlineEncodedBytes = resolvedCtx.inlineEncodedBytes
          }
          if (typeof resolvedCtx?.uploadedFiles === 'number') {
            contextEvidence.uploadedFiles = resolvedCtx.uploadedFiles
          }
          if (
            resolvedCtx &&
            typeof resolvedCtx === 'object' &&
            (bundleFiles.length > 0 || resolvedCtx.truncated === true) &&
            resolvedCtx.truncated === true
          ) {
            contextEvidence.truncated = true
          }

          emit({
            type: 'gemini.routed',
            sessionId,
            runId,
            conversationId,
            webUrl,
          })

          if (c.cancelled || signal?.aborted) {
            await this.requestCancel(c)
            return
          }

          const deadline = Date.now() + runTimeoutMs
          while (!c.settled && !this.dead) {
            if (c.cancelled || signal?.aborted) {
              await this.requestCancel(c)
              return
            }
            const remainingMs = deadline - Date.now()
            if (remainingMs <= 0) {
              await this.requestCancel(c, 'Gemini turn timed out', 'transport', true)
              return
            }

            const waitResp = await this.rpc('tools/call', {
              name: 'gemini_wait',
              arguments: {
                targets: [{ sessionId, runId }],
                mode: 'all',
                waitMs: Math.min(25000, Math.max(1000, remainingMs)),
                includeOutput: true,
              },
            })
            if (c.settled) return

            const waitPayload = parseToolPayload(waitResp)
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
                  ...(c.conversationId ? { session: c.conversationId } : {}),
                  contextEvidence,
                })
                return
              }
              this.settle(c, {
                answer: '',
                ...classifyGeminiError(waitPayload),
                uncertain: true,
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                ...(c.conversationId ? { session: c.conversationId } : {}),
                contextEvidence,
              })
              return
            }

            const items = Array.isArray(waitPayload.items) ? waitPayload.items : []
            const item =
              items.find(
                (it: any) => it?.sessionId === sessionId && (!it.runId || it.runId === runId),
              ) ?? items[0]

            if (!item || item.status === 'not-found') {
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
                ...(c.conversationId ? { session: c.conversationId } : {}),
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
              continue
            }

            if (c.cancelPromise) {
              await c.cancelPromise
              if (c.settled) return
            }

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
                    ...(c.conversationId ? { session: c.conversationId } : {}),
                    actual,
                    contextEvidence,
                  })
                  return
                }
              } else {
                fullText = typeof item.output === 'string' ? item.output : ''
              }

              const itemCtx = item.context ?? item.resolved?.context
              if (typeof itemCtx?.inlineEncodedBytes === 'number') {
                contextEvidence.inlineEncodedBytes = itemCtx.inlineEncodedBytes
              }
              if (typeof itemCtx?.uploadedFiles === 'number') {
                contextEvidence.uploadedFiles = itemCtx.uploadedFiles
              }
              contextEvidence.truncated = Boolean(
                contextEvidence.truncated || resolvedCtx?.truncated || itemCtx?.truncated,
              )

              this.settle(c, {
                answer: fullText,
                session: c.conversationId || item.conversationId || sessionId,
                model: j.endpoint.model,
                resumable: Boolean(c.conversationId || item.conversationId),
                actual,
                webUrl: itemWebUrl,
                contextEvidence,
              })
              return
            }

            if (item.status === 'needs_input') {
              this.settle(c, {
                answer: '',
                fault: 'input',
                reason:
                  (item.blockingCard?.summary || 'Gemini requires user input') +
                  (itemWebUrl ? ' (' + itemWebUrl + ')' : ''),
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(c.conversationId ? { session: c.conversationId } : {}),
                actual,
                contextEvidence,
              })
              return
            }

            if (item.status === 'cancelled') {
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: !c.cloudStoppedConfirmed,
                reason: 'Gemini turn cancelled',
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(c.conversationId ? { session: c.conversationId } : {}),
                contextEvidence,
              })
              return
            }

            if (item.status === 'timeout' || item.status === 'stale') {
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason:
                  item.error ||
                  (item.status === 'stale' ? 'Gemini turn became stale' : 'Gemini turn timed out'),
                ...(itemWebUrl ? { webUrl: itemWebUrl } : {}),
                ...(c.conversationId ? { session: c.conversationId } : {}),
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
                ...(c.conversationId ? { session: c.conversationId } : {}),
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
                ...(c.conversationId ? { session: c.conversationId } : {}),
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
              ...(c.conversationId ? { session: c.conversationId } : {}),
              actual,
              contextEvidence,
            })
            return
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
              ...(c.conversationId ? { session: c.conversationId } : {}),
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
        check(Buffer.byteLength(line) <= MAX_FRAME_BYTES, 'Oversized Gemini MCP frame')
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
              ...(c.conversationId ? { session: c.conversationId } : {}),
              ...(c.contextEvidence ? { contextEvidence: c.contextEvidence } : {}),
            },
      )
    }
  }
}
