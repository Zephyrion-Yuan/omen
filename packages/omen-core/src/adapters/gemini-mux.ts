import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { createInterface } from 'node:readline'
import { join } from 'node:path'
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
    return { ok: false, error: 'Malformed MCP tool payload JSON' }
  }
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
  cancelled: boolean
  cloudStoppedConfirmed: boolean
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

  private rpc(method: string, params: Frame): Promise<Frame> {
    if (this.dead) return Promise.reject(Error('Gemini MCP protocol closed'))
    const id = ++this.sequence
    return new Promise<Frame>((resolve, reject) => {
      this.pendingRpc.set(id, { resolve, reject })
      try {
        this.send({ jsonrpc: '2.0', id, method, params })
      } catch (e) {
        this.pendingRpc.delete(id)
        reject(e instanceof Error ? e : Error(String(e)))
      }
    })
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

  private settle(c: Call, outcome: Outcome) {
    if (c.settled) return
    c.settled = true
    this.calls.delete(c.j.attempt)
    c.cleanupAbort?.()
    c.cleanupAbort = undefined
    c.resolve(outcome)
  }

  private requestCancel(c: Call): Promise<void> {
    if (c.cancelPromise) return c.cancelPromise
    const sid = c.sessionId
    c.cancelPromise = (async () => {
      if (sid && !this.dead) {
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
      }
      this.settle(c, {
        answer: '',
        fault: 'task',
        uncertain: !c.cloudStoppedConfirmed,
        reason: 'Gemini turn cancelled',
        ...(c.webUrl ? { webUrl: c.webUrl } : {}),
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

    let prepared: PreparedGeminiContext
    try {
      prepared = prepareGeminiContext({
        cwd: this.cwd,
        context: j.context,
        role: j.role,
        expectedWriter: j.expectedWriter
          ? {
              digest: j.expectedWriter.digest,
              base:
                j.expectedWriter.workspace.kind === 'git'
                  ? j.expectedWriter.workspace.base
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
        cancelled: false,
        cloudStoppedConfirmed: false,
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

          const runArgs: Record<string, any> = {
            prompt: j.goal,
            cwd: this.cwd,
            model: j.endpoint.model,
            ...(j.endpoint.effort ? { reasoningEffort: j.endpoint.effort } : {}),
            ...(prepared.files.length ? { files: prepared.files } : {}),
            ...(prepared.gitDiff ? { gitDiff: prepared.gitDiff } : {}),
            ...(j.session ? { sessionId: j.session } : {}),
            waitMs: 0,
            timeoutMs: j.timeout,
          }

          const runRpc = this.rpc('tools/call', {
            name: 'gemini_run',
            arguments: runArgs,
          })
          c.submitted = true
          started?.()

          const runResp = await runRpc
          if (c.settled) return

          const payload = parseToolPayload(runResp)
          if (payload.ok === false) {
            if (payload.code === 'auth_expired') {
              this.settle(c, {
                answer: '',
                fault: 'auth',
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
            this.settle(c, {
              answer: '',
              ...classify((payload.error || payload) as any),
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
              contextEvidence,
            })
            return
          }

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

          const deadline = Date.now() + Math.max(1000, j.timeout)
          while (!c.settled && !this.dead) {
            if (c.cancelled || signal?.aborted) {
              await this.requestCancel(c)
              return
            }
            const remainingMs = deadline - Date.now()
            if (remainingMs <= 0) {
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason: 'Gemini turn timed out',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                contextEvidence,
              })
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
              if (waitPayload.code === 'auth_expired') {
                this.settle(c, {
                  answer: '',
                  fault: 'auth',
                  reason: waitPayload.error || 'Gemini auth expired',
                  ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                  contextEvidence,
                })
                return
              }
              this.settle(c, {
                answer: '',
                ...classify((waitPayload.error || waitPayload) as any),
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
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
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason: 'Gemini run not found',
                ...(c.webUrl ? { webUrl: c.webUrl } : {}),
                contextEvidence,
              })
              return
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

            const itemWebUrl = item.webUrl || webUrl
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
                    reason: 'Gemini full output unreadable: ' + err(e),
                    webUrl: itemWebUrl,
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
              contextEvidence.truncated = false

              this.settle(c, {
                answer: fullText,
                session: item.conversationId || sessionId,
                model: j.endpoint.model,
                resumable: Boolean(item.conversationId),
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
                  (item.webUrl ? ' (' + item.webUrl + ')' : ''),
                webUrl: itemWebUrl,
                actual,
                contextEvidence,
              })
              return
            }

            if (item.status === 'cancelled') {
              if (c.cancelPromise) {
                await c.cancelPromise
                if (c.settled) return
              }
              this.settle(c, {
                answer: '',
                fault: 'task',
                uncertain: !c.cloudStoppedConfirmed,
                reason: 'Gemini turn cancelled',
                webUrl: itemWebUrl,
                contextEvidence,
              })
              return
            }

            if (item.status === 'timeout') {
              this.settle(c, {
                answer: '',
                fault: 'transport',
                uncertain: true,
                reason: item.error || 'Gemini turn timed out',
                webUrl: itemWebUrl,
                contextEvidence,
              })
              return
            }

            if (item.errorCode === 'auth_expired') {
              this.settle(c, {
                answer: '',
                fault: 'auth',
                reason: item.error || 'Gemini auth expired',
                webUrl: itemWebUrl,
                actual,
                contextEvidence,
              })
              return
            }
            if (item.errorCode === 'empty_response') {
              this.settle(c, {
                answer: '',
                fault: 'task',
                reason: item.error || 'Gemini completed without returning any text',
                webUrl: itemWebUrl,
                actual,
                contextEvidence,
              })
              return
            }
            this.settle(c, {
              answer: '',
              ...classify((item.error || item.errorCode || item) as any),
              webUrl: itemWebUrl,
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
              ...(c.contextEvidence ? { contextEvidence: c.contextEvidence } : {}),
            },
      )
    }
  }
}
