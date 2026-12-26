import { securityFingerprint } from '../fingerprints.js'
import type { Endpoint, Job, Outcome, Fault } from '../types.js'
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { CodexMux } from './codex-mux.js'
import { OpenCodeMux } from './opencode-mux.js'
import { nativeRules, directoryScopes, agyPolicy } from '../policy.js'
import { check, prepareFailure } from '../paths.js'

type Event = Record<string, any>
type Emit = (e: Event) => void
export function classify(error: Event): Pick<Outcome, 'fault' | 'reason' | 'delay'> {
  const e = error?.error || error || {}
  const status = Number(
    e.httpStatus ?? e.statusCode ?? e.data?.statusCode ?? e.status ?? e.data?.status,
  )
  const info = e.codexErrorInfo ?? e.data?.codexErrorInfo
  const code = [
    e.type,
    e.reason,
    e.code,
    typeof info === 'object' ? Object.keys(info ?? {}).join(' ') : info,
  ]
    .filter(Boolean)
    .join(' ')
    .toLowerCase()
  const reason = String(
    typeof e === 'string' ? e : e.message || e.data?.message || code || 'Unknown engine error',
  ).slice(0, 400)
  const match = (re: RegExp) => re.test(code + ' ' + reason.toLowerCase())
  let fault: Fault = 'unknown'
  if (
    match(
      /\bpolicy[._ -](denied|blocked)|permission[._-](rejected|denied|required)|permission (rejected|required)|permission check failed|safety|refusal/,
    )
  )
    fault = 'policy'
  else if (match(/context.window|contextwindow|context_length/)) fault = 'context'
  else if (
    status === 401 ||
    match(
      /unauthorized|invalid_api_key|provider\.auth|sign-in expired|authentication (?:required|failed or timed out)/,
    )
  )
    fault = 'auth'
  else if (match(/credit_balance_exhausted|spend.limit|billing/)) fault = 'billing'
  else if (match(/usagelimitexceeded|quota_exhausted|insufficient_quota|quota exhausted/))
    fault = 'quota'
  else if (status === 429 || match(/rate.limit|resource_exhausted|too many requests/))
    fault = 'limit'
  else if (status === 503 || match(/overloaded|\bservice unavailable\b|\bhttp(?: status)? 503\b/))
    fault = 'overload'
  else if (
    status === 500 ||
    status === 502 ||
    status === 504 ||
    (status >= 520 && status <= 524) ||
    match(
      /econnreset|timedout|connectionfailed|\b(?:econnrefused|etimedout|enotfound|ehostunreach|enetunreach|epipe|bad gateway|gateway timeout|socket hang up|fetch failed|local provider bridge unavailable)\b|\bhttp(?: status)? (?:500|502|504|52[0-4])\b|(?:eligibility check|checking eligibility|connect(?:ion)?|transport|network|(?:get|post) ["']?https?:\/\/|request failed|stream closed)[\s\S]*\beof\b/,
    )
  )
    fault = 'transport'
  const headers = e.headers ?? e.responseHeaders ?? e.data?.responseHeaders
  const raw = e.retryAfter ?? headers?.['retry-after'] ?? headers?.['Retry-After']
  const delay = Number(
    e.retryAfterMs ?? (isFinite(Number(raw)) ? Number(raw) * 1000 : Date.parse(raw) - Date.now()),
  )
  return { fault, reason, delay: Number.isFinite(delay) && delay > 0 ? delay : undefined }
}
export function rejection(error: any): boolean {
  if (!error) return false
  const kinds = [error.type, error.code].filter(Boolean).map(String)
  if (kinds.some((k) => /^(?:EACCES|EPERM|EROFS)$/i.test(k))) return false
  if (
    kinds.some((k) =>
      /^(?:(?:permission|policy)[_.-](?:denied|rejected|blocked|required)|approval[_.-]required|soft[_.-]denied)$/i.test(
        k,
      ),
    )
  )
    return true
  const msg = String(error.message ?? error).trim()
  if (
    /^(?:permission denied by (?:policy|settings)|permission rejected|tool (?:call )?denied by policy|approval required|soft[ _.-]denied\b|permission check failed for\b)/i.test(
      msg,
    )
  )
    return true
  if (
    kinds.some((k) => k === 'TOOL_ERROR') &&
    /(?:permission check failed|matches user-configured deny rule|user denied permission)/i.test(msg)
  )
    return true
  return false
}
export function serverRequest(method: string): { code: number; fault: Outcome['fault'] } {
  switch (method) {
    case 'item/commandExecution/requestApproval':
    case 'item/fileChange/requestApproval':
    case 'item/permissions/requestApproval':
    case 'applyPatchApproval':
    case 'execCommandApproval':
      return { code: -32001, fault: 'policy' }
    case 'item/tool/requestUserInput':
    case 'mcpServer/elicitation/request':
      return { code: -32002, fault: 'input' }
    case 'item/tool/call':
      return { code: -32601, fault: 'unsupported_tool' }
    case 'account/chatgptAuthTokens/refresh':
      return { code: -32003, fault: 'auth' }
    default:
      return { code: -32601, fault: 'unsupported_protocol' }
  }
}
export function usageDelta(before: Event, next: Event) {
  return Object.fromEntries(
    Object.entries(next)
      .filter(([, n]) => Number.isSafeInteger(n))
      .map(([k, n]) => [k, Math.max(0, n - (before[k] || 0))]),
  )
}
async function* frames(p: ChildProcessWithoutNullStreams) {
  const lines = createInterface({ input: p.stdout, crlfDelay: Infinity })
  for await (const line of lines) {
    if (Buffer.byteLength(line) > 4 * 1024 * 1024) throw Error('Oversized protocol record')
    if (line.trim()) yield JSON.parse(line) as Event
  }
}
const send = (p: ChildProcessWithoutNullStreams, v: unknown) =>
  p.stdin.write(JSON.stringify(v) + '\n')
export function codex(p: ChildProcessWithoutNullStreams, j: Job, emit: Emit) {
  return new CodexMux(p).run(j, emit)
}
export async function agy(p: ChildProcessWithoutNullStreams, j: Job, emit: Emit): Promise<Outcome> {
  send(p, { event: 'user', message: { content: j.goal } })
  let deniedOps = 0
  const textByStep = new Map<number, string>()
  for await (const x of frames(p)) {
    emit(x)
    const step = x.step_update
    if (step) {
      if (rejection(step.tool_info?.error)) deniedOps++
      if (
        typeof step.text_delta === 'string' &&
        step.text_delta.length &&
        typeof step.step_index === 'number'
      ) {
        textByStep.set(step.step_index, (textByStep.get(step.step_index) ?? '') + step.text_delta)
      }
    }
    if (x.event === 'result') {
      const r = x.result
      const deniedActions = Array.isArray(r.denied_actions) ? r.denied_actions.length : 0
      if (deniedActions > 0 && deniedOps === 0) deniedOps += deniedActions
      else if (deniedActions > deniedOps) deniedOps = deniedActions
      const rawResponse = typeof r.response === 'string' ? r.response : ''
      // Only strip intermediate narration when we can prove rawResponse equals the exact
      // concatenation of observed text steps and ends with the final step. Never truncate!
      const ordered = [...textByStep.entries()]
        .sort((a, b) => a[0] - b[0])
        .map(([, txt]) => txt)
      const finalTurn = ordered.length > 1 ? ordered[ordered.length - 1].trim() : ''
      const boundaryVerified =
        Boolean(finalTurn) &&
        rawResponse.length > finalTurn.length &&
        rawResponse.trimEnd().endsWith(finalTurn) &&
        rawResponse.replace(/\s+/g, '') === ordered.join('').replace(/\s+/g, '')
      const answer = boundaryVerified ? finalTurn : rawResponse
      const transcript = boundaryVerified ? rawResponse : undefined
      const out: Outcome = {
        session: r.conversation_id,
        answer,
        ...(transcript ? { transcript } : {}),
        ...(deniedOps > 0 ? { deniedOps } : {}),
        usage: usageDelta(j.previousUsage || {}, r.usage || {}),
        usageCumulative: r.usage,
      }
      if (deniedOps > 0)
        return {
          ...out,
          fault: 'policy',
          reason: 'Agy denied ' + deniedOps + ' tool action(s)',
        }
      if (j.session && out.session !== j.session)
        return { ...out, fault: 'policy', reason: 'Conversation mismatch' }
      return r.status === 'SUCCESS' ? out : { ...out, ...classify(r.error || r) }
    }
  }
  throw Error('Agy ended before result')
}
export const rules = nativeRules
export async function openCode(
  j: Job,
  emit: Emit,
  base: string,
  password: string,
  cwd = '/work',
  shared?: OpenCodeMux,
  signal?: AbortSignal,
): Promise<Outcome> {
  const headers = {
    authorization: 'Basic ' + Buffer.from('opencode:' + password).toString('base64'),
    'content-type': 'application/json',
  }
  class ProviderRejection extends Error {
    constructor(
      readonly status: number,
      readonly retryAfter: string | null,
    ) {
      super('OpenCode request rejected')
    }
  }
  async function api(route: string, body?: unknown) {
    const resp = await fetch(base + '/api/' + route, {
      headers,
      method: body === undefined ? 'GET' : 'POST',
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(15000),
      redirect: 'error',
    })
    if ((resp.status === 429 || resp.status === 503) && route.endsWith('/prompt')) {
      await resp.body?.cancel()
      throw new ProviderRejection(resp.status, resp.headers.get('retry-after'))
    }
    const out: any = await resp.json()
    check(resp.ok, 'OpenCode API ' + resp.status + ' ' + route)
    return out.data ?? out
  }
  const e = j.endpoint
  const model = { providerID: e.provider, id: e.model, variant: e.effort }
  const permissions = rules(j.workspace.writer, directoryScopes(j))
  const sid =
    j.session || (await api('session', { location: { directory: cwd }, model, permissions })).id
  check(sid, 'Missing session')
  const path = 'session/' + encodeURIComponent(sid)
  const cur = await api(path)
  check(
    cur.location?.directory === cwd &&
      cur.model?.providerID === e.provider &&
      cur.model?.id === e.model &&
      (!e.effort || cur.model.variant === e.effort),
    'OpenCode session mismatch',
  )
  const tail = cur.permissions?.slice(-permissions.length)
  check(
    tail && permissions.every((r, i) => Object.entries(r).every(([k, v]) => tail[i]?.[k] === v)),
    'OpenCode permission mismatch',
  )
  const prior = new Set((await api(path + '/message')).map((m: Event) => m.id))
  const mux = shared ?? new OpenCodeMux(base, headers)
  const cancel = () => mux.cancel(j.attempt)
  let fault: ReturnType<typeof classify> | undefined,
    deniedOps = 0,
    disconnected = false,
    interrupted = false
  try {
    let resolve!: () => void
    const terminal = new Promise<void>((r) => (resolve = r))
    await mux.subscribe(j.attempt, sid, (x) => {
      if (x.type === 'omen.stream.closed') {
        disconnected = true
        resolve()
        return
      }
      const d = x.data ?? x.properties ?? {}
      emit(x)
      if (x.type === 'permission.rejected' || x.type === 'session.permission.rejected') {
        deniedOps++
        cancel()
        resolve()
      }
      if (
        x.type === 'session.tool.failed' &&
        [d.error, d.part?.state?.error, d.tool?.error, d].some(rejection)
      )
        deniedOps++
      if (x.type === 'session.execution.failed') {
        fault = classify(d.error || d)
        resolve()
      }
      if (x.type === 'session.execution.interrupted') {
        interrupted = true
        resolve()
      }
      if (x.type === 'session.execution.succeeded') resolve()
      if (x.type === 'permission.asked' || x.type === 'session.permission.asked') {
        deniedOps++
        cancel()
        resolve()
      }
    })
    if (signal?.aborted) return { answer: '', fault: 'task', reason: 'Cancelled before prompt' }
    signal?.addEventListener('abort', cancel, { once: true })
    try {
      await api(path + '/prompt', { text: j.goal })
    } catch (e) {
      if (e instanceof ProviderRejection) return { answer: '', ...classify(e) }
      throw e
    }
    await terminal
    if (deniedOps > 0) return { answer: '', deniedOps, fault: 'policy' }
    if (interrupted) return { answer: '', fault: 'task', reason: 'OpenCode session interrupted' }
    if (shared && disconnected && !fault)
      return {
        answer: '',
        fault: 'host_lost',
        uncertain: j.workspace.writer,
        reason: 'Lost OpenCode stream',
      }
    const msgs = await api(path + '/message')
    const toolDenied = msgs.some(
      (m: Event) =>
        !prior.has(m.id) &&
        m.type === 'assistant' &&
        m.content?.some((p: Event) => p.type === 'tool' && rejection(p.state?.error ?? p.error)),
    )
    if (toolDenied)
      return { answer: '', deniedOps: Math.max(deniedOps, 1), fault: 'policy', reason: 'OpenCode tool permission rejected' }
    const failed = msgs.find((m: Event) => !prior.has(m.id) && m.type === 'idle' && m.error)
    if (failed) return { answer: '', ...classify(failed.error) }
    if (fault) return { answer: '', ...fault }
    const reply = msgs.find(
      (m: Event) => !prior.has(m.id) && m.type === 'assistant' && m.finish === 'stop',
    )
    if (!reply) {
      // Native events are volatile. Inspect the durable log once before marking the result uncertain.
      try {
        const log = await fetch(
          base + '/api/experimental/session/' + encodeURIComponent(sid) + '/log?follow=false',
          { headers, signal: AbortSignal.timeout(5000), redirect: 'error' },
        )
        if (log.ok) {
          const events = (await log.text())
            .split('\n')
            .filter((s) => s.startsWith('data:'))
            .map((s) => JSON.parse(s.slice(5)))
          const last = events.findLast(
            (x) =>
              x.type?.startsWith('session.execution.') ||
              x.event?.type?.startsWith('session.execution.'),
          )
          const ev = last?.event ?? last
          if (!j.session && ev?.type === 'session.execution.interrupted')
            return { answer: '', fault: 'task', reason: 'OpenCode session interrupted' }
          if (!j.session && ev?.type === 'session.execution.failed')
            return { answer: '', ...classify(ev.data?.error || ev.data || {}) }
        }
      } catch {}
      return {
        answer: '',
        uncertain: true,
        fault: 'transport',
        reason: 'Missing completed OpenCode message',
      }
    }
    check(
      reply.model?.id === e.model && reply.model?.providerID === e.provider,
      'OpenCode model changed',
    )
    return {
      session: sid,
      model: e.model,
      measuredMicroUsd:
        typeof reply.cost === 'number' && reply.cost > 0 ? Math.round(reply.cost * 1e6) : undefined,
      usage: reply.tokens
        ? {
            input_tokens: reply.tokens.input,
            output_tokens: reply.tokens.output,
            cache_read_tokens: reply.tokens.cache?.read ?? 0,
            thinking_tokens: reply.tokens.reasoning ?? 0,
          }
        : undefined,
      answer: reply.content
        .filter((x: Event) => x.type === 'text')
        .map((x: Event) => x.text)
        .join(''),
    }
  } finally {
    signal?.removeEventListener('abort', cancel)
    mux.release(j.attempt)
    if (!shared) mux.close()
  }
}
export function agyArgs(e: Endpoint, write: boolean, session?: string, web = false) {
  const outerDarwinSeatbelt =
    process.platform === 'darwin' && process.env.OMEN_DARWIN_SEATBELT === '1'
  return [
    '--no-server',
    '--input-format',
    'stream-json',
    '--output-format',
    'stream-json',
    ...(outerDarwinSeatbelt ? [] : ['--sandbox']),
    '--mode',
    write ? 'accept-edits' : 'plan',
    '--model',
    e.model,
    ...(e.effort ? ['--effort', e.effort] : []),
    ...(session ? ['--conversation', session] : []),
    '--settings',
    JSON.stringify(agyPolicy(write, web)),
  ]
}
export class Connection {
  private child?: ChildProcessWithoutNullStreams
  private codex?: CodexMux
  private open?: OpenCodeMux
  private base?: string
  private password = ''
  private contract = ''
  private starting?: Promise<void>
  constructor(private fatal: (s: string) => void = () => {}) {}
  private readonly exe = process.env.OMEN_ENGINE_BIN || '/opt/engine'
  private readonly cwd = process.env.OMEN_WORK_DIR || '/work'
  async close() {
    const p = this.child
    this.child = undefined
    this.base = undefined
    this.open?.close()
    if (!p) return
    p.stdin.end()
    if (p.exitCode === null && p.signalCode === null) {
      const done = once(p, 'exit')
      p.kill('SIGTERM')
      await Promise.race([done, sleep(1000, undefined, { ref: false })])
      if (p.exitCode === null && p.signalCode === null) {
        p.kill('SIGKILL')
        await done
      }
    }
  }
  archiveEndpoint() {
    return this.base ? { base: this.base, password: this.password } : undefined
  }
  private async start(j: Job) {
    const engine = j.endpoint.engine
    const args =
      engine === 'codex'
        ? ['app-server', '--stdio', '-c', 'features.shell_snapshot=false']
        : engine === 'agy'
          ? agyArgs(j.endpoint, j.workspace.writer, j.session, !!j.repo.web)
          : ['serve', '--hostname', '127.0.0.1', '--port', process.env.OMEN_OPENCODE_PORT || '0']
    this.password = randomUUID()
    const p = (this.child = spawn(this.exe, args, {
      cwd: this.cwd,
      stdio: 'pipe',
      env: {
        ...process.env,
        ...(engine === 'opencode' ? { OPENCODE_SERVER_PASSWORD: this.password } : {}),
      },
    }))
    p.on('error', () => {})
    p.stderr.on('data', (b) => {
      if (engine !== 'opencode') process.stderr.write(b)
    })
    p.stdin.on('error', () => {})
    try {
      await once(p, 'spawn')
    } catch (e) {
      this.child = undefined
      throw e
    }
    if (engine === 'opencode') {
      this.base = await new Promise<string>((resolve, reject) => {
        const fail = () => reject(Error('OpenCode server unavailable'))
        p.once('exit', fail)
        p.once('error', fail)
        let text = ''
        const parse = (b: Buffer) => {
          text = (text + b.toString()).slice(-2048)
          const m = text.match(/server listening on (http:\/\/127\.0\.0\.1:\d+)(?=\s)/)
          if (m) {
            p.stdout.off('data', parse)
            p.stderr.off('data', parse)
            p.stdout.resume()
            resolve(m[1])
          }
        }
        p.stdout.on('data', parse)
        p.stderr.on('data', parse)
      })
      this.open = new OpenCodeMux(
        this.base,
        {
          authorization: 'Basic ' + Buffer.from('opencode:' + this.password).toString('base64'),
          'content-type': 'application/json',
        },
        this.fatal,
      )
      p.once('exit', () => this.fatal('OpenCode exited'))
    } else if (engine === 'codex') this.codex = new CodexMux(p, this.cwd, this.fatal)
  }
  async run(j: Job, emit: Emit, started?: () => void, signal?: AbortSignal): Promise<Outcome> {
    const contract = JSON.stringify([
      securityFingerprint(j.repo, j.endpoint, j.workspace.writer),
      j.workspace,
      j.source,
      j.generation,
    ])
    const warm = !!this.starting
    if (warm) check(this.contract === contract, 'Mixed engine domains')
    else this.contract = contract
    try {
      await (this.starting ??= this.start(j))
    } catch (e) {
      this.fatal('Engine unavailable')
      return prepareFailure(e)
    }
    if (signal?.aborted) return { answer: '', fault: 'task', reason: 'Cancelled before start' }
    const cancel = () => this.codex?.cancel(j.attempt)
    signal?.addEventListener('abort', cancel, { once: true })
    try {
      if (!this.codex) started?.()
      const out = this.codex
        ? await this.codex.run(j, emit, started)
        : this.open
          ? await openCode(j, emit, this.base!, this.password, this.cwd, this.open, signal)
          : await agy(this.child!, j, emit)
      return { ...out, warm }
    } finally {
      signal?.removeEventListener('abort', cancel)
    }
  }
}
