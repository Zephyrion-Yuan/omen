import { securityFingerprint } from '../fingerprints.js'
import type { Endpoint, Job, Outcome, Fault } from '../types.js'
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { chmodSync, copyFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { homedir } from 'node:os'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { AgyMux, agyAcpArgs } from './agy-mux.js'
import { CodexMux } from './codex-mux.js'
import { GeminiMux } from './gemini-mux.js'
import { OpenCodeMux } from './opencode-mux.js'
import { nativeRules, directoryScopes, agyPolicy } from '../policy.js'
import { check, err, prepareFailure } from '../paths.js'
import { toolEvent } from '../tool-events.js'

type Event = Record<string, any>
type Emit = (e: Event) => void
const providerEof = /(?:eligibility check|checking eligibility|connect(?:ion)?|transport|network|(?:get|post) ["']?https?:\/\/|request failed|stream closed|read(?:ing)? from (?:the )?server)[\s\S]*\beof\b/i

function unexpectedEof(detail: string) {
  return /\bunexpected EOF\b/i.test(detail) &&
    !/\b(?:command|stdout|stderr|file|parse|parsing|syntax error)\b/i.test(detail)
}

export function classify(error: Event): Pick<Outcome, 'fault' | 'reason' | 'delay'> {
  const e = error?.error || error || {}
  const status = Number(
    e.httpStatus ??
      error?.httpStatus ??
      e.statusCode ??
      error?.statusCode ??
      e.data?.statusCode ??
      e.status ??
      e.data?.status ??
      error?.status,
  )
  const info = e.codexErrorInfo ?? e.data?.codexErrorInfo
  const symbolic = [
    error?.status,
    error?.error?.status,
    error?.errorCode,
    error?.error?.errorCode,
    error?.error?.code,
    error?.code,
    e.status,
    e.errorCode,
    e.code,
  ]
    .filter((v) => v !== undefined && v !== null && String(v) !== '')
    .join(' ')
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
    typeof e === 'string'
      ? e
      : e.message || e.data?.message || code || symbolic || 'Unknown engine error',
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
    /\bunauthenticated\b/i.test(symbolic) ||
    match(
      /unauthorized|unauthenticated|invalid_api_key|provider\.auth|sign-in expired|authentication (?:required|failed or timed out)/,
    )
  )
    fault = 'auth'
  else if (match(/credit_balance_exhausted|spend.limit|billing/)) fault = 'billing'
  else if (match(/usagelimitexceeded|quota_exhausted|insufficient_quota|quota exhausted/))
    fault = 'quota'
  else if (
    status === 429 ||
    /\bresource_exhausted\b/i.test(symbolic) ||
    match(/\bhttp\s*429\b|rate.limit|resource_exhausted|too many requests/i)
  )
    fault = 'limit'
  else if (
    status === 503 ||
    /\b(?:unavailable|overloaded)\b/i.test(symbolic) ||
    match(/overloaded|\bservice unavailable\b|\bhttp(?: status)? 503\b/)
  )
    fault = 'overload'
  else if (
    status === 500 ||
    status === 502 ||
    status === 504 ||
    (status >= 520 && status <= 524) ||
    unexpectedEof(reason) ||
    match(providerEof) ||
    match(/\bconnection (?:reset|closed|aborted|terminated|refused)\b/) ||
    match(
      /econnreset|timedout|connectionfailed|\b(?:econnrefused|etimedout|enotfound|ehostunreach|enetunreach|epipe|bad gateway|gateway timeout|socket hang up|fetch failed|local provider bridge unavailable)\b|\bhttp(?: status)? (?:500|502|504|52[0-4])\b/,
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

const disconnect = /\b(?:ECONNRESET|ECONNABORTED|ECONNREFUSED|ENETRESET|EPIPE|ETIMEDOUT|UND_ERR_(?:SOCKET|CLOSED|ABORTED|(?:BODY|HEADERS|CONNECT)_TIMEOUT)|ERR_STREAM_PREMATURE_CLOSE|ERR_HTTP2_(?:STREAM|SESSION|GOAWAY|PING|FRAME|INCOMPLETE|INVALID|NO_SOCKET)[A-Z_]*|fetch failed|other side closed|premature close|socket hang up|broken pipe|transport is closing|RST_STREAM|HTTP\/2 stream \d+ (?:was )?(?:reset|not closed cleanly|closed|aborted|terminated|cancelled)|http2: (?:client connection lost|server sent GOAWAY|stream closed|transport received unsolicited|response body closed)|stream \d+ (?:was )?(?:reset|closed|aborted|terminated)|stream error: stream ID \d+|received GOAWAY|GOAWAY\b.*(?:frame|error|code|closed|reset|http\/?2)|stream (?:closed|reset|terminated|aborted|broken)|upstream connect error|disconnect\/reset|connection (?:reset|closed|aborted|lost|terminat(?:ed|ion)|refused)|(?:response)?stream ?disconnected)\b/i
const diagnosticFields = [
  'code', 'errorCode', 'cause', 'type', 'name', 'status', 'reason', 'message', 'additionalDetails',
  'details', 'codexErrorInfo', 'error', 'data', 'responseBody', 'body', 'responseText',
]

export function disconnectSignal(error: Event, extra?: RegExp) {
  const fields: string[] = [], seen = new WeakSet()
  let remaining = 8192, visits = 256
  function collect(value: Event | string, depth: number, variants = false) {
    if (remaining <= 0 || visits <= 0) return
    visits--
    if (typeof value === 'string') {
      const text = value.slice(0, remaining)
      fields.push(text)
      remaining -= text.length + 1
      return
    }
    if (depth === 5 || !value || typeof value !== 'object' || seen.has(value)) return
    seen.add(value)
    if (Array.isArray(value)) {
      for (const entry of value) {
        if (remaining <= 0 || visits <= 0) break
        collect(entry, depth + 1, variants)
      }
    } else if (variants) {
      // Codex encodes the error kind as a key, e.g. responseStreamDisconnected.
      for (const key in value) {
        if (remaining <= 0 || visits <= 0) break
        collect(key, depth + 1)
        collect(value[key], depth + 1)
      }
    } else {
      for (const key of diagnosticFields) {
        const child = value[key]
        if (child !== undefined) collect(child, depth + 1, key === 'codexErrorInfo')
      }
    }
  }
  collect(error, 0)
  const detail = fields.join(' ')
  const signal = disconnect.exec(detail) ?? extra?.exec(detail)
  if (signal) return signal[0]
  if (/\bGOAWAY\b/i.test(detail) && /\b(?:stream|http\/?2|transport|connection|error)\b/i.test(detail))
    return 'GOAWAY'
  if (!/\beof\b/i.test(detail)) return
  if (fields.some(unexpectedEof)) return 'unexpected EOF'
  if (providerEof.test(detail)) return 'transport: EOF'
}

// A retryable status and a disconnect can describe the same submitted prompt.
export function promptFailure(error: Event): Outcome {
  const failure = classify(error)
  const signal = disconnectSignal(error)
  if (!signal && failure.fault !== 'transport') return { answer: '', ...failure }
  const reason = signal && disconnectSignal({ message: failure.reason }) !== signal
    ? signal + ' - ' + failure.reason : failure.reason
  return { answer: '', ...failure, reason, uncertain: true }
}
export function withTransportUncertainty(out: Outcome, diagnostic?: string): Outcome {
  if (!diagnostic) return out
  const reason = out.reason && out.reason !== diagnostic ? out.reason + ' - ' + diagnostic : diagnostic
  return { ...out, reason, uncertain: true }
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
    if (Buffer.byteLength(line) > 16 * 1024 * 1024) throw Error('Oversized protocol record')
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
      const f = r.status === 'SUCCESS' ? undefined : promptFailure(r)
      const transportReason = f?.uncertain ? f.reason : undefined
      const out: Outcome = {
        session: r.conversation_id,
        answer,
        ...(transcript ? { transcript } : {}),
        ...(deniedOps > 0 ? { deniedOps } : {}),
        usage: usageDelta(j.previousUsage || {}, r.usage || {}),
        usageCumulative: r.usage,
      }
      if (deniedOps > 0)
        return withTransportUncertainty({
          ...out,
          fault: 'policy',
          reason: 'Agy denied ' + deniedOps + ' tool action(s)',
        }, transportReason)
      if (j.session && out.session !== j.session)
        return withTransportUncertainty({ ...out, fault: 'policy', reason: 'Conversation mismatch' }, transportReason)
      return { ...f, ...out }
    }
  }
  throw Error('Agy ended before result')
}
export const rules = nativeRules

async function rejectionDetail(resp: Response) {
  const reader = resp.body?.getReader()
  if (!reader) return ''
  const buf = Buffer.alloc(4096)
  let size = 0
  try {
    while (size < buf.length) {
      const { done, value } = await reader.read()
      if (done) break
      const chunk = value.subarray(0, buf.length - size)
      buf.set(chunk, size)
      size += chunk.length
    }
  } catch (e) {
    return 'OpenCode error stream closed: ' + err(e)
  } finally {
    await reader.cancel().catch(() => {})
  }
  const text = buf.toString('utf8', 0, size).trim()
  try {
    const data = JSON.parse(text)
    const signal = disconnectSignal(data) ?? disconnectSignal({ message: text })
    const detail = [data?.code, data?.message, data?.error?.code, data?.error?.message, data?.error]
      .filter((v) => typeof v === 'string' || typeof v === 'number').join(' ') || text
    return signal && disconnectSignal({ message: detail }) !== signal ? signal + ' - ' + detail : detail
  } catch {
    return text
  }
}

export async function openCode(
  j: Job,
  emit: Emit,
  base: string,
  password: string,
  cwd = '/work',
  shared?: OpenCodeMux,
  signal?: AbortSignal,
  started?: () => void,
): Promise<Outcome> {
  const headers = {
    authorization: 'Basic ' + Buffer.from('opencode:' + password).toString('base64'),
    'content-type': 'application/json',
  }
  class ProviderRejection extends Error {
    constructor(
      readonly status: number,
      readonly retryAfter: string | null,
      detail: string,
    ) {
      super(detail || 'OpenCode request rejected (' + status + ')')
    }
  }
  async function api(route: string, body?: unknown, laneSignal?: AbortSignal) {
    const reqSignal = laneSignal
      ? AbortSignal.any([AbortSignal.timeout(15000), laneSignal])
      : AbortSignal.timeout(15000)
    const resp = await fetch(base + '/api/' + route, {
      headers,
      method: body === undefined ? 'GET' : 'POST',
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: reqSignal,
      redirect: 'error',
    })
    if (!resp.ok)
      throw new ProviderRejection(resp.status, resp.headers.get('retry-after'), await rejectionDetail(resp))
    const out: any = await resp.json()
    return out.data ?? out
  }
  const e = j.endpoint
  const model = { providerID: e.provider, id: e.model, variant: e.effort }
  const permissions = rules(j.workspace.writer, directoryScopes(j))
  let sid: string
  let path: string
  let prior: Set<string>
  try {
    // R46 P1-06 & R47 P1-06: Session creation, inspection, permission checks, and initial message
    // list all happen BEFORE `/prompt` is ever called; wire lane `signal` so pre-prompt
    // cancellation aborts setup immediately instead of triggering the shared-host watchdog!
    if (signal?.aborted) return prepareFailure('Cancelled before prompt')
    sid =
      j.session ||
      (await api('session', { location: { directory: cwd }, model, permissions }, signal)).id
    check(sid, 'Missing session')
    path = 'session/' + encodeURIComponent(sid)
    const cur = await api(path, undefined, signal)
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
    prior = new Set((await api(path + '/message', undefined, signal)).map((m: Event) => m.id))
  } catch (errSetup) {
    return prepareFailure(signal?.aborted ? 'Cancelled before prompt' : errSetup)
  }
  const mux = shared ?? new OpenCodeMux(base, headers)
  const cancel = () => mux.cancel(j.attempt)
  let transportReason: string | undefined
  const interruption = () => withTransportUncertainty({
    answer: '', fault: 'task', reason: 'OpenCode session interrupted',
    stopReason: signal?.aborted ? undefined : 'engine_interrupted',
  }, transportReason)
  let fault: Outcome | undefined,
    deniedOps = 0,
    submitted = false,
    settled = false,
    sawTerminal = false,
    disconnected = false,
    interrupted = false
  try {
    let resolve!: () => void
    const terminal = new Promise<void>((r) => (resolve = r))
    try {
      await mux.subscribe(
        j.attempt,
        sid,
        (x) => {
          if (x.type === 'omen/unattributedEvent' && (!submitted || settled)) return
          if (x.type === 'omen.stream.closed') {
            disconnected = true
            resolve()
            return
          }
          const d = x.data ?? x.properties ?? {}
          emit(x)
          if (x.type === 'error' && submitted && !settled)
            transportReason ??= disconnectSignal(d)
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
          if (x.type === 'session.execution.succeeded' || x.type === 'session.execution.failed' ||
              x.type === 'session.execution.interrupted') {
            sawTerminal = settled = true
            if (x.type === 'session.execution.failed' && !fault?.uncertain) {
              fault = promptFailure(d)
              if (fault.uncertain) transportReason ??= fault.reason
            }
            if (x.type === 'session.execution.interrupted') interrupted = true
            resolve()
          }
          if (x.type === 'permission.asked' || x.type === 'session.permission.asked') {
            deniedOps++
            cancel()
            resolve()
          }
        },
        signal,
      )
    } catch (e) {
      // R45 P1-06: Initial event-stream subscription failed BEFORE prompt POST — return
      // `prepareFailure` so reservations refund cleanly with zero provider charge or cost_review!
      return prepareFailure(signal?.aborted ? 'Cancelled before prompt' : e)
    }
    if (signal?.aborted) return prepareFailure('Cancelled before prompt')
    signal?.addEventListener('abort', cancel, { once: true })
    let rejected: Outcome | undefined
    submitted = true
    started?.()
    try {
      await api(path + '/prompt', { text: j.goal })
    } catch (e) {
      settled = true
      if (!(e instanceof ProviderRejection)) throw e
      rejected = promptFailure(e)
      if (rejected.uncertain) transportReason ??= rejected.reason
    }
    if (!rejected) {
      await terminal
      settled = true
    }
    if (shared && disconnected && !sawTerminal && !deniedOps && !rejected)
      return withTransportUncertainty({
        answer: '',
        fault: 'host_lost',
        uncertain: true,
        reason: 'Lost OpenCode stream',
      }, transportReason)
    // Durable tool parts can outlive missed SSE notifications, even on a failed turn.
    let msgs: Event[] = []
    try {
      const messages = await api(path + '/message')
      check(Array.isArray(messages), 'Invalid OpenCode message list')
      msgs = messages
    } catch (e) {
      const diagnostic = 'Durable message inspection failed: ' + err(e)
      transportReason = [transportReason, diagnostic].filter(Boolean).join(' - ')
      fault ??= { answer: '', fault: 'transport' }
    }
    let toolDenied = false, idleFault: Outcome | undefined
    for (const m of msgs) {
      if (prior.has(m.id)) continue
      if (m.type === 'idle' && m.error) {
        const failure = promptFailure(m)
        if (failure.uncertain) transportReason ??= failure.reason
        idleFault ??= failure
      }
      if (m.type !== 'assistant') continue
      for (const p of m.content ?? []) {
        if (p?.type !== 'tool') continue
        const classified = toolEvent('session.tool.called', { item: p })
        const tool = typeof p.tool === 'string' ? p.tool : typeof p.tool?.name === 'string' ? p.tool.name
          : typeof p.name === 'string' ? p.name : undefined
        const callID = typeof p.callID === 'string' ? p.callID : typeof p.id === 'string' ? p.id : undefined
        const status = typeof p.state?.status === 'string' ? p.state.status
          : typeof p.status === 'string' ? p.status : undefined
        emit({ type: 'session.tool.called', sessionID: sid, data: {
          tool, callID, ...(status !== undefined ? { status } : {}),
          ...(classified?.external ? { remote: true } : {}),
        } })
        if (rejection(p.state?.error ?? p.error)) toolDenied = true
      }
    }
    if (disconnected && (!sawTerminal || rejected || fault || idleFault || interrupted))
      transportReason ??= 'Lost OpenCode stream'
    if (deniedOps > 0)
      return withTransportUncertainty({ answer: '', deniedOps, fault: 'policy' }, transportReason)
    if (interrupted) return interruption()
    if (toolDenied)
      return withTransportUncertainty({
        answer: '', deniedOps: 1, fault: 'policy', reason: 'OpenCode tool permission rejected',
      }, transportReason)
    const failure = rejected ?? (fault?.uncertain ? fault : idleFault ?? fault)
    if (failure) return withTransportUncertainty(failure, transportReason)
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
          if (!j.session && ev?.type === 'session.execution.interrupted') return interruption()
          if (!j.session && ev?.type === 'session.execution.failed')
            return withTransportUncertainty(promptFailure(ev.data || {}), transportReason)
        }
      } catch {}
      return withTransportUncertainty({
        answer: '',
        uncertain: true,
        fault: 'transport',
        reason: 'Missing completed OpenCode message',
      }, transportReason)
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
export function prepareGeminiHostState(
  width: number,
  timeoutMs: number,
  baseDir = '/tmp/omen-gemini-state',
) {
  mkdirSync(baseDir, { recursive: true, mode: 0o700 })
  for (const sub of ['sessions', 'outputs', 'slots']) {
    mkdirSync(join(baseDir, sub), { recursive: true, mode: 0o700 })
  }
  const srcAuth = join(homedir(), '.local/state/gemini-run-mcp/auth.json')
  const dstAuth = join(baseDir, 'auth.json')
  if (srcAuth !== dstAuth && existsSync(srcAuth)) {
    copyFileSync(srcAuth, dstAuth)
    chmodSync(dstAuth, 0o600)
  }
  const configPath = join(baseDir, 'config.json')
  const safeTimeout = Number.isFinite(timeoutMs) ? timeoutMs : 60000
  const proxy =
    process.env.HTTPS_PROXY ||
    process.env.https_proxy ||
    process.env.HTTP_PROXY ||
    process.env.http_proxy ||
    ''
  writeFileSync(
    configPath,
    JSON.stringify({
      dataDir: baseDir,
      proxy,
      maxConcurrent: Math.max(1, width),
      autoRefresh: false,
      defaultWaitMs: 30000,
      maxWaitMs: 120000,
      timeoutMs: Math.max(60000, safeTimeout),
      maxTimeoutMs: Math.max(86_400_000, safeTimeout),
    }),
    { mode: 0o600 },
  )
  return { dataDir: baseDir, configPath }
}
export class Connection {
  private child?: ChildProcessWithoutNullStreams
  private acp?: AgyMux
  private codex?: CodexMux
  private open?: OpenCodeMux
  private gemini?: GeminiMux
  private geminiDataDir?: string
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
    this.acp = undefined
    this.gemini = undefined
    this.geminiDataDir = undefined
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
    if (engine === 'gemini') {
      const { dataDir, configPath } = prepareGeminiHostState(
        j.width ?? 1,
        j.timeout,
        process.env.OMEN_GEMINI_DATA_DIR || '/tmp/omen-gemini-state',
      )
      this.geminiDataDir = dataDir
      // Upstream runs git ls-files in the sealed bundle to build its repo map.
      const env = { ...process.env }
      for (const key of Object.keys(env)) if (key.startsWith('GIT_')) delete env[key]
      const p = (this.child = spawn(process.env.OMEN_GEMINI_NODE || process.execPath, [this.exe], {
        cwd: this.cwd,
        stdio: 'pipe',
        env: {
          ...env,
          GEMINI_MCP_DATA_DIR: dataDir,
          GEMINI_MCP_CONFIG: configPath,
          NODE_USE_ENV_PROXY: '1',
        },
      }))
      p.on('error', () => {})
      p.stderr.on('data', (b) => {
        process.stderr.write(b)
      })
      p.stdin.on('error', () => {})
      try {
        await once(p, 'spawn')
      } catch (e) {
        this.child = undefined
        throw e
      }
      this.gemini = new GeminiMux(p, this.cwd, this.geminiDataDir, this.fatal)
      return
    }
    const args =
      engine === 'codex'
        ? ['app-server', '--stdio', '-c', 'features.shell_snapshot=false']
        : engine === 'agy'
          ? j.workspace.writer
            ? agyArgs(j.endpoint, true, j.session, !!j.repo.web)
            : agyAcpArgs(!!j.repo.web)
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
        let settled = false
        const cleanup = () => {
          clearTimeout(startTimer)
          p.off('exit', fail)
          p.off('error', fail)
          p.stdout.off('data', parse)
          p.stderr.off('data', parse)
        }
        const fail = (reason = 'OpenCode server unavailable') => {
          if (settled) return
          settled = true
          cleanup()
          reject(Error(reason))
        }
        // R48 P1-10: Bound OpenCode startup wait so a wedged server cannot hang forever!
        const startTimer = setTimeout(() => {
          try {
            p.kill('SIGKILL')
          } catch {}
          fail('OpenCode startup timed out')
        }, 30000)
        startTimer.unref?.()
        p.once('exit', () => fail())
        p.once('error', () => fail())
        let text = ''
        const parse = (b: Buffer) => {
          text = (text + b.toString()).slice(-2048)
          const m = text.match(/server listening on (http:\/\/127\.0\.0\.1:\d+)(?=\s)/)
          if (m && !settled) {
            settled = true
            cleanup()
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
    else if (engine === 'agy' && !j.workspace.writer) this.acp = new AgyMux(p, this.cwd, this.fatal)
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
      const starting = (this.starting ??= this.start(j))
      starting.catch(() => {})
      if (signal) {
        // R48 P1-10: Race lane cancellation against shared engine startup so cancelling a lane
        // waiting on OpenCode server startup immediately returns `prepareFailure` without killing
        // the shared host or generating uncertain `host_lost` charges!
        let onAbort: (() => void) | undefined
        try {
          await Promise.race([
            starting,
            new Promise<never>((_, reject) => {
              if (signal.aborted) {
                reject(Error('Cancelled before start'))
                return
              }
              onAbort = () => reject(Error('Cancelled before start'))
              signal.addEventListener('abort', onAbort, { once: true })
            }),
          ])
        } finally {
          if (onAbort) signal.removeEventListener('abort', onAbort)
        }
      } else {
        await starting
      }
    } catch (e) {
      if (!signal?.aborted) this.fatal('Engine unavailable')
      return prepareFailure(signal?.aborted ? 'Cancelled before start' : e)
    }
    if (signal?.aborted) return prepareFailure('Cancelled before start')
    const cancel = () => {
      this.codex?.cancel(j.attempt)
      this.gemini?.cancel(j.attempt)
    }
    signal?.addEventListener('abort', cancel, { once: true })
    try {
      if (this.acp) return { ...(await this.acp.run(j, emit, started, signal)), warm }
      if (!this.codex && !this.open && !this.gemini) started?.()
      const out = this.codex
        ? await this.codex.run(j, emit, started)
        : this.open
          ? await openCode(j, emit, this.base!, this.password, this.cwd, this.open, signal, started)
          : this.gemini
            ? await this.gemini.run(j, emit, started, signal)
            : await agy(this.child!, j, emit)
      return { ...out, warm }
    } finally {
      signal?.removeEventListener('abort', cancel)
    }
  }
}
