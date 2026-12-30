import { check } from '../paths.js'
import { needsAttribution, routingId } from '../tool-events.js'
const MAX_EVENT_CHARS = 16e6
type Frame = Record<string, any>
type Handler = (x: Frame) => void
export class OpenCodeMux {
  private readonly ctrl = new AbortController()
  private sessions = new Map<string, Handler>()
  private attempts = new Map<string, string>()
  private connected?: Promise<void>
  private dead = false
  constructor(
    private base: string,
    private headers: Record<string, string>,
    private fatal: (s: string) => void = () => {},
  ) {}
  async subscribe(attempt: string, sid: string, onEvent: Handler, signal?: AbortSignal) {
    if (signal?.aborted) throw Error('Cancelled before prompt')
    check(
      !this.dead && !this.sessions.has(sid) && !this.attempts.has(attempt),
      'Invalid OpenCode session binding',
    )
    this.sessions.set(sid, onEvent)
    this.attempts.set(attempt, sid)
    let onAbort: (() => void) | undefined
    try {
      const conn = (this.connected ??= this.start())
      if (signal) {
        // R47 P1-06: Race lane cancellation against shared SSE startup WITHOUT aborting
        // `this.ctrl`, so cancelling one pre-prompt lane never disrupts healthy siblings!
        await Promise.race([
          conn,
          new Promise<never>((_, reject) => {
            if (signal.aborted) {
              reject(Error('Cancelled before prompt'))
              return
            }
            onAbort = () => reject(Error('Cancelled before prompt'))
            signal.addEventListener('abort', onAbort, { once: true })
          }),
        ])
      } else {
        await conn
      }
    } catch (e) {
      this.release(attempt)
      throw e
    } finally {
      if (signal && onAbort) signal.removeEventListener('abort', onAbort)
    }
  }
  release(attempt: string) {
    const sid = this.attempts.get(attempt)
    if (sid) this.sessions.delete(sid)
    this.attempts.delete(attempt)
  }
  cancel(attempt: string) {
    const sid = this.attempts.get(attempt)
    if (!sid) return
    void fetch(this.base + '/api/session/' + encodeURIComponent(sid) + '/interrupt', {
      headers: this.headers,
      method: 'POST',
      body: '{}',
      signal: AbortSignal.timeout(3000),
      redirect: 'error',
    })
      .then(async (r) => {
        await r.body?.cancel()
        check(r.ok, 'Interrupt rejected')
      })
      .catch(() => {
        this.fatal('OpenCode interrupt failed')
      })
  }
  close() {
    this.ctrl.abort()
  }
  private async start() {
    try {
      const ev = await fetch(this.base + '/api/event', {
        headers: this.headers,
        signal: this.ctrl.signal,
        redirect: 'error',
      })
      check(ev.ok && ev.body, 'Missing OpenCode event stream')
      void this.read(ev.body).catch(() => {
        this.dead = true
        if (this.ctrl.signal.aborted) return
        this.fatal('OpenCode event stream closed')
        for (const notify of this.sessions.values()) notify({ type: 'omen.stream.closed' })
      })
    } catch (e) {
      // R44 P2-13: Clear poisoned `connected` promise, mark dead, and drain host on initial
      // stream connection failure instead of permanently replaying the rejection to new lanes!
      this.connected = undefined
      this.dead = true
      if (!this.ctrl.signal.aborted) this.fatal('OpenCode event stream unavailable')
      throw e
    }
  }
  private async read(body: ReadableStream<Uint8Array>) {
    const reader = body.getReader(),
      decoder = new TextDecoder()
    let pending = ''
    for (;;) {
      const { value, done } = await reader.read()
      if (done) throw Error('SSE closed')
      // OpenCode sends one JSON value per data line. A chunk may span many sessions.
      const chunk = decoder.decode(value, { stream: true })
      let start = 0
      for (;;) {
        const end = chunk.indexOf('\n', start)
        const part = chunk.slice(start, end === -1 ? undefined : end)
        check(pending.length + part.length <= MAX_EVENT_CHARS, 'Oversized OpenCode event')
        if (end === -1) {
          pending += part
          break
        }
        const line = pending + part
        pending = ''
        start = end + 1
        if (!line.startsWith('data:') || !line.slice(5).trim()) continue
        const v = JSON.parse(line.slice(5)),
          x = v.payload ?? v,
          d = x.data ?? x.properties ?? {}
        const sid = routingId(d.sessionID, d.session?.id, d.part?.sessionID, x.sessionID, x.durable?.aggregateID)
        if (sid) this.sessions.get(sid)?.(x)
        else if (needsAttribution(x.type, d))
          for (const notify of this.sessions.values()) notify({ type: 'omen/unattributedEvent' })
      }
    }
  }
}
