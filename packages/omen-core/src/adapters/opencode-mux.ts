import { check } from '../paths.js'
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
  async subscribe(attempt: string, sid: string, onEvent: Handler) {
    check(
      !this.dead && !this.sessions.has(sid) && !this.attempts.has(attempt),
      'Invalid OpenCode session binding',
    )
    this.sessions.set(sid, onEvent)
    this.attempts.set(attempt, sid)
    await (this.connected ??= this.start())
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
  }
  private async read(body: ReadableStream<Uint8Array>) {
    const reader = body.getReader(),
      decoder = new TextDecoder()
    let pending = ''
    for (;;) {
      const { value, done } = await reader.read()
      if (done) throw Error('SSE closed')
      pending += decoder.decode(value, { stream: true })
      check(pending.length < 4e6, 'Oversized OpenCode event')
      const chunks = pending.split('\n')
      pending = chunks.pop()!
      for (const line of chunks) {
        if (!line.startsWith('data:') || !line.slice(5).trim()) continue
        const v = JSON.parse(line.slice(5)),
          x = v.payload ?? v,
          d = x.data ?? x.properties ?? {}
        const sid = d.sessionID ?? d.session?.id ?? x.sessionID ?? x.durable?.aggregateID
        this.sessions.get(sid)?.(x)
      }
    }
  }
}
