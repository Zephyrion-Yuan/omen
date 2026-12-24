import type { Job, Outcome } from './types.js'
import { isModelTextEvent, journal, startBox } from './sandbox.js'
import { join } from 'node:path'
import { createWriteStream, type WriteStream } from 'node:fs'
import { rename, unlink } from 'node:fs/promises'
import { createInterface } from 'node:readline'
import { check, dir, err } from './paths.js'
import { finished } from 'node:stream/promises'
import { once } from 'node:events'
type Sink = { receive: (frame: any) => void; fail: (reason: string) => void }
type ArchiveSink = {
  temp: string
  stream?: WriteStream
  size: number
  failed: boolean
  finalizing: boolean
  done: Promise<void>
  resolveDone: () => void
  onArchived?: (resumable: boolean, warning?: string) => void
}
export class SharedBox {
  private sinks = new Map<string, Sink>()
  private archiveSinks = new Map<string, ArchiveSink>()
  private streamClosed = false
  private disposed = false
  private disposePromise?: Promise<void>
  private constructor(
    private box: Awaited<ReturnType<typeof startBox>>,
    private drain: (why: string) => void,
  ) {}
  static async start(j: Job, signal: AbortSignal, drain: (why: string) => void) {
    const box = await startBox(j, false, signal)
    const p = box.process
    p.stdin.on('error', () => {})
    p.stderr.pipe(
      createWriteStream(join(dir(j.hostId!), 'host-stderr'), { flags: 'a', mode: 0o600 }),
    )
    const lines = createInterface({ input: p.stdout, crlfDelay: Infinity })[Symbol.asyncIterator]()
    try {
      const first = await Promise.race([
        lines.next(),
        once(p, 'error').then(([e]) => {
          throw e
        }),
      ])
      check(!first.done && JSON.parse(first.value).ready, 'Sandbox closed before handshake')
      check(!j.repo.network || j.generation === box.generation, 'Projection generation changed')
      const shared = new SharedBox(box, drain)
      void shared.read(lines)
      return shared
    } catch (e) {
      p.kill('SIGKILL')
      await box.egress?.close()
      box.cleanup?.()
      throw e
    }
  }
  private handleArchive(attempt: string, x: any) {
    const sink = this.archiveSinks.get(attempt)
    if (!sink || sink.finalizing) return
    if (typeof x.archive === 'string') {
      if (!sink.failed) {
        const chunk = Buffer.from(x.archive, 'base64')
        sink.size += chunk.length
        if (sink.size > 96 * 1024 * 1024) sink.failed = true
        else {
          if (!sink.stream) {
            sink.stream = createWriteStream(sink.temp, { flags: 'wx', mode: 0o600 })
            sink.stream.on('error', () => {
              sink.failed = true
            })
          }
          sink.stream.write(chunk)
        }
      }
      return
    }
    if (x.archiveDone) {
      // Keep sink registered in archiveSinks until finalizeArchive() finishes disk rename + event.
      sink.finalizing = true
      void this.finalizeArchive(attempt, sink, Boolean(x.resumable), x.sessionWarning)
    }
  }
  private async finalizeArchive(
    attempt: string,
    sink: ArchiveSink,
    resumable: boolean,
    warning?: string,
  ) {
    try {
      if (sink.stream) {
        sink.stream.end()
        await finished(sink.stream)
        if (!sink.failed && resumable && sink.size > 0) {
          await rename(sink.temp, join(dir(attempt), 'native-session'))
          sink.onArchived?.(true)
          return
        }
        await unlink(sink.temp).catch(() => {})
      }
      sink.onArchived?.(false, warning ?? 'Session archive failed')
    } catch {
      await unlink(sink.temp).catch(() => {})
      sink.onArchived?.(false, 'Session archive failed')
    } finally {
      this.archiveSinks.delete(attempt)
      sink.resolveDone()
    }
  }
  private async read(lines: AsyncIterator<string>) {
    try {
      for (;;) {
        const { value, done } = await lines.next()
        check(!done && value && value.length < 8e6, 'Engine channel closed')
        const x = JSON.parse(value)
        if (x.drain) {
          this.drain(x.drain)
          continue
        }
        if (typeof x.archive === 'string' || x.archiveDone) {
          this.handleArchive(x.attempt, x)
          continue
        }
        this.sinks.get(x.attempt)?.receive(x)
      }
    } catch (e) {
      this.streamClosed = true
      this.drain(err(e))
      for (const sink of this.sinks.values()) sink.fail(err(e))
      for (const [attempt, sink] of [...this.archiveSinks.entries()]) {
        if (sink.finalizing) continue
        sink.finalizing = true
        void this.finalizeArchive(attempt, sink, false, 'Host closed before archive completed')
      }
      // Always dispose EgressProxy and child process even on abnormal engine EOF.
      void this.dispose()
    }
  }
  async waitForArchives(timeoutMs = 10000) {
    if (!this.archiveSinks.size) return
    const pending = [...this.archiveSinks.values()].map((s) => s.done)
    await Promise.race([
      Promise.allSettled(pending),
      new Promise<void>((r) => setTimeout(r, timeoutMs).unref()),
    ])
  }
  async run(
    j: Job,
    signal: AbortSignal,
    ready: () => void,
    bound: (session: string, turn?: string) => void,
    onArchived?: (resumable: boolean, warning?: string) => void,
  ): Promise<Outcome> {
    const id = j.attempt
    check(!this.streamClosed && !this.disposed && !this.sinks.has(id), 'Host unavailable')
    const log = createWriteStream(join(dir(id), 'events'), { flags: 'a', mode: 0o600 })
    const observe = journal(j)
    let session: string | undefined,
      turn: string | undefined,
      seq = 0,
      startedAt: number | undefined,
      firstEventAt: number | undefined,
      firstTextAt: number | undefined
    const tSend = Date.now()
    const send = (data: unknown) => this.box.process.stdin.write(JSON.stringify(data) + '\n')
    const abort = () => {
      send({ cancel: id })
    }
    try {
      if (signal.aborted) return { answer: '', fault: 'task', reason: 'Cancelled' }
      const result = await new Promise<Outcome>((resolve) => {
        this.sinks.set(id, {
          receive: (x) => {
            if (x.started) {
              startedAt = Date.now()
              ready()
              return
            }
            if (x.outcome) {
              check(typeof x.outcome.answer === 'string', 'Malformed result')
              const out: Outcome = x.outcome
              // Register background archive receiver before resolving outcome so zero frames drop.
              if (out.session && !j.workspace.writer && !out.fault) {
                let resolveDone!: () => void
                const done = new Promise<void>((r) => (resolveDone = r))
                this.archiveSinks.set(id, {
                  temp: join(dir(id), 'archive.partial'),
                  size: 0,
                  failed: false,
                  finalizing: false,
                  done,
                  resolveDone,
                  onArchived,
                })
              }
              resolve(out)
            } else if (x.event) {
              const now = Date.now()
              if (firstEventAt === undefined) firstEventAt = now
              if (firstTextAt === undefined && isModelTextEvent(x.event)) firstTextAt = now
              const ev = x.event,
                d = ev.data ?? ev.properties ?? {},
                sid =
                  ev.params?.threadId ??
                  d.sessionID ??
                  d.session?.id ??
                  ev.sessionID ??
                  ev.durable?.aggregateID
              const tid = ev.params?.turnId ?? ev.params?.turn?.id
              if (typeof sid === 'string' && (!session || (!turn && typeof tid === 'string'))) {
                session = sid
                if (typeof tid === 'string') turn = tid
                bound(session, turn)
              }
              observe(x.event)
              log.write(JSON.stringify({ seq: ++seq, at: now, event: x.event }) + '\n')
            }
          },
          fail: (reason) => resolve({ answer: '', fault: 'host_lost', reason }),
        })
        signal.addEventListener('abort', abort, { once: true })
        send(j)
      })
      const now = Date.now()
      if (result.fault && observe.possiblyExternal) result.uncertain = true
      return {
        ...result,
        generation: this.box.generation,
        timings: {
          ...(result.timings ?? {}),
          engineStartMs: startedAt ? Math.max(0, startedAt - tSend) : undefined,
          firstEventMs: firstEventAt ? Math.max(0, firstEventAt - (startedAt ?? tSend)) : undefined,
          ttftMs: firstTextAt ? Math.max(0, firstTextAt - (startedAt ?? tSend)) : undefined,
          runMs: Math.max(0, now - (startedAt ?? tSend)),
        },
      }
    } finally {
      signal.removeEventListener('abort', abort)
      this.sinks.delete(id)
      await observe.close()
      log.end()
      await finished(log).catch(() => {})
    }
  }
  dispose(): Promise<void> {
    if (this.disposePromise) return this.disposePromise
    this.disposed = true
    this.streamClosed = true
    this.disposePromise = (async () => {
      try {
        this.box.process.stdin.end()
      } catch {}
      const killer = setTimeout(() => {
        try {
          this.box.process.kill('SIGKILL')
        } catch {}
      }, 1500)
      killer.unref()
      await this.box.egress?.close().catch(() => {})
      this.box.cleanup?.()
    })()
    return this.disposePromise
  }
  close() {
    return this.dispose()
  }
}
