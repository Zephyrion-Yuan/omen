import type { Job, Outcome } from './types.js'
import { isModelTextEvent, journal, openAppendLogStreamNonBlocking, startBox } from './sandbox.js'
import { join } from 'node:path'
import { createWriteStream, type WriteStream } from 'node:fs'
import { rename, unlink } from 'node:fs/promises'
import { createInterface } from 'node:readline'
import { check, dir, err, prepareFailure } from './paths.js'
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
    // R44 P1-11, R48 P1-13 & R49 P1-10: Open `host-stderr` nonblockingly so a FIFO can never
    // stall startup, and explicitly unpipe + resume `p.stderr` on destination error!
    const hostStderrOpen = openAppendLogStreamNonBlocking(join(dir(j.hostId!), 'host-stderr'))
    const hostStderr = hostStderrOpen.stream
    p.stderr.on('error', () => {})
    if (hostStderr) {
      hostStderr.on('error', () => {
        try {
          p.stderr.unpipe(hostStderr)
        } catch {}
        p.stderr.resume()
      })
      p.stderr.pipe(hostStderr)
    } else {
      p.stderr.resume()
    }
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
  private archiveTotalBytes = 0
  private handleArchive(attempt: string, x: any) {
    const sink = this.archiveSinks.get(attempt)
    if (!sink || sink.finalizing) return
    if (typeof x.archive === 'string') {
      if (!sink.failed) {
        const chunk = Buffer.from(x.archive, 'base64')
        sink.size += chunk.length
        this.archiveTotalBytes += chunk.length
        if (sink.size > 96 * 1024 * 1024 || this.archiveTotalBytes > 128 * 1024 * 1024) {
          sink.failed = true
          sink.stream?.destroy()
        } else {
          if (!sink.stream) {
            sink.stream = createWriteStream(sink.temp, { flags: 'wx', mode: 0o600 })
            sink.stream.on('error', () => {
              sink.failed = true
            })
          }
          // Bound buffered disk write memory WITHOUT ever blocking the shared engine frame reader!
          let totalBuffered = 0
          for (const s of this.archiveSinks.values()) totalBuffered += s.stream?.writableLength ?? 0
          if (
            sink.stream.writableLength + chunk.length > 8 * 1024 * 1024 ||
            totalBuffered + chunk.length > 32 * 1024 * 1024
          ) {
            sink.failed = true
            sink.stream.destroy()
          } else {
            sink.stream.write(chunk)
          }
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
    // R46 P1-09: Isolate `onArchived` callback failures so a host-event append error never
    // produces an unhandled rejection from this background archive promise!
    const notifyArchived = (ok: boolean, msg?: string) => {
      try {
        sink.onArchived?.(ok, msg)
      } catch {}
    }
    try {
      if (sink.stream) {
        sink.stream.end()
        await finished(sink.stream)
        if (!sink.failed && resumable && sink.size > 0) {
          await rename(sink.temp, join(dir(attempt), 'native-session'))
          notifyArchived(true)
          return
        }
        await unlink(sink.temp).catch(() => {})
      }
      notifyArchived(false, warning ?? 'Session archive failed')
    } catch {
      await unlink(sink.temp).catch(() => {})
      notifyArchived(false, 'Session archive failed')
    } finally {
      this.archiveTotalBytes = Math.max(0, this.archiveTotalBytes - sink.size)
      this.archiveSinks.delete(attempt)
      sink.resolveDone()
    }
  }
  private async read(lines: AsyncIterator<string>) {
    try {
      for (;;) {
        const { value, done } = await lines.next()
        check(!done && value && value.length < 32e6, 'Engine channel closed')
        const x = JSON.parse(value)
        if (x.drain) {
          try {
            this.drain(x.drain)
          } catch {}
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
      try {
        this.drain(err(e))
      } catch {}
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
    const logOpen = openAppendLogStreamNonBlocking(join(dir(id), 'events'))
    const log = logOpen.stream
    let logFailed = logOpen.failed
    log?.on('error', () => {
      logFailed = true
    })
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
      // R44 P1-06: Cancellation before `send(j)` is definitively pre-submission — return
      // `prepareFailure` so reservations refund cleanly with zero provider billing or cost_review!
      if (signal.aborted) return prepareFailure('Cancelled before engine submission')
      const result = await new Promise<Outcome>((resolve) => {
        this.sinks.set(id, {
          receive: (x) => {
            if (x.started) {
              startedAt = Date.now()
              try {
                ready()
              } catch {}
              return
            }
            if (x.outcome) {
              if (typeof x.outcome.answer !== 'string') {
                resolve({
                  answer: '',
                  fault: 'transport',
                  uncertain: Boolean(j.workspace.writer || j.repo.network),
                  reason: 'Malformed result',
                })
                return
              }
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
                isGeminiRouted = ev.type === 'gemini.routed',
                sid = isGeminiRouted
                  ? ev.conversationId || ev.sessionId
                  : (ev.params?.threadId ??
                    d.sessionID ??
                    d.session?.id ??
                    ev.sessionID ??
                    ev.durable?.aggregateID)
              const tid = isGeminiRouted
                ? ev.runId
                : (ev.params?.turnId ?? ev.params?.turn?.id)
              const hasTid = typeof tid === 'string' && tid.length > 0
              const upgradedGeminiCid =
                isGeminiRouted &&
                typeof ev.conversationId === 'string' &&
                ev.conversationId.length > 0 &&
                session !== ev.conversationId
              const upgradedGeminiTurn = isGeminiRouted && hasTid && turn !== tid
              if (
                typeof sid === 'string' &&
                sid.length > 0 &&
                (!session || (!turn && hasTid) || upgradedGeminiCid || upgradedGeminiTurn)
              ) {
                if (!session || upgradedGeminiCid) session = sid
                if (hasTid) turn = tid
                try {
                  bound(session, turn)
                } catch {}
              }
              // R45 P1-08: Isolate per-lane operations-journal append failures so one lane's
              // `EACCES`/`EROFS` cannot escape into `SharedBox.read()` and terminate sibling lanes!
              try {
                observe(x.event)
              } catch {
                if (j.repo.network) observe.possiblyExternal = true
              }
              if (!logFailed && log) {
                log.write(JSON.stringify({ seq: ++seq, at: now, event: x.event }) + '\n')
              }
            }
          },
          // R44 P1-01: Mark lost engine channel uncertain for BOTH writers AND network readers so
          // a channel drop before remote operation notification can never silently retry!
          fail: (reason) =>
            resolve({
              answer: '',
              fault: 'host_lost',
              uncertain: Boolean(j.workspace.writer || j.repo.network),
              reason,
            }),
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
      await observe.close().catch(() => {})
      if (log) {
        log.end()
        await finished(log).catch(() => {})
      }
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
