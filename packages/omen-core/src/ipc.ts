import { createConnection } from 'node:net'
import { createInterface } from 'node:readline'
import { collectCallerMeta } from './caller.js'
import { socket, adminSocket, id } from './paths.js'
import type { CallerMeta } from './types.js'
export class Client {
  private pending = new Map<string, { resolve: (v: any) => void; reject: (e: Error) => void }>()
  private conn?: ReturnType<typeof createConnection>
  private callerProvider: () => CallerMeta | undefined
  constructor(
    readonly admin = false,
    callerProvider?: () => CallerMeta | undefined,
  ) {
    this.callerProvider = callerProvider ?? (() => collectCallerMeta({ via: 'cli' }))
  }
  private connect() {
    // SSH stream-local forwarding exposes the routine socket only.
    const path = process.env.OMEN_SOCKET || (this.admin ? adminSocket : socket)
    const c = (this.conn = createConnection(path))
    const lines = createInterface({ input: c })
    // readline forwards errors from its input. Tear down this connection once,
    // without rejecting later requests that already have a new socket.
    const disconnect = (reason?: Error) => {
      if (this.conn !== c) return
      this.conn = undefined
      c.destroy()
      const failure =
        reason ?? Error('omend disconnected. Start the service and retry using the same key.')
      for (const p of this.pending.values()) p.reject(failure)
      this.pending.clear()
    }
    lines.on('error', disconnect)
    c.on('error', disconnect)
    c.once('close', () => disconnect())
    lines.on('line', (line) => {
      let result
      try {
        result = JSON.parse(line)
        if (!result || typeof result.id !== 'string') throw Error()
      } catch {
        disconnect(Error('Invalid omend response'))
        return
      }
      const p = this.pending.get(result.id)
      if (!p) return
      this.pending.delete(result.id)
      if (result.error) p.reject(Error(result.error))
      else p.resolve(result.value)
    })
    return c
  }
  call(op: string, args: unknown = {}, signal?: AbortSignal) {
    const rid = id(),
      c = this.conn ?? this.connect()
    const cancel = () => {
      c.write(JSON.stringify({ op: 'abort', id: rid }) + '\n')
      this.pending.get(rid)?.reject(Error('Wait cancelled'))
      this.pending.delete(rid)
    }
    return new Promise<any>((resolve, reject) => {
      signal?.throwIfAborted()
      this.pending.set(rid, { resolve, reject })
      signal?.addEventListener('abort', cancel, { once: true })
      let caller: CallerMeta | undefined
      if (op === 'run') {
        try {
          caller = this.callerProvider()
        } catch {}
      }
      c.write(
        JSON.stringify({
          id: rid,
          op,
          args,
          cwd: process.env.OMEN_SOCKET ? undefined : process.cwd(),
          ...(caller ? { caller } : {}),
        }) + '\n',
      )
    }).finally(() => signal?.removeEventListener('abort', cancel))
  }
  // Pull the next batch only when the consumer requests it. An idle timeout
  // does not wake the consumer or reset its event positions.
  async *watchRuns(runs: string[], signal?: AbortSignal) {
    let query = { runs, mode: 'any', ms: 600000 }
    for (;;) {
      const out = await this.call('wait', query, signal)
      if (out.ready?.length || out.complete) yield out
      if (out.complete || !out.next) return
      query = out.next
    }
  }
  close() {
    this.conn?.destroy()
  }
}
