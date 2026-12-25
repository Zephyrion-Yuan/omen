#!/usr/bin/env node
import { createServer, type Socket } from 'node:net'
import { Worker } from 'node:worker_threads'
import { unlinkSync, existsSync, chmodSync } from 'node:fs'
import { join } from 'node:path'
import { id, socket, adminSocket, privateDir, socketDir, state } from './paths.js'
import { kernelLock } from './work.js'
import { load } from './registry.js'
process.umask(0o077)
privateDir(state)
if (socketDir !== state) privateDir(socketDir)
load()
kernelLock(join(state, 'daemon.lock'))
for (const path of [socket, adminSocket]) if (existsSync(path)) unlinkSync(path)
const pending = new Map<string, { conn: Socket; rid: string }>()
const worker = new Worker(new URL('./scheduler.js', import.meta.url), {
  workerData: { version: 2 },
})
function listener(admin: boolean) {
  return createServer((conn) => {
    const session = id()
    let partial = ''
    conn.setEncoding('utf8')
    conn.on('data', (part) => {
      partial += part
      if (partial.length > 1024 * 1024) {
        conn.destroy()
        return
      }
      const lines = partial.split('\n')
      partial = lines.pop()!
      for (const line of lines) {
        try {
          const req = JSON.parse(line)
          if (typeof req.id !== 'string' || req.id.length > 128 || req.op === 'disconnect')
            throw Error('Invalid request')
          const key = session + req.id
          if (req.op === 'abort') {
            pending.delete(key)
            worker.postMessage({ op: 'abort', id: key })
            continue
          }
          if (pending.has(key)) throw Error('Duplicate request')
          pending.set(key, { conn, rid: req.id })
          worker.postMessage({
            id: key,
            session,
            args: req.args,
            cwd: typeof req.cwd === 'string' ? req.cwd : undefined,
            caller: req.caller && typeof req.caller === 'object' ? req.caller : undefined,
            op: req.op,
            admin,
          })
        } catch {
          conn.destroy()
          break
        }
      }
    })
    conn.on('error', () => {})
    conn.on('close', () => {
      for (const [k, p] of pending)
        if (p.conn === conn) {
          pending.delete(k)
          worker.postMessage({ id: k, op: 'abort' })
        }
      worker.postMessage({ op: 'disconnect', session })
    })
  })
}
worker.on('message', (m) => {
  if (m.ready) {
    let remaining = 2
    for (const [path, privileged] of [
      [socket, false],
      [adminSocket, true],
    ] as const) {
      listener(privileged).listen(path, () => {
        chmodSync(path, 0o600)
        if (!--remaining) console.log('Omen ready')
      })
    }
    return
  }
  const p = pending.get(m.id)
  if (!p) return
  pending.delete(m.id)
  p.conn.write(JSON.stringify({ id: p.rid, value: m.value, error: m.error }) + '\n')
})
worker.on('exit', () => process.exit(1))
