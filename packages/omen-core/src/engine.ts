import { createInterface } from 'node:readline'
import { createServer as createTcpServer, createConnection, type Server as TcpServer } from 'node:net'
import { createServer as createHttpServer, request as httpRequest, type Server as HttpServer } from 'node:http'
import { Connection } from './adapters/engines.js'
import { Worker } from 'node:worker_threads'
import { restoreSession } from './sessions.js'
import { once } from 'node:events'
import { setImmediate as yieldLoop } from 'node:timers/promises'
import { err, prepareFailure } from './paths.js'
import type { Job, Outcome } from './types.js'
const out = (frame: unknown) => process.stdout.write(JSON.stringify(frame) + '\n')
const active = new Map<string, AbortController>()
const pending = new Set<Promise<void>>()
let archives = Promise.resolve()
const client = new Connection((reason) => out({ drain: reason }))
let worker: Worker | undefined
const bridges: (TcpServer | HttpServer)[] = []

// Inside the --unshare-net sandbox, bridge loopback proxy traffic and allowlisted
// local provider ports directly to the host-side EgressProxy Unix socket.
async function startEgressBridges() {
  const sockPath = process.env.OMEN_EGRESS_SOCK
  if (!sockPath) return
  const proxyBridge = createTcpServer((clientSock) => {
    const up = createConnection(sockPath)
    clientSock.on('error', () => up.destroy())
    up.on('error', () => clientSock.destroy())
    clientSock.pipe(up)
    up.pipe(clientSock)
  })
  await new Promise<void>((resolve, reject) => {
    proxyBridge.once('error', reject)
    proxyBridge.listen(0, '127.0.0.1', () => {
      proxyBridge.off('error', reject)
      resolve()
    })
  })
  bridges.push(proxyBridge)
  const addr = proxyBridge.address()
  const port = typeof addr === 'object' && addr ? addr.port : 0
  const proxyUrl = 'http://127.0.0.1:' + port
  process.env.HTTP_PROXY = proxyUrl
  process.env.http_proxy = proxyUrl
  process.env.HTTPS_PROXY = proxyUrl
  process.env.https_proxy = proxyUrl
  process.env.NO_PROXY = '127.0.0.1,localhost,::1'
  process.env.no_proxy = '127.0.0.1,localhost,::1'
  delete process.env.ALL_PROXY
  delete process.env.all_proxy

  const localPorts = (process.env.OMEN_LOCAL_PORTS ?? '')
    .split(',')
    .map((s) => Number(s.trim()))
    .filter((n) => Number.isInteger(n) && n >= 1024 && n <= 65535)
  for (const localPort of localPorts) {
    const fwd = createHttpServer((req, res) => {
      const headers = { ...req.headers, host: '127.0.0.1:' + localPort }
      const upReq = httpRequest(
        {
          socketPath: sockPath,
          method: req.method,
          path: 'http://127.0.0.1:' + localPort + (req.url ?? '/'),
          headers,
        },
        (upRes) => {
          res.writeHead(upRes.statusCode ?? 502, upRes.headers)
          res.flushHeaders()
          upRes.pipe(res)
        },
      )
      upReq.on('error', () => {
        if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' })
        res.end('Local provider bridge unavailable')
      })
      res.on('close', () => {
        if (!res.writableFinished) upReq.destroy()
      })
      req.pipe(upReq)
    })
    await new Promise<void>((resolve, reject) => {
      fwd.once('error', reject)
      fwd.listen(localPort, '127.0.0.1', () => {
        fwd.off('error', reject)
        resolve()
      })
    })
    bridges.push(fwd)
  }
}

async function snapshot(job: Job, sid: string, timeoutMs: number): Promise<Buffer> {
  if (timeoutMs <= 50) throw Error('Archive deadline exceeded')
  const w = (worker ??= new Worker(new URL('./archive-worker.js', import.meta.url)))
  return new Promise((resolve, reject) => {
    const abort = () => {
      cleanup()
      worker = undefined
      void w.terminate()
      reject(Error('Archive unavailable'))
    }
    const complete = (bytes: Uint8Array | null) => {
      cleanup()
      if (!bytes) reject(Error('No session data'))
      else resolve(Buffer.from(bytes.buffer))
    }
    const timer = setTimeout(abort, timeoutMs)
    const cleanup = () => {
      clearTimeout(timer)
      w.off('message', complete)
      w.off('error', abort)
      w.off('exit', abort)
    }
    w.once('message', complete)
    w.once('error', abort)
    w.once('exit', abort)
    w.postMessage({ job, sid, endpoint: client.archiveEndpoint() })
  })
}
async function archiveAsync(j: Job, sid: string, deadline: number) {
  try {
    const remainingMs = deadline - Date.now()
    const data = await snapshot(j, sid, remainingMs)
    for (let i = 0; i < data.length; i += 196608) {
      if (!out({ attempt: j.attempt, archive: data.subarray(i, i + 196608).toString('base64') }))
        await once(process.stdout, 'drain')
      await yieldLoop()
    }
    out({ attempt: j.attempt, archiveDone: true, resumable: true })
  } catch {
    out({
      attempt: j.attempt,
      archiveDone: true,
      resumable: false,
      sessionWarning: 'Native session could not be archived',
    })
  }
}
async function turn(job: Job, ctrl: AbortController) {
  const attempt = job.attempt
  try {
    try {
      restoreSession(job)
    } catch (e) {
      out({ attempt, outcome: prepareFailure(e) })
      return
    }
    const outcome: Outcome = await client.run(
      job,
      (event) => out({ attempt, event }),
      () => out({ attempt, started: true }),
      ctrl.signal,
    )
    // Emit outcome IMMEDIATELY off the archiving critical path!
    out({ attempt, outcome })
    // Queue native session archiving asynchronously under one unified 10s absolute deadline.
    if (outcome.session && !job.workspace.writer && !outcome.fault) {
      const sid = outcome.session
      const deadline = Date.now() + 10000
      const bg = (archives = archives.then(() => {
        if (Date.now() + 50 < deadline) return archiveAsync(job, sid, deadline)
        out({
          attempt,
          archiveDone: true,
          resumable: false,
          sessionWarning: 'Archive queue expired',
        })
      }))
      pending.add(bg)
      void bg.finally(() => pending.delete(bg))
    }
  } catch (e) {
    out({ attempt, outcome: { answer: '', fault: 'transport', uncertain: true, reason: err(e) } })
  } finally {
    active.delete(attempt)
  }
}
try {
  await startEgressBridges()
  out({ ready: true })
  for await (const line of createInterface({ input: process.stdin })) {
    const job = JSON.parse(line)
    if (job.cancel) {
      active.get(job.cancel)?.abort()
      continue
    }
    if (active.has(job.attempt) || active.size >= 16) throw Error('Invalid engine admission')
    const ctrl = new AbortController()
    active.set(job.attempt, ctrl)
    const task = turn(job, ctrl)
    pending.add(task)
    void task.finally(() => pending.delete(task))
  }
  while (pending.size) await Promise.all([...pending])
} finally {
  for (const b of bridges) b.close()
  await worker?.terminate()
  await client.close()
}
