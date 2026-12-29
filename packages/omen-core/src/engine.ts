import { createInterface } from 'node:readline'
import { createServer as createTcpServer, createConnection, type Server as TcpServer } from 'node:net'
import { createServer as createHttpServer, request as httpRequest, type Server as HttpServer } from 'node:http'
import { join } from 'node:path'
import { Connection } from './adapters/engines.js'
import { Worker } from 'node:worker_threads'
import { restoreSession } from './sessions.js'
import { once } from 'node:events'
import { setImmediate as yieldLoop } from 'node:timers/promises'
import { err, prepareFailure } from './paths.js'
import { MAX_MUX_WIDTH } from './limits-const.js'
import type { Job, Outcome } from './types.js'
process.env.OMEN_GEMINI_DATA_DIR ||=
  process.platform === 'darwin'
    ? join(process.env.TMPDIR || '/tmp', 'omen-gemini-state')
    : '/tmp/omen-gemini-state'
const MAX_ENGINE_FRAME_CHARS = 7_500_000
const out = (frame: unknown): boolean => {
  let line = JSON.stringify(frame)
  if (
    line.length > MAX_ENGINE_FRAME_CHARS &&
    frame &&
    typeof frame === 'object' &&
    'attempt' in frame &&
    'outcome' in frame
  ) {
    const f = frame as { attempt: unknown; outcome: Record<string, any> | undefined }
    const o = f.outcome && typeof f.outcome === 'object' ? f.outcome : undefined
    const safeOutcome: Record<string, any> = {
      answer: '',
      fault: 'task',
      reason: 'OUTPUT_TOO_LARGE: serialized outcome exceeds transport frame limit',
      ...(o?.webUrl ? { webUrl: o.webUrl } : {}),
      ...(o?.contextEvidence ? { contextEvidence: o.contextEvidence } : {}),
    }
    line = JSON.stringify({ attempt: f.attempt, outcome: safeOutcome })
    if (line.length > MAX_ENGINE_FRAME_CHARS) {
      delete safeOutcome.contextEvidence
      line = JSON.stringify({ attempt: f.attempt, outcome: safeOutcome })
    }
    if (line.length > MAX_ENGINE_FRAME_CHARS) {
      line = JSON.stringify({
        attempt: f.attempt,
        outcome: {
          answer: '',
          fault: 'task',
          reason: 'OUTPUT_TOO_LARGE: serialized outcome exceeds transport frame limit',
        },
      })
    }
  }
  return process.stdout.write(line + '\n')
}
const active = new Map<string, AbortController>()
const pending = new Set<Promise<void>>()
const ARCHIVE_CONCURRENCY = 2
// Pre-allocation archive budgets:
// - Normal concurrent slots each cap raw input at 16 MiB (2 * 16 = 32 MiB max concurrent raw,
//   leaving ample headroom for JSON/Base64 serialization within the 64 MiB working budget).
// - If a stream/file crosses 16 MiB, it promotes in-place to exclusive 64 MiB once the sibling
//   worker drains; if BOTH workers request promotion simultaneously, the 2nd defers cleanly to an
//   exclusive queued retry within the same deadline so BOTH valid archives succeed!
const ARCHIVE_CONCURRENT_RAW_BYTES = 16 * 1024 * 1024
const ARCHIVE_FULL_RAW_BYTES = 64 * 1024 * 1024
const liveArchiveWorkers = new Set<Worker>()
const idleArchiveWorkers: Worker[] = []
type ArchiveQueueEntry = {
  deadline: number
  exclusive: boolean
  cancelled: boolean
  timer?: NodeJS.Timeout
  run: () => Promise<void>
  expire: () => void
}
const archiveQueue: ArchiveQueueEntry[] = []
const promoteWaiters: Array<() => void> = []
let archiveActive = 0
let archiveExclusiveOwner = false
let hostWidth: number | undefined
const client = new Connection((reason) => out({ drain: reason }))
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

function acquireArchiveWorker(): Worker {
  const existing = idleArchiveWorkers.pop()
  if (existing) return existing
  const w = new Worker(new URL('./archive-worker.js', import.meta.url))
  // Lifetime error listener prevents unhandled worker errors during teardown races.
  w.on('error', () => {})
  w.once('exit', () => {
    liveArchiveWorkers.delete(w)
    const idx = idleArchiveWorkers.indexOf(w)
    if (idx >= 0) idleArchiveWorkers.splice(idx, 1)
  })
  liveArchiveWorkers.add(w)
  return w
}
function releaseArchiveWorker(w: Worker) {
  if (liveArchiveWorkers.has(w) && idleArchiveWorkers.length < ARCHIVE_CONCURRENCY) {
    idleArchiveWorkers.push(w)
  } else {
    liveArchiveWorkers.delete(w)
    void w.terminate().catch(() => {})
  }
}
async function terminateArchiveWorker(w: Worker) {
  const idx = idleArchiveWorkers.indexOf(w)
  if (idx >= 0) idleArchiveWorkers.splice(idx, 1)
  liveArchiveWorkers.delete(w)
  try {
    await w.terminate()
  } catch {}
}
function grantPromotions() {
  // Only promote when no other worker is active (strict 64 MiB aggregate raw cap).
  if (archiveExclusiveOwner || archiveActive !== 1 || !promoteWaiters.length) return
  archiveExclusiveOwner = true
  const grant = promoteWaiters.shift()!
  grant()
}
function drainArchiveQueue() {
  grantPromotions()
  while (archiveQueue.length && !archiveExclusiveOwner && !promoteWaiters.length) {
    const head = archiveQueue[0]
    if (head.cancelled) {
      archiveQueue.shift()
      continue
    }
    if (head.exclusive) {
      if (archiveActive > 0) break
    } else if (archiveActive >= ARCHIVE_CONCURRENCY) {
      break
    }
    const next = archiveQueue.shift()!
    if (next.timer) clearTimeout(next.timer)
    if (Date.now() + 50 >= next.deadline) {
      next.cancelled = true
      next.expire()
      continue
    }
    if (next.exclusive) archiveExclusiveOwner = true
    archiveActive++
    void next
      .run()
      .catch(() => {})
      .finally(() => {
        if (next.exclusive) archiveExclusiveOwner = false
        archiveActive--
        drainArchiveQueue()
      })
  }
}
function enqueueArchive(
  deadline: number,
  fn: () => Promise<void>,
  onExpire: () => void,
  exclusive = false,
): Promise<void> {
  return new Promise((resolve) => {
    const entry: ArchiveQueueEntry = {
      deadline,
      exclusive,
      cancelled: false,
      run: async () => {
        try {
          await fn()
        } finally {
          resolve()
        }
      },
      expire: () => {
        onExpire()
        resolve()
      },
    }
    const waitMs = Math.max(1, deadline - Date.now() - 50)
    entry.timer = setTimeout(() => {
      if (entry.cancelled) return
      const idx = archiveQueue.indexOf(entry)
      if (idx >= 0) {
        archiveQueue.splice(idx, 1)
        entry.cancelled = true
        entry.expire()
      }
    }, waitMs)
    entry.timer.unref?.()
    if (exclusive) archiveQueue.unshift(entry)
    else archiveQueue.push(entry)
    drainArchiveQueue()
  })
}
type SnapshotResult =
  | { ok: true; data: Buffer; ownsExclusive: boolean }
  | { ok: false; oversized: boolean; retryExclusive?: boolean }
async function snapshot(
  job: Job,
  sid: string,
  timeoutMs: number,
  maxBytes: number,
  alreadyExclusive = false,
): Promise<SnapshotResult> {
  if (timeoutMs <= 50) throw Error('Archive deadline exceeded')
  const w = acquireArchiveWorker()
  return new Promise((resolve, reject) => {
    let settled = false
    let ownsExclusive = false
    let promoteWaiter: (() => void) | undefined
    const clearPromoteWaiter = () => {
      if (promoteWaiter) {
        const idx = promoteWaiters.indexOf(promoteWaiter)
        if (idx >= 0) promoteWaiters.splice(idx, 1)
        promoteWaiter = undefined
      }
    }
    const releaseExclusive = () => {
      clearPromoteWaiter()
      if (ownsExclusive) {
        ownsExclusive = false
        archiveExclusiveOwner = false
      }
    }
    const onMessage = (msg: any) => {
      if (settled) return
      if (msg?.op === 'promote') {
        // Prevent deadlock if BOTH concurrent workers request promotion simultaneously: defer
        // the second requester to an exclusive queued retry (within the same deadline) so the
        // first promotes cleanly and BOTH valid archives succeed!
        if (promoteWaiters.length > 0 || archiveExclusiveOwner) {
          w.postMessage({ op: 'promoted', action: 'defer' })
          return
        }
        promoteWaiter = () => {
          promoteWaiter = undefined
          if (settled) {
            archiveExclusiveOwner = false
            return
          }
          ownsExclusive = true
          w.postMessage({ op: 'promoted', action: 'grant', maxBytes: ARCHIVE_FULL_RAW_BYTES })
        }
        promoteWaiters.push(promoteWaiter)
        grantPromotions()
        return
      }
      settled = true
      cleanup()
      releaseArchiveWorker(w)
      if (msg?.ok && msg.bytes) {
        // Transfer promoted exclusivity ownership to archiveAsync() so exclusivity holds until
        // the complete buffer finishes draining over stdout (matching queued exclusive retries).
        clearPromoteWaiter()
        const transferExclusive = ownsExclusive
        ownsExclusive = false
        resolve({
          ok: true,
          data: Buffer.from(msg.bytes.buffer, msg.bytes.byteOffset, msg.bytes.byteLength),
          ownsExclusive: transferExclusive,
        })
      } else {
        releaseExclusive()
        resolve({
          ok: false,
          oversized: Boolean(msg && !msg.ok && msg.oversized),
          retryExclusive: Boolean(msg && !msg.ok && msg.retryExclusive),
        })
      }
    }
    const onFail = () => {
      if (settled) return
      settled = true
      cleanup()
      releaseExclusive()
      // Await worker termination BEFORE rejecting so replacement cannot exceed concurrency.
      void terminateArchiveWorker(w).finally(() => reject(Error('Archive unavailable')))
    }
    const timer = setTimeout(onFail, timeoutMs)
    const cleanup = () => {
      clearTimeout(timer)
      w.off('message', onMessage)
      w.off('error', onFail)
      w.off('exit', onFail)
    }
    w.on('message', onMessage)
    w.once('error', onFail)
    w.once('exit', onFail)
    w.postMessage({
      job,
      sid,
      endpoint: client.archiveEndpoint(),
      maxBytes,
      canPromote: !alreadyExclusive,
    })
  })
}
async function waitDrainBefore(deadline: number): Promise<boolean> {
  const remaining = deadline - Date.now()
  if (remaining <= 0) return false
  const ac = new AbortController()
  const timer = setTimeout(() => ac.abort(), remaining)
  timer.unref?.()
  try {
    await once(process.stdout, 'drain', { signal: ac.signal })
    return true
  } catch {
    return false
  } finally {
    clearTimeout(timer)
  }
}
async function archiveAsync(
  j: Job,
  sid: string,
  deadline: number,
  exclusive = false,
): Promise<'done' | 'defer_exclusive'> {
  let holdsPromotedExclusive = false
  try {
    const remainingMs = deadline - Date.now()
    const res = await snapshot(
      j,
      sid,
      remainingMs,
      exclusive ? ARCHIVE_FULL_RAW_BYTES : ARCHIVE_CONCURRENT_RAW_BYTES,
      exclusive,
    )
    if (!res.ok) {
      if (res.retryExclusive && !exclusive && Date.now() + 50 < deadline) {
        return 'defer_exclusive'
      }
      throw Error(res.oversized ? 'Session archive exceeds 64 MiB limit' : 'No session data')
    }
    holdsPromotedExclusive = res.ownsExclusive
    const data = res.data
    for (let i = 0; i < data.length; i += 196608) {
      if (Date.now() >= deadline) throw Error('Archive transfer deadline exceeded')
      if (!out({ attempt: j.attempt, archive: data.subarray(i, i + 196608).toString('base64') })) {
        const drained = await waitDrainBefore(deadline)
        if (!drained) throw Error('Archive transfer deadline exceeded')
      }
      await yieldLoop()
    }
    out({ attempt: j.attempt, archiveDone: true, resumable: true })
    return 'done'
  } catch (e) {
    out({
      attempt: j.attempt,
      archiveDone: true,
      resumable: false,
      sessionWarning: err(e) || 'Native session could not be archived',
    })
    return 'done'
  } finally {
    if (holdsPromotedExclusive) archiveExclusiveOwner = false
  }
}
function scheduleArchive(job: Job, sid: string, deadline: number, exclusive = false) {
  const bg = enqueueArchive(
    deadline,
    async () => {
      const status = await archiveAsync(job, sid, deadline, exclusive)
      if (status === 'defer_exclusive') {
        // Release this concurrent slot immediately so the sibling promoter can proceed, then
        // run this archive exclusively once active count reaches 0 within the same deadline.
        scheduleArchive(job, sid, deadline, true)
      }
    },
    () => {
      out({
        attempt: job.attempt,
        archiveDone: true,
        resumable: false,
        sessionWarning: 'Archive queue expired',
      })
    },
    exclusive,
  )
  pending.add(bg)
  void bg.finally(() => pending.delete(bg))
}
async function turn(job: Job, ctrl: AbortController) {
  const attempt = job.attempt
  let submitted = false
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
      () => {
        submitted = true
        out({ attempt, started: true })
      },
      ctrl.signal,
    )
    // Emit outcome IMMEDIATELY off the archiving critical path!
    out({ attempt, outcome })
    // Queue native session archiving asynchronously under bounded parallelism and one 10s deadline.
    if (outcome.session && !job.workspace.writer && !outcome.fault) {
      scheduleArchive(job, outcome.session, Date.now() + 10000, false)
    }
  } catch (e) {
    // R47 P1-07: Any error thrown strictly before `started()` fires (turn/prompt submission) is
    // proven pre-submission — emit `prepareFailure` so reservations refund with zero billing!
    out({
      attempt,
      outcome: !submitted
        ? prepareFailure(e)
        : { answer: '', fault: 'transport', uncertain: true, reason: err(e) },
    })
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
    const requestedWidth = Number(job.width ?? 1)
    if (
      !Number.isInteger(requestedWidth) ||
      requestedWidth < 1 ||
      requestedWidth > MAX_MUX_WIDTH
    )
      throw Error('Invalid engine width')
    if (hostWidth === undefined) hostWidth = requestedWidth
    else if (requestedWidth !== hostWidth) throw Error('Engine width contract changed')
    if (active.has(job.attempt) || active.size >= hostWidth)
      throw Error('Invalid engine admission')
    const ctrl = new AbortController()
    active.set(job.attempt, ctrl)
    const task = turn(job, ctrl)
    pending.add(task)
    void task.finally(() => pending.delete(task))
  }
  while (pending.size) await Promise.all([...pending])
} finally {
  for (const entry of archiveQueue.splice(0)) {
    entry.cancelled = true
    if (entry.timer) clearTimeout(entry.timer)
  }
  for (const b of bridges) b.close()
  await Promise.all([...liveArchiveWorkers].map((w) => terminateArchiveWorker(w)))
  await client.close()
}
