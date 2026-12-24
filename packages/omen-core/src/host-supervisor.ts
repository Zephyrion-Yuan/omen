import { createServer, type Socket } from 'node:net'
import { createInterface } from 'node:readline'
import { join } from 'node:path'
import { appendFileSync, readFileSync, writeFileSync, existsSync, chmodSync } from 'node:fs'
import {
  dir,
  portable,
  atomic,
  atomicFast,
  writeExclusiveDurable,
  check,
  hash,
  json,
  err,
  prepareFailure,
  privateDir,
  socketDir,
  state,
} from './paths.js'
import { domain, eligible, socketPath, unit } from './pool.js'
import { loadCached, clearLoadCache } from './registry.js'
import { generation } from './profiles.js'
import { authorized } from './fingerprints.js'
import { kernelLock, resources, verifyWorkspace } from './work.js'
import { tryPermit } from './resources.js'
import { execute } from './sandbox.js'
import { SharedBox } from './shared-box.js'
import type { Job, Outcome } from './types.js'

// Keep Reader cold-start graph lean: lazily load Writer verification (`supervisor.js`)
// only when a Writer attempt actually needs post-turn verification.
async function finalizeOutcome(j: Job, result: Outcome, ctrl: AbortController): Promise<Outcome> {
  if (!j.workspace.writer) {
    let out = result
    if ((out.deniedOps ?? 0) > 0 && !out.fault) {
      out = {
        ...out,
        fault: 'policy',
        verified: false,
        verifiedDigest: undefined,
        reason: out.reason ?? 'Tool action denied by policy',
      }
    }
    if (!out.fault) {
      if (!out.answer.trim()) out = { ...out, fault: 'task', reason: 'Empty result' }
      else out = { ...out, verified: (out.deniedOps ?? 0) === 0 }
    }
    return out
  }
  const { verifyResult } = await import('./supervisor.js')
  return verifyResult(j, result, ctrl)
}

process.umask(0o077)
const id = process.argv[2],
  valid = (s: string) => /^[a-f0-9-]{36}$/.test(s)
check(valid(id), 'Invalid host')
const root = dir(id),
  seed: Job = json(join(root, 'job'))
check(seed.hostId === id && seed.attempt === id, 'Invalid host assignment')
const group = portable
  ? 'process:' + process.pid + ':' + id
  : readFileSync('/proc/self/cgroup', 'utf8').trim().split('::')[1]
check(portable || group.endsWith('/' + unit(id)), 'Invalid host cgroup')
// Exclusive, durable launch fence (file + parent dir fsync). A repeated systemd/portable
// start cannot replace a live owner or replay a previously claimed attempt.
writeExclusiveDurable(join(root, 'owner'), group)
const active = new Map<string, AbortController>()
const lifetime = new AbortController()
const history: string[] = []
let peer: Socket | undefined,
  box: Promise<SharedBox> | undefined,
  draining = false,
  closed = false,
  finishing = false
let idle: ReturnType<typeof tryPermit>, expiry: NodeJS.Timeout | undefined
const shared = eligible(seed),
  width = seed.width ?? 1
const born = Date.now()
const expires = born + Math.max(seed.timeout + 120000, 3600000)

function checkPolicy() {
  try {
    const cfg = loadCached().cfg
    if (
      !authorized(cfg, seed) ||
      Date.now() + seed.timeout >= expires ||
      (seed.repo.network && seed.generation !== generation(seed.repo, seed.endpoint)) ||
      (idle && (idle.slot >= cfg.admission.maxIdleHosts || !cfg.repos[seed.repoKey!]?.warmMs))
    )
      drain('Host generation or policy changed')
    if (!active.size && !idle && Date.now() > born + 60000) drain('Unclaimed host')
  } catch {
    drain('Registry unavailable')
  }
}

const server = createServer((conn) => {
  const input = createInterface({ input: conn, crlfDelay: Infinity })
  const disconnect = () => {
    if (peer === conn) peer = undefined
    conn.destroy()
  }
  input.on('error', disconnect)
  conn.on('error', disconnect)
  conn.on('close', () => {
    if (peer === conn) peer = undefined
  })
  input.on('line', (line) => {
    try {
      const m = JSON.parse(line)
      if (m.op === 'attach') {
        peer?.destroy()
        peer = conn
        check(
          Number.isSafeInteger(m.after) && m.after >= 0 && m.after <= history.length,
          'Invalid host cursor',
        )
        for (const entry of history.slice(m.after)) conn.write(entry)
        conn.write(JSON.stringify({ sync: history.length }) + '\n')
        event('attached', undefined, String(m.after))
      } else if (conn === peer) {
        if (m.op === 'drain') drain('Retired by scheduler')
        if (m.op === 'policy_changed') {
          clearLoadCache()
          checkPolicy()
        }
        if (valid(m.attempt)) {
          if (m.op === 'cancel') active.get(m.attempt)?.abort()
          if (m.op === 'submit')
            void accept(m.attempt).catch((e) => {
              drain(err(e))
              lifetime.abort()
            })
        }
      }
    } catch {
      conn.destroy()
    }
  })
})
function event(
  kind: string,
  attempt?: string,
  reason?: string,
  session?: string,
  turn?: string,
  resumable?: boolean,
) {
  const line =
    JSON.stringify({
      seq: history.length + 1,
      kind,
      attempt,
      reason,
      session,
      turn,
      ...(resumable !== undefined ? { resumable } : {}),
      at: Date.now(),
    }) + '\n'
  appendFileSync(join(root, 'host-events'), line)
  history.push(line)
  if (peer?.writable) peer.write(line)
}
async function finish() {
  if (active.size || closed || finishing) return
  finishing = true
  clearTimeout(expiry)
  idle?.release()
  clearInterval(monitor)
  // Let any in-flight background native-session archives complete before closing the sandbox.
  if (box) {
    try {
      const b = await box
      await b.waitForArchives(10000)
    } catch {}
  }
  if (active.size || closed) {
    finishing = false
    return
  }
  closed = true
  event('closed')
  server.close()
  peer?.end()
  if (box) {
    await box.then(
      (b) => b.dispose(),
      () => {},
    )
  }
  setTimeout(() => {
    lifetime.abort()
    peer?.destroy()
  }, 2000).unref()
}
function drain(reason: string) {
  if (!draining) {
    draining = true
    event('draining', undefined, reason)
  }
  void finish()
}
function standby(j: Job) {
  if (active.size || closed) return
  if (!shared || draining || !j.repo.warmMs) return drain('Host retired')
  idle = tryPermit('idle', loadCached().cfg.admission.maxIdleHosts)
  if (!idle) return drain('Idle limit')
  expiry = setTimeout(() => drain('Idle timeout'), j.repo.warmMs)
}
function finalizeAttempt(a: string, j: Job, rawResult: Outcome, claimedAt: number) {
  const folder = dir(a)
  const { transcript, ...slim } = rawResult
  if (transcript) atomicFast(join(folder, 'transcript'), transcript)
  const now = Date.now()
  const timings = {
    ...(slim.timings ?? {}),
    ...(j.submittedAt && j.admittedAt ? { queueMs: Math.max(0, j.admittedAt - j.submittedAt) } : {}),
    ...(j.admittedAt ? { dispatchMs: Math.max(0, claimedAt - j.admittedAt) } : {}),
    totalMs: Math.max(0, now - (j.submittedAt ?? j.admittedAt ?? claimedAt)),
  }
  const finalResult: Outcome = { ...slim, timings }
  atomicFast(join(folder, 'answer'), finalResult.answer)
  atomic(join(folder, 'result'), JSON.stringify(finalResult))
}
async function accept(a: string) {
  const folder = dir(a)
  if (closed || active.has(a) || existsSync(join(folder, 'claimed'))) return
  const j: Job = json(join(folder, 'job'))
  check(
    j.attempt === a &&
      j.hostId === id &&
      (a === id || (shared && eligible(j) && domain(j) === domain(seed))),
    'Host domain mismatch',
  )
  clearTimeout(expiry)
  idle?.release()
  idle = undefined
  const claimedAt = Date.now()
  writeExclusiveDurable(join(folder, 'claimed'), id)
  atomicFast(join(folder, 'cgroup'), group)
  writeFileSync(join(folder, 'operations'), '', { flag: 'wx' })
  const ctrl = new AbortController()
  active.set(a, ctrl)
  event('claimed', a)
  let watchdog: NodeJS.Timeout | undefined,
    dispatched = false,
    earlyFinalized = false
  const timer = setTimeout(() => ctrl.abort(), j.timeout)
  ctrl.signal.addEventListener(
    'abort',
    () => {
      if (earlyFinalized) return
      watchdog = setTimeout(() => {
        drain('Interrupt did not reach terminal state')
        watchdog = setTimeout(() => lifetime.abort(), 5000)
      }, 4000)
    },
    { once: true },
  )
  let result: Outcome
  try {
    check(!draining && active.size <= width && authorized(loadCached().cfg, j), 'Revoked or full host')
    check(!j.repo.network || j.generation === generation(j.repo, j.endpoint), 'Stale generation')
    for (const key of resources(j.workspace)) kernelLock(join(state, 'lock-' + hash(key)))
    verifyWorkspace(j)
    check(!existsSync(join(folder, 'stop')), 'Cancelled before start')
    if (shared) {
      box ??= SharedBox.start(seed, lifetime.signal, drain)
      const b = await box
      dispatched = true
      result = await b.run(
        j,
        ctrl.signal,
        () => event('ready', a),
        (sid, turn) => event('binding', a, undefined, sid, turn),
        (resumable, warning) => event('archived', a, warning, undefined, undefined, resumable),
      )
      if (ctrl.signal.aborted && !result.fault)
        result = { ...result, fault: 'task', reason: 'Cancelled or timed out' }
      result = await finalizeOutcome(j, result, ctrl)
    } else {
      dispatched = true
      // For non-shared readers (e.g. Agy / resume), emit answer + result immediately when
      // outcome arrives so the caller is never blocked by post-turn session archiving.
      result = await execute(
        j,
        false,
        ctrl.signal,
        () => event('ready', a),
        !j.workspace.writer
          ? (earlyOutcome) => {
              if (earlyFinalized || ctrl.signal.aborted) return
              const checked: Outcome =
                (earlyOutcome.deniedOps ?? 0) > 0 && !earlyOutcome.fault
                  ? { ...earlyOutcome, fault: 'policy', verified: false, reason: earlyOutcome.reason ?? 'Tool action denied by policy' }
                  : !earlyOutcome.fault && !earlyOutcome.answer.trim()
                    ? { ...earlyOutcome, fault: 'task', reason: 'Empty result' }
                    : !earlyOutcome.fault
                      ? { ...earlyOutcome, verified: true }
                      : earlyOutcome
              earlyFinalized = true
              clearTimeout(timer)
              clearTimeout(watchdog)
              finalizeAttempt(a, j, checked, claimedAt)
              event('finished', a)
            }
          : undefined,
        (resumable, warning) => event('archived', a, warning, undefined, undefined, resumable),
      )
      if (!earlyFinalized) {
        if (ctrl.signal.aborted && !result.fault)
          result = { ...result, fault: 'task', reason: 'Cancelled or timed out' }
        result = await finalizeOutcome(j, result, ctrl)
      }
    }
  } catch (e) {
    const msg = err(e)
    if (!dispatched && msg.includes('ENV_FINGERPRINT_CHANGED')) {
      drain('Environment fingerprint changed during host start')
      result = { answer: '', fault: 'environment_changed', uncertain: false, reason: msg }
    } else {
      result = dispatched
        ? { answer: '', fault: 'crash', uncertain: true, reason: msg }
        : prepareFailure(e)
      if (!dispatched && box) drain('Sandbox preparation failed')
    }
  } finally {
    clearTimeout(timer)
    clearTimeout(watchdog)
  }
  if (!earlyFinalized) {
    finalizeAttempt(a, j, result, claimedAt)
    event('finished', a)
  }
  active.delete(a)
  standby(j)
}
const monitor = setInterval(checkPolicy, 5000)
process.once('SIGTERM', () => {
  drain('Stopping')
  for (const c of active.values()) c.abort()
  lifetime.abort()
})
privateDir(socketDir)
server.listen(socketPath(id), () => {
  chmodSync(socketPath(id), 0o600)
  event('listening')
})
