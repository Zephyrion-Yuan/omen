import { createServer, type Socket } from 'node:net'
import { createInterface } from 'node:readline'
import { join } from 'node:path'
import {
  closeSync,
  constants,
  fstatSync,
  openSync,
  readFileSync,
  rmSync,
  writeFileSync,
  writeSync,
  existsSync,
  chmodSync,
} from 'node:fs'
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
import { generation, isTransientGitSubprocessError } from './profiles.js'
import { authorized } from './fingerprints.js'
import { kernelLock, resources, statStamp, verifyWorkspace } from './work.js'
import { tryPermit } from './resources.js'
import { execute } from './sandbox.js'
import { captureGeminiHostPatch, isCodeReviewRole } from './gemini-context.js'
import { SharedBox } from './shared-box.js'
import type { Job, Outcome } from './types.js'

function enforceGeminiContextEvidence(j: Job, out: Outcome): Outcome {
  const needsContext =
    (isCodeReviewRole(j.role) && !j.session) ||
    Boolean(j.requireContext) ||
    Boolean(j.expectedWriter)
  if (j.workspace.writer || j.endpoint.engine !== 'gemini' || out.fault || !needsContext) {
    return out
  }
  const ev = out.contextEvidence
  const valid =
    Boolean(ev) &&
    Array.isArray(ev?.files) &&
    (ev.files.length > 0 || (typeof ev.gitDiffBytes === 'number' && ev.gitDiffBytes > 0)) &&
    !ev.truncated
  if (!valid) {
    return {
      ...out,
      fault: 'task',
      verified: false,
      verifiedDigest: undefined,
      reason: 'GEMINI_CONTEXT_EVIDENCE_MISSING: review completed without verified context delivery',
    }
  }
  return out
}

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
      else {
        out = enforceGeminiContextEvidence(j, out)
        if (!out.fault) {
          if (j.expectedWriter) {
            try {
              check(Boolean(j.readerView), 'Missing frozen reader view')
              verifyWorkspace(j)
            } catch (e) {
              return {
                ...out,
                verified: false,
                verifiedDigest: undefined,
                reason:
                  'WRITER_CHECKPOINT_MISMATCH: ' + (e instanceof Error ? e.message : String(e)),
              }
            }
          }
          out = { ...out, verified: (out.deniedOps ?? 0) === 0 }
        }
      }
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
const stalledAborts = new Set<string>()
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
              // R46 P1-08: Never abort `lifetime` (which terminates unrelated healthy multiplexed
              // siblings!) when a single lane hits a per-attempt filesystem error; drain gracefully
              // while `active.size > 0` so healthy siblings finish cleanly!
              drain(err(e))
              if (!shared || active.size === 0) lifetime.abort()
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
  // R47 P1-08, R48 P1-08 & R48 P1-12: Open `host-events` nonblockingly (`O_NONBLOCK | O_NOFOLLOW`
  // + `fstatSync` regular-file check) so a FIFO can never stall the supervisor. On append failure,
  // NEVER emit a synthetic frame with `seq = history.length + 1` (which would advance HostManager's
  // cursor past `history.length` and break reconnect/replay!); simply mark `draining = true`!
  let fd = -1
  try {
    fd = openSync(
      join(root, 'host-events'),
      constants.O_WRONLY | constants.O_CREAT | constants.O_APPEND | constants.O_NOFOLLOW | (constants.O_NONBLOCK ?? 0),
      0o600,
    )
    check(fstatSync(fd).isFile(), 'Non-regular host-events path')
    const buf = Buffer.from(line, 'utf8')
    for (let off = 0; off < buf.length; ) off += writeSync(fd, buf, off, buf.length - off)
  } catch (e) {
    console.error('Host event append failed (' + kind + '):', err(e))
    if (kind !== 'draining' && kind !== 'closed') {
      draining = true
      void finish()
    }
    // R49 P1-09: Emit a cursorless out-of-band control frame (NO `seq` field!) so HostManager
    // immediately marks this host `draining` and releases any rejected attempt without corrupting
    // the persisted replay cursor!
    if (peer?.writable && (kind === 'draining' || kind === 'rejected_draining' || draining)) {
      try {
        peer.write(
          JSON.stringify({
            control: 'draining',
            ...(kind === 'rejected_draining' && attempt ? { attempt } : {}),
            reason: reason ?? 'Host event log write failed: ' + err(e),
          }) + '\n',
        )
      } catch {}
    }
    return
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
    }
  }
  history.push(line)
  if (peer?.writable) {
    try {
      peer.write(line)
    } catch {}
  }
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
function finalizeAttempt(
  a: string,
  j: Job,
  rawResult: Outcome,
  claimedAt: number,
  onResultPublished?: () => void,
) {
  const folder = dir(a)
  const { transcript, ...slim } = rawResult
  // R48 P1-11: Auxiliary artifact failures (`transcript`, `answer`, e.g. directory collision)
  // MUST NOT prevent publishing the authoritative durable `result` file with billing/outcome!
  if (transcript) {
    try {
      atomicFast(join(folder, 'transcript'), transcript)
    } catch (e) {
      console.error('Failed to write transcript artifact for ' + a + ':', err(e))
    }
  }
  const now = Date.now()
  const timings = {
    ...(slim.timings ?? {}),
    ...(j.submittedAt && j.admittedAt ? { queueMs: Math.max(0, j.admittedAt - j.submittedAt) } : {}),
    ...(j.admittedAt ? { dispatchMs: Math.max(0, claimedAt - j.admittedAt) } : {}),
    totalMs: Math.max(0, now - (j.submittedAt ?? j.admittedAt ?? claimedAt)),
  }
  const finalResult: Outcome = { ...slim, timings }
  try {
    atomicFast(join(folder, 'answer'), finalResult.answer)
  } catch (e) {
    console.error('Failed to write answer artifact for ' + a + ':', err(e))
  }
  atomic(join(folder, 'result'), JSON.stringify(finalResult), onResultPublished)
}
async function accept(a: string) {
  const folder = dir(a)
  // R43 P1-04 & R44 P2-12: Reject submissions arriving while already `draining` BEFORE creating
  // `claimed` / `cgroup`, and emit `rejected_draining` so `HostManager` clears `link.sent` and
  // refunds/requeues the lane immediately instead of waiting for unrelated siblings to finish!
  if (closed || active.has(a) || existsSync(join(folder, 'claimed'))) return
  if (draining) {
    event('rejected_draining', a, 'Host draining')
    return
  }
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
  const ctrl = new AbortController()
  active.set(a, ctrl)
  // R43 P1-03, R47 P1-09 & R48 P1-09: Guard `writeExclusiveDurable(claimed)`, `cgroup`,
  // `operations`, and `event('claimed')` inside `try/catch` + `finally` so even a partial claim
  // (file created, then fsync fails) publishes a durable `prepareFailure` instead of stranding
  // `claimed` without a result!
  let watchdog: NodeJS.Timeout | undefined,
    timer: NodeJS.Timeout | undefined,
    dispatched = false,
    earlyFinalized = false
  let hostPreparedDiffPath: string | undefined
  try {
    let result: Outcome
    let executedOutcome: Outcome | undefined
    try {
      try {
        writeExclusiveDurable(join(folder, 'claimed'), id)
      } catch (claimErr: any) {
        if (claimErr?.code === 'EEXIST') return
        throw claimErr
      }
      event('claimed', a)
      timer = setTimeout(() => ctrl.abort(), j.timeout)
      ctrl.signal.addEventListener(
        'abort',
        () => {
          if (earlyFinalized) return
          watchdog = setTimeout(() => {
            drain('Interrupt did not reach terminal state')
            watchdog = setTimeout(() => {
              // R47 P1-06: On a shared multiplexed host, wait for unrelated healthy siblings to
              // drain instead of aborting the whole sandbox while healthy lanes are still active!
              stalledAborts.add(a)
              if (!shared || active.size <= stalledAborts.size) lifetime.abort()
            }, 5000)
          }, 4000)
        },
        { once: true },
      )
      atomicFast(join(folder, 'cgroup'), group)
      writeFileSync(join(folder, 'operations'), '', { flag: 'wx' })
      check(!draining && active.size <= width && authorized(loadCached().cfg, j), 'Revoked or full host')
      if (j.endpoint.engine === 'gemini')
        check(
          !j.workspace.writer && j.repo.network,
          'Gemini engine is read-only and requires network authorization',
        )
      check(!j.repo.network || j.generation === generation(j.repo, j.endpoint), 'Stale generation')
      for (const key of resources(j.workspace)) kernelLock(join(state, 'lock-' + hash(key)))
      if (!j.workspace.writer && j.expectedWriter) {
        check(Boolean(j.readerView), 'FROZEN_READER_VIEW_CORRUPT: missing frozen reader view')
      }
      verifyWorkspace(j)
      if (!j.workspace.writer && j.readerView?.depStamps?.length) {
        check(
          j.readerView.depStamps.every((s) => statStamp(s.path) === s.stamp),
          'ENV_FINGERPRINT_CHANGED: host dependency directory changed before sandbox launch',
        )
      }
      check(!existsSync(join(folder, 'stop')), 'Cancelled before start')
      let geminiPrepError: unknown
      if (
        j.endpoint.engine === 'gemini' &&
        (j.context?.gitDiff || j.context?.includeWriterDiff)
      ) {
        try {
          const captured = captureGeminiHostPatch({
            repoPath: j.repo.path,
            workspacePath: j.readerView?.path ?? j.workspace.path,
            hasGit: j.workspace.kind === 'git' || existsSync(join(j.repo.path, '.git')),
            context: j.context,
            expectedWriter: j.expectedWriter,
            frozenGit: j.readerView?.frozenGit,
          })
          if (captured) {
            const hostInputsDir = privateDir(join(dir(j.hostId || j.attempt), 'gemini-inputs'))
            const diffFile = join(hostInputsDir, j.attempt + '.diff')
            rmSync(diffFile, { force: true })
            hostPreparedDiffPath = diffFile
            writeFileSync(diffFile, captured.diff, { mode: 0o600, flag: 'wx' })
            j.preparedDiffPath = join(
              process.platform === 'darwin' ? hostInputsDir : '/run/omen/gemini-inputs',
              j.attempt + '.diff',
            )
            j.preparedDiffSha256 = captured.sha256
            j.preparedDiffSource = captured.source
            j.preparedDiffBytes = captured.bytes
          }
        } catch (e) {
          geminiPrepError = e
        }
      }
      if (geminiPrepError !== undefined) {
        result = prepareFailure(geminiPrepError)
      } else if (shared) {
        box ??= SharedBox.start(seed, lifetime.signal, drain)
        const b = await box
        // R44 P1-06: If cancelled while awaiting `SharedBox.start()`, no prompt was submitted —
        // return `prepareFailure` so reservations refund cleanly with zero provider charge!
        if (ctrl.signal.aborted) {
          result = prepareFailure('Cancelled before engine submission')
        } else {
          dispatched = true
          result = await b.run(
            j,
            ctrl.signal,
            () => event('ready', a),
            (sid, turn) => event('binding', a, undefined, sid, turn),
            (resumable, warning) => event('archived', a, warning, undefined, undefined, resumable),
          )
          executedOutcome = result
          if (!result.prepareFailed) {
            if (ctrl.signal.aborted && !result.fault)
              result = { ...result, fault: 'task', reason: 'Cancelled or timed out' }
            result = await finalizeOutcome(j, result, ctrl)
          }
        }
      } else {
        dispatched = true
        // For non-shared readers (e.g. resume), emit answer + result immediately when
        // outcome arrives so the caller is never blocked by post-turn session archiving.
        result = await execute(
          j,
          false,
          ctrl.signal,
          () => event('ready', a),
          !j.workspace.writer
            ? (earlyOutcome) => {
                if (earlyFinalized || ctrl.signal.aborted) return
                let checked: Outcome =
                  (earlyOutcome.deniedOps ?? 0) > 0 && !earlyOutcome.fault
                    ? { ...earlyOutcome, fault: 'policy', verified: false, reason: earlyOutcome.reason ?? 'Tool action denied by policy' }
                    : !earlyOutcome.fault && !earlyOutcome.answer.trim()
                      ? { ...earlyOutcome, fault: 'task', reason: 'Empty result' }
                      : !earlyOutcome.fault
                        ? { ...earlyOutcome, verified: true }
                        : earlyOutcome
                checked = enforceGeminiContextEvidence(j, checked)
                if (!checked.fault && checked.verified && j.expectedWriter) {
                  try {
                    check(Boolean(j.readerView), 'Missing frozen reader view')
                    verifyWorkspace(j)
                  } catch (e) {
                    checked = {
                      ...checked,
                      verified: false,
                      verifiedDigest: undefined,
                      reason:
                        'WRITER_CHECKPOINT_MISMATCH: ' + (e instanceof Error ? e.message : String(e)),
                    }
                  }
                }
                // R43 P1-05, R44 P1-07 & R45 P1-09: Flip `earlyFinalized = true` inside `atomic()`'s
                // `onRenamed` callback (the EXACT instant `renameSync(tmp, result)` publishes the
                // result!) so even a post-rename parent-dir fsync failure can NEVER cause normal
                // finalization to overwrite an already-published durable result!
                try {
                  finalizeAttempt(a, j, checked, claimedAt, () => {
                    earlyFinalized = true
                    clearTimeout(timer)
                    clearTimeout(watchdog)
                  })
                  try {
                    event('finished', a)
                  } catch {}
                } catch {}
              }
            : undefined,
          (resumable, warning) => event('archived', a, warning, undefined, undefined, resumable),
        )
        executedOutcome = result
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
      } else if (!dispatched && !executedOutcome && isTransientGitSubprocessError(e)) {
        // R54 P1-02: Preserve retryable pre-dispatch outcome when host-side workspace/manifest
        // verification hits a transient FS error (`EIO`/`EMFILE`) instead of failing permanently
        // via ordinary `prepareFailure` and releasing writer workspace leases!
        if (box) drain('Transient filesystem error during sandbox preparation')
        result = {
          answer: '',
          fault: 'environment_changed',
          uncertain: false,
          reason: 'TRANSIENT_PREPARE_FS_ERROR: ' + msg,
        }
      } else if (executedOutcome) {
        // R41 P1-03: Preserve completed provider accounting (measuredMicroUsd, usage, session,
        // original fault/delay) when post-execution verification throws!
        result = {
          ...executedOutcome,
          fault: executedOutcome.fault ?? 'crash',
          verified: false,
          verifiedDigest: undefined,
          uncertain: true,
          reason:
            (executedOutcome.reason ? executedOutcome.reason + '; ' : '') +
            'FINALIZE_ERROR: ' +
            msg,
        }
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
  } finally {
    clearTimeout(timer)
    clearTimeout(watchdog)
    if (hostPreparedDiffPath) {
      try {
        rmSync(hostPreparedDiffPath, { force: true })
      } catch {}
    }
    active.delete(a)
    stalledAborts.delete(a)
    if (stalledAborts.size > 0 && active.size <= stalledAborts.size) lifetime.abort()
    standby(j)
  }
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
