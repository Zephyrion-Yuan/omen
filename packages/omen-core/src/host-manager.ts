import { createConnection, type Socket } from 'node:net'
import { createInterface } from 'node:readline'
import { join } from 'node:path'
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  openSync,
  readFileSync,
  readSync,
  statSync,
  unlinkSync,
  watch,
  type FSWatcher,
} from 'node:fs'
import { open as openAsync } from 'node:fs/promises'
import { StringDecoder } from 'node:string_decoder'
import { execFile, spawn } from 'node:child_process'
import { promisify } from 'node:util'
import { fileURLToPath } from 'node:url'
import type { Store } from './storage/store.js'
import type { Job, Limits } from './types.js'
import { socketPath, unit, eligible, isValidHostGroup } from './pool.js'
export { isValidHostGroup } from './pool.js'
import { egressSocketPath } from './egress-proxy.js'
import {
  committedMiB,
  isAdaptiveMemory,
  readCgroupMemoryMiB,
  sandwichChargeCredits,
  type Charge,
} from './resources.js'
import { dir, check, portable, groupAlive, err, privateDir, socketDir, state } from './paths.js'
import {
  isTransientDbError,
  isTransientFsError,
  probeFileExistsStrict,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import { proxies, supervisorEnv, proxyKeys } from './network.js'
const supervisor = fileURLToPath(new URL('./host-supervisor.js', import.meta.url))
const exec = promisify(execFile)
function compileCacheDir() {
  return privateDir(join(state, 'compile-cache'))
}
async function launch(j: Job) {
  const cacheDir = compileCacheDir()
  if (portable) {
    const child = spawn(process.execPath, [supervisor, j.attempt], {
      detached: true,
      env: { ...supervisorEnv(j.repo.network), NODE_COMPILE_CACHE: cacheDir },
      stdio: 'ignore',
    })
    await new Promise<void>((resolve, reject) => {
      child.once('spawn', resolve)
      child.once('error', reject)
    })
    child.unref()

    return
  }
  const env = ['XDG_STATE_HOME', 'XDG_CONFIG_HOME', 'PATH', 'HOME', 'OMEN_GEMINI_NODE'].flatMap(
    (k) => (process.env[k] ? ['--setenv=' + k + '=' + process.env[k]] : []),
  )
  env.push('--setenv=NODE_COMPILE_CACHE=' + cacheDir)
  const online = j.repo.network
  const extra = online ? Object.keys(proxies()) : []
  const unset = proxyKeys.filter((k) => !extra.includes(k))
  await exec(
    'systemd-run',
    [
      '--user',
      '--collect',
      '--quiet',
      '--unit=' + unit(j.attempt),
      '--property=Type=exec',
      '--property=KillMode=control-group',
      ...(j.hostLimitMiB
        ? [
            ...(j.hostLimitMiB >= 256
              ? ['--property=MemoryHigh=' + Math.floor(j.hostLimitMiB * 0.85) + 'M']
              : []),
            '--property=MemoryMax=' + j.hostLimitMiB + 'M',
            '--property=MemorySwapMax=0',
          ]
        : []),
      '--property=RuntimeMaxSec=' +
        Math.ceil(eligible(j) ? Math.max(3630, j.timeout / 1000 + 150) : j.timeout / 1000 + 30),
      ...env,
      ...extra.map((k) => '--setenv=' + k),
      ...(unset.length ? ['--property=UnsetEnvironment=' + unset.join(' ')] : []),
      process.execPath,
      supervisor,
      j.attempt,
    ],
    { timeout: 15000, env: supervisorEnv(online) },
  )
}

export function emptyGroup(id: string, c: string) {
  // R45 P1-02: Enforce full `isValidHostGroup()` check (including leading `/` for Linux cgroups
  // and signed 32-bit PID range) so malformed relative paths NEVER trigger `ENOENT -> true`!
  check(isValidHostGroup(id, c), 'Invalid host group: ' + c)
  if (c.startsWith('process:')) {
    const [, pid] = c.split(':')
    return !groupAlive(Number(pid))
  }
  try {
    return /^populated 0$/m.test(readFileSync(join('/sys/fs/cgroup', c, 'cgroup.events'), 'utf8'))
  } catch (e: any) {
    if (e.code === 'ENOENT') return true
    // A cgroup can disappear after open() and before read(). If it still
    // exists, keep the fence and let the next reconciliation recheck it.
    if (e.code === 'ENODEV') return !existsSync(join('/sys/fs/cgroup', c, 'cgroup.events'))
    throw e
  }
}

type Link = {
  socket: Socket
  synced: boolean
  syncPending: boolean
  ended: boolean
  sent: Set<string>
  stopped: Set<string>
}
type Notice = {
  seq: number
  attempt?: string
  kind: string
  session?: string
  turn?: string
  resumable?: boolean
  _bytes?: number
}

// R54 P2-09: Strictly validate notice field types BEFORE entering SQLite transactions so a
// malformed record (e.g. object-valued `attempt` or non-integer `seq`) stops log replay cleanly
// instead of throwing inside SQLite parameter binding and stranding a draining host forever!
function parseValidNotice(line: string): Notice | null {
  let raw: any
  try {
    raw = JSON.parse(line)
  } catch {
    return null
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  if (!Number.isSafeInteger(raw.seq) || raw.seq < 1) return null
  if (typeof raw.kind !== 'string' || !raw.kind) return null
  if (raw.attempt !== undefined && typeof raw.attempt !== 'string') return null
  if (raw.session !== undefined && typeof raw.session !== 'string') return null
  if (raw.turn !== undefined && typeof raw.turn !== 'string') return null
  if (raw.resumable !== undefined && typeof raw.resumable !== 'boolean') return null
  return {
    seq: raw.seq,
    kind: raw.kind,
    ...(raw.attempt !== undefined ? { attempt: raw.attempt } : {}),
    ...(raw.session !== undefined ? { session: raw.session } : {}),
    ...(raw.turn !== undefined ? { turn: raw.turn } : {}),
    ...(raw.resumable !== undefined ? { resumable: raw.resumable } : {}),
    _bytes: Buffer.byteLength(line, 'utf8') + 1,
  }
}
type HostMemoryTracker = {
  readyAt?: number
  groupId?: string
  lastSampledAt: number
  measured: number
  cgroupMeasured: number
  physicalMeasured: number
  lastKnownMeasured: number
  everMeasured: boolean
  valid: boolean
  peaks: Array<{ at: number; mib: number }>
  peaksHead: number
  pendingLanes: Array<{ attempt: string; mib: number; addedAt: number; dispatchedAt?: number }>
}

// Amortized O(1) monotonic decreasing deque for rolling host peak memory (eliminates Θ(S²)
// Array.shift() + full-history scans under frequent sampling within the 10-15s peak window!).
function pushPeakSample(tr: HostMemoryTracker, at: number, mib: number) {
  while (tr.peaks.length > tr.peaksHead && tr.peaks[tr.peaks.length - 1].mib <= mib) {
    tr.peaks.pop()
  }
  tr.peaks.push({ at, mib })
}

function expireAndReadPeak(
  tr: HostMemoryTracker,
  now: number,
  peakWindow: number,
  fallback: number,
): number {
  while (tr.peaks.length - tr.peaksHead > 1 && now - tr.peaks[tr.peaksHead].at > peakWindow) {
    tr.peaksHead++
  }
  if (tr.peaksHead > 64 && tr.peaksHead * 2 >= tr.peaks.length) {
    tr.peaks = tr.peaks.slice(tr.peaksHead)
    tr.peaksHead = 0
  }
  const headPeak = tr.peaksHead < tr.peaks.length ? tr.peaks[tr.peaksHead].mib : 0
  return Math.max(fallback, headPeak)
}
const HOST_SAMPLE_TTL_MS = 250
const WRITER_SETTLE_MS = 5000
const READER_SETTLE_MS = 3000
const WRITER_PEAK_WINDOW_MS = 15000
const READER_PEAK_WINDOW_MS = 10000
const PENDING_LANE_HOLD_MS = 5000
const SYNC_HOST_EVENTS_REPLAY_MAX_BYTES = 64 * 1024
const REPLAY_BATCH_SIZE = 200
const MAX_HOST_EVENTS_REPLAY_BYTES = 64 * 1024 * 1024
const MAX_HOST_EVENTS_LINE_BYTES = 16 * 1024 * 1024
const ASYNC_HOST_EVENTS_CHUNK_BYTES = 64 * 1024

export class HostManager {
  private links = new Map<string, Link>()
  private spawning = new Set<string>()
  private launched = new Map<string, number>()
  private events = new Map<string, Notice[]>()
  private flushedOffsets = new Map<string, { cursor: number; bytes: number }>()
  private retiringReplay = new Set<string>()
  private retireLinkWaitSince = new Map<string, number>()
  private trackers = new Map<string, HostMemoryTracker>()
  private lastCharges = new Map<string, Charge>()
  private retiredSinceReconcile = false
  private pendingCoherentResample = false
  private retry?: NodeJS.Timeout
  private backoffMs = 5
  private failed = new Map<string, { reason: string; at: number; retiredAt?: number }>()
  private recordFailure(id: string, reason: string) {
    this.failed.set(id, { reason, at: Date.now() })
    while (this.failed.size > 1024) {
      const oldest = this.failed.keys().next().value
      if (oldest === undefined) break
      this.failed.delete(oldest)
    }
  }
  private unsubmittedDraining = new Set<string>()
  private stateWatcher?: FSWatcher
  private readMemFn: typeof readCgroupMemoryMiB
  private isEmptyFn: typeof emptyGroup
  constructor(
    private db: Store,
    private wake: () => void,
    private onMeasurementChanged?: () => void,
    opts?: { readMem?: typeof readCgroupMemoryMiB; isEmpty?: typeof emptyGroup },
  ) {
    this.readMemFn = opts?.readMem ?? readCgroupMemoryMiB
    this.isEmptyFn = opts?.isEmpty ?? emptyGroup
    try {
      privateDir(socketDir)
      this.stateWatcher = watch(socketDir, (_ev, filename) => {
        if (typeof filename === 'string' && filename.startsWith('h-') && filename.endsWith('.sock')) {
          this.backoffMs = 5
          this.immediate()
        }
      })
      this.stateWatcher.on('error', () => {})
      this.stateWatcher.unref()
    } catch {}
  }
  private immediate() {
    if (this.retry) {
      clearTimeout(this.retry)
      this.retry = undefined
    }
    setImmediate(this.wake)
  }
  private soon() {
    if (!this.retry) {
      const delay = this.backoffMs
      this.backoffMs = Math.min(40, delay * 2)
      this.retry = setTimeout(() => {
        this.retry = undefined
        this.wake()
      }, delay)
    }
  }
  notifyPolicyChanged() {
    for (const link of this.links.values()) {
      if (link.synced && link.socket.writable)
        link.socket.write('{"op":"policy_changed"}\n')
    }
  }
  private connect(id: string, after: number) {
    const socket = createConnection(socketPath(id))
    const link: Link = {
      socket,
      synced: false,
      syncPending: false,
      ended: false,
      sent: new Set(),
      stopped: new Set(),
    }
    this.links.set(id, link)
    socket.once('connect', () => {
      this.backoffMs = 5
      socket.write(JSON.stringify({ op: 'attach', after }) + '\n')
    })
    socket.on('error', () => {})
    socket.on('end', () => {
      link.ended = true
      this.immediate()
    })
    socket.on('close', () => {
      link.ended = true
      if (this.links.get(id) === link) this.links.delete(id)
      this.soon()
    })
    const input = createInterface({ input: socket })
    input.on('error', () => socket.destroy())
    input.on('line', (line) => {
      if (this.links.get(id) !== link) return
      try {
        const notice = JSON.parse(line)
        if (notice.sync !== undefined) {
          // R53 P2-07: Only mark `link.synced = true` immediately when no buffered replay notices
          // remain for this host; otherwise hold `syncPending = true` until bounded `flush()`
          // commits all preceding notices in strict cursor order!
          if ((this.events.get(id)?.length ?? 0) === 0) {
            link.synced = true
            link.syncPending = false
          } else {
            link.syncPending = true
          }
          this.backoffMs = 5
        } else if (notice.control === 'draining') {
          // R49 P1-09: Cursorless draining notification when `host-events` append fails —
          // transitions host to `draining` and releases rejected attempt without touching `cursor`!
          this.db.exec("UPDATE hosts SET state='draining' WHERE id=? AND state!='dead'", id)
          if (typeof notice.attempt === 'string' && notice.attempt) {
            link.sent.delete(notice.attempt)
            this.unsubmittedDraining.add(notice.attempt)
          }
        } else {
          const validNotice = parseValidNotice(line)
          if (!validNotice) {
            socket.destroy()
            return
          }
          const q = this.events.get(id) ?? []
          q.push(validNotice)
          this.events.set(id, q)
          if (q.length >= REPLAY_BATCH_SIZE * 2) socket.pause()
        }
        this.immediate()
      } catch {
        socket.destroy()
      }
    })
  }
  private applyHostNoticesInTx(
    id: string,
    notices: Notice[],
  ): { cursor: number; bytes: number } | undefined {
    const row = this.db.row('SELECT state,cursor FROM hosts WHERE id=?', id)
    if (!row || row.state === 'dead') return undefined
    let state = row.state,
      seq = row.cursor
    let off = this.flushedOffsets.get(id)
    if (off && off.cursor !== seq) off = undefined
    if (!off && seq === 0) off = { cursor: 0, bytes: 0 }
    for (const n of notices) {
      if (n.seq <= seq) continue
      if (n.seq !== seq + 1) {
        this.links.get(id)?.socket.destroy()
        break
      }
      seq = n.seq
      if (off && off.cursor === seq - 1 && typeof n._bytes === 'number') {
        off = { cursor: seq, bytes: off.bytes + n._bytes }
      } else {
        off = undefined
      }
      if (n.kind === 'ready' && state === 'starting') state = 'running'
      // R49 P1-09: `rejected_draining` also proves host is draining even if an earlier
      // `draining` event append failed transiently — persist `draining` to stop resubmission!
      if (n.kind === 'closed' || n.kind === 'draining' || n.kind === 'rejected_draining')
        state = 'draining'
      if (n.attempt) {
        // R55 P2-12: Verify this attempt actually belongs to host `id` before applying ANY global
        // attempt-scoped state mutation (`dispatch_outbox`, `actions`, `setAttemptResumable`)!
        const updatedLane = this.db.exec(
          'UPDATE host_attempts SET seq=? WHERE host=? AND attempt=?',
          seq,
          id,
          n.attempt,
        )
        if (updatedLane.changes === 1) {
          if (n.kind === 'binding' && n.session)
            this.db.exec(
              'UPDATE host_attempts SET session=?,turn=? WHERE host=? AND attempt=?',
              n.session,
              n.turn ?? '',
              id,
              n.attempt,
            )
          if (n.kind === 'rejected_draining') {
            // R44 P2-12: Supervisor started draining before processing this submission; clear
            // `link.sent` and flag `unsubmittedDraining` so scheduler immediately requeues/refunds
            // without waiting for unrelated long-running siblings to finish!
            this.links.get(id)?.sent.delete(n.attempt)
            this.unsubmittedDraining.add(n.attempt)
          }
          if (n.kind === 'claimed') {
            const now = Date.now()
            this.db.exec(
              "UPDATE dispatch_outbox SET state='sent' WHERE attempt_id=? AND state='pending'",
              n.attempt,
            )
            this.db.exec(
              "UPDATE actions SET state='dispatched',at=? WHERE attempt=? AND state='intent'",
              now,
              n.attempt,
            )
            const tr = this.trackers.get(id)
            const lane = tr?.pendingLanes.find((p) => p.attempt === n.attempt)
            if (lane && lane.dispatchedAt === undefined) lane.dispatchedAt = now
          }
          if (n.kind === 'archived' && typeof n.resumable === 'boolean') {
            this.db.setAttemptResumable(n.attempt, n.resumable)
          }
        }
      }
    }
    this.db.exec('UPDATE hosts SET state=?,cursor=? WHERE id=?', state, seq, id)
    return off
  }
  private flushHostNotices(id: string, notices: Notice[]) {
    if (!notices.length) return
    let nextOff: { cursor: number; bytes: number } | undefined
    this.db.tx(() => {
      nextOff = this.applyHostNoticesInTx(id, notices)
    })
    if (nextOff) this.flushedOffsets.set(id, nextOff)
    else this.flushedOffsets.delete(id)
  }
  private flush() {
    if (!this.events.size) return
    // R53 P2-07: Bound synchronous live replay/flush to at most `REPLAY_BATCH_SIZE` notices per
    // turn across all hosts so large live reconnect histories never stall the scheduler event loop!
    let budget = REPLAY_BATCH_SIZE
    const batchMap = new Map<string, Notice[]>()
    const drainedCounts = new Map<string, number>()
    for (const [id, notices] of this.events) {
      if (budget <= 0) break
      if (!notices.length) {
        drainedCounts.set(id, 0)
        continue
      }
      const take = Math.min(budget, notices.length)
      batchMap.set(id, take === notices.length ? notices : notices.slice(0, take))
      drainedCounts.set(id, take)
      budget -= take
    }
    const nextOffsets = new Map<string, { cursor: number; bytes: number } | undefined>()
    if (batchMap.size) {
      this.db.tx(() => {
        for (const [id, notices] of batchMap) {
          nextOffsets.set(id, this.applyHostNoticesInTx(id, notices))
        }
      })
    }
    for (const [id, off] of nextOffsets) {
      if (off) this.flushedOffsets.set(id, off)
      else this.flushedOffsets.delete(id)
    }
    for (const [id, taken] of drainedCounts) {
      const q = this.events.get(id)
      if (!q) continue
      if (taken >= q.length) {
        this.events.delete(id)
        const link = this.links.get(id)
        if (link) {
          if (link.syncPending) {
            link.syncPending = false
            link.synced = true
          }
          if (link.socket.isPaused?.()) link.socket.resume()
        }
      } else {
        const rest = q.slice(taken)
        // Rotate partially drained host to tail for round-robin fairness across multiplexed hosts.
        this.events.delete(id)
        this.events.set(id, rest)
        const link = this.links.get(id)
        if (link && rest.length < REPLAY_BATCH_SIZE && link.socket.isPaused?.()) {
          link.socket.resume()
        }
      }
    }
    if (this.events.size > 0) this.immediate()
  }
  private retire(id: string) {
    // R53 P1-03 & P2-06: Commit pending-archive finalization and `state='dead'` atomically FIRST
    // so any transient FS probe error (`failPendingArchives`) or SQLite I/O/busy failure rolls back
    // without tearing down trackers or prematurely marking the host dead!
    this.db.tx(() => {
      this.db.failPendingArchives(id)
      this.db.exec("UPDATE hosts SET state='dead' WHERE id=?", id)
    })
    this.links.get(id)?.socket.destroy()
    for (const sock of [socketPath(id), egressSocketPath(id)]) {
      try {
        unlinkSync(sock)
      } catch {}
    }
    this.launched.delete(id)
    this.flushedOffsets.delete(id)
    this.retireLinkWaitSince.delete(id)
    const failEntry = this.failed.get(id)
    if (failEntry) failEntry.retiredAt = Date.now()
    this.trackers.delete(id)
    this.lastCharges.delete(id)
    this.retiredSinceReconcile = true
  }
  private tryRetireGuarded(id: string): { retired: boolean; drainingFailed: boolean } {
    try {
      this.retire(id)
      return { retired: true, drainingFailed: false }
    } catch (e) {
      // R53 P1-03/P2-06 & R54 P1-04: Never let a transient DB error or archive-probe FS error
      // (`ELOOP`/`EIO`/`EMFILE`) during host retirement abort `reconcile()` for unrelated hosts!
      let drainingFailed = false
      try {
        this.db.exec("UPDATE hosts SET state='draining' WHERE id=? AND state!='dead'", id)
      } catch (drainErr) {
        if (isTransientDbError(drainErr)) drainingFailed = true
      }
      if (isTransientFsError(e) || isTransientDbError(e)) {
        this.soon()
      } else {
        console.error('Host retirement failed for ' + id + ':', err(e))
      }
      return { retired: false, drainingFailed }
    }
  }
  // R52 P2-09 & R53 P1-03: Stream `host-events` in bounded 64 KiB file chunks AND commit bounded
  // batches of `REPLAY_BATCH_SIZE` notices transactionally with `setImmediate` yields between
  // batches. Separate DB application failures (`{ dbError }`) from malformed-log handling so a
  // failed replay transaction ALWAYS defers retirement instead of discarding unread events!
  private async streamReplayHostEventsBatchedAsync(
    id: string,
    log: string,
    cursor: number,
    startByte?: number,
  ): Promise<{ dbFailed: boolean }> {
    const flags =
      constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0)
    const fh = await openAsync(log, flags)
    try {
      const st = await fh.stat()
      if (!st.isFile()) {
        console.error('Host event replay skipped for non-regular file: ' + log)
        return { dbFailed: false }
      }
      if (st.size > MAX_HOST_EVENTS_REPLAY_BYTES) {
        console.error('Host event replay skipped (exceeds 64 MiB): ' + log)
        return { dbFailed: false }
      }
      const flushBatchGuarded = (batch: Notice[]): boolean => {
        try {
          this.flushHostNotices(id, batch)
          return true
        } catch (dbErr) {
          console.error('Async host event replay DB commit failed for ' + id + ':', err(dbErr))
          return false
        }
      }
      const streamFrom = async (
        offset: number,
        initialLineIdx: number,
      ): Promise<'ok' | 'mismatch' | 'db_failed'> => {
        const batch: Notice[] = []
        const buf = Buffer.allocUnsafe(ASYNC_HOST_EVENTS_CHUNK_BYTES)
        const decoder = new StringDecoder('utf8')
        let pos = offset
        let lineIdx = initialLineIdx
        let carry = ''
        let sawFirst = false
        while (pos < st.size) {
          const toRead = Math.min(buf.length, st.size - pos)
          const { bytesRead } = await fh.read(buf, 0, toRead, pos)
          if (bytesRead <= 0) break
          pos += bytesRead
          const text = carry + decoder.write(buf.subarray(0, bytesRead))
          let start = 0
          let hitBadJson = false
          for (;;) {
            const nl = text.indexOf('\n', start)
            if (nl === -1) break
            const line = text.slice(start, nl)
            start = nl + 1
            if (lineIdx >= cursor) {
              const parsed = parseValidNotice(line)
              if (!parsed) {
                hitBadJson = true
                break
              }
              if (!sawFirst && offset > 0 && parsed.seq !== cursor + 1) {
                return 'mismatch'
              }
              sawFirst = true
              batch.push(parsed)
              if (batch.length >= REPLAY_BATCH_SIZE) {
                if (!flushBatchGuarded(batch)) return 'db_failed'
                batch.length = 0
                await new Promise<void>((resolve) => setImmediate(resolve))
              }
            }
            lineIdx++
          }
          if (hitBadJson) {
            if (batch.length && !flushBatchGuarded(batch)) return 'db_failed'
            return 'ok'
          }
          carry = text.slice(start)
          if (Buffer.byteLength(carry, 'utf8') > MAX_HOST_EVENTS_LINE_BYTES) {
            if (batch.length && !flushBatchGuarded(batch)) return 'db_failed'
            return 'ok'
          }
          await new Promise<void>((resolve) => setImmediate(resolve))
        }
        if (batch.length && !flushBatchGuarded(batch)) return 'db_failed'
        return 'ok'
      }
      if (startByte !== undefined && startByte > 0 && startByte <= st.size) {
        const res = await streamFrom(startByte, cursor)
        if (res === 'ok') return { dbFailed: false }
        if (res === 'db_failed') return { dbFailed: true }
      }
      const fullRes = await streamFrom(0, 0)
      return { dbFailed: fullRes === 'db_failed' }
    } finally {
      await fh.close().catch(() => {})
    }
  }
  private async replayAndRetireAsync(
    id: string,
    log: string,
    cursor: number,
    startByte?: number,
  ): Promise<void> {
    let shouldRetry = false
    try {
      const res = await this.streamReplayHostEventsBatchedAsync(id, log, cursor, startByte)
      if (res.dbFailed) shouldRetry = true
    } catch (e: any) {
      this.events.delete(id)
      // R52 P1-02 & R53 P1-03: Defer retirement on ANY transient FS or SQLite failure (including
      // `SQLITE_IOERR` / extended numeric errcodes) so unread events are NEVER lost!
      if (isTransientFsError(e) || isTransientDbError(e)) {
        shouldRetry = true
      } else if (e?.code !== 'ENOENT') {
        console.error('Async host event replay failed for retired host ' + id + ':', err(e))
      }
    }
    try {
      if (!shouldRetry) this.retire(id)
    } catch (e) {
      // R53 P1-03 & P2-06: Defer retirement if `retire()` (including `failPendingArchives()` FS
      // probe or `UPDATE hosts` DB commit) fails transiently!
      if (isTransientFsError(e) || isTransientDbError(e)) shouldRetry = true
      else console.error('Host retirement failed for ' + id + ':', err(e))
    } finally {
      this.retiringReplay.delete(id)
      try {
        if (shouldRetry) this.soon()
        else this.immediate()
      } catch {}
    }
  }
  noteLaneAttached(hostId: string, attempt: string, mib: number) {
    if (mib <= 0) return
    const now = Date.now()
    let tr = this.trackers.get(hostId)
    if (!tr) {
      tr = {
        lastSampledAt: 0,
        measured: 0,
        cgroupMeasured: 0,
        physicalMeasured: 0,
        lastKnownMeasured: 0,
        everMeasured: false,
        valid: false,
        peaks: [],
        peaksHead: 0,
        pendingLanes: [],
      }
      this.trackers.set(hostId, tr)
    }
    if (!tr.pendingLanes.some((p) => p.attempt === attempt)) {
      tr.pendingLanes.push({ attempt, mib, addedAt: now })
    }
  }
  hostTelemetry(limits: Limits): Map<string, { measuredMiB?: number; committedMiB?: number }> {
    const adaptive = isAdaptiveMemory(limits)
    const out = new Map<string, { measuredMiB?: number; committedMiB?: number }>()
    for (const [id, c] of this.lastCharges) {
      out.set(id, {
        ...(c.measurementValid === true ? { measuredMiB: c.measured } : {}),
        committedMiB: committedMiB(c, adaptive),
      })
    }
    return out
  }
  drain(id: string) {
    this.db.exec("UPDATE hosts SET state='draining' WHERE id=? AND state!='dead'", id)
    this.links.get(id)?.socket.write('{"op":"drain"}\n')
  }
  reconcile(limits: Limits, forceSample = false, forAdmission = true, skipSampling = false) {
    let drainingUpdateFailed = false
    try {
      this.flush()
    } catch (e) {
      // R55 P2-16: Isolate transient SQLite/FS failures during live-notice flushing so unrelated
      // host lifecycle processing and attempt inspection still run, with prompt retry scheduled!
      drainingUpdateFailed = true
      if (isTransientDbError(e) || isTransientFsError(e)) {
        this.soon()
      } else {
        console.error('Host live event flush failed:', err(e))
      }
    }
    const charges: Charge[] = [],
      idle: string[] = []
    let measurementsChanged = false
    const liveIds = new Set<string>()
    const liveEntries: { h: any; id: string; group: string | null; tr: HostMemoryTracker }[] = []
    for (const h of this.db.hosts()) {
      const id = h.id,
        file = join(dir(id), 'owner')
      let group = h.group_id
      // R44 P1-02: Validate persisted `hosts.group_id` AND `owner` file contents before trusting
      // or persisting them so malformed metadata can NEVER throw inside `emptyGroup()` and stall
      // reconciliation for unrelated hosts!
      if (group && !isValidHostGroup(id, group)) {
        group = null
        this.db.exec('UPDATE hosts SET group_id=NULL WHERE id=?', id)
      }
      let ownerMarkerInvalid = false
      let ownerReadTransient = false
      if (!group) {
        // R46 P1-01, R47 P1-03, R54 P1-01 & R55 P1-10: Separate `owner` file validation from
        // SQLite `group_id` persistence so ANY SQLite write failure (including `SQLITE_FULL`
        // errcode=13) defers reconciliation with `ownerReadTransient = true` and NEVER misclassifies
        // a valid owner marker as invalid or retires with `group_id = NULL`!
        let candidate: string | undefined
        try {
          const ownerRead = readRegularFileNonBlockingSync(file, 4096, { throwTransient: true })
          if (ownerRead.ok) {
            const rawCandidate = ownerRead.data.toString('utf8').trim()
            if (isValidHostGroup(id, rawCandidate)) {
              candidate = rawCandidate
            } else {
              ownerMarkerInvalid = true
            }
          } else if (!ownerRead.missing) {
            ownerMarkerInvalid = true
          }
        } catch (e) {
          if (isTransientFsError(e)) {
            ownerReadTransient = true
            this.soon()
          } else {
            ownerMarkerInvalid = true
          }
        }
        if (candidate) {
          try {
            this.db.exec('UPDATE hosts SET group_id=? WHERE id=?', candidate, id)
            group = candidate
          } catch (dbErr) {
            console.error('Failed to persist host group_id for ' + id + ':', err(dbErr))
            ownerReadTransient = true
            this.soon()
          }
        }
      }
      if (group) this.launched.delete(id)
      let groupEmpty = false
      if (group) {
        try {
          groupEmpty = this.isEmptyFn(id, group)
        } catch (e) {
          console.error('Host group liveness probe failed for ' + id + ':', err(e))
        }
      }
      if (group && groupEmpty) {
        if (this.retiringReplay.has(id)) continue
        // R52 P2-08: Mark the exited host `draining` BEFORE reading `host-events`, deferring on
        // transient errors, or handing off asynchronous replay so Admission can NEVER attach new
        // readers to an already-exited host while replay is pending!
        if (h.state !== 'draining') {
          try {
            this.db.exec("UPDATE hosts SET state='draining' WHERE id=? AND state!='dead'", id)
          } catch (e) {
            if (isTransientDbError(e)) {
              // R53 P2-05: Suppress admission on this tick when marking an exited host `draining`
              // fails transiently so Admission cannot attach a new reader to the exited host!
              drainingUpdateFailed = true
              this.soon()
              continue
            }
            throw e
          }
        }
        // R54 P1-05 & R55 P2-11: Drain BOTH already-buffered socket notices AND any unread bytes
        // sitting in a paused OS socket receive buffer until EOF before touching `host-events` or
        // committing retirement — NEVER destroying a paused socket with unread peer notices!
        const buffered = this.events.get(id)
        const liveLink = this.links.get(id)
        if (buffered && buffered.length > 0) {
          if (liveLink && buffered.length < REPLAY_BATCH_SIZE && liveLink.socket.isPaused?.()) {
            liveLink.socket.resume()
          }
          this.immediate()
          continue
        }
        if (liveLink && !liveLink.ended && !liveLink.socket.destroyed) {
          const waitStart = this.retireLinkWaitSince.get(id) ?? Date.now()
          if (!this.retireLinkWaitSince.has(id)) this.retireLinkWaitSince.set(id, waitStart)
          if (Date.now() - waitStart < 2000) {
            if (liveLink.socket.isPaused?.()) liveLink.socket.resume()
            this.immediate()
            continue
          }
        }
        this.retireLinkWaitSince.delete(id)
        // R43 P1-07, R44 P2-17, R51 P2-09 & R52 P1-02/P2-09: Isolate `host-events` replay,
        // enforce `O_NONBLOCK | O_NOFOLLOW` + regular-file checks, defer retirement on ANY
        // transient FS/DB failure (never dropping unread events!), keep sync tail reads strictly
        // bounded (<=64 KiB and <=200 notices), and offload larger tails to batched async streaming!
        const log = join(dir(id), 'host-events')
        let handedToAsync = false
        let deferRetire = false
        let fd = -1
        try {
          fd = openSync(
            log,
            constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0),
          )
          const st = fstatSync(fd)
          if (!st.isFile()) {
            console.error('Host event replay skipped for retired host ' + id + ': non-regular file')
          } else if (st.size > MAX_HOST_EVENTS_REPLAY_BYTES) {
            console.error('Host event replay skipped for retired host ' + id + ': exceeds 64 MiB')
          } else {
            const off = this.flushedOffsets.get(id)
            const validOff =
              off !== undefined && off.cursor === h.cursor && off.bytes <= st.size ? off : undefined
            const startByte = validOff ? validOff.bytes : h.cursor === 0 ? 0 : undefined
            const unreadBytes = startByte !== undefined ? st.size - startByte : st.size
            if (validOff && unreadBytes === 0) {
              // All persisted lines up to EOF were already flushed live over the socket.
            } else if (unreadBytes <= SYNC_HOST_EVENTS_REPLAY_MAX_BYTES) {
              const readPos = startByte ?? 0
              const tailBuf = Buffer.allocUnsafe(unreadBytes)
              let filled = 0
              while (filled < unreadBytes) {
                const n = readSync(fd, tailBuf, filled, unreadBytes - filled, readPos + filled)
                if (n <= 0) break
                filled += n
              }
              const rawText = tailBuf.subarray(0, filled).toString('utf8')
              const lines = rawText.split('\n')
              const records =
                startByte !== undefined ? lines.slice(0, -1) : lines.slice(h.cursor, -1)
              if (records.length > REPLAY_BATCH_SIZE) {
                this.links.get(id)?.socket.destroy()
                this.retiringReplay.add(id)
                handedToAsync = true
                void this.replayAndRetireAsync(id, log, h.cursor, startByte)
              } else {
                let offsetMismatch = false
                const events: Notice[] = []
                for (let i = 0; i < records.length; i++) {
                  const parsed = parseValidNotice(records[i])
                  if (!parsed) break
                  if (
                    i === 0 &&
                    startByte !== undefined &&
                    startByte > 0 &&
                    parsed.seq !== h.cursor + 1
                  ) {
                    offsetMismatch = true
                    break
                  }
                  events.push(parsed)
                }
                if (offsetMismatch) {
                  // Byte offset diverged from file contents -> fall back to full async stream replay.
                  this.links.get(id)?.socket.destroy()
                  this.retiringReplay.add(id)
                  handedToAsync = true
                  void this.replayAndRetireAsync(id, log, h.cursor, undefined)
                } else if (events.length) {
                  // R53 P1-03: Separate DB transaction application from malformed-log handling so
                  // ANY replay DB failure (including `SQLITE_IOERR`) defers retirement instead of
                  // marking the host dead with uncommitted events!
                  try {
                    this.flushHostNotices(id, events)
                  } catch (dbErr) {
                    console.error('Host event replay DB commit failed for ' + id + ':', err(dbErr))
                    deferRetire = true
                    this.soon()
                  }
                }
              }
            } else {
              this.links.get(id)?.socket.destroy()
              this.retiringReplay.add(id)
              handedToAsync = true
              void this.replayAndRetireAsync(id, log, h.cursor, startByte)
            }
          }
        } catch (e: any) {
          if (isTransientFsError(e) || isTransientDbError(e)) {
            deferRetire = true
            this.soon()
          } else if (e?.code !== 'ENOENT') {
            console.error('Host event replay failed for retired host ' + id + ':', err(e))
          }
        } finally {
          if (fd !== -1) {
            try {
              closeSync(fd)
            } catch {}
          }
        }
        if (!handedToAsync && !deferRetire) {
          if (this.tryRetireGuarded(id).drainingFailed) drainingUpdateFailed = true
        }
        continue
      }
      if (!group && !ownerReadTransient && !h.used && !this.spawning.has(id)) {
        if (this.tryRetireGuarded(id).drainingFailed) drainingUpdateFailed = true
        continue
      }
      if (
        !group &&
        !ownerReadTransient &&
        h.used &&
        !this.spawning.has(id) &&
        !this.db.row('SELECT 1 FROM host_attempts WHERE attempt=? AND closed=0', id)
      ) {
        if (this.tryRetireGuarded(id).drainingFailed) drainingUpdateFailed = true
        continue
      }
      if (
        !group &&
        !ownerReadTransient &&
        this.launched.has(id) &&
        Date.now() - this.launched.get(id)! > 30000
      )
        this.recordFailure(id, 'Supervisor failed to claim host')
      // R44 P1-03 & R45 P1-01: Retire hosts stranded with an empty/malformed `owner` marker on
      // disk after startup timeout (>15s), WITHOUT retiring legitimate slow workspace allocation
      // or frozen-view construction that has not yet launched a supervisor!
      if (
        !group &&
        !ownerReadTransient &&
        !this.spawning.has(id) &&
        ownerMarkerInvalid &&
        Date.now() - h.created > 15000
      ) {
        this.recordFailure(id, 'Malformed or empty host owner marker')
        if (this.tryRetireGuarded(id).drainingFailed) drainingUpdateFailed = true
        continue
      }
      if (
        !group &&
        !ownerReadTransient &&
        this.failed.has(id) &&
        !this.spawning.has(id) &&
        Date.now() - h.created > 3000
      ) {
        if (this.tryRetireGuarded(id).drainingFailed) drainingUpdateFailed = true
        continue
      }
      if (group && !this.links.has(id)) {
        if (existsSync(socketPath(id))) this.connect(id, h.cursor)
        else this.soon()
      }
      if (h.state === 'draining') {
        if (this.links.get(id)?.synced) this.links.get(id)?.socket.write('{"op":"drain"}\n')
        if (!h.used) this.soon()
      } else if (!h.used) idle.push(id)
      liveIds.add(id)
      const now = Date.now()
      let tr = this.trackers.get(id)
      if (!tr) {
        tr = {
          lastSampledAt: 0,
          measured: 0,
          cgroupMeasured: 0,
          physicalMeasured: 0,
          lastKnownMeasured: 0,
          everMeasured: false,
          valid: false,
          peaks: [],
          peaksHead: 0,
          pendingLanes: [],
        }
        // Rehydrate ALL open unmaterialized lane increments after a daemon restart regardless of
        // admission age; infer `h.extra` for legacy non-seed attachments missing `admittedIncrement`
        // while preserving explicitly persisted 0 increments.
        if (h.width > 1 && h.used > 0) {
          const openRows = this.db.rows(
            `SELECT ha.attempt, json_extract(o.job, '$.admittedIncrement') AS inc,
                    o.created, o.state AS outbox_state, a.state AS action_state, a.at AS action_at
             FROM host_attempts ha
             JOIN dispatch_outbox o ON o.attempt_id = ha.attempt
             LEFT JOIN actions a ON a.attempt = ha.attempt
             WHERE ha.host = ? AND ha.closed = 0`,
            id,
          ) as {
            attempt: string
            inc: number | null
            created: number | null
            outbox_state: string | null
            action_state: string | null
            action_at: number | null
          }[]
          for (const orow of openRows) {
            const att = String(orow.attempt)
            const inc =
              orow.inc !== null && orow.inc !== undefined
                ? Number(orow.inc)
                : att !== id
                  ? h.extra
                  : 0
            if (inc <= 0) continue
            const addedAt = Number(orow.created ?? now)
            // Start the post-claim measurement grace clock strictly from durable `claimed` evidence
            // (never from socket write / actions='dispatched'), so a delayed host cannot expire its
            // pending lane increment before actually claiming and allocating memory for the attempt.
            let dispatchedAt: number | undefined
            const claimFile = join(dir(att), 'claimed')
            if (existsSync(claimFile)) {
              try {
                dispatchedAt = Math.floor(statSync(claimFile).mtimeMs)
              } catch {
                dispatchedAt = now
              }
            }
            // Keep unclaimed increments unconditionally; keep recently claimed ones until post-grace sample.
            if (dispatchedAt === undefined || now - dispatchedAt < PENDING_LANE_HOLD_MS * 2) {
              tr.pendingLanes.push({ attempt: att, mib: inc, addedAt, dispatchedAt })
            }
          }
        }
        this.trackers.set(id, tr)
      }
      liveEntries.push({ h, id, group, tr })
    }
    let hostsRemoved = this.retiredSinceReconcile
    this.retiredSinceReconcile = false
    for (const id of [...this.lastCharges.keys()]) {
      if (!liveIds.has(id)) {
        this.lastCharges.delete(id)
        this.trackers.delete(id)
        hostsRemoved = true
      }
    }
    // R40 P2-12: Prune failure records for retired/dead hosts once all attempts referencing them
    // have settled (or after 5 minutes TTL), bounding daemon memory under repeated launch failures!
    const nowPrune = Date.now()
    for (const [id, entry] of [...this.failed]) {
      if (liveIds.has(id)) continue
      if (
        nowPrune - entry.at > 300_000 ||
        !this.db.row('SELECT 1 FROM host_attempts WHERE host=? AND closed=0', id)
      ) {
        this.failed.delete(id)
      }
    }
    // R30 P2-07: Separate lifecycle reconciliation from admission sampling!
    // Host retirements set `pendingCoherentResample = true` instead of immediately bypassing
    // HOST_SAMPLE_TTL_MS during idle/staggered drains (`forAdmission === false` or
    // `skipSampling === true`). When an actual admission or verification decision runs
    // (`forAdmission === true` or `forceSample === true`), coherent full resampling fires ONCE.
    if (hostsRemoved) this.pendingCoherentResample = true
    const now = Date.now()
    const isCgroupMeasurable = (group: string | null | undefined) =>
      process.platform === 'linux' && typeof group === 'string' && group.startsWith('/')
    const sampleAll =
      !skipSampling &&
      (forceSample ||
        (forAdmission && this.pendingCoherentResample) ||
        liveEntries.some(
          ({ group, tr }) =>
            now - tr.lastSampledAt >= HOST_SAMPLE_TTL_MS ||
            (forAdmission && !tr.valid && isCgroupMeasurable(group)),
        ))
    if (sampleAll) this.pendingCoherentResample = false

    for (const { h, id, group, tr } of liveEntries) {
      tr.groupId = group ?? undefined
      const writer = !!h.writer
      const starting = h.state === 'starting'
      const reserved = h.base + Math.max(0, h.used - 1) * h.extra
      const hardLimit = h.base + Math.max(0, h.width - 1) * h.extra
      if (!starting && tr.readyAt === undefined) {
        tr.readyAt = h.state === 'running' ? Math.max(h.created, now) : now
      }
      if (sampleAll) {
        const prevMeasured = tr.measured
        const prevCg = tr.cgroupMeasured
        const prevPhys = tr.physicalMeasured
        const prevValid = tr.valid
        const sample = this.readMemFn(group ?? '')
        tr.lastSampledAt = now
        tr.measured = sample.measured
        tr.cgroupMeasured = sample.cgroupMeasured
        tr.physicalMeasured = sample.nonReclaimableMiB
        tr.valid = sample.valid
        if (sample.valid) {
          tr.everMeasured = true
          tr.lastKnownMeasured = sample.measured
          pushPeakSample(tr, now, sample.measured)
        }
        if (
          sample.valid !== prevValid ||
          sample.measured !== prevMeasured ||
          sample.cgroupMeasured !== prevCg ||
          sample.nonReclaimableMiB !== prevPhys
        ) {
          measurementsChanged = true
        }
      }
      const peakWindow = writer ? WRITER_PEAK_WINDOW_MS : READER_PEAK_WINDOW_MS
      const recentPeak = expireAndReadPeak(
        tr,
        now,
        peakWindow,
        tr.valid ? tr.measured : tr.lastKnownMeasured,
      )
      // Immediately drop closed attempts from pendingLanes; NEVER expire undispatched lanes;
      // require a valid post-dispatch grace sample on measurable hosts (and bound retention on
      // permanently unmeasurable portable/macOS hosts after dispatch).
      if (tr.pendingLanes.length) {
        const openAttempts = new Set(
          this.db
            .rows('SELECT attempt FROM host_attempts WHERE host=? AND closed=0', id)
            .map((r: any) => String(r.attempt)),
        )
        tr.pendingLanes = tr.pendingLanes.filter((p) => {
          if (!openAttempts.has(p.attempt)) return false
          if (p.dispatchedAt === undefined) {
            const claimFile = join(dir(p.attempt), 'claimed')
            if (existsSync(claimFile)) {
              try {
                p.dispatchedAt = Math.floor(statSync(claimFile).mtimeMs)
              } catch {
                p.dispatchedAt = now
              }
            } else {
              return true
            }
          }
          const elapsed = now - p.dispatchedAt
          if (!tr.everMeasured) return elapsed < PENDING_LANE_HOLD_MS
          if (!tr.valid) return true
          return !(elapsed >= PENDING_LANE_HOLD_MS && tr.lastSampledAt >= p.dispatchedAt + PENDING_LANE_HOLD_MS)
        })
      }
      const pendingLaneMiB = tr.pendingLanes.reduce((sum, p) => sum + p.mib, 0)
      const settleMs = writer ? WRITER_SETTLE_MS : READER_SETTLE_MS
      const settled =
        !starting && tr.valid && tr.readyAt !== undefined && now - tr.readyAt >= settleMs
      const c: Charge = {
        id,
        kind: writer ? 'writer' : 'reader',
        reserved,
        measured: tr.measured,
        cgroupMeasured: tr.cgroupMeasured,
        physicalMeasured: tr.physicalMeasured,
        lastKnownMeasured: tr.lastKnownMeasured,
        measurementValid: tr.valid,
        settled,
        recentPeak,
        pendingLaneMiB,
        activeLaneFloorMiB: Math.max(0, h.used - 1) * h.extra,
        hardLimit,
        writer,
        starting,
      }
      this.lastCharges.set(id, c)
      charges.push(c)
    }
    if (measurementsChanged || hostsRemoved) this.onMeasurementChanged?.()
    for (const id of idle.slice(limits.maxIdleHosts)) this.drain(id)
    return {
      charges,
      idle,
      measurementsChanged: measurementsChanged || hostsRemoved,
      sampledAll: sampleAll,
      drainingUpdateFailed,
    }
  }
  // Post-global-sample (T2) re-read forming the T0 -> T1(MemAvailable/ancestor) -> T2 sandwich:
  // bounds residency credit by `min(T0, T2)` so neither anonymous shrinkage nor growth around T1
  // can overcredit ancestor cgroup or physical headroom!
  reconfirmAfterGlobalSample(preCharges: Charge[]): Charge[] {
    if (!preCharges.length) return preCharges
    const now = Date.now()
    const postCharges: Charge[] = []
    for (const c of preCharges) {
      const tr = c.id ? this.trackers.get(c.id) : undefined
      if (!c.id || !tr) continue
      const sample = this.readMemFn(tr.groupId ?? '')
      if (sample.valid) {
        tr.everMeasured = true
        tr.lastKnownMeasured = Math.max(tr.lastKnownMeasured, sample.measured)
        pushPeakSample(tr, now, sample.measured)
      }
      postCharges.push({
        ...c,
        measured: sample.measured,
        cgroupMeasured: sample.cgroupMeasured,
        physicalMeasured: sample.nonReclaimableMiB,
        measurementValid: sample.valid,
      })
    }
    const sandwiched = sandwichChargeCredits(preCharges, postCharges)
    for (const sc of sandwiched) {
      if (!sc.id) continue
      this.lastCharges.set(sc.id, sc)
      const tr = this.trackers.get(sc.id)
      if (tr) {
        tr.measured = sc.measured
        tr.cgroupMeasured = sc.cgroupMeasured ?? 0
        tr.physicalMeasured = sc.physicalMeasured ?? 0
        tr.valid = sc.measurementValid === true
      }
    }
    return sandwiched
  }
  consumeUnsubmittedDraining(attemptId: string): boolean {
    return this.unsubmittedDraining.delete(attemptId)
  }
  dispatch(j: Job, cancel: boolean) {
    const id = j.hostId!
    const h = this.db.row('SELECT state,group_id FROM hosts WHERE id=?', id)
    if (h?.state === 'dead' || !h) return false
    if (!h.group_id) {
      if (
        id === j.attempt &&
        !this.launched.has(id) &&
        !this.failed.has(id) &&
        !existsSync(join(dir(id), 'owner'))
      ) {
        this.spawning.add(id)
        this.launched.set(id, Date.now())
        this.backoffMs = 5
        void launch(j)
          .catch((e) => this.recordFailure(id, err(e)))
          .finally(() => {
            this.spawning.delete(id)
            this.immediate()
          })
      }
      this.soon()
      return true
    }
    const link = this.links.get(id)
    if (!link?.synced) {
      this.soon()
      return true
    }
    const a = j.attempt
    if (!link.sent.has(a)) {
      // R41 P1-01: Use strict throwing probes (`probeFileExistsStrict`) AND verify durable outbox
      // state before classifying an attempt on a live draining host as `unsubmittedDraining`!
      const alreadyClaimed = probeFileExistsStrict(join(dir(a), 'claimed'))
      if (!alreadyClaimed) {
        if (h.state === 'draining') {
          const outboxState = (
            this.db.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', a) as
              | { state: string }
              | undefined
          )?.state
          const hasLaunchEvidence =
            outboxState === 'sent' ||
            probeFileExistsStrict(join(dir(a), 'cgroup')) ||
            probeFileExistsStrict(join(dir(a), 'result'))
          if (!hasLaunchEvidence) {
            // R33 P2-06: Host entered draining BEFORE this lane was ever transmitted to the
            // supervisor (and `link.synced` proves all prior claims reached disk). Leave it out of
            // `link.sent` and return `false` so the scheduler refunds/requeues or cancels cleanly!
            this.unsubmittedDraining.add(a)
            return false
          }
          // Live draining host already has durable launch evidence: track it as sent and forward
          // cancel if requested — NEVER return false into synthetic `host_lost`!
        } else {
          link.socket.write(JSON.stringify({ op: 'submit', attempt: a }) + '\n')
        }
      }
      link.sent.add(a)
    }
    if (cancel && !link.stopped.has(a)) {
      link.stopped.add(a)
      link.socket.write(JSON.stringify({ op: 'cancel', attempt: a }) + '\n')
    }
    return true
  }
  // Round 21 P1-01: Cancellation-only control path that NEVER launches a new host and NEVER submits work.
  cancelOnly(j: Job): boolean {
    const id = j.hostId
    if (!id) return false
    const h = this.db.row('SELECT state,group_id FROM hosts WHERE id=?', id)
    if (!h || h.state === 'dead') return false
    if (!h.group_id) return false
    const link = this.links.get(id)
    if (!link?.synced) {
      this.soon()
      return true
    }
    const a = j.attempt
    if (!link.stopped.has(a)) {
      link.stopped.add(a)
      link.socket.write(JSON.stringify({ op: 'cancel', attempt: a }) + '\n')
    }
    return true
  }
  // R40 P1-01: A host is spawning ONLY while `launch()` is in flight or before its supervisor
  // records `group_id` / connects (NEVER for the entire lifetime of an already-running host!).
  isHostSpawning(id: string): boolean {
    if (this.spawning.has(id)) return true
    if (!this.launched.has(id)) return false
    if (this.links.has(id)) return false
    const h = this.db.row('SELECT state, group_id FROM hosts WHERE id=?', id) as
      | { state: string; group_id: string | null }
      | undefined
    return Boolean(h && h.state !== 'dead' && !h.group_id)
  }
  failure(id: string) {
    return this.failed.get(id)?.reason
  }
}
