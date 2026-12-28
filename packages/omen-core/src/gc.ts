import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  fstatSync,
  linkSync,
  lstatSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  type Stats,
  unlinkSync,
} from 'node:fs'
import { lstat, realpath, rm } from 'node:fs/promises'
import { Worker } from 'node:worker_threads'
import { randomUUID } from 'node:crypto'
import { basename, dirname, join, relative, sep } from 'node:path'
import { execFile, spawn, spawnSync } from 'node:child_process'
import {
  deleteBranchRefAtomic,
  git,
  gitEnv,
  gitState,
  listWorktrees,
  type GitState,
  type WorktreeRecord,
} from './git-capability.js'
import {
  chmodTreeWritableSync,
  common,
  computeGitGcInventory,
  computeGitGcInventoryAsync,
  hasSpecialGitIndexFlags,
  hasSpecialGitIndexFlagsAsync,
  kernelLock,
  snapshot,
  snapshotAsync,
  withGitAdminLockAsync,
} from './work.js'
import {
  computeCopyGcInventory,
  computeCopyGcInventoryAsync,
  copySnapshot,
  copySnapshotAsync,
  identity,
  readDirStrictUtf8Sync,
} from './copy.js'
import {
  canRepairPartialGitWorktreeMove,
  safeRestoreQuarantinedWorkspace,
  safeRestoreQuarantinedWorkspaceAsync,
  type GcReclaimRow,
} from './gc-restore.js'
import {
  removePersistedIntegrationResourceAsync,
  removePersistedIntegrationResourceSync,
  safeRemoveIntegrateWorktree,
  safeRemoveIntegrateWorktreeAsync,
  type IntegrationResourceRow,
} from './integrate.js'
import {
  checkOpenHandlesUnder,
  checkOpenHandlesUnderAsync,
  checkOpenInodeHandles,
  checkOpenInodeHandlesAsync,
} from './proc-handles.js'
import { dir, hash, id, socketDir, stable, state } from './paths.js'
import {
  isTransientFsError,
  OperationalFsError,
  probeFileExistsStrict,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import { activeFrozenVerifyDirs } from './supervisor.js'
import { gcOptions, type Config, type GcOptions, type WorkspaceLease } from './types.js'
import type { Store, Task } from './storage/store.js'

export const DEFAULT_QUARANTINE_GRACE_MS = 60_000

export type GcReport = {
  dryRun: boolean
  ttlHours: number
  quarantined: number
  worktreesRemoved: number
  branchesDeleted: number
  copiesRemoved: number
  runsCleaned: number
  socketsRemoved: number
  objectsRemoved: number
  skipped: string[]
}

type InspectState =
  | 'removable'
  | 'already-released'
  | 'no-workspace'
  | 'modified'
  | 'identity-mismatch'

type GcBatchRow = {
  id: string
  run: string
  run_epoch: number
  terminal_seq: number
  expected_tasks: string
  state: string
  created: number
  updated: number
}

// ONLY explicitly accepted, cancelled, failed, or blocked runs may be reclaimed by GC.
// Unaccepted `succeeded` Writers, `reconcile` runs, and Schema <16 `needsReverify` preserved
// Copy Writers are ALWAYS protected!
const SAFE_GC_PHASES = new Set(['accepted', 'cancelled', 'failed', 'blocked'])
const isTaskSafeForGc = (t: Task) => SAFE_GC_PHASES.has(t.phase) && !t.needsReverify
const FROZEN_VERIFY_DIR_RE = /^(?:vfy(?:idx)?-[0-9a-f-]{36}|\.rm-[0-9a-f-]{36})$/
const FROZEN_READER_VIEW_DIR_RE = /^rv-([0-9a-f]{32})(?:-([0-9a-f]{16}))?$/
const FROZEN_READER_VIEW_META_RE = /^rv-([0-9a-f]{32})(?:-([0-9a-f]{16}))?\.json$/
const FROZEN_READER_VIEW_PTR_RE = /^rv-([0-9a-f]{32})\.current\.json$/
const FROZEN_READER_VIEW_TMP_RE = /^(?:\.tmp(?:idx)?-[0-9a-f-]{36}|\.rm-[0-9a-f-]{36})$/
const ALLOWED_COPY_CONTAINER_ENTRIES = new Set(['base', 'manifest', 'work'])

// R28 P2-06 & R30 P1-01: O(1) indexed protection checks via `reader_view_refs` (ZERO full `tasks`
// JSON scans or `dispatch_outbox` deserialization!) with generation-aware active-reader protection!
function isReaderViewProtected(db: Store, viewId: string): boolean {
  return Boolean(db.row('SELECT 1 FROM reader_view_refs WHERE view_id=? LIMIT 1', viewId))
}

function hasActiveOutboxReaderForView(db: Store, viewId: string): boolean {
  return Boolean(
    db.row(
      "SELECT 1 FROM reader_view_refs WHERE view_id=? AND ref_key LIKE 'outbox:%' LIMIT 1",
      viewId,
    ),
  )
}

// R46: Nonblocking JSON reader (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync` regular-file check) so
// a FIFO or special file inside GC metadata/checkpoint/pointer/changes paths can never block GC!
function readJsonNonBlockingGc(
  p: string,
  maxBytes = 64 * 1024 * 1024,
): { ok: true; data: any } | { ok: false; missing: boolean } {
  const r = readRegularFileNonBlockingSync(p, maxBytes)
  if (!r.ok) return { ok: false, missing: Boolean(r.missing) }
  try {
    return { ok: true, data: JSON.parse(r.data.toString('utf8')) }
  } catch {
    return { ok: false, missing: false }
  }
}

function runGcWorker<T>(payload: Record<string, unknown>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const worker = new Worker(new URL('./snapshot-worker.js', import.meta.url), {
      workerData: payload,
    })
    let settled = false
    worker.once('message', (msg: T) => {
      settled = true
      resolve(msg)
    })
    worker.once('error', (err) => {
      if (!settled) {
        settled = true
        reject(err)
      }
    })
    worker.once('exit', (code) => {
      if (!settled) {
        settled = true
        reject(Error('GC worker exited without result: ' + code))
      }
    })
  })
}

function readCurrentReaderViewGen(canonicalViews: string, viewId: string): string | undefined {
  const ptrPath = join(canonicalViews, 'rv-' + viewId + '.current.json')
  const r = readJsonNonBlockingGc(ptrPath, 1024 * 1024)
  if (!r.ok) return undefined
  const parsed = r.data
  if (
    parsed &&
    typeof parsed === 'object' &&
    parsed.viewId === viewId &&
    typeof parsed.genId === 'string' &&
    /^[0-9a-f]{16}$/.test(parsed.genId)
  ) {
    return parsed.genId
  }
  return undefined
}

function isReaderViewGenProtected(
  db: Store,
  canonicalViews: string,
  viewId: string,
  genId: string | undefined,
): boolean {
  // Never reclaim ANY generation of `viewId` while active readers of `viewId` are open!
  if (hasActiveOutboxReaderForView(db, viewId)) return true
  if (!isReaderViewProtected(db, viewId)) return false
  if (!genId) return true
  const curGen = readCurrentReaderViewGen(canonicalViews, viewId)
  return !curGen || curGen === genId
}

function removeReadOnlyTreeOffThread(path: string): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const worker = new Worker(new URL('./snapshot-worker.js', import.meta.url), {
      workerData: { mode: 'remove-tree', path },
    })
    worker.once('message', () => resolve())
    worker.once('error', reject)
    worker.once('exit', (code) => {
      if (code !== 0) reject(Error('Reader-view cleanup worker exited ' + code))
    })
  })
}

function sweepReaderViewsSync(
  db: Store,
  cutoff: number,
  graceMs: number,
  dryRun: boolean,
  report: GcReport,
) {
  const viewsRoot = join(state, 'reader-views')
  if (!existsSync(viewsRoot)) return
  let canonicalViews: string | null = null
  try {
    canonicalViews = realpathSync(viewsRoot)
  } catch {}
  if (!canonicalViews) return
  for (const entry of readdirSync(canonicalViews)) {
    const full = join(canonicalViews, entry)
    if (FROZEN_READER_VIEW_TMP_RE.test(entry)) {
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isDirectory()) continue
      if (st.mtimeMs >= cutoff || Date.now() - st.ctimeMs < Math.max(graceMs, 60_000)) continue
      const handles = checkOpenHandlesUnder(full)
      if (!handles.ok || handles.handles.length > 0) continue
      if (dryRun) {
        report.skipped.push('dryRun orphan reader-view tmp: ' + entry)
        continue
      }
      try {
        chmodTreeWritableSync(full)
        rmSync(full, { recursive: true, force: true })
      } catch {}
      continue
    }
    const ptrMatch = FROZEN_READER_VIEW_PTR_RE.exec(entry)
    if (ptrMatch) {
      const viewId = ptrMatch[1]
      if (isReaderViewProtected(db, viewId)) continue
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isFile()) continue
      if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
      if (dryRun) continue
      let lockFd = -1
      try {
        lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
        if (!isReaderViewProtected(db, viewId)) {
          try {
            chmodSync(full, 0o600)
          } catch {}
          unlinkSync(full)
        }
      } catch {
      } finally {
        if (lockFd !== -1) {
          try {
            closeSync(lockFd)
          } catch {}
        }
      }
      continue
    }
    const metaMatch = FROZEN_READER_VIEW_META_RE.exec(entry)
    if (metaMatch) {
      const viewId = metaMatch[1]
      const genId = metaMatch[2]
      const dirName = genId ? `rv-${viewId}-${genId}` : `rv-${viewId}`
      if (
        isReaderViewGenProtected(db, canonicalViews, viewId, genId) ||
        existsSync(join(canonicalViews, dirName))
      ) {
        continue
      }
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isFile()) continue
      if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
      if (dryRun) continue
      let lockFd = -1
      try {
        lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
        if (
          !isReaderViewGenProtected(db, canonicalViews, viewId, genId) &&
          !existsSync(join(canonicalViews, dirName))
        ) {
          try {
            chmodSync(full, 0o600)
          } catch {}
          unlinkSync(full)
        }
      } catch {
      } finally {
        if (lockFd !== -1) {
          try {
            closeSync(lockFd)
          } catch {}
        }
      }
      continue
    }
    const m = FROZEN_READER_VIEW_DIR_RE.exec(entry)
    if (!m) continue
    const viewId = m[1]
    const genId = m[2]
    if (isReaderViewGenProtected(db, canonicalViews, viewId, genId)) continue
    const st = lstatSync(full, { throwIfNoEntry: false })
    if (!st || st.isSymbolicLink() || !st.isDirectory()) continue
    if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
    const handles = checkOpenHandlesUnder(full)
    if (!handles.ok || handles.handles.length > 0) continue
    if (dryRun) {
      report.skipped.push('dryRun orphan frozen reader view: ' + entry)
      continue
    }
    let lockFd = -1
    try {
      lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
    } catch {
      continue
    }
    try {
      if (isReaderViewGenProtected(db, canonicalViews, viewId, genId)) continue
      const preHandles = checkOpenHandlesUnder(full)
      if (!preHandles.ok || preHandles.handles.length > 0) continue
      const expectedId = identity(full)
      const claim = join(canonicalViews, '.rm-' + randomUUID())
      renameSync(full, claim)
      const cSt = lstatSync(claim, { throwIfNoEntry: false })
      const postHandles = checkOpenHandlesUnder(claim)
      if (
        cSt &&
        !cSt.isSymbolicLink() &&
        cSt.isDirectory() &&
        identity(claim) === expectedId &&
        postHandles.ok &&
        postHandles.handles.length === 0 &&
        !isReaderViewGenProtected(db, canonicalViews, viewId, genId)
      ) {
        const metaFile = full + '.json'
        try {
          chmodSync(metaFile, 0o600)
        } catch {}
        try {
          unlinkSync(metaFile)
        } catch {}
        if (!isReaderViewProtected(db, viewId)) {
          const ptrFile = join(canonicalViews, 'rv-' + viewId + '.current.json')
          try {
            if (readCurrentReaderViewGen(canonicalViews, viewId) === genId) {
              unlinkSync(ptrFile)
            }
          } catch {}
        }
        chmodTreeWritableSync(claim)
        rmSync(claim, { recursive: true, force: true })
      } else if (cSt && !existsSync(full)) {
        renameSync(claim, full)
      }
    } catch {
    } finally {
      if (lockFd !== -1) {
        try {
          closeSync(lockFd)
        } catch {}
      }
    }
  }
}

async function sweepReaderViewsAsync(
  db: Store,
  cutoff: number,
  graceMs: number,
  dryRun: boolean,
  report: GcReport,
) {
  const viewsRoot = join(state, 'reader-views')
  if (!existsSync(viewsRoot)) return
  let canonicalViews: string | null = null
  try {
    canonicalViews = realpathSync(viewsRoot)
  } catch {}
  if (!canonicalViews) return
  let nViews = 0
  for (const entry of readdirSync(canonicalViews)) {
    if (++nViews % 32 === 0) await new Promise<void>((r) => setImmediate(r))
    const full = join(canonicalViews, entry)
    if (FROZEN_READER_VIEW_TMP_RE.test(entry)) {
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isDirectory()) continue
      if (st.mtimeMs >= cutoff || Date.now() - st.ctimeMs < Math.max(graceMs, 60_000)) continue
      const handles = await checkOpenHandlesUnderAsync(full)
      if (!handles.ok || handles.handles.length > 0) continue
      if (dryRun) {
        report.skipped.push('dryRun orphan reader-view tmp: ' + entry)
        continue
      }
      try {
        await removeReadOnlyTreeOffThread(full)
      } catch {}
      continue
    }
    const ptrMatch = FROZEN_READER_VIEW_PTR_RE.exec(entry)
    if (ptrMatch) {
      const viewId = ptrMatch[1]
      if (isReaderViewProtected(db, viewId)) continue
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isFile()) continue
      if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
      if (dryRun) continue
      let lockFd = -1
      try {
        lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
        if (!isReaderViewProtected(db, viewId)) {
          try {
            chmodSync(full, 0o600)
          } catch {}
          unlinkSync(full)
        }
      } catch {
      } finally {
        if (lockFd !== -1) {
          try {
            closeSync(lockFd)
          } catch {}
        }
      }
      continue
    }
    const metaMatch = FROZEN_READER_VIEW_META_RE.exec(entry)
    if (metaMatch) {
      const viewId = metaMatch[1]
      const genId = metaMatch[2]
      const dirName = genId ? `rv-${viewId}-${genId}` : `rv-${viewId}`
      if (
        isReaderViewGenProtected(db, canonicalViews, viewId, genId) ||
        existsSync(join(canonicalViews, dirName))
      ) {
        continue
      }
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isFile()) continue
      if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
      if (dryRun) continue
      let lockFd = -1
      try {
        lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
        if (
          !isReaderViewGenProtected(db, canonicalViews, viewId, genId) &&
          !existsSync(join(canonicalViews, dirName))
        ) {
          try {
            chmodSync(full, 0o600)
          } catch {}
          unlinkSync(full)
        }
      } catch {
      } finally {
        if (lockFd !== -1) {
          try {
            closeSync(lockFd)
          } catch {}
        }
      }
      continue
    }
    const m = FROZEN_READER_VIEW_DIR_RE.exec(entry)
    if (!m) continue
    const viewId = m[1]
    const genId = m[2]
    if (isReaderViewGenProtected(db, canonicalViews, viewId, genId)) continue
    const st = lstatSync(full, { throwIfNoEntry: false })
    if (!st || st.isSymbolicLink() || !st.isDirectory()) continue
    if (st.mtimeMs >= cutoff || (graceMs > 0 && Date.now() - st.ctimeMs < graceMs)) continue
    const handles = await checkOpenHandlesUnderAsync(full)
    if (!handles.ok || handles.handles.length > 0) continue
    if (dryRun) {
      report.skipped.push('dryRun orphan frozen reader view: ' + entry)
      continue
    }
    let lockFd = -1
    let claimedForOffThreadRm: string | undefined
    try {
      lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 0)
    } catch {
      continue
    }
    try {
      const preHandles = await checkOpenHandlesUnderAsync(full)
      if (!preHandles.ok || preHandles.handles.length > 0) continue
      // Zero async yields between indexed protection check and atomic `renameSync`!
      if (isReaderViewGenProtected(db, canonicalViews, viewId, genId)) continue
      const expectedId = identity(full)
      const claim = join(canonicalViews, '.rm-' + randomUUID())
      renameSync(full, claim)
      const cSt = lstatSync(claim, { throwIfNoEntry: false })
      const postHandles = await checkOpenHandlesUnderAsync(claim)
      if (
        cSt &&
        !cSt.isSymbolicLink() &&
        cSt.isDirectory() &&
        identity(claim) === expectedId &&
        postHandles.ok &&
        postHandles.handles.length === 0 &&
        !isReaderViewGenProtected(db, canonicalViews, viewId, genId)
      ) {
        const metaFile = full + '.json'
        try {
          chmodSync(metaFile, 0o600)
        } catch {}
        try {
          unlinkSync(metaFile)
        } catch {}
        if (!isReaderViewProtected(db, viewId)) {
          const ptrFile = join(canonicalViews, 'rv-' + viewId + '.current.json')
          try {
            if (readCurrentReaderViewGen(canonicalViews, viewId) === genId) {
              unlinkSync(ptrFile)
            }
          } catch {}
        }
        claimedForOffThreadRm = claim
      } else if (cSt && !existsSync(full)) {
        renameSync(claim, full)
      }
    } catch {
    } finally {
      if (lockFd !== -1) {
        try {
          closeSync(lockFd)
        } catch {}
      }
    }
    if (claimedForOffThreadRm) {
      try {
        await removeReadOnlyTreeOffThread(claimedForOffThreadRm)
      } catch {}
    }
  }
}

// P1-02 & P1-04: In-process ownership guards so concurrent GC calls (or manual + periodic GC)
// can process independent repositories concurrently while guaranteeing only ONE executor owns
// any batch, run, or CAS prune cycle at a time (and `recoverGcReclaims*` never aborts a live batch!).
const activeGcBatches = new Set<string>()
const activeGcRuns = new Set<string>()
let activeCasPrune = false

function readUnixListeningPaths(): Set<string> | null {
  const paths = new Set<string>()
  if (process.platform === 'darwin') {
    try {
      const res = spawnSync('/usr/sbin/lsof', ['-U', '-F', 'n', '-n', '-P'], {
        encoding: 'utf8',
        timeout: 5000,
        maxBuffer: 8 * 1024 * 1024,
      })
      if (res.error) return null
      const errOut = typeof res.stderr === 'string' ? res.stderr.trim() : ''
      if (res.status !== 0 && !(res.status === 1 && !res.stdout.trim() && !errOut)) return null
      for (const line of res.stdout.split('\n')) {
        if (line.startsWith('n/')) paths.add(line.slice(1).trim())
      }
      return paths
    } catch {
      return null
    }
  }
  try {
    const raw = readFileSync('/proc/net/unix', 'utf8')
    for (const line of raw.split('\n').slice(1)) {
      const idx = line.indexOf('/')
      if (idx !== -1) paths.add(line.slice(idx).trim())
    }
    return paths
  } catch {
    return null
  }
}

function readUnixListeningPathsAsync(): Promise<Set<string> | null> {
  if (process.platform !== 'darwin') return Promise.resolve(readUnixListeningPaths())
  return new Promise((resolve) => {
    execFile(
      '/usr/sbin/lsof',
      ['-U', '-F', 'n', '-n', '-P'],
      { encoding: 'utf8', timeout: 5000, maxBuffer: 8 * 1024 * 1024 },
      (error, stdout, stderr) => {
        const out = typeof stdout === 'string' ? stdout : ''
        const errOut = typeof stderr === 'string' ? stderr.trim() : ''
        if (error) {
          const code = (error as any).code
          const killed = (error as any).killed
          if (killed || code !== 1 || out.trim() || errOut) return resolve(null)
        }
        const paths = new Set<string>()
        for (const line of out.split('\n')) {
          if (line.startsWith('n/')) paths.add(line.slice(1).trim())
        }
        resolve(paths)
      },
    )
  })
}

function isDeadSocketCandidateSync(
  db: Store,
  full: string,
  sockId: string,
  now: number,
  cutoff: number,
  graceMs: number,
): { dev: bigint; ino: bigint } | null {
  const st = lstatSync(full, { throwIfNoEntry: false, bigint: true })
  if (!st || st.isSymbolicLink() || !st.isSocket()) return null

  const hostRow = db.row('SELECT id, state FROM hosts WHERE id=?', sockId) as
    | { id: string; state: string }
    | undefined
  if (hostRow && hostRow.state !== 'dead') return null
  if (db.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', sockId)) return null
  if (db.row('SELECT 1 FROM host_attempts WHERE (host=? OR attempt=?) AND closed=0', sockId, sockId))
    return null
  if (db.row("SELECT 1 FROM dispatch_outbox WHERE attempt_id=? AND state!='closed'", sockId))
    return null

  const hasDeadHost = hostRow?.state === 'dead'
  const hasClosedAttempt =
    !hostRow && Boolean(db.row('SELECT 1 FROM attempts WHERE id=? AND closed=1', sockId))
  const mtimeMs = Number(st.mtimeMs)
  if (hasDeadHost || hasClosedAttempt) {
    const sockGrace = Math.min(graceMs, 60_000)
    if (now - mtimeMs < sockGrace) return null
  } else {
    // Completely unrecorded orphan socket: only prune once older than full TTL!
    if (mtimeMs >= cutoff) return null
  }
  return { dev: st.dev, ino: st.ino }
}

// P1-03 & F9: Per-socket fresh DB + strict `st.isSocket()` + fail-closed `/proc/net/unix` verification
// with ZERO async yields between authorization check and synchronous `unlinkSync`!
function trySweepDeadSocketSync(
  db: Store,
  sockDir: string,
  entry: string,
  sockId: string,
  now: number,
  cutoff: number,
  graceMs: number,
  dryRun: boolean,
): boolean {
  const full = join(sockDir, entry)
  if (!isDeadSocketCandidateSync(db, full, sockId, now, cutoff, graceMs)) return false
  // P1-03 & F9: Re-read `/proc/net/unix` fresh for this specific candidate immediately before unlinking;
  // fail closed (skip deletion) if procfs cannot be read!
  const listeningPaths = readUnixListeningPaths()
  if (!listeningPaths || listeningPaths.has(full)) return false
  if (!dryRun) {
    try {
      unlinkSync(full)
    } catch {
      return false
    }
  }
  return true
}

// Non-blocking Darwin async socket sweep: runs `lsof` asynchronously, then re-validates inode +
// fresh SQLite rows synchronously with zero async yields before `unlinkSync`.
async function trySweepDeadSocketAsync(
  db: Store,
  sockDir: string,
  entry: string,
  sockId: string,
  now: number,
  cutoff: number,
  graceMs: number,
  dryRun: boolean,
): Promise<boolean> {
  if (process.platform !== 'darwin') {
    return trySweepDeadSocketSync(db, sockDir, entry, sockId, now, cutoff, graceMs, dryRun)
  }
  const full = join(sockDir, entry)
  const pre = isDeadSocketCandidateSync(db, full, sockId, now, cutoff, graceMs)
  if (!pre) return false
  const listeningPaths = await readUnixListeningPathsAsync()
  if (!listeningPaths || listeningPaths.has(full)) return false
  // Re-verify fresh SQLite state and identical socket inode with ZERO yields before unlinking.
  const post = isDeadSocketCandidateSync(db, full, sockId, Date.now(), cutoff, graceMs)
  if (!post || post.dev !== pre.dev || post.ino !== pre.ino) return false
  if (!dryRun) {
    try {
      unlinkSync(full)
    } catch {
      return false
    }
  }
  return true
}

// F7: Shared atomic Cycle 1 quarantine batch creation used by BOTH `runGc` & `runGcAsync`.
function createQuarantineBatchAtomically(
  db: Store,
  runId: string,
  expectedEpoch: number,
  expectedSeq: number,
  expectedTaskIds: string[],
  cutoff: number,
  now: number,
): string | null {
  const batchId = id()
  const batchNow = Date.now()
  const ok = db.tx(() => {
    const freshRun = db.row('SELECT id, epoch, created FROM runs WHERE id=?', runId)
    const freshEv = db.row(
      'SELECT coalesce(max(seq), 0) AS seq, max(at) AS at FROM events WHERE run=?',
      runId,
    )
    const freshTasks = freshRun ? db.all(runId) : []
    const liveInt = db.row(
      "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
      runId,
    )
    const openAtt = db.row(
      'SELECT 1 FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=? AND a.closed=0 LIMIT 1',
      runId,
    )
    const dupBatch = db.row(
      "SELECT 1 FROM gc_batches WHERE run=? AND state IN ('quarantining','quarantined','all_verified','deletion_committed','restoring','reconcile') LIMIT 1",
      runId,
    )
    if (
      !freshRun ||
      liveInt ||
      openAtt ||
      dupBatch ||
      freshRun.epoch !== expectedEpoch ||
      Number(freshEv?.seq ?? 0) !== expectedSeq ||
      Number(freshEv?.at ?? freshRun.created ?? now) >= cutoff ||
      !freshTasks.length ||
      !freshTasks.every((t) => isTaskSafeForGc(t))
    ) {
      return false
    }
    db.exec(
      "INSERT INTO gc_batches(id,run,run_epoch,terminal_seq,expected_tasks,state,created,updated) VALUES(?,?,?,?,?,'quarantining',?,?)",
      batchId,
      runId,
      expectedEpoch,
      expectedSeq,
      JSON.stringify(expectedTaskIds),
      batchNow,
      batchNow,
    )
    return true
  })
  return ok ? batchId : null
}

// F2: Atomically re-verify run epoch, terminal seq, zero open attempts/outbox/integrations,
// and closed attempt state immediately BEFORE removing each attempt or integration artifact dir!
function hasActiveResumeDependentInTx(
  db: Store,
  attemptId: string,
  ownerTaskId: string | undefined,
  isCurrentOwnerRef: boolean,
  cutoff: number,
): boolean {
  if (
    db.row(
      "SELECT 1 FROM dispatch_outbox WHERE state!='closed' AND json_valid(job) AND json_extract(job, '$.resumeFrom')=? LIMIT 1",
      attemptId,
    )
  ) {
    return true
  }
  return Boolean(
    db.row(
      `SELECT 1
       FROM tasks t2
       JOIN run_specs rs ON rs.run = t2.run
       JOIN runs r2 ON r2.id = t2.run
       WHERE (
           (json_valid(t2.data) AND json_extract(t2.data, '$.resumeFrom') = ?)
           OR (
             (NOT json_valid(t2.data) OR json_extract(t2.data, '$.resumeFrom') IS NULL)
             AND (
               (
                 SELECT json_extract(o.job, '$.resumeFrom')
                 FROM dispatch_outbox o
                 JOIN attempts a ON o.attempt_id = a.id
                 WHERE a.task = t2.id AND json_valid(o.job)
                 ORDER BY a.n ASC, a.rowid ASC
                 LIMIT 1
               ) = ?
               OR (
                 ? = 1
                 AND (? IS NOT NULL)
                 AND NOT EXISTS (SELECT 1 FROM attempts a2 WHERE a2.task = t2.id)
                 AND json_valid(rs.spec)
                 AND json_extract(rs.spec, '$.resume') = ?
               )
             )
           )
         )
         AND (
           t2.phase IN ('queued', 'waiting', 'preparing', 'running')
           OR (
             t2.phase IN ('failed', 'blocked')
             AND coalesce((SELECT max(e.at) FROM events e WHERE e.run = t2.run), r2.created) >= ?
           )
         )
       LIMIT 1`,
      attemptId,
      attemptId,
      isCurrentOwnerRef ? 1 : 0,
      ownerTaskId ?? null,
      ownerTaskId ?? null,
      cutoff,
    ),
  )
}

function addResumeProtectedAttempts(
  db: Store,
  cutoff: number,
  protectedAttempts: Set<string>,
) {
  const rows = db.rows(
    `SELECT DISTINCT
       t2.id AS dep_task,
       CASE WHEN json_valid(t2.data) THEN json_extract(t2.data, '$.resumeFrom') ELSE NULL END AS resume_from,
       (
         SELECT json_extract(o.job, '$.resumeFrom')
         FROM dispatch_outbox o
         JOIN attempts a ON o.attempt_id = a.id
         WHERE a.task = t2.id AND json_valid(o.job)
         ORDER BY a.n ASC, a.rowid ASC
         LIMIT 1
       ) AS outbox_resume_from,
       CASE WHEN json_valid(rs.spec) THEN json_extract(rs.spec, '$.resume') ELSE NULL END AS target_task
     FROM tasks t2
     JOIN run_specs rs ON rs.run = t2.run
     JOIN runs r2 ON r2.id = t2.run
     WHERE (
         (json_valid(t2.data) AND json_extract(t2.data, '$.resumeFrom') IS NOT NULL)
         OR (json_valid(rs.spec) AND json_extract(rs.spec, '$.resume') IS NOT NULL)
       )
       AND (
         t2.phase IN ('queued', 'waiting', 'preparing', 'running')
         OR (
           t2.phase IN ('failed', 'blocked')
           AND coalesce((SELECT max(e.at) FROM events e WHERE e.run = t2.run), r2.created) >= ?
         )
       )`,
    cutoff,
  ) as {
    dep_task: string
    resume_from: string | null
    outbox_resume_from: string | null
    target_task: string | null
  }[]
  for (const r of rows) {
    if (typeof r.resume_from === 'string' && r.resume_from) {
      protectedAttempts.add(r.resume_from)
      continue
    }
    if (typeof r.outbox_resume_from === 'string' && r.outbox_resume_from) {
      protectedAttempts.add(r.outbox_resume_from)
      continue
    }
    if (!r.target_task) continue
    if (db.row('SELECT 1 FROM attempts WHERE task=? LIMIT 1', r.dep_task)) continue
    const priorRow = db.row('SELECT data FROM tasks WHERE id=?', r.target_task) as
      | { data: string }
      | undefined
    if (!priorRow) continue
    try {
      const prior = JSON.parse(priorRow.data)
      if (typeof prior?.ref === 'string' && prior.ref) {
        protectedAttempts.add(prior.ref)
      }
    } catch {}
  }
}

function addActiveHostProtectedAttempts(db: Store, protectedAttempts: Set<string>) {
  // R52 P1-07: Shared multiplexed hosts persist `owner` and `host-events` inside the seed attempt
  // directory (`dir(host.id)`). Protect ALL non-dead hosts and any host with open lanes!
  for (const r of db.rows("SELECT id FROM hosts WHERE state != 'dead'")) {
    if (r?.id) protectedAttempts.add(String(r.id))
  }
  for (const r of db.rows('SELECT DISTINCT host FROM host_attempts WHERE closed = 0')) {
    if (r?.host) protectedAttempts.add(String(r.host))
  }
}

function verifyRunSafeForArtifactCleanupTx(
  db: Store,
  runId: string,
  expectedEpoch: number,
  expectedSeq: number,
  cutoff: number,
  attemptId?: string,
  deleteCasRefs = false,
): boolean {
  return db.tx(() => {
    const freshRun = db.row('SELECT id, epoch, created FROM runs WHERE id=?', runId)
    if (!freshRun || freshRun.epoch !== expectedEpoch) return false
    const freshEv = db.row(
      'SELECT coalesce(max(seq), 0) AS seq, max(at) AS at FROM events WHERE run=?',
      runId,
    )
    if (Number(freshEv?.seq ?? 0) !== expectedSeq) return false
    if (Number(freshEv?.at ?? freshRun.created ?? Date.now()) >= cutoff) return false
    if (
      db.row(
        "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
        runId,
      )
    )
      return false
    if (
      db.row(
        'SELECT 1 FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=? AND a.closed=0 LIMIT 1',
        runId,
      )
    )
      return false
    if (
      db.row(
        "SELECT 1 FROM dispatch_outbox o JOIN attempts a ON o.attempt_id=a.id JOIN tasks t ON a.task=t.id WHERE t.run=? AND o.state!='closed' LIMIT 1",
        runId,
      )
    )
      return false
    const freshTasks = db.all(runId)
    if (!freshTasks.length || !freshTasks.every((t) => isTaskSafeForGc(t))) return false
    if (attemptId) {
      const attRow = db.row('SELECT task, closed FROM attempts WHERE id=?', attemptId) as
        | { task: string; closed: number }
        | undefined
      if (attRow && attRow.closed !== 1) return false
      // R52 P1-07: Never delete an attempt directory that still backs a live or draining shared host!
      if (
        db.row("SELECT 1 FROM hosts WHERE id=? AND state!='dead' LIMIT 1", attemptId) ||
        db.row('SELECT 1 FROM host_attempts WHERE host=? AND closed=0 LIMIT 1', attemptId)
      ) {
        return false
      }
      const ownerTask = attRow ? freshTasks.find((t) => t.id === attRow.task) : undefined
      if (
        hasActiveResumeDependentInTx(
          db,
          attemptId,
          ownerTask?.id,
          Boolean(ownerTask && ownerTask.ref === attemptId),
          cutoff,
        )
      ) {
        return false
      }
      if (deleteCasRefs) {
        db.exec('DELETE FROM cas_refs WHERE attempt=?', attemptId)
        db.markAttemptArtifactsCleanedInTx(attemptId)
        try {
          unlinkSync(join(dir(attemptId), 'native-session'))
        } catch (e: any) {
          if (e?.code !== 'ENOENT') throw e
        }
      }
    }
    return true
  })
}

function validateBatchRunEligibilitySync(
  db: Store,
  batch: GcBatchRow,
  expectedTaskIds: string[],
  memberIds: string[],
  requiredMemberState: 'quarantined' | 'deleting',
  cutoff: number,
): { ok: true; tasks: Task[] } | { ok: false; reason: string } {
  const runId = batch.run
  const runRow = db.row('SELECT id, epoch, created FROM runs WHERE id=?', runId)
  if (!runRow) return { ok: false, reason: 'Run missing for GC batch: ' + runId }
  if (runRow.epoch !== batch.run_epoch) {
    return { ok: false, reason: 'Run epoch changed for GC batch: ' + runId }
  }
  const evRow = db.row(
    'SELECT coalesce(max(seq), 0) AS seq, max(at) AS at FROM events WHERE run=?',
    runId,
  )
  const freshSeq = Number(evRow?.seq ?? 0)
  const freshTerminalAt = Number(evRow?.at ?? runRow.created ?? Date.now())
  if (freshSeq !== batch.terminal_seq) {
    return { ok: false, reason: 'Run events advanced for GC batch: ' + runId }
  }
  if (freshTerminalAt >= cutoff) {
    return { ok: false, reason: 'Run terminal timestamp no longer past TTL: ' + runId }
  }
  const liveInt = db.row(
    "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
    runId,
  )
  if (liveInt) return { ok: false, reason: 'Active integration exists for run: ' + runId }
  const openAtt = db.row(
    'SELECT 1 FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=? AND a.closed=0 LIMIT 1',
    runId,
  )
  if (openAtt) return { ok: false, reason: 'Open attempt exists for run: ' + runId }
  const openOutbox = db.row(
    "SELECT 1 FROM dispatch_outbox o JOIN attempts a ON o.attempt_id=a.id JOIN tasks t ON a.task=t.id WHERE t.run=? AND o.state!='closed' LIMIT 1",
    runId,
  )
  if (openOutbox) return { ok: false, reason: 'Pending dispatch outbox exists for run: ' + runId }

  const freshTasks = db.all(runId)
  if (!freshTasks.length) return { ok: false, reason: 'Run has no tasks: ' + runId }
  const nonWsHolders = new Set<string>(
    db
      .rows(
        "SELECT DISTINCT holder FROM leases WHERE NOT (k GLOB 'path:*' OR k GLOB 'inode:*' OR k GLOB 'branch:*')",
      )
      .map((r: any) => String(r.holder)),
  )
  const anyHolders = new Set<string>(
    db.rows('SELECT DISTINCT holder FROM leases').map((r: any) => String(r.holder)),
  )
  const allSafe = freshTasks.every(
    (t) =>
      isTaskSafeForGc(t) &&
      !(t.phase === 'failed' || t.phase === 'blocked'
        ? nonWsHolders.has(t.id)
        : anyHolders.has(t.id)),
  )
  if (!allSafe) return { ok: false, reason: 'Task phase or lease changed for run: ' + runId }
  const noUnquarantined = freshTasks.every(
    (t) => !t.work?.writer || t.workspaceReleasedAt || expectedTaskIds.includes(t.id),
  )
  if (!noUnquarantined) {
    return { ok: false, reason: 'Unquarantined live writer exists for run: ' + runId }
  }
  for (const mid of memberIds) {
    const mRow = db.row('SELECT state FROM gc_reclaims WHERE id=? AND batch_id=?', mid, batch.id)
    if (!mRow || mRow.state !== requiredMemberState) {
      return {
        ok: false,
        reason: 'GC member state changed concurrently (' + (mRow?.state ?? 'missing') + '): ' + mid,
      }
    }
  }
  return { ok: true, tasks: freshTasks }
}

// P1-01 & P1-02: Conditional atomic `quarantined -> all_verified` transition.
function enterBatchAllVerifiedAtomically(
  db: Store,
  batch: GcBatchRow,
  expectedTaskIds: string[],
  qRows: GcReclaimRow[],
  cutoff: number,
): { ok: true; tasks: Task[] } | { ok: false; reason: string } {
  const memberIds = qRows.map((r) => r.id)
  return db.tx(() => {
    const cur = db.row('SELECT state FROM gc_batches WHERE id=?', batch.id)
    if (!cur || cur.state !== 'quarantined') {
      return {
        ok: false as const,
        reason: 'GC batch no longer quarantined (' + (cur?.state ?? 'missing') + '): ' + batch.id,
      }
    }
    const checkRes = validateBatchRunEligibilitySync(
      db,
      batch,
      expectedTaskIds,
      memberIds,
      'quarantined',
      cutoff,
    )
    if (!checkRes.ok) return checkRes
    const delTs = Date.now()
    const bUpd = db.exec(
      "UPDATE gc_batches SET state='all_verified',updated=? WHERE id=? AND state='quarantined'",
      delTs,
      batch.id,
    )
    if (bUpd.changes !== 1) {
      return { ok: false as const, reason: 'GC batch state changed before all_verified: ' + batch.id }
    }
    for (const r of qRows) {
      const mUpd = db.exec(
        "UPDATE gc_reclaims SET state='deleting',updated=? WHERE id=? AND batch_id=? AND state='quarantined'",
        delTs,
        r.id,
        batch.id,
      )
      if (mUpd.changes !== 1) {
        throw Error('GC member state changed concurrently during all_verified transition')
      }
    }
    for (const r of qRows) r.state = 'deleting'
    return { ok: true as const, tasks: checkRes.tasks }
  })
}

// P1-01: Conditional atomic `all_verified -> deletion_committed` commit executed AFTER all async
// safety checks complete, inside ONE synchronous SQLite `BEGIN IMMEDIATE` transaction!
function commitBatchDeletionAtomically(
  db: Store,
  batch: GcBatchRow,
  expectedTaskIds: string[],
  qRows: GcReclaimRow[],
  cutoff: number,
): { ok: true; tasks: Task[] } | { ok: false; reason: string } {
  const memberIds = qRows.map((r) => r.id)
  return db.tx(() => {
    const cur = db.row('SELECT state FROM gc_batches WHERE id=?', batch.id)
    if (!cur || cur.state !== 'all_verified') {
      return {
        ok: false as const,
        reason: 'GC batch no longer all_verified (' + (cur?.state ?? 'missing') + '): ' + batch.id,
      }
    }
    const checkRes = validateBatchRunEligibilitySync(
      db,
      batch,
      expectedTaskIds,
      memberIds,
      'deleting',
      cutoff,
    )
    if (!checkRes.ok) return checkRes
    const upd = db.exec(
      `UPDATE gc_batches
       SET state='deletion_committed',updated=?
       WHERE id=?
         AND state='all_verified'
         AND EXISTS (SELECT 1 FROM runs WHERE id=gc_batches.run AND epoch=gc_batches.run_epoch)
         AND terminal_seq=(SELECT coalesce(max(seq), 0) FROM events WHERE run=gc_batches.run)
         AND NOT EXISTS (
           SELECT 1 FROM integrations
           WHERE run=gc_batches.run
             AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')
         )
         AND NOT EXISTS (
           SELECT 1 FROM tasks
           WHERE run=gc_batches.run
             AND phase NOT IN ('succeeded','failed','cancelled','accepted','blocked')
         )`,
      Date.now(),
      batch.id,
    )
    if (upd.changes !== 1) {
      return {
        ok: false as const,
        reason:
          'Conditional deletion_committed commit rejected due to concurrent run activity: ' +
          batch.run,
      }
    }
    return { ok: true as const, tasks: checkRes.tasks }
  })
}

// P1-04: Two-phase persistent CAS object pruning shared by `runGc` & `runGcAsync`.
const CAS_HEX64_RE = /^[0-9a-f]{64}$/

// R48 P1-05 & R49 P1-07: Validate structural integrity of EVERY `changes` manifest entry,
// explicitly rejecting mixed representations (e.g. top-level `digest` combined with `file`/`old`/
// `deleted`/`directory`) as well as nulls, invalid digests, or malformed objects!
export function extractChangeDigestsData(items: unknown, out: Set<string>): boolean {
  if (!Array.isArray(items)) return false
  for (const item of items) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) return false
    const rec = item as Record<string, any>
    if (typeof rec.path !== 'string' || rec.path.length === 0) return false
    const hasDigest = Object.prototype.hasOwnProperty.call(rec, 'digest')
    const hasFile = Object.prototype.hasOwnProperty.call(rec, 'file') && rec.file !== undefined
    const hasOld = Object.prototype.hasOwnProperty.call(rec, 'old') && rec.old !== undefined
    const isDeleted = rec.deleted === true
    const isDirectory = rec.directory === true
    const kinds =
      Number(hasDigest) + Number(hasFile || hasOld) + Number(isDeleted) + Number(isDirectory)
    if (kinds !== 1) return false
    if (hasDigest) {
      if (typeof rec.digest !== 'string' || !CAS_HEX64_RE.test(rec.digest)) return false
      out.add(rec.digest)
      continue
    }
    if (hasFile || hasOld) {
      if (hasFile) {
        if (
          !rec.file ||
          typeof rec.file !== 'object' ||
          typeof rec.file.digest !== 'string' ||
          !CAS_HEX64_RE.test(rec.file.digest)
        )
          return false
        out.add(rec.file.digest)
      }
      if (hasOld) {
        if (
          !rec.old ||
          typeof rec.old !== 'object' ||
          typeof rec.old.digest !== 'string' ||
          !CAS_HEX64_RE.test(rec.old.digest)
        )
          return false
        out.add(rec.old.digest)
      }
      continue
    }
  }
  return true
}

// P1-04, R47 P1-11 & R48 P1-05: Return explicit read/validation status so ANY unreadable,
// oversized, or structurally malformed `changes` file fails closed and aborts CAS pruning!
function extractChangeDigests(
  changesFile: string,
  out: Set<string>,
): { ok: true } | { ok: false; missing: boolean } {
  const r = readJsonNonBlockingGc(changesFile)
  if (!r.ok) return { ok: false, missing: r.missing }
  return extractChangeDigestsData(r.data, out) ? { ok: true } : { ok: false, missing: false }
}

// R49 P2-11: Off-thread worker entry point for `pruneCasObjectsAsync()` so up-to-64 MiB
// `changes` JSON reads, parsing, and strict entry validation NEVER run on the scheduler thread!
export function scanCasChangesSync(runsRoot: string):
  | { ok: true; attempts: { attempt: string; digests: string[] }[] }
  | { ok: false; reason: string } {
  let runsRootExists = false
  try {
    runsRootExists = probeFileExistsStrict(runsRoot)
  } catch {
    return { ok: false, reason: 'runs directory unreadable; aborted CAS object pruning' }
  }
  if (!runsRootExists) return { ok: true, attempts: [] }
  let attempts: string[]
  try {
    attempts = readdirSync(runsRoot)
  } catch {
    return { ok: false, reason: 'runs directory unreadable; aborted CAS object pruning' }
  }
  const collected: { attempt: string; digests: string[] }[] = []
  for (const attempt of attempts) {
    const changesFile = join(runsRoot, attempt, 'changes')
    const attDigests = new Set<string>()
    const extracted = extractChangeDigests(changesFile, attDigests)
    if (!extracted.ok) {
      if (!extracted.missing) {
        return {
          ok: false,
          reason: 'unreadable changes file aborted CAS object pruning: ' + attempt,
        }
      }
      continue
    }
    if (attDigests.size > 0) collected.push({ attempt, digests: [...attDigests] })
  }
  return { ok: true, attempts: collected }
}

// R49 P1-08 & P2-11: Off-thread Copy GC manifest validation (`hash(stable(files)) === baseline`
// + legacy `base/` file-list verification) so up-to-64 MiB Copy manifests never block `runGcAsync()`!
export function inspectCopyGcManifestSync(
  copyDir: string,
  w: Extract<WorkspaceLease, { kind: 'copy' }>,
):
  | {
      ok: true
      workInit: RecordedInventory
      baseInit: RecordedInventory
      legacyBaseOk?: boolean
    }
  | { ok: false; state: 'identity-mismatch' | 'modified'; reason: string } {
  const manifestInfo = readCopyManifestInventories(copyDir)
  if (
    !manifestInfo.manifestValid ||
    !Array.isArray(manifestInfo.parsed?.files) ||
    manifestInfo.parsed?.baseline !== w.baseline ||
    hash(stable(manifestInfo.parsed.files)) !== w.baseline ||
    manifestInfo.parsed?.origin !== w.origin ||
    manifestInfo.parsed?.originIdentity !== w.originIdentity ||
    manifestInfo.parsed?.identity !== w.identity
  ) {
    return { ok: false, state: 'identity-mismatch', reason: 'copy manifest mismatch' }
  }
  let legacyBaseOk: boolean | undefined
  if (manifestInfo.baseInit.state === 'absent') {
    legacyBaseOk = verifyLegacyCopyBaseAgainstManifest(
      join(copyDir, 'base'),
      manifestInfo.parsed.files,
    )
  }
  return {
    ok: true,
    workInit: manifestInfo.workInit,
    baseInit: manifestInfo.baseInit,
    legacyBaseOk,
  }
}

type CasPendingRow = {
  path: string
  attempt: string | null
  file_identity: string | null
  state: string
  created: number
  updated: number
  claim_path?: string | null
}

const CAS_PENDING_NAME_RE = /^\.(?:pending|rm)-[0-9a-f-]{36}$/

function statPendingSafe(p: string): { status: 'ok'; st: Stats } | { status: 'missing' } | { status: 'error' } {
  try {
    const st = lstatSync(p, { throwIfNoEntry: false })
    if (!st) return { status: 'missing' }
    return { status: 'ok', st }
  } catch {
    return { status: 'error' }
  }
}

// P0-02 & B2: Atomic rename-claim + inode verification before unlinking a CAS temp file!
// When `trackedRowPath` & `db` are provided, conditionally persists `claim_path` BEFORE `renameSync`
// (fencing against concurrent `work.ts` claim_path updates or `preserved` transitions) so an
// interrupted rename-claim never orphans an externally replaced inode as untracked `.rm-*`!
function atomicClaimAndUnlinkPending(
  targetPath: string,
  expectedIdentity: string,
  db?: Store,
  trackedRowPath?: string,
  expectedOldClaimPath?: string | null,
): { outcome: 'removed' | 'preserved'; claimPath?: string } {
  const claim = join(dirname(targetPath), '.rm-' + randomUUID())
  if (db && trackedRowPath) {
    try {
      const upd = db.exec(
        "UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND (state!='preserved' OR file_identity IS NULL) AND coalesce(claim_path,'')=?",
        claim,
        Date.now(),
        trackedRowPath,
        expectedOldClaimPath ?? '',
      )
      if (upd.changes !== 1) return { outcome: 'preserved' }
    } catch {
      return { outcome: 'preserved' }
    }
  }
  try {
    renameSync(targetPath, claim)
  } catch (e: any) {
    if (db && trackedRowPath) {
      try {
        db.exec(
          'UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND claim_path=?',
          expectedOldClaimPath ?? null,
          Date.now(),
          trackedRowPath,
          claim,
        )
      } catch {}
    }
    if (e?.code === 'ENOENT') return { outcome: 'removed', claimPath: expectedOldClaimPath ?? undefined }
    return { outcome: 'preserved' }
  }
  let claimSt: ReturnType<typeof lstatSync> | undefined
  try {
    claimSt = lstatSync(claim, { bigint: true, throwIfNoEntry: false })
  } catch {
    return { outcome: 'preserved', claimPath: claim }
  }
  if (!claimSt) return { outcome: 'removed', claimPath: claim }
  if (
    !claimSt.isFile() ||
    claimSt.isSymbolicLink() ||
    `${claimSt.dev}-${claimSt.ino}` !== expectedIdentity
  ) {
    let rolledBack = false
    try {
      linkSync(claim, targetPath)
      unlinkSync(claim)
      rolledBack = true
    } catch {}
    if (rolledBack && db && trackedRowPath) {
      try {
        db.exec(
          'UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND claim_path=?',
          expectedOldClaimPath ?? null,
          Date.now(),
          trackedRowPath,
          claim,
        )
      } catch {}
    }
    return { outcome: 'preserved', claimPath: rolledBack ? (expectedOldClaimPath ?? undefined) : claim }
  }
  try {
    unlinkSync(claim)
    return { outcome: 'removed', claimPath: claim }
  } catch {
    return { outcome: 'preserved', claimPath: claim }
  }
}

function tryReclaimUntrackedPendingLocked(
  db: Store,
  full: string,
  fileId: string,
  cutoff: number,
): boolean {
  return db.tx(() => {
    if (db.row('SELECT 1 FROM cas_pending WHERE path=? OR claim_path=?', full, full)) {
      return false
    }
    let liveSt: ReturnType<typeof lstatSync> | undefined
    try {
      liveSt = lstatSync(full, { bigint: true, throwIfNoEntry: false })
    } catch {
      return false
    }
    if (
      !liveSt ||
      liveSt.isSymbolicLink() ||
      !liveSt.isFile() ||
      liveSt.mtimeMs >= cutoff ||
      `${liveSt.dev}-${liveSt.ino}` !== fileId
    ) {
      return false
    }
    return atomicClaimAndUnlinkPending(full, fileId).outcome === 'removed'
  })
}

function promoteClaimRowForReclaim(db: Store, r: CasPendingRow, claimPath: string): boolean {
  return db.tx(() => {
    if (statPendingSafe(r.path).status !== 'missing') return false
    const live = db.row(
      "SELECT state, file_identity, attempt, created, claim_path FROM cas_pending WHERE path=? AND (state!='preserved' OR file_identity IS NULL) AND claim_path=?",
      r.path,
      claimPath,
    ) as
      | {
          state: string
          file_identity: string | null
          attempt: string | null
          created: number
          claim_path: string
        }
      | undefined
    if (!live) return false
    const now = Date.now()
    const ins = db.exec(
      'INSERT OR IGNORE INTO cas_pending(path,attempt,file_identity,state,created,updated,claim_path) VALUES(?,?,?,?,?,?,NULL)',
      claimPath,
      live.attempt,
      live.file_identity,
      live.state,
      live.created,
      now,
    )
    if (ins.changes !== 1) return false
    const del = db.exec('DELETE FROM cas_pending WHERE path=? AND claim_path=?', r.path, claimPath)
    if (del.changes !== 1) throw Error('Failed to atomically promote cas_pending claim row')
    return true
  })
}

// P2-01, P0-02 & B2: Crash-recoverable cleanup for persisted `cas_pending` temporary CAS files,
// strictly separating 3 ownership states:
// 1. Recorded & matching identity -> normal TTL/handle check + atomic rename-claim unlink;
// 2. Recorded & MISMATCHED identity (at either `path` OR persisted `claim_path`) -> PERMANENTLY
//    FORBIDDEN from auto-deletion (`preserved`), even under `--prune-objects` past TTL!
// 3. Never recorded identity (`NULL`) or untracked `.pending-<uuid>` -> reclaimed ONLY past TTL
//    under `--prune-objects` with zero open inode handles + fresh transactional DB check!
function recoverCasPendingSync(
  db: Store,
  cutoff: number,
  dryRun: boolean,
  includeUntrackedExpired: boolean,
): number {
  const objRoot = join(state, 'objects')
  if (!existsSync(objRoot)) return 0
  let canonicalObjRoot: string
  try {
    canonicalObjRoot = realpathSync(objRoot)
  } catch {
    return 0
  }
  let removed = 0
  const handledPaths = new Set<string>()
  const rows = db.rows(
    "SELECT * FROM cas_pending WHERE state IN ('planned','active','preserved') ORDER BY created",
  ) as CasPendingRow[]
  for (const r of rows) {
    handledPaths.add(r.path)
    if (r.claim_path) handledPaths.add(r.claim_path)
    const pathInfo = statPendingSafe(r.path)
    const claimInfo = r.claim_path ? statPendingSafe(r.claim_path) : ({ status: 'missing' } as const)
    if (pathInfo.status === 'error' || claimInfo.status === 'error') {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    if (pathInfo.status === 'missing' && claimInfo.status === 'missing') {
      if (!dryRun) {
        db.exec(
          "DELETE FROM cas_pending WHERE path=? AND coalesce(claim_path,'')=?",
          r.path,
          r.claim_path ?? '',
        )
      }
      continue
    }
    if (r.state === 'preserved' && r.file_identity) continue
    // If both original path AND persisted claim_path exist simultaneously, fail closed and preserve both.
    if (pathInfo.status === 'ok' && claimInfo.status === 'ok') {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const targetPath = pathInfo.status === 'ok' ? r.path : r.claim_path!
    const st = pathInfo.status === 'ok' ? pathInfo.st : (claimInfo as { status: 'ok'; st: Stats }).st
    if (st.isSymbolicLink() || !st.isFile()) {
      if (!dryRun) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    let realRes: string
    try {
      realRes = realpathSync(targetPath)
    } catch {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    if (
      realRes !== targetPath ||
      dirname(realRes) !== canonicalObjRoot ||
      !CAS_PENDING_NAME_RE.test(basename(realRes))
    ) {
      if (!dryRun) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    let curId: string
    try {
      curId = identity(realRes)
    } catch {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const expired = st.mtimeMs < cutoff
    // State 2 (P0-02): Recorded identity explicitly MISMATCHES live inode -> NEVER auto-delete!
    if (r.file_identity && curId !== r.file_identity) {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    // State 3: Null identity (`planned` crash before openSync) -> only eligible past TTL under pruneObjects
    if (!r.file_identity && (!includeUntrackedExpired || !expired)) {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const attemptOpen = Boolean(
      r.attempt && db.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', r.attempt),
    )
    if (attemptOpen && !expired) continue
    if (!expired && Date.now() - st.mtimeMs < 5000 && !includeUntrackedExpired) continue
    const handles = checkOpenInodeHandles(new Set([curId]))
    if (!handles.ok || handles.handles.length > 0) continue
    if (dryRun) {
      removed++
      continue
    }
    let rowPath = r.path
    let expectedOldClaim: string | null = r.claim_path ?? null
    if (pathInfo.status === 'missing' && r.claim_path) {
      if (!promoteClaimRowForReclaim(db, r, realRes)) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
        continue
      }
      rowPath = realRes
      expectedOldClaim = null
    }
    const resClaim = atomicClaimAndUnlinkPending(
      realRes,
      r.file_identity ?? curId,
      db,
      rowPath,
      expectedOldClaim,
    )
    if (resClaim.outcome === 'removed') {
      db.exec(
        "DELETE FROM cas_pending WHERE path=? AND coalesce(claim_path,'')=?",
        rowPath,
        resClaim.claimPath ?? '',
      )
      removed++
    } else {
      db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), rowPath)
    }
  }

  if (includeUntrackedExpired) {
    for (const entry of readdirSync(canonicalObjRoot)) {
      if (!CAS_PENDING_NAME_RE.test(entry)) continue
      const full = join(canonicalObjRoot, entry)
      if (handledPaths.has(full)) continue
      if (db.row('SELECT 1 FROM cas_pending WHERE path=? OR claim_path=?', full, full)) continue
      const info = statPendingSafe(full)
      if (info.status !== 'ok' || info.st.isSymbolicLink() || !info.st.isFile() || info.st.mtimeMs >= cutoff) {
        continue
      }
      let fileId: string
      try {
        fileId = identity(full)
      } catch {
        continue
      }
      const handles = checkOpenInodeHandles(new Set([fileId]))
      if (!handles.ok || handles.handles.length > 0) continue
      if (dryRun) {
        if (!db.row('SELECT 1 FROM cas_pending WHERE path=? OR claim_path=?', full, full)) removed++
        continue
      }
      if (tryReclaimUntrackedPendingLocked(db, full, fileId, cutoff)) removed++
    }
  }
  return removed
}

async function recoverCasPendingAsync(
  db: Store,
  cutoff: number,
  dryRun: boolean,
  includeUntrackedExpired: boolean,
): Promise<number> {
  const objRoot = join(state, 'objects')
  if (!existsSync(objRoot)) return 0
  let canonicalObjRoot: string
  try {
    canonicalObjRoot = realpathSync(objRoot)
  } catch {
    return 0
  }
  let removed = 0
  const handledPaths = new Set<string>()
  const rows = db.rows(
    "SELECT * FROM cas_pending WHERE state IN ('planned','active','preserved') ORDER BY created",
  ) as CasPendingRow[]
  for (const r of rows) {
    await yieldGc()
    handledPaths.add(r.path)
    if (r.claim_path) handledPaths.add(r.claim_path)
    const pathInfo = statPendingSafe(r.path)
    const claimInfo = r.claim_path ? statPendingSafe(r.claim_path) : ({ status: 'missing' } as const)
    if (pathInfo.status === 'error' || claimInfo.status === 'error') {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    if (pathInfo.status === 'missing' && claimInfo.status === 'missing') {
      if (!dryRun) {
        db.exec(
          "DELETE FROM cas_pending WHERE path=? AND coalesce(claim_path,'')=?",
          r.path,
          r.claim_path ?? '',
        )
      }
      continue
    }
    if (r.state === 'preserved' && r.file_identity) continue
    if (pathInfo.status === 'ok' && claimInfo.status === 'ok') {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const targetPath = pathInfo.status === 'ok' ? r.path : r.claim_path!
    const st = pathInfo.status === 'ok' ? pathInfo.st : (claimInfo as { status: 'ok'; st: Stats }).st
    if (st.isSymbolicLink() || !st.isFile()) {
      if (!dryRun) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    let realRes: string
    try {
      realRes = realpathSync(targetPath)
    } catch {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    if (
      realRes !== targetPath ||
      dirname(realRes) !== canonicalObjRoot ||
      !CAS_PENDING_NAME_RE.test(basename(realRes))
    ) {
      if (!dryRun) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    let curId: string
    try {
      curId = identity(realRes)
    } catch {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const expired = st.mtimeMs < cutoff
    // State 2 (P0-02): Recorded identity explicitly MISMATCHES live inode -> NEVER auto-delete!
    if (r.file_identity && curId !== r.file_identity) {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    // State 3: Null identity -> only eligible past TTL under pruneObjects
    if (!r.file_identity && (!includeUntrackedExpired || !expired)) {
      if (!dryRun && r.state !== 'preserved') {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
      }
      continue
    }
    const attemptOpen = Boolean(
      r.attempt && db.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', r.attempt),
    )
    if (attemptOpen && !expired) continue
    if (!expired && Date.now() - st.mtimeMs < 5000 && !includeUntrackedExpired) continue
    const handles = await checkOpenInodeHandlesAsync(new Set([curId]))
    if (!handles.ok || handles.handles.length > 0) continue
    if (dryRun) {
      removed++
      continue
    }
    let rowPath = r.path
    let expectedOldClaim: string | null = r.claim_path ?? null
    if (pathInfo.status === 'missing' && r.claim_path) {
      if (!promoteClaimRowForReclaim(db, r, realRes)) {
        db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), r.path)
        continue
      }
      rowPath = realRes
      expectedOldClaim = null
    }
    const resClaim = atomicClaimAndUnlinkPending(
      realRes,
      r.file_identity ?? curId,
      db,
      rowPath,
      expectedOldClaim,
    )
    if (resClaim.outcome === 'removed') {
      db.exec(
        "DELETE FROM cas_pending WHERE path=? AND coalesce(claim_path,'')=?",
        rowPath,
        resClaim.claimPath ?? '',
      )
      removed++
    } else {
      db.exec("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?", Date.now(), rowPath)
    }
  }

  if (includeUntrackedExpired) {
    let n = 0
    for (const entry of readdirSync(canonicalObjRoot)) {
      if (++n % 32 === 0) await yieldGc()
      if (!CAS_PENDING_NAME_RE.test(entry)) continue
      const full = join(canonicalObjRoot, entry)
      if (handledPaths.has(full)) continue
      if (db.row('SELECT 1 FROM cas_pending WHERE path=? OR claim_path=?', full, full)) continue
      const info = statPendingSafe(full)
      if (info.status !== 'ok' || info.st.isSymbolicLink() || !info.st.isFile() || info.st.mtimeMs >= cutoff) {
        continue
      }
      let fileId: string
      try {
        fileId = identity(full)
      } catch {
        continue
      }
      const handles = await checkOpenInodeHandlesAsync(new Set([fileId]))
      if (!handles.ok || handles.handles.length > 0) continue
      if (dryRun) {
        if (!db.row('SELECT 1 FROM cas_pending WHERE path=? OR claim_path=?', full, full)) removed++
        continue
      }
      if (tryReclaimUntrackedPendingLocked(db, full, fileId, cutoff)) removed++
    }
  }
  return removed
}

function pruneCasObjectsSync(db: Store, cutoff: number, dryRun: boolean, report: GcReport) {
  const objRoot = join(state, 'objects')
  if (!existsSync(objRoot) || activeCasPrune) return
  activeCasPrune = true
  try {
    report.objectsRemoved += recoverCasPendingSync(db, cutoff, dryRun, true)
    const diskReferenced = new Set<string>()
    const runsRoot = join(state, 'runs')
    const nowTs = Date.now()
    let unreadableChangesAttempt: string | undefined
    let runsRootExists = false
    try {
      runsRootExists = probeFileExistsStrict(runsRoot)
    } catch {
      report.skipped.push('runs directory unreadable; aborted CAS object pruning')
      return
    }
    if (runsRootExists) {
      let attempts: string[]
      try {
        attempts = readdirSync(runsRoot)
      } catch {
        report.skipped.push('runs directory unreadable; aborted CAS object pruning')
        return
      }
      for (const attempt of attempts) {
        const changesFile = join(runsRoot, attempt, 'changes')
        const attDigests = new Set<string>()
        // R48 P1-04: Do NOT pre-filter with `existsSync()` (which masks `EACCES`/`EIO` as absent)!
        const extracted = extractChangeDigests(changesFile, attDigests)
        if (!extracted.ok) {
          if (!extracted.missing) unreadableChangesAttempt ??= attempt
          continue
        }
        if (attDigests.size > 0) {
          for (const d of attDigests) diskReferenced.add(d)
          if (!dryRun) {
            db.tx(() => {
              for (const d of attDigests) {
                db.exec(
                  "INSERT OR IGNORE INTO cas_objects(digest,state,created,updated,pending_since) VALUES(?,'live',?,?,NULL)",
                  d,
                  nowTs,
                  nowTs,
                )
                db.exec(
                  'INSERT OR IGNORE INTO cas_refs(attempt,digest,created) VALUES(?,?,?)',
                  attempt,
                  d,
                  nowTs,
                )
              }
            })
          }
        }
      }
    }
    if (unreadableChangesAttempt) {
      report.skipped.push(
        'unreadable changes file aborted CAS object pruning: ' + unreadableChangesAttempt,
      )
      return
    }
    if (!dryRun) {
      const refAttempts = db.rows('SELECT DISTINCT attempt FROM cas_refs') as { attempt: string }[]
      for (const ra of refAttempts) {
        // R48 P1-04: Treat probe failure (`EACCES`/`EIO`) as PRESENT so `cas_refs` are never dropped!
        let attemptDirExists = true
        try {
          attemptDirExists = probeFileExistsStrict(join(runsRoot, ra.attempt))
        } catch {
          attemptDirExists = true
        }
        if (attemptDirExists) continue
        if (db.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', ra.attempt)) continue
        db.exec('DELETE FROM cas_refs WHERE attempt=?', ra.attempt)
      }
    }
    const entries = readdirSync(objRoot)
    const pruneToken = Date.now()
    const marked: string[] = []
    for (const obj of entries) {
      if (!/^[0-9a-f]{64}$/.test(obj)) continue
      const full = join(objRoot, obj)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || !st.isFile() || st.isSymbolicLink()) continue
      const fileMtime = Math.floor(st.mtimeMs)
      if (!dryRun) {
        db.exec(
          "INSERT OR IGNORE INTO cas_objects(digest,state,created,updated,pending_since) VALUES(?,'live',?,?,NULL)",
          obj,
          fileMtime,
          fileMtime,
        )
      }
      if (diskReferenced.has(obj) || st.mtimeMs >= cutoff) continue
      if (dryRun) {
        const hasRef = db.row('SELECT 1 FROM cas_refs WHERE digest=? LIMIT 1', obj)
        const objRow = db.row('SELECT updated FROM cas_objects WHERE digest=?', obj)
        if (!hasRef && (!objRow || Number(objRow.updated) < cutoff)) report.objectsRemoved++
      } else {
        const upd = db.exec(
          "UPDATE cas_objects SET state='pending_delete',pending_since=? WHERE digest=? AND state IN ('live','pending_delete') AND updated<? AND NOT EXISTS (SELECT 1 FROM cas_refs WHERE digest=cas_objects.digest)",
          pruneToken,
          obj,
          cutoff,
        )
        if (upd.changes === 1) marked.push(obj)
      }
    }
    if (!dryRun) {
      for (const obj of marked) {
        const full = join(objRoot, obj)
        db.tx(() => {
          const del = db.exec(
            "DELETE FROM cas_objects WHERE digest=? AND state='pending_delete' AND pending_since=? AND NOT EXISTS (SELECT 1 FROM cas_refs WHERE digest=cas_objects.digest)",
            obj,
            pruneToken,
          )
          if (del.changes === 1) {
            try {
              unlinkSync(full)
              report.objectsRemoved++
            } catch (e: any) {
              if (e?.code !== 'ENOENT') throw e
            }
          }
        })
      }
    }
  } finally {
    activeCasPrune = false
  }
}

async function pruneCasObjectsAsync(db: Store, cutoff: number, dryRun: boolean, report: GcReport) {
  const objRoot = join(state, 'objects')
  if (!existsSync(objRoot) || activeCasPrune) return
  activeCasPrune = true
  try {
    report.objectsRemoved += await recoverCasPendingAsync(db, cutoff, dryRun, true)
    const diskReferenced = new Set<string>()
    const runsRoot = join(state, 'runs')
    const nowTs = Date.now()
    // R49 P2-11: Offload `runs/*/changes` reading, JSON parsing, and strict entry validation to a
    // Worker thread so up-to-64 MiB manifests NEVER block the scheduler event loop!
    const scanRes = await runGcWorker<ReturnType<typeof scanCasChangesSync>>({
      mode: 'scan-cas-changes',
      runsRoot,
    })
    if (!scanRes.ok) {
      report.skipped.push(scanRes.reason)
      return
    }
    for (const { attempt, digests } of scanRes.attempts) {
      for (const d of digests) diskReferenced.add(d)
      if (!dryRun) {
        for (let off = 0; off < digests.length; off += 128) {
          const chunk = digests.slice(off, off + 128)
          db.tx(() => {
            for (const d of chunk) {
              db.exec(
                "INSERT OR IGNORE INTO cas_objects(digest,state,created,updated,pending_since) VALUES(?,'live',?,?,NULL)",
                d,
                nowTs,
                nowTs,
              )
              db.exec(
                'INSERT OR IGNORE INTO cas_refs(attempt,digest,created) VALUES(?,?,?)',
                attempt,
                d,
                nowTs,
              )
            }
          })
          if (off + 128 < digests.length) await yieldGc()
        }
      }
      await yieldGc()
    }
    if (!dryRun) {
      const refAttempts = db.rows('SELECT DISTINCT attempt FROM cas_refs') as { attempt: string }[]
      let rN = 0
      for (const ra of refAttempts) {
        if (++rN % 32 === 0) await yieldGc()
        let attemptDirExists = true
        try {
          attemptDirExists = probeFileExistsStrict(join(runsRoot, ra.attempt))
        } catch {
          attemptDirExists = true
        }
        if (attemptDirExists) continue
        if (db.row('SELECT 1 FROM attempts WHERE id=? AND closed=0', ra.attempt)) continue
        db.exec('DELETE FROM cas_refs WHERE attempt=?', ra.attempt)
      }
    }
    const entries = readdirSync(objRoot)
    const pruneToken = Date.now()
    const marked: string[] = []
    let objN = 0
    for (const obj of entries) {
      if (++objN % 64 === 0) await yieldGc()
      if (!/^[0-9a-f]{64}$/.test(obj)) continue
      const full = join(objRoot, obj)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || !st.isFile() || st.isSymbolicLink()) continue
      const fileMtime = Math.floor(st.mtimeMs)
      if (!dryRun) {
        db.exec(
          "INSERT OR IGNORE INTO cas_objects(digest,state,created,updated,pending_since) VALUES(?,'live',?,?,NULL)",
          obj,
          fileMtime,
          fileMtime,
        )
      }
      if (diskReferenced.has(obj) || st.mtimeMs >= cutoff) continue
      if (dryRun) {
        const hasRef = db.row('SELECT 1 FROM cas_refs WHERE digest=? LIMIT 1', obj)
        const objRow = db.row('SELECT updated FROM cas_objects WHERE digest=?', obj)
        if (!hasRef && (!objRow || Number(objRow.updated) < cutoff)) report.objectsRemoved++
      } else {
        const upd = db.exec(
          "UPDATE cas_objects SET state='pending_delete',pending_since=? WHERE digest=? AND state IN ('live','pending_delete') AND updated<? AND NOT EXISTS (SELECT 1 FROM cas_refs WHERE digest=cas_objects.digest)",
          pruneToken,
          obj,
          cutoff,
        )
        if (upd.changes === 1) marked.push(obj)
      }
    }
    if (!dryRun) {
      let delN = 0
      for (const obj of marked) {
        if (++delN % 32 === 0) await yieldGc()
        const full = join(objRoot, obj)
        db.tx(() => {
          const del = db.exec(
            "DELETE FROM cas_objects WHERE digest=? AND state='pending_delete' AND pending_since=? AND NOT EXISTS (SELECT 1 FROM cas_refs WHERE digest=cas_objects.digest)",
            obj,
            pruneToken,
          )
          if (del.changes === 1) {
            try {
              unlinkSync(full)
              report.objectsRemoved++
            } catch (e: any) {
              if (e?.code !== 'ENOENT') throw e
            }
          }
        })
      }
    }
  } finally {
    activeCasPrune = false
  }
}

type RefProbe =
  | { state: 'present'; oid: string }
  | { state: 'absent' }
  | { state: 'error'; reason: string }

// R47 P2-13, P2-14 & R48 P1-07: Bounded timeout, symbolic-ref rejection (`symbolic-ref -q`),
// and explicit distinction between confirmed ref absence (exit code 1 with zero stderr/error/signal)
// and probe failures so transient errors or symbolic refs NEVER delete target branches or lose ownership!
function refOid(repoPath: string, ref: string): RefProbe {
  const baseArgs = ['-C', repoPath, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false']
  const sym = spawnSync('git', [...baseArgs, 'symbolic-ref', '--quiet', ref], {
    encoding: 'utf8',
    env: gitEnv(),
    timeout: 30000,
  })
  if (sym.error || sym.signal !== null) {
    return { state: 'error', reason: sym.error?.message ?? 'signal ' + String(sym.signal) }
  }
  if (sym.status === 0) {
    return { state: 'error', reason: 'ref is symbolic' }
  }
  if (sym.status !== 1 || (sym.stderr || '').trim()) {
    return { state: 'error', reason: (sym.stderr || '').trim() || 'symbolic-ref exit ' + String(sym.status) }
  }
  const res = spawnSync('git', [...baseArgs, 'rev-parse', '--verify', '--quiet', ref], {
    encoding: 'utf8',
    env: gitEnv(),
    timeout: 30000,
  })
  if (res.error || res.signal !== null) {
    return { state: 'error', reason: res.error?.message ?? 'signal ' + String(res.signal) }
  }
  if (res.status === 0) {
    const oid = res.stdout.trim()
    if (/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(oid)) return { state: 'present', oid }
    return { state: 'error', reason: 'unexpected rev-parse output' }
  }
  if (res.status === 1 && !(res.stderr || '').trim()) return { state: 'absent' }
  return { state: 'error', reason: (res.stderr || '').trim() || 'git exit ' + String(res.status) }
}

async function refOidAsync(repoPath: string, ref: string): Promise<RefProbe> {
  const baseArgs = ['-C', repoPath, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false']
  try {
    const sym = await spawnGitGcAsync([...baseArgs, 'symbolic-ref', '--quiet', ref], 30000)
    if (sym.signal !== null) return { state: 'error', reason: 'signal ' + String(sym.signal) }
    if (sym.status === 0) return { state: 'error', reason: 'ref is symbolic' }
    if (sym.status !== 1 || sym.stderr.trim()) {
      return { state: 'error', reason: sym.stderr.trim() || 'symbolic-ref exit ' + String(sym.status) }
    }
    const res = await spawnGitGcAsync([...baseArgs, 'rev-parse', '--verify', '--quiet', ref], 30000)
    if (res.signal !== null) return { state: 'error', reason: 'signal ' + String(res.signal) }
    if (res.status === 0) {
      const oid = res.stdout.trim()
      if (/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(oid)) return { state: 'present', oid }
      return { state: 'error', reason: 'unexpected rev-parse output' }
    }
    if (res.status === 1 && !res.stderr.trim()) return { state: 'absent' }
    return { state: 'error', reason: res.stderr.trim() || 'git exit ' + String(res.status) }
  } catch (e: any) {
    return { state: 'error', reason: e?.message ?? String(e) }
  }
}

async function deleteBranchRefAtomicAsync(
  repoPath: string,
  fullRef: string,
  expectedOid: string,
): Promise<{ ok: boolean; checkedOut?: boolean; stderr?: string }> {
  try {
    const res = await spawnGitGcAsync(
      [
        '-C',
        repoPath,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'push',
        '--no-verify',
        '--no-signed',
        '--receive-pack=git -c core.hooksPath=/dev/null -c receive.denyCurrentBranch=refuse -c receive.denyDeleteCurrent=refuse -c receive.denyDeletes=false receive-pack',
        '--force-with-lease=' + fullRef + ':' + expectedOid,
        '.',
        ':' + fullRef,
      ],
      30000,
    )
    if (res.status === 0 && res.signal === null) return { ok: true }
    const stderr = res.stderr.trim()
    const checkedOut =
      /branch is currently checked out|refusing to update checked out branch|refusing to delete the current branch/i.test(
        stderr,
      )
    return { ok: false, checkedOut, stderr }
  } catch (e: any) {
    return { ok: false, stderr: e?.message ?? String(e) }
  }
}

type RecordedInventory =
  | { state: 'ready'; digest: string }
  | { state: 'unknown' }
  | { state: 'absent' }

export function readRecordedGcInventory(attemptRef?: string): RecordedInventory {
  if (!attemptRef) return { state: 'absent' }
  const p = join(dir(attemptRef), 'checkpoint')
  const r = readJsonNonBlockingGc(p)
  if (!r.ok) return r.missing ? { state: 'absent' } : { state: 'unknown' }
  const parsed = r.data
  if (parsed?.gcInventoryState === 'unknown') return { state: 'unknown' }
  if (typeof parsed?.gcInventory === 'string')
    return { state: 'ready', digest: parsed.gcInventory }
  return { state: 'absent' }
}

// R50 P2-12: Off-thread cached checkpoint GC inventory reader for async GC paths so large
// up-to-64 MiB checkpoint files are NEVER synchronously read/parsed on the scheduler thread
// (and never repeatedly parsed across inspection + quarantine + recheck in one GC sweep)!
async function readRecordedGcInventoryAsync(
  attemptRef?: string,
  cache?: Map<string, RecordedInventory>,
): Promise<RecordedInventory> {
  if (!attemptRef) return { state: 'absent' }
  const cached = cache?.get(attemptRef)
  if (cached) return cached
  let res: RecordedInventory
  try {
    res = await runGcWorker<RecordedInventory>({
      mode: 'read-recorded-gc-inventory',
      attemptRef,
    })
  } catch {
    res = { state: 'unknown' }
  }
  cache?.set(attemptRef, res)
  return res
}

function readGitInitialMetaInventory(taskId: string, expectedIdentity: string): RecordedInventory {
  const p = join(state, 'worktree-meta', taskId + '.json')
  const r = readJsonNonBlockingGc(p, 1024 * 1024)
  if (!r.ok) return r.missing ? { state: 'absent' } : { state: 'unknown' }
  const parsed = r.data
  if (parsed?.identity && parsed.identity !== expectedIdentity) return { state: 'unknown' }
  if (parsed?.gcInventoryState === 'unknown') return { state: 'unknown' }
  if (typeof parsed?.gcInventory === 'string')
    return { state: 'ready', digest: parsed.gcInventory }
  return { state: 'absent' }
}

function removeGitInitialMeta(taskId: string) {
  const p = join(state, 'worktree-meta', taskId + '.json')
  try {
    if (existsSync(p)) unlinkSync(p)
  } catch {}
}

function readCopyManifestInventories(copyDir: string): {
  workInit: RecordedInventory
  baseInit: RecordedInventory
  manifestValid: boolean
  parsed?: any
} {
  const p = join(copyDir, 'manifest')
  const r = readJsonNonBlockingGc(p)
  if (!r.ok) {
    return r.missing
      ? { workInit: { state: 'absent' }, baseInit: { state: 'absent' }, manifestValid: false }
      : { workInit: { state: 'unknown' }, baseInit: { state: 'unknown' }, manifestValid: false }
  }
  const parsed = r.data
  const workInit: RecordedInventory =
    parsed?.initialGcInventoryState === 'unknown'
      ? { state: 'unknown' }
      : typeof parsed?.initialGcInventory === 'string'
        ? { state: 'ready', digest: parsed.initialGcInventory }
        : { state: 'absent' }
  const baseInit: RecordedInventory =
    parsed?.baseGcInventoryState === 'unknown'
      ? { state: 'unknown' }
      : typeof parsed?.baseGcInventory === 'string'
        ? { state: 'ready', digest: parsed.baseGcInventory }
        : { state: 'absent' }
  return { workInit, baseInit, manifestValid: true, parsed }
}

// P2-01: Independent, idempotent deletion of persisted private task branch (`refs/heads/omen/<task>`)
// after workspace removal — works even across crashes after `markWorkspaceReleased` cleared `task.work`!
function finalizePendingReclaimBranch(
  db: Store,
  row: GcReclaimRow,
  dryRun: boolean,
  alreadyLockedGit = false,
): { deleted: boolean; skippedReason?: string } {
  if (
    row.branch_state !== 'pending' ||
    !row.branch ||
    !row.branch_base ||
    !row.branch.startsWith('omen/') ||
    row.branch.startsWith('omen/run-') ||
    !row.repo_path ||
    !row.repo_common
  ) {
    if (!dryRun && row.branch_state === 'pending') {
      db.exec("UPDATE gc_reclaims SET branch_state='none',updated=? WHERE id=?", Date.now(), row.id)
    }
    return { deleted: false }
  }
  if (
    !existsSync(row.repo_path) ||
    gitState(row.repo_path) !== 'VALID' ||
    identity(common(row.repo_path)) !== row.repo_common
  ) {
    return { deleted: false, skippedReason: 'branch delete repo unavailable: ' + row.branch }
  }

  const shared = common(row.repo_path)
  const runDel = (): { deleted: boolean; skippedReason?: string } => {
    const fullRef = 'refs/heads/' + row.branch!
    const probe = refOid(row.repo_path!, fullRef)
    if (probe.state === 'error') {
      return {
        deleted: false,
        skippedReason: 'branch probe failed (' + probe.reason + '): ' + row.branch,
      }
    }
    if (probe.state === 'absent') {
      if (!dryRun) {
        db.exec(
          "UPDATE gc_reclaims SET branch_state='deleted',updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
      }
      return { deleted: false }
    }
    const tip = probe.oid
    if (tip !== row.branch_base) {
      if (!dryRun) {
        db.exec(
          "UPDATE gc_reclaims SET branch_state='skipped',updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
      }
      return { deleted: false, skippedReason: 'branch diverged from base: ' + row.branch }
    }
    if (dryRun) {
      const checked = listWorktrees(row.repo_path!).some(
        (w) => w.branch === fullRef && w.path !== row.quarantine_path,
      )
      if (checked) return { deleted: false, skippedReason: 'branch checked out: ' + row.branch }
      return { deleted: true }
    }
    const del = deleteBranchRefAtomic(row.repo_path!, fullRef, row.branch_base!)
    if (del.ok) {
      db.exec(
        "UPDATE gc_reclaims SET branch_state='deleted',updated=? WHERE id=?",
        Date.now(),
        row.id,
      )
      return { deleted: true }
    }
    if (del.checkedOut) {
      let repoKey = ''
      try {
        repoKey = db.task(row.task).spec.repo
      } catch {}
      db.exec(
        "INSERT OR REPLACE INTO ref_ownership(repo_common,ref_name,run,repo_key,repo_path,owned_oid,publication_id,state,updated) VALUES(?,?,?,?,?,?,?,'owned',?)",
        row.repo_common,
        fullRef,
        row.run,
        repoKey,
        row.repo_path,
        row.branch_base,
        row.task,
        Date.now(),
      )
      db.exec(
        "UPDATE gc_reclaims SET branch_state='skipped',updated=? WHERE id=?",
        Date.now(),
        row.id,
      )
      return { deleted: false, skippedReason: 'branch checked out: ' + row.branch }
    }
    return { deleted: false, skippedReason: 'branch delete skipped: ' + row.branch }
  }

  if (alreadyLockedGit) return runDel()
  const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
  try {
    return runDel()
  } finally {
    closeSync(fd)
  }
}

function backfillLegacyReclaimBranch(db: Store, row: GcReclaimRow): GcReclaimRow {
  if (row.kind !== 'git' || row.branch) return row
  try {
    const t = db.task(row.task)
    if (
      t.work?.kind === 'git' &&
      t.work.branch.startsWith('omen/') &&
      !t.work.branch.startsWith('omen/run-')
    ) {
      db.exec(
        "UPDATE gc_reclaims SET branch=?,branch_base=?,branch_state='pending',updated=? WHERE id=?",
        t.work.branch,
        t.work.base,
        Date.now(),
        row.id,
      )
      return {
        ...row,
        branch: t.work.branch,
        branch_base: t.work.base,
        branch_state: 'pending',
      }
    }
  } catch {}
  return row
}

// P0-03: Strict legacy `base/` verification against original `manifest.files` for pre-v11
// Copy workspaces lacking `baseGcInventory` (walks ALL entries without skipping ignored dirs!).
function verifyLegacyCopyBaseAgainstManifest(baseDir: string, manifestFiles: unknown): boolean {
  if (!Array.isArray(manifestFiles)) return false
  const expected = new Map<string, { digest: string; mode: number; size: number }>()
  const allowedDirs = new Set<string>([''])
  for (const item of manifestFiles as any[]) {
    if (
      typeof item?.path !== 'string' ||
      typeof item?.digest !== 'string' ||
      typeof item?.mode !== 'number' ||
      typeof item?.size !== 'number' ||
      expected.has(item.path)
    ) {
      return false
    }
    expected.set(item.path, { digest: item.digest, mode: item.mode, size: item.size })
    let parent = dirname(item.path)
    while (parent && parent !== '.' && parent !== '/') {
      allowedDirs.add(parent)
      const next = dirname(parent)
      if (next === parent) break
      parent = next
    }
  }
  let matched = 0
  let ok = true
  function walk(folder: string) {
    if (!ok) return
    if (realpathSync(folder) !== folder) {
      ok = false
      return
    }
    let entries: string[]
    try {
      entries = readDirStrictUtf8Sync(folder)
    } catch {
      ok = false
      return
    }
    for (const name of entries) {
      if (!ok) return
      const full = join(folder, name)
      const rel = relative(baseDir, full)
      const st = lstatSync(full)
      if (st.isSymbolicLink()) {
        ok = false
        return
      }
      if (st.isDirectory()) {
        if (!allowedDirs.has(rel)) {
          ok = false
          return
        }
        walk(full)
        continue
      }
      if (!st.isFile()) {
        ok = false
        return
      }
      const exp = expected.get(rel)
      if (!exp || (st.mode & 0o777) !== exp.mode || st.size !== exp.size) {
        ok = false
        return
      }
      const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
      try {
        const fdSt = fstatSync(fd)
        if (!fdSt.isFile() || fdSt.size !== exp.size) {
          ok = false
          return
        }
        const data = readFileSync(fd)
        if (data.length !== exp.size || hash(data) !== exp.digest) {
          ok = false
          return
        }
      } finally {
        closeSync(fd)
      }
      matched++
    }
  }
  try {
    walk(baseDir)
  } catch {
    return false
  }
  return ok && matched === expected.size
}

async function finalizePendingReclaimBranchAsync(
  db: Store,
  row: GcReclaimRow,
  dryRun: boolean,
  alreadyLockedGit = false,
): Promise<{ deleted: boolean; skippedReason?: string }> {
  if (
    row.branch_state !== 'pending' ||
    !row.branch ||
    !row.branch_base ||
    !row.branch.startsWith('omen/') ||
    row.branch.startsWith('omen/run-') ||
    !row.repo_path ||
    !row.repo_common
  ) {
    if (!dryRun && row.branch_state === 'pending') {
      db.exec("UPDATE gc_reclaims SET branch_state='none',updated=? WHERE id=?", Date.now(), row.id)
    }
    return { deleted: false }
  }
  if (!existsSync(row.repo_path) || (await gitStateAsync(row.repo_path)) !== 'VALID') {
    return { deleted: false, skippedReason: 'branch delete repo unavailable: ' + row.branch }
  }
  const shared = await commonAsync(row.repo_path)
  if (identity(shared) !== row.repo_common) {
    return { deleted: false, skippedReason: 'branch delete repo unavailable: ' + row.branch }
  }
  const runDel = async (): Promise<{ deleted: boolean; skippedReason?: string }> => {
    const fullRef = 'refs/heads/' + row.branch!
    const probe = await refOidAsync(row.repo_path!, fullRef)
    if (probe.state === 'error') {
      return {
        deleted: false,
        skippedReason: 'branch probe failed (' + probe.reason + '): ' + row.branch,
      }
    }
    if (probe.state === 'absent') {
      if (!dryRun) {
        db.exec(
          "UPDATE gc_reclaims SET branch_state='deleted',updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
      }
      return { deleted: false }
    }
    const tip = probe.oid
    if (tip !== row.branch_base) {
      if (!dryRun) {
        db.exec(
          "UPDATE gc_reclaims SET branch_state='skipped',updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
      }
      return { deleted: false, skippedReason: 'branch diverged from base: ' + row.branch }
    }
    if (dryRun) {
      const checked = (await listWorktreesAsync(row.repo_path!)).some(
        (w) => w.branch === fullRef && w.path !== row.quarantine_path,
      )
      if (checked) return { deleted: false, skippedReason: 'branch checked out: ' + row.branch }
      return { deleted: true }
    }
    const del = await deleteBranchRefAtomicAsync(row.repo_path!, fullRef, row.branch_base!)
    if (del.ok) {
      db.exec(
        "UPDATE gc_reclaims SET branch_state='deleted',updated=? WHERE id=?",
        Date.now(),
        row.id,
      )
      return { deleted: true }
    }
    if (del.checkedOut) {
      let repoKey = ''
      try {
        repoKey = db.task(row.task).spec.repo
      } catch {}
      db.exec(
        "INSERT OR REPLACE INTO ref_ownership(repo_common,ref_name,run,repo_key,repo_path,owned_oid,publication_id,state,updated) VALUES(?,?,?,?,?,?,?,'owned',?)",
        row.repo_common,
        fullRef,
        row.run,
        repoKey,
        row.repo_path,
        row.branch_base,
        row.task,
        Date.now(),
      )
      db.exec(
        "UPDATE gc_reclaims SET branch_state='skipped',updated=? WHERE id=?",
        Date.now(),
        row.id,
      )
      return { deleted: false, skippedReason: 'branch checked out: ' + row.branch }
    }
    return { deleted: false, skippedReason: 'branch delete skipped: ' + row.branch }
  }
  if (alreadyLockedGit) return await runDel()
  return await withGitAdminLockAsync(identity(shared), runDel, 30)
}

// P1-02 & P1-03: Guarded crash-recoverable batch abort (`quarantined -> restoring -> aborted`).
// NEVER modifies `completed`, `deletion_committed`, or `reconcile` batches, NEVER touches
// already-`released`/`deleted` members, and ALWAYS re-reads fresh member states from SQLite!
function abortGcBatchSafely(
  db: Store,
  batchId: string,
  _rows: GcReclaimRow[],
  lockedGit = false,
): { restored: number; conflicts: number } {
  let restored = 0
  let conflicts = 0
  const liveBatch = db.row('SELECT state FROM gc_batches WHERE id=?', batchId) as
    | { state: string }
    | undefined
  if (!liveBatch || ['completed', 'deletion_committed', 'reconcile'].includes(liveBatch.state)) {
    return { restored, conflicts }
  }
  const enter = db.exec(
    "UPDATE gc_batches SET state='restoring',updated=? WHERE id=? AND state IN ('quarantining','quarantined','all_verified','restoring','aborted')",
    Date.now(),
    batchId,
  )
  if (enter.changes !== 1) return { restored, conflicts }
  const freshRows = db.rows(
    'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
    batchId,
  ) as GcReclaimRow[]
  for (const r of freshRows) {
    if (!['planned', 'quarantined', 'verified', 'deleting'].includes(r.state)) continue
    if (existsSync(r.quarantine_path)) {
      const res = safeRestoreQuarantinedWorkspace(db, r, lockedGit && r.kind === 'git')
      if (res === 'restored') restored++
      else conflicts++
    } else if (existsSync(r.orig_path)) {
      const upd = db.exec(
        "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=? AND state IN ('planned','quarantined','verified','deleting')",
        Date.now(),
        r.id,
      )
      if (upd.changes === 1) restored++
    } else {
      const upd = db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=? AND state IN ('planned','quarantined','verified','deleting')",
        'Workspace missing during GC batch abort',
        Date.now(),
        r.id,
      )
      if (upd.changes === 1) conflicts++
    }
  }
  const remaining =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
      batchId,
    )?.n ?? 0
  const hasFinalized =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('deleted','released')",
      batchId,
    )?.n ?? 0
  if (remaining === 0 && hasFinalized === 0) {
    db.exec(
      "UPDATE gc_batches SET state='aborted',updated=? WHERE id=? AND state='restoring'",
      Date.now(),
      batchId,
    )
  }
  return { restored, conflicts }
}

// P1-03: Unified committed-member finalizer shared by BOTH live Cycle 2 deletion AND crash recovery!
// Re-verifies full open-FD + physical-digest safety IMMEDIATELY before physically deleting EACH
// member after `deletion_committed`; any post-commit write or open handle preserves data and
// marks member `'reconcile'` (NEVER deletes, NEVER demotes to `'quarantined'`).
function finalizeCommittedMemberSync(
  db: Store,
  rawRow: GcReclaimRow,
  task: Task | undefined,
  canonicalWtRoot: string,
  canonicalCopyRoot: string,
  worktreeList: WorktreeRecord[] | undefined,
  lockedGit: boolean,
): { status: 'released' | 'reconcile'; branchDeleted: boolean; reason?: string } {
  const row = backfillLegacyReclaimBranch(db, rawRow)
  const qExists = existsSync(row.quarantine_path)
  const oExists = existsSync(row.orig_path)

  if (row.state === 'released') {
    const bRes =
      row.branch_state === 'pending'
        ? finalizePendingReclaimBranch(db, row, false, lockedGit)
        : { deleted: false }
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }

  if (row.state === 'deleted' || (row.state === 'deleting' && !qExists && !oExists)) {
    db.markWorkspaceReleased(row.task)
    removeGitInitialMeta(row.task)
    db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
    const bRes = finalizePendingReclaimBranch(db, row, false, lockedGit)
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }

  if (row.state === 'deleting' && qExists) {
    if (!task) {
      const reason =
        'Task missing during committed GC finalization; preserved at ' + row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    const freshList =
      row.kind === 'git' && row.repo_path
        ? (worktreeList ??
          (() => {
            try {
              return listWorktrees(row.repo_path!)
            } catch {
              return undefined
            }
          })())
        : undefined
    const safety = checkQuarantinedRowSafety(
      row,
      task,
      canonicalWtRoot,
      canonicalCopyRoot,
      freshList,
    )
    if (!safety.ok) {
      const reason =
        'Committed GC member blocked before deletion (' +
        safety.reason +
        '); preserved at ' +
        row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    let removedOk = false
    if (row.kind === 'git') {
      if (row.repo_path) {
        const rm = spawnSync(
          'git',
          ['-C', row.repo_path, 'worktree', 'remove', '--force', row.quarantine_path],
          { encoding: 'utf8', env: gitEnv() },
        )
        removedOk = rm.status === 0 && rm.signal === null && !existsSync(row.quarantine_path)
      }
    } else {
      try {
        rmSync(row.quarantine_path, { recursive: true, force: true })
        removedOk = !existsSync(row.quarantine_path)
      } catch {
        removedOk = false
      }
    }
    if (!removedOk) {
      const reason =
        'Committed GC physical removal failed; preserved at ' + row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    db.exec("UPDATE gc_reclaims SET state='deleted',updated=? WHERE id=?", Date.now(), row.id)
    db.markWorkspaceReleased(row.task)
    removeGitInitialMeta(row.task)
    db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
    const bRes = finalizePendingReclaimBranch(db, row, false, lockedGit)
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }

  const reason = 'Unexpected member state (' + row.state + ') in deletion_committed GC batch'
  if (row.state !== 'reconcile' && row.state !== 'restore_conflict') {
    db.exec(
      "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
      reason,
      Date.now(),
      row.id,
    )
  }
  return { status: 'reconcile', branchDeleted: false, reason }
}

function finalizeCommittedBatchState(db: Store, batchId: string): 'completed' | 'reconcile' | 'deletion_committed' {
  const totalMembers =
    db.row('SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=?', batchId)?.n ?? 0
  const nonReleased =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state != 'released'",
      batchId,
    )?.n ?? 0
  const hasAnomaly =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('reconcile','restore_conflict','restored')",
      batchId,
    )?.n ?? 0
  if (totalMembers > 0 && nonReleased === 0) {
    db.exec("UPDATE gc_batches SET state='completed',updated=? WHERE id=?", Date.now(), batchId)
    return 'completed'
  }
  if (hasAnomaly > 0) {
    db.exec("UPDATE gc_batches SET state='reconcile',updated=? WHERE id=?", Date.now(), batchId)
    return 'reconcile'
  }
  return 'deletion_committed'
}

// Recover interrupted quarantine-based GC reclaims, incomplete/restoring batches, abnormal
// `aborted + quarantined` residuals, committed deletion forward-recovery, and legacy v9/v10 rows
// (P0-02, P1-02, P1-03, P1-04, P1-05, P1-06, P1-07, P2-01).
export function recoverGcReclaims(
  db: Store,
  _cfg: Config,
): {
  restored: number
  finalized: number
  branchesDeleted: number
  conflicts: number
  pendingObjectsRemoved: number
} {
  let restored = 0
  let finalized = 0
  let branchesDeleted = 0
  let conflicts = 0

  // P1-03 & P1-04: Recover `quarantining`, `restoring`, `all_verified` (pre-commit!), AND any
  // abnormal `aborted` batch that still has un-restored `planned`/`quarantined`/`verified`/`deleting` rows!
  const abortableBatches = db.rows(
    `SELECT DISTINCT b.* FROM gc_batches b
     WHERE b.state IN ('quarantining','restoring','all_verified')
        OR (b.state='aborted' AND EXISTS(
              SELECT 1 FROM gc_reclaims r
              WHERE r.batch_id=b.id AND r.state IN ('planned','quarantined','verified','deleting')
           ))
     ORDER BY b.created`,
  ) as GcBatchRow[]
  for (const batch of abortableBatches) {
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(batch.run)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(batch.run)
    try {
      const members = db.rows(
        "SELECT * FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
        batch.id,
      ) as GcReclaimRow[]
      const res = abortGcBatchSafely(db, batch.id, members, false)
      restored += res.restored
      conflicts += res.conflicts
    } finally {
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(batch.run)
    }
  }

  // P1-02: Strict unidirectional forward-only recovery for `deletion_committed` batches!
  // - NEVER demote committed batch members back to `quarantined`, NEVER restore them, and
  //   NEVER mark a batch `completed` unless 100% of its members are `released`!
  // - Remaining `deleting` members re-verify safety; clean members finish committed deletion,
  //   while modified/open-FD/failed members preserve data and escalate BOTH member & batch to `reconcile`!
  const wtRootRec = join(state, 'worktrees')
  const copyRootRec = join(state, 'copies')
  const canonicalWtRootRec = existsSync(wtRootRec) ? realpathSync(wtRootRec) : wtRootRec
  const canonicalCopyRootRec = existsSync(copyRootRec) ? realpathSync(copyRootRec) : copyRootRec

  const committedBatches = db.rows(
    "SELECT * FROM gc_batches WHERE state='deletion_committed' ORDER BY created",
  ) as GcBatchRow[]
  const excludedForwardBatchIds = new Set<string>(
    db
      .rows("SELECT id FROM gc_batches WHERE state IN ('deletion_committed','reconcile')")
      .map((b: any) => String(b.id)),
  )

  for (const batch of committedBatches) {
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(batch.run)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(batch.run)
    const members = db.rows(
      'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
      batch.id,
    ) as GcReclaimRow[]
    const repoLockFds: number[] = []
    const lockedRepos = new Set<string>()
    const worktreeLists = new Map<string, WorktreeRecord[]>()
    try {
      for (const m of members) {
        if (m.kind !== 'git' || !m.repo_path) continue
        if (
          existsSync(m.repo_path) &&
          gitState(m.repo_path) === 'VALID' &&
          (!m.repo_common || identity(common(m.repo_path)) === m.repo_common)
        ) {
          const shared = common(m.repo_path)
          const lockKey = 'git-admin:' + identity(shared)
          if (!lockedRepos.has(lockKey)) {
            lockedRepos.add(lockKey)
            repoLockFds.push(kernelLock(join(state, 'lock-' + hash(lockKey)), 30))
          }
          if (!worktreeLists.has(m.repo_path)) {
            try {
              worktreeLists.set(m.repo_path, listWorktrees(m.repo_path))
            } catch {}
          }
        }
      }

      for (const rawRow of members) {
        const wasReleased = rawRow.state === 'released'
        const lockedGit =
          rawRow.kind === 'git' &&
          Boolean(rawRow.repo_path) &&
          existsSync(rawRow.repo_path!) &&
          gitState(rawRow.repo_path!) === 'VALID' &&
          lockedRepos.has('git-admin:' + identity(common(rawRow.repo_path!)))
        let task: Task | undefined
        try {
          task = db.task(rawRow.task)
        } catch {}
        const res = finalizeCommittedMemberSync(
          db,
          rawRow,
          task,
          canonicalWtRootRec,
          canonicalCopyRootRec,
          rawRow.repo_path ? worktreeLists.get(rawRow.repo_path) : undefined,
          lockedGit,
        )
        if (res.branchDeleted) branchesDeleted++
        if (res.status === 'released') {
          if (!wasReleased) finalized++
        } else {
          conflicts++
        }
      }

      finalizeCommittedBatchState(db, batch.id)
    } finally {
      for (const fd of repoLockFds) closeSync(fd)
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(batch.run)
    }
  }

  const rows = db.rows(
    "SELECT * FROM gc_reclaims WHERE state IN ('planned','quarantined','verified','deleting','deleted') OR (state='released' AND branch_state='pending') ORDER BY created",
  ) as GcReclaimRow[]

  for (const rawRow of rows) {
    if ((rawRow.batch_id && activeGcBatches.has(rawRow.batch_id)) || activeGcRuns.has(rawRow.run))
      continue
    const row = backfillLegacyReclaimBranch(db, rawRow)

    if (row.state === 'released' && row.branch_state === 'pending') {
      const bRes = finalizePendingReclaimBranch(db, row, false)
      if (bRes.deleted) branchesDeleted++
      continue
    }

    // P1-02: Strictly exclude `deletion_committed` / `reconcile` batch members from generic
    // `deleting -> quarantined` demotion or rollback-restore logic!
    if (row.batch_id && excludedForwardBatchIds.has(row.batch_id)) {
      continue
    }

    const qExists = existsSync(row.quarantine_path)
    const oExists = existsSync(row.orig_path)

    // P2-01 (v9 migration): Handle `deleted`, `deleting` (finished), AND legacy v9 `verified` (finished)!
    if (
      row.state === 'deleted' ||
      ((row.state === 'deleting' || row.state === 'verified') && !qExists && !oExists)
    ) {
      db.markWorkspaceReleased(row.task)
      removeGitInitialMeta(row.task)
      db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
      finalized++
      const bRes = finalizePendingReclaimBranch(db, row, false)
      if (bRes.deleted) branchesDeleted++
      continue
    }

    // Legacy v9 `verified` with quarantine dir still intact: safely restore back to orig_path so the
    // run cleanly re-enters v11 batched GC on the next cycle (or marks restore_conflict/reconcile).
    if (row.state === 'verified' && qExists) {
      const res = safeRestoreQuarantinedWorkspace(db, row)
      if (res === 'restored') restored++
      else conflicts++
      continue
    }

    if (row.state === 'deleting' && qExists) {
      db.exec(
        "UPDATE gc_reclaims SET state='quarantined',quarantined_at=coalesce(quarantined_at,?),updated=? WHERE id=?",
        Date.now(),
        Date.now(),
        row.id,
      )
      continue
    }

    // Completed Phase-1 quarantine (`state='quarantined'` with `quarantined_at` AND live `quarantined` batch)
    // stays in observation until Cycle 2; unbatched legacy v10 rows or orphaned rows restore cleanly!
    const liveBatch = row.batch_id
      ? db.row("SELECT state FROM gc_batches WHERE id=?", row.batch_id)?.state
      : undefined
    if (row.state === 'quarantined' && row.quarantined_at != null && liveBatch === 'quarantined') {
      if (!qExists && !oExists) {
        db.exec(
          "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
          'Quarantined workspace disappeared unexpectedly during observation window',
          Date.now(),
          row.id,
        )
        conflicts++
      }
      continue
    }

    // Interrupted `planned` OR interrupted legacy `quarantined` (without `quarantined_at`):
    if (qExists) {
      const res = safeRestoreQuarantinedWorkspace(db, row)
      if (res === 'restored') restored++
      else conflicts++
      continue
    }

    if (!qExists && oExists) {
      if (
        row.kind === 'git' &&
        row.repo_path &&
        row.repo_common &&
        existsSync(row.repo_path) &&
        gitState(row.repo_path) === 'VALID' &&
        identity(common(row.repo_path)) === row.repo_common
      ) {
        const shared = common(row.repo_path)
        const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
        try {
          let listed = listWorktrees(row.repo_path).some((e) => e.path === row.orig_path)
          if (
            !listed &&
            canRepairPartialGitWorktreeMove(shared, row.orig_path, row.quarantine_path)
          ) {
            spawnSync('git', ['-C', row.repo_path, 'worktree', 'repair', row.orig_path], {
              encoding: 'utf8',
              env: gitEnv(),
            })
            listed = listWorktrees(row.repo_path).some((e) => e.path === row.orig_path)
          }
          if (listed && identity(row.orig_path) === row.work_identity) {
            db.exec(
              "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=?",
              Date.now(),
              row.id,
            )
            restored++
          } else {
            db.exec(
              "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
              'Original Git worktree identity or registration invalid during recovery',
              Date.now(),
              row.id,
            )
            conflicts++
          }
        } finally {
          closeSync(fd)
        }
      } else {
        db.exec(
          "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
        restored++
      }
      continue
    }

    db.exec(
      "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
      'Neither original nor quarantined workspace exists after interrupted reclaim',
      Date.now(),
      row.id,
    )
    conflicts++
  }

  const pendingRemoved = recoverCasPendingSync(db, Date.now() - 3600 * 1000, false, false)
  return { restored, finalized, branchesDeleted, conflicts, pendingObjectsRemoved: pendingRemoved }
}

function inspectGitWorktree(
  task: Task,
  wtRoot: string,
  repoPath: string | undefined,
  worktreeList: WorktreeRecord[] | undefined,
  physicalPathOverride?: string,
): { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string } {
  const w = task.work
  if (!w || w.kind !== 'git') {
    return { state: task.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
  }
  const wtPath = physicalPathOverride ?? w.path
  if (!existsSync(wtPath)) {
    return task.workspaceReleasedAt
      ? { state: 'already-released' }
      : { state: 'identity-mismatch', reason: 'worktree missing without release record: ' + task.id }
  }
  let verifiedOwnership = false
  try {
    const st = lstatSync(wtPath)
    verifiedOwnership =
      st.isDirectory() &&
      !st.isSymbolicLink() &&
      wtPath.startsWith(wtRoot + sep) &&
      realpathSync(wtPath) === wtPath &&
      identity(wtPath) === w.identity
  } catch {}
  if (!verifiedOwnership) {
    return { state: 'identity-mismatch', reason: 'worktree identity mismatch: ' + task.id }
  }
  if (
    !repoPath ||
    !existsSync(repoPath) ||
    gitState(repoPath) !== 'VALID' ||
    identity(common(repoPath)) !== w.common
  ) {
    return {
      state: 'identity-mismatch',
      reason: 'worktree origin repo unavailable or changed: ' + task.id,
    }
  }
  const wtEntry = worktreeList?.find((e) => e.path === wtPath)
  if (!wtEntry) {
    return {
      state: 'identity-mismatch',
      reason: 'worktree not registered in origin repo: ' + task.id,
    }
  }
  if (wtEntry.locked) {
    return { state: 'modified', reason: 'git worktree remove failed (locked): ' + task.id }
  }
  if (wtEntry.branch !== 'refs/heads/' + w.branch || wtEntry.head !== w.base) {
    return {
      state: 'modified',
      reason: 'worktree branch or HEAD changed (taken over by user): ' + task.id,
    }
  }
  try {
    if (identity(common(wtPath)) !== w.common) {
      return { state: 'identity-mismatch', reason: 'worktree common-dir mismatch: ' + task.id }
    }
    const idxFlags = hasSpecialGitIndexFlags(wtPath)
    if (!idxFlags.ok) {
      return {
        state: 'modified',
        reason:
          'worktree contains assume-unchanged/skip-worktree entry (' +
          idxFlags.flag +
          '): ' +
          idxFlags.path,
      }
    }
    const snap = snapshot(w, false, wtPath)
    const codeOk = task.expected
      ? snap.digest === task.expected
      : snap.files.length === 0 && git(wtPath, 'rev-parse', 'HEAD').trim() === w.base
    if (!codeOk) {
      return { state: 'modified', reason: 'worktree modified after checkpoint: ' + task.id }
    }
    // P1-08: `computeGitGcInventory` hashes raw on-disk bytes & POSIX mode/metadata of ALL
    // tracked AND untracked files — immune to Git `ident`, `core.filemode=false`, `text eol=lf`!
    const currentInv = computeGitGcInventory(wtPath)
    if (currentInv.state !== 'ready') {
      return { state: 'modified', reason: currentInv.reason + ': ' + task.id }
    }
    const recorded = readRecordedGcInventory(task.ref)
    if (recorded.state === 'unknown') {
      return { state: 'modified', reason: 'worktree GC inventory unknown (preserved): ' + task.id }
    }
    if (recorded.state === 'ready') {
      if (currentInv.digest !== recorded.digest) {
        return {
          state: 'modified',
          reason:
            'worktree physical files (tracked or untracked/ignored) changed after checkpoint: ' +
            task.id,
        }
      }
    } else {
      const initMeta = readGitInitialMetaInventory(task.id, w.identity)
      if (initMeta.state === 'unknown') {
        return { state: 'modified', reason: 'worktree initial GC inventory unknown: ' + task.id }
      }
      if (initMeta.state === 'ready') {
        if (currentInv.digest !== initMeta.digest) {
          return {
            state: 'modified',
            reason: 'worktree physical files changed from initial allocation: ' + task.id,
          }
        }
      } else {
        // R46 P1-11: Fail closed when BOTH checkpoint and initial `worktree-meta` physical
        // inventories are absent (never silently downgrade to `ls-files --others`!).
        return {
          state: 'modified',
          reason: 'worktree lacks both checkpoint and initial physical GC inventory: ' + task.id,
        }
      }
    }
    return { state: 'removable', codeDigest: snap.digest, invDigest: currentInv.digest }
  } catch {
    return { state: 'modified', reason: 'worktree inspection failed: ' + task.id }
  }
}

// P0-03: Deletion boundary === Inspection boundary!
// Inspects the ENTIRE Copy container (`copyDir`): rejects ANY unexpected root entries outside
// `['base', 'manifest', 'work']`, validates `manifest`, verifies `base/` inventory, AND verifies `work/`!
function inspectCopyWorktree(
  task: Task,
  copyRoot: string,
  containerOverride?: string,
): { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string } {
  const w = task.work
  if (!w || w.kind !== 'copy') {
    return { state: task.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
  }
  const copyDir = containerOverride ?? join(copyRoot, task.id)
  const workDir = join(copyDir, 'work')
  const baseDir = join(copyDir, 'base')
  if (!existsSync(copyDir)) {
    return task.workspaceReleasedAt
      ? { state: 'already-released' }
      : { state: 'identity-mismatch', reason: 'copy missing without release record: ' + task.id }
  }
  let verifiedCopy = false
  try {
    const stDir = lstatSync(copyDir)
    const stWork = lstatSync(workDir)
    const stBase = lstatSync(baseDir)
    verifiedCopy =
      stDir.isDirectory() &&
      !stDir.isSymbolicLink() &&
      stWork.isDirectory() &&
      !stWork.isSymbolicLink() &&
      stBase.isDirectory() &&
      !stBase.isSymbolicLink() &&
      copyDir.startsWith(copyRoot + sep) &&
      realpathSync(copyDir) === copyDir &&
      realpathSync(workDir) === workDir &&
      realpathSync(baseDir) === baseDir &&
      identity(workDir) === w.identity
  } catch {}
  if (!verifiedCopy) {
    return { state: 'identity-mismatch', reason: 'copy identity mismatch: ' + task.id }
  }

  // P0-03: Strict root allowlist — ANY extra file/dir inside `copies/<task>/` blocks deletion!
  try {
    for (const entry of readDirStrictUtf8Sync(copyDir)) {
      if (!ALLOWED_COPY_CONTAINER_ENTRIES.has(entry)) {
        return {
          state: 'modified',
          reason: 'copy container has unexpected extra entry (' + entry + '): ' + task.id,
        }
      }
    }
  } catch {
    return { state: 'modified', reason: 'copy container inspection failed: ' + task.id }
  }

  const manifestInfo = readCopyManifestInventories(copyDir)
  if (
    !manifestInfo.manifestValid ||
    !Array.isArray(manifestInfo.parsed?.files) ||
    manifestInfo.parsed?.baseline !== w.baseline ||
    hash(stable(manifestInfo.parsed.files)) !== w.baseline ||
    manifestInfo.parsed?.origin !== w.origin ||
    manifestInfo.parsed?.originIdentity !== w.originIdentity ||
    manifestInfo.parsed?.identity !== w.identity
  ) {
    return { state: 'identity-mismatch', reason: 'copy manifest mismatch: ' + task.id }
  }

  try {
    // P0-03: Verify `base/` itself was NEVER modified or polluted with extra files!
    // For legacy v10 manifests lacking `baseGcInventory`, strictly verify every entry in `base/`
    // against original `manifest.files` (NEVER silently pass `absent`!).
    const currentBaseInv = computeCopyGcInventory(baseDir)
    if (currentBaseInv.state !== 'ready') {
      return { state: 'modified', reason: 'copy base inventory unavailable: ' + task.id }
    }
    if (manifestInfo.baseInit.state === 'unknown') {
      return { state: 'modified', reason: 'copy base initial inventory unknown: ' + task.id }
    }
    if (manifestInfo.baseInit.state === 'ready') {
      if (currentBaseInv.digest !== manifestInfo.baseInit.digest) {
        return { state: 'modified', reason: 'copy base directory was modified: ' + task.id }
      }
    } else {
      if (!verifyLegacyCopyBaseAgainstManifest(baseDir, manifestInfo.parsed?.files)) {
        return {
          state: 'modified',
          reason: 'legacy copy base directory modified or contains unexpected entries: ' + task.id,
        }
      }
    }

    const snap = copySnapshot(w, workDir)
    const codeOk = task.expected
      ? snap.digest === task.expected
      : hash(stable(snap.files)) === w.baseline
    if (!codeOk) {
      return { state: 'modified', reason: 'copy modified after checkpoint: ' + task.id }
    }
    const recorded = readRecordedGcInventory(task.ref)
    if (recorded.state === 'unknown') {
      return { state: 'modified', reason: 'copy GC inventory unknown (preserved): ' + task.id }
    }
    const currentInv = computeCopyGcInventory(workDir)
    if (currentInv.state !== 'ready') {
      return { state: 'modified', reason: currentInv.reason + ': ' + task.id }
    }
    if (recorded.state === 'ready') {
      if (currentInv.digest !== recorded.digest) {
        return {
          state: 'modified',
          reason: 'copy has added or modified excluded/ignored files: ' + task.id,
        }
      }
    } else {
      if (
        manifestInfo.workInit.state !== 'ready' ||
        currentInv.digest !== manifestInfo.workInit.digest
      ) {
        return {
          state: 'modified',
          reason: 'copy has untracked/excluded changes without inventory: ' + task.id,
        }
      }
    }
    const combinedInv = hash(stable([currentInv.digest, currentBaseInv.digest]))
    return { state: 'removable', codeDigest: snap.digest, invDigest: combinedInv }
  } catch {
    return { state: 'modified', reason: 'copy inspection failed: ' + task.id }
  }
}

function checkQuarantinedRowSafety(
  r: GcReclaimRow,
  task: Task,
  canonicalWtRoot: string,
  canonicalCopyRoot: string,
  worktreeList?: WorktreeRecord[],
): { ok: true } | { ok: false; kind: 'open-handle' | 'modified'; reason: string } {
  const dirHandles = checkOpenHandlesUnder(r.quarantine_path)
  if (!dirHandles.ok) {
    return {
      ok: false,
      kind: 'open-handle',
      reason: 'cannot verify open handles for quarantined workspace: ' + dirHandles.reason,
    }
  }
  if (dirHandles.handles.length > 0) {
    return {
      ok: false,
      kind: 'open-handle',
      reason:
        'quarantined workspace has open file descriptor or cwd (pid ' +
        dirHandles.handles[0].pid +
        '): ' +
        r.task,
    }
  }
  const inodeHandles = checkOpenInodeHandles(new Set([r.work_identity]))
  if (!inodeHandles.ok || inodeHandles.handles.length > 0) {
    return {
      ok: false,
      kind: 'open-handle',
      reason: 'quarantined workspace has open inode handle: ' + r.task,
    }
  }

  const recheck =
    r.kind === 'git'
      ? inspectGitWorktree(
          task,
          canonicalWtRoot,
          r.repo_path ?? undefined,
          worktreeList,
          r.quarantine_path,
        )
      : inspectCopyWorktree(task, canonicalCopyRoot, r.quarantine_path)

  const digestsMatch =
    recheck.state === 'removable' &&
    (!r.quarantine_digest || recheck.codeDigest === r.quarantine_digest) &&
    (!r.quarantine_inventory || recheck.invDigest === r.quarantine_inventory)

  if (!digestsMatch) {
    return {
      ok: false,
      kind: 'modified',
      reason: recheck.reason ?? 'quarantined workspace modified during observation: ' + r.task,
    }
  }
  return { ok: true }
}

const yieldGc = () => new Promise<void>((r) => setImmediate(r))

function spawnGitGcAsync(
  args: string[],
  timeoutMs = 60000,
): Promise<{ status: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string }> {
  return new Promise((res, rej) => {
    const child = spawn('git', args, { env: gitEnv(), stdio: ['ignore', 'pipe', 'pipe'] })
    const out: Buffer[] = []
    const errChunks: Buffer[] = []
    let timedOut = false
    const timer = setTimeout(() => {
      timedOut = true
      try {
        child.kill('SIGKILL')
      } catch {}
    }, timeoutMs)
    timer.unref?.()
    // R57 P1-02: Register `error` listener immediately and bind streams only after `'spawn'`.
    child.on('error', (e) => {
      clearTimeout(timer)
      rej(e)
    })
    child.once('spawn', () => {
      child.stdout?.on('data', (c: Buffer) => out.push(c))
      child.stderr?.on('data', (c: Buffer) => errChunks.push(c))
    })
    child.on('close', (status, signal) => {
      clearTimeout(timer)
      if (timedOut) {
        rej(Error('git gc command timed out'))
        return
      }
      res({
        status,
        signal,
        stdout: Buffer.concat(out).toString('utf8'),
        stderr: Buffer.concat(errChunks).toString('utf8'),
      })
    })
  })
}

async function gitStateAsync(root: string): Promise<GitState> {
  let meta
  try {
    meta = await lstat(join(root, '.git'))
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') return 'NONE'
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error probing .git in ' + root + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return 'BROKEN'
  }
  if (!meta.isFile() && !meta.isDirectory()) return 'BROKEN'
  const baseArgs = ['-C', root, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false']
  try {
    const top = await spawnGitGcAsync([...baseArgs, 'rev-parse', '--show-toplevel'])
    if (top.status !== 0 || top.signal !== null) return 'BROKEN'
    if ((await realpath(top.stdout.trim())) !== (await realpath(root))) return 'BROKEN'
    const head = await spawnGitGcAsync([...baseArgs, 'rev-parse', '--verify', 'HEAD^{commit}'])
    if (head.status === 0 && head.signal === null) return 'VALID'
    const sym = await spawnGitGcAsync([...baseArgs, 'symbolic-ref', '-q', 'HEAD'])
    if (sym.status !== 0 || sym.signal !== null) return 'BROKEN'
    const ref = sym.stdout.trim()
    if (!ref.startsWith('refs/heads/')) return 'BROKEN'
    const showRef = await spawnGitGcAsync([...baseArgs, 'show-ref', '--verify', '--quiet', ref])
    if (showRef.status === 1 && showRef.signal === null) {
      const revs = await spawnGitGcAsync([...baseArgs, 'rev-list', '--all', '--max-count=1'])
      if (revs.status === 0 && revs.signal === null && !revs.stdout.trim()) return 'UNBORN'
    }
  } catch (e: any) {
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error inspecting Git state in ' + root + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
  }
  return 'BROKEN'
}

async function commonAsync(root: string): Promise<string> {
  const r = await spawnGitGcAsync([
    '-C',
    root,
    '-c',
    'core.hooksPath=/dev/null',
    '-c',
    'core.fsmonitor=false',
    'rev-parse',
    '--path-format=absolute',
    '--git-common-dir',
  ])
  if (r.status !== 0 || r.signal !== null) throw Error('git common-dir failed: ' + r.stderr)
  return await realpath(r.stdout.trim())
}

async function listWorktreesAsync(root: string): Promise<WorktreeRecord[]> {
  const r = await spawnGitGcAsync([
    '-C',
    root,
    '-c',
    'core.hooksPath=/dev/null',
    '-c',
    'core.fsmonitor=false',
    'worktree',
    'list',
    '--porcelain',
    '-z',
  ])
  if (r.status !== 0 || r.signal !== null) throw Error('git worktree list failed: ' + r.stderr)
  const out: WorktreeRecord[] = []
  let cur: WorktreeRecord | undefined
  for (const token of r.stdout.split('\0')) {
    if (!token) {
      if (cur) out.push(cur)
      cur = undefined
      continue
    }
    if (token.startsWith('worktree ')) {
      const p = token.slice(9)
      let real = p
      try {
        real = realpathSync(p)
      } catch {}
      cur = { path: real, locked: false, prunable: false }
    } else if (cur) {
      if (token.startsWith('HEAD ')) cur.head = token.slice(5)
      else if (token.startsWith('branch ')) cur.branch = token.slice(7)
      else if (token === 'locked' || token.startsWith('locked ')) cur.locked = true
      else if (token === 'prunable' || token.startsWith('prunable ')) cur.prunable = true
    }
  }
  if (cur) out.push(cur)
  return out
}

// Acquire multiple per-repo `git-admin` async locks in canonical sorted order (zero lock-order deadlock,
// zero global waiting on unrelated repositories!).
async function withMultipleGitAdminLocksAsync<T>(
  sharedIds: string[],
  fn: () => Promise<T>,
  waitSeconds = 30,
): Promise<T> {
  const unique = [...new Set(sharedIds)].sort()
  const run = (idx: number): Promise<T> => {
    if (idx >= unique.length) return fn()
    return withGitAdminLockAsync(unique[idx], () => run(idx + 1), waitSeconds)
  }
  return run(0)
}

async function inspectGitWorktreeAsync(
  task: Task,
  wtRoot: string,
  repoPath: string | undefined,
  worktreeList: WorktreeRecord[] | undefined,
  physicalPathOverride?: string,
  recInvCache?: Map<string, RecordedInventory>,
): Promise<{ state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }> {
  const w = task.work
  if (!w || w.kind !== 'git') {
    return { state: task.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
  }
  const wtPath = physicalPathOverride ?? w.path
  if (!existsSync(wtPath)) {
    return task.workspaceReleasedAt
      ? { state: 'already-released' }
      : { state: 'identity-mismatch', reason: 'worktree missing without release record: ' + task.id }
  }
  let verifiedOwnership = false
  try {
    const st = lstatSync(wtPath)
    verifiedOwnership =
      st.isDirectory() &&
      !st.isSymbolicLink() &&
      wtPath.startsWith(wtRoot + sep) &&
      realpathSync(wtPath) === wtPath &&
      identity(wtPath) === w.identity
  } catch {}
  if (!verifiedOwnership) {
    return { state: 'identity-mismatch', reason: 'worktree identity mismatch: ' + task.id }
  }
  if (
    !repoPath ||
    !existsSync(repoPath) ||
    (await gitStateAsync(repoPath)) !== 'VALID' ||
    identity(await commonAsync(repoPath)) !== w.common
  ) {
    return {
      state: 'identity-mismatch',
      reason: 'worktree origin repo unavailable or changed: ' + task.id,
    }
  }
  const wtEntry = worktreeList?.find((e) => e.path === wtPath)
  if (!wtEntry) {
    return {
      state: 'identity-mismatch',
      reason: 'worktree not registered in origin repo: ' + task.id,
    }
  }
  if (wtEntry.locked) {
    return { state: 'modified', reason: 'git worktree remove failed (locked): ' + task.id }
  }
  if (wtEntry.branch !== 'refs/heads/' + w.branch || wtEntry.head !== w.base) {
    return {
      state: 'modified',
      reason: 'worktree branch or HEAD changed (taken over by user): ' + task.id,
    }
  }
  try {
    if (identity(await commonAsync(wtPath)) !== w.common) {
      return { state: 'identity-mismatch', reason: 'worktree common-dir mismatch: ' + task.id }
    }
    const idxFlags = await hasSpecialGitIndexFlagsAsync(wtPath)
    if (!idxFlags.ok) {
      return {
        state: 'modified',
        reason:
          'worktree contains assume-unchanged/skip-worktree entry (' +
          idxFlags.flag +
          '): ' +
          idxFlags.path,
      }
    }
    const snap = await snapshotAsync(w, wtPath)
    let codeOk = false
    if (task.expected) {
      codeOk = snap.digest === task.expected
    } else if (snap.files.length === 0) {
      const headR = await spawnGitGcAsync(['-C', wtPath, 'rev-parse', 'HEAD'])
      codeOk = headR.status === 0 && headR.signal === null && headR.stdout.trim() === w.base
    }
    if (!codeOk) {
      return { state: 'modified', reason: 'worktree modified after checkpoint: ' + task.id }
    }
    const currentInv = await computeGitGcInventoryAsync(wtPath)
    if (currentInv.state !== 'ready') {
      return { state: 'modified', reason: currentInv.reason + ': ' + task.id }
    }
    const recorded = await readRecordedGcInventoryAsync(task.ref, recInvCache)
    if (recorded.state === 'unknown') {
      return { state: 'modified', reason: 'worktree GC inventory unknown (preserved): ' + task.id }
    }
    if (recorded.state === 'ready') {
      if (currentInv.digest !== recorded.digest) {
        return {
          state: 'modified',
          reason:
            'worktree physical files (tracked or untracked/ignored) changed after checkpoint: ' +
            task.id,
        }
      }
    } else {
      const initMeta = readGitInitialMetaInventory(task.id, w.identity)
      if (initMeta.state === 'unknown') {
        return { state: 'modified', reason: 'worktree initial GC inventory unknown: ' + task.id }
      }
      if (initMeta.state === 'ready') {
        if (currentInv.digest !== initMeta.digest) {
          return {
            state: 'modified',
            reason: 'worktree physical files changed from initial allocation: ' + task.id,
          }
        }
      } else {
        // R46 P1-11: Fail closed when BOTH checkpoint and initial `worktree-meta` physical
        // inventories are absent (never silently downgrade to `ls-files --others`!).
        return {
          state: 'modified',
          reason: 'worktree lacks both checkpoint and initial physical GC inventory: ' + task.id,
        }
      }
    }
    return { state: 'removable', codeDigest: snap.digest, invDigest: currentInv.digest }
  } catch {
    return { state: 'modified', reason: 'worktree inspection failed: ' + task.id }
  }
}

async function inspectCopyWorktreeAsync(
  task: Task,
  copyRoot: string,
  containerOverride?: string,
  recInvCache?: Map<string, RecordedInventory>,
): Promise<{ state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }> {
  const w = task.work
  if (!w || w.kind !== 'copy') {
    return { state: task.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
  }
  const copyDir = containerOverride ?? join(copyRoot, task.id)
  const workDir = join(copyDir, 'work')
  const baseDir = join(copyDir, 'base')
  if (!existsSync(copyDir)) {
    return task.workspaceReleasedAt
      ? { state: 'already-released' }
      : { state: 'identity-mismatch', reason: 'copy missing without release record: ' + task.id }
  }
  let verifiedCopy = false
  try {
    const stDir = lstatSync(copyDir)
    const stWork = lstatSync(workDir)
    const stBase = lstatSync(baseDir)
    verifiedCopy =
      stDir.isDirectory() &&
      !stDir.isSymbolicLink() &&
      stWork.isDirectory() &&
      !stWork.isSymbolicLink() &&
      stBase.isDirectory() &&
      !stBase.isSymbolicLink() &&
      copyDir.startsWith(copyRoot + sep) &&
      realpathSync(copyDir) === copyDir &&
      realpathSync(workDir) === workDir &&
      realpathSync(baseDir) === baseDir &&
      identity(workDir) === w.identity
  } catch {}
  if (!verifiedCopy) {
    return { state: 'identity-mismatch', reason: 'copy identity mismatch: ' + task.id }
  }
  try {
    for (const entry of readDirStrictUtf8Sync(copyDir)) {
      if (!ALLOWED_COPY_CONTAINER_ENTRIES.has(entry)) {
        return {
          state: 'modified',
          reason: 'copy container has unexpected extra entry (' + entry + '): ' + task.id,
        }
      }
    }
  } catch {
    return { state: 'modified', reason: 'copy container inspection failed: ' + task.id }
  }
  // R49 P1-08 & P2-11: Read, parse, bind `hash(stable(files)) === baseline`, and (for legacy
  // manifests lacking `baseGcInventory`) verify `base/` OFF the scheduler event loop!
  let manifestRes: ReturnType<typeof inspectCopyGcManifestSync>
  try {
    manifestRes = await runGcWorker<ReturnType<typeof inspectCopyGcManifestSync>>({
      mode: 'inspect-copy-gc-manifest',
      copyDir,
      work: w,
    })
  } catch {
    return { state: 'modified', reason: 'copy manifest inspection failed: ' + task.id }
  }
  if (!manifestRes.ok) {
    return { state: manifestRes.state, reason: manifestRes.reason + ': ' + task.id }
  }
  try {
    const currentBaseInv = await computeCopyGcInventoryAsync(baseDir)
    if (currentBaseInv.state !== 'ready') {
      return { state: 'modified', reason: 'copy base inventory unavailable: ' + task.id }
    }
    if (manifestRes.baseInit.state === 'unknown') {
      return { state: 'modified', reason: 'copy base initial inventory unknown: ' + task.id }
    }
    if (manifestRes.baseInit.state === 'ready') {
      if (currentBaseInv.digest !== manifestRes.baseInit.digest) {
        return { state: 'modified', reason: 'copy base directory was modified: ' + task.id }
      }
    } else {
      if (!manifestRes.legacyBaseOk) {
        return {
          state: 'modified',
          reason: 'legacy copy base directory modified or contains unexpected entries: ' + task.id,
        }
      }
    }
    const snap = await copySnapshotAsync(w, workDir)
    // R52 P2-10: Reuse `snap.filesDigest` computed incrementally inside `copySnapshotAsync()`
    // instead of synchronously re-serializing `hash(stable(snap.files))` on the scheduler thread!
    const codeOk = task.expected
      ? snap.digest === task.expected
      : snap.filesDigest === w.baseline
    if (!codeOk) {
      return { state: 'modified', reason: 'copy modified after checkpoint: ' + task.id }
    }
    const recorded = await readRecordedGcInventoryAsync(task.ref, recInvCache)
    if (recorded.state === 'unknown') {
      return { state: 'modified', reason: 'copy GC inventory unknown (preserved): ' + task.id }
    }
    const currentInv = await computeCopyGcInventoryAsync(workDir)
    if (currentInv.state !== 'ready') {
      return { state: 'modified', reason: currentInv.reason + ': ' + task.id }
    }
    if (recorded.state === 'ready') {
      if (currentInv.digest !== recorded.digest) {
        return {
          state: 'modified',
          reason: 'copy has added or modified excluded/ignored files: ' + task.id,
        }
      }
    } else {
      if (
        manifestRes.workInit.state !== 'ready' ||
        currentInv.digest !== manifestRes.workInit.digest
      ) {
        return {
          state: 'modified',
          reason: 'copy has untracked/excluded changes without inventory: ' + task.id,
        }
      }
    }
    const combinedInv = hash(stable([currentInv.digest, currentBaseInv.digest]))
    return { state: 'removable', codeDigest: snap.digest, invDigest: combinedInv }
  } catch {
    return { state: 'modified', reason: 'copy inspection failed: ' + task.id }
  }
}

async function checkQuarantinedRowSafetyAsync(
  r: GcReclaimRow,
  task: Task,
  canonicalWtRoot: string,
  canonicalCopyRoot: string,
  worktreeList?: WorktreeRecord[],
  recInvCache?: Map<string, RecordedInventory>,
): Promise<{ ok: true } | { ok: false; kind: 'open-handle' | 'modified'; reason: string }> {
  const dirHandles = await checkOpenHandlesUnderAsync(r.quarantine_path)
  if (!dirHandles.ok) {
    return {
      ok: false,
      kind: 'open-handle',
      reason: 'cannot verify open handles for quarantined workspace: ' + dirHandles.reason,
    }
  }
  if (dirHandles.handles.length > 0) {
    return {
      ok: false,
      kind: 'open-handle',
      reason:
        'quarantined workspace has open file descriptor or cwd (pid ' +
        dirHandles.handles[0].pid +
        '): ' +
        r.task,
    }
  }
  const inodeHandles = await checkOpenInodeHandlesAsync(new Set([r.work_identity]))
  if (!inodeHandles.ok || inodeHandles.handles.length > 0) {
    return {
      ok: false,
      kind: 'open-handle',
      reason: 'quarantined workspace has open inode handle: ' + r.task,
    }
  }
  const recheck =
    r.kind === 'git'
      ? await inspectGitWorktreeAsync(
          task,
          canonicalWtRoot,
          r.repo_path ?? undefined,
          worktreeList,
          r.quarantine_path,
          recInvCache,
        )
      : await inspectCopyWorktreeAsync(task, canonicalCopyRoot, r.quarantine_path, recInvCache)
  const digestsMatch =
    recheck.state === 'removable' &&
    (!r.quarantine_digest || recheck.codeDigest === r.quarantine_digest) &&
    (!r.quarantine_inventory || recheck.invDigest === r.quarantine_inventory)
  if (!digestsMatch) {
    return {
      ok: false,
      kind: 'modified',
      reason: recheck.reason ?? 'quarantined workspace modified during observation: ' + r.task,
    }
  }
  return { ok: true }
}

async function finalizeCommittedMemberAsync(
  db: Store,
  rawRow: GcReclaimRow,
  task: Task | undefined,
  canonicalWtRoot: string,
  canonicalCopyRoot: string,
  worktreeList: WorktreeRecord[] | undefined,
  lockedGit: boolean,
  recInvCache?: Map<string, RecordedInventory>,
): Promise<{ status: 'released' | 'reconcile'; branchDeleted: boolean; reason?: string }> {
  const row = backfillLegacyReclaimBranch(db, rawRow)
  const qExists = existsSync(row.quarantine_path)
  const oExists = existsSync(row.orig_path)

  if (row.state === 'released') {
    const bRes =
      row.branch_state === 'pending'
        ? await finalizePendingReclaimBranchAsync(db, row, false, lockedGit)
        : { deleted: false }
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }
  if (row.state === 'deleted' || (row.state === 'deleting' && !qExists && !oExists)) {
    db.markWorkspaceReleased(row.task)
    removeGitInitialMeta(row.task)
    db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
    const bRes = await finalizePendingReclaimBranchAsync(db, row, false, lockedGit)
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }
  if (row.state === 'deleting' && qExists) {
    if (!task) {
      const reason =
        'Task missing during committed GC finalization; preserved at ' + row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    const freshList =
      row.kind === 'git' && row.repo_path
        ? (worktreeList ?? (await listWorktreesAsync(row.repo_path).catch(() => undefined)))
        : undefined
    const safety = await checkQuarantinedRowSafetyAsync(
      row,
      task,
      canonicalWtRoot,
      canonicalCopyRoot,
      freshList,
      recInvCache,
    )
    if (!safety.ok) {
      const reason =
        'Committed GC member blocked before deletion (' +
        safety.reason +
        '); preserved at ' +
        row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    let removedOk = false
    if (row.kind === 'git') {
      if (row.repo_path) {
        const rmRes = await spawnGitGcAsync([
          '-C',
          row.repo_path,
          'worktree',
          'remove',
          '--force',
          row.quarantine_path,
        ])
        removedOk = rmRes.status === 0 && rmRes.signal === null && !existsSync(row.quarantine_path)
      }
    } else {
      try {
        await rm(row.quarantine_path, { recursive: true, force: true })
        removedOk = !existsSync(row.quarantine_path)
      } catch {
        removedOk = false
      }
    }
    if (!removedOk) {
      const reason = 'Committed GC physical removal failed; preserved at ' + row.quarantine_path
      db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
        reason,
        Date.now(),
        row.id,
      )
      return { status: 'reconcile', branchDeleted: false, reason }
    }
    db.exec("UPDATE gc_reclaims SET state='deleted',updated=? WHERE id=?", Date.now(), row.id)
    db.markWorkspaceReleased(row.task)
    removeGitInitialMeta(row.task)
    db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
    const bRes = await finalizePendingReclaimBranchAsync(db, row, false, lockedGit)
    return { status: 'released', branchDeleted: bRes.deleted, reason: bRes.skippedReason }
  }
  const reason = 'Unexpected member state (' + row.state + ') in deletion_committed GC batch'
  if (row.state !== 'reconcile' && row.state !== 'restore_conflict') {
    db.exec(
      "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
      reason,
      Date.now(),
      row.id,
    )
  }
  return { status: 'reconcile', branchDeleted: false, reason }
}

async function abortGcBatchSafelyAsync(
  db: Store,
  batchId: string,
  _rows: GcReclaimRow[],
  lockedGit = false,
): Promise<{ restored: number; conflicts: number }> {
  let restored = 0
  let conflicts = 0
  const liveBatch = db.row('SELECT state FROM gc_batches WHERE id=?', batchId) as
    | { state: string }
    | undefined
  if (!liveBatch || ['completed', 'deletion_committed', 'reconcile'].includes(liveBatch.state)) {
    return { restored, conflicts }
  }
  const enter = db.exec(
    "UPDATE gc_batches SET state='restoring',updated=? WHERE id=? AND state IN ('quarantining','quarantined','all_verified','restoring','aborted')",
    Date.now(),
    batchId,
  )
  if (enter.changes !== 1) return { restored, conflicts }
  const freshRows = db.rows(
    'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
    batchId,
  ) as GcReclaimRow[]
  for (const r of freshRows) {
    if (!['planned', 'quarantined', 'verified', 'deleting'].includes(r.state)) continue
    if (existsSync(r.quarantine_path)) {
      const res = await safeRestoreQuarantinedWorkspaceAsync(db, r, lockedGit && r.kind === 'git')
      if (res === 'restored') restored++
      else conflicts++
    } else if (existsSync(r.orig_path)) {
      const upd = db.exec(
        "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=? AND state IN ('planned','quarantined','verified','deleting')",
        Date.now(),
        r.id,
      )
      if (upd.changes === 1) restored++
    } else {
      const upd = db.exec(
        "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=? AND state IN ('planned','quarantined','verified','deleting')",
        'Workspace missing during GC batch abort',
        Date.now(),
        r.id,
      )
      if (upd.changes === 1) conflicts++
    }
  }
  const remaining =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
      batchId,
    )?.n ?? 0
  const hasFinalized =
    db.row(
      "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('deleted','released')",
      batchId,
    )?.n ?? 0
  if (remaining === 0 && hasFinalized === 0) {
    db.exec(
      "UPDATE gc_batches SET state='aborted',updated=? WHERE id=? AND state='restoring'",
      Date.now(),
      batchId,
    )
  }
  return { restored, conflicts }
}

// F1 & F6: Per-repo async quarantine restore for `scheduler.ts` `op === 'control'` (`retry`).
// Respects `activeGcRuns` / `activeGcBatches` (returning retryable `WORKSPACE_RECLAIM_BUSY`
// when GC currently owns the run or batch), acquires repo locks BEFORE reading batch/members
// or transitioning `quarantined -> restoring`, and never races with concurrent GC!
export async function restoreQuarantinedForRetryAsync(
  db: Store,
  runId: string,
  epoch: number,
): Promise<void> {
  const runPre = db.row('SELECT * FROM runs WHERE id=?', runId)
  if (!runPre || runPre.epoch !== epoch) return
  const livePub = db.row(
    "SELECT 1 FROM integrations WHERE run=? AND state IN ('publishing','reconcile') LIMIT 1",
    runId,
  )
  if (livePub) return
  if (activeGcRuns.has(runId)) {
    throw Error(
      'WORKSPACE_RECLAIM_BUSY: GC is currently operating on run ' + runId + '; retry shortly',
    )
  }
  activeGcRuns.add(runId)
  try {
    const tasksPre = db.all(runPre.id)
    for (const t of tasksPre) {
      if (!['failed', 'blocked'].includes(t.phase) || t.workspaceReleasedAt) continue
      const rec = db.activeWorkspaceReclaim(t.id)
      if (!rec) continue
      if (rec.batch_id) {
        const batchId = rec.batch_id
        if (activeGcBatches.has(batchId)) {
          throw Error(
            'WORKSPACE_RECLAIM_BUSY: task workspace GC batch ' +
              batchId +
              ' is currently active; retry shortly',
          )
        }
        activeGcBatches.add(batchId)
        try {
          const preMembers = db.rows(
            'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
            batchId,
          ) as GcReclaimRow[]
          const sharedIds: string[] = []
          for (const m of preMembers) {
            if (m.kind !== 'git' || !m.repo_path) continue
            if (existsSync(m.repo_path) && (await gitStateAsync(m.repo_path)) === 'VALID') {
              const sharedId = identity(await commonAsync(m.repo_path))
              if (!m.repo_common || sharedId === m.repo_common) sharedIds.push(sharedId)
            }
          }
          await withMultipleGitAdminLocksAsync(sharedIds, async () => {
            const batchRow = db.row('SELECT state FROM gc_batches WHERE id=?', batchId)
            if (batchRow?.state === 'aborted' && !db.activeWorkspaceReclaim(t.id)) return
            if (
              batchRow &&
              ['all_verified', 'quarantining', 'restoring'].includes(batchRow.state)
            ) {
              throw Error(
                'WORKSPACE_RECLAIM_BUSY: task workspace GC batch is momentarily busy (' +
                  batchRow.state +
                  '); retry shortly',
              )
            }
            if (
              batchRow &&
              ['deletion_committed', 'reconcile', 'completed'].includes(batchRow.state)
            ) {
              throw Error(
                'WORKSPACE_RECLAIM_ACTIVE: task workspace GC batch is in irreversible state (' +
                  batchRow.state +
                  ') and cannot be retried',
              )
            }
            const upd = db.exec(
              "UPDATE gc_batches SET state='restoring',updated=? WHERE id=? AND state='quarantined'",
              Date.now(),
              batchId,
            )
            if (upd.changes !== 1) {
              throw Error(
                'WORKSPACE_RECLAIM_BUSY: task workspace GC batch state changed concurrently; retry shortly',
              )
            }
            const batchMembers = db.rows(
              "SELECT * FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified')",
              batchId,
            ) as GcReclaimRow[]
            let allDone = true
            let targetRestored = false
            for (const m of batchMembers) {
              const res = await safeRestoreQuarantinedWorkspaceAsync(db, m, m.kind === 'git')
              if (m.task === t.id) targetRestored = res === 'restored'
              if (res !== 'restored') allDone = false
            }
            const remaining =
              db.row(
                "SELECT count(*) AS n FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
                batchId,
              )?.n ?? 0
            if (remaining === 0) {
              db.exec(
                "UPDATE gc_batches SET state='aborted',updated=? WHERE id=? AND state='restoring'",
                Date.now(),
                batchId,
              )
            }
            if (!targetRestored || !allDone) {
              throw Error('WORKSPACE_RECLAIM_CONFLICT: failed to restore quarantined batch for retry')
            }
          })
        } finally {
          activeGcBatches.delete(batchId)
        }
      } else if (rec.state === 'quarantined') {
        const restored = await safeRestoreQuarantinedWorkspaceAsync(db, rec, false)
        if (restored !== 'restored') {
          throw Error(
            'WORKSPACE_RECLAIM_CONFLICT: failed to restore quarantined workspace for retry (' +
              restored +
              ')',
          )
        }
      } else {
        throw Error(
          'WORKSPACE_RECLAIM_ACTIVE: task workspace is in GC state (' +
            rec.state +
            ') and cannot be retried',
        )
      }
    }
  } finally {
    activeGcRuns.delete(runId)
  }
}

export async function recoverGcReclaimsAsync(
  db: Store,
  _cfg: Config,
): Promise<{
  restored: number
  finalized: number
  branchesDeleted: number
  conflicts: number
  pendingObjectsRemoved: number
}> {
  let restored = 0
  let finalized = 0
  let branchesDeleted = 0
  let conflicts = 0

  const abortableBatches = db.rows(
    `SELECT DISTINCT b.* FROM gc_batches b
     WHERE b.state IN ('quarantining','restoring','all_verified')
        OR (b.state='aborted' AND EXISTS(
              SELECT 1 FROM gc_reclaims r
              WHERE r.batch_id=b.id AND r.state IN ('planned','quarantined','verified','deleting')
           ))
     ORDER BY b.created`,
  ) as GcBatchRow[]
  for (const batch of abortableBatches) {
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(batch.run)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(batch.run)
    try {
      const members = db.rows(
        "SELECT * FROM gc_reclaims WHERE batch_id=? AND state IN ('planned','quarantined','verified','deleting')",
        batch.id,
      ) as GcReclaimRow[]
      const res = await abortGcBatchSafelyAsync(db, batch.id, members, false)
      restored += res.restored
      conflicts += res.conflicts
    } finally {
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(batch.run)
    }
    await yieldGc()
  }

  const wtRootRec = join(state, 'worktrees')
  const copyRootRec = join(state, 'copies')
  const canonicalWtRootRec = existsSync(wtRootRec) ? realpathSync(wtRootRec) : wtRootRec
  const canonicalCopyRootRec = existsSync(copyRootRec) ? realpathSync(copyRootRec) : copyRootRec

  const committedBatches = db.rows(
    "SELECT * FROM gc_batches WHERE state='deletion_committed' ORDER BY created",
  ) as GcBatchRow[]
  const recInvCacheRec = new Map<string, RecordedInventory>()
  const excludedForwardBatchIds = new Set<string>(
    db
      .rows("SELECT id FROM gc_batches WHERE state IN ('deletion_committed','reconcile')")
      .map((b: any) => String(b.id)),
  )

  for (const batch of committedBatches) {
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(batch.run)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(batch.run)
    try {
      const members = db.rows(
        'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
        batch.id,
      ) as GcReclaimRow[]
      const sharedIds: string[] = []
      for (const m of members) {
        if (m.kind !== 'git' || !m.repo_path) continue
        if (existsSync(m.repo_path) && (await gitStateAsync(m.repo_path)) === 'VALID') {
          const sharedId = identity(await commonAsync(m.repo_path))
          if (!m.repo_common || sharedId === m.repo_common) sharedIds.push(sharedId)
        }
      }
      await withMultipleGitAdminLocksAsync(sharedIds, async () => {
        const liveCommitted = db.row('SELECT state FROM gc_batches WHERE id=?', batch.id)
        if (!liveCommitted || liveCommitted.state !== 'deletion_committed') return
        const freshMembers = db.rows(
          'SELECT * FROM gc_reclaims WHERE batch_id=? ORDER BY created',
          batch.id,
        ) as GcReclaimRow[]
        const worktreeLists = new Map<string, WorktreeRecord[]>()
        for (const m of freshMembers) {
          if (m.kind === 'git' && m.repo_path && !worktreeLists.has(m.repo_path)) {
            try {
              worktreeLists.set(m.repo_path, await listWorktreesAsync(m.repo_path))
            } catch {}
          }
        }
        for (const rawRow of freshMembers) {
          const wasReleased = rawRow.state === 'released'
          const lockedGit =
            rawRow.kind === 'git' &&
            Boolean(rawRow.repo_path) &&
            existsSync(rawRow.repo_path!) &&
            (await gitStateAsync(rawRow.repo_path!)) === 'VALID' &&
            sharedIds.includes(identity(await commonAsync(rawRow.repo_path!)))
          let task: Task | undefined
          try {
            task = db.task(rawRow.task)
          } catch {}
          const res = await finalizeCommittedMemberAsync(
            db,
            rawRow,
            task,
            canonicalWtRootRec,
            canonicalCopyRootRec,
            rawRow.repo_path ? worktreeLists.get(rawRow.repo_path) : undefined,
            lockedGit,
            recInvCacheRec,
          )
          if (res.branchDeleted) branchesDeleted++
          if (res.status === 'released') {
            if (!wasReleased) finalized++
          } else {
            conflicts++
          }
        }
        finalizeCommittedBatchState(db, batch.id)
      })
    } finally {
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(batch.run)
    }
    await yieldGc()
  }

  const rows = db.rows(
    "SELECT * FROM gc_reclaims WHERE state IN ('planned','quarantined','verified','deleting','deleted') OR (state='released' AND branch_state='pending') ORDER BY created",
  ) as GcReclaimRow[]
  for (const rawRow of rows) {
    if ((rawRow.batch_id && activeGcBatches.has(rawRow.batch_id)) || activeGcRuns.has(rawRow.run))
      continue
    const row = backfillLegacyReclaimBranch(db, rawRow)
    if (row.state === 'released' && row.branch_state === 'pending') {
      if (row.repo_path && existsSync(row.repo_path) && (await gitStateAsync(row.repo_path)) === 'VALID') {
        const sharedId = identity(await commonAsync(row.repo_path))
        const bRes = await withGitAdminLockAsync(
          sharedId,
          () => finalizePendingReclaimBranchAsync(db, row, false, true),
          30,
        )
        if (bRes.deleted) branchesDeleted++
      }
      continue
    }
    if (row.batch_id && excludedForwardBatchIds.has(row.batch_id)) continue
    const qExists = existsSync(row.quarantine_path)
    const oExists = existsSync(row.orig_path)
    if (
      row.state === 'deleted' ||
      ((row.state === 'deleting' || row.state === 'verified') && !qExists && !oExists)
    ) {
      db.markWorkspaceReleased(row.task)
      removeGitInitialMeta(row.task)
      db.exec("UPDATE gc_reclaims SET state='released',updated=? WHERE id=?", Date.now(), row.id)
      finalized++
      if (row.repo_path && existsSync(row.repo_path) && (await gitStateAsync(row.repo_path)) === 'VALID') {
        const sharedId = identity(await commonAsync(row.repo_path))
        const bRes = await withGitAdminLockAsync(
          sharedId,
          () => finalizePendingReclaimBranchAsync(db, row, false, true),
          30,
        )
        if (bRes.deleted) branchesDeleted++
      }
      continue
    }
    if (row.state === 'verified' && qExists) {
      const res = await safeRestoreQuarantinedWorkspaceAsync(db, row)
      if (res === 'restored') restored++
      else conflicts++
      continue
    }
    if (row.state === 'deleting' && qExists) {
      db.exec(
        "UPDATE gc_reclaims SET state='quarantined',quarantined_at=coalesce(quarantined_at,?),updated=? WHERE id=?",
        Date.now(),
        Date.now(),
        row.id,
      )
      continue
    }
    const liveBatch = row.batch_id
      ? db.row('SELECT state FROM gc_batches WHERE id=?', row.batch_id)?.state
      : undefined
    if (row.state === 'quarantined' && row.quarantined_at != null && liveBatch === 'quarantined') {
      if (!qExists && !oExists) {
        db.exec(
          "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
          'Quarantined workspace disappeared unexpectedly during observation window',
          Date.now(),
          row.id,
        )
        conflicts++
      }
      continue
    }
    if (qExists) {
      const res = await safeRestoreQuarantinedWorkspaceAsync(db, row)
      if (res === 'restored') restored++
      else conflicts++
      continue
    }
    if (!qExists && oExists) {
      if (
        row.kind === 'git' &&
        row.repo_path &&
        row.repo_common &&
        existsSync(row.repo_path) &&
        (await gitStateAsync(row.repo_path)) === 'VALID'
      ) {
        const shared = await commonAsync(row.repo_path)
        if (identity(shared) === row.repo_common) {
          await withGitAdminLockAsync(
            identity(shared),
            async () => {
              let listed = (await listWorktreesAsync(row.repo_path!)).some(
                (e) => e.path === row.orig_path,
              )
              if (
                !listed &&
                canRepairPartialGitWorktreeMove(shared, row.orig_path, row.quarantine_path)
              ) {
                await spawnGitGcAsync(['-C', row.repo_path!, 'worktree', 'repair', row.orig_path])
                listed = (await listWorktreesAsync(row.repo_path!)).some(
                  (e) => e.path === row.orig_path,
                )
              }
              if (listed && identity(row.orig_path) === row.work_identity) {
                db.exec(
                  "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=?",
                  Date.now(),
                  row.id,
                )
                restored++
              } else {
                db.exec(
                  "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
                  'Original Git worktree identity or registration invalid during recovery',
                  Date.now(),
                  row.id,
                )
                conflicts++
              }
            },
            30,
          )
        } else {
          db.exec(
            "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=?",
            Date.now(),
            row.id,
          )
          restored++
        }
      } else {
        db.exec(
          "UPDATE gc_reclaims SET state='restored',detail=NULL,updated=? WHERE id=?",
          Date.now(),
          row.id,
        )
        restored++
      }
      continue
    }
    db.exec(
      "UPDATE gc_reclaims SET state='reconcile',detail=?,updated=? WHERE id=?",
      'Neither original nor quarantined workspace exists after interrupted reclaim',
      Date.now(),
      row.id,
    )
    conflicts++
  }

  const pendingRemoved = await recoverCasPendingAsync(db, Date.now() - 3600 * 1000, false, false)
  return { restored, finalized, branchesDeleted, conflicts, pendingObjectsRemoved: pendingRemoved }
}

// P2-02: True non-blocking, event-loop-yielding async GC with per-repo `withGitAdminLockAsync`!
// Never blocks the scheduler event loop during 2,000+ file physical inventory / Git operations,
// and never waits globally on unrelated repositories' async operations!
export async function runGcAsync(
  db: Store,
  cfg: Config,
  rawOptions: Partial<GcOptions> = {},
): Promise<GcReport> {
  const options = gcOptions.parse(rawOptions)
  const ttlHours = options.ttlHours ?? cfg.gcTtlHours ?? 168
  const ttlMs = ttlHours * 3600 * 1000
  const graceMs = options.quarantineGraceMs ?? DEFAULT_QUARANTINE_GRACE_MS
  const dryRun = options.dryRun
  const now = Date.now()
  const cutoff = now - ttlMs
  const report: GcReport = {
    dryRun,
    ttlHours,
    quarantined: 0,
    worktreesRemoved: 0,
    branchesDeleted: 0,
    copiesRemoved: 0,
    runsCleaned: 0,
    socketsRemoved: 0,
    objectsRemoved: 0,
    skipped: [],
  }
  // R50 P2-14 & R51 P2-08: Share one async off-thread recorded-inventory cache across ALL GC
  // phases (quarantined safety checks, finalization, and new-batch inspections) in this GC run!
  const recInvCache = new Map<string, RecordedInventory>()

  if (!dryRun) {
    try {
      const rec = await recoverGcReclaimsAsync(db, cfg)
      report.branchesDeleted += rec.branchesDeleted
      if (options.pruneObjects) report.objectsRemoved += rec.pendingObjectsRemoved
    } catch {}
  }

  const protectedTasks = new Set<string>()
  const protectedAttempts = new Set<string>()
  const protectedWorktrees = new Set<string>()
  for (const row of db.outstanding()) {
    protectedTasks.add(row.job.task)
    protectedAttempts.add(row.job.attempt)
    if (row.job.hostId) protectedAttempts.add(row.job.hostId)
    if (row.job.resumeFrom) protectedAttempts.add(row.job.resumeFrom)
  }
  addResumeProtectedAttempts(db, cutoff, protectedAttempts)
  addActiveHostProtectedAttempts(db, protectedAttempts)
  const activeNonWorkspaceLeaseHolders = new Set<string>(
    db
      .rows(
        "SELECT DISTINCT holder FROM leases WHERE NOT (k GLOB 'path:*' OR k GLOB 'inode:*' OR k GLOB 'branch:*')",
      )
      .map((r: any) => String(r.holder)),
  )
  const activeAnyLeaseHolders = new Set<string>(
    db.rows('SELECT DISTINCT holder FROM leases').map((r: any) => String(r.holder)),
  )
  const activeIntegrationRuns = new Set<string>()
  for (const row of db.rows(
    "SELECT run, worktree, verify_ref FROM integrations WHERE state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
  )) {
    activeIntegrationRuns.add(row.run)
    if (row.worktree) protectedWorktrees.add(row.worktree)
    if (row.verify_ref) protectedAttempts.add(row.verify_ref)
  }
  for (const row of db.rows("SELECT path FROM integrate_worktrees WHERE state='preserved'")) {
    protectedWorktrees.add(row.path)
  }

  const wtRoot = join(state, 'worktrees')
  const copyRoot = join(state, 'copies')
  const canonicalWtRoot = existsSync(wtRoot) ? realpathSync(wtRoot) : wtRoot
  const canonicalCopyRoot = existsSync(copyRoot) ? realpathSync(copyRoot) : copyRoot

  // Step 1A (Cycle 2): Finalize complete `gc_batches` past `quarantineGraceMs` asynchronously!
  const readyBatches = db.rows(
    "SELECT * FROM gc_batches WHERE state='quarantined' ORDER BY created",
  ) as GcBatchRow[]

  for (const batch of readyBatches) {
    await yieldGc()
    const runId = batch.run
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(runId)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(runId)
    try {
      const preBatch = db.row('SELECT * FROM gc_batches WHERE id=?', batch.id) as
        | GcBatchRow
        | undefined
      if (!preBatch || preBatch.state !== 'quarantined') continue
      const preQRows = db.rows(
        "SELECT * FROM gc_reclaims WHERE batch_id=? AND state='quarantined' AND quarantined_at IS NOT NULL ORDER BY created",
        batch.id,
      ) as GcReclaimRow[]
      const batchSharedIds: string[] = []
      for (const r of preQRows) {
        if (r.kind !== 'git' || !r.repo_path) continue
        if (existsSync(r.repo_path) && (await gitStateAsync(r.repo_path)) === 'VALID') {
          const sharedId = identity(await commonAsync(r.repo_path))
          if (!r.repo_common || sharedId === r.repo_common) batchSharedIds.push(sharedId)
        }
      }

      await withMultipleGitAdminLocksAsync(batchSharedIds, async () => {
        // P1-02: Re-read batch, member, run, task & lease state FRESH inside repo locks!
        const liveBatch = db.row('SELECT * FROM gc_batches WHERE id=?', batch.id) as
          | GcBatchRow
          | undefined
        if (!liveBatch || liveBatch.state !== 'quarantined') return
        const qRows = db.rows(
          "SELECT * FROM gc_reclaims WHERE batch_id=? AND state='quarantined' AND quarantined_at IS NOT NULL ORDER BY created",
          batch.id,
        ) as GcReclaimRow[]
        let expectedTaskIds: string[] = []
        try {
          expectedTaskIds = JSON.parse(liveBatch.expected_tasks)
        } catch {}

        const abortBatchAndRestore = async (reason: string, lockedGit = true) => {
          report.skipped.push(reason)
          if (!dryRun) {
            await abortGcBatchSafelyAsync(db, liveBatch.id, qRows, lockedGit)
          }
        }

        const runRow = db.row('SELECT id, epoch, created FROM runs WHERE id=?', runId)
        const runTasks = runRow ? db.all(runId) : []
        const evFresh = db.row(
          'SELECT coalesce(max(seq), 0) AS seq, max(at) AS at FROM events WHERE run=?',
          runId,
        )
        const currentSeq = Number(evFresh?.seq ?? 0)
        const currentTerminalAt = Number(evFresh?.at ?? runRow?.created ?? now)
        const liveIntNow = db.row(
          "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
          runId,
        )
        const liveOpenAttempt = db.row(
          'SELECT 1 FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=? AND a.closed=0 LIMIT 1',
          runId,
        )
        const freshNonWsHolders = new Set<string>(
          db
            .rows(
              "SELECT DISTINCT holder FROM leases WHERE NOT (k GLOB 'path:*' OR k GLOB 'inode:*' OR k GLOB 'branch:*')",
            )
            .map((r: any) => String(r.holder)),
        )
        const freshAnyHolders = new Set<string>(
          db.rows('SELECT DISTINCT holder FROM leases').map((r: any) => String(r.holder)),
        )

        const batchComplete =
          expectedTaskIds.length > 0 &&
          qRows.length === expectedTaskIds.length &&
          expectedTaskIds.every((tid) => qRows.some((r) => r.task === tid))
        const allTasksSafe =
          runTasks.length > 0 &&
          !liveOpenAttempt &&
          runTasks.every(
            (t) =>
              isTaskSafeForGc(t) &&
              !(t.phase === 'failed' || t.phase === 'blocked'
                ? freshNonWsHolders.has(t.id)
                : freshAnyHolders.has(t.id)),
          )
        const noUnquarantinedLiveWriters = runTasks.every(
          (t) => !t.work?.writer || t.workspaceReleasedAt || expectedTaskIds.includes(t.id),
        )

        if (!runRow || !batchComplete || !noUnquarantinedLiveWriters) {
          await abortBatchAndRestore('GC batch incomplete or run membership changed: ' + runId, true)
          return
        }
        if (
          liveIntNow ||
          runRow.epoch !== liveBatch.run_epoch ||
          currentSeq !== liveBatch.terminal_seq ||
          currentTerminalAt >= cutoff ||
          !allTasksSafe
        ) {
          await abortBatchAndRestore(
            'Run activity, epoch, phase, or TTL changed during quarantine observation: ' + runId,
            true,
          )
          return
        }
        if (!qRows.every((r) => now - (r.quarantined_at ?? now) >= graceMs)) {
          for (const r of qRows) {
            if (now - (r.quarantined_at ?? now) < graceMs) {
              report.skipped.push('quarantined workspace in observation grace period: ' + r.task)
            }
          }
          return
        }

        const worktreeLists = new Map<string, WorktreeRecord[]>()
        for (const r of qRows) {
          if (r.kind === 'git' && r.repo_path && !worktreeLists.has(r.repo_path)) {
            try {
              worktreeLists.set(r.repo_path, await listWorktreesAsync(r.repo_path))
            } catch {}
          }
        }
        let anyOpenHandle = false
        let anyModified = false
        const reasons: string[] = []
        for (const r of qRows) {
          const task = runTasks.find((t) => t.id === r.task)
          if (!task) {
            anyModified = true
            reasons.push('quarantined task missing: ' + r.task)
            continue
          }
          const checkRes = await checkQuarantinedRowSafetyAsync(
            r,
            task,
            canonicalWtRoot,
            canonicalCopyRoot,
            r.repo_path ? worktreeLists.get(r.repo_path) : undefined,
            recInvCache,
          )
          if (!checkRes.ok) {
            if (checkRes.kind === 'open-handle') anyOpenHandle = true
            else anyModified = true
            reasons.push(checkRes.reason)
          }
        }
        if (anyOpenHandle) {
          for (const msg of reasons) report.skipped.push(msg)
          return
        }
        if (anyModified) {
          for (const msg of reasons) report.skipped.push(msg)
          if (!dryRun) await abortGcBatchSafelyAsync(db, liveBatch.id, qRows, true)
          return
        }
        if (dryRun) {
          for (const r of qRows) {
            if (r.kind === 'git') report.worktreesRemoved++
            else report.copiesRemoved++
            if (r.branch_state === 'pending') {
              // R48 P2-14: Keep dry-run branch probes nonblocking inside `runGcAsync()`!
              const bDry = await finalizePendingReclaimBranchAsync(db, r, true, r.kind === 'git')
              if (bDry.deleted) report.branchesDeleted++
              else if (bDry.skippedReason) report.skipped.push(bDry.skippedReason)
            }
          }
          return
        }

        // P1-01 & P1-02: Conditional atomic `quarantined -> all_verified` transition.
        const entered = enterBatchAllVerifiedAtomically(db, liveBatch, expectedTaskIds, qRows, cutoff)
        if (!entered.ok) {
          await abortBatchAndRestore(entered.reason, true)
          return
        }

        let postAnyOpen = false
        let postAnyMod = false
        const postReasons: string[] = []
        for (const r of qRows) {
          const task = entered.tasks.find((t) => t.id === r.task)!
          const freshList =
            r.kind === 'git' && r.repo_path
              ? await listWorktreesAsync(r.repo_path).catch(() => undefined)
              : undefined
          const finalCheck = await checkQuarantinedRowSafetyAsync(
            r,
            task,
            canonicalWtRoot,
            canonicalCopyRoot,
            freshList,
            recInvCache,
          )
          if (!finalCheck.ok) {
            if (finalCheck.kind === 'open-handle') postAnyOpen = true
            else postAnyMod = true
            postReasons.push(finalCheck.reason)
          }
        }
        if (postAnyOpen || postAnyMod) {
          for (const msg of postReasons) report.skipped.push(msg)
          if (postAnyMod) {
            await abortGcBatchSafelyAsync(db, liveBatch.id, qRows, true)
          } else {
            const revTs = Date.now()
            db.tx(() => {
              const bRev = db.exec(
                "UPDATE gc_batches SET state='quarantined',updated=? WHERE id=? AND state='all_verified'",
                revTs,
                liveBatch.id,
              )
              if (bRev.changes === 1) {
                for (const r of qRows) {
                  db.exec(
                    "UPDATE gc_reclaims SET state='quarantined',updated=? WHERE id=? AND state='deleting'",
                    revTs,
                    r.id,
                  )
                  r.state = 'quarantined'
                }
              }
            })
          }
          return
        }

        // P1-01: Conditional atomic `all_verified -> deletion_committed` commit AFTER all async
        // safety checks complete — rejects and restores if run epoch/events/tasks/integrations changed!
        const committed = commitBatchDeletionAtomically(
          db,
          liveBatch,
          expectedTaskIds,
          qRows,
          cutoff,
        )
        if (!committed.ok) {
          await abortBatchAndRestore(committed.reason, true)
          return
        }

        for (const r of qRows) {
          const task = committed.tasks.find((t) => t.id === r.task)
          const freshList =
            r.kind === 'git' && r.repo_path
              ? await listWorktreesAsync(r.repo_path).catch(() => undefined)
              : undefined
          const fin = await finalizeCommittedMemberAsync(
            db,
            r,
            task,
            canonicalWtRoot,
            canonicalCopyRoot,
            freshList,
            r.kind === 'git',
            recInvCache,
          )
          if (fin.status === 'released') {
            if (r.kind === 'git') report.worktreesRemoved++
            else report.copiesRemoved++
            if (fin.branchDeleted) report.branchesDeleted++
            else if (fin.reason) report.skipped.push(fin.reason)
          } else if (fin.reason) {
            report.skipped.push(fin.reason)
          }
        }
        finalizeCommittedBatchState(db, liveBatch.id)
      })
    } finally {
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(runId)
    }
  }

  // Step 1B (Cycle 1): Quarantine newly expired runs & clean fully-released run artifacts asynchronously!
  const activeReclaimTasks = new Set<string>(
    db
      .rows(
        "SELECT DISTINCT task FROM gc_reclaims WHERE state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile')",
      )
      .map((r: any) => String(r.task)),
  )
  const runs = db.rows('SELECT id, epoch, created FROM runs') as {
    id: string
    epoch: number
    created: number
  }[]
  for (const run of runs) {
    await yieldGc()
    const runId = run.id
    if (activeGcRuns.has(runId)) continue
    activeGcRuns.add(runId)
    try {
      const tasks = db.all(runId)
      const evSummary = db.row(
        'SELECT max(at) AS at, coalesce(max(seq), 0) AS seq FROM events WHERE run=?',
        runId,
      )
      const terminalAt = evSummary?.at ?? run.created
      const terminalSeq = evSummary?.seq ?? 0
      const pastTtl = terminalAt < cutoff
      const allSafeTerminal =
        tasks.length > 0 &&
        tasks.every(
          (t) =>
            isTaskSafeForGc(t) &&
            !protectedTasks.has(t.id) &&
            !activeReclaimTasks.has(t.id) &&
            !(t.phase === 'failed' || t.phase === 'blocked'
              ? activeNonWorkspaceLeaseHolders.has(t.id)
              : activeAnyLeaseHolders.has(t.id)),
        )
      const eligibleRun = !activeIntegrationRuns.has(runId) && allSafeTerminal && pastTtl

      const protectWholeRun = () => {
        for (const t of tasks) {
          protectedTasks.add(t.id)
          if (t.work?.path) protectedWorktrees.add(t.work.path)
          if (t.ref) protectedAttempts.add(t.ref)
        }
        for (const a of db.rows(
          'SELECT a.id FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=?',
          runId,
        ))
          protectedAttempts.add(a.id)
        for (const art of db.rows('SELECT id FROM integration_artifacts WHERE run=?', runId))
          protectedAttempts.add(art.id)
      }

      if (!eligibleRun) {
        protectWholeRun()
        continue
      }

      const runSharedIds: string[] = []
      for (const t of tasks) {
        if (t.work?.kind !== 'git') continue
        const repoPath = cfg.repos[t.spec.repo]?.path
        if (repoPath && existsSync(repoPath) && (await gitStateAsync(repoPath)) === 'VALID') {
          const sharedId = identity(await commonAsync(repoPath))
          if (sharedId === t.work.common) runSharedIds.push(sharedId)
        }
      }

      await withMultipleGitAdminLocksAsync(runSharedIds, async () => {
        // P1-02: Re-check active batch/reclaim state inside repo locks!
        const existingBatch = db.row(
          "SELECT 1 FROM gc_batches WHERE run=? AND state IN ('quarantining','quarantined','all_verified','deletion_committed','restoring','reconcile') LIMIT 1",
          runId,
        )
        if (existingBatch) return
        const worktreeLists = new Map<string, WorktreeRecord[]>()
      for (const t of tasks) {
        if (t.work?.kind !== 'git') continue
        const repoPath = cfg.repos[t.spec.repo]?.path
        if (repoPath && !worktreeLists.has(repoPath) && existsSync(repoPath)) {
          try {
            worktreeLists.set(repoPath, await listWorktreesAsync(repoPath))
          } catch {}
        }
      }

      let preserveRun = false
      const inspections = new Map<
        string,
        { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }
      >()
      for (const t of tasks) {
        let res: { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }
        if (!t.work || !t.work.writer) {
          res = { state: t.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
        } else if (t.work.kind === 'git') {
          const repoPath = cfg.repos[t.spec.repo]?.path
          res = await inspectGitWorktreeAsync(
            t,
            canonicalWtRoot,
            repoPath,
            repoPath ? worktreeLists.get(repoPath) : undefined,
            undefined,
            recInvCache,
          )
        } else if (t.work.kind === 'copy') {
          res = await inspectCopyWorktreeAsync(t, canonicalCopyRoot, undefined, recInvCache)
        } else {
          res = { state: 'no-workspace' }
        }
        inspections.set(t.id, res)
        if (res.state === 'modified' || res.state === 'identity-mismatch') {
          preserveRun = true
          if (res.reason) report.skipped.push(res.reason)
        }
      }

      if (preserveRun) {
        protectWholeRun()
        return
      }

      let anyQuarantinedOrPending = false
      const removableTasks = tasks.filter((t) => inspections.get(t.id)?.state === 'removable')
      if (removableTasks.length > 0) {
        if (!dryRun) {
          // Re-validate run state right before creating the quarantine batch (since async
          // inspection yielded the event loop above!).
          const freshRunC1 = db.row('SELECT id, epoch FROM runs WHERE id=?', runId)
          const freshSeqC1 =
            db.row('SELECT coalesce(max(seq), 0) AS seq FROM events WHERE run=?', runId)?.seq ?? 0
          const freshTasksC1 = freshRunC1 ? db.all(runId) : []
          const liveIntC1 = db.row(
            "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
            runId,
          )
          if (
            !freshRunC1 ||
            liveIntC1 ||
            freshRunC1.epoch !== run.epoch ||
            freshSeqC1 !== terminalSeq ||
            !freshTasksC1.every((t) => isTaskSafeForGc(t))
          ) {
            protectWholeRun()
            report.skipped.push('Run activity changed during async GC inspection: ' + runId)
            return
          }
        }
        anyQuarantinedOrPending = true
        if (dryRun) {
          report.quarantined += removableTasks.length
        } else {
          // P1-01, P1-02 & F7: Atomically re-verify run/batch eligibility and create `quarantining` batch!
          const expectedIds = removableTasks.map((t) => t.id).sort()
          const batchId = createQuarantineBatchAtomically(
            db,
            runId,
            run.epoch,
            terminalSeq,
            expectedIds,
            cutoff,
            now,
          )
          if (!batchId) {
            protectWholeRun()
            report.skipped.push('Run activity or batch state changed before quarantine: ' + runId)
            return
          }
          activeGcBatches.add(batchId)
          try {
            const runQuarantined: GcReclaimRow[] = []
          let batchFailed = false
          for (const task of removableTasks) {
            if (task.work?.kind === 'git') {
              const repoPath = cfg.repos[task.spec.repo]?.path!
              const wtPath = task.work.path
              const wtBase = task.work.base
              const wtCommon = task.work.common
              const wtBranch = task.work.branch
              const wtIdentity = task.work.identity
              const canDeleteBranch = Boolean(
                wtBranch?.startsWith('omen/') && !wtBranch.startsWith('omen/run-'),
              )
              const reclaimId = id()
              const quarantinePath = join(canonicalWtRoot, '.gc-quarantine-' + reclaimId)
              const recInv = await readRecordedGcInventoryAsync(task.ref, recInvCache)
              const ts = Date.now()
              const rowObj: GcReclaimRow = {
                id: reclaimId,
                batch_id: batchId,
                task: task.id,
                run: runId,
                kind: 'git',
                repo_path: repoPath,
                repo_common: wtCommon,
                branch: canDeleteBranch ? wtBranch : null,
                branch_base: canDeleteBranch ? wtBase : null,
                branch_state: canDeleteBranch ? 'pending' : 'none',
                orig_path: wtPath,
                quarantine_path: quarantinePath,
                work_identity: wtIdentity,
                expected_digest: task.expected ?? null,
                expected_inventory: recInv.state === 'ready' ? recInv.digest : null,
                quarantine_digest: null,
                quarantine_inventory: null,
                quarantined_at: null,
                state: 'planned',
                detail: null,
              }
              db.exec(
                "INSERT INTO gc_reclaims(id,batch_id,task,run,kind,repo_path,repo_common,branch,branch_base,branch_state,orig_path,quarantine_path,work_identity,expected_digest,expected_inventory,state,created,updated) VALUES(?,?,?,?,'git',?,?,?,?,?,?,?,?,?,?,'planned',?,?)",
                reclaimId,
                batchId,
                task.id,
                runId,
                repoPath,
                wtCommon,
                rowObj.branch,
                rowObj.branch_base,
                rowObj.branch_state,
                wtPath,
                quarantinePath,
                wtIdentity,
                rowObj.expected_digest,
                rowObj.expected_inventory,
                ts,
                ts,
              )
              const mv = await spawnGitGcAsync([
                '-C',
                repoPath,
                'worktree',
                'move',
                wtPath,
                quarantinePath,
              ])
              if (mv.status !== 0 || mv.signal !== null) {
                if (existsSync(quarantinePath))
                  await safeRestoreQuarantinedWorkspaceAsync(db, rowObj, true)
                else
                  db.exec(
                    "UPDATE gc_reclaims SET state='restored',updated=? WHERE id=?",
                    Date.now(),
                    reclaimId,
                  )
                report.skipped.push('git worktree quarantine move failed: ' + task.id)
                batchFailed = true
                break
              }
              const qList = await listWorktreesAsync(repoPath)
              const recheck = await inspectGitWorktreeAsync(
                task,
                canonicalWtRoot,
                repoPath,
                qList,
                quarantinePath,
                recInvCache,
              )
              if (recheck.state !== 'removable') {
                await safeRestoreQuarantinedWorkspaceAsync(db, rowObj, true)
                if (recheck.reason) report.skipped.push(recheck.reason)
                batchFailed = true
                break
              }
              const qAt = Date.now()
              const qUpd = db.exec(
                "UPDATE gc_reclaims SET state='quarantined',quarantine_digest=?,quarantine_inventory=?,quarantined_at=?,updated=? WHERE id=? AND state='planned'",
                recheck.codeDigest ?? null,
                recheck.invDigest ?? null,
                qAt,
                qAt,
                reclaimId,
              )
              if (qUpd.changes !== 1) {
                batchFailed = true
                break
              }
              rowObj.state = 'quarantined'
              rowObj.quarantined_at = qAt
              runQuarantined.push(rowObj)
            } else if (task.work?.kind === 'copy') {
              const copyDir = join(canonicalCopyRoot, task.id)
              const reclaimId = id()
              const quarantineDir = join(canonicalCopyRoot, '.gc-quarantine-' + reclaimId)
              const recInv = await readRecordedGcInventoryAsync(task.ref, recInvCache)
              const ts = Date.now()
              const rowObj: GcReclaimRow = {
                id: reclaimId,
                batch_id: batchId,
                task: task.id,
                run: runId,
                kind: 'copy',
                repo_path: null,
                repo_common: null,
                branch: null,
                branch_base: null,
                branch_state: 'none',
                orig_path: copyDir,
                quarantine_path: quarantineDir,
                work_identity: task.work.identity,
                expected_digest: task.expected ?? null,
                expected_inventory: recInv.state === 'ready' ? recInv.digest : null,
                quarantine_digest: null,
                quarantine_inventory: null,
                quarantined_at: null,
                state: 'planned',
                detail: null,
              }
              db.exec(
                "INSERT INTO gc_reclaims(id,batch_id,task,run,kind,orig_path,quarantine_path,work_identity,expected_digest,expected_inventory,state,created,updated) VALUES(?,?,?,?,'copy',?,?,?,?,?,'planned',?,?)",
                reclaimId,
                batchId,
                task.id,
                runId,
                copyDir,
                quarantineDir,
                task.work.identity,
                rowObj.expected_digest,
                rowObj.expected_inventory,
                ts,
                ts,
              )
              try {
                renameSync(copyDir, quarantineDir)
              } catch {
                db.exec(
                  "UPDATE gc_reclaims SET state='restored',updated=? WHERE id=? AND state='planned'",
                  Date.now(),
                  reclaimId,
                )
                report.skipped.push('copy quarantine move failed: ' + task.id)
                batchFailed = true
                break
              }
              const recheck = await inspectCopyWorktreeAsync(
                task,
                canonicalCopyRoot,
                quarantineDir,
                recInvCache,
              )
              if (recheck.state !== 'removable') {
                await safeRestoreQuarantinedWorkspaceAsync(db, rowObj, false)
                if (recheck.reason) report.skipped.push(recheck.reason)
                batchFailed = true
                break
              }
              const qAt = Date.now()
              const qUpd = db.exec(
                "UPDATE gc_reclaims SET state='quarantined',quarantine_digest=?,quarantine_inventory=?,quarantined_at=?,updated=? WHERE id=? AND state='planned'",
                recheck.codeDigest ?? null,
                recheck.invDigest ?? null,
                qAt,
                qAt,
                reclaimId,
              )
              if (qUpd.changes !== 1) {
                batchFailed = true
                break
              }
              rowObj.state = 'quarantined'
              rowObj.quarantined_at = qAt
              runQuarantined.push(rowObj)
            }
          }
          if (batchFailed) {
            await abortGcBatchSafelyAsync(db, batchId, runQuarantined, true)
          } else {
            const bFin = db.exec(
              "UPDATE gc_batches SET state='quarantined',updated=? WHERE id=? AND state='quarantining'",
              Date.now(),
              batchId,
            )
            if (bFin.changes === 1) {
              report.quarantined += runQuarantined.length
            } else {
              await abortGcBatchSafelyAsync(db, batchId, runQuarantined, true)
            }
          }
          } finally {
            activeGcBatches.delete(batchId)
          }
        }
      }

      if (!anyQuarantinedOrPending) {
        const allReleasedOrNone = tasks.every((t) => {
          const st = inspections.get(t.id)?.state
          return st === 'already-released' || st === 'no-workspace'
        })
        if (allReleasedOrNone) {
          // F2: Re-verify run epoch/seq/open-attempts/closed-attempt atomically BEFORE deleting EACH dir!
          let artifactCleanupAborted = false
          for (const task of tasks) {
            if (artifactCleanupAborted) break
            const attRows = db.rows('SELECT id FROM attempts WHERE task=?', task.id) as { id: string }[]
            for (const a of attRows) {
              if (protectedAttempts.has(a.id)) continue
              const attemptDir = dir(a.id)
              if (!existsSync(attemptDir)) continue
              if (
                !verifyRunSafeForArtifactCleanupTx(
                  db,
                  runId,
                  run.epoch,
                  terminalSeq,
                  cutoff,
                  a.id,
                  !dryRun,
                )
              ) {
                artifactCleanupAborted = true
                report.skipped.push('Run activity changed during artifact cleanup: ' + runId)
                break
              }
              report.runsCleaned++
              if (!dryRun) {
                await rm(attemptDir, { recursive: true, force: true })
              }
            }
          }
          if (!artifactCleanupAborted) {
            for (const art of db.rows('SELECT id FROM integration_artifacts WHERE run=?', runId)) {
              if (protectedAttempts.has(art.id)) continue
              const artDir = dir(art.id)
              if (!existsSync(artDir)) continue
              if (!verifyRunSafeForArtifactCleanupTx(db, runId, run.epoch, terminalSeq, cutoff)) {
                report.skipped.push('Run activity changed during integration artifact cleanup: ' + runId)
                break
              }
              report.runsCleaned++
              if (!dryRun) await rm(artDir, { recursive: true, force: true })
            }
          }
        }

        const trackedRefs = db.rows(
          "SELECT * FROM ref_ownership WHERE run=? AND state IN ('owned','external')",
          runId,
        ) as {
          repo_common: string
          ref_name: string
          run: string
          repo_key: string
          repo_path: string
          owned_oid: string
          publication_id: string
          state: string
        }[]
        const handledInternalRefs = new Set<string>()
        for (const row of trackedRefs) {
          if (row.ref_name.startsWith('refs/omen/')) handledInternalRefs.add(row.ref_name)
          const repoPath = row.repo_path
          if (
            !repoPath ||
            !existsSync(repoPath) ||
            (await gitStateAsync(repoPath)) !== 'VALID'
          ) {
            if (row.state === 'owned')
              report.skipped.push('owned ref repo unavailable: ' + row.ref_name)
            continue
          }
          const sharedId = identity(await commonAsync(repoPath))
          if (sharedId !== row.repo_common) {
            if (row.state === 'owned')
              report.skipped.push('owned ref repo unavailable: ' + row.ref_name)
            continue
          }
          const runRefCleanup = async () => {
            const probe = await refOidAsync(repoPath, row.ref_name)
            if (probe.state === 'error') {
              report.skipped.push(
                'owned ref probe failed (' + probe.reason + '): ' + row.ref_name,
              )
              return
            }
            if (probe.state === 'absent') {
              if (!dryRun) {
                db.exec(
                  "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                  Date.now(),
                  row.repo_common,
                  row.ref_name,
                )
              }
              return
            }
            const tip = probe.oid
            if (row.ref_name.startsWith('refs/heads/omen/run-')) {
              report.skipped.push(
                'integration branch preserved for explicit user cleanup: ' + row.ref_name.slice(11),
              )
              return
            }
            if (row.state !== 'owned') return
            if (tip !== row.owned_oid) {
              report.skipped.push(
                'branch diverged from base: ' + row.ref_name.replace(/^refs\/heads\//, ''),
              )
              if (!dryRun) {
                db.exec(
                  "UPDATE ref_ownership SET state='external',updated=? WHERE repo_common=? AND ref_name=?",
                  Date.now(),
                  row.repo_common,
                  row.ref_name,
                )
              }
              return
            }
            if (row.ref_name.startsWith('refs/omen/')) {
              if (!dryRun) {
                try {
                  // R48 P1-07: Use `--no-deref` so a symbolic internal ref can NEVER delete a user branch!
                  const delR = await spawnGitGcAsync([
                    '-C',
                    repoPath,
                    '-c',
                    'core.hooksPath=/dev/null',
                    '-c',
                    'core.fsmonitor=false',
                    'update-ref',
                    '--no-deref',
                    '-d',
                    row.ref_name,
                    tip,
                  ])
                  if (delR.status === 0 && delR.signal === null) {
                    db.exec(
                      "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                      Date.now(),
                      row.repo_common,
                      row.ref_name,
                    )
                  }
                } catch {}
              }
            } else if (row.ref_name.startsWith('refs/heads/omen/')) {
              const shortBranch = row.ref_name.slice(11)
              if (dryRun) {
                const checked = (await listWorktreesAsync(repoPath)).some(
                  (w) => w.branch === row.ref_name,
                )
                if (checked) report.skipped.push('branch checked out: ' + shortBranch)
                else report.branchesDeleted++
              } else {
                const del = await deleteBranchRefAtomicAsync(repoPath, row.ref_name, tip)
                if (del.ok) {
                  report.branchesDeleted++
                  db.exec(
                    "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                    Date.now(),
                    row.repo_common,
                    row.ref_name,
                  )
                } else if (del.checkedOut) {
                  report.skipped.push('branch checked out: ' + shortBranch)
                } else {
                  report.skipped.push('branch delete skipped: ' + shortBranch)
                }
              }
            }
          }
          if (runSharedIds.includes(sharedId)) await runRefCleanup()
          else await withGitAdminLockAsync(sharedId, runRefCleanup, 30)
        }
        const internalRef = 'refs/omen/runs/' + runId
        if (!handledInternalRefs.has(internalRef)) {
          const intRow = db.row(
            'SELECT repo_path, repo_common, internal_commit_oid, commit_oid FROM integrations WHERE run=? AND repo_path IS NOT NULL ORDER BY updated DESC LIMIT 1',
            runId,
          )
          const expectedOid = intRow?.internal_commit_oid ?? intRow?.commit_oid
          if (
            intRow?.repo_path &&
            expectedOid &&
            existsSync(intRow.repo_path) &&
            (await gitStateAsync(intRow.repo_path)) === 'VALID'
          ) {
            const sharedId = identity(await commonAsync(intRow.repo_path))
            if (!intRow.repo_common || sharedId === intRow.repo_common) {
              const delInt = async () => {
                const probe = await refOidAsync(intRow.repo_path, internalRef)
                if (probe.state === 'present' && probe.oid === expectedOid && !dryRun) {
                  try {
                    await spawnGitGcAsync([
                      '-C',
                      intRow.repo_path,
                      '-c',
                      'core.hooksPath=/dev/null',
                      '-c',
                      'core.fsmonitor=false',
                      'update-ref',
                      '--no-deref',
                      '-d',
                      internalRef,
                      probe.oid,
                    ])
                  } catch {}
                }
              }
              if (runSharedIds.includes(sharedId)) await delInt()
              else await withGitAdminLockAsync(sharedId, delInt, 30)
            }
          }
        }
      }
      })
    } finally {
      activeGcRuns.delete(runId)
    }
  }

  // Step 2A: Sweep orphaned legacy `integrate-*` directories older than 1h asynchronously!
  if (existsSync(canonicalWtRoot)) {
    for (const entry of readdirSync(canonicalWtRoot)) {
      if (!entry.startsWith('integrate-')) continue
      await yieldGc()
      const full = join(canonicalWtRoot, entry)
      if (protectedWorktrees.has(full)) continue
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isDirectory()) {
        if (st?.isSymbolicLink()) {
          report.skipped.push('orphaned integrate entry is a symlink (refused): ' + entry)
        }
        continue
      }
      if (st.mtimeMs >= now - 3600 * 1000) continue
      let realFull: string
      try {
        realFull = realpathSync(full)
      } catch {
        continue
      }
      if (
        realFull !== full ||
        dirname(realFull) !== canonicalWtRoot ||
        !basename(realFull).startsWith('integrate-')
      ) {
        report.skipped.push('orphaned integrate entry escapes worktree root (refused): ' + entry)
        continue
      }
      const wtRow = db.row('SELECT * FROM integrate_worktrees WHERE path=?', realFull) as
        | {
            path: string
            repo_path: string
            repo_common: string
            expected_commit: string
            worktree_identity: string | null
            state: string
          }
        | undefined
      if (!wtRow || wtRow.state !== 'active' || !wtRow.expected_commit) {
        report.skipped.push('orphaned integrate worktree unowned or preserved: ' + entry)
        continue
      }
      if (!existsSync(join(realFull, '.git'))) {
        try {
          if (readdirSync(realFull).length === 0) {
            report.worktreesRemoved++
            if (!dryRun) {
              rmdirSync(realFull)
              db.exec(
                "UPDATE integrate_worktrees SET state='removed',updated=? WHERE path=?",
                Date.now(),
                realFull,
              )
            }
          }
        } catch {}
        continue
      }
      try {
        if (
          !existsSync(wtRow.repo_path) ||
          (await gitStateAsync(wtRow.repo_path)) !== 'VALID' ||
          identity(await commonAsync(wtRow.repo_path)) !== wtRow.repo_common
        ) {
          report.skipped.push('orphaned integrate worktree origin unavailable: ' + entry)
          continue
        }
        if (dryRun) {
          const wtEntry = (await listWorktreesAsync(wtRow.repo_path)).find((w) => w.path === realFull)
          const idxOk = (await hasSpecialGitIndexFlagsAsync(realFull)).ok
          const dirty = await spawnGitGcAsync([
            '-C',
            realFull,
            'status',
            '--porcelain',
            '--ignored=matching',
            '--untracked-files=all',
            '-z',
          ])
          if (
            !wtEntry ||
            wtEntry.locked ||
            wtEntry.branch ||
            wtEntry.head !== wtRow.expected_commit ||
            (wtRow.worktree_identity && identity(realFull) !== wtRow.worktree_identity) ||
            !idxOk ||
            dirty.status !== 0 ||
            dirty.signal !== null ||
            dirty.stdout.length > 0
          ) {
            report.skipped.push('orphaned integrate worktree locked or modified: ' + entry)
          } else {
            report.worktreesRemoved++
          }
        } else {
          const removed = await safeRemoveIntegrateWorktreeAsync(
            wtRow.repo_path,
            wtRow.repo_common,
            realFull,
            {
              expectedCommit: wtRow.expected_commit,
              expectedIdentity: wtRow.worktree_identity ?? undefined,
              allowLiveVerifierArtifacts: false,
            },
          )
          if (removed) {
            report.worktreesRemoved++
            db.exec(
              "UPDATE integrate_worktrees SET state='removed',updated=? WHERE path=?",
              Date.now(),
              realFull,
            )
          } else {
            db.exec(
              "UPDATE integrate_worktrees SET state='preserved',updated=? WHERE path=?",
              Date.now(),
              realFull,
            )
            report.skipped.push('orphaned integrate worktree locked or modified: ' + entry)
          }
        }
      } catch {
        report.skipped.push('orphaned integrate worktree inspection failed: ' + entry)
      }
    }
  }

  // Step 2B (P0-03, P1-02, P1-04 & P2-02): Sweep orphaned persisted `integration_resources` (`stage-*`, `rstage-*`, `idx-*`, `vexec-*`, `vidx-*`, plus interrupted `claiming`/`claimed`/`inspection_pending` claims)!
  const orphanResources = db.rows(
    `SELECT r.* FROM integration_resources r
     LEFT JOIN integrations i ON r.integration_id = i.id
     WHERE r.cleanup_state IN ('planned','active','claiming','claimed','inspection_pending') AND (i.id IS NULL OR i.state IN ('published','conflict','failed'))
     ORDER BY CASE WHEN r.resource_kind='verify_exec_dir' THEN 0 ELSE 1 END`,
  ) as IntegrationResourceRow[]
  for (const resRow of orphanResources) {
    await yieldGc()
    if (dryRun) {
      if (existsSync(resRow.path) || Boolean(resRow.claim_path && existsSync(resRow.claim_path)))
        report.skipped.push('dryRun orphan resource: ' + basename(resRow.claim_path || resRow.path))
      continue
    }
    const ok = await removePersistedIntegrationResourceAsync(db, resRow)
    if (ok) {
      const remPending =
        db.row(
          "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state != 'removed'",
          resRow.integration_id,
        )?.n ?? 0
      const remWt =
        db.row(
          "SELECT count(*) AS n FROM integrate_worktrees WHERE integration_id=? AND state != 'removed'",
          resRow.integration_id,
        )?.n ?? 0
      if (remPending === 0 && remWt === 0) {
        db.exec(
          "UPDATE integrations SET cleanup_state='removed',updated=? WHERE id=? AND cleanup_state='active'",
          Date.now(),
          resRow.integration_id,
        )
      }
    } else {
      db.exec(
        "UPDATE integrations SET cleanup_state='preserved',updated=? WHERE id=? AND cleanup_state IN ('none','active')",
        Date.now(),
        resRow.integration_id,
      )
    }
  }

  // Step 2C: Sweep TTL-expired orphaned frozen verification dirs (`state/tmp/vfy-*`, `state/tmp/vfyidx-*`)
  // left behind by SIGKILL during `verifyResult()`, ONLY when zero open handles exist under them
  // and not actively owned in-process or tracked as an `integration_resources.claim_path`!
  const tmpSweepRootAsync = join(state, 'tmp')
  if (existsSync(tmpSweepRootAsync)) {
    let canonicalTmp: string | null = null
    try {
      canonicalTmp = realpathSync(tmpSweepRootAsync)
    } catch {}
    if (canonicalTmp) {
      let nTmp = 0
      for (const entry of readdirSync(canonicalTmp)) {
        if (++nTmp % 32 === 0) await yieldGc()
        if (!FROZEN_VERIFY_DIR_RE.test(entry)) continue
        const full = join(canonicalTmp, entry)
        if (activeFrozenVerifyDirs.has(full)) continue
        if (
          entry.startsWith('.rm-') &&
          db.row('SELECT 1 FROM integration_resources WHERE claim_path=? LIMIT 1', full)
        )
          continue
        const st = lstatSync(full, { throwIfNoEntry: false })
        if (!st || st.isSymbolicLink() || !st.isDirectory() || st.mtimeMs >= cutoff) continue
        if (entry.startsWith('.rm-') && graceMs > 0 && Date.now() - st.ctimeMs < graceMs) continue
        const handles = await checkOpenHandlesUnderAsync(full)
        if (!handles.ok || handles.handles.length > 0) continue
        if (activeFrozenVerifyDirs.has(full)) continue
        if (
          entry.startsWith('.rm-') &&
          db.row('SELECT 1 FROM integration_resources WHERE claim_path=? LIMIT 1', full)
        )
          continue
        if (dryRun) {
          report.skipped.push('dryRun orphan frozen verify dir: ' + entry)
          continue
        }
        const expectedId = identity(full)
        const claim = join(canonicalTmp, '.rm-' + randomUUID())
        try {
          renameSync(full, claim)
          const cSt = lstatSync(claim, { throwIfNoEntry: false })
          const postHandles = await checkOpenHandlesUnderAsync(claim)
          if (
            cSt &&
            !cSt.isSymbolicLink() &&
            cSt.isDirectory() &&
            identity(claim) === expectedId &&
            postHandles.ok &&
            postHandles.handles.length === 0 &&
            !activeFrozenVerifyDirs.has(full)
          ) {
            await rm(claim, { recursive: true, force: true })
          } else if (cSt && !existsSync(full)) {
            renameSync(claim, full)
          }
        } catch {}
      }
    }
  }

  // Step 2D: Sweep unreferenced, expired frozen reader views (`state/reader-views/rv-*`).
  await sweepReaderViewsAsync(db, cutoff, graceMs, dryRun, report)

  // Step 3 (P1-03 & F9): Sweep dead host/egress Unix sockets (`h-<id>.sock`, `e-<id>.sock`) using
  // FRESH per-socket SQLite + fresh per-candidate `/proc/net/unix` checks with ZERO async yields before `unlinkSync`!
  let sockN = 0
  for (const sDir of new Set([state, socketDir])) {
    if (!existsSync(sDir)) continue
    for (const entry of readdirSync(sDir)) {
      if (++sockN % 32 === 0) await yieldGc()
      const m = /^[he]-([0-9a-f-]{36})\.sock$/.exec(entry)
      if (!m) continue
      if (await trySweepDeadSocketAsync(db, sDir, entry, m[1], Date.now(), cutoff, graceMs, dryRun)) {
        report.socketsRemoved++
      }
    }
  }

  // Step 4 (P1-04): Two-phase persistent CAS object sweep (`cas_objects` + `cas_refs`).
  if (options.pruneObjects) {
    await pruneCasObjectsAsync(db, cutoff, dryRun, report)
  }

  return report
}

export function runGc(
  db: Store,
  cfg: Config,
  rawOptions: Partial<GcOptions> = {},
): GcReport {
  const options = gcOptions.parse(rawOptions)
  const ttlHours = options.ttlHours ?? cfg.gcTtlHours ?? 168
  const ttlMs = ttlHours * 3600 * 1000
  const graceMs = options.quarantineGraceMs ?? DEFAULT_QUARANTINE_GRACE_MS
  const dryRun = options.dryRun
  const now = Date.now()
  const cutoff = now - ttlMs
  const report: GcReport = {
    dryRun,
    ttlHours,
    quarantined: 0,
    worktreesRemoved: 0,
    branchesDeleted: 0,
    copiesRemoved: 0,
    runsCleaned: 0,
    socketsRemoved: 0,
    objectsRemoved: 0,
    skipped: [],
  }

  // Step 0: Recover interrupted reclaims, incomplete batches, legacy v9 `verified` rows, and pending branches.
  if (!dryRun) {
    try {
      const rec = recoverGcReclaims(db, cfg)
      report.branchesDeleted += rec.branchesDeleted
      if (options.pruneObjects) report.objectsRemoved += rec.pendingObjectsRemoved
    } catch {}
  }

  const protectedTasks = new Set<string>()
  const protectedAttempts = new Set<string>()
  const protectedWorktrees = new Set<string>()
  for (const row of db.outstanding()) {
    protectedTasks.add(row.job.task)
    protectedAttempts.add(row.job.attempt)
    if (row.job.hostId) protectedAttempts.add(row.job.hostId)
    if (row.job.resumeFrom) protectedAttempts.add(row.job.resumeFrom)
  }
  addResumeProtectedAttempts(db, cutoff, protectedAttempts)
  addActiveHostProtectedAttempts(db, protectedAttempts)
  const activeNonWorkspaceLeaseHolders = new Set<string>(
    db
      .rows(
        "SELECT DISTINCT holder FROM leases WHERE NOT (k GLOB 'path:*' OR k GLOB 'inode:*' OR k GLOB 'branch:*')",
      )
      .map((r: any) => String(r.holder)),
  )
  const activeAnyLeaseHolders = new Set<string>(
    db.rows('SELECT DISTINCT holder FROM leases').map((r: any) => String(r.holder)),
  )
  const activeIntegrationRuns = new Set<string>()
  for (const row of db.rows(
    "SELECT run, worktree, verify_ref FROM integrations WHERE state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
  )) {
    activeIntegrationRuns.add(row.run)
    if (row.worktree) protectedWorktrees.add(row.worktree)
    if (row.verify_ref) protectedAttempts.add(row.verify_ref)
  }
  for (const row of db.rows("SELECT path FROM integrate_worktrees WHERE state='preserved'")) {
    protectedWorktrees.add(row.path)
  }

  const wtRoot = join(state, 'worktrees')
  const copyRoot = join(state, 'copies')
  const canonicalWtRoot = existsSync(wtRoot) ? realpathSync(wtRoot) : wtRoot
  const canonicalCopyRoot = existsSync(copyRoot) ? realpathSync(copyRoot) : copyRoot

  // Step 1A (Cycle 2 — Finalize complete `gc_batches` past `quarantineGraceMs`!).
  // P1-01, P1-02 & P1-07: Re-reads batch & members inside repo lock and uses conditional
  // atomic `all_verified` and `deletion_committed` commits!
  const readyBatches = db.rows(
    "SELECT * FROM gc_batches WHERE state='quarantined' ORDER BY created",
  ) as GcBatchRow[]

  for (const batch of readyBatches) {
    const runId = batch.run
    if (activeGcBatches.has(batch.id) || activeGcRuns.has(runId)) continue
    activeGcBatches.add(batch.id)
    activeGcRuns.add(runId)
    const repoLockFds: number[] = []
    try {
      const preBatch = db.row('SELECT * FROM gc_batches WHERE id=?', batch.id) as
        | GcBatchRow
        | undefined
      if (!preBatch || preBatch.state !== 'quarantined') continue
      const preQRows = db.rows(
        "SELECT * FROM gc_reclaims WHERE batch_id=? AND state='quarantined' AND quarantined_at IS NOT NULL ORDER BY created",
        batch.id,
      ) as GcReclaimRow[]
      const lockedRepos = new Set<string>()
      const sharedIds: string[] = []
      for (const r of preQRows) {
        if (r.kind !== 'git' || !r.repo_path) continue
        if (
          existsSync(r.repo_path) &&
          gitState(r.repo_path) === 'VALID' &&
          (!r.repo_common || identity(common(r.repo_path)) === r.repo_common)
        ) {
          sharedIds.push(identity(common(r.repo_path)))
        }
      }
      for (const sid of [...new Set(sharedIds)].sort()) {
        const lockKey = 'git-admin:' + sid
        if (!lockedRepos.has(lockKey)) {
          lockedRepos.add(lockKey)
          repoLockFds.push(kernelLock(join(state, 'lock-' + hash(lockKey)), 30))
        }
      }

      const liveBatch = db.row('SELECT * FROM gc_batches WHERE id=?', batch.id) as
        | GcBatchRow
        | undefined
      if (!liveBatch || liveBatch.state !== 'quarantined') continue
      const qRows = db.rows(
        "SELECT * FROM gc_reclaims WHERE batch_id=? AND state='quarantined' AND quarantined_at IS NOT NULL ORDER BY created",
        batch.id,
      ) as GcReclaimRow[]
      let expectedTaskIds: string[] = []
      try {
        expectedTaskIds = JSON.parse(liveBatch.expected_tasks)
      } catch {}

      const abortBatchAndRestore = (reason: string, lockedGit = true) => {
        report.skipped.push(reason)
        if (!dryRun) {
          abortGcBatchSafely(db, liveBatch.id, qRows, lockedGit)
        }
      }

      const runRow = db.row('SELECT id, epoch, created FROM runs WHERE id=?', runId)
      const runTasks = runRow ? db.all(runId) : []
      const evFresh = db.row(
        'SELECT coalesce(max(seq), 0) AS seq, max(at) AS at FROM events WHERE run=?',
        runId,
      )
      const currentSeq = Number(evFresh?.seq ?? 0)
      const currentTerminalAt = Number(evFresh?.at ?? runRow?.created ?? now)
      const liveIntNow = db.row(
        "SELECT 1 FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
        runId,
      )
      const liveOpenAttempt = db.row(
        'SELECT 1 FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=? AND a.closed=0 LIMIT 1',
        runId,
      )
      const freshNonWsHolders = new Set<string>(
        db
          .rows(
            "SELECT DISTINCT holder FROM leases WHERE NOT (k GLOB 'path:*' OR k GLOB 'inode:*' OR k GLOB 'branch:*')",
          )
          .map((r: any) => String(r.holder)),
      )
      const freshAnyHolders = new Set<string>(
        db.rows('SELECT DISTINCT holder FROM leases').map((r: any) => String(r.holder)),
      )

      const batchComplete =
        expectedTaskIds.length > 0 &&
        qRows.length === expectedTaskIds.length &&
        expectedTaskIds.every((tid) => qRows.some((r) => r.task === tid))
      const allTasksSafe =
        runTasks.length > 0 &&
        !liveOpenAttempt &&
        runTasks.every(
          (t) =>
            isTaskSafeForGc(t) &&
            !(t.phase === 'failed' || t.phase === 'blocked'
              ? freshNonWsHolders.has(t.id)
              : freshAnyHolders.has(t.id)),
        )
      const noUnquarantinedLiveWriters = runTasks.every(
        (t) => !t.work?.writer || t.workspaceReleasedAt || expectedTaskIds.includes(t.id),
      )

      if (!runRow || !batchComplete || !noUnquarantinedLiveWriters) {
        abortBatchAndRestore('GC batch incomplete or run membership changed: ' + runId, true)
        continue
      }
      if (
        liveIntNow ||
        runRow.epoch !== liveBatch.run_epoch ||
        currentSeq !== liveBatch.terminal_seq ||
        currentTerminalAt >= cutoff ||
        !allTasksSafe
      ) {
        abortBatchAndRestore(
          'Run activity, epoch, phase, or TTL changed during quarantine observation: ' + runId,
          true,
        )
        continue
      }

      const allPastGrace = qRows.every((r) => now - (r.quarantined_at ?? now) >= graceMs)
      if (!allPastGrace) {
        for (const r of qRows) {
          if (now - (r.quarantined_at ?? now) < graceMs) {
            report.skipped.push('quarantined workspace in observation grace period: ' + r.task)
          }
        }
        continue
      }

      const worktreeLists = new Map<string, WorktreeRecord[]>()
      for (const r of qRows) {
        if (r.kind === 'git' && r.repo_path && !worktreeLists.has(r.repo_path)) {
          try {
            worktreeLists.set(r.repo_path, listWorktrees(r.repo_path))
          } catch {}
        }
      }

      let anyOpenHandle = false
      let anyModified = false
      const reasons: string[] = []
      for (const r of qRows) {
        const task = runTasks.find((t) => t.id === r.task)
        if (!task) {
          anyModified = true
          reasons.push('quarantined task missing: ' + r.task)
          continue
        }
        const checkRes = checkQuarantinedRowSafety(
          r,
          task,
          canonicalWtRoot,
          canonicalCopyRoot,
          r.repo_path ? worktreeLists.get(r.repo_path) : undefined,
        )
        if (!checkRes.ok) {
          if (checkRes.kind === 'open-handle') anyOpenHandle = true
          else anyModified = true
          reasons.push(checkRes.reason)
        }
      }

      if (anyOpenHandle) {
        for (const msg of reasons) report.skipped.push(msg)
        continue
      }
      if (anyModified) {
        for (const msg of reasons) report.skipped.push(msg)
        if (!dryRun) abortGcBatchSafely(db, liveBatch.id, qRows, true)
        continue
      }
      if (dryRun) {
        for (const r of qRows) {
          if (r.kind === 'git') report.worktreesRemoved++
          else report.copiesRemoved++
          if (r.branch_state === 'pending') {
            const bDry = finalizePendingReclaimBranch(db, r, true, r.kind === 'git')
            if (bDry.deleted) report.branchesDeleted++
            else if (bDry.skippedReason) report.skipped.push(bDry.skippedReason)
          }
        }
        continue
      }

      const entered = enterBatchAllVerifiedAtomically(db, liveBatch, expectedTaskIds, qRows, cutoff)
      if (!entered.ok) {
        abortBatchAndRestore(entered.reason, true)
        continue
      }

      let postAnyOpen = false
      let postAnyMod = false
      const postReasons: string[] = []
      for (const r of qRows) {
        const task = entered.tasks.find((t) => t.id === r.task)!
        const freshList = r.kind === 'git' && r.repo_path ? listWorktrees(r.repo_path) : undefined
        const finalCheck = checkQuarantinedRowSafety(
          r,
          task,
          canonicalWtRoot,
          canonicalCopyRoot,
          freshList,
        )
        if (!finalCheck.ok) {
          if (finalCheck.kind === 'open-handle') postAnyOpen = true
          else postAnyMod = true
          postReasons.push(finalCheck.reason)
        }
      }

      if (postAnyOpen || postAnyMod) {
        for (const msg of postReasons) report.skipped.push(msg)
        if (postAnyMod) {
          abortGcBatchSafely(db, liveBatch.id, qRows, true)
        } else {
          const revTs = Date.now()
          db.tx(() => {
            const bRev = db.exec(
              "UPDATE gc_batches SET state='quarantined',updated=? WHERE id=? AND state='all_verified'",
              revTs,
              liveBatch.id,
            )
            if (bRev.changes === 1) {
              for (const r of qRows) {
                db.exec(
                  "UPDATE gc_reclaims SET state='quarantined',updated=? WHERE id=? AND state='deleting'",
                  revTs,
                  r.id,
                )
                r.state = 'quarantined'
              }
            }
          })
        }
        continue
      }

      const committed = commitBatchDeletionAtomically(db, liveBatch, expectedTaskIds, qRows, cutoff)
      if (!committed.ok) {
        abortBatchAndRestore(committed.reason, true)
        continue
      }

      for (const r of qRows) {
        const task = committed.tasks.find((t) => t.id === r.task)
        const freshList = r.kind === 'git' && r.repo_path ? listWorktrees(r.repo_path) : undefined
        const fin = finalizeCommittedMemberSync(
          db,
          r,
          task,
          canonicalWtRoot,
          canonicalCopyRoot,
          freshList,
          r.kind === 'git',
        )
        if (fin.status === 'released') {
          if (r.kind === 'git') report.worktreesRemoved++
          else report.copiesRemoved++
          if (fin.branchDeleted) report.branchesDeleted++
          else if (fin.reason) report.skipped.push(fin.reason)
        } else if (fin.reason) {
          report.skipped.push(fin.reason)
        }
      }

      finalizeCommittedBatchState(db, liveBatch.id)
    } finally {
      for (const fd of repoLockFds) closeSync(fd)
      activeGcBatches.delete(batch.id)
      activeGcRuns.delete(runId)
    }
  }

  // Recompute active reclaim tasks AFTER Cycle 2 finalizations!
  const activeReclaimTasks = new Set<string>(
    db
      .rows(
        "SELECT DISTINCT task FROM gc_reclaims WHERE state IN ('planned','quarantined','verified','deleting','deleted','restore_conflict','reconcile')",
      )
      .map((r: any) => String(r.task)),
  )

  // Step 1B: Scan runs for newly expired workspaces (Cycle 1 — Run-Level Batched Quarantine) & clean artifacts of fully-released runs.
  const runs = db.rows('SELECT id, epoch, created FROM runs') as {
    id: string
    epoch: number
    created: number
  }[]
  for (const run of runs) {
    const runId = run.id
    if (activeGcRuns.has(runId)) continue
    activeGcRuns.add(runId)
    try {
    const tasks = db.all(runId)
    const evSummary = db.row(
      'SELECT max(at) AS at, coalesce(max(seq), 0) AS seq FROM events WHERE run=?',
      runId,
    )
    const terminalAt = evSummary?.at ?? run.created
    const terminalSeq = evSummary?.seq ?? 0
    const pastTtl = terminalAt < cutoff
    const allSafeTerminal =
      tasks.length > 0 &&
      tasks.every(
        (t) =>
          isTaskSafeForGc(t) &&
          !protectedTasks.has(t.id) &&
          !activeReclaimTasks.has(t.id) &&
          !(t.phase === 'failed' || t.phase === 'blocked'
            ? activeNonWorkspaceLeaseHolders.has(t.id)
            : activeAnyLeaseHolders.has(t.id)),
      )
    const eligibleRun = !activeIntegrationRuns.has(runId) && allSafeTerminal && pastTtl

    const protectWholeRun = () => {
      for (const t of tasks) {
        protectedTasks.add(t.id)
        if (t.work?.path) protectedWorktrees.add(t.work.path)
        if (t.ref) protectedAttempts.add(t.ref)
      }
      for (const a of db.rows(
        'SELECT a.id FROM attempts a JOIN tasks t ON a.task=t.id WHERE t.run=?',
        runId,
      ))
        protectedAttempts.add(a.id)
      for (const art of db.rows('SELECT id FROM integration_artifacts WHERE run=?', runId))
        protectedAttempts.add(art.id)
    }

    if (!eligibleRun) {
      protectWholeRun()
      continue
    }

    const repoLockFds: number[] = []
    const lockedRepos = new Set<string>()
    const worktreeLists = new Map<string, WorktreeRecord[]>()
    let anyQuarantinedOrPending = false
    try {
      for (const t of tasks) {
        if (t.work?.kind !== 'git') continue
        const repoPath = cfg.repos[t.spec.repo]?.path
        if (
          repoPath &&
          existsSync(repoPath) &&
          gitState(repoPath) === 'VALID' &&
          identity(common(repoPath)) === t.work.common
        ) {
          const shared = common(repoPath)
          const lockKey = 'git-admin:' + identity(shared)
          if (!lockedRepos.has(lockKey)) {
            lockedRepos.add(lockKey)
            repoLockFds.push(kernelLock(join(state, 'lock-' + hash(lockKey)), 30))
          }
          if (!worktreeLists.has(repoPath)) {
            try {
              worktreeLists.set(repoPath, listWorktrees(repoPath))
            } catch {}
          }
        }
      }

      // F7: Re-check active batch state inside repo locks!
      const existingBatch = db.row(
        "SELECT 1 FROM gc_batches WHERE run=? AND state IN ('quarantining','quarantined','all_verified','deletion_committed','restoring','reconcile') LIMIT 1",
        runId,
      )
      if (existingBatch) continue

      let preserveRun = false
      const inspections = new Map<
        string,
        { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }
      >()
      for (const t of tasks) {
        let res: { state: InspectState; reason?: string; codeDigest?: string; invDigest?: string }
        if (!t.work || !t.work.writer) {
          res = { state: t.workspaceReleasedAt ? 'already-released' : 'no-workspace' }
        } else if (t.work.kind === 'git') {
          const repoPath = cfg.repos[t.spec.repo]?.path
          res = inspectGitWorktree(
            t,
            canonicalWtRoot,
            repoPath,
            repoPath ? worktreeLists.get(repoPath) : undefined,
          )
        } else if (t.work.kind === 'copy') {
          res = inspectCopyWorktree(t, canonicalCopyRoot)
        } else {
          res = { state: 'no-workspace' }
        }
        inspections.set(t.id, res)
        if (res.state === 'modified' || res.state === 'identity-mismatch') {
          preserveRun = true
          if (res.reason) report.skipped.push(res.reason)
        }
      }

      if (preserveRun) {
        protectWholeRun()
        continue
      }

      const removableTasks = tasks.filter((t) => inspections.get(t.id)?.state === 'removable')
      if (removableTasks.length > 0) {
        anyQuarantinedOrPending = true
        if (dryRun) {
          report.quarantined += removableTasks.length
        } else {
          // P1-07 & F7: Shared atomic run-level `gc_batches` creation!
          const expectedIds = removableTasks.map((t) => t.id).sort()
          const batchId = createQuarantineBatchAtomically(
            db,
            runId,
            run.epoch,
            terminalSeq,
            expectedIds,
            cutoff,
            now,
          )
          if (!batchId) {
            protectWholeRun()
            report.skipped.push('Run activity or batch state changed before quarantine: ' + runId)
            continue
          }
          activeGcBatches.add(batchId)
          try {
          const runQuarantined: GcReclaimRow[] = []
          let batchFailed = false

          for (const task of removableTasks) {
            if (task.work?.kind === 'git') {
              const repoPath = cfg.repos[task.spec.repo]?.path!
              const wtPath = task.work.path
              const wtBase = task.work.base
              const wtCommon = task.work.common
              const wtBranch = task.work.branch
              const wtIdentity = task.work.identity
              const canDeleteBranch = Boolean(
                wtBranch?.startsWith('omen/') && !wtBranch.startsWith('omen/run-'),
              )
              const reclaimId = id()
              const quarantinePath = join(canonicalWtRoot, '.gc-quarantine-' + reclaimId)
              const recInv = readRecordedGcInventory(task.ref)
              const ts = Date.now()
              const rowObj: GcReclaimRow = {
                id: reclaimId,
                batch_id: batchId,
                task: task.id,
                run: runId,
                kind: 'git',
                repo_path: repoPath,
                repo_common: wtCommon,
                branch: canDeleteBranch ? wtBranch : null,
                branch_base: canDeleteBranch ? wtBase : null,
                branch_state: canDeleteBranch ? 'pending' : 'none',
                orig_path: wtPath,
                quarantine_path: quarantinePath,
                work_identity: wtIdentity,
                expected_digest: task.expected ?? null,
                expected_inventory: recInv.state === 'ready' ? recInv.digest : null,
                quarantine_digest: null,
                quarantine_inventory: null,
                quarantined_at: null,
                state: 'planned',
                detail: null,
              }
              db.exec(
                "INSERT INTO gc_reclaims(id,batch_id,task,run,kind,repo_path,repo_common,branch,branch_base,branch_state,orig_path,quarantine_path,work_identity,expected_digest,expected_inventory,state,created,updated) VALUES(?,?,?,?,'git',?,?,?,?,?,?,?,?,?,?,'planned',?,?)",
                reclaimId,
                batchId,
                task.id,
                runId,
                repoPath,
                wtCommon,
                rowObj.branch,
                rowObj.branch_base,
                rowObj.branch_state,
                wtPath,
                quarantinePath,
                wtIdentity,
                rowObj.expected_digest,
                rowObj.expected_inventory,
                ts,
                ts,
              )
              const mv = spawnSync(
                'git',
                ['-C', repoPath, 'worktree', 'move', wtPath, quarantinePath],
                { encoding: 'utf8', env: gitEnv() },
              )
              if (mv.status !== 0) {
                if (existsSync(quarantinePath)) safeRestoreQuarantinedWorkspace(db, rowObj, true)
                else
                  db.exec(
                    "UPDATE gc_reclaims SET state='restored',updated=? WHERE id=?",
                    Date.now(),
                    reclaimId,
                  )
                report.skipped.push('git worktree quarantine move failed: ' + task.id)
                batchFailed = true
                break
              }
              const qList = listWorktrees(repoPath)
              const recheck = inspectGitWorktree(
                task,
                canonicalWtRoot,
                repoPath,
                qList,
                quarantinePath,
              )
              if (recheck.state !== 'removable') {
                safeRestoreQuarantinedWorkspace(db, rowObj, true)
                if (recheck.reason) report.skipped.push(recheck.reason)
                batchFailed = true
                break
              }
              const qAt = Date.now()
              const qUpd = db.exec(
                "UPDATE gc_reclaims SET state='quarantined',quarantine_digest=?,quarantine_inventory=?,quarantined_at=?,updated=? WHERE id=? AND state='planned'",
                recheck.codeDigest ?? null,
                recheck.invDigest ?? null,
                qAt,
                qAt,
                reclaimId,
              )
              if (qUpd.changes !== 1) {
                batchFailed = true
                break
              }
              rowObj.state = 'quarantined'
              rowObj.quarantined_at = qAt
              runQuarantined.push(rowObj)
            } else if (task.work?.kind === 'copy') {
              const copyDir = join(canonicalCopyRoot, task.id)
              const reclaimId = id()
              const quarantineDir = join(canonicalCopyRoot, '.gc-quarantine-' + reclaimId)
              const recInv = readRecordedGcInventory(task.ref)
              const ts = Date.now()
              const rowObj: GcReclaimRow = {
                id: reclaimId,
                batch_id: batchId,
                task: task.id,
                run: runId,
                kind: 'copy',
                repo_path: null,
                repo_common: null,
                branch: null,
                branch_base: null,
                branch_state: 'none',
                orig_path: copyDir,
                quarantine_path: quarantineDir,
                work_identity: task.work.identity,
                expected_digest: task.expected ?? null,
                expected_inventory: recInv.state === 'ready' ? recInv.digest : null,
                quarantine_digest: null,
                quarantine_inventory: null,
                quarantined_at: null,
                state: 'planned',
                detail: null,
              }
              db.exec(
                "INSERT INTO gc_reclaims(id,batch_id,task,run,kind,orig_path,quarantine_path,work_identity,expected_digest,expected_inventory,state,created,updated) VALUES(?,?,?,?,'copy',?,?,?,?,?,'planned',?,?)",
                reclaimId,
                batchId,
                task.id,
                runId,
                copyDir,
                quarantineDir,
                task.work.identity,
                rowObj.expected_digest,
                rowObj.expected_inventory,
                ts,
                ts,
              )
              try {
                renameSync(copyDir, quarantineDir)
              } catch {
                db.exec(
                  "UPDATE gc_reclaims SET state='restored',updated=? WHERE id=? AND state='planned'",
                  Date.now(),
                  reclaimId,
                )
                report.skipped.push('copy quarantine move failed: ' + task.id)
                batchFailed = true
                break
              }
              const recheck = inspectCopyWorktree(task, canonicalCopyRoot, quarantineDir)
              if (recheck.state !== 'removable') {
                safeRestoreQuarantinedWorkspace(db, rowObj, false)
                if (recheck.reason) report.skipped.push(recheck.reason)
                batchFailed = true
                break
              }
              const qAt = Date.now()
              const qUpd = db.exec(
                "UPDATE gc_reclaims SET state='quarantined',quarantine_digest=?,quarantine_inventory=?,quarantined_at=?,updated=? WHERE id=? AND state='planned'",
                recheck.codeDigest ?? null,
                recheck.invDigest ?? null,
                qAt,
                qAt,
                reclaimId,
              )
              if (qUpd.changes !== 1) {
                batchFailed = true
                break
              }
              rowObj.state = 'quarantined'
              rowObj.quarantined_at = qAt
              runQuarantined.push(rowObj)
            }
          }

          if (batchFailed) {
            abortGcBatchSafely(db, batchId, runQuarantined, true)
          } else {
            const bFin = db.exec(
              "UPDATE gc_batches SET state='quarantined',updated=? WHERE id=? AND state='quarantining'",
              Date.now(),
              batchId,
            )
            if (bFin.changes === 1) {
              report.quarantined += runQuarantined.length
            } else {
              abortGcBatchSafely(db, batchId, runQuarantined, true)
            }
          }
          } finally {
            activeGcBatches.delete(batchId)
          }
        }
      }

      if (!anyQuarantinedOrPending) {
        const allReleasedOrNone = tasks.every((t) => {
          const st = inspections.get(t.id)?.state
          return st === 'already-released' || st === 'no-workspace'
        })
        if (allReleasedOrNone) {
          let artifactCleanupAborted = false
          for (const task of tasks) {
            if (artifactCleanupAborted) break
            const attRows = db.rows('SELECT id FROM attempts WHERE task=?', task.id) as { id: string }[]
            for (const a of attRows) {
              if (protectedAttempts.has(a.id)) continue
              const attemptDir = dir(a.id)
              if (!existsSync(attemptDir)) continue
              if (
                !verifyRunSafeForArtifactCleanupTx(
                  db,
                  runId,
                  run.epoch,
                  terminalSeq,
                  cutoff,
                  a.id,
                  !dryRun,
                )
              ) {
                artifactCleanupAborted = true
                report.skipped.push('Run activity changed during artifact cleanup: ' + runId)
                break
              }
              report.runsCleaned++
              if (!dryRun) {
                rmSync(attemptDir, { recursive: true, force: true })
              }
            }
          }
          if (!artifactCleanupAborted) {
            for (const art of db.rows('SELECT id FROM integration_artifacts WHERE run=?', runId)) {
              if (protectedAttempts.has(art.id)) continue
              const artDir = dir(art.id)
              if (!existsSync(artDir)) continue
              if (!verifyRunSafeForArtifactCleanupTx(db, runId, run.epoch, terminalSeq, cutoff)) {
                report.skipped.push('Run activity changed during integration artifact cleanup: ' + runId)
                break
              }
              report.runsCleaned++
              if (!dryRun) rmSync(artDir, { recursive: true, force: true })
            }
          }
        }
      }
    } finally {
      for (const fd of repoLockFds) closeSync(fd)
    }

    if (!anyQuarantinedOrPending) {
      const trackedRefs = db.rows(
        "SELECT * FROM ref_ownership WHERE run=? AND state IN ('owned','external')",
        runId,
      ) as {
        repo_common: string
        ref_name: string
        run: string
        repo_key: string
        repo_path: string
        owned_oid: string
        publication_id: string
        state: string
      }[]
      const handledInternalRefs = new Set<string>()

      for (const row of trackedRefs) {
        if (row.ref_name.startsWith('refs/omen/')) handledInternalRefs.add(row.ref_name)
        const repoPath = row.repo_path
        if (
          !repoPath ||
          !existsSync(repoPath) ||
          gitState(repoPath) !== 'VALID' ||
          identity(common(repoPath)) !== row.repo_common
        ) {
          if (row.state === 'owned')
            report.skipped.push('owned ref repo unavailable: ' + row.ref_name)
          continue
        }
        const shared = common(repoPath)
        const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
        try {
          const probe = refOid(repoPath, row.ref_name)
          if (probe.state === 'error') {
            report.skipped.push('owned ref probe failed (' + probe.reason + '): ' + row.ref_name)
            continue
          }
          if (probe.state === 'absent') {
            if (!dryRun) {
              db.exec(
                "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                Date.now(),
                row.repo_common,
                row.ref_name,
              )
            }
            continue
          }
          const tip = probe.oid
          if (row.ref_name.startsWith('refs/heads/omen/run-')) {
            report.skipped.push(
              'integration branch preserved for explicit user cleanup: ' + row.ref_name.slice(11),
            )
            continue
          }
          if (row.state !== 'owned') continue
          if (tip !== row.owned_oid) {
            report.skipped.push(
              'branch diverged from base: ' + row.ref_name.replace(/^refs\/heads\//, ''),
            )
            if (!dryRun) {
              db.exec(
                "UPDATE ref_ownership SET state='external',updated=? WHERE repo_common=? AND ref_name=?",
                Date.now(),
                row.repo_common,
                row.ref_name,
              )
            }
            continue
          }
          if (row.ref_name.startsWith('refs/omen/')) {
            if (!dryRun) {
              try {
                // R48 P1-07: Use `--no-deref` so a symbolic internal ref can NEVER delete a user branch!
                git(repoPath, 'update-ref', '--no-deref', '-d', row.ref_name, tip)
                db.exec(
                  "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                  Date.now(),
                  row.repo_common,
                  row.ref_name,
                )
              } catch {}
            }
          } else if (row.ref_name.startsWith('refs/heads/omen/')) {
            const shortBranch = row.ref_name.slice(11)
            if (dryRun) {
              const checked = listWorktrees(repoPath).some((w) => w.branch === row.ref_name)
              if (checked) report.skipped.push('branch checked out: ' + shortBranch)
              else report.branchesDeleted++
            } else {
              const del = deleteBranchRefAtomic(repoPath, row.ref_name, tip)
              if (del.ok) {
                report.branchesDeleted++
                db.exec(
                  "UPDATE ref_ownership SET state='deleted',updated=? WHERE repo_common=? AND ref_name=?",
                  Date.now(),
                  row.repo_common,
                  row.ref_name,
                )
              } else if (del.checkedOut) {
                report.skipped.push('branch checked out: ' + shortBranch)
              } else {
                report.skipped.push('branch delete skipped: ' + shortBranch)
              }
            }
          }
        } finally {
          closeSync(fd)
        }
      }

      const internalRef = 'refs/omen/runs/' + runId
      if (!handledInternalRefs.has(internalRef)) {
        const intRow = db.row(
          'SELECT repo_path, repo_common, internal_commit_oid, commit_oid FROM integrations WHERE run=? AND repo_path IS NOT NULL ORDER BY updated DESC LIMIT 1',
          runId,
        )
        const expectedOid = intRow?.internal_commit_oid ?? intRow?.commit_oid
        if (
          intRow?.repo_path &&
          expectedOid &&
          existsSync(intRow.repo_path) &&
          gitState(intRow.repo_path) === 'VALID' &&
          (!intRow.repo_common || identity(common(intRow.repo_path)) === intRow.repo_common)
        ) {
          const shared = common(intRow.repo_path)
          const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
          try {
            const probe = refOid(intRow.repo_path, internalRef)
            if (probe.state === 'present' && probe.oid === expectedOid && !dryRun) {
              try {
                git(intRow.repo_path, 'update-ref', '--no-deref', '-d', internalRef, probe.oid)
              } catch {}
            }
          } finally {
            closeSync(fd)
          }
        }
      }
    }
    } finally {
      activeGcRuns.delete(runId)
    }
  }

  // Step 2: Sweep ONLY persisted, Omen-owned `integrate-*` directories older than 1h (P0-01, P0-02, P0-03).
  if (existsSync(canonicalWtRoot)) {
    for (const entry of readdirSync(canonicalWtRoot)) {
      if (!entry.startsWith('integrate-')) continue
      const full = join(canonicalWtRoot, entry)
      if (protectedWorktrees.has(full)) continue
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st || st.isSymbolicLink() || !st.isDirectory()) {
        if (st?.isSymbolicLink()) {
          report.skipped.push('orphaned integrate entry is a symlink (refused): ' + entry)
        }
        continue
      }
      if (st.mtimeMs >= now - 3600 * 1000) continue

      let realFull: string
      try {
        realFull = realpathSync(full)
      } catch {
        continue
      }
      if (
        realFull !== full ||
        dirname(realFull) !== canonicalWtRoot ||
        !basename(realFull).startsWith('integrate-')
      ) {
        report.skipped.push('orphaned integrate entry escapes worktree root (refused): ' + entry)
        continue
      }

      const wtRow = db.row('SELECT * FROM integrate_worktrees WHERE path=?', realFull) as
        | {
            path: string
            repo_path: string
            repo_common: string
            expected_commit: string
            worktree_identity: string | null
            state: string
          }
        | undefined
      if (!wtRow || wtRow.state !== 'active' || !wtRow.expected_commit) {
        report.skipped.push('orphaned integrate worktree unowned or preserved: ' + entry)
        continue
      }
      if (!existsSync(join(realFull, '.git'))) {
        try {
          if (readdirSync(realFull).length === 0) {
            report.worktreesRemoved++
            if (!dryRun) {
              rmdirSync(realFull)
              db.exec(
                "UPDATE integrate_worktrees SET state='removed',updated=? WHERE path=?",
                Date.now(),
                realFull,
              )
            }
          }
        } catch {}
        continue
      }
      try {
        if (
          !existsSync(wtRow.repo_path) ||
          gitState(wtRow.repo_path) !== 'VALID' ||
          identity(common(wtRow.repo_path)) !== wtRow.repo_common
        ) {
          report.skipped.push('orphaned integrate worktree origin unavailable: ' + entry)
          continue
        }
        if (dryRun) {
          const wtEntry = listWorktrees(wtRow.repo_path).find((w) => w.path === realFull)
          const idxOk = hasSpecialGitIndexFlags(realFull).ok
          const dirty = git(
            realFull,
            'status',
            '--porcelain',
            '--ignored=matching',
            '--untracked-files=all',
            '-z',
          )
          if (
            !wtEntry ||
            wtEntry.locked ||
            wtEntry.branch ||
            wtEntry.head !== wtRow.expected_commit ||
            (wtRow.worktree_identity && identity(realFull) !== wtRow.worktree_identity) ||
            !idxOk ||
            dirty.length > 0
          ) {
            report.skipped.push('orphaned integrate worktree locked or modified: ' + entry)
          } else {
            report.worktreesRemoved++
          }
        } else {
          const removed = safeRemoveIntegrateWorktree(
            wtRow.repo_path,
            wtRow.repo_common,
            realFull,
            {
              expectedCommit: wtRow.expected_commit,
              expectedIdentity: wtRow.worktree_identity ?? undefined,
              allowLiveVerifierArtifacts: false,
            },
          )
          if (removed) {
            report.worktreesRemoved++
            db.exec(
              "UPDATE integrate_worktrees SET state='removed',updated=? WHERE path=?",
              Date.now(),
              realFull,
            )
          } else {
            db.exec(
              "UPDATE integrate_worktrees SET state='preserved',updated=? WHERE path=?",
              Date.now(),
              realFull,
            )
            report.skipped.push('orphaned integrate worktree locked or modified: ' + entry)
          }
        }
      } catch {
        report.skipped.push('orphaned integrate worktree inspection failed: ' + entry)
      }
    }
  }

  // Step 2B (P0-03, P1-02, P1-04 & P2-02): Sweep orphaned persisted `integration_resources` (`stage-*`, `rstage-*`, `idx-*`, `vexec-*`, `vidx-*`, plus interrupted `claiming`/`claimed`/`inspection_pending` claims)
  // belonging to terminal or missing integrations!
  const orphanResources = db.rows(
    `SELECT r.* FROM integration_resources r
     LEFT JOIN integrations i ON r.integration_id = i.id
     WHERE r.cleanup_state IN ('planned','active','claiming','claimed','inspection_pending') AND (i.id IS NULL OR i.state IN ('published','conflict','failed'))
     ORDER BY CASE WHEN r.resource_kind='verify_exec_dir' THEN 0 ELSE 1 END`,
  ) as IntegrationResourceRow[]
  for (const resRow of orphanResources) {
    if (dryRun) {
      if (existsSync(resRow.path) || Boolean(resRow.claim_path && existsSync(resRow.claim_path)))
        report.skipped.push('dryRun orphan resource: ' + basename(resRow.claim_path || resRow.path))
      continue
    }
    const ok = removePersistedIntegrationResourceSync(db, resRow)
    if (ok) {
      const remPending =
        db.row(
          "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state != 'removed'",
          resRow.integration_id,
        )?.n ?? 0
      const remWt =
        db.row(
          "SELECT count(*) AS n FROM integrate_worktrees WHERE integration_id=? AND state != 'removed'",
          resRow.integration_id,
        )?.n ?? 0
      if (remPending === 0 && remWt === 0) {
        db.exec(
          "UPDATE integrations SET cleanup_state='removed',updated=? WHERE id=? AND cleanup_state='active'",
          Date.now(),
          resRow.integration_id,
        )
      }
    } else {
      db.exec(
        "UPDATE integrations SET cleanup_state='preserved',updated=? WHERE id=? AND cleanup_state IN ('none','active')",
        Date.now(),
        resRow.integration_id,
      )
    }
  }

  // Step 2C: Sweep TTL-expired orphaned frozen verification dirs (`state/tmp/vfy-*`, `state/tmp/vfyidx-*`)
  // left behind by SIGKILL during `verifyResult()`, ONLY when zero open handles exist under them
  // and not actively owned in-process or tracked as an `integration_resources.claim_path`!
  const tmpSweepRootSync = join(state, 'tmp')
  if (existsSync(tmpSweepRootSync)) {
    let canonicalTmp: string | null = null
    try {
      canonicalTmp = realpathSync(tmpSweepRootSync)
    } catch {}
    if (canonicalTmp) {
      for (const entry of readdirSync(canonicalTmp)) {
        if (!FROZEN_VERIFY_DIR_RE.test(entry)) continue
        const full = join(canonicalTmp, entry)
        if (activeFrozenVerifyDirs.has(full)) continue
        if (
          entry.startsWith('.rm-') &&
          db.row('SELECT 1 FROM integration_resources WHERE claim_path=? LIMIT 1', full)
        )
          continue
        const st = lstatSync(full, { throwIfNoEntry: false })
        if (!st || st.isSymbolicLink() || !st.isDirectory() || st.mtimeMs >= cutoff) continue
        if (entry.startsWith('.rm-') && graceMs > 0 && Date.now() - st.ctimeMs < graceMs) continue
        const handles = checkOpenHandlesUnder(full)
        if (!handles.ok || handles.handles.length > 0) continue
        if (dryRun) {
          report.skipped.push('dryRun orphan frozen verify dir: ' + entry)
          continue
        }
        const expectedId = identity(full)
        const claim = join(canonicalTmp, '.rm-' + randomUUID())
        try {
          renameSync(full, claim)
          const cSt = lstatSync(claim, { throwIfNoEntry: false })
          const postHandles = checkOpenHandlesUnder(claim)
          if (
            cSt &&
            !cSt.isSymbolicLink() &&
            cSt.isDirectory() &&
            identity(claim) === expectedId &&
            postHandles.ok &&
            postHandles.handles.length === 0 &&
            !activeFrozenVerifyDirs.has(full)
          ) {
            rmSync(claim, { recursive: true, force: true })
          } else if (cSt && !existsSync(full)) {
            renameSync(claim, full)
          }
        } catch {}
      }
    }
  }

  // Step 2D: Sweep unreferenced, expired frozen reader views (`state/reader-views/rv-*`).
  sweepReaderViewsSync(db, cutoff, graceMs, dryRun, report)

  // Step 3 (P1-03 & F9): Sweep dead host/egress Unix sockets (`h-<id>.sock`, `e-<id>.sock`) using
  // FRESH per-socket SQLite + fresh per-candidate `/proc/net/unix` checks!
  for (const sDir of new Set([state, socketDir])) {
    if (!existsSync(sDir)) continue
    for (const entry of readdirSync(sDir)) {
      const m = /^[he]-([0-9a-f-]{36})\.sock$/.exec(entry)
      if (!m) continue
      if (trySweepDeadSocketSync(db, sDir, entry, m[1], Date.now(), cutoff, graceMs, dryRun)) {
        report.socketsRemoved++
      }
    }
  }

  // Step 4 (P1-04): Two-phase persistent CAS object sweep (`cas_objects` + `cas_refs`).
  if (options.pruneObjects) {
    pruneCasObjectsSync(db, cutoff, dryRun, report)
  }

  return report
}
