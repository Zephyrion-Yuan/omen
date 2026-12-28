import { spawn, spawnSync } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import {
  closeSync,
  constants,
  existsSync,
  lstatSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  rmdirSync,
  statSync,
  unlinkSync,
} from 'node:fs'
import { lstat, mkdir, open, rename, rm, rmdir, unlink, writeFile } from 'node:fs/promises'
import { Worker } from 'node:worker_threads'
import { basename, dirname, join } from 'node:path'
import { atomic, check, dir, err, hash, hashStableAsync, id, privateDir, stable, state } from './paths.js'
import {
  checkedOutBranches,
  decodeStrictUtf8Path,
  git,
  gitEnv,
  gitRaw,
  gitState,
  listWorktrees,
  splitRawNulBuffers,
} from './git-capability.js'
import {
  casMetaFromStat,
  casMetaMatches,
  common,
  hasSpecialGitIndexFlags,
  hasSpecialGitIndexFlagsAsync,
  kernelLock,
  verifyWorkspaceAsync,
  withGitAdminLockAsync,
  type CasFileMeta,
} from './work.js'
import { identity } from './copy.js'
import { preflightVerify, resolveFacts } from './facts.js'
import { authorized } from './fingerprints.js'
import { execute, resolveSafeDepMounts } from './sandbox.js'
import { effectiveMemoryHeadroom } from './admission.js'
import {
  charge,
  measureVerifyCharges,
  memoryAvailable,
  readPsiMemory,
  reconfirmVerifyCharges,
  sandwichChargeCredits,
  verifier,
  verifierCgroupBounds,
  type Charge,
} from './resources.js'

// Exported for direct unit testing so fallback charge reconstruction stays provably aligned
// with HostManager (including pending multiplexed lanes and hardLimit for monotonic adaptive commit).
export function buildFallbackHostCharges(
  db: Store,
  now = Date.now(),
  readCharge: (reserved: number, group: string, writer: boolean, starting: boolean) => Charge = charge,
): Charge[] {
  return db.hosts().map((h) => {
    const res = h.base + Math.max(0, h.used - 1) * h.extra
    const hardLimit = h.base + Math.max(0, h.width - 1) * h.extra
    const c = readCharge(res, h.group_id ?? '', !!h.writer, h.state === 'starting')
    c.id = h.id
    c.hardLimit = hardLimit
    // Without HostManager's live rolling peak history, bound recentPeak conservatively to
    // hardLimit so standalone fallback verification NEVER undercharges live adaptive accounting.
    c.recentPeak = hardLimit
    c.activeLaneFloorMiB = Math.max(0, h.used - 1) * h.extra
    if (h.width > 1 && h.used > 0) {
      const openRows = db.rows(
        `SELECT ha.attempt, json_extract(o.job, '$.admittedIncrement') AS inc
         FROM host_attempts ha
         JOIN dispatch_outbox o ON o.attempt_id = ha.attempt
         WHERE ha.host = ? AND ha.closed = 0`,
        h.id,
      ) as { attempt: string; inc: number | null }[]
      let pendingLaneMiB = 0
      for (const orow of openRows) {
        const att = String(orow.attempt)
        const inc =
          orow.inc !== null && orow.inc !== undefined
            ? Number(orow.inc)
            : att !== h.id
              ? h.extra
              : 0
        if (inc <= 0) continue
        const claimFile = join(dir(att), 'claimed')
        if (!existsSync(claimFile)) {
          pendingLaneMiB += inc
        } else {
          try {
            if (now - statSync(claimFile).mtimeMs < 5000) pendingLaneMiB += inc
          } catch {
            pendingLaneMiB += inc
          }
        }
      }
      if (pendingLaneMiB > 0) c.pendingLaneMiB = pendingLaneMiB
    }
    return c
  })
}

const fallbackVerifyCharges = new Map<string, { charge: Charge; key?: string }>()
import { loadCached } from './registry.js'
import { RESOURCE_PREFIX_BY_KIND } from './resource-cleanup.js'
export { safeRemoveIntegrationResourceAsync, safeRemoveIntegrationResourceSync } from './resource-cleanup.js'
import type { Store, Task } from './storage/store.js'
import type { Config, Job, Repo } from './types.js'

const DETERMINISTIC_ENV = {
  GIT_AUTHOR_DATE: '1970-01-01T00:00:00Z',
  GIT_COMMITTER_DATE: '1970-01-01T00:00:00Z',
}

// Tracks integrations actively executing in this process so crash recovery never touches live work.
const activeIntegrations = new Set<string>()

export type MergeState =
  | 'none'
  | 'pending'
  | 'applying'
  | 'merged'
  | 'skipped'
  | 'unknown'
  | 'reconcile'

export type IntegrateResult = {
  run: string
  integrationId?: string
  integrated: boolean
  branch?: string
  internalRef?: string
  commit?: string
  verifiedCandidateOid?: string
  merged?: boolean
  mergeState?: MergeState
  mergeSkippedReason?: string
  reusedExistingRef?: boolean
  refOwned?: boolean
  reconciledByOperator?: boolean
  conflict?: boolean
  files?: string[]
  conflictTasks?: { left: string[]; right: string }
  verified?: boolean
  verifyRef?: string
  fault?: string
  reason?: string
  tasks: string[]
}

export type IntegrateOptions = {
  merge?: boolean
  expectedEpoch?: number
  reqKey?: string
  reqDigest?: string
  configProvider?: () => Config
  reserveVerifyMemory?: (miB: number, signal: AbortSignal, key?: string) => Promise<() => void>
  availableMemoryMiB?: () => number
}

// O(log N + K) prefix enumeration on lexicographically sorted path arrays (P2-03).
function lowerBound(sorted: string[], prefix: string): number {
  let lo = 0
  let hi = sorted.length
  while (lo < hi) {
    const mid = (lo + hi) >>> 1
    if (sorted[mid] < prefix) lo = mid + 1
    else hi = mid
  }
  return lo
}

function forEachWithPrefix(sorted: string[], prefix: string, fn: (item: string) => void) {
  for (let i = lowerBound(sorted, prefix); i < sorted.length && sorted[i].startsWith(prefix); i++) {
    fn(sorted[i])
  }
}

function hasWithPrefix(sorted: string[], prefix: string): boolean {
  const i = lowerBound(sorted, prefix)
  return i < sorted.length && sorted[i].startsWith(prefix)
}

function verifyGrantSnapshot(repo: Repo): string {
  return hash(
    stable({
      path: repo.path,
      write: repo.write,
      verify: repo.verify ?? [],
      toolDirs: [...(repo.toolDirs ?? [])].sort(),
      deps: [...(repo.deps ?? [])].sort(),
      cacheVerification: !!repo.cacheVerification,
    }),
  )
}

// Shared strict eligibility check for removing temporary `integrate-*` Git worktrees (P0-01, P0-02, P0-03).
// - Enforces non-symlink physical directory strictly inside canonical `state/worktrees/integrate-*`.
// - Crash recovery & 1h orphan sweep (`allowLiveVerifierArtifacts: false`):
//   Requires non-empty `expectedCommit`, valid origin repo + common identity, registered unlocked
//   detached worktree at `expectedCommit`, ZERO assume-unchanged/skip-worktree flags, ZERO
//   tracked/staged/untracked/ignored changes, and uses `git worktree remove` WITHOUT `--force`!
// - Live in-process Phase 2 `finally` (`allowLiveVerifierArtifacts: true`):
//   Still verifies containment, non-symlink, unlocked detached worktree at `expectedCommit`, tries
//   non-force `git worktree remove` first, and falls back to single `--force` ONLY for ephemeral
//   sandboxed verification artifacts created moments earlier in the same call.
export function safeRemoveIntegrateWorktree(
  repoPath: string | undefined,
  repoCommon: string | undefined,
  tmpTree: string,
  opts: {
    expectedCommit?: string
    expectedIdentity?: string
    allowLiveVerifierArtifacts?: boolean
    alreadyLocked?: boolean
  } = {},
): boolean {
  const wtRoot = join(state, 'worktrees')
  if (!existsSync(wtRoot)) return !existsSync(tmpTree)
  let canonicalWtRoot: string
  try {
    canonicalWtRoot = realpathSync(wtRoot)
  } catch {
    return false
  }
  const st = lstatSync(tmpTree, { throwIfNoEntry: false })
  if (!st) return true
  // P0-01: NEVER follow symlinks or touch non-directory entries!
  if (st.isSymbolicLink() || !st.isDirectory()) return false
  let realTmp: string
  try {
    realTmp = realpathSync(tmpTree)
  } catch {
    return false
  }
  if (
    realTmp !== tmpTree ||
    dirname(realTmp) !== canonicalWtRoot ||
    !basename(realTmp).startsWith('integrate-')
  ) {
    return false
  }
  if (opts.expectedIdentity) {
    try {
      if (identity(realTmp) !== opts.expectedIdentity) return false
    } catch {
      return false
    }
  }
  if (!existsSync(join(realTmp, '.git'))) {
    // Non-Git directory: only remove if truly empty.
    try {
      if (readdirSync(realTmp).length === 0) {
        rmdirSync(realTmp)
        return true
      }
    } catch {}
    return false
  }
  // P0-02: Non-live cleanup (recovery / orphan sweep) MUST have a persisted expectedCommit!
  if (!opts.allowLiveVerifierArtifacts && !opts.expectedCommit) return false
  if (!repoPath || !existsSync(repoPath) || gitState(repoPath) !== 'VALID') return false
  const shared = common(repoPath)
  const sharedId = identity(shared)
  if (repoCommon && sharedId !== repoCommon) return false

  const runRemove = () => {
    if (identity(common(realTmp)) !== sharedId) return false
    const wtEntry = listWorktrees(repoPath).find((w) => w.path === realTmp)
    if (!wtEntry || wtEntry.locked || wtEntry.branch) return false
    if (opts.expectedCommit && wtEntry.head !== opts.expectedCommit) return false
    // P0-02 & P0-03: ALWAYS check special index flags AND physical POSIX permissions (independent
    // of core.filemode!) before removing ANY integrate worktree!
    if (!hasSpecialGitIndexFlags(realTmp).ok) return false
    if (opts.expectedCommit && !verifyPhysicalModesSync(realTmp, opts.expectedCommit).ok) return false
    if (!opts.allowLiveVerifierArtifacts) {
      // Strict cleanliness check: ANY tracked, mode, staged, untracked, or ignored file preserves the worktree!
      const dirty = git(
        realTmp,
        '-c',
        'core.filemode=true',
        'status',
        '--porcelain',
        '--ignored=matching',
        '--untracked-files=all',
        '-z',
      )
      if (dirty.length > 0) return false
      const rm = spawnSync('git', ['-C', repoPath, 'worktree', 'remove', realTmp], {
        encoding: 'utf8',
        env: gitEnv(),
      })
      return rm.status === 0
    }
    // Live Phase 2 cleanup: ONLY gitignored ephemeral verifier cache files may be removed via `--force`!
    // ANY tracked edit, mode/exec-bit change (independent of core.filemode!), staged edit, or
    // non-ignored untracked file preserves the worktree!
    if (opts.expectedCommit) {
      const trackedDiff = git(
        realTmp,
        '-c',
        'core.filemode=true',
        'diff',
        '--no-ext-diff',
        '--no-textconv',
        '--no-renames',
        '--name-only',
        '-z',
        opts.expectedCommit,
      )
      const stagedDiff = git(
        realTmp,
        '-c',
        'core.filemode=true',
        'diff',
        '--cached',
        '--no-ext-diff',
        '--no-textconv',
        '--no-renames',
        '--name-only',
        '-z',
        opts.expectedCommit,
      )
      if (trackedDiff.length > 0 || stagedDiff.length > 0) return false
      if (!verifyPhysicalModesSync(realTmp, opts.expectedCommit).ok) return false
    }
    const nonIgnoredOthers = git(realTmp, 'ls-files', '--others', '--exclude-standard', '-z')
    if (nonIgnoredOthers.length > 0) return false
    const rmClean = spawnSync('git', ['-C', repoPath, 'worktree', 'remove', realTmp], {
      encoding: 'utf8',
      env: gitEnv(),
    })
    if (rmClean.status === 0) return true
    const rmForce = spawnSync('git', ['-C', repoPath, 'worktree', 'remove', '--force', realTmp], {
      encoding: 'utf8',
      env: gitEnv(),
    })
    return rmForce.status === 0
  }

  if (opts.alreadyLocked) {
    try {
      return runRemove()
    } catch {
      return false
    }
  }
  const rmFd = kernelLock(join(state, 'lock-' + hash('git-admin:' + sharedId)), 90)
  try {
    return runRemove()
  } catch {
    return false
  } finally {
    closeSync(rmFd)
  }
}

// P2-03: Non-blocking async variant of `safeRemoveIntegrateWorktree` for live Phase 2 `finally`
// cleanup so deleting large (512–2048 file) candidate verification worktrees never stalls the scheduler!
export async function safeRemoveIntegrateWorktreeAsync(
  repoPath: string | undefined,
  repoCommon: string | undefined,
  tmpTree: string,
  opts: {
    expectedCommit?: string
    expectedIdentity?: string
    allowLiveVerifierArtifacts?: boolean
  } = {},
): Promise<boolean> {
  const wtRoot = join(state, 'worktrees')
  if (!existsSync(wtRoot)) return !existsSync(tmpTree)
  let canonicalWtRoot: string
  try {
    canonicalWtRoot = realpathSync(wtRoot)
  } catch {
    return false
  }
  const st = lstatSync(tmpTree, { throwIfNoEntry: false })
  if (!st) return true
  if (st.isSymbolicLink() || !st.isDirectory()) return false
  let realTmp: string
  try {
    realTmp = realpathSync(tmpTree)
  } catch {
    return false
  }
  if (
    realTmp !== tmpTree ||
    dirname(realTmp) !== canonicalWtRoot ||
    !basename(realTmp).startsWith('integrate-')
  ) {
    return false
  }
  if (opts.expectedIdentity) {
    try {
      if (identity(realTmp) !== opts.expectedIdentity) return false
    } catch {
      return false
    }
  }
  if (!existsSync(join(realTmp, '.git'))) {
    try {
      if (readdirSync(realTmp).length === 0) {
        rmdirSync(realTmp)
        return true
      }
    } catch {}
    return false
  }
  if (!opts.allowLiveVerifierArtifacts && !opts.expectedCommit) return false
  if (!repoPath || !existsSync(repoPath) || gitState(repoPath) !== 'VALID') return false
  const shared = common(repoPath)
  const sharedId = identity(shared)
  if (repoCommon && sharedId !== repoCommon) return false

  return await withGitAdminLockAsync(
    sharedId,
    async () => {
      try {
        if (identity(common(realTmp)) !== sharedId) return false
        const wtEntry = listWorktrees(repoPath).find((w) => w.path === realTmp)
        if (!wtEntry || wtEntry.locked || wtEntry.branch) return false
        if (opts.expectedCommit && wtEntry.head !== opts.expectedCommit) return false
        if (!(await hasSpecialGitIndexFlagsAsync(realTmp)).ok) return false
        if (
          opts.expectedCommit &&
          !(await verifyPhysicalModesAsync(realTmp, opts.expectedCommit)).ok
        ) {
          return false
        }
        if (!opts.allowLiveVerifierArtifacts) {
          const dirty = await spawnGitStrictAsync([
            '-C',
            realTmp,
            '-c',
            'core.filemode=true',
            'status',
            '--porcelain',
            '--ignored=matching',
            '--untracked-files=all',
            '-z',
          ])
          if (dirty.length > 0) return false
          const rmRes = await spawnGitAsync(['-C', repoPath, 'worktree', 'remove', realTmp])
          return rmRes.status === 0 && rmRes.signal === null
        }
        if (opts.expectedCommit) {
          const [trackedDiff, stagedDiff] = await Promise.all([
            spawnGitStrictAsync([
              '-C',
              realTmp,
              '-c',
              'core.filemode=true',
              'diff',
              '--no-ext-diff',
              '--no-textconv',
              '--no-renames',
              '--name-only',
              '-z',
              opts.expectedCommit,
            ]),
            spawnGitStrictAsync([
              '-C',
              realTmp,
              '-c',
              'core.filemode=true',
              'diff',
              '--cached',
              '--no-ext-diff',
              '--no-textconv',
              '--no-renames',
              '--name-only',
              '-z',
              opts.expectedCommit,
            ]),
          ])
          if (trackedDiff.length > 0 || stagedDiff.length > 0) return false
        }
        const nonIgnoredOthers = await spawnGitStrictAsync([
          '-C',
          realTmp,
          'ls-files',
          '--others',
          '--exclude-standard',
          '-z',
        ])
        if (nonIgnoredOthers.length > 0) return false
        const rmClean = await spawnGitAsync(['-C', repoPath, 'worktree', 'remove', realTmp])
        if (rmClean.status === 0 && rmClean.signal === null) return true
        const rmForce = await spawnGitAsync([
          '-C',
          repoPath,
          'worktree',
          'remove',
          '--force',
          realTmp,
        ])
        return rmForce.status === 0 && rmForce.signal === null
      } catch {
        return false
      }
    },
    90,
  )
}

const yieldImmediate = () => new Promise<void>((r) => setImmediate(r))

function spawnGitAsync(
  args: string[],
  opts: { cwd?: string; env?: NodeJS.ProcessEnv; input?: Buffer | string; timeoutMs?: number } = {},
): Promise<{ status: number | null; signal: NodeJS.Signals | null; stdout: Buffer; stderr: string }> {
  return new Promise((resolvePromise, rejectPromise) => {
    const child = spawn('git', args, {
      cwd: opts.cwd,
      env: opts.env ?? gitEnv(),
      stdio: [opts.input !== undefined ? 'pipe' : 'ignore', 'pipe', 'pipe'],
    })
    const outChunks: Buffer[] = []
    const errChunks: Buffer[] = []
    let timedOut = false
    const timer = setTimeout(() => {
      timedOut = true
      try {
        child.kill('SIGKILL')
      } catch {}
    }, opts.timeoutMs ?? 60000)
    timer.unref?.()
    child.on('error', (e) => {
      clearTimeout(timer)
      rejectPromise(e)
    })
    child.once('spawn', () => {
      child.stdout?.on('data', (c: Buffer) => outChunks.push(c))
      child.stderr?.on('data', (c: Buffer) => errChunks.push(c))
      if (opts.input !== undefined && child.stdin) {
        child.stdin.on('error', () => {})
        child.stdin.end(opts.input)
      }
    })
    child.on('close', (status, signal) => {
      clearTimeout(timer)
      if (timedOut) {
        rejectPromise(Error('git ' + args.slice(0, 4).join(' ') + ' timed out'))
        return
      }
      resolvePromise({
        status,
        signal,
        stdout: Buffer.concat(outChunks),
        stderr: Buffer.concat(errChunks).toString('utf8'),
      })
    })
  })
}

// P1-04: Strict Git query wrapper — EVERY command proving zero diffs/cleanliness or reading
// authoritative Git state MUST prove `status === 0 && signal === null` before trusting stdout!
async function spawnGitStrictAsync(
  args: string[],
  opts: { cwd?: string; env?: NodeJS.ProcessEnv; input?: Buffer | string; timeoutMs?: number } = {},
): Promise<Buffer> {
  const res = await spawnGitAsync(args, opts)
  check(
    res.status === 0 && res.signal === null,
    'Git inspection failed (' +
      args.slice(0, 4).join(' ') +
      ', status=' +
      String(res.status) +
      (res.signal ? ', signal=' + res.signal : '') +
      '): ' +
      res.stderr.trim().slice(0, 300),
  )
  return res.stdout
}

// P2-01: Safe, identity-verified, containment-checked cleanup for persisted `integration_resources`
// (`vexec-*` verification sandbox directories and `vidx-*` isolated Git index files).
export type IntegrationResourceRow = {
  path: string
  integration_id: string
  verify_id: string
  resource_kind: string
  resource_identity: string | null
  cleanup_state: string
  claim_path?: string | null
}

const INTEGRATION_CLAIM_NAME_RE = /^\.rm-[0-9a-f-]{36}$/

// P1-02: Crash-safe persistent `active -> claiming -> claimed -> removed | preserved` deletion
// protocol for `integration_resources`! Persists `claim_path` BEFORE atomic rename so SIGKILL
// between `rename(res, .rm-<uuid>)` and `rm(.rm-<uuid>)` is 100% recovered without leaks or
// premature `removed` DB accounting!
// P1-04: Verify an interrupted `'inspection_pending'` `verify_exec_dir` is 100% free of
// unexpected files, tracked diffs, or mode changes before allowing recovery/GC to delete it!
function isInspectionPendingExecDirCleanSync(db: Store, r: IntegrationResourceRow): boolean {
  if (r.resource_kind !== 'verify_exec_dir') return true
  if (!existsSync(r.path)) return true
  const intRow = db.row(
    'SELECT repo_path, repo_common, candidate_tree FROM integrations WHERE id=?',
    r.integration_id,
  )
  if (!intRow?.repo_path || !intRow?.candidate_tree || !existsSync(intRow.repo_path)) return false
  let shared: string
  try {
    shared = common(intRow.repo_path)
    if (intRow.repo_common && identity(shared) !== intRow.repo_common) return false
  } catch {
    return false
  }
  const idxRow = db.row(
    "SELECT path FROM integration_resources WHERE integration_id=? AND verify_id=? AND resource_kind='verify_index_dir'",
    r.integration_id,
    r.verify_id,
  )
  const vIdxFile = idxRow?.path ? join(idxRow.path, 'index') : ''
  if (!vIdxFile || !existsSync(vIdxFile)) return false
  const env = { ...gitEnv(), GIT_INDEX_FILE: vIdxFile }
  try {
    const others = spawnSync(
      'git',
      [
        '--git-dir=' + shared,
        '--work-tree=' + r.path,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'ls-files',
        '--others',
        '-z',
      ],
      { env, timeout: 15000 },
    )
    if (others.status !== 0 || others.signal !== null) return false
    const untracked = splitRawNulBuffers(others.stdout ?? Buffer.alloc(0)).map((b) =>
      decodeStrictUtf8Path(b),
    )
    if (untracked.some((p) => p !== '.git')) return false
    const diff = spawnSync(
      'git',
      [
        '--git-dir=' + shared,
        '--work-tree=' + r.path,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        '-c',
        'core.filemode=true',
        'diff-files',
        '--no-ext-diff',
        '--no-textconv',
        '--no-renames',
        '--name-only',
        '-z',
      ],
      { env, timeout: 15000 },
    )
    if (diff.status !== 0 || diff.signal !== null) return false
    if ((diff.stdout?.length ?? 0) > 0) return false
    return true
  } catch {
    return false
  }
}

export function removePersistedIntegrationResourceSync(
  db: Store,
  r: IntegrationResourceRow,
): boolean {
  const spec = RESOURCE_PREFIX_BY_KIND[r.resource_kind]
  if (!spec) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  if (r.cleanup_state === 'inspection_pending' && !isInspectionPendingExecDirCleanSync(db, r)) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return false
  }
  const tmpRoot = join(state, 'tmp')
  let canonicalTmpRoot: string | null = null
  if (existsSync(tmpRoot)) {
    try {
      canonicalTmpRoot = realpathSync(tmpRoot)
    } catch {
      canonicalTmpRoot = null
    }
  }
  const cleanClaim = (claimPath: string): { done: boolean; exists: boolean } => {
    if (!canonicalTmpRoot) return { done: !existsSync(claimPath), exists: existsSync(claimPath) }
    const cSt = lstatSync(claimPath, { throwIfNoEntry: false })
    if (!cSt) return { done: true, exists: false }
    if (!r.resource_identity || !r.resource_identity.trim()) return { done: false, exists: true }
    if (cSt.isSymbolicLink() || (spec.isDir ? !cSt.isDirectory() : !cSt.isFile())) {
      return { done: false, exists: true }
    }
    let realClaim: string
    try {
      realClaim = realpathSync(claimPath)
    } catch {
      return { done: false, exists: true }
    }
    if (
      realClaim !== claimPath ||
      dirname(realClaim) !== canonicalTmpRoot ||
      !INTEGRATION_CLAIM_NAME_RE.test(basename(realClaim))
    ) {
      return { done: false, exists: true }
    }
    try {
      if (identity(realClaim) !== r.resource_identity) {
        if (!existsSync(r.path)) {
          try {
            renameSync(realClaim, r.path)
          } catch {}
        }
        return { done: false, exists: existsSync(realClaim) }
      }
      if (spec.isDir) rmSync(realClaim, { recursive: true, force: true })
      else unlinkSync(realClaim)
      const stillThere = existsSync(realClaim)
      return { done: !stillThere, exists: stillThere }
    } catch {
      return { done: false, exists: existsSync(claimPath) }
    }
  }

  // Step 1: Finish any persisted prior `claim_path` from an interrupted `claiming`/`claimed` crash!
  if (r.claim_path) {
    const prev = cleanClaim(r.claim_path)
    if (!prev.done) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
        prev.exists ? r.claim_path : null,
        Date.now(),
        r.path,
      )
      return false
    }
    db.exec('UPDATE integration_resources SET claim_path=NULL,updated=? WHERE path=?', Date.now(), r.path)
  }

  // Step 2: Check original `r.path`. Only mark `removed` when BOTH `r.path` AND `claim_path` are gone!
  const st = lstatSync(r.path, { throwIfNoEntry: false })
  if (!st) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return true
  }
  if (!canonicalTmpRoot || !r.resource_identity || !r.resource_identity.trim() || st.isSymbolicLink() || (spec.isDir ? !st.isDirectory() : !st.isFile())) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  let realRes: string
  try {
    realRes = realpathSync(r.path)
  } catch {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  if (
    realRes !== r.path ||
    dirname(realRes) !== canonicalTmpRoot ||
    !basename(realRes).startsWith(spec.prefix)
  ) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  try {
    if (identity(realRes) !== r.resource_identity) {
      db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
      return false
    }
  } catch {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }

  // Step 3: Persist `claiming` + `claim_path` BEFORE atomic `renameSync`!
  const claimPath = join(canonicalTmpRoot, '.rm-' + randomUUID())
  db.exec(
    "UPDATE integration_resources SET claim_path=?,cleanup_state='claiming',updated=? WHERE path=?",
    claimPath,
    Date.now(),
    r.path,
  )
  try {
    renameSync(realRes, claimPath)
  } catch (e: any) {
    if (e?.code === 'ENOENT' && !existsSync(r.path) && !existsSync(claimPath)) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
        Date.now(),
        r.path,
      )
      return true
    }
    db.exec(
      "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
      existsSync(claimPath) ? claimPath : null,
      Date.now(),
      r.path,
    )
    return false
  }

  // Step 4: Persist `claimed`, re-verify identity on `claimPath`, and remove!
  db.exec(
    "UPDATE integration_resources SET cleanup_state='claimed',updated=? WHERE path=?",
    Date.now(),
    r.path,
  )
  const cleaned = cleanClaim(claimPath)
  if (cleaned.done && !existsSync(r.path) && !existsSync(claimPath)) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return true
  }
  db.exec(
    "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
    cleaned.exists ? claimPath : null,
    Date.now(),
    r.path,
  )
  return false
}

export async function removePersistedIntegrationResourceAsync(
  db: Store,
  r: IntegrationResourceRow,
): Promise<boolean> {
  const spec = RESOURCE_PREFIX_BY_KIND[r.resource_kind]
  if (!spec) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  if (r.cleanup_state === 'inspection_pending' && !isInspectionPendingExecDirCleanSync(db, r)) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return false
  }
  const tmpRoot = join(state, 'tmp')
  let canonicalTmpRoot: string | null = null
  if (existsSync(tmpRoot)) {
    try {
      canonicalTmpRoot = realpathSync(tmpRoot)
    } catch {
      canonicalTmpRoot = null
    }
  }
  const cleanClaimAsync = async (claimPath: string): Promise<{ done: boolean; exists: boolean }> => {
    if (!canonicalTmpRoot) return { done: !existsSync(claimPath), exists: existsSync(claimPath) }
    const cSt = lstatSync(claimPath, { throwIfNoEntry: false })
    if (!cSt) return { done: true, exists: false }
    if (!r.resource_identity || !r.resource_identity.trim()) return { done: false, exists: true }
    if (cSt.isSymbolicLink() || (spec.isDir ? !cSt.isDirectory() : !cSt.isFile())) {
      return { done: false, exists: true }
    }
    let realClaim: string
    try {
      realClaim = realpathSync(claimPath)
    } catch {
      return { done: false, exists: true }
    }
    if (
      realClaim !== claimPath ||
      dirname(realClaim) !== canonicalTmpRoot ||
      !INTEGRATION_CLAIM_NAME_RE.test(basename(realClaim))
    ) {
      return { done: false, exists: true }
    }
    try {
      if (identity(realClaim) !== r.resource_identity) {
        if (!existsSync(r.path)) {
          try {
            await rename(realClaim, r.path)
          } catch {}
        }
        return { done: false, exists: existsSync(realClaim) }
      }
      if (spec.isDir) await rm(realClaim, { recursive: true, force: true })
      else await unlink(realClaim)
      const stillThere = existsSync(realClaim)
      return { done: !stillThere, exists: stillThere }
    } catch {
      return { done: false, exists: existsSync(claimPath) }
    }
  }

  if (r.claim_path) {
    const prev = await cleanClaimAsync(r.claim_path)
    if (!prev.done) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
        prev.exists ? r.claim_path : null,
        Date.now(),
        r.path,
      )
      return false
    }
    db.exec('UPDATE integration_resources SET claim_path=NULL,updated=? WHERE path=?', Date.now(), r.path)
  }

  const st = lstatSync(r.path, { throwIfNoEntry: false })
  if (!st) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return true
  }
  if (!canonicalTmpRoot || !r.resource_identity || !r.resource_identity.trim() || st.isSymbolicLink() || (spec.isDir ? !st.isDirectory() : !st.isFile())) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  let realRes: string
  try {
    realRes = realpathSync(r.path)
  } catch {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  if (
    realRes !== r.path ||
    dirname(realRes) !== canonicalTmpRoot ||
    !basename(realRes).startsWith(spec.prefix)
  ) {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }
  try {
    if (identity(realRes) !== r.resource_identity) {
      db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
      return false
    }
  } catch {
    db.exec("UPDATE integration_resources SET cleanup_state='preserved',claim_path=NULL,updated=? WHERE path=?", Date.now(), r.path)
    return false
  }

  const claimPath = join(canonicalTmpRoot, '.rm-' + randomUUID())
  db.exec(
    "UPDATE integration_resources SET claim_path=?,cleanup_state='claiming',updated=? WHERE path=?",
    claimPath,
    Date.now(),
    r.path,
  )
  try {
    await rename(realRes, claimPath)
  } catch (e: any) {
    if (e?.code === 'ENOENT' && !existsSync(r.path) && !existsSync(claimPath)) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
        Date.now(),
        r.path,
      )
      return true
    }
    db.exec(
      "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
      existsSync(claimPath) ? claimPath : null,
      Date.now(),
      r.path,
    )
    return false
  }

  db.exec(
    "UPDATE integration_resources SET cleanup_state='claimed',updated=? WHERE path=?",
    Date.now(),
    r.path,
  )
  const cleaned = await cleanClaimAsync(claimPath)
  if (cleaned.done && !existsSync(r.path) && !existsSync(claimPath)) {
    db.exec(
      "UPDATE integration_resources SET cleanup_state='removed',claim_path=NULL,updated=? WHERE path=?",
      Date.now(),
      r.path,
    )
    return true
  }
  db.exec(
    "UPDATE integration_resources SET cleanup_state='preserved',claim_path=?,updated=? WHERE path=?",
    cleaned.exists ? claimPath : null,
    Date.now(),
    r.path,
  )
  return false
}

function cleanupIntegrationResourcesSync(db: Store, integrationId: string): 'none' | 'removed' | 'preserved' {
  const rows = db.rows(
    "SELECT * FROM integration_resources WHERE integration_id=? AND cleanup_state IN ('planned','active','claiming','claimed','inspection_pending') ORDER BY CASE WHEN resource_kind='verify_exec_dir' THEN 0 ELSE 1 END",
    integrationId,
  ) as IntegrationResourceRow[]
  if (rows.length === 0) {
    const anyRow = db.row(
      'SELECT count(*) AS total, sum(CASE WHEN cleanup_state != \'removed\' THEN 1 ELSE 0 END) AS pending FROM integration_resources WHERE integration_id=?',
      integrationId,
    )
    if (!anyRow || !anyRow.total) return 'none'
    return Number(anyRow.pending ?? 0) === 0 ? 'removed' : 'preserved'
  }
  let allRemoved = true
  for (const r of rows) {
    const ok = removePersistedIntegrationResourceSync(db, r)
    if (!ok) allRemoved = false
  }
  const rem =
    db.row(
      "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state != 'removed'",
      integrationId,
    )?.n ?? 0
  return allRemoved && rem === 0 ? 'removed' : 'preserved'
}

async function cleanupIntegrationResourcesAsync(
  db: Store,
  integrationId: string,
  preservePaths: Set<string> = new Set(),
): Promise<'none' | 'removed' | 'preserved'> {
  const rows = db.rows(
    "SELECT * FROM integration_resources WHERE integration_id=? AND cleanup_state IN ('planned','active','claiming','claimed','inspection_pending') ORDER BY CASE WHEN resource_kind='verify_exec_dir' THEN 0 ELSE 1 END",
    integrationId,
  ) as IntegrationResourceRow[]
  if (rows.length === 0) {
    const anyRow = db.row(
      'SELECT count(*) AS total, sum(CASE WHEN cleanup_state != \'removed\' THEN 1 ELSE 0 END) AS pending FROM integration_resources WHERE integration_id=?',
      integrationId,
    )
    if (!anyRow || !anyRow.total) return 'none'
    return Number(anyRow.pending ?? 0) === 0 ? 'removed' : 'preserved'
  }
  let allRemoved = true
  for (const r of rows) {
    if (preservePaths.has(r.path)) {
      allRemoved = false
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
        Date.now(),
        r.path,
      )
      continue
    }
    const ok = await removePersistedIntegrationResourceAsync(db, r)
    if (!ok) allRemoved = false
  }
  const rem =
    db.row(
      "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state != 'removed'",
      integrationId,
    )?.n ?? 0
  return allRemoved && rem === 0 ? 'removed' : 'preserved'
}

// P0-02 & P0-03: Verify physical POSIX file types and exec bits against raw-Buffer `git ls-tree -r -z`
// with strict UTF-8 path decoding, completely independent of `core.filemode`!
function parseStrictLsTreeEntries(raw: Buffer): { mode: string; rel: string }[] {
  const out: { mode: string; rel: string }[] = []
  for (const rec of splitRawNulBuffers(raw)) {
    const tab = rec.indexOf(9) // '\t'
    if (tab === -1) continue
    const mode = rec.subarray(0, 6).toString('ascii')
    const rel = decodeStrictUtf8Path(rec.subarray(tab + 1))
    out.push({ mode, rel })
  }
  return out
}

function verifyPhysicalModesSync(
  tmpTree: string,
  treeish: string,
): { ok: true } | { ok: false; reason: string } {
  try {
    const entries = parseStrictLsTreeEntries(gitRaw(tmpTree, 'ls-tree', '-r', '-z', treeish))
    for (const { mode, rel } of entries) {
      const st = lstatSync(join(tmpTree, rel), { throwIfNoEntry: false })
      if (!st) return { ok: false, reason: 'Tracked file missing in verification worktree: ' + rel }
      if (mode === '120000') {
        if (!st.isSymbolicLink()) return { ok: false, reason: 'Symlink type changed: ' + rel }
      } else if (mode === '100755') {
        if (!st.isFile() || st.isSymbolicLink() || (st.mode & 0o100) === 0) {
          return { ok: false, reason: 'Executable bit mismatch on verification worktree file: ' + rel }
        }
      } else if (mode === '100644') {
        if (!st.isFile() || st.isSymbolicLink() || (st.mode & 0o100) !== 0) {
          return { ok: false, reason: 'Unexpected executable permission on verification worktree file: ' + rel }
        }
      } else if (mode === '160000') {
        if (!st.isDirectory()) return { ok: false, reason: 'Submodule entry type changed: ' + rel }
      }
    }
    return { ok: true }
  } catch (e) {
    return { ok: false, reason: 'Physical mode verification failed: ' + err(e) }
  }
}

async function verifyPhysicalModesAsync(
  tmpTree: string,
  treeish: string,
  gitDirOverride?: string,
): Promise<{ ok: true } | { ok: false; reason: string }> {
  try {
    const lsArgs = gitDirOverride
      ? ['--git-dir=' + gitDirOverride, 'ls-tree', '-r', '-z', treeish]
      : ['-C', tmpTree, 'ls-tree', '-r', '-z', treeish]
    const raw = await spawnGitStrictAsync(lsArgs)
    const entries = parseStrictLsTreeEntries(raw)
    for (let i = 0; i < entries.length; i++) {
      if (i > 0 && i % 32 === 0) await yieldImmediate()
      const { mode, rel } = entries[i]
      let st
      try {
        st = await lstat(join(tmpTree, rel))
      } catch {
        st = undefined
      }
      if (!st) return { ok: false, reason: 'Tracked file missing in verification worktree: ' + rel }
      if (mode === '120000') {
        if (!st.isSymbolicLink()) return { ok: false, reason: 'Symlink type changed: ' + rel }
      } else if (mode === '100755') {
        if (!st.isFile() || st.isSymbolicLink() || (st.mode & 0o100) === 0) {
          return { ok: false, reason: 'Executable bit mismatch on verification worktree file: ' + rel }
        }
      } else if (mode === '100644') {
        if (!st.isFile() || st.isSymbolicLink() || (st.mode & 0o100) !== 0) {
          return { ok: false, reason: 'Unexpected executable permission on verification worktree file: ' + rel }
        }
      } else if (mode === '160000') {
        if (!st.isDirectory()) return { ok: false, reason: 'Submodule entry type changed: ' + rel }
      }
    }
    return { ok: true }
  } catch (e) {
    return { ok: false, reason: 'Physical mode verification failed: ' + err(e) }
  }
}

type EphemeralTreeEntryStat = {
  rel: string
  mode: string
  dev: bigint
  ino: bigint
  size: bigint
  posixMode: number
  mtimeNs: bigint
  ctimeNs: bigint
}

// P0-02 & P1-04: Verify isolated ephemeral verification sandbox (`verifyExecDir`) against
// `candidateTree` + pre-launch physical stats after the verifier process exits!
// - Rejects ANY tracked edit, permission change (independent of `core.filemode`), `ident`/`eol`
//   byte touch, or non-ignored untracked file (e.g. `target/not-ignored.txt`).
// - Fails closed if ANY Git inspection command exits non-zero or is terminated by a signal.
async function verifyExecDirIntegrityAsync(
  execDir: string,
  gitDirPath: string,
  idxPath: string,
  candidateTree: string,
  preStats: EphemeralTreeEntryStat[],
): Promise<{ ok: true } | { ok: false; reason: string }> {
  try {
    const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: idxPath }
    for (let i = 0; i < preStats.length; i++) {
      if (i > 0 && i % 32 === 0) await yieldImmediate()
      const expected = preStats[i]
      let st
      try {
        st = await lstat(join(execDir, expected.rel), { bigint: true })
      } catch {
        st = undefined
      }
      if (!st) {
        return {
          ok: false,
          reason: 'Integrated verifier deleted tracked source file: ' + expected.rel,
        }
      }
      if (
        st.dev !== expected.dev ||
        st.ino !== expected.ino ||
        st.size !== expected.size ||
        Number(st.mode) !== expected.posixMode ||
        st.mtimeNs !== expected.mtimeNs ||
        st.ctimeNs !== expected.ctimeNs
      ) {
        return {
          ok: false,
          reason: 'Integrated verifier modified source files (file or permissions): ' + expected.rel,
        }
      }
    }
    const modeCheck = await verifyPhysicalModesAsync(execDir, candidateTree, gitDirPath)
    if (!modeCheck.ok) {
      return {
        ok: false,
        reason: 'Integrated verifier modified source files (permissions): ' + modeCheck.reason,
      }
    }
    const [trackedDiff, nonIgnoredOthers] = await Promise.all([
      spawnGitStrictAsync(
        [
          '--git-dir=' + gitDirPath,
          '--work-tree=' + execDir,
          '-c',
          'core.hooksPath=/dev/null',
          '-c',
          'core.fsmonitor=false',
          '-c',
          'core.filemode=true',
          'diff-files',
          '--no-ext-diff',
          '--no-textconv',
          '--no-renames',
          '--name-only',
          '-z',
        ],
        { env: vIdxEnv },
      ),
      spawnGitStrictAsync(
        [
          '--git-dir=' + gitDirPath,
          '--work-tree=' + execDir,
          '-c',
          'core.hooksPath=/dev/null',
          '-c',
          'core.fsmonitor=false',
          'ls-files',
          '--others',
          '--exclude-standard',
          '-z',
        ],
        { env: vIdxEnv },
      ),
    ])
    if (trackedDiff.length > 0) {
      return { ok: false, reason: 'Integrated verifier modified source files (tracked)' }
    }
    if (nonIgnoredOthers.length > 0) {
      return { ok: false, reason: 'Integrated verifier modified source files (untracked files)' }
    }
    return { ok: true }
  } catch (e) {
    return { ok: false, reason: 'Verification sandbox integrity check failed: ' + err(e) }
  }
}

type VerifiedCheckpointInput = {
  task: Task
  base: string
  files: {
    path: string
    deleted?: boolean
    directory?: boolean
    mode?: number
    digest?: string
  }[]
}

// P0-01, P2-03, R54 P1-07/P2-12 & R55 P1-09/P2-15:
// - Descriptor-validated, `O_NONBLOCK | O_NOFOLLOW`, bounded async regular-file reader for CAS
//   blobs & staged files (NEVER blocks on a FIFO replacing a referenced CAS object!).
// - Off-thread Worker decoding, `JSON.parse()`, and manifest hashing for up to 64 MiB checkpoints!
const MAX_INTEGRATE_CAS_BLOB_BYTES = 256 * 1024 * 1024
const integrateSnapshotWorkerUrl = new URL('./snapshot-worker.js', import.meta.url)

async function readRegularFileNonBlockingAsync(
  filePath: string,
  maxBytes: number,
  label: string,
): Promise<Buffer> {
  let fh
  try {
    fh = await open(
      filePath,
      constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0),
    )
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
      throw Error('Missing ' + label)
    }
    throw e
  }
  try {
    const st = await fh.stat()
    check(st.isFile(), 'Non-regular file at ' + label)
    check(st.size <= maxBytes, label + ' exceeds size limit')
    const chunks: Buffer[] = []
    let total = 0
    const buf = Buffer.allocUnsafe(64 * 1024)
    let readOps = 0
    for (;;) {
      const toRead = Math.min(buf.length, Math.max(1, st.size - total + 1))
      const { bytesRead } = await fh.read(buf, 0, toRead, null)
      if (!bytesRead) break
      total += bytesRead
      check(total <= st.size && total <= maxBytes, label + ' grew while reading')
      chunks.push(Buffer.from(buf.subarray(0, bytesRead)))
      if (++readOps % 4 === 0) await new Promise<void>((r) => setImmediate(r))
    }
    check(total === st.size, label + ' truncated while reading')
    return chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, total)
  } finally {
    await fh.close().catch(() => {})
  }
}

export async function loadVerifiedCheckpointInputAsync(
  task: Task,
  liveSnap: { files: unknown[]; digest: string },
): Promise<VerifiedCheckpointInput> {
  check(
    task.work?.kind === 'git' && task.ref && task.expected,
    'Expected verified Git writer worktree',
  )
  const w = task.work
  const workerRes = await new Promise<{
    base: string
    files: VerifiedCheckpointInput['files']
    filesHash: string
  }>((resolve, reject) => {
    const worker = new Worker(integrateSnapshotWorkerUrl, {
      workerData: {
        mode: 'load-integrate-checkpoint',
        attemptId: task.ref,
        taskNodeId: task.node.id,
        expected: task.expected,
        workspace: w,
      },
    })
    let settled = false
    worker.once('message', (msg) => {
      if (settled) return
      settled = true
      resolve(msg)
    })
    worker.once('error', (errVal) => {
      if (settled) return
      settled = true
      reject(errVal)
    })
    worker.once('exit', (code) => {
      if (settled) return
      settled = true
      reject(Error('Checkpoint loader worker exited unexpectedly with code ' + code))
    })
  })
  check(liveSnap.digest === task.expected, 'Workspace changed after verification: ' + task.node.id)
  const liveFilesHash = await hashStableAsync(liveSnap.files)
  check(
    workerRes.filesHash === liveFilesHash,
    'Checkpoint manifest does not match verified workspace: ' + task.node.id,
  )
  return { task, base: workerRes.base, files: workerRes.files }
}

// P0-02: Deterministic Git blob OID matching Git's exact `blob <size>\0<bytes>` framing (SHA-1 or SHA-256).
function computeRawGitBlobOid(data: Buffer, oidLen: number): string {
  const algo = oidLen === 64 ? 'sha256' : 'sha1'
  return createHash(algo).update('blob ' + data.length + '\0').update(data).digest('hex')
}

// P0-03 & N10: Exclusive non-recursive creation for all 4 persisted integration resource root directories.
// On EEXIST, NEVER claims the pre-existing directory's inode — marks the planned row `preserved`
// (keeping `resource_identity=NULL`) and throws `RESOURCE_COLLISION`!
// On non-EEXIST failures where nothing exists on disk (e.g. ENOSPC/ENOENT), cleanly marks `removed`.
async function createExclusiveResourceDir(
  db: Store,
  integrationId: string,
  resPath: string,
  initialActiveState: 'active' | 'inspection_pending' = 'active',
): Promise<string> {
  try {
    await mkdir(resPath, { recursive: false, mode: 0o700 })
  } catch (e: any) {
    const pathExists = existsSync(resPath)
    db.tx(() => {
      db.exec(
        'UPDATE integration_resources SET cleanup_state=?,updated=? WHERE path=? AND resource_identity IS NULL',
        pathExists ? 'preserved' : 'removed',
        Date.now(),
        resPath,
      )
      if (pathExists) {
        db.exec(
          "UPDATE integrations SET cleanup_state='preserved',updated=? WHERE id=?",
          Date.now(),
          integrationId,
        )
      }
    })
    throw Error(
      (pathExists ? 'RESOURCE_COLLISION: refused to claim pre-existing' : 'RESOURCE_CREATE_FAILED: failed to create') +
        ' integration resource directory ' +
        resPath +
        ' (' +
        (e?.code ?? err(e)) +
        ')',
    )
  }
  const dirId = identity(resPath)
  db.exec(
    'UPDATE integration_resources SET resource_identity=?,cleanup_state=?,updated=? WHERE path=?',
    dirId,
    initialActiveState,
    Date.now(),
    resPath,
  )
  return dirId
}

type TreeEntry = { mode: string; type: string; oid: string }
type DirChainMeta = { dev: bigint; ino: bigint; ctimeNs: bigint; mtimeNs: bigint }

// P0-01 & A1/A2: Read immutable Git tree directly via raw-Buffer `ls-tree -r -z` with lossless UTF-8 decoding!
async function parseLsTreeStrictAsync(
  gitDirPath: string,
  treeish: string,
): Promise<Map<string, TreeEntry>> {
  const raw = await spawnGitStrictAsync(
    [
      '--git-dir=' + gitDirPath,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      'ls-tree',
      '-r',
      '-z',
      treeish,
    ],
    { env: gitEnv(), timeoutMs: 60000 },
  )
  const map = new Map<string, TreeEntry>()
  for (const recBuf of splitRawNulBuffers(raw)) {
    const tabIdx = recBuf.indexOf(0x09)
    check(tabIdx > 0, 'Malformed ls-tree record')
    const header = recBuf.subarray(0, tabIdx).toString('utf8')
    const path = decodeStrictUtf8Path(recBuf.subarray(tabIdx + 1))
    const parts = header.split(' ')
    check(parts.length === 3, 'Malformed ls-tree header: ' + header)
    const [mode, type, oid] = parts
    check(!map.has(path), 'Duplicate ls-tree path: ' + path)
    map.set(path, { mode, type, oid })
  }
  return map
}

// A3: Write staging file exclusively via `'wx+'` FD, bracket with `fstat1 -> readBack+SHA256 -> fstat2 -> lstat`!
async function writeAndVerifyStageFileAsync(
  stagedPath: string,
  blobData: Buffer,
  expectedDigest: string,
): Promise<CasFileMeta> {
  const fh = await open(stagedPath, 'wx+', 0o600)
  try {
    let written = 0
    while (written < blobData.length) {
      const { bytesWritten } = await fh.write(blobData, written, blobData.length - written, written)
      if (!bytesWritten) throw Error('Short write to staging file')
      written += bytesWritten
    }
    const preMeta = casMetaFromStat(await fh.stat({ bigint: true }))
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let pos = 0
    for (;;) {
      const { bytesRead } = await fh.read(buf, 0, buf.length, pos)
      if (!bytesRead) break
      sha.update(buf.subarray(0, bytesRead))
      pos += bytesRead
    }
    check(
      sha.digest('hex') === expectedDigest && pos === preMeta.curSize,
      'STAGING_TAMPER_DETECTED: staged file content mismatch immediately after write',
    )
    const postFdMeta = casMetaFromStat(await fh.stat({ bigint: true }))
    check(
      casMetaMatches(preMeta, postFdMeta),
      'STAGING_TAMPER_DETECTED: staged file mutated during write verification',
    )
    await fh.close()
    const pathSt = await lstat(stagedPath, { bigint: true })
    check(
      pathSt.isFile() && !pathSt.isSymbolicLink() && casMetaMatches(casMetaFromStat(pathSt), preMeta),
      'STAGING_TAMPER_DETECTED: staged file path replaced immediately after write',
    )
    return preMeta
  } catch (e) {
    try {
      await fh.close()
    } catch {}
    throw e
  }
}

async function captureDirChainMetaAsync(
  stageDir: string,
  relPaths: string[],
): Promise<Map<string, DirChainMeta>> {
  const dirs = new Set<string>([stageDir])
  for (const rel of relPaths) {
    let cur = dirname(join(stageDir, rel))
    while (cur.length >= stageDir.length && !dirs.has(cur)) {
      dirs.add(cur)
      if (cur === stageDir) break
      cur = dirname(cur)
    }
  }
  const meta = new Map<string, DirChainMeta>()
  for (const d of dirs) {
    const st = await lstat(d, { bigint: true })
    check(st.isDirectory() && !st.isSymbolicLink(), 'STAGING_TAMPER_DETECTED: non-directory in stage dir chain')
    meta.set(d, { dev: st.dev, ino: st.ino, ctimeNs: st.ctimeNs, mtimeNs: st.mtimeNs })
  }
  return meta
}

async function verifyDirChainUnchangedAsync(dirPreMeta: Map<string, DirChainMeta>): Promise<boolean> {
  for (const [d, pre] of dirPreMeta) {
    try {
      const st = await lstat(d, { bigint: true })
      if (
        !st.isDirectory() ||
        st.isSymbolicLink() ||
        st.dev !== pre.dev ||
        st.ino !== pre.ino ||
        st.ctimeNs !== pre.ctimeNs ||
        st.mtimeNs !== pre.mtimeNs
      ) {
        return false
      }
    } catch {
      return false
    }
  }
  return true
}

// P2-01: O(1)-process batched `--no-filters` raw blob importer for `.gitattributes` updates and
// symlinks! Uses safe flat filenames (`b-0`, `b-1`, ...) inside an exclusive tracked `rstage-*`
// directory, runs ONE `git hash-object -w --no-filters --stdin-paths`, and cryptographically
// verifies every returned OID against `expectedRawOid`!
async function batchHashRawBlobsAsync(
  db: Store,
  integrationId: string,
  gitDirPath: string,
  idxEnv: NodeJS.ProcessEnv,
  items: { logicalPath: string; data: Buffer; expectedRawOid: string }[],
): Promise<string[]> {
  if (items.length === 0) return []
  if (items.length === 1) {
    const item = items[0]
    const out = await spawnGitStrictAsync(
      [
        '--git-dir=' + gitDirPath,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'hash-object',
        '-w',
        '--no-filters',
        '--stdin',
      ],
      { env: idxEnv, input: item.data, timeoutMs: 30000 },
    )
    const oid = out.toString('utf8').trim()
    check(
      oid === item.expectedRawOid,
      'STAGING_TAMPER_DETECTED: raw blob OID mismatch for ' + item.logicalPath,
    )
    return [oid]
  }
  const tmpRoot = privateDir(join(state, 'tmp'))
  const rawStageDir = join(tmpRoot, 'rstage-' + id())
  const now = Date.now()
  db.exec(
    "INSERT OR REPLACE INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated,claim_path) VALUES(?,?,'','candidate_raw_stage_dir',NULL,'planned',?,?,NULL)",
    rawStageDir,
    integrationId,
    now,
    now,
  )
  let rawStageIdentity: string | null = null
  let preserveRawStage = false
  try {
    rawStageIdentity = await createExclusiveResourceDir(db, integrationId, rawStageDir)
    const relNames: string[] = []
    for (let i = 0; i < items.length; i++) {
      if (i > 0 && i % 32 === 0) await yieldImmediate()
      const name = 'b-' + i
      relNames.push(name)
      await writeFile(join(rawStageDir, name), items[i].data, { mode: 0o600 })
    }
    const hashOut = await spawnGitStrictAsync(
      [
        '--git-dir=' + gitDirPath,
        '--work-tree=' + rawStageDir,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'hash-object',
        '-w',
        '--no-filters',
        '--stdin-paths',
      ],
      { cwd: rawStageDir, env: idxEnv, input: relNames.join('\n') + '\n', timeoutMs: 60000 },
    )
    const oids = hashOut.toString('utf8').trim().split('\n').filter(Boolean)
    check(oids.length === items.length, 'git hash-object --no-filters OID count mismatch')
    for (let i = 0; i < items.length; i++) {
      if (oids[i] !== items[i].expectedRawOid) {
        preserveRawStage = true
        throw Error(
          'STAGING_TAMPER_DETECTED: raw blob OID (' +
            oids[i].slice(0, 12) +
            ') for ' +
            items[i].logicalPath +
            ' does not match verified CAS raw OID (' +
            items[i].expectedRawOid.slice(0, 12) +
            ')',
        )
      }
    }
    return oids
  } finally {
    const row = db.row('SELECT * FROM integration_resources WHERE path=?', rawStageDir) as
      | IntegrationResourceRow
      | undefined
    if (preserveRawStage) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
        Date.now(),
        rawStageDir,
      )
    } else if (row) {
      await removePersistedIntegrationResourceAsync(db, {
        ...row,
        resource_identity: row.resource_identity ?? rawStageIdentity,
      })
    }
  }
}

// P0-04, P1-01 & P2-02: Non-blocking, batched, path-aware candidate commit builder!
// - Reads EXCLUSIVELY from SHA-256-verified immutable CAS objects (NEVER live worktree bytes!).
// - Builds expected tree from immutable `base` (`ls-tree -r -z`), verifies `attrTree` `.gitattributes`
//   exactness (A2), uses FD-bracketed + directory-chain verification on `stageDir` so even 256+
//   `text=auto`/CRLF/`working-tree-encoding` files run in ONE `git hash-object` process (A3 & P2-02),
//   and cryptographically verifies complete written `tree` against `expectedTree` (P0-01 & A1/B1)!
async function buildCandidateCommitFromCasAsync(
  db: Store,
  integrationId: string,
  repoPath: string,
  gitDirPath: string,
  input: VerifiedCheckpointInput,
): Promise<string> {
  const { task, base, files: ckptFiles } = input
  if (!ckptFiles.length) return base

  const tmpRoot = privateDir(join(state, 'tmp'))
  const tmpIdxDir = join(tmpRoot, 'idx-' + id())
  const tmpIdx = join(tmpIdxDir, 'index')
  const stageDir = join(tmpRoot, 'stage-' + id())
  const idxEnv = { ...gitEnv(), GIT_INDEX_FILE: tmpIdx }

  const planNow = Date.now()
  db.tx(() => {
    db.exec(
      "INSERT OR REPLACE INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,?,'','candidate_stage_dir',NULL,'planned',?,?)",
      stageDir,
      integrationId,
      planNow,
      planNow,
    )
    db.exec(
      "INSERT OR REPLACE INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,?,'','candidate_index_dir',NULL,'planned',?,?)",
      tmpIdxDir,
      integrationId,
      planNow,
      planNow,
    )
    db.exec(
      "UPDATE integrations SET cleanup_state=CASE WHEN cleanup_state='preserved' THEN 'preserved' ELSE 'active' END,updated=? WHERE id=?",
      planNow,
      integrationId,
    )
  })

  let stageDirIdentity: string | null = null
  let tmpIdxDirIdentity: string | null = null
  let preserveStageDir = false
  let preserveIdxDir = false

  const runIdxGit = async (args: string[], stdin?: Buffer | string) => {
    const out = await spawnGitStrictAsync(
      ['-C', repoPath, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', ...args],
      { env: idxEnv, input: stdin, timeoutMs: 60000 },
    )
    return out.toString('utf8')
  }

  try {
    stageDirIdentity = await createExclusiveResourceDir(db, integrationId, stageDir)
    tmpIdxDirIdentity = await createExclusiveResourceDir(db, integrationId, tmpIdxDir)
    await runIdxGit(['read-tree', base])
    const zeroOid = '0'.repeat(base.length)

    // P0-01 & A1/B1: Read authoritative immutable `base` tree directly from Git object store
    // (NEVER trusting mutable `tmpIdx` to determine baseline entries!).
    const baseTreeMap = await parseLsTreeStrictAsync(gitDirPath, base)
    const baseSorted = [...baseTreeMap.keys()].sort()
    const expectedTree = new Map<string, TreeEntry>(baseTreeMap)

    const toRemove = new Set<string>()
    const regularBatch: {
      path: string
      gitMode: string
      digest: string
      expectedRawOid: string
      hasCr: boolean
      preMeta?: CasFileMeta
      data?: Buffer
    }[] = []
    const symlinkBatch: { path: string; data: Buffer; expectedRawOid: string }[] = []

    // Exact B1 order: (1) deleted -> (2) directory (A1 submodule guard) -> (3) regular/symlink files
    const deletedEntries = ckptFiles.filter((f) => f.deleted)
    const dirEntries = ckptFiles.filter((f) => !f.deleted && f.directory)
    const fileEntries = ckptFiles.filter((f) => !f.deleted && !f.directory)

    for (const f of deletedEntries) {
      toRemove.add(f.path)
      expectedTree.delete(f.path)
    }

    for (const f of dirEntries) {
      const baseEnt = baseTreeMap.get(f.path)
      if (baseEnt?.type === 'commit') {
        throw Error(
          'UNSUPPORTED_SUBMODULE_CHANGE: checkpoint reported directory entry at submodule gitlink "' +
            f.path +
            '"; refusing to delete or alter submodule',
        )
      }
      if (baseEnt?.type === 'blob') {
        toRemove.add(f.path)
        expectedTree.delete(f.path)
      }
    }

    for (let i = 0; i < fileEntries.length; i++) {
      if (i > 0 && i % 32 === 0) await yieldImmediate()
      const f = fileEntries[i]
      check(
        typeof f.digest === 'string' && /^[0-9a-f]{64}$/.test(f.digest) && typeof f.mode === 'number',
        'Invalid checkpoint file entry: ' + f.path,
      )
      const ftype = f.mode & 0o170000
      const casPath = join(state, 'objects', f.digest)
      // R55 P1-09: Nonblocking regular-file read (`O_NONBLOCK | O_NOFOLLOW` + `st.isFile()`) so a
      // FIFO replacing a CAS object fails closed immediately instead of hanging integration!
      const blobData = await readRegularFileNonBlockingAsync(
        casPath,
        MAX_INTEGRATE_CAS_BLOB_BYTES,
        'immutable checkpoint object for ' + f.path,
      )
      check(hash(blobData) === f.digest, 'Corrupt checkpoint CAS object for ' + f.path)

      if (ftype === 0o120000) {
        if (
          (f.path === '.gitattributes' || f.path.endsWith('/.gitattributes')) &&
          baseTreeMap.has(f.path)
        ) {
          toRemove.add(f.path)
        }
        symlinkBatch.push({
          path: f.path,
          data: blobData,
          expectedRawOid: computeRawGitBlobOid(blobData, base.length),
        })
      } else if (ftype === 0o100000) {
        const gitMode = (f.mode & 0o100) !== 0 ? '100755' : '100644'
        const expectedRawOid = computeRawGitBlobOid(blobData, base.length)
        const hasCr = blobData.includes(0x0d)
        const safeForStdinPaths = !/[\r\n]/.test(f.path) && !f.path.startsWith('"')
        if (safeForStdinPaths) {
          const stagedPath = join(stageDir, f.path)
          await mkdir(dirname(stagedPath), { recursive: true, mode: 0o700 })
          try {
            const preMeta = await writeAndVerifyStageFileAsync(stagedPath, blobData, f.digest)
            regularBatch.push({
              path: f.path,
              gitMode,
              digest: f.digest,
              expectedRawOid,
              hasCr,
              preMeta,
            })
          } catch (e) {
            preserveStageDir = true
            throw e
          }
        } else {
          regularBatch.push({
            path: f.path,
            gitMode,
            digest: f.digest,
            expectedRawOid,
            hasCr,
            data: blobData,
          })
        }
      } else {
        throw Error('Unsupported checkpoint entry mode for ' + f.path)
      }

      // Remove ancestor files (file -> dir) and descendant paths (dir -> file) in BOTH `toRemove` and `expectedTree`!
      let slash = f.path.indexOf('/')
      while (slash !== -1) {
        const parent = f.path.slice(0, slash)
        const ancBase = baseTreeMap.get(parent)
        if (ancBase?.type === 'commit') {
          throw Error(
            'UNSUPPORTED_SUBMODULE_CHANGE: checkpoint writes underneath submodule gitlink "' +
              parent +
              '"',
          )
        }
        if (baseTreeMap.has(parent)) toRemove.add(parent)
        expectedTree.delete(parent)
        slash = f.path.indexOf('/', slash + 1)
      }
      forEachWithPrefix(baseSorted, f.path + '/', (p) => {
        toRemove.add(p)
        expectedTree.delete(p)
      })
    }

    const toAdd: { path: string; gitMode: string; blobOid: string }[] = []

    // P1-06, N2, N4 & A2: Apply deletions + CAS-verified `.gitattributes` updates to `tmpIdx`,
    // freeze immutable `attrTree`, and VERIFY ALL `.gitattributes` entries in `attrTree` against
    // immutable `base` + `toRemove` + `attrUpdates` before using `--attr-source=<attrTree>`!
    if (toRemove.size > 0) {
      const rmLines = [...toRemove].map((p) => `0 ${zeroOid}\t${p}\0`).join('')
      await runIdxGit(['update-index', '-z', '--index-info'], rmLines)
    }
    const isGitAttributesPath = (p: string) => p === '.gitattributes' || p.endsWith('/.gitattributes')
    const expectedAttrEntries = new Map<string, { mode: string; oid: string }>()
    for (const [p, ent] of baseTreeMap) {
      if (isGitAttributesPath(p) && !toRemove.has(p)) {
        expectedAttrEntries.set(p, { mode: ent.mode, oid: ent.oid })
      }
    }
    const attrUpdates = regularBatch.filter((r) => isGitAttributesPath(r.path))
    if (attrUpdates.length > 0) {
      const rawAttrItems: { logicalPath: string; data: Buffer; expectedRawOid: string }[] = []
      for (const a of attrUpdates) {
        const rawBytes =
          a.data ??
          (await readRegularFileNonBlockingAsync(
            join(state, 'objects', a.digest),
            MAX_INTEGRATE_CAS_BLOB_BYTES,
            'checkpoint CAS object for ' + a.path,
          ))
        check(hash(rawBytes) === a.digest, 'Corrupt checkpoint CAS object for ' + a.path)
        rawAttrItems.push({ logicalPath: a.path, data: rawBytes, expectedRawOid: a.expectedRawOid })
      }
      const attrOids = await batchHashRawBlobsAsync(
        db,
        integrationId,
        gitDirPath,
        idxEnv,
        rawAttrItems,
      )
      const attrIdxLines: string[] = []
      for (let i = 0; i < attrUpdates.length; i++) {
        const a = attrUpdates[i]
        const oid = attrOids[i]
        attrIdxLines.push(`${a.gitMode} ${oid}\t${a.path}\0`)
        expectedAttrEntries.set(a.path, { mode: a.gitMode, oid })
      }
      await runIdxGit(['update-index', '-z', '--index-info'], attrIdxLines.join(''))
    }
    const attrTree = (await runIdxGit(['write-tree'])).trim()
    // A2: Verify complete set of `.gitattributes` entries inside `attrTree`!
    const actualAttrTreeMap = await parseLsTreeStrictAsync(gitDirPath, attrTree)
    const actualAttrEntries = new Map<string, TreeEntry>()
    for (const [p, ent] of actualAttrTreeMap) {
      if (isGitAttributesPath(p)) actualAttrEntries.set(p, ent)
    }
    let attrTreeOk = actualAttrEntries.size === expectedAttrEntries.size
    if (attrTreeOk) {
      for (const [p, exp] of expectedAttrEntries) {
        const act = actualAttrEntries.get(p)
        if (!act || act.type !== 'blob' || act.mode !== exp.mode || act.oid !== exp.oid) {
          attrTreeOk = false
          break
        }
      }
    }
    if (!attrTreeOk) {
      preserveStageDir = true
      preserveIdxDir = true
      throw Error(
        'CANDIDATE_TREE_MISMATCH: frozen attrTree .gitattributes entries deviate from verified base + checkpoint',
      )
    }

    if (regularBatch.length > 0) {
      // N5: Check repo `core.autocrlf` / `core.eol` ONCE + check ALL transforming attributes
      // (`filter`, `text`, `eol`, `crlf`, `ident`, `working-tree-encoding`) against immutable `attrTree`!
      const cfgAutoRes = await spawnGitAsync(
        ['--git-dir=' + gitDirPath, 'config', '--get', 'core.autocrlf'],
        { timeoutMs: 10000 },
      )
      const autoCrlfVal =
        cfgAutoRes.status === 0 ? cfgAutoRes.stdout.toString('utf8').trim().toLowerCase() : ''
      const repoAutoCrlfActive = Boolean(autoCrlfVal && autoCrlfVal !== 'false')
      const cfgEolRes = await spawnGitAsync(
        ['--git-dir=' + gitDirPath, 'config', '--get', 'core.eol'],
        { timeoutMs: 10000 },
      )
      const eolCfgVal =
        cfgEolRes.status === 0 ? cfgEolRes.stdout.toString('utf8').trim().toLowerCase() : ''
      const repoNonDefaultEol = Boolean(eolCfgVal && eolCfgVal !== 'lf' && eolCfgVal !== 'native')

      const attrInput = regularBatch.map((r) => r.path + '\0').join('')
      const attrOut = await spawnGitStrictAsync(
        [
          '--attr-source=' + attrTree,
          '--git-dir=' + gitDirPath,
          '--work-tree=' + stageDir,
          '-c',
          'core.hooksPath=/dev/null',
          'check-attr',
          '--stdin',
          '-z',
          'filter',
          'text',
          'eol',
          'crlf',
          'ident',
          'working-tree-encoding',
          '--',
        ],
        { cwd: stageDir, env: idxEnv, input: attrInput, timeoutMs: 30000 },
      )
      const attrTokens = attrOut.toString('utf8').split('\0')
      const hasIdentOrEncoding = new Set<string>()
      const hasCrlfAttr = new Set<string>()
      for (let i = 0; i + 2 < attrTokens.length; i += 3) {
        const p = attrTokens[i]
        const attrName = attrTokens[i + 1]
        const val = attrTokens[i + 2]
        if (val && val !== 'unspecified' && val !== 'unset' && val !== 'false') {
          if (attrName === 'filter') {
            throw Error(
              'UNSUPPORTED_GIT_FILTER: path ' +
                p +
                ' requires external Git filter driver "' +
                val +
                '"; refusing unsafe filter execution during integration',
            )
          }
          if (attrName === 'ident' || attrName === 'working-tree-encoding') {
            hasIdentOrEncoding.add(p)
          } else {
            hasCrlfAttr.add(p)
          }
        }
      }

      // P2-02 & A3: Batch ALL normal regular files into ONE `git --attr-source=<attrTree> hash-object -w --stdin-paths`
      // process, guarded by:
      // 1. Pre-captured FD-bracketed `preMeta` on every leaf file + full ancestor directory chain `(dev,ino,ctimeNs,mtimeNs)`;
      // 2. Cryptographic `actualOid === expectedRawOid` fast path for non-transforming files (including LF files under `* text=auto`!);
      // 3. Post-command directory-chain + leaf-stat + page-cache digest check for CRLF/ident/working-tree-encoding files
      //    (0 extra git processes when untampered; per-file CAS `--stdin` proof + `STAGING_TAMPER_DETECTED` on any change!).
      const stdinBatch = regularBatch.filter((r) => !r.data)
      if (stdinBatch.length > 0) {
        let dirPreMeta: Map<string, DirChainMeta>
        try {
          dirPreMeta = await captureDirChainMetaAsync(
            stageDir,
            stdinBatch.map((r) => r.path),
          )
        } catch (e) {
          preserveStageDir = true
          throw e
        }
        const pathList = stdinBatch.map((r) => r.path).join('\n') + '\n'
        const hashOut = await spawnGitStrictAsync(
          [
            '--attr-source=' + attrTree,
            '--git-dir=' + gitDirPath,
            '--work-tree=' + stageDir,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            'hash-object',
            '-w',
            '--stdin-paths',
          ],
          { cwd: stageDir, env: idxEnv, input: pathList, timeoutMs: 60000 },
        )
        const oids = hashOut.toString('utf8').trim().split('\n').filter(Boolean)
        check(oids.length === stdinBatch.length, 'git hash-object OID count mismatch')
        const dirsIntact = await verifyDirChainUnchangedAsync(dirPreMeta)

        for (let i = 0; i < stdinBatch.length; i++) {
          if (i > 0 && i % 64 === 0) await yieldImmediate()
          const item = stdinBatch[i]
          const actualOid = oids[i]
          check(/^[0-9a-f]{40,64}$/.test(actualOid), 'Unexpected git hash-object output')
          const mayTransform =
            hasIdentOrEncoding.has(item.path) ||
            (item.hasCr && (repoAutoCrlfActive || repoNonDefaultEol || hasCrlfAttr.has(item.path)))

          if (!mayTransform) {
            if (actualOid !== item.expectedRawOid) {
              preserveStageDir = true
              throw Error(
                'STAGING_TAMPER_DETECTED: imported Git blob OID (' +
                  actualOid.slice(0, 12) +
                  ') for ' +
                  item.path +
                  ' does not match verified CAS raw blob OID (' +
                  item.expectedRawOid.slice(0, 12) +
                  ')',
              )
            }
          } else {
            let fileIntact = false
            if (dirsIntact && item.preMeta) {
              const stagedPath = join(stageDir, item.path)
              try {
                const postSt = await lstat(stagedPath, { bigint: true })
                if (
                  postSt.isFile() &&
                  !postSt.isSymbolicLink() &&
                  casMetaMatches(casMetaFromStat(postSt), item.preMeta)
                ) {
                  const postBytes = await readRegularFileNonBlockingAsync(
                    stagedPath,
                    MAX_INTEGRATE_CAS_BLOB_BYTES,
                    'staged file for ' + item.path,
                  )
                  if (hash(postBytes) === item.digest) {
                    const postSt2 = await lstat(stagedPath, { bigint: true })
                    fileIntact =
                      postSt2.isFile() &&
                      !postSt2.isSymbolicLink() &&
                      casMetaMatches(casMetaFromStat(postSt2), item.preMeta)
                  }
                }
              } catch {
                fileIntact = false
              }
            }
            if (!fileIntact) {
              // Directory chain or staged leaf changed -> cryptographically recompute normalized OID
              // directly from immutable CAS bytes using the exact same `idxEnv` and immutable `attrTree`!
              const casBytes = await readRegularFileNonBlockingAsync(
                join(state, 'objects', item.digest),
                MAX_INTEGRATE_CAS_BLOB_BYTES,
                'checkpoint CAS object for ' + item.path,
              )
              check(hash(casBytes) === item.digest, 'Corrupt checkpoint CAS object for ' + item.path)
              const expectedNormOut = await spawnGitStrictAsync(
                [
                  '--attr-source=' + attrTree,
                  '--git-dir=' + gitDirPath,
                  '-c',
                  'core.hooksPath=/dev/null',
                  '-c',
                  'core.fsmonitor=false',
                  'hash-object',
                  '--path=' + item.path,
                  '--stdin',
                ],
                { env: idxEnv, input: casBytes, timeoutMs: 30000 },
              )
              const expectedNormOid = expectedNormOut.toString('utf8').trim()
              if (actualOid !== expectedNormOid) {
                preserveStageDir = true
                throw Error(
                  'STAGING_TAMPER_DETECTED: imported Git blob OID (' +
                    actualOid.slice(0, 12) +
                    ') for ' +
                    item.path +
                    ' does not match verified CAS checkpoint content (' +
                    expectedNormOid.slice(0, 12) +
                    ')',
                )
              }
            }
          }
          toAdd.push({ path: item.path, gitMode: item.gitMode, blobOid: actualOid })
        }
      }

      // Rare fallback for paths containing embedded newline/CR/leading-quote characters (path-aware `--path` from CAS).
      for (const r of regularBatch.filter((x) => x.data)) {
        const out = await spawnGitStrictAsync(
          [
            '--attr-source=' + attrTree,
            '--git-dir=' + gitDirPath,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            'hash-object',
            '-w',
            '--path=' + r.path,
            '--stdin',
          ],
          { env: idxEnv, input: r.data!, timeoutMs: 30000 },
        )
        const oid = out.toString('utf8').trim()
        check(/^[0-9a-f]{40,64}$/.test(oid), 'Unexpected git hash-object output')
        toAdd.push({ path: r.path, gitMode: r.gitMode, blobOid: oid })
      }
    }

    // Symlinks: batch raw target bytes without attribute filters (`--no-filters`) in O(1) process (P2-01 & B1)!
    if (symlinkBatch.length > 0) {
      const symOids = await batchHashRawBlobsAsync(
        db,
        integrationId,
        gitDirPath,
        idxEnv,
        symlinkBatch.map((s) => ({
          logicalPath: s.path,
          data: s.data,
          expectedRawOid: s.expectedRawOid,
        })),
      )
      for (let i = 0; i < symlinkBatch.length; i++) {
        toAdd.push({ path: symlinkBatch[i].path, gitMode: '120000', blobOid: symOids[i] })
      }
    }

    if (toAdd.length > 0) {
      for (const e of toAdd) {
        expectedTree.set(e.path, { mode: e.gitMode, type: 'blob', oid: e.blobOid })
      }
      const addLines = toAdd.map((e) => `${e.gitMode} ${e.blobOid}\t${e.path}\0`).join('')
      await runIdxGit(['update-index', '-z', '--index-info'], addLines)
    }

    // B1: Assert zero D/F conflicts in `expectedTree` before verifying written tree!
    const expectedKeys = [...expectedTree.keys()].sort()
    for (let i = 0; i + 1 < expectedKeys.length; i++) {
      if (expectedKeys[i + 1].startsWith(expectedKeys[i] + '/')) {
        preserveStageDir = true
        preserveIdxDir = true
        throw Error(
          'CANDIDATE_TREE_MISMATCH: expected tree contains D/F conflict between "' +
            expectedKeys[i] +
            '" and "' +
            expectedKeys[i + 1] +
            '"',
        )
      }
    }

    const tree = (await runIdxGit(['write-tree'])).trim()
    // P0-01: Cryptographically verify COMPLETE written candidate tree (`ls-tree -r -z`) against
    // `expectedTree` (base + verified checkpoint deletions + verified additions)!
    const actualTreeMap = await parseLsTreeStrictAsync(gitDirPath, tree)
    let treeMismatch: string | null = null
    if (actualTreeMap.size !== expectedTree.size) {
      treeMismatch = `entry count mismatch (actual=${actualTreeMap.size}, expected=${expectedTree.size})`
    } else {
      for (const [p, exp] of expectedTree) {
        const act = actualTreeMap.get(p)
        if (!act) {
          treeMismatch = `missing expected entry "${p}"`
          break
        }
        if (act.mode !== exp.mode || act.type !== exp.type || act.oid !== exp.oid) {
          treeMismatch = `entry "${p}" differs (actual=${act.mode}/${act.type}/${act.oid.slice(0, 12)}, expected=${exp.mode}/${exp.type}/${exp.oid.slice(0, 12)})`
          break
        }
      }
    }
    if (treeMismatch) {
      preserveStageDir = true
      preserveIdxDir = true
      throw Error(
        'CANDIDATE_TREE_MISMATCH: written candidate tree ' +
          tree.slice(0, 12) +
          ' deviates from verified base + checkpoint: ' +
          treeMismatch,
      )
    }

    const baseTree = (await runIdxGit(['rev-parse', base + '^{tree}'])).trim()
    if (tree === baseTree) return base
    const commitOut = await spawnGitStrictAsync(
      [
        '-C',
        repoPath,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        '-c',
        'user.name=omen-integrate',
        '-c',
        'user.email=omen@local',
        'commit-tree',
        tree,
        '-p',
        base,
        '-m',
        'omen(' + task.node.id + '): ' + task.node.goal.slice(0, 72).replace(/\s+/g, ' '),
      ],
      { env: { ...gitEnv(), ...DETERMINISTIC_ENV }, timeoutMs: 30000 },
    )
    return commitOut.toString('utf8').trim()
  } finally {
    const idxRow = db.row('SELECT * FROM integration_resources WHERE path=?', tmpIdxDir) as
      | IntegrationResourceRow
      | undefined
    if (preserveIdxDir) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
        Date.now(),
        tmpIdxDir,
      )
    } else if (idxRow) {
      await removePersistedIntegrationResourceAsync(db, {
        ...idxRow,
        resource_identity: idxRow.resource_identity ?? tmpIdxDirIdentity,
      })
    }
    const stageRow = db.row('SELECT * FROM integration_resources WHERE path=?', stageDir) as
      | IntegrationResourceRow
      | undefined
    if (preserveStageDir) {
      db.exec(
        "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
        Date.now(),
        stageDir,
      )
    } else if (stageRow) {
      await removePersistedIntegrationResourceAsync(db, {
        ...stageRow,
        resource_identity: stageRow.resource_identity ?? stageDirIdentity,
      })
    }
    const remPending =
      db.row(
        "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state != 'removed'",
        integrationId,
      )?.n ?? 0
    const anyPreserved =
      db.row(
        "SELECT count(*) AS n FROM integration_resources WHERE integration_id=? AND cleanup_state='preserved'",
        integrationId,
      )?.n ?? 0
    db.exec(
      'UPDATE integrations SET cleanup_state=?,updated=? WHERE id=?',
      anyPreserved > 0 ? 'preserved' : remPending === 0 ? 'removed' : 'active',
      Date.now(),
      integrationId,
    )
  }
}

async function mergeCommitsAsync(
  repoPath: string,
  left: string,
  right: string,
  rightName: string,
): Promise<{ ok: true; commit: string } | { ok: false; files: string[] }> {
  const res = await spawnGitAsync(
    [
      '-C',
      repoPath,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      'merge-tree',
      '--write-tree',
      '--name-only',
      '-z',
      left,
      right,
    ],
    { timeoutMs: 60000 },
  )
  if (res.signal) throw Error('git merge-tree terminated by signal: ' + res.signal)
  const stdout = res.stdout.toString('utf8')
  const parts = stdout.split('\0')
  if (res.status === 0) {
    const tree = parts[0]?.trim()
    check(tree && /^[0-9a-f]{40,64}$/.test(tree), 'Unexpected git merge-tree output')
    const leftTree = (
      await spawnGitStrictAsync(['-C', repoPath, 'rev-parse', left + '^{tree}'])
    )
      .toString('utf8')
      .trim()
    if (tree === leftTree) return { ok: true, commit: left }
    const rightTree = (
      await spawnGitStrictAsync(['-C', repoPath, 'rev-parse', right + '^{tree}'])
    )
      .toString('utf8')
      .trim()
    const ff = await spawnGitAsync(['-C', repoPath, 'merge-base', '--is-ancestor', left, right])
    check(
      ff.signal === null && (ff.status === 0 || ff.status === 1),
      'git merge-base --is-ancestor failed: ' + ff.stderr.trim().slice(0, 300),
    )
    if (ff.status === 0 && tree === rightTree) return { ok: true, commit: right }
    const commitOut = await spawnGitStrictAsync(
      [
        '-C',
        repoPath,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        '-c',
        'user.name=omen-integrate',
        '-c',
        'user.email=omen@local',
        'commit-tree',
        tree,
        '-p',
        left,
        '-p',
        right,
        '-m',
        'omen integrate: merge ' + rightName,
      ],
      { env: { ...gitEnv(), ...DETERMINISTIC_ENV }, timeoutMs: 30000 },
    )
    return { ok: true, commit: commitOut.toString('utf8').trim() }
  }
  if (res.status === 1) {
    const files: string[] = []
    for (let i = 1; i < parts.length; i++) {
      if (!parts[i]) break
      files.push(parts[i])
    }
    check(files.length > 0, 'git merge-tree reported conflict without paths')
    return { ok: false, files }
  }
  throw Error(
    'git merge-tree execution error (status ' +
      String(res.status) +
      '): ' +
      res.stderr.trim().slice(0, 300),
  )
}

function readRefOid(repoPath: string, ref: string): string | undefined {
  const res = spawnSync('git', ['-C', repoPath, 'rev-parse', '--verify', '--quiet', ref], {
    encoding: 'utf8',
    env: gitEnv(),
  })
  if (res.status === 0) return res.stdout.trim() || undefined
  return undefined
}

function readHeadState(repoPath: string): { ref?: string; oid: string } {
  const sym = spawnSync('git', ['-C', repoPath, 'symbolic-ref', '-q', 'HEAD'], {
    encoding: 'utf8',
    env: gitEnv(),
  })
  return {
    ref: sym.status === 0 ? sym.stdout.trim() || undefined : undefined,
    oid: git(repoPath, 'rev-parse', 'HEAD').trim(),
  }
}

function isAncestor(repoPath: string, older: string, newer: string): boolean {
  const res = spawnSync('git', ['-C', repoPath, 'merge-base', '--is-ancestor', older, newer], {
    env: gitEnv(),
  })
  return res.status === 0
}

function pushBranchRef(
  repoPath: string,
  commitOid: string,
  targetRef: string,
  expectedOldOid?: string,
): { ok: true; mutated: boolean } | { ok: false; checkedOut: boolean; stderr: string } {
  const res = spawnSync(
    'git',
    [
      '-C',
      repoPath,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      '-c',
      'protocol.file.allow=always',
      'push',
      '--porcelain',
      '--no-verify',
      '--no-signed',
      '--receive-pack=git -c core.hooksPath=/dev/null -c receive.denyCurrentBranch=refuse -c receive.denyNonFastForwards=true receive-pack',
      '--force-with-lease=' + targetRef + ':' + (expectedOldOid ?? ''),
      '.',
      commitOid + ':' + targetRef,
    ],
    { encoding: 'utf8', env: gitEnv(), timeout: 30000 },
  )
  if (res.status === 0) {
    const lines = (res.stdout || '').split('\n')
    const statusLine = lines.find((l) => l.includes('\t' + commitOid + ':' + targetRef + '\t'))
    const flag = statusLine?.[0]
    return { ok: true, mutated: flag === '*' || flag === ' ' }
  }
  const stderr = (res.stderr || '').trim()
  const checkedOut =
    /branch is currently checked out|refusing to update checked out branch/i.test(stderr)
  return { ok: false, checkedOut, stderr }
}

// P1-02: Atomic Git reference transaction verification (acquires ref lockfile during verify).
function verifyRefTransaction(repoPath: string, ref: string, expectedOid: string): boolean {
  const res = spawnSync(
    'git',
    ['-C', repoPath, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', 'update-ref', '--stdin'],
    {
      input: `start\nverify ${ref} ${expectedOid}\nprepare\ncommit\n`,
      encoding: 'utf8',
      env: gitEnv(),
      timeout: 30000,
    },
  )
  return res.status === 0
}

// P1-01: Unified merge outcome evaluator shared by BOTH normal `git merge` errors AND crash recovery.
// Only classifies as `merged` when HEAD, branch ref, index tree, and working tree match `candidateOid`
// cleanly; only classifies as `skipped` when HEAD, branch ref, index tree, and working tree are ALL
// strictly untouched; any partial write or unexpected state escalates to `reconcile`!
function assessMergeOutcome(
  repoPath: string,
  expectedRef: string | null | undefined,
  expectedInitialOid: string | null | undefined,
  expectedInitialIndexTree: string | null | undefined,
  candidateOid: string | null | undefined,
): 'merged' | 'skipped' | 'reconcile' {
  if (!expectedRef || !candidateOid) return 'reconcile'
  try {
    const curHead = readHeadState(repoPath)
    const liveRefOid = readRefOid(repoPath, expectedRef)
    const dirty = git(repoPath, 'status', '--porcelain', '--untracked-files=all', '-z')
    const indexTree = git(repoPath, 'write-tree').trim()
    const candTree = git(repoPath, 'rev-parse', candidateOid + '^{tree}').trim()
    if (
      curHead.ref === expectedRef &&
      curHead.oid === candidateOid &&
      liveRefOid === candidateOid &&
      indexTree === candTree &&
      dirty.length === 0
    ) {
      return 'merged'
    }
    if (
      expectedInitialOid &&
      curHead.ref === expectedRef &&
      curHead.oid === expectedInitialOid &&
      liveRefOid === expectedInitialOid &&
      (!expectedInitialIndexTree || indexTree === expectedInitialIndexTree) &&
      dirty.length === 0
    ) {
      return 'skipped'
    }
    return 'reconcile'
  } catch {
    return 'reconcile'
  }
}

// P2-04: Guarantee any persisted `verify_ref` always has a readable `result` artifact on disk,
// even after SIGKILL before Phase 2 wrote its result.
function ensureInterruptedVerifyArtifact(db: Store, row: any) {
  if (!row?.verify_ref) return
  const artDir = dir(row.verify_ref)
  const resultPath = join(artDir, 'result')
  if (existsSync(resultPath)) return
  let command: string[] = []
  try {
    const artRow = db.row('SELECT command FROM integration_artifacts WHERE id=?', row.verify_ref)
    if (artRow?.command) {
      const parsed = JSON.parse(artRow.command)
      if (Array.isArray(parsed)) command = parsed
    }
  } catch {}
  try {
    privateDir(artDir)
    atomic(
      resultPath,
      JSON.stringify({
        run: row.run,
        integrationId: row.id,
        command,
        baselineOid: row.baseline_oid ?? undefined,
        commit: row.internal_commit_oid ?? row.commit_oid ?? undefined,
        candidateTree: row.candidate_tree ?? undefined,
        verified: false,
        fault: 'verification',
        reason: 'Integration interrupted before verification completed',
        interrupted: true,
      }),
    )
  } catch {}
}

// O(N log N + M log N) overwrite collision detector handling BOTH dir->file AND file->dir (ENOTDIR)
// transitions with `--no-renames` so file->dir renames never cause false conflicts (P2-01, P2-03).
function findOverwriteCollisions(repoPath: string, mergedCommit: string): string[] {
  const diff = spawnSync(
    'git',
    ['-C', repoPath, 'diff', '--no-renames', '--name-status', '-z', 'HEAD', mergedCommit],
    { encoding: 'utf8', env: gitEnv(), maxBuffer: 16 * 1024 * 1024 },
  )
  if (diff.status !== 0) return []
  const tokens = (diff.stdout || '').split('\0')
  const added: string[] = []
  const deletedSet = new Set<string>()
  for (let i = 0; i + 1 < tokens.length; i += 2) {
    const status = tokens[i]
    const rel = tokens[i + 1]
    if (!status || !rel) continue
    if (status === 'A') added.push(rel)
    else if (status === 'D') deletedSet.add(rel)
  }
  if (!added.length) return []
  const untrackedSorted = (
    spawnSync('git', ['-C', repoPath, 'ls-files', '--others', '-z'], {
      encoding: 'utf8',
      env: gitEnv(),
      maxBuffer: 16 * 1024 * 1024,
    }).stdout || ''
  )
    .split('\0')
    .filter(Boolean)
    .sort()
  const untrackedSet = new Set(untrackedSorted)
  const trackedSorted = (
    spawnSync('git', ['-C', repoPath, 'ls-files', '-z'], {
      encoding: 'utf8',
      env: gitEnv(),
      maxBuffer: 16 * 1024 * 1024,
    }).stdout || ''
  )
    .split('\0')
    .filter(Boolean)
    .sort()
  const trackedSet = new Set(trackedSorted)
  const collisions = new Set<string>()
  for (const rel of added) {
    if (untrackedSet.has(rel)) collisions.add(rel)
    let slash = rel.indexOf('/')
    while (slash !== -1) {
      const parent = rel.slice(0, slash)
      if (untrackedSet.has(parent)) collisions.add(parent)
      slash = rel.indexOf('/', slash + 1)
    }
    forEachWithPrefix(untrackedSorted, rel + '/', (u) => collisions.add(u))
    let st
    try {
      st = lstatSync(join(repoPath, rel), { throwIfNoEntry: false })
    } catch (e: any) {
      if (e?.code === 'ENOTDIR') {
        // P2-01: File->dir transition (`a` -> `a/b`) is valid ONLY when an ancestor prefix is
        // a tracked file explicitly deleted by this candidate commit.
        let validFileToDir = false
        let s = rel.indexOf('/')
        while (s !== -1) {
          const anc = rel.slice(0, s)
          if (trackedSet.has(anc) && deletedSet.has(anc)) {
            validFileToDir = true
            break
          }
          s = rel.indexOf('/', s + 1)
        }
        if (!validFileToDir) collisions.add(rel)
      } else {
        collisions.add(rel)
      }
      continue
    }
    if (st?.isDirectory() && !hasWithPrefix(trackedSorted, rel + '/')) {
      collisions.add(rel)
    }
  }
  return [...collisions]
}

function readVerifyArtifactPassed(
  verifyRef: string | null | undefined,
  expectedCommit?: string,
): boolean {
  if (!verifyRef) return false
  const p = join(dir(verifyRef), 'result')
  if (!existsSync(p)) return false
  try {
    const parsed = JSON.parse(readFileSync(p, 'utf8'))
    if (parsed?.verified !== true) return false
    if (expectedCommit && parsed.commit && parsed.commit !== expectedCommit) return false
    return true
  } catch {
    return false
  }
}

function recordRefOwnership(
  db: Store,
  repoCommon: string,
  refName: string,
  runId: string,
  repoKey: string,
  repoPath: string,
  oid: string,
  publicationId: string,
  ownershipState: 'owned' | 'external' | 'deleted',
) {
  db.exec(
    'INSERT OR REPLACE INTO ref_ownership(repo_common,ref_name,run,repo_key,repo_path,owned_oid,publication_id,state,updated) VALUES(?,?,?,?,?,?,?,?,?)',
    repoCommon,
    refName,
    runId,
    repoKey,
    repoPath,
    oid,
    publicationId,
    ownershipState,
    Date.now(),
  )
}

export type RecoverySummary = {
  recoveredPublished: string[]
  recoveredFailed: string[]
  markedReconcile: string[]
}

// Crash recovery for interrupted integrations (P0-03, P1-01, P1-03, P1-04, P2-01, P2-03).
export function recoverIntegrations(db: Store, cfg: Config): RecoverySummary {
  const summary: RecoverySummary = {
    recoveredPublished: [],
    recoveredFailed: [],
    markedReconcile: [],
  }
  const rows = db.rows(
    "SELECT * FROM integrations WHERE state IN ('preparing','verifying','ready_to_publish','publishing') ORDER BY created",
  )
  for (const row of rows) {
    if (activeIntegrations.has(row.id)) continue
    const tasks = db.all(row.run)
    const writers = tasks.filter((t) => t.node.access === 'rw')
    const writerIds = writers.map((t) => t.node.id)
    const repoKey = row.repo_key ?? writers[0]?.spec.repo
    const expectedRepoPath: string | undefined =
      row.repo_path ?? (repoKey ? cfg.repos[repoKey]?.path : undefined)
    const expectedRepoCommon: string | undefined =
      row.repo_common ?? (writers[0]?.work?.kind === 'git' ? writers[0].work.common : undefined)

    let wtCleanupState: 'none' | 'removed' | 'preserved' = 'none'
    if (row.worktree) {
      const wtRow = db.row('SELECT * FROM integrate_worktrees WHERE path=?', row.worktree)
      const removed = safeRemoveIntegrateWorktree(
        wtRow?.repo_path ?? expectedRepoPath,
        wtRow?.repo_common ?? expectedRepoCommon,
        row.worktree,
        {
          expectedCommit: wtRow?.expected_commit ?? row.internal_commit_oid ?? row.commit_oid ?? undefined,
          expectedIdentity: wtRow?.worktree_identity ?? undefined,
          allowLiveVerifierArtifacts: false,
        },
      )
      wtCleanupState = removed ? 'removed' : 'preserved'
      if (wtRow) {
        db.exec(
          'UPDATE integrate_worktrees SET state=?,updated=? WHERE path=?',
          wtCleanupState,
          Date.now(),
          row.worktree,
        )
      } else if (!removed && expectedRepoPath && expectedRepoCommon && (row.internal_commit_oid ?? row.commit_oid)) {
        db.exec(
          "INSERT OR REPLACE INTO integrate_worktrees(path,integration_id,run,repo_path,repo_common,expected_commit,state,created,updated) VALUES(?,?,?,?,?,?,?,'preserved',?,?)",
          row.worktree,
          row.id,
          row.run,
          expectedRepoPath,
          expectedRepoCommon,
          row.internal_commit_oid ?? row.commit_oid,
          Date.now(),
          Date.now(),
        )
      }
    }
    const resCleanupState = cleanupIntegrationResourcesSync(db, row.id)
    const nextWorktreeVal = wtCleanupState === 'preserved' ? row.worktree : null
    const nextCleanupState =
      wtCleanupState === 'preserved' || resCleanupState === 'preserved'
        ? 'preserved'
        : wtCleanupState === 'removed' || resCleanupState === 'removed'
          ? 'removed'
          : (row.cleanup_state ?? 'none')

    if (row.state !== 'publishing') {
      // P2-04: Always materialize readable interrupted verification artifact if verify_ref was registered!
      ensureInterruptedVerifyArtifact(db, row)
      const failRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        reason: 'Recovered interrupted integration (' + row.state + ') before publish',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='failed',req_key=NULL,worktree=?,cleanup_state=?,ref_owned=0,result=?,updated=? WHERE id=? AND state IN ('preparing','verifying','ready_to_publish')",
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(failRes),
          Date.now(),
          row.id,
        )
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          db.exec(
            "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
            row.req_key,
            row.req_digest,
          )
        }
      })
      summary.recoveredFailed.push(row.id)
      continue
    }

    let outcome: 'published' | 'failed' | 'reconcile' = 'reconcile'
    let liveOid: string | undefined
    let liveInternalOid: string | undefined
    let recoveredMerged = false
    let recoveredMergeState: MergeState = row.merge_requested ? 'unknown' : 'none'
    const internalRef = 'refs/omen/runs/' + row.run
    const candidateOid: string | undefined = row.internal_commit_oid ?? row.commit_oid
    const configuredRepoPath = repoKey ? cfg.repos[repoKey]?.path : undefined
    const repoMatchesOriginal =
      Boolean(row.branch) &&
      Boolean(expectedRepoPath) &&
      Boolean(expectedRepoCommon) &&
      (!configuredRepoPath || configuredRepoPath === expectedRepoPath) &&
      existsSync(expectedRepoPath!) &&
      gitState(expectedRepoPath!) === 'VALID' &&
      identity(common(expectedRepoPath!)) === expectedRepoCommon

    if (repoMatchesOriginal) {
      const shared = common(expectedRepoPath!)
      const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
      try {
        liveOid = readRefOid(expectedRepoPath!, 'refs/heads/' + row.branch)
        liveInternalOid = readRefOid(expectedRepoPath!, internalRef)
        const refAlreadyHadContent =
          Boolean(liveOid) &&
          Boolean(row.commit_oid) &&
          liveOid === row.commit_oid &&
          (!row.candidate_tree ||
            git(expectedRepoPath!, 'rev-parse', liveOid! + '^{tree}').trim() === row.candidate_tree)
        const verifyOk = !row.verify_ref || readVerifyArtifactPassed(row.verify_ref, candidateOid)

        if (refAlreadyHadContent && verifyOk) {
          if (row.merge_requested) {
            const liveInitRefOid = row.initial_head_ref
              ? readRefOid(expectedRepoPath!, row.initial_head_ref)
              : undefined
            if (row.merge_state === 'applying') {
              // P1-01 & P1-04: Use shared `assessMergeOutcome`! ONLY accept merged when HEAD,
              // initial_head_ref, index tree, and working tree ALL cleanly match candidateOid!
              const assessed = assessMergeOutcome(
                expectedRepoPath!,
                row.initial_head_ref,
                row.initial_head_oid,
                row.initial_index_tree,
                candidateOid,
              )
              if (assessed === 'merged') {
                outcome = 'published'
                recoveredMerged = true
                recoveredMergeState = 'merged'
              } else {
                outcome = 'reconcile'
                recoveredMerged = false
                recoveredMergeState = 'reconcile'
              }
            } else {
              // `merge_state === 'pending'`: `git merge` was never started.
              outcome = 'published'
              if (row.initial_head_ref && candidateOid && liveInitRefOid === candidateOid) {
                recoveredMerged = true
                recoveredMergeState = 'merged'
              } else if (row.initial_head_oid && liveInitRefOid === row.initial_head_oid) {
                recoveredMerged = false
                recoveredMergeState = 'skipped'
              } else {
                recoveredMerged = false
                recoveredMergeState = 'unknown'
              }
            }
          } else {
            outcome = 'published'
          }
        } else if (
          (!liveOid && /^0+$/.test(row.expected_old_oid ?? '')) ||
          (liveOid && row.expected_old_oid && liveOid === row.expected_old_oid)
        ) {
          const mergeUntouched =
            row.merge_state !== 'applying' &&
            (!row.merge_requested ||
              !row.initial_head_ref ||
              !row.initial_head_oid ||
              readRefOid(expectedRepoPath!, row.initial_head_ref) === row.initial_head_oid)
          const internalUntouched =
            !row.internal_expected_old_oid ||
            (!liveInternalOid && /^0+$/.test(row.internal_expected_old_oid)) ||
            liveInternalOid === row.internal_expected_old_oid ||
            liveInternalOid === candidateOid
          outcome = mergeUntouched && internalUntouched ? 'failed' : 'reconcile'
        } else {
          outcome = 'reconcile'
        }
      } finally {
        closeSync(fd)
      }
    }

    if (outcome === 'published') {
      const verified = readVerifyArtifactPassed(row.verify_ref, candidateOid)
      const okRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: true,
        branch: row.branch,
        internalRef,
        commit: row.commit_oid,
        ...(candidateOid ? { verifiedCandidateOid: candidateOid } : {}),
        merged: recoveredMerged,
        mergeState: recoveredMergeState,
        refOwned: false,
        verified,
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='published',ref_owned=0,merge_state=?,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          recoveredMergeState,
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(okRes),
          Date.now(),
          row.id,
        )
        recordRefOwnership(
          db,
          expectedRepoCommon!,
          'refs/heads/' + row.branch,
          row.run,
          repoKey ?? '',
          expectedRepoPath!,
          row.commit_oid,
          row.id,
          'external',
        )
        if (liveInternalOid && candidateOid && liveInternalOid === candidateOid) {
          recordRefOwnership(
            db,
            expectedRepoCommon!,
            internalRef,
            row.run,
            repoKey ?? '',
            expectedRepoPath!,
            liveInternalOid,
            row.id,
            'owned',
          )
        }
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          const upd = db.exec(
            "UPDATE requests SET response=?,status='completed' WHERE k=? AND digest=? AND status='pending'",
            JSON.stringify(okRes),
            row.req_key,
            row.req_digest,
          )
          if (upd.changes === 0) {
            const existing = db.row('SELECT digest FROM requests WHERE k=?', row.req_key)
            if (!existing) {
              db.exec(
                "INSERT INTO requests(k,digest,response,status) VALUES(?,?,?,'completed')",
                row.req_key,
                row.req_digest,
                JSON.stringify(okRes),
              )
            }
          }
        }
        if (writers[0])
          db.event(writers[0], 'integrated', row.branch + '@' + row.commit_oid.slice(0, 12))
      })
      summary.recoveredPublished.push(row.id)
    } else if (outcome === 'failed') {
      ensureInterruptedVerifyArtifact(db, row)
      const failRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        reason: 'Recovered interrupted publish; Git ref remained unchanged at expected baseline',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='failed',req_key=NULL,ref_owned=0,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(failRes),
          Date.now(),
          row.id,
        )
        if (liveInternalOid && candidateOid && liveInternalOid === candidateOid && expectedRepoCommon && expectedRepoPath) {
          recordRefOwnership(
            db,
            expectedRepoCommon,
            internalRef,
            row.run,
            repoKey ?? '',
            expectedRepoPath,
            liveInternalOid,
            row.id,
            'owned',
          )
        }
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          db.exec(
            "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
            row.req_key,
            row.req_digest,
          )
        }
      })
      summary.recoveredFailed.push(row.id)
    } else {
      ensureInterruptedVerifyArtifact(db, row)
      const recRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        branch: row.branch ?? undefined,
        commit: liveOid ?? row.commit_oid ?? undefined,
        mergeState: recoveredMergeState,
        reason: !repoMatchesOriginal
          ? 'Repository binding or Git common-dir identity changed during interrupted publish; operator reconciliation required'
          : row.merge_state === 'applying'
            ? 'Working-tree --merge entered applying state before crash/error and did not cleanly land on candidate commit; operator reconciliation required'
            : 'Integration interrupted during publish and Git ref state (' +
              (liveOid ?? 'absent') +
              ') matches neither verified candidate (' +
              (row.commit_oid ?? 'none') +
              ') nor expected baseline (' +
              (row.expected_old_oid ?? 'none') +
              '); operator reconciliation required',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='reconcile',merge_state=?,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          recoveredMergeState,
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(recRes),
          Date.now(),
          row.id,
        )
      })
      summary.markedReconcile.push(row.id)
    }
  }
  return summary
}

// P1-01: Async non-blocking integration recovery used by live `integrateRun()` so concurrent
// integrations on the same repo NEVER invoke synchronous `kernelLock()` on the shared event loop!
export async function recoverIntegrationsAsync(db: Store, cfg: Config): Promise<RecoverySummary> {
  const summary: RecoverySummary = {
    recoveredPublished: [],
    recoveredFailed: [],
    markedReconcile: [],
  }
  const rows = db.rows(
    "SELECT * FROM integrations WHERE state IN ('preparing','verifying','ready_to_publish','publishing') ORDER BY created",
  )
  for (const row of rows) {
    if (activeIntegrations.has(row.id)) continue
    const tasks = db.all(row.run)
    const writers = tasks.filter((t) => t.node.access === 'rw')
    const writerIds = writers.map((t) => t.node.id)
    const repoKey = row.repo_key ?? writers[0]?.spec.repo
    const expectedRepoPath: string | undefined =
      row.repo_path ?? (repoKey ? cfg.repos[repoKey]?.path : undefined)
    const expectedRepoCommon: string | undefined =
      row.repo_common ?? (writers[0]?.work?.kind === 'git' ? writers[0].work.common : undefined)

    let wtCleanupState: 'none' | 'removed' | 'preserved' = 'none'
    if (row.worktree) {
      const wtRow = db.row('SELECT * FROM integrate_worktrees WHERE path=?', row.worktree)
      const removed = await safeRemoveIntegrateWorktreeAsync(
        wtRow?.repo_path ?? expectedRepoPath,
        wtRow?.repo_common ?? expectedRepoCommon,
        row.worktree,
        {
          expectedCommit:
            wtRow?.expected_commit ?? row.internal_commit_oid ?? row.commit_oid ?? undefined,
          expectedIdentity: wtRow?.worktree_identity ?? undefined,
          allowLiveVerifierArtifacts: false,
        },
      )
      wtCleanupState = removed ? 'removed' : 'preserved'
      if (wtRow) {
        db.exec(
          'UPDATE integrate_worktrees SET state=?,updated=? WHERE path=?',
          wtCleanupState,
          Date.now(),
          row.worktree,
        )
      } else if (
        !removed &&
        expectedRepoPath &&
        expectedRepoCommon &&
        (row.internal_commit_oid ?? row.commit_oid)
      ) {
        db.exec(
          "INSERT OR REPLACE INTO integrate_worktrees(path,integration_id,run,repo_path,repo_common,expected_commit,state,created,updated) VALUES(?,?,?,?,?,?,?,'preserved',?,?)",
          row.worktree,
          row.id,
          row.run,
          expectedRepoPath,
          expectedRepoCommon,
          row.internal_commit_oid ?? row.commit_oid,
          Date.now(),
          Date.now(),
        )
      }
    }
    const resCleanupState = await cleanupIntegrationResourcesAsync(db, row.id)
    const nextWorktreeVal = wtCleanupState === 'preserved' ? row.worktree : null
    const nextCleanupState =
      wtCleanupState === 'preserved' || resCleanupState === 'preserved'
        ? 'preserved'
        : wtCleanupState === 'removed' || resCleanupState === 'removed'
          ? 'removed'
          : (row.cleanup_state ?? 'none')

    if (row.state !== 'publishing') {
      ensureInterruptedVerifyArtifact(db, row)
      const failRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        reason: 'Recovered interrupted integration (' + row.state + ') before publish',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='failed',req_key=NULL,worktree=?,cleanup_state=?,ref_owned=0,result=?,updated=? WHERE id=? AND state IN ('preparing','verifying','ready_to_publish')",
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(failRes),
          Date.now(),
          row.id,
        )
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          db.exec(
            "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
            row.req_key,
            row.req_digest,
          )
        }
      })
      summary.recoveredFailed.push(row.id)
      continue
    }

    let outcome: 'published' | 'failed' | 'reconcile' = 'reconcile'
    let liveOid: string | undefined
    let liveInternalOid: string | undefined
    let recoveredMerged = false
    let recoveredMergeState: MergeState = row.merge_requested ? 'unknown' : 'none'
    const internalRef = 'refs/omen/runs/' + row.run
    const candidateOid: string | undefined = row.internal_commit_oid ?? row.commit_oid
    const configuredRepoPath = repoKey ? cfg.repos[repoKey]?.path : undefined
    const repoMatchesOriginal =
      Boolean(row.branch) &&
      Boolean(expectedRepoPath) &&
      Boolean(expectedRepoCommon) &&
      (!configuredRepoPath || configuredRepoPath === expectedRepoPath) &&
      existsSync(expectedRepoPath!) &&
      gitState(expectedRepoPath!) === 'VALID' &&
      identity(common(expectedRepoPath!)) === expectedRepoCommon

    if (repoMatchesOriginal) {
      const shared = common(expectedRepoPath!)
      const inspected = await withGitAdminLockAsync(
        identity(shared),
        (): {
          outcome: 'published' | 'failed' | 'reconcile'
          liveOid?: string
          liveInternalOid?: string
          recoveredMerged: boolean
          recoveredMergeState: MergeState
        } => {
          const lOid = readRefOid(expectedRepoPath!, 'refs/heads/' + row.branch)
          const lIntOid = readRefOid(expectedRepoPath!, internalRef)
          let out: 'published' | 'failed' | 'reconcile' = 'reconcile'
          let rMerged = false
          let rMergeState: MergeState = row.merge_requested ? 'unknown' : 'none'
          const refAlreadyHadContent =
            Boolean(lOid) &&
            Boolean(row.commit_oid) &&
            lOid === row.commit_oid &&
            (!row.candidate_tree ||
              git(expectedRepoPath!, 'rev-parse', lOid! + '^{tree}').trim() === row.candidate_tree)
          const verifyOk = !row.verify_ref || readVerifyArtifactPassed(row.verify_ref, candidateOid)

          if (refAlreadyHadContent && verifyOk) {
            if (row.merge_requested) {
              const liveInitRefOid = row.initial_head_ref
                ? readRefOid(expectedRepoPath!, row.initial_head_ref)
                : undefined
              if (row.merge_state === 'applying') {
                const assessed = assessMergeOutcome(
                  expectedRepoPath!,
                  row.initial_head_ref,
                  row.initial_head_oid,
                  row.initial_index_tree,
                  candidateOid,
                )
                if (assessed === 'merged') {
                  out = 'published'
                  rMerged = true
                  rMergeState = 'merged'
                } else {
                  out = 'reconcile'
                  rMerged = false
                  rMergeState = 'reconcile'
                }
              } else {
                out = 'published'
                if (row.initial_head_ref && candidateOid && liveInitRefOid === candidateOid) {
                  rMerged = true
                  rMergeState = 'merged'
                } else if (row.initial_head_oid && liveInitRefOid === row.initial_head_oid) {
                  rMerged = false
                  rMergeState = 'skipped'
                } else {
                  rMerged = false
                  rMergeState = 'unknown'
                }
              }
            } else {
              out = 'published'
            }
          } else if (
            (!lOid && /^0+$/.test(row.expected_old_oid ?? '')) ||
            (lOid && row.expected_old_oid && lOid === row.expected_old_oid)
          ) {
            const mergeUntouched =
              row.merge_state !== 'applying' &&
              (!row.merge_requested ||
                !row.initial_head_ref ||
                !row.initial_head_oid ||
                readRefOid(expectedRepoPath!, row.initial_head_ref) === row.initial_head_oid)
            const internalUntouched =
              !row.internal_expected_old_oid ||
              (!lIntOid && /^0+$/.test(row.internal_expected_old_oid)) ||
              lIntOid === row.internal_expected_old_oid ||
              lIntOid === candidateOid
            out = mergeUntouched && internalUntouched ? 'failed' : 'reconcile'
          } else {
            out = 'reconcile'
          }
          return {
            outcome: out,
            liveOid: lOid,
            liveInternalOid: lIntOid,
            recoveredMerged: rMerged,
            recoveredMergeState: rMergeState,
          }
        },
        30,
      )
      outcome = inspected.outcome
      liveOid = inspected.liveOid
      liveInternalOid = inspected.liveInternalOid
      recoveredMerged = inspected.recoveredMerged
      recoveredMergeState = inspected.recoveredMergeState
    }

    if (outcome === 'published') {
      const verified = readVerifyArtifactPassed(row.verify_ref, candidateOid)
      const okRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: true,
        branch: row.branch,
        internalRef,
        commit: row.commit_oid,
        ...(candidateOid ? { verifiedCandidateOid: candidateOid } : {}),
        merged: recoveredMerged,
        mergeState: recoveredMergeState,
        refOwned: false,
        verified,
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='published',ref_owned=0,merge_state=?,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          recoveredMergeState,
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(okRes),
          Date.now(),
          row.id,
        )
        recordRefOwnership(
          db,
          expectedRepoCommon!,
          'refs/heads/' + row.branch,
          row.run,
          repoKey ?? '',
          expectedRepoPath!,
          row.commit_oid,
          row.id,
          'external',
        )
        if (liveInternalOid && candidateOid && liveInternalOid === candidateOid) {
          recordRefOwnership(
            db,
            expectedRepoCommon!,
            internalRef,
            row.run,
            repoKey ?? '',
            expectedRepoPath!,
            liveInternalOid,
            row.id,
            'owned',
          )
        }
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          const upd = db.exec(
            "UPDATE requests SET response=?,status='completed' WHERE k=? AND digest=? AND status='pending'",
            JSON.stringify(okRes),
            row.req_key,
            row.req_digest,
          )
          if (upd.changes === 0) {
            const existing = db.row('SELECT digest FROM requests WHERE k=?', row.req_key)
            if (!existing) {
              db.exec(
                "INSERT INTO requests(k,digest,response,status) VALUES(?,?,?,'completed')",
                row.req_key,
                row.req_digest,
                JSON.stringify(okRes),
              )
            }
          }
        }
        if (writers[0])
          db.event(writers[0], 'integrated', row.branch + '@' + row.commit_oid.slice(0, 12))
      })
      summary.recoveredPublished.push(row.id)
    } else if (outcome === 'failed') {
      ensureInterruptedVerifyArtifact(db, row)
      const failRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        reason: 'Recovered interrupted publish; Git ref remained unchanged at expected baseline',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='failed',req_key=NULL,ref_owned=0,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(failRes),
          Date.now(),
          row.id,
        )
        if (
          liveInternalOid &&
          candidateOid &&
          liveInternalOid === candidateOid &&
          expectedRepoCommon &&
          expectedRepoPath
        ) {
          recordRefOwnership(
            db,
            expectedRepoCommon,
            internalRef,
            row.run,
            repoKey ?? '',
            expectedRepoPath,
            liveInternalOid,
            row.id,
            'owned',
          )
        }
        db.exec('DELETE FROM leases WHERE holder=?', row.id)
        if (row.req_key && row.req_digest) {
          db.exec(
            "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
            row.req_key,
            row.req_digest,
          )
        }
      })
      summary.recoveredFailed.push(row.id)
    } else {
      ensureInterruptedVerifyArtifact(db, row)
      const recRes: IntegrateResult = {
        run: row.run,
        integrationId: row.id,
        integrated: false,
        branch: row.branch ?? undefined,
        commit: liveOid ?? row.commit_oid ?? undefined,
        mergeState: recoveredMergeState,
        reason: !repoMatchesOriginal
          ? 'Repository binding or Git common-dir identity changed during interrupted publish; operator reconciliation required'
          : row.merge_state === 'applying'
            ? 'Working-tree --merge entered applying state before crash/error and did not cleanly land on candidate commit; operator reconciliation required'
            : 'Integration interrupted during publish and Git ref state (' +
              (liveOid ?? 'absent') +
              ') matches neither verified candidate (' +
              (row.commit_oid ?? 'none') +
              ') nor expected baseline (' +
              (row.expected_old_oid ?? 'none') +
              '); operator reconciliation required',
        ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
        tasks: writerIds,
      }
      db.tx(() => {
        db.exec(
          "UPDATE integrations SET state='reconcile',merge_state=?,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='publishing'",
          recoveredMergeState,
          nextWorktreeVal,
          nextCleanupState,
          JSON.stringify(recRes),
          Date.now(),
          row.id,
        )
      })
      summary.markedReconcile.push(row.id)
    }
  }
  return summary
}

export function reconcileIntegration(
  db: Store,
  cfg: Config,
  integrationId: string,
  runId: string,
  resolution: 'published' | 'failed' = 'failed',
) {
  const row = db.row('SELECT * FROM integrations WHERE id=? AND run=?', integrationId, runId)
  check(row && row.state === 'reconcile', 'Integration is not in reconcile state')
  const tasks = db.all(runId)
  const writers = tasks.filter((t) => t.node.access === 'rw')
  const writerIds = writers.map((t) => t.node.id)
  const repoKey = row.repo_key ?? writers[0]?.spec.repo
  const repoPath: string | undefined =
    row.repo_path ?? (repoKey ? cfg.repos[repoKey]?.path : undefined)
  const expectedCommon: string | undefined =
    row.repo_common ?? (writers[0]?.work?.kind === 'git' ? writers[0].work.common : undefined)

  let recWtState: 'none' | 'removed' | 'preserved' = 'none'
  if (row.worktree) {
    const wtRow = db.row('SELECT * FROM integrate_worktrees WHERE path=?', row.worktree)
    const removed = safeRemoveIntegrateWorktree(
      wtRow?.repo_path ?? repoPath,
      wtRow?.repo_common ?? expectedCommon,
      row.worktree,
      {
        expectedCommit: wtRow?.expected_commit ?? row.internal_commit_oid ?? row.commit_oid ?? undefined,
        expectedIdentity: wtRow?.worktree_identity ?? undefined,
        allowLiveVerifierArtifacts: false,
      },
    )
    recWtState = removed ? 'removed' : 'preserved'
    if (wtRow) {
      db.exec(
        'UPDATE integrate_worktrees SET state=?,updated=? WHERE path=?',
        recWtState,
        Date.now(),
        row.worktree,
      )
    }
  }
  const recWorktreeVal = recWtState === 'preserved' ? row.worktree : null
  const recCleanupState = recWtState === 'none' ? (row.cleanup_state ?? 'none') : recWtState
  ensureInterruptedVerifyArtifact(db, row)

  if (resolution === 'published') {
    check(
      row.branch &&
        repoPath &&
        existsSync(repoPath) &&
        gitState(repoPath) === 'VALID' &&
        (!expectedCommon || identity(common(repoPath)) === expectedCommon),
      'Cannot accept published: original repository or Git common-dir identity unavailable',
    )
    const liveOid = readRefOid(repoPath!, 'refs/heads/' + row.branch)
    check(liveOid, 'Cannot accept published: target branch ' + row.branch + ' does not exist')
    const liveTree = git(repoPath!, 'rev-parse', liveOid + '^{tree}').trim()
    const exactVerifiedCandidate =
      Boolean(row.commit_oid) &&
      liveOid === row.commit_oid &&
      Boolean(row.candidate_tree) &&
      liveTree === row.candidate_tree &&
      readVerifyArtifactPassed(row.verify_ref, liveOid)
    const finalState = exactVerifiedCandidate ? 'published' : 'reconciled_external'
    const res: IntegrateResult = {
      run: runId,
      integrationId,
      integrated: true,
      branch: row.branch,
      commit: liveOid,
      merged: false,
      mergeState: row.merge_requested ? 'unknown' : 'none',
      refOwned: false,
      reconciledByOperator: true,
      verified: exactVerifiedCandidate,
      ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
      tasks: writerIds,
    }
    db.tx(() => {
      db.exec(
        "UPDATE integrations SET state=?,commit_oid=?,ref_owned=0,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='reconcile'",
        finalState,
        liveOid,
        recWorktreeVal,
        recCleanupState,
        JSON.stringify(res),
        Date.now(),
        integrationId,
      )
      if (expectedCommon) {
        recordRefOwnership(
          db,
          expectedCommon,
          'refs/heads/' + row.branch,
          runId,
          repoKey ?? '',
          repoPath!,
          liveOid,
          integrationId,
          'external',
        )
      }
      db.exec('DELETE FROM leases WHERE holder=?', integrationId)
      if (row.req_key && row.req_digest) {
        const upd = db.exec(
          "UPDATE requests SET response=?,status='completed' WHERE k=? AND digest=? AND status='pending'",
          JSON.stringify(res),
          row.req_key,
          row.req_digest,
        )
        if (upd.changes === 0 && !db.row('SELECT 1 FROM requests WHERE k=?', row.req_key)) {
          db.exec(
            "INSERT INTO requests(k,digest,response,status) VALUES(?,?,?,'completed')",
            row.req_key,
            row.req_digest,
            JSON.stringify(res),
          )
        }
      }
    })
    return {
      integration: integrationId,
      run: runId,
      state: finalState,
      commit: liveOid,
      verified: exactVerifiedCandidate,
    }
  }

  const failRes: IntegrateResult = {
    run: runId,
    integrationId,
    integrated: false,
    reason: 'Operator reconciled integration as failed',
    ...(row.verify_ref ? { verifyRef: row.verify_ref } : {}),
    tasks: writerIds,
  }
  db.tx(() => {
    db.exec(
      "UPDATE integrations SET state='failed',req_key=NULL,ref_owned=0,worktree=?,cleanup_state=?,result=?,updated=? WHERE id=? AND state='reconcile'",
      recWorktreeVal,
      recCleanupState,
      JSON.stringify(failRes),
      Date.now(),
      integrationId,
    )
    db.exec('DELETE FROM leases WHERE holder=?', integrationId)
    if (row.req_key && row.req_digest) {
      db.exec(
        "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
        row.req_key,
        row.req_digest,
      )
    }
  })
  return { integration: integrationId, run: runId, state: 'failed' }
}

export async function integrateRun(
  db: Store,
  _initialCfg: Config,
  runId: string,
  options: IntegrateOptions = {},
): Promise<IntegrateResult> {
  const getCfg = options.configProvider ?? (() => loadCached().cfg)
  const getAvailMem = options.availableMemoryMiB ?? (() => memoryAvailable())
  const effectiveReqDigest = options.reqKey
    ? (options.reqDigest ??
      hash(stable({ runId, merge: !!options.merge, expectedEpoch: options.expectedEpoch })))
    : undefined

  await recoverIntegrationsAsync(db, getCfg())

  const reservation = db.tx(() => {
    if (options.reqKey) {
      const priorReq = db.row(
        'SELECT digest, response, status FROM requests WHERE k=?',
        options.reqKey,
      )
      if (priorReq) {
        check(priorReq.digest === effectiveReqDigest, 'Idempotency conflict')
        if (priorReq.status !== 'pending' && priorReq.response != null)
          return { cached: JSON.parse(priorReq.response) as IntegrateResult }
        throw Error('Integration already in progress for key ' + options.reqKey)
      }
      const priorInt = db.row('SELECT * FROM integrations WHERE req_key=?', options.reqKey)
      if (priorInt) {
        check(priorInt.req_digest === effectiveReqDigest, 'Idempotency conflict')
        if (
          priorInt.result &&
          !['preparing', 'verifying', 'ready_to_publish', 'publishing', 'reconcile'].includes(
            priorInt.state,
          )
        )
          return { cached: JSON.parse(priorInt.result) as IntegrateResult }
        throw Error(
          'Integration already in progress or awaiting reconcile for key ' + options.reqKey,
        )
      }
    }
    const run = db.row('SELECT * FROM runs WHERE id=?', runId)
    check(run, 'Unknown run: ' + runId)
    if (options.expectedEpoch !== undefined)
      check(run.epoch === options.expectedEpoch, 'Unknown run or stale epoch')
    const tasks = db.all(runId)
    check(tasks.length > 0, 'Unknown run: ' + runId)
    check(
      tasks.every((t) => ['succeeded', 'accepted'].includes(t.phase)),
      'Integrate requires all tasks in the run to be succeeded or accepted',
    )
    const writers = tasks.filter((t) => t.node.access === 'rw')
    check(writers.length > 0, 'Run has no Writer tasks to integrate')
    for (const t of writers) {
      check(
        !t.workspaceReleasedAt && t.work?.writer,
        'WORKSPACE_RECLAIMED: writer task ' +
          t.node.id +
          ' workspace was reclaimed by GC; refusing partial integration',
      )
    }
    if (writers.some((t) => t.work?.kind !== 'git'))
      throw Error('Run contains non-Git copy writers. Use `omen apply <task>` for copy-mode writers.')
    const repoKey = writers[0].spec.repo
    const cfg = getCfg()
    const repo: Repo | undefined = cfg.repos[repoKey]
    check(repo && repo.write, 'Repository write grant unavailable for ' + repoKey)
    check(
      writers.every((t) => t.spec.repo === repoKey),
      'Writers span multiple repositories',
    )
    check(gitState(repo.path) === 'VALID', 'Repository is not a valid Git checkout')
    const repoCommonId = identity(common(repo.path))
    for (const t of writers) {
      check(t.ref && t.expected, 'Writer missing verified checkpoint: ' + t.node.id)
      check(
        t.work?.kind === 'git' && t.work.common === repoCommonId && existsSync(t.work.path),
        'Repository Git common directory or worktree unavailable for writer: ' + t.node.id,
      )
      check(authorized(cfg, db.job(t.ref)), 'Writer authorization revoked: ' + t.node.id)
    }
    const liveInt = db.row(
      "SELECT id, state FROM integrations WHERE run=? AND state IN ('preparing','verifying','ready_to_publish','publishing','reconcile')",
      runId,
    )
    check(
      !liveInt,
      liveInt?.state === 'reconcile'
        ? 'Integration ' +
            liveInt.id +
            ' requires operator reconciliation before re-integrating run ' +
            runId
        : 'Another integration is already in progress for run ' + runId,
    )

    const initialHead = readHeadState(repo.path)
    const integrationId = id()
    const now = Date.now()
    if (options.reqKey && effectiveReqDigest) {
      db.exec(
        "INSERT INTO requests(k,digest,response,status) VALUES(?,?,NULL,'pending')",
        options.reqKey,
        effectiveReqDigest,
      )
    }
    db.exec(
      "INSERT INTO integrations(id,run,epoch,req_key,req_digest,state,repo_key,repo_path,repo_common,initial_head_ref,initial_head_oid,merge_requested,merge_state,ref_owned,created,updated) VALUES(?,?,?,?,?,'preparing',?,?,?,?,?,?,?,0,?,?)",
      integrationId,
      runId,
      run.epoch,
      options.reqKey ?? null,
      effectiveReqDigest ?? null,
      repoKey,
      repo.path,
      repoCommonId,
      initialHead.ref ?? null,
      initialHead.oid,
      options.merge ? 1 : 0,
      options.merge ? 'pending' : 'none',
      now,
      now,
    )
    db.exec('INSERT INTO leases(k,holder) VALUES(?,?)', 'integrate:' + runId, integrationId)
    return {
      integrationId,
      epoch: run.epoch as number,
      repoKey,
      repo,
      repoCommonId,
      initialHead,
      writers,
    }
  })

  if ('cached' in reservation && reservation.cached) return reservation.cached

  const { integrationId, epoch, repoKey, repo, repoCommonId, initialHead, writers } = reservation as {
    integrationId: string
    epoch: number
    repoKey: string
    repo: Repo
    repoCommonId: string
    initialHead: { ref?: string; oid: string }
    writers: Task[]
  }
  activeIntegrations.add(integrationId)
  const writerIds = writers.map((t) => t.node.id)
  const targetBranch = 'omen/run-' + runId
  const targetRef = 'refs/heads/' + targetBranch
  const internalRef = 'refs/omen/runs/' + runId

  const finalizeDb = (
    stateName: 'published' | 'conflict' | 'failed',
    res: IntegrateResult,
    extra: {
      commit?: string
      internalCommit?: string
      branch?: string
      verifyRef?: string
      expectedOldOid?: string
      candidateTree?: string
      mergeState?: MergeState
      refOwned?: number
      ownershipState?: 'owned' | 'external'
      recordInternalOwnership?: boolean
      cacheRequest?: boolean
      clearReqKey?: boolean
      eventDetail?: string
      preservePaths?: Iterable<string>
    } = {},
  ) => {
    db.tx(() => {
      // P1-04: Persist any resource preservation decision ATOMICALLY inside the same terminal
      // transaction as `integrations.state='failed'` so SIGKILL before `finally` NEVER loses evidence!
      const preservedList = extra.preservePaths ? [...extra.preservePaths] : []
      const now = Date.now()
      if (preservedList.length > 0) {
        for (const pp of preservedList) {
          db.exec(
            "UPDATE integration_resources SET cleanup_state='preserved',updated=? WHERE path=?",
            now,
            pp,
          )
        }
      }
      const preservedExec = preservedList.find((p) => basename(p).startsWith('vexec-')) ?? null
      db.exec(
        "UPDATE integrations SET state=?,branch=coalesce(?,branch),commit_oid=coalesce(?,commit_oid),internal_commit_oid=coalesce(?,internal_commit_oid),expected_old_oid=coalesce(?,expected_old_oid),candidate_tree=coalesce(?,candidate_tree),merge_state=coalesce(?,merge_state),verify_ref=coalesce(?,verify_ref),ref_owned=coalesce(?,ref_owned),cleanup_state=CASE WHEN ? THEN 'preserved' ELSE cleanup_state END,worktree=CASE WHEN ? THEN coalesce(?,worktree) WHEN cleanup_state='preserved' THEN worktree ELSE NULL END,req_key=CASE WHEN ? THEN NULL ELSE req_key END,result=?,updated=? WHERE id=?",
        stateName,
        extra.branch ?? null,
        extra.commit ?? null,
        extra.internalCommit ?? null,
        extra.expectedOldOid ?? null,
        extra.candidateTree ?? null,
        extra.mergeState ?? null,
        extra.verifyRef ?? null,
        extra.refOwned ?? null,
        preservedList.length > 0 ? 1 : 0,
        preservedList.length > 0 ? 1 : 0,
        preservedExec,
        extra.clearReqKey ? 1 : 0,
        JSON.stringify(res),
        now,
        integrationId,
      )
      if (extra.ownershipState && extra.branch && extra.commit) {
        recordRefOwnership(
          db,
          repoCommonId,
          'refs/heads/' + extra.branch,
          runId,
          repoKey,
          repo.path,
          extra.commit,
          integrationId,
          extra.ownershipState,
        )
      }
      if (extra.internalCommit && extra.recordInternalOwnership) {
        recordRefOwnership(
          db,
          repoCommonId,
          internalRef,
          runId,
          repoKey,
          repo.path,
          extra.internalCommit,
          integrationId,
          'owned',
        )
      }
      db.exec('DELETE FROM leases WHERE holder=?', integrationId)
      if (extra.eventDetail) db.event(writers[0], 'integrated', extra.eventDetail)
      if (options.reqKey && effectiveReqDigest) {
        if (extra.cacheRequest) {
          const upd = db.exec(
            "UPDATE requests SET response=?,status='completed' WHERE k=? AND digest=? AND status='pending'",
            JSON.stringify(res),
            options.reqKey,
            effectiveReqDigest,
          )
          check(upd.changes === 1, 'Idempotency reservation missing or conflicted')
        } else if (extra.clearReqKey) {
          db.exec(
            "DELETE FROM requests WHERE k=? AND digest=? AND status='pending'",
            options.reqKey,
            effectiveReqDigest,
          )
        }
      }
    })
  }

  let verifyRef: string | undefined
  let publishingIntentDurable = false
  let gitMutationStarted = false
  let gitMutationSucceeded = false
  let mergeAttempted = false
  let publishedDbCommitted = false
  let leftInReconcile = false
  let publishExpectedOldOid: string | undefined
  let publishZeroOid: string | undefined

  try {
    const shared = common(repo.path)
    // P2-03: Single non-blocking async workspace verification per writer (zero duplicate snapshots!).
    await yieldImmediate()
    const verifiedInputs: VerifiedCheckpointInput[] = []
    for (const t of writers) {
      check(t.ref && t.expected, 'Writer missing verified checkpoint: ' + t.node.id)
      const job = db.job(t.ref)
      const liveSnap = await verifyWorkspaceAsync({ ...job, repo, expected: t.expected })
      check(liveSnap, 'Missing verified workspace snapshot: ' + t.node.id)
      verifiedInputs.push(await loadVerifiedCheckpointInputAsync(t, liveSnap))
      await yieldImmediate()
    }

    // Build all candidate commits & merge trees asynchronously WITHOUT holding `git-admin` lock (P2-02)!
    const gitDirPath = realpathSync(git(repo.path, 'rev-parse', '--absolute-git-dir').trim())
    const commits: { task: Task; commit: string }[] = []
    for (const vi of verifiedInputs) {
      commits.push({
        task: vi.task,
        commit: await buildCandidateCommitFromCasAsync(
          db,
          integrationId,
          repo.path,
          gitDirPath,
          vi,
        ),
      })
    }
    let baselineOid = (commits[0].task.work as Extract<Task['work'], { kind: 'git' }>).base
    for (const c of commits.slice(1)) {
      const b = (c.task.work as Extract<Task['work'], { kind: 'git' }>).base
      if (b !== baselineOid) {
        baselineOid = (
          await spawnGitStrictAsync(['-C', repo.path, 'merge-base', baselineOid, b])
        )
          .toString('utf8')
          .trim()
      }
    }

    let mergedCommit = commits[0].commit
    const leftNames = [commits[0].task.node.id]
    for (let i = 1; i < commits.length; i++) {
      const next = commits[i]
      const merged = await mergeCommitsAsync(repo.path, mergedCommit, next.commit, next.task.node.id)
      if (!merged.ok) {
        const conflictRes: IntegrateResult = {
          run: runId,
          integrationId,
          integrated: false,
          conflict: true,
          files: merged.files,
          conflictTasks: { left: [...leftNames], right: next.task.node.id },
          reason:
            'Merge conflict between [' +
            leftNames.join(', ') +
            '] and ' +
            next.task.node.id +
            ': ' +
            merged.files.join(', '),
          tasks: writerIds,
        }
        finalizeDb('conflict', conflictRes, { cacheRequest: true })
        return conflictRes
      }
      mergedCommit = merged.commit
      leftNames.push(next.task.node.id)
    }
    const candidateTree = (
      await spawnGitStrictAsync(['-C', repo.path, 'rev-parse', mergedCommit + '^{tree}'])
    )
      .toString('utf8')
      .trim()

    // Phase 2: Candidate-tree verification for ALL Git Writers.
    const verifyCfg = getCfg()
    const verifyRepo = verifyCfg.repos[repoKey]
    check(
      verifyRepo &&
        verifyRepo.write &&
        verifyRepo.path === repo.path &&
        gitState(verifyRepo.path) === 'VALID' &&
        identity(common(verifyRepo.path)) === repoCommonId,
      'Repository write grant or Git identity changed before verification',
    )
    for (const t of writers) {
      check(
        authorized(verifyCfg, db.job(t.ref!)),
        'Writer authorization revoked before verification: ' + t.node.id,
      )
    }
    const verifiedGrantSnap = verifyGrantSnapshot(verifyRepo)

    const verifyId = id()
    privateDir(dir(verifyId))
    db.tx(() => {
      db.exec(
        'INSERT INTO integration_artifacts(id,run,integration_id,command,commit_oid,created) VALUES(?,?,?,?,?,?)',
        verifyId,
        runId,
        integrationId,
        '[]',
        mergedCommit,
        Date.now(),
      )
      db.exec(
        'UPDATE integrations SET commit_oid=?,internal_commit_oid=?,baseline_oid=?,candidate_tree=?,verify_ref=?,updated=? WHERE id=?',
        mergedCommit,
        mergedCommit,
        baselineOid,
        candidateTree,
        verifyId,
        Date.now(),
        integrationId,
      )
    })
    verifyRef = verifyId

    const ctrl = new AbortController()
    const timer = setTimeout(() => ctrl.abort(), verifyCfg.timeoutMs)
    timer.unref?.()

    const verifyMiB = verifyCfg.admission.writerMiB
    const reserveMem =
      options.reserveVerifyMemory ??
      (async (miB: number, signal: AbortSignal, key?: string) => {
        signal.throwIfAborted()
        const l = getCfg().admission
        const psi = readPsiMemory()
        const psiRed = Boolean(psi && (psi.fullAvg10 >= 0.2 || psi.someAvg10 >= 5.0))
        check(!psiRed, 'Insufficient host memory headroom for integration verification (memory pressure)')
        const preHosts = buildFallbackHostCharges(db)
        const preVerify = measureVerifyCharges(fallbackVerifyCharges.values())
        const avail = getAvailMem()
        const cgBounds = verifierCgroupBounds()
        const charges: Charge[] = [
          ...sandwichChargeCredits(preHosts, buildFallbackHostCharges(db)),
          ...reconfirmVerifyCharges(preVerify, fallbackVerifyCharges.values()),
        ]
        const headroom = effectiveMemoryHeadroom(
          l,
          charges,
          avail,
          cgBounds.sharedHeadroomMiB,
          cgBounds.privateHeadroomMiB,
          Infinity,
          {
            sharedLimitMiB: cgBounds.sharedLimitMiB,
            daemonPrivateLimitMiB: cgBounds.privateLimitMiB,
          },
        )
        check(
          miB <= headroom.effectiveRemaining,
          'Insufficient host memory headroom for integration verification',
        )
        const token = id()
        fallbackVerifyCharges.set(token, {
          key,
          charge: {
            kind: 'verify',
            reserved: miB,
            measured: 0,
            cgroupMeasured: 0,
            measurementValid: false,
            settled: false,
            hardLimit: miB,
            writer: true,
            starting: false,
          },
        })
        return () => {
          fallbackVerifyCharges.delete(token)
        }
      })

    let releaseMemory: (() => void) | undefined
    let permit: { release(): void } | undefined
    let verifyExecDir: string | undefined
    let verifyIdxPath: string | undefined
    let verifierStarted = false
    const preserveResources = new Set<string>()
    let verifyCmd: string[] = []
    let resultArtifactWritten = false
    const writeVerifyResult = (verified: boolean, fault?: string, reason?: string) => {
      resultArtifactWritten = true
      atomic(
        join(dir(verifyId), 'result'),
        JSON.stringify({
          run: runId,
          integrationId,
          command: verifyCmd,
          baselineOid,
          commit: mergedCommit,
          candidateTree,
          verified,
          ...(fault ? { fault } : {}),
          ...(reason ? { reason } : {}),
        }),
      )
    }

    try {
      // P0-01, P0-02, P1-02 & P2-01: Single authoritative frozen candidate verification architecture!
      // - NO mutable second Git worktree (`tmpTree`) and NO `git worktree add/remove`!
      // - Acquires memory & verifier slot FIRST, then persists `integration_resources` BEFORE
      //   creating `vexec-*` / `vidx-*` so SIGKILL crash recovery cleans 100% of temp resources.
      // - Materializes `/work` exclusively from `candidateTree` + mounts frozen `gitViewFromCommit`
      //   read-only + computes non-overlapping `resolveSafeDepMounts` so host deps NEVER shadow
      //   candidate files and mutable worktree HEAD can NEVER alter verification!
      releaseMemory = await reserveMem(verifyMiB, ctrl.signal, verifyId)
      permit = await verifier(() => getCfg().admission.maxVerifiers, ctrl.signal)

      const tmpRoot = privateDir(join(state, 'tmp'))
      verifyExecDir = join(tmpRoot, 'vexec-' + id())
      // F4: Store verifier `GIT_INDEX_FILE` inside dedicated `0o700` container `vidx-<id>/index`
      // so directory identity is immutable across `read-tree`, `update-index`, and `.lock` renames!
      const verifyIdxDir = join(tmpRoot, 'vidx-' + id())
      verifyIdxPath = join(verifyIdxDir, 'index')
      const resNow = Date.now()
      db.tx(() => {
        db.exec(
          "INSERT OR REPLACE INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,?,?,'verify_exec_dir',NULL,'planned',?,?)",
          verifyExecDir!,
          integrationId,
          verifyId,
          resNow,
          resNow,
        )
        db.exec(
          "INSERT OR REPLACE INTO integration_resources(path,integration_id,verify_id,resource_kind,resource_identity,cleanup_state,created,updated) VALUES(?,?,?,'verify_index_dir',NULL,'planned',?,?)",
          verifyIdxDir,
          integrationId,
          verifyId,
          resNow,
          resNow,
        )
        db.exec(
          "UPDATE integrations SET state='verifying',worktree=NULL,cleanup_state=CASE WHEN cleanup_state='preserved' THEN 'preserved' ELSE 'active' END,updated=? WHERE id=?",
          resNow,
          integrationId,
        )
      })

      const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: verifyIdxPath }
      // P1-04: Start `verify_exec_dir` in `'inspection_pending'` so GC NEVER blindly deletes it
      // on SIGKILL before contamination inspection completes!
      const execDirId = await createExclusiveResourceDir(
        db,
        integrationId,
        verifyExecDir,
        'inspection_pending',
      )
      await createExclusiveResourceDir(db, integrationId, verifyIdxDir)
      await spawnGitStrictAsync(
        [
          '--git-dir=' + shared,
          '-c',
          'core.hooksPath=/dev/null',
          '-c',
          'core.fsmonitor=false',
          'read-tree',
          candidateTree,
        ],
        { env: vIdxEnv, timeoutMs: 60000 },
      )
      const lsTreeRaw = await spawnGitStrictAsync(
        ['--git-dir=' + shared, 'ls-tree', '-r', '-z', candidateTree],
        { timeoutMs: 60000 },
      )
      const expectedEntries = parseStrictLsTreeEntries(lsTreeRaw)
      if (expectedEntries.length > 0) {
        await spawnGitStrictAsync(
          [
            '--git-dir=' + shared,
            '--work-tree=' + verifyExecDir,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            '-c',
            'core.filemode=true',
            'checkout-index',
            '-a',
            '-f',
          ],
          { env: vIdxEnv, timeoutMs: 60000 },
        )
        // Populate stat cache ONCE so read-only `git diff-files` never rewrites `verifyIdxPath`!
        await spawnGitStrictAsync(
          [
            '--git-dir=' + shared,
            '--work-tree=' + verifyExecDir,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            '-c',
            'core.filemode=true',
            'update-index',
            '-q',
            '--refresh',
          ],
          { env: vIdxEnv, timeoutMs: 60000 },
        )
      }

      const facts = resolveFacts(verifyRepo, true, undefined, verifyExecDir)
      verifyCmd = facts.verify
      if (
        facts.verifyKind === 'command' &&
        verifyCmd.length === 4 &&
        verifyCmd[0] === 'git' &&
        verifyCmd[1] === 'diff' &&
        verifyCmd[2] === '--check' &&
        verifyCmd[3] === 'HEAD'
      ) {
        verifyCmd = ['git', 'diff', '--check', baselineOid, mergedCommit]
      }
      const effectiveFacts = { ...facts, verify: verifyCmd, scopedVerify: undefined }
      db.exec(
        'UPDATE integration_artifacts SET command=? WHERE id=?',
        JSON.stringify(verifyCmd),
        verifyId,
      )
      preflightVerify(effectiveFacts, verifyRepo, verifyExecDir)

      if (effectiveFacts.verifyKind === 'command' && effectiveFacts.verify.length) {
        // P0-01, P0-02 & P1-05: Compute candidate-first host dependency mount & cache-overlay plan!
        // Include baseline tracked paths (across `baselineOid` + all writer bases) AND explicitly
        // deleted paths so host dependency mounts NEVER resurrect candidate-deleted baseline files!
        const candidateTracked = new Set(expectedEntries.map((e) => e.rel))
        const baselineTracked = new Set<string>()
        const deletedPaths = new Set<string>()
        const baselineOids = new Set<string>([baselineOid, ...verifiedInputs.map((v) => v.base)])
        for (const bOid of baselineOids) {
          const baseTreeRaw = await spawnGitStrictAsync(
            ['--git-dir=' + shared, 'ls-tree', '-r', '-z', bOid],
            { timeoutMs: 60000 },
          )
          for (const ent of parseStrictLsTreeEntries(baseTreeRaw)) {
            baselineTracked.add(ent.rel)
            if (!candidateTracked.has(ent.rel)) deletedPaths.add(ent.rel)
          }
        }
        for (const vi of verifiedInputs) {
          for (const f of vi.files) {
            if (f.deleted && !candidateTracked.has(f.path)) deletedPaths.add(f.path)
          }
        }
        const depPlan = resolveSafeDepMounts(verifyRepo.path, verifyExecDir, effectiveFacts.deps, {
          candidateTracked,
          baselineTracked,
          deletedPaths,
        })
        const verifyDepMounts = depPlan.mounts

        // Pre-verify physical integrity of `verifyExecDir` BEFORE launching `bwrap`!
        const preModeCheck = await verifyPhysicalModesAsync(verifyExecDir, candidateTree, shared)
        const preUntracked = await spawnGitStrictAsync(
          [
            '--git-dir=' + shared,
            '--work-tree=' + verifyExecDir,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            'ls-files',
            '--others',
            '-z',
          ],
          { env: vIdxEnv },
        )
        const preTrackedDiff = await spawnGitStrictAsync(
          [
            '--git-dir=' + shared,
            '--work-tree=' + verifyExecDir,
            '-c',
            'core.hooksPath=/dev/null',
            '-c',
            'core.fsmonitor=false',
            '-c',
            'core.filemode=true',
            'diff-files',
            '--no-ext-diff',
            '--no-textconv',
            '--no-renames',
            '--name-only',
            '-z',
          ],
          { env: vIdxEnv },
        )
        if (!preModeCheck.ok || preUntracked.length > 0 || preTrackedDiff.length > 0) {
          preserveResources.add(verifyExecDir)
          const contamReason = !preModeCheck.ok
            ? 'Verification sandbox physical permissions contaminated before verification: ' +
              preModeCheck.reason
            : preTrackedDiff.length > 0
              ? 'Verification sandbox was contaminated before verification started'
              : 'Verification sandbox contains unexpected pre-existing untracked/ignored files'
          writeVerifyResult(false, 'verification', contamReason)
          const contamRes: IntegrateResult = {
            run: runId,
            integrationId,
            integrated: false,
            verified: false,
            fault: 'verification',
            verifyRef: verifyId,
            reason: contamReason,
            tasks: writerIds,
          }
          finalizeDb('failed', contamRes, {
            commit: mergedCommit,
            internalCommit: mergedCommit,
            candidateTree,
            verifyRef: verifyId,
            clearReqKey: true,
            cacheRequest: false,
            preservePaths: preserveResources,
          })
          return contamRes
        }

        const preStats: EphemeralTreeEntryStat[] = []
        for (let i = 0; i < expectedEntries.length; i++) {
          if (i > 0 && i % 32 === 0) await yieldImmediate()
          const ent = expectedEntries[i]
          const st = await lstat(join(verifyExecDir, ent.rel), { bigint: true })
          preStats.push({
            rel: ent.rel,
            mode: ent.mode,
            dev: st.dev,
            ino: st.ino,
            size: st.size,
            posixMode: Number(st.mode),
            mtimeNs: st.mtimeNs,
            ctimeNs: st.ctimeNs,
          })
        }
        // Create 0-byte mount-point placeholder so bwrap binds frozen read-only `/work/.git` cleanly.
        const dotGitPlaceholder = join(verifyExecDir, '.git')
        await writeFile(dotGitPlaceholder, '', { mode: 0o600 })
        const dotGitPreStat = await lstat(dotGitPlaceholder, { bigint: true })

        const firstJob = db.job(writers[0].ref!)
        const verifyJob: Job = {
          ...firstJob,
          attempt: verifyId,
          repo: verifyRepo,
          facts: effectiveFacts,
          workspace: {
            kind: 'git',
            writer: true,
            path: verifyExecDir,
            identity: execDirId,
            common: repoCommonId,
            branch: 'HEAD',
            base: mergedCommit,
          },
          verifyWorkDir: verifyExecDir,
          verifyFrozenGit: {
            commonDir: shared,
            expectedCommonIdentity: repoCommonId,
            commitOid: mergedCommit,
            treeOid: candidateTree,
          },
          verifyDepMounts,
          verifyDepCacheOverlays: depPlan.allowCacheOverlay,
          expected: undefined,
        }

        // Record which `verifyDepMounts` target files & ancestor directories did NOT exist before
        // `bwrap` so empty 0-byte file stubs & empty newly-created mount-point dirs created by
        // `bwrap --ro-bind` are cleanly removed (never `rm -rf`) before post-verify Git checks!
        const newDepMountStubs: string[] = []
        const newDepMountDirs = new Set<string>()
        for (const dm of verifyDepMounts) {
          if (!dm.target.startsWith('/work/')) continue
          const relTarget = dm.target.slice(6)
          if (!existsSync(join(verifyExecDir, relTarget))) newDepMountStubs.push(relTarget)
          const parts = relTarget.split('/')
          for (let i = 1; i <= parts.length; i++) {
            const subRel = parts.slice(0, i).join('/')
            if (!existsSync(join(verifyExecDir, subRel))) newDepMountDirs.add(subRel)
          }
        }

        verifierStarted = true
        const outcome = await execute(verifyJob, true, ctrl.signal)
        if (process.platform === 'linux') {
          for (const stubRel of newDepMountStubs) {
            const stubFull = join(verifyExecDir, stubRel)
            try {
              const stubSt = await lstat(stubFull)
              if (stubSt.isFile() && !stubSt.isSymbolicLink() && stubSt.size === 0) {
                await unlink(stubFull)
              }
            } catch {}
          }
          // Remove newly-created empty mount-point directories deepest-first (rmdir only!).
          const sortedNewDirs = [...newDepMountDirs].sort(
            (a, b) => b.split('/').length - a.split('/').length || b.localeCompare(a),
          )
          for (const dirRel of sortedNewDirs) {
            const dirFull = join(verifyExecDir, dirRel)
            try {
              const dSt = await lstat(dirFull)
              if (dSt.isDirectory() && !dSt.isSymbolicLink()) {
                await rmdir(dirFull)
              }
            } catch {}
          }
        }
        let verified = Boolean(outcome.verified)
        let fault: string | undefined = outcome.fault
        let reason: string | undefined = outcome.reason
        if (verified) {
          // Confirm mount-point `.git` placeholder is unchanged, then remove it before Git checks.
          let dotGitOk = false
          try {
            const dgSt = await lstat(dotGitPlaceholder, { bigint: true })
            dotGitOk =
              dgSt.isFile() &&
              !dgSt.isSymbolicLink() &&
              dgSt.dev === dotGitPreStat.dev &&
              dgSt.ino === dotGitPreStat.ino &&
              dgSt.size === 0n
            if (dotGitOk) await unlink(dotGitPlaceholder)
          } catch {
            dotGitOk = false
          }
          if (!dotGitOk) {
            verified = false
            fault = 'verification'
            reason = 'Integrated verifier tampered with .git boundary'
            preserveResources.add(verifyExecDir)
          } else {
            const postCheck = await verifyExecDirIntegrityAsync(
              verifyExecDir,
              shared,
              verifyIdxPath,
              candidateTree,
              preStats,
            )
            if (!postCheck.ok) {
              verified = false
              fault = 'verification'
              reason = postCheck.reason
              if (postCheck.reason.includes('Git inspection failed') || postCheck.reason.includes('integrity check failed')) {
                preserveResources.add(verifyExecDir)
              }
            }
          }
        }
        writeVerifyResult(verified, fault, reason)
        if (!verified) {
          const failRes: IntegrateResult = {
            run: runId,
            integrationId,
            integrated: false,
            verified: false,
            fault: fault ?? 'verification',
            verifyRef: verifyId,
            reason: reason ?? 'Final integrated verification failed',
            tasks: writerIds,
          }
          finalizeDb('failed', failRes, {
            commit: mergedCommit,
            internalCommit: mergedCommit,
            candidateTree,
            verifyRef: verifyId,
            cacheRequest: true,
            preservePaths: preserveResources,
          })
          return failRes
        }
      } else {
        writeVerifyResult(true)
      }
    } catch (phase2Err) {
      // P2-02: Return structured IntegrateResult containing verifyRef & integrationId so
      // CLI/MCP callers can immediately read the failure artifact via `omen_read`!
      const msg = err(phase2Err)
      if (!resultArtifactWritten) {
        try {
          writeVerifyResult(false, 'verification', msg)
        } catch {}
      }
      const prepFailRes: IntegrateResult = {
        run: runId,
        integrationId,
        integrated: false,
        verified: false,
        fault: 'verification',
        verifyRef: verifyId,
        reason: msg,
        tasks: writerIds,
      }
      finalizeDb('failed', prepFailRes, {
        commit: mergedCommit,
        internalCommit: mergedCommit,
        candidateTree,
        verifyRef: verifyId,
        refOwned: 0,
        clearReqKey: true,
        cacheRequest: false,
        preservePaths: preserveResources,
      })
      publishedDbCommitted = true
      return prepFailRes
    } finally {
      clearTimeout(timer)
      try {
        permit?.release()
      } catch {}
      try {
        // If verifier never started (e.g. `preflightVerify` threw), verify `verifyExecDir` has NO
        // unexpected files or edits before deleting it; preserve on any contamination or check error!
        if (
          !verifierStarted &&
          verifyExecDir &&
          !preserveResources.has(verifyExecDir) &&
          existsSync(verifyExecDir) &&
          verifyIdxPath &&
          existsSync(verifyIdxPath)
        ) {
          try {
            const vIdxEnvClean = { ...gitEnv(), GIT_INDEX_FILE: verifyIdxPath }
            const [uOut, dOut, mRes] = await Promise.all([
              spawnGitStrictAsync(
                [
                  '--git-dir=' + shared,
                  '--work-tree=' + verifyExecDir,
                  '-c',
                  'core.hooksPath=/dev/null',
                  '-c',
                  'core.fsmonitor=false',
                  'ls-files',
                  '--others',
                  '-z',
                ],
                { env: vIdxEnvClean },
              ),
              spawnGitStrictAsync(
                [
                  '--git-dir=' + shared,
                  '--work-tree=' + verifyExecDir,
                  '-c',
                  'core.hooksPath=/dev/null',
                  '-c',
                  'core.fsmonitor=false',
                  '-c',
                  'core.filemode=true',
                  'diff-files',
                  '--no-ext-diff',
                  '--no-textconv',
                  '--no-renames',
                  '--name-only',
                  '-z',
                ],
                { env: vIdxEnvClean },
              ),
              verifyPhysicalModesAsync(verifyExecDir, candidateTree, shared),
            ])
            if (uOut.length > 0 || dOut.length > 0 || !mRes.ok) {
              preserveResources.add(verifyExecDir)
            }
          } catch {
            preserveResources.add(verifyExecDir)
          }
        }
        // P1-04: Only promote `verify_exec_dir` from `'inspection_pending'` -> `'active'` once
        // contamination inspection succeeded and it is NOT in `preserveResources`!
        if (verifyExecDir && !preserveResources.has(verifyExecDir)) {
          try {
            db.exec(
              "UPDATE integration_resources SET cleanup_state='active',updated=? WHERE path=? AND cleanup_state='inspection_pending'",
              Date.now(),
              verifyExecDir,
            )
          } catch {}
        }
        // P2-01: Clean up all persisted `integration_resources` (`vexec-*` & `vidx-*`) with strict
        // identity & containment verification; only mark `integrations.cleanup_state='removed'`
        // once ALL associated resources are confirmed deleted!
        const resState = await cleanupIntegrationResourcesAsync(
          db,
          integrationId,
          preserveResources,
        )
        if (resState !== 'none') {
          try {
            db.exec(
              'UPDATE integrations SET cleanup_state=?,worktree=?,updated=? WHERE id=?',
              resState,
              resState === 'preserved' && verifyExecDir && preserveResources.has(verifyExecDir)
                ? verifyExecDir
                : null,
              Date.now(),
              integrationId,
            )
          } catch {}
        }
      } finally {
        releaseMemory?.()
      }
    }

    db.exec(
      "UPDATE integrations SET state='ready_to_publish',worktree=CASE WHEN cleanup_state='preserved' THEN worktree ELSE NULL END,updated=? WHERE id=?",
      Date.now(),
      integrationId,
    )

    // Phase 3A (P0-01): Run all async workspace snapshot re-verifications BEFORE acquiring the
    // final publish lock and BEFORE the synchronous, non-yielding commit critical section!
    const prePubCfg = getCfg()
    const prePubRepo = prePubCfg.repos[repoKey]
    check(
      prePubRepo && prePubRepo.write && prePubRepo.path === repo.path,
      'Repository write grant changed during integration',
    )
    for (const t of writers) {
      const job = db.job(t.ref!)
      await verifyWorkspaceAsync({ ...job, repo: prePubRepo, expected: t.expected })
    }

    const zeroOid = '0'.repeat(mergedCommit.length)
    publishZeroOid = zeroOid
    let publishedCommit = mergedCommit
    let merged = false
    let mergeState: MergeState = options.merge ? 'skipped' : 'none'
    let mergeSkippedReason: string | undefined
    let reusedExistingRef = false
    let refOwned = false

    // Phase 3B (P0-01 & P1-01): Acquire async FIFO + kernel git-admin lock, then execute the
    // ENTIRE final authorization check, conditional SQLite publish reservation, and Git publish
    // SYNCHRONOUSLY with ZERO `await`s inside the callback!
    return await withGitAdminLockAsync(
      identity(shared),
      () => {
        // Re-validate ALL authorization, policy, Git identity, epoch, task, writer, lease & request
        // invariants AFTER the final `await` with ZERO further async yields!
        const freshCfg = getCfg()
        const freshRepo = freshCfg.repos[repoKey]
        check(
          freshRepo && freshRepo.write && freshRepo.path === repo.path,
          'Repository write grant changed during integration',
        )
        check(
          gitState(freshRepo.path) === 'VALID' && identity(common(freshRepo.path)) === repoCommonId,
          'Repository Git identity changed during integration',
        )
        check(
          verifyGrantSnapshot(freshRepo) === verifiedGrantSnap,
          'Repository verification policy changed during integration',
        )
        const freshRun = db.row('SELECT epoch FROM runs WHERE id=?', runId)
        check(freshRun && freshRun.epoch === epoch, 'Run epoch changed during integration')
        const freshTasks = db.all(runId)
        check(
          freshTasks.length > 0 &&
            freshTasks.every((t) => ['succeeded', 'accepted'].includes(t.phase)),
          'Run state changed during integration',
        )
        const freshWriters = freshTasks.filter((t) => t.node.access === 'rw')
        check(
          freshWriters.length === writers.length &&
            freshWriters.every((fw, i) => {
              const orig = writers[i]
              return (
                fw.id === orig.id &&
                fw.ref === orig.ref &&
                fw.expected === orig.expected &&
                !fw.workspaceReleasedAt &&
                stable(fw.work) === stable(orig.work)
              )
            }),
          'Writer set or checkpoint changed during integration',
        )
        const liveLease = db.row('SELECT holder FROM leases WHERE k=?', 'integrate:' + runId)
        check(liveLease?.holder === integrationId, 'Integration lease lost before publish')
        const liveInt = db.row(
          'SELECT state, epoch, req_key, req_digest FROM integrations WHERE id=?',
          integrationId,
        )
        check(
          liveInt &&
            liveInt.state === 'ready_to_publish' &&
            liveInt.epoch === epoch &&
            (!options.reqKey ||
              (liveInt.req_key === options.reqKey && liveInt.req_digest === effectiveReqDigest)),
          'Integration state or ownership changed before publish',
        )
        if (options.reqKey && effectiveReqDigest) {
          const liveReq = db.row('SELECT digest, status FROM requests WHERE k=?', options.reqKey)
          check(
            liveReq && liveReq.digest === effectiveReqDigest && liveReq.status === 'pending',
            'Integration request ownership changed before publish',
          )
        }
        for (const t of freshWriters) {
          const job = db.job(t.ref!)
          check(
            authorized(freshCfg, job),
            'Writer authorization revoked during integration: ' + t.node.id,
          )
          const w = t.work as Extract<Task['work'], { kind: 'git' }>
          check(
            existsSync(w.path) &&
              realpathSync(w.path) === w.path &&
              identity(w.path) === w.identity &&
              git(w.path, 'rev-parse', 'HEAD').trim() === w.base,
            'Writer workspace identity changed before publish: ' + t.node.id,
          )
        }
        check(
          git(freshRepo.path, 'rev-parse', mergedCommit + '^{tree}').trim() === candidateTree,
          'Candidate commit tree mismatch before publish',
        )

        // P2-03: Check internal ref BEFORE mutating Git; refuse overwrite if unexpectedly diverged!
        const oldInternalOid = readRefOid(freshRepo.path, internalRef)
        if (
          oldInternalOid &&
          oldInternalOid !== mergedCommit &&
          !isAncestor(freshRepo.path, oldInternalOid, mergedCommit)
        ) {
          const intDivRes: IntegrateResult = {
            run: runId,
            integrationId,
            integrated: false,
            conflict: true,
            branch: targetBranch,
            internalRef,
            commit: mergedCommit,
            verifiedCandidateOid: mergedCommit,
            verified: true,
            reason:
              'Internal candidate ref ' +
              internalRef +
              ' diverged unexpectedly (' +
              oldInternalOid.slice(0, 12) +
              '); refusing overwrite',
            ...(verifyRef ? { verifyRef } : {}),
            tasks: writerIds,
          }
          finalizeDb('conflict', intDivRes, {
            branch: targetBranch,
            commit: mergedCommit,
            candidateTree,
            verifyRef,
            cacheRequest: true,
          })
          return intDivRes
        }
        const expectedInternalOldOid = oldInternalOid ?? zeroOid

        // Helper: Persist internal ref ownership BEFORE CAS `git update-ref` (P2-03).
        const persistAndPinInternalRef = (alreadyPersistedOwnership = false) => {
          if (!alreadyPersistedOwnership) {
            db.tx(() => {
              db.exec(
                'UPDATE integrations SET internal_expected_old_oid=?,internal_commit_oid=?,updated=? WHERE id=?',
                expectedInternalOldOid,
                mergedCommit,
                Date.now(),
                integrationId,
              )
              recordRefOwnership(
                db,
                repoCommonId,
                internalRef,
                runId,
                repoKey,
                freshRepo.path,
                mergedCommit,
                integrationId,
                'owned',
              )
            })
          }
          if (oldInternalOid !== mergedCommit) {
            git(freshRepo.path, 'update-ref', internalRef, mergedCommit, expectedInternalOldOid)
          }
        }

        // P0-01: Conditional SQLite publish reservation — atomically verifies run epoch,
        // integration state, lease ownership, and all task phases BEFORE crossing into `publishing`!
        const reservePublishState = (commitOidVal: string, expectedOldOidVal: string) => {
          db.tx(() => {
            const upd = db.exec(
              `UPDATE integrations
               SET state='publishing',branch=?,commit_oid=?,internal_commit_oid=?,internal_expected_old_oid=?,expected_old_oid=?,candidate_tree=?,merge_requested=?,merge_state=?,ref_owned=0,updated=?
               WHERE id=? AND run=? AND epoch=? AND state='ready_to_publish'
                 AND EXISTS(SELECT 1 FROM runs WHERE id=? AND epoch=?)
                 AND EXISTS(SELECT 1 FROM leases WHERE k=? AND holder=?)
                 AND NOT EXISTS(SELECT 1 FROM tasks WHERE run=? AND phase NOT IN ('succeeded','accepted'))`,
              targetBranch,
              commitOidVal,
              mergedCommit,
              expectedInternalOldOid,
              expectedOldOidVal,
              candidateTree,
              options.merge ? 1 : 0,
              options.merge ? 'pending' : 'none',
              Date.now(),
              integrationId,
              runId,
              epoch,
              runId,
              epoch,
              'integrate:' + runId,
              integrationId,
              runId,
            )
            check(
              upd.changes === 1,
              'Integration publish reservation rejected: run epoch, task phase, state, or lease changed',
            )
            recordRefOwnership(
              db,
              repoCommonId,
              internalRef,
              runId,
              repoKey,
              freshRepo.path,
              mergedCommit,
              integrationId,
              'owned',
            )
          })
        }

        const oldOid = readRefOid(freshRepo.path, targetRef)
        const checkedOut = checkedOutBranches(freshRepo.path).get(targetRef) ?? []

        // P1-03: Check `checkedOut.length > 0` FIRST — BEFORE reused-OID, reused-tree, --merge, or push!
        if (checkedOut.length > 0) {
          persistAndPinInternalRef(false)
          const coRes: IntegrateResult = {
            run: runId,
            integrationId,
            integrated: false,
            conflict: true,
            branch: targetBranch,
            internalRef,
            commit: mergedCommit,
            verifiedCandidateOid: mergedCommit,
            verified: true,
            reason:
              'Target branch ' +
              targetBranch +
              ' is currently checked out at ' +
              checkedOut.join(', ') +
              '; verified commit preserved at ' +
              internalRef +
              ' (switch branches or run `git merge --ff-only ' +
              mergedCommit +
              '`)',
            ...(verifyRef ? { verifyRef } : {}),
            tasks: writerIds,
          }
          finalizeDb('conflict', coRes, {
            branch: targetBranch,
            commit: mergedCommit,
            internalCommit: mergedCommit,
            recordInternalOwnership: true,
            candidateTree,
            verifyRef,
            cacheRequest: true,
          })
          return coRes
        }

        // P0-01 & P1-04: Explicit --merge persists `merge_state='applying'` BEFORE invoking `git merge`,
        // checks `curHead === initialHead` before AND `postHead.ref === initialHead.ref` after, and
        // escalates to `reconcile` if an unexpected branch was mutated!
        const executeSafeMergeOfVerifiedCandidate = () => {
          const curHead = readHeadState(freshRepo.path)
          if (curHead.ref !== initialHead.ref || curHead.oid !== initialHead.oid) {
            mergeState = 'skipped'
            mergeSkippedReason =
              'Repository branch or HEAD changed during integration (was ' +
              (initialHead.ref ?? 'detached') +
              '@' +
              initialHead.oid.slice(0, 12) +
              ', now ' +
              (curHead.ref ?? 'detached') +
              '@' +
              curHead.oid.slice(0, 12) +
              '); integrated safely to branch ' +
              targetBranch
            return
          }
          const dirty = git(freshRepo.path, 'status', '--porcelain').trim()
          const collisions = findOverwriteCollisions(freshRepo.path, mergedCommit)
          if (dirty) {
            mergeState = 'skipped'
            mergeSkippedReason =
              'Working tree has uncommitted changes; integrated safely to branch ' + targetBranch
            return
          }
          if (!curHead.ref) {
            mergeState = 'skipped'
            mergeSkippedReason = 'HEAD is detached; integrated safely to branch ' + targetBranch
            return
          }
          if (collisions.length) {
            mergeState = 'skipped'
            mergeSkippedReason =
              'Untracked or ignored file(s) would be overwritten (' +
              collisions.slice(0, 5).join(', ') +
              '); integrated safely to branch ' +
              targetBranch
            return
          }
          if (!isAncestor(freshRepo.path, 'HEAD', mergedCommit)) {
            mergeState = 'skipped'
            mergeSkippedReason =
              'Current branch diverged from writer baseline; integrated safely to branch ' +
              targetBranch
            return
          }
          // P1-01 & P1-04: Durably mark `merge_state='applying'` AND record `initial_index_tree`
          // BEFORE invoking `git merge --ff-only`, then evaluate outcome via shared `assessMergeOutcome`!
          const preMergeIndexTree = git(freshRepo.path, 'write-tree').trim()
          mergeAttempted = true
          db.exec(
            "UPDATE integrations SET merge_state='applying',initial_index_tree=?,updated=? WHERE id=?",
            preMergeIndexTree,
            Date.now(),
            integrationId,
          )
          mergeState = 'applying'
          let mergeThrewErr: unknown
          try {
            git(freshRepo.path, 'merge', '--ff-only', '--no-overwrite-ignore', mergedCommit)
          } catch (mergeErr) {
            mergeThrewErr = mergeErr
          }
          const assessed = assessMergeOutcome(
            freshRepo.path,
            initialHead.ref,
            initialHead.oid,
            preMergeIndexTree,
            mergedCommit,
          )
          if (assessed === 'merged') {
            gitMutationSucceeded = true
            merged = true
            mergeState = 'merged'
          } else if (assessed === 'skipped') {
            merged = false
            mergeState = 'skipped'
            mergeSkippedReason =
              (mergeThrewErr
                ? 'Fast-forward merge failed (' + err(mergeThrewErr) + ')'
                : 'Fast-forward merge did not advance branch') +
              '; integrated safely to branch ' +
              targetBranch
          } else {
            leftInReconcile = true
            mergeState = 'reconcile'
            const reason = mergeThrewErr
              ? 'Fast-forward --merge failed with partial working-tree/index or branch mutation (' +
                err(mergeThrewErr) +
                '); operator reconciliation required'
              : 'Fast-forward --merge left unexpected HEAD, index, or working-tree state; operator reconciliation required'
            const recRes: IntegrateResult = {
              run: runId,
              integrationId,
              integrated: false,
              branch: targetBranch,
              internalRef,
              commit: publishedCommit,
              verifiedCandidateOid: mergedCommit,
              merged: false,
              mergeState: 'reconcile',
              verified: true,
              reason,
              ...(verifyRef ? { verifyRef } : {}),
              tasks: writerIds,
            }
            db.exec(
              "UPDATE integrations SET state='reconcile',merge_state='reconcile',result=?,updated=? WHERE id=?",
              JSON.stringify(recRes),
              Date.now(),
              integrationId,
            )
            throw Error(reason)
          }
        }

        // P1-02: Shared atomic ref-transaction verification helper used by BOTH reuse & first-publish!
        const assertTargetRefIntact = (expectedOidVal: string, stage: string) => {
          const ok =
            verifyRefTransaction(freshRepo.path, targetRef, expectedOidVal) &&
            readRefOid(freshRepo.path, targetRef) === expectedOidVal
          if (!ok) {
            const liveNow = readRefOid(freshRepo.path, targetRef)
            const reason =
              'Target branch ' +
              targetBranch +
              ' diverged concurrently (' +
              stage +
              ': expected ' +
              expectedOidVal.slice(0, 12) +
              ', observed ' +
              (liveNow ? liveNow.slice(0, 12) : 'absent') +
              '); operator reconciliation required'
            leftInReconcile = true
            const recRes: IntegrateResult = {
              run: runId,
              integrationId,
              integrated: false,
              branch: targetBranch,
              internalRef,
              commit: liveNow ?? expectedOidVal,
              verifiedCandidateOid: mergedCommit,
              merged,
              mergeState: options.merge ? 'reconcile' : 'none',
              verified: true,
              reason,
              ...(verifyRef ? { verifyRef } : {}),
              tasks: writerIds,
            }
            db.exec(
              "UPDATE integrations SET state='reconcile',merge_state=?,result=?,updated=? WHERE id=?",
              options.merge ? 'reconcile' : 'none',
              JSON.stringify(recRes),
              Date.now(),
              integrationId,
            )
            throw Error(reason)
          }
        }

        if (oldOid) {
          const oldTree = git(freshRepo.path, 'rev-parse', oldOid + '^{tree}').trim()
          if (oldOid === mergedCommit || oldTree === candidateTree) {
            publishedCommit = oldOid
            reusedExistingRef = true
            refOwned = false
            publishExpectedOldOid = oldOid
            reservePublishState(publishedCommit, oldOid)
            publishingIntentDurable = true
            gitMutationStarted = true
            persistAndPinInternalRef(true)

            const verifyTargetStillMatches = () =>
              verifyRefTransaction(freshRepo.path, targetRef, oldOid) &&
              readRefOid(freshRepo.path, targetRef) === oldOid

            if (!verifyTargetStillMatches()) {
              const liveNow = readRefOid(freshRepo.path, targetRef)
              const changedRes: IntegrateResult = {
                run: runId,
                integrationId,
                integrated: false,
                conflict: true,
                branch: targetBranch,
                internalRef,
                commit: mergedCommit,
                verifiedCandidateOid: mergedCommit,
                verified: true,
                reason:
                  'Target branch ' +
                  targetBranch +
                  ' changed concurrently from ' +
                  oldOid.slice(0, 12) +
                  ' to ' +
                  (liveNow ? liveNow.slice(0, 12) : 'absent') +
                  ' during reuse verification; verified commit preserved at ' +
                  internalRef,
                ...(verifyRef ? { verifyRef } : {}),
                tasks: writerIds,
              }
              finalizeDb('conflict', changedRes, {
                branch: targetBranch,
                commit: liveNow ?? mergedCommit,
                internalCommit: mergedCommit,
                recordInternalOwnership: true,
                candidateTree,
                verifyRef,
                refOwned: 0,
                clearReqKey: true,
                cacheRequest: false,
              })
              publishedDbCommitted = true
              return changedRes
            }

            if (options.merge) {
              assertTargetRefIntact(oldOid, 'before --merge')
              executeSafeMergeOfVerifiedCandidate()
            }
            assertTargetRefIntact(oldOid, 'before publish commit')

            const okRes: IntegrateResult = {
              run: runId,
              integrationId,
              integrated: true,
              branch: targetBranch,
              internalRef,
              commit: publishedCommit,
              verifiedCandidateOid: mergedCommit,
              merged,
              mergeState,
              ...(mergeSkippedReason ? { mergeSkippedReason } : {}),
              reusedExistingRef: true,
              refOwned: false,
              verified: true,
              ...(verifyRef ? { verifyRef } : {}),
              tasks: writerIds,
            }
            finalizeDb('published', okRes, {
              branch: targetBranch,
              commit: publishedCommit,
              internalCommit: mergedCommit,
              recordInternalOwnership: true,
              expectedOldOid: oldOid,
              candidateTree,
              mergeState,
              refOwned: 0,
              ownershipState: 'external',
              cacheRequest: true,
              eventDetail: targetBranch + '@' + publishedCommit.slice(0, 12),
            })
            publishedDbCommitted = true
            try {
              atomic(join(dir(writers[0].ref!), 'integrate.json'), JSON.stringify(okRes))
            } catch {}
            return okRes
          }
          if (!isAncestor(freshRepo.path, oldOid, mergedCommit)) {
            persistAndPinInternalRef(false)
            const divRes: IntegrateResult = {
              run: runId,
              integrationId,
              integrated: false,
              conflict: true,
              branch: targetBranch,
              internalRef,
              commit: mergedCommit,
              verifiedCandidateOid: mergedCommit,
              verified: true,
              reason:
                'Target branch ' +
                targetBranch +
                ' has diverged (' +
                oldOid.slice(0, 12) +
                '); refusing non-fast-forward update',
              ...(verifyRef ? { verifyRef } : {}),
              tasks: writerIds,
            }
            finalizeDb('conflict', divRes, {
              branch: targetBranch,
              commit: oldOid,
              internalCommit: mergedCommit,
              recordInternalOwnership: true,
              candidateTree,
              verifyRef,
              cacheRequest: true,
            })
            return divRes
          }
        }

        // Persist `publishing` + internal ref ownership FIRST (P0-01, P1-01, P2-03), THEN CAS pin internalRef + atomic pushBranchRef!
        const expectedOldOid = oldOid ?? zeroOid
        publishExpectedOldOid = expectedOldOid
        reservePublishState(mergedCommit, expectedOldOid)
        publishingIntentDurable = true
        gitMutationStarted = true
        persistAndPinInternalRef(true)

        const pushRes = pushBranchRef(freshRepo.path, mergedCommit, targetRef, oldOid)
        if (pushRes.ok) {
          gitMutationSucceeded = true
          if (pushRes.mutated) {
            refOwned = true
          } else {
            reusedExistingRef = true
            refOwned = false
          }
        } else {
          const live = readRefOid(freshRepo.path, targetRef)
          if (pushRes.checkedOut && (live ?? zeroOid) === expectedOldOid) {
            const coRes: IntegrateResult = {
              run: runId,
              integrationId,
              integrated: false,
              conflict: true,
              branch: targetBranch,
              internalRef,
              commit: mergedCommit,
              verifiedCandidateOid: mergedCommit,
              verified: true,
              reason:
                'Target branch ' +
                targetBranch +
                ' was concurrently checked out before publish; verified commit preserved at ' +
                internalRef,
              ...(verifyRef ? { verifyRef } : {}),
              tasks: writerIds,
            }
            finalizeDb('conflict', coRes, {
              branch: targetBranch,
              commit: mergedCommit,
              internalCommit: mergedCommit,
              recordInternalOwnership: true,
              candidateTree,
              verifyRef,
              refOwned: 0,
              cacheRequest: true,
            })
            publishedDbCommitted = true
            return coRes
          }
          if (live === mergedCommit) {
            gitMutationSucceeded = true
            reusedExistingRef = true
            refOwned = false
          } else if ((live ?? zeroOid) === expectedOldOid) {
            throw Error('Failed to publish ref ' + targetRef + ': ' + pushRes.stderr)
          } else {
            leftInReconcile = true
            db.exec(
              "UPDATE integrations SET state='reconcile',updated=? WHERE id=?",
              Date.now(),
              integrationId,
            )
            throw Error('Concurrent ref modification during publish: ' + pushRes.stderr)
          }
        }

        if (options.merge) {
          assertTargetRefIntact(publishedCommit, 'before --merge')
          executeSafeMergeOfVerifiedCandidate()
        }
        assertTargetRefIntact(publishedCommit, 'before publish commit')

        const okRes: IntegrateResult = {
          run: runId,
          integrationId,
          integrated: true,
          branch: targetBranch,
          internalRef,
          commit: publishedCommit,
          verifiedCandidateOid: mergedCommit,
          merged,
          mergeState,
          ...(mergeSkippedReason ? { mergeSkippedReason } : {}),
          ...(reusedExistingRef ? { reusedExistingRef } : {}),
          refOwned,
          verified: true,
          ...(verifyRef ? { verifyRef } : {}),
          tasks: writerIds,
        }
        finalizeDb('published', okRes, {
          branch: targetBranch,
          commit: publishedCommit,
          internalCommit: mergedCommit,
          recordInternalOwnership: true,
          expectedOldOid: oldOid ?? zeroOid,
          candidateTree,
          mergeState,
          refOwned: refOwned ? 1 : 0,
          ownershipState: refOwned ? 'owned' : 'external',
          cacheRequest: true,
          eventDetail: targetBranch + '@' + publishedCommit.slice(0, 12),
        })
        publishedDbCommitted = true
        try {
          atomic(join(dir(writers[0].ref!), 'integrate.json'), JSON.stringify(okRes))
        } catch {}
        return okRes
      },
      90,
    )
  } catch (e) {
    if (!publishedDbCommitted && !leftInReconcile) {
      let confirmedNoGitSideEffect = !publishingIntentDurable && !gitMutationStarted
      if (
        !confirmedNoGitSideEffect &&
        !gitMutationSucceeded &&
        !mergeAttempted &&
        publishExpectedOldOid &&
        publishZeroOid
      ) {
        try {
          const live = readRefOid(repo.path, targetRef)
          const mergeUntouched =
            !options.merge ||
            !initialHead.ref ||
            readRefOid(repo.path, initialHead.ref) === initialHead.oid
          if ((live ?? publishZeroOid) === publishExpectedOldOid && mergeUntouched) {
            confirmedNoGitSideEffect = true
          }
        } catch {}
      }
      if (confirmedNoGitSideEffect) {
        const errRes: IntegrateResult = {
          run: runId,
          integrationId,
          integrated: false,
          reason: err(e),
          ...(verifyRef ? { verifyRef } : {}),
          tasks: writerIds,
        }
        try {
          finalizeDb('failed', errRes, {
            verifyRef,
            refOwned: 0,
            clearReqKey: true,
            cacheRequest: false,
          })
        } catch {
          try {
            db.exec('DELETE FROM leases WHERE holder=?', integrationId)
          } catch {}
        }
      }
    }
    throw e
  } finally {
    activeIntegrations.delete(integrationId)
  }
}
