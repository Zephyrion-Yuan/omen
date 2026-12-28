import {
  mkdirSync,
  chmodSync,
  fchmodSync,
  readSync,
  writeSync,
  closeSync,
  fstatSync,
  linkSync,
  renameSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
  fsyncSync,
  constants,
  realpathSync,
  readdirSync,
  readFileSync,
  lstatSync,
  readlinkSync,
  existsSync,
  statSync,
  openSync,
} from 'node:fs'
import { lstat, open as openAsync, readdir, readlink as readlinkAsync } from 'node:fs/promises'
import { createHash, randomUUID } from 'node:crypto'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { join, dirname, sep, resolve } from 'node:path'
import { createRequire } from 'node:module'
import type { DatabaseSync as DatabaseSyncType } from 'node:sqlite'
import { check, hash, atomic, dir, privateDir, state, stable } from './paths.js'
import {
  isTransientFsError,
  isTransientGitSubprocessError,
  OperationalFsError,
  probeFileExistsStrict,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import { flockAsync, flockSync } from './flock.js'
import type { Repo, WorkspaceLease, Job } from './types.js'

import {
  decodeStrictUtf8Path,
  decodeStrictUtf8Records,
  decodeStrictUtf8RecordsAsync,
  deleteBranchRefAtomic,
  git,
  gitEnv,
  gitRaw,
  gitState,
  splitRawNulBuffers,
  writerKind,
} from './git-capability.js'
export { git, gitState } from './git-capability.js'
import {
  allocateCopy,
  copyChanges,
  copySnapshot,
  copySnapshotAsync,
  copyCheckpoint,
  ensureCopyContainerDurable,
  identity,
  loadValidatedCopyManifest,
  loadValidatedCopyManifestEnvelope,
  materializeFrozenCopyVerifyDir,
  MAX_COPY_MANIFEST_BYTES,
  readDirStrictUtf8Sync,
  verifyCopyTreeExactAgainstManifest,
} from './copy.js'
export function overlap(a: string, b: string) {
  return a === b || a.startsWith(b + sep) || b.startsWith(a + sep)
}

// R36 P1-05: Durable allocation receipt written inside the attempt directory before the allocation
// worker returns, recovered before any second allocation or crash/SQLite-busy retry, and removed
// only after SQLite ownership (`t.work`) commits!
// R48 P1-03 & R49 P1-01: Verify exact file-by-file baseline equivalence (INCLUDING excluded
// directories such as `dist/`, `build/`, `node_modules/` and `base/`) using streaming manifest
// verification decoupled from auto-GC's 4 MiB/32 MiB limits so valid >4 MiB Copy writers launch!
function verifyUnlaunchedCopyBaseline(
  w: Extract<WorkspaceLease, { kind: 'copy' }>,
  env: ReturnType<typeof loadValidatedCopyManifestEnvelope>,
): string | null {
  const workErr = verifyCopyTreeExactAgainstManifest(w.path, env.files)
  if (workErr) return workErr
  const baseErr = verifyCopyTreeExactAgainstManifest(join(dirname(w.path), 'base'), env.files)
  if (baseErr) return 'Base directory check failed: ' + baseErr
  return null
}

// R48 P1-02, R49 P1-01 & R51 P1-04: Verify persisted `worktree-meta/<task>.json` initial
// baseline (`identity`, plus `base`/`branch`/`common` when present or required by receiptless
// recovery!). Pre-upgrade HEAD metadata lacks `base`/`branch`/`common` — allow legacy metadata
// ONLY when `requireBase === false` (i.e. `w.base` already came from an authoritative persisted
// lease/receipt and live HEAD matched `w.base`!).
function verifyUnlaunchedGitMetaBaseline(
  taskId: string,
  w: Extract<WorkspaceLease, { kind: 'git' }>,
  requireBase = true,
): string | null {
  const metaPath = join(state, 'worktree-meta', taskId + '.json')
  const readRes = readRegularFileNonBlockingSync(metaPath, 1024 * 1024, { throwTransient: true })
  if (!readRes.ok) {
    return readRes.missing
      ? 'Missing initial worktree-meta baseline for unlaunched Git worktree'
      : 'Unreadable initial worktree-meta baseline: ' + readRes.reason
  }
  let meta: any
  try {
    meta = JSON.parse(readRes.data.toString('utf8'))
  } catch {
    return 'Corrupt initial worktree-meta JSON'
  }
  if (!meta || typeof meta !== 'object' || meta.identity !== w.identity) {
    return 'Unlaunched Git worktree identity differs from initial allocation metadata'
  }
  const hasBaseFields =
    meta.base !== undefined || meta.branch !== undefined || meta.common !== undefined
  if (requireBase || hasBaseFields) {
    if (
      typeof meta.base !== 'string' ||
      meta.base !== w.base ||
      meta.branch !== w.branch ||
      meta.common !== w.common
    ) {
      return 'Unlaunched Git worktree HEAD, branch, or common dir differs from initial allocation metadata'
    }
  }
  // R52 P1-03 & R53 P1-04: Compare live physical worktree inventory against the recorded initial
  // allocation inventory whenever `gcInventoryState === 'ready'`, propagating transient FS errors
  // (`throwTransient: true`) so `EIO`/`EMFILE` retries cleanly instead of escalating to reconcile!
  if (meta.gcInventoryState === 'ready') {
    if (typeof meta.gcInventory !== 'string' || !/^[0-9a-f]{64}$/.test(meta.gcInventory)) {
      return 'Corrupt initial worktree-meta physical inventory digest'
    }
    const liveInv = computeGitGcInventory(w.path, { throwTransient: true })
    if (liveInv.state !== 'ready') {
      return 'Unlaunched Git worktree physical baseline unavailable: ' + liveInv.reason
    }
    if (liveInv.digest !== meta.gcInventory) {
      return 'Unlaunched Git worktree physical baseline changed since allocation'
    }
  }
  return null
}

export function writeAllocReceipt(
  attemptId: string,
  taskId: string,
  workspace: WorkspaceLease,
): void {
  const receiptPath = join(privateDir(dir(attemptId)), 'alloc-receipt')
  atomic(receiptPath, JSON.stringify({ attempt: attemptId, task: taskId, workspace }))
}

export type RecoveredAllocation =
  | { state: 'absent' }
  | { state: 'found'; workspace: WorkspaceLease; hasReceipt: boolean }
  | { state: 'unverifiable'; path: string; reason: string }

export function readValidAllocReceipt(
  attemptId: string,
  taskId: string,
): WorkspaceLease | undefined {
  const res = inspectAllocReceipt(attemptId, taskId)
  return res.state === 'found' ? res.workspace : undefined
}

export function inspectAllocReceipt(
  attemptId: string,
  taskId: string,
  expectedRepo?: Repo,
): RecoveredAllocation {
  const receiptPath = join(dir(attemptId), 'alloc-receipt')
  // R38 P1-08: Nonblocking `O_NONBLOCK | O_NOFOLLOW` + `fstatSync` bounded read so a FIFO at
  // `alloc-receipt` can NEVER block scheduler startup or hold the SQLite write lock!
  const readRes = readRegularFileNonBlockingSync(receiptPath, 256 * 1024, { throwTransient: true })
  if (!readRes.ok) {
    if (readRes.missing) return { state: 'absent' }
    return {
      state: 'unverifiable',
      path: receiptPath,
      reason: 'Unreadable or non-regular allocation receipt: ' + readRes.reason,
    }
  }
  let parsed: any
  try {
    parsed = JSON.parse(readRes.data.toString('utf8'))
  } catch {
    return {
      state: 'unverifiable',
      path: receiptPath,
      reason: 'Corrupt JSON in allocation receipt',
    }
  }
  const w = parsed?.workspace as WorkspaceLease | undefined
  if (
    parsed?.attempt !== attemptId ||
    parsed?.task !== taskId ||
    !w ||
    !w.writer ||
    (w.kind !== 'copy' && w.kind !== 'git') ||
    typeof w.path !== 'string' ||
    typeof w.identity !== 'string' ||
    !w.identity
  ) {
    return {
      state: 'unverifiable',
      path: receiptPath,
      reason: 'Invalid workspace payload in allocation receipt',
    }
  }
  // R39 P1-07: Strictly validate the complete discriminated writer lease, deterministic task path,
  // and kind-specific required fields before returning `found`!
  if (w.kind === 'copy') {
    const expectedPath = join(state, 'copies', taskId, 'work')
    if (
      w.path !== expectedPath ||
      typeof w.origin !== 'string' ||
      !w.origin ||
      (expectedRepo && w.origin !== expectedRepo.path) ||
      typeof w.originIdentity !== 'string' ||
      !w.originIdentity ||
      typeof w.baseline !== 'string' ||
      !/^[0-9a-f]{64}$/.test(w.baseline)
    ) {
      return {
        state: 'unverifiable',
        path: w.path || receiptPath,
        reason: 'Incomplete or mismatched Copy writer lease in allocation receipt',
      }
    }
    try {
      const st = lstatSync(w.path)
      if (!st.isDirectory() || st.isSymbolicLink() || identity(w.path) !== w.identity) {
        return {
          state: 'unverifiable',
          path: w.path,
          reason: 'Allocated Copy workspace path identity does not match receipt',
        }
      }
      const env = loadValidatedCopyManifestEnvelope(w.path, w.origin, w)
      ensureCopyContainerDurable(w.path)
      const copyErr = verifyUnlaunchedCopyBaseline(w, env)
      if (copyErr) {
        return {
          state: 'unverifiable',
          path: w.path,
          reason: copyErr,
        }
      }
    } catch (e: any) {
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error validating Copy workspace from receipt ' +
            w.path +
            ': ' +
            (e?.message ?? String(e)),
          e?.code,
        )
      }
      return {
        state: 'unverifiable',
        path: w.path,
        reason:
          'Copy workspace recorded in allocation receipt failed validation: ' +
          (e?.message ?? String(e)),
      }
    }
    return {
      state: 'found',
      hasReceipt: true,
      workspace: {
        kind: 'copy',
        writer: true,
        path: w.path,
        identity: w.identity,
        origin: w.origin,
        originIdentity: w.originIdentity,
        baseline: w.baseline,
      },
    }
  }
  // R39 P1-07 & R40 P1-06: Git writer lease validation with exact 40/64-char OID check AND
  // live linked-worktree, branch symbolic-ref, HEAD OID, and common-dir verification!
  const expectedWtPath = join(state, 'worktrees', taskId)
  if (
    w.path !== expectedWtPath ||
    typeof w.common !== 'string' ||
    !w.common ||
    typeof w.branch !== 'string' ||
    w.branch !== 'omen/' + taskId ||
    typeof w.base !== 'string' ||
    !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(w.base)
  ) {
    return {
      state: 'unverifiable',
      path: w.path || receiptPath,
      reason: 'Incomplete or mismatched Git writer lease in allocation receipt',
    }
  }
  try {
    const st = lstatSync(w.path)
    if (
      !st.isDirectory() ||
      st.isSymbolicLink() ||
      realpathSync(w.path) !== w.path ||
      identity(w.path) !== w.identity ||
      gitState(w.path) !== 'VALID' ||
      !lstatSync(join(w.path, '.git')).isFile()
    ) {
      return {
        state: 'unverifiable',
        path: w.path,
        reason: 'Allocated Git worktree does not match receipt metadata',
      }
    }
    const wtRoot = realpathSync(git(w.path, 'rev-parse', '--show-toplevel').trim())
    const wtAdmin = realpathSync(git(w.path, 'rev-parse', '--absolute-git-dir').trim())
    const shared = common(w.path)
    const symRef = git(w.path, 'symbolic-ref', 'HEAD').trim()
    const headOid = git(w.path, 'rev-parse', 'HEAD').trim()
    if (
      wtRoot !== w.path ||
      wtAdmin === shared ||
      !wtAdmin.startsWith(join(shared, 'worktrees') + sep) ||
      probeFileExistsStrict(join(wtAdmin, 'locked')) ||
      !hasSpecialGitIndexFlags(w.path).ok ||
      identity(shared) !== w.common ||
      (expectedRepo && shared !== common(expectedRepo.path)) ||
      symRef !== 'refs/heads/' + w.branch ||
      headOid !== w.base
    ) {
      return {
        state: 'unverifiable',
        path: w.path,
        reason: 'Allocated Git worktree branch, HEAD, or common dir does not match receipt metadata',
      }
    }
    // R44 P1-08, R47 P1-02 & R48 P1-02: Verify complete baseline equivalence (zero staged,
    // tracked, untracked, ignored, or uninitialized-submodule drift vs HEAD AND initial
    // `worktree-meta` OID/inventory match) for preparing Git receipts!
    if (
      gitRaw(w.path, 'diff', '--cached', '--name-only', '-z', 'HEAD').length > 0 ||
      gitRaw(w.path, 'diff', '--name-only', '-z', 'HEAD').length > 0 ||
      gitRaw(w.path, 'ls-files', '--others', '-z').length > 0 ||
      snapshot(w, false).files.length > 0
    ) {
      return {
        state: 'unverifiable',
        path: w.path,
        reason: 'Allocated Git worktree is incomplete or modified relative to HEAD',
      }
    }
    const metaErr = verifyUnlaunchedGitMetaBaseline(taskId, w, false)
    if (metaErr) {
      return {
        state: 'unverifiable',
        path: w.path,
        reason: metaErr,
      }
    }
  } catch (e: any) {
    if (isTransientGitSubprocessError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error validating Git workspace from receipt ' +
          w.path +
          ': ' +
          (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
    return {
      state: 'unverifiable',
      path: w.path,
      reason:
        'Git workspace recorded in allocation receipt failed validation: ' +
        (e?.message ?? String(e)),
    }
  }
  return {
    state: 'found',
    hasReceipt: true,
    workspace: {
      kind: 'git',
      writer: true,
      path: w.path,
      identity: w.identity,
      common: w.common,
      branch: w.branch,
      base: w.base,
    },
  }
}

export function removeAllocReceipt(attemptId: string): void {
  try {
    rmSync(join(dir(attemptId), 'alloc-receipt'), { force: true })
  } catch {}
}

// R37 P1-03 & R38 P1-05/P1-08: Recover an already-published task-specific writer workspace from
// EITHER its durable allocation receipt OR its deterministic physical path (`copies/<taskId>` or
// `worktrees/<taskId>`). Distinguishes confirmed absence (`absent`) from existing-but-unverifiable
// allocations (`unverifiable`, e.g., origin changed or corrupt manifest) and propagates transient
// FS errors as `OperationalFsError` — NEVER blocking on FIFOs or treating an existing workspace
// as absent!
export function recoverAllocatedWorkspace(
  repo: Repo,
  attemptId: string,
  taskId: string,
  persistedWorkspace?: WorkspaceLease,
): RecoveredAllocation {
  // R47 P1-01: When ownership was already persisted (`recordAllocatedWorkspace`) before a crash
  // preceding `db.prepared()`, validate that persisted unlaunched workspace against its baseline
  // (Copy baseline manifest+files OR Git HEAD+zero-untracked) before allowing first dispatch!
  if (persistedWorkspace && persistedWorkspace.writer && persistedWorkspace.kind !== 'preparing') {
    const w = persistedWorkspace
    if (w.kind === 'copy') {
      const expectedPath = join(state, 'copies', taskId, 'work')
      if (
        w.path !== expectedPath ||
        w.origin !== repo.path ||
        !/^[0-9a-f]{64}$/.test(w.baseline)
      ) {
        return {
          state: 'unverifiable',
          path: w.path,
          reason: 'Persisted Copy writer lease does not match expected task path or repo',
        }
      }
      try {
        const st = lstatSync(w.path)
        if (!st.isDirectory() || st.isSymbolicLink() || identity(w.path) !== w.identity) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: 'Persisted Copy workspace path identity mismatch',
          }
        }
        const env = loadValidatedCopyManifestEnvelope(w.path, w.origin, w)
        ensureCopyContainerDurable(w.path)
        const copyErr = verifyUnlaunchedCopyBaseline(w, env)
        if (copyErr) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: copyErr,
          }
        }
        return { state: 'found', hasReceipt: false, workspace: w }
      } catch (e: any) {
        if (isTransientFsError(e)) {
          throw new OperationalFsError(
            'Transient filesystem error validating persisted Copy workspace ' +
              w.path +
              ': ' +
              (e?.message ?? String(e)),
            e?.code,
          )
        }
        return {
          state: 'unverifiable',
          path: w.path,
          reason:
            'Persisted Copy workspace failed baseline validation: ' + (e?.message ?? String(e)),
        }
      }
    }
    if (w.kind === 'git') {
      const expectedWtPath = join(state, 'worktrees', taskId)
      if (
        w.path !== expectedWtPath ||
        w.branch !== 'omen/' + taskId ||
        !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(w.base)
      ) {
        return {
          state: 'unverifiable',
          path: w.path,
          reason: 'Persisted Git writer lease does not match expected task path or branch',
        }
      }
      try {
        const st = lstatSync(w.path)
        if (
          !st.isDirectory() ||
          st.isSymbolicLink() ||
          realpathSync(w.path) !== w.path ||
          identity(w.path) !== w.identity ||
          gitState(w.path) !== 'VALID' ||
          !lstatSync(join(w.path, '.git')).isFile()
        ) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: 'Persisted Git worktree does not match lease identity',
          }
        }
        const wtRoot = realpathSync(git(w.path, 'rev-parse', '--show-toplevel').trim())
        const wtAdmin = realpathSync(git(w.path, 'rev-parse', '--absolute-git-dir').trim())
        const shared = common(w.path)
        const symRef = git(w.path, 'symbolic-ref', 'HEAD').trim()
        const headOid = git(w.path, 'rev-parse', 'HEAD').trim()
        if (
          wtRoot !== w.path ||
          wtAdmin === shared ||
          !wtAdmin.startsWith(join(shared, 'worktrees') + sep) ||
          probeFileExistsStrict(join(wtAdmin, 'locked')) ||
          !hasSpecialGitIndexFlags(w.path).ok ||
          identity(shared) !== w.common ||
          shared !== common(repo.path) ||
          symRef !== 'refs/heads/' + w.branch ||
          headOid !== w.base
        ) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: 'Persisted Git worktree branch, HEAD, lock, or common dir mismatch',
          }
        }
        if (
          gitRaw(w.path, 'diff', '--cached', '--name-only', '-z', 'HEAD').length > 0 ||
          gitRaw(w.path, 'diff', '--name-only', '-z', 'HEAD').length > 0 ||
          gitRaw(w.path, 'ls-files', '--others', '-z').length > 0 ||
          snapshot(w, false).files.length > 0
        ) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: 'Persisted unlaunched Git worktree is incomplete or modified relative to HEAD',
          }
        }
        const metaErr = verifyUnlaunchedGitMetaBaseline(taskId, w, false)
        if (metaErr) {
          return {
            state: 'unverifiable',
            path: w.path,
            reason: metaErr,
          }
        }
        return { state: 'found', hasReceipt: false, workspace: w }
      } catch (e: any) {
        if (isTransientGitSubprocessError(e)) {
          throw new OperationalFsError(
            'Transient filesystem error validating persisted Git worktree ' +
              w.path +
              ': ' +
              (e?.message ?? String(e)),
            e?.code ?? 'EIO',
          )
        }
        return {
          state: 'unverifiable',
          path: w.path,
          reason:
            'Persisted Git worktree failed baseline validation: ' + (e?.message ?? String(e)),
        }
      }
    }
  }
  const fromReceipt = inspectAllocReceipt(attemptId, taskId, repo)
  if (fromReceipt.state !== 'absent') return fromReceipt

  const copyContainer = join(state, 'copies', taskId)
  let copySt
  try {
    copySt = lstatSync(copyContainer)
  } catch (e: any) {
    if (e?.code !== 'ENOENT' && e?.code !== 'ENOTDIR') {
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error probing Copy container ' +
            copyContainer +
            ': ' +
            (e?.message ?? String(e)),
          e?.code,
        )
      }
      return {
        state: 'unverifiable',
        path: copyContainer,
        reason: 'Unable to inspect existing Copy container: ' + (e?.message ?? String(e)),
      }
    }
  }
  if (copySt) {
    if (!copySt.isDirectory() || copySt.isSymbolicLink()) {
      return {
        state: 'unverifiable',
        path: copyContainer,
        reason: 'Non-directory entry occupies deterministic Copy container path',
      }
    }
    const workPath = join(copyContainer, 'work')
    // R39 P2-11: Validate & construct the recovered Copy lease from ONE single validated manifest
    // envelope read (zero double reads or TOCTOU between manifest A and manifest B!).
    try {
      const env = loadValidatedCopyManifestEnvelope(workPath, repo.path)
      ensureCopyContainerDurable(workPath)
      const recoveredLease: Extract<WorkspaceLease, { kind: 'copy' }> = {
        kind: 'copy',
        writer: true,
        path: workPath,
        identity: env.identity,
        origin: env.origin,
        originIdentity: env.originIdentity,
        baseline: env.baseline,
      }
      const copyErr = verifyUnlaunchedCopyBaseline(recoveredLease, env)
      if (copyErr) {
        return {
          state: 'unverifiable',
          path: copyContainer,
          reason: copyErr,
        }
      }
      return {
        state: 'found',
        hasReceipt: false,
        workspace: recoveredLease,
      }
    } catch (e) {
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error recovering Copy workspace ' +
            copyContainer +
            ': ' +
            (e instanceof Error ? e.message : String(e)),
          (e as any)?.code,
        )
      }
      return {
        state: 'unverifiable',
        path: copyContainer,
        reason:
          'Existing Copy container failed validation: ' +
          (e instanceof Error ? e.message : String(e)),
      }
    }
  }

  const wtPath = join(state, 'worktrees', taskId)
  let wtSt
  try {
    wtSt = lstatSync(wtPath)
  } catch (e: any) {
    if (e?.code !== 'ENOENT' && e?.code !== 'ENOTDIR') {
      if (isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error probing Git worktree ' +
            wtPath +
            ': ' +
            (e?.message ?? String(e)),
          e?.code,
        )
      }
      return {
        state: 'unverifiable',
        path: wtPath,
        reason: 'Unable to inspect existing Git worktree path: ' + (e?.message ?? String(e)),
      }
    }
  }
  if (wtSt) {
    if (!wtSt.isDirectory() || wtSt.isSymbolicLink()) {
      return {
        state: 'unverifiable',
        path: wtPath,
        reason: 'Non-directory entry occupies deterministic Git worktree path',
      }
    }
    try {
      if (gitState(wtPath) !== 'VALID') {
        return {
          state: 'unverifiable',
          path: wtPath,
          reason: 'Existing Git worktree path is not a valid Git checkout',
        }
      }
      const wtLease = inspect(repo, wtPath, true, 'omen/' + taskId)
      // R42 P1-06 & R43 P1-08: Reject interrupted/incomplete `git worktree add` allocations
      // (initialization lock present, special index flags like skip-worktree/assume-unchanged, OR
      // index/worktree differs from HEAD baseline before any agent ever launched!).
      const wtAdmin = realpathSync(git(wtPath, 'rev-parse', '--absolute-git-dir').trim())
      if (probeFileExistsStrict(join(wtAdmin, 'locked'))) {
        return {
          state: 'unverifiable',
          path: wtPath,
          reason: 'Existing Git worktree still has an active initialization lock',
        }
      }
      const flagCheck = hasSpecialGitIndexFlags(wtPath)
      if (!flagCheck.ok) {
        return {
          state: 'unverifiable',
          path: wtPath,
          reason:
            'Existing Git worktree has special index flag (' +
            flagCheck.flag +
            ') on ' +
            flagCheck.path,
        }
      }
      // R47 P1-02: Reject any staged, tracked, untracked/ignored, or uninitialized-submodule
      // drift before first launch so pre-launch additions cannot be attributed to the writer!
      if (
        gitRaw(wtPath, 'diff', '--cached', '--name-only', '-z', 'HEAD').length > 0 ||
        gitRaw(wtPath, 'diff', '--name-only', '-z', 'HEAD').length > 0 ||
        gitRaw(wtPath, 'ls-files', '--others', '-z').length > 0 ||
        snapshot(wtLease, false).files.length > 0
      ) {
        return {
          state: 'unverifiable',
          path: wtPath,
          reason: 'Existing Git worktree checkout is incomplete or modified relative to HEAD',
        }
      }
      // R48 P1-02: Verify original allocation commit OID (`base`) and physical inventory from
      // `worktree-meta/<task>.json` so an externally committed HEAD is NEVER accepted as baseline!
      const metaErr = verifyUnlaunchedGitMetaBaseline(
        taskId,
        wtLease as Extract<WorkspaceLease, { kind: 'git' }>,
      )
      if (metaErr) {
        return {
          state: 'unverifiable',
          path: wtPath,
          reason: metaErr,
        }
      }
      return {
        state: 'found',
        hasReceipt: false,
        workspace: wtLease,
      }
    } catch (e) {
      if (isTransientGitSubprocessError(e)) {
        throw new OperationalFsError(
          'Transient filesystem error recovering Git worktree ' +
            wtPath +
            ': ' +
            (e instanceof Error ? e.message : String(e)),
          (e as any)?.code ?? 'EIO',
        )
      }
      return {
        state: 'unverifiable',
        path: wtPath,
        reason:
          'Existing Git worktree failed validation: ' +
          (e instanceof Error ? e.message : String(e)),
      }
    }
  }
  return { state: 'absent' }
}
export function common(root: string) {
  return realpathSync(git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir').trim())
}
export function inferReaderOriginKind(repoPath: string, workPath: string): 'repo' | 'git' | 'copy' {
  if (workPath === repoPath) return 'repo'
  if (workPath.startsWith(join(state, 'copies') + sep)) return 'copy'
  if (workPath.startsWith(join(state, 'worktrees') + sep)) return 'git'
  if (gitState(workPath) === 'VALID') return 'git'
  return 'repo'
}
export function normalizeReaderLease(w: WorkspaceLease, repoPath: string): WorkspaceLease {
  if (w.kind !== 'reader') return w
  if (w.originKind) return w
  return { ...w, originKind: inferReaderOriginKind(repoPath, w.path) }
}
export function inspect(
  repo: Repo,
  path: string,
  writer: boolean,
  branch = '',
  readerMeta?: {
    originKind?: 'repo' | 'git' | 'copy'
    sourceTask?: string
    copyBaseline?: string
    copyOriginIdentity?: string
  },
): WorkspaceLease {
  check(path === realpathSync(path) && statSync(path).isDirectory(), 'Invalid cwd')
  check(!overlap(repo.path, state), 'Repository must be outside Omen state')
  if (!writer) {
    const originKind = readerMeta?.originKind ?? inferReaderOriginKind(repo.path, path)
    return {
      kind: 'reader',
      path,
      identity: identity(path),
      writer,
      originKind,
      ...(readerMeta?.sourceTask ? { sourceTask: readerMeta.sourceTask } : {}),
      ...(readerMeta?.copyBaseline ? { copyBaseline: readerMeta.copyBaseline } : {}),
      ...(readerMeta?.copyOriginIdentity ? { copyOriginIdentity: readerMeta.copyOriginIdentity } : {}),
    }
  }
  check(
    repo.write && path !== repo.path && realpathSync(repo.path) === repo.path,
    'No writer grant',
  )
  const root = realpathSync(git(path, 'rev-parse', '--show-toplevel').trim())
  const admin = realpathSync(git(path, 'rev-parse', '--absolute-git-dir').trim())
  const shared = common(repo.path)
  check(
    root === path &&
      admin !== shared &&
      common(path) === shared &&
      admin.startsWith(join(shared, 'worktrees') + sep),
    'Expected linked worktree',
  )
  check(git(path, 'symbolic-ref', 'HEAD').trim() === 'refs/heads/' + branch, 'Wrong branch')
  check(lstatSync(join(path, '.git')).isFile(), 'Invalid worktree pointer')
  return {
    path,
    kind: 'git',
    identity: identity(path),
    common: identity(shared),
    writer,
    branch,
    base: git(path, 'rev-parse', 'HEAD').trim(),
  }
}

// Create a clean single-parent deterministic commit capturing uncommitted tracked
// changes via `git stash create` without modifying the user's index, tree, or refs/stash.
// R58 P1-01: Derive parent commit & comparison tree strictly from `stashOid^1` (the stash
// commit's immutable first parent) so a concurrent commit advancing `HEAD` can NEVER be adopted
// as the parent of an older tree and silently reverted by fast-forward integration!
function dirtyBaseline(repoPath: string): string {
  const stashOid = git(repoPath, 'stash', 'create').trim()
  if (!stashOid) return 'HEAD'
  const parentOid = git(repoPath, 'rev-parse', stashOid + '^1').trim()
  const parentTree = git(repoPath, 'rev-parse', parentOid + '^{tree}').trim()
  const stashTree = git(repoPath, 'rev-parse', stashOid + '^{tree}').trim()
  if (stashTree === parentTree) return parentOid
  try {
    return execFileSync(
      'git',
      [
        '-C',
        repoPath,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        '-c',
        'user.name=omen-baseline',
        '-c',
        'user.email=omen@local',
        'commit-tree',
        stashTree,
        '-p',
        parentOid,
        '-m',
        'omen baseline (uncommitted tracked working tree)',
      ],
      {
        encoding: 'utf8',
        timeout: 30000,
        env: {
          ...gitEnv(),
          GIT_AUTHOR_DATE: '1970-01-01T00:00:00Z',
          GIT_COMMITTER_DATE: '1970-01-01T00:00:00Z',
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    ).trim()
  } catch (e: any) {
    if (isTransientGitSubprocessError(e) && !isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient Git subprocess error (commit-tree): ' + (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
    throw e
  }
}

export function allocate(repo: Repo, task: string, write: boolean) {
  if (!write) return inspect(repo, repo.path, false)
  check(repo.write, 'Writer not approved')
  check(
    !overlap(repo.path, state) && realpathSync(repo.path) === repo.path,
    'Invalid source directory',
  )
  if (writerKind(repo.path) === 'copy') return allocateCopy(repo, task)
  const path = join(privateDir(join(state, 'worktrees')), task),
    branch = 'omen/' + task
  const shared = common(repo.path)
  const sharedId = identity(shared)
  const metaDir = privateDir(join(state, 'worktree-meta'))
  const rollbackBranchMarker = join(metaDir, task + '.rollback-branch.json')
  let createdWorktree = false
  let createdBase: string | undefined
  let createdIdentity: string | undefined
  let metaRenamed = false
  try {
    const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + sharedId)), 90)
    try {
      check(common(repo.path) === shared, 'Git common directory changed')
      // R56 P2-10: Retry conditional branch deletion if an earlier allocation rollback removed
      // the worktree cleanly but failed transiently while deleting its branch ref.
      if (!existsSync(path) && probeFileExistsStrict(rollbackBranchMarker)) {
        try {
          const rb = JSON.parse(readFileSync(rollbackBranchMarker, 'utf8'))
          if (
            rb &&
            rb.common === sharedId &&
            rb.branch === branch &&
            typeof rb.oid === 'string' &&
            /^[0-9a-f]{40,64}$/.test(rb.oid)
          ) {
            const del = deleteBranchRefAtomic(repo.path, 'refs/heads/' + branch, rb.oid)
            if (del.ok) unlinkSync(rollbackBranchMarker)
          }
        } catch {}
      }
      if (!existsSync(path)) {
        const startRef = dirtyBaseline(repo.path)
        // R56 P1-03 & R57 P1-01: Resolve immutable starting commit OID BEFORE `worktree add`,
        // pass that exact OID to `worktree add`, and NEVER overwrite `createdBase` from live HEAD!
        const startOid = startRef === 'HEAD' ? git(repo.path, 'rev-parse', 'HEAD').trim() : startRef
        createdBase = startOid
        git(repo.path, 'worktree', 'add', '-b', branch, path, startOid)
        createdWorktree = true
        check(
          git(path, 'rev-parse', 'HEAD').trim() === createdBase,
          'UNVERIFIABLE_ALLOCATION: Git worktree HEAD diverged immediately after creation',
        )
        createdIdentity = identity(path)
      }
    } finally {
      closeSync(fd)
    }
    const lease = inspect(repo, path, true, branch)
    // R56 P1-02: Verify the inspected lease still matches the captured creation HEAD & identity
    // so an externally advanced commit between creation and inspection is NEVER adopted as baseline!
    if (createdWorktree) {
      check(
        lease.kind === 'git' && lease.base === createdBase && lease.identity === createdIdentity,
        'UNVERIFIABLE_ALLOCATION: Git worktree HEAD or identity changed during allocation',
      )
    }
    // P1-08, R46 P1-11, R48 P1-02, R54 P1-03 & R55/R56: Persist initial physical byte/mode
    // inventory AND original baseline commit OID (`base`), `branch`, and `common`. Propagate
    // transient FS/subprocess errors (`throwTransient: true`) so `EIO`/`EMFILE` retries cleanly
    // instead of publishing a permanently degraded `gcInventoryState: 'unknown'`!
    const metaPath = join(metaDir, task + '.json')
    if (!probeFileExistsStrict(metaPath)) {
      const initInv = computeGitGcInventory(path, { throwTransient: true })
      atomic(
        metaPath,
        JSON.stringify({
          identity: lease.identity,
          ...(lease.kind === 'git'
            ? { base: lease.base, branch: lease.branch, common: lease.common }
            : {}),
          gcInventoryState: initInv.state,
          ...(initInv.state === 'ready'
            ? { gcInventory: initInv.digest }
            : { gcInventoryReason: initInv.reason }),
        }),
        () => {
          metaRenamed = true
        },
      )
    }
    return lease
  } catch (e) {
    // R55 P1-01/P1-02 & R56 P1-01/P1-03/P2-09/P2-10: NEVER roll back once `worktree-meta` has
    // been renamed into place (`metaRenamed`). Before removing a newly created worktree, re-verify
    // under `git-admin` lock that identity, special index flags (`assume-unchanged`/`skip-worktree`),
    // branch, HEAD OID, and diffs are completely untouched; use non-force `worktree remove`
    // followed by checked-out-safe OID-CAS `deleteBranchRefAtomic()` (recording a retry marker if
    // branch deletion fails transiently)!
    if (createdWorktree && !metaRenamed && createdBase) {
      try {
        const cleanFd = kernelLock(join(state, 'lock-' + hash('git-admin:' + sharedId)), 30)
        try {
          const idxFlags = existsSync(path) ? hasSpecialGitIndexFlags(path) : { ok: false }
          const safeToRemove =
            existsSync(path) &&
            realpathSync(path) === path &&
            (!createdIdentity || identity(path) === createdIdentity) &&
            idxFlags.ok &&
            git(path, 'symbolic-ref', 'HEAD').trim() === 'refs/heads/' + branch &&
            git(path, 'rev-parse', 'HEAD').trim() === createdBase &&
            gitRaw(path, 'diff', '--cached', '--name-only', '-z', 'HEAD').length === 0 &&
            gitRaw(path, 'diff', '--name-only', '-z', 'HEAD').length === 0 &&
            gitRaw(path, 'ls-files', '--others', '-z').length === 0
          if (safeToRemove) {
            git(repo.path, 'worktree', 'remove', path)
            if (!existsSync(path)) {
              const del = deleteBranchRefAtomic(repo.path, 'refs/heads/' + branch, createdBase)
              if (!del.ok && !del.checkedOut) {
                try {
                  atomic(
                    rollbackBranchMarker,
                    JSON.stringify({ branch, oid: createdBase, common: sharedId }),
                  )
                } catch {}
              }
            }
          }
        } finally {
          closeSync(cleanFd)
        }
      } catch {}
    }
    throw e
  }
}
export type FrozenReaderViewEntry = {
  path: string
  type: 'file' | 'symlink'
  mode: number
  sealedMode: number
  size: number
  digest: string
}

export type FrozenReaderViewMeta = {
  viewId: string
  genId: string
  viewPath: string
  viewIdentity: string
  writerDigest: string
  writerLeaseHash: string
  writerPath: string
  writerKind: 'git' | 'copy'
  frozenGit?: {
    commonDir: string
    expectedCommonIdentity: string
    commitOid: string
    treeOid: string
  }
  depPolicy?: {
    candidateTracked: string[]
    baselineTracked: string[]
    deletedPaths: string[]
  }
  dirs: string[]
  manifest: FrozenReaderViewEntry[]
  manifestDigest: string
  createdAt: number
}

export type FrozenReaderViewPointer = {
  viewId: string
  genId: string
  viewPath: string
  metaPath: string
  viewIdentity: string
}

export type FrozenReaderViewReady = {
  viewId: string
  genId: string
  viewPath: string
  viewIdentity: string
  frozenGit?: FrozenReaderViewMeta['frozenGit']
  depPolicy?: FrozenReaderViewMeta['depPolicy']
}

export function readerViewId(ew: { workspace: WorkspaceLease; digest: string }): string {
  return hash(stable([ew.workspace, ew.digest])).slice(0, 32)
}

export function statStamp(p: string): string {
  const st = lstatSync(p, { bigint: true, throwIfNoEntry: false })
  if (!st) return 'missing'
  return `${st.dev}:${st.ino}:${st.mode}:${st.size}:${st.mtimeNs}:${st.ctimeNs}`
}

function chmodSubdirsReadOnlySync(root: string) {
  const walk = (dirPath: string, isRoot: boolean) => {
    for (const name of readdirSync(dirPath)) {
      const full = join(dirPath, name)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (st && st.isDirectory() && !st.isSymbolicLink()) {
        walk(full, false)
        chmodSync(full, 0o500)
      }
    }
    if (!isRoot) chmodSync(dirPath, 0o500)
  }
  walk(root, true)
}

export function chmodTreeWritableSync(root: string) {
  const walk = (dirPath: string) => {
    const st = lstatSync(dirPath, { throwIfNoEntry: false })
    if (!st || st.isSymbolicLink()) return
    if (st.isFile()) {
      try {
        chmodSync(dirPath, (st.mode & 0o777) | 0o600)
      } catch {}
      return
    }
    if (!st.isDirectory()) return
    try {
      chmodSync(dirPath, 0o700)
    } catch {}
    let entries: string[]
    try {
      entries = readdirSync(dirPath)
    } catch {
      return
    }
    for (const name of entries) {
      walk(join(dirPath, name))
    }
  }
  walk(root)
}

export function removeReadOnlyTreeSync(dirPath: string) {
  if (!existsSync(dirPath)) return
  chmodTreeWritableSync(dirPath)
  rmSync(dirPath, { recursive: true, force: true })
}

function sha256FileNoFollowSync(filePath: string): { size: number; digest: string } {
  const fd = openSync(filePath, constants.O_RDONLY | constants.O_NOFOLLOW)
  const sha = createHash('sha256')
  const buf = Buffer.allocUnsafe(64 * 1024)
  let size = 0
  try {
    for (;;) {
      const n = readSync(fd, buf, 0, buf.length, null)
      if (!n) break
      size += n
      sha.update(buf.subarray(0, n))
    }
  } finally {
    closeSync(fd)
  }
  return { size, digest: sha.digest('hex') }
}

function computeFrozenReaderManifestDigest(meta: {
  viewId: string
  genId: string
  writerKind: 'git' | 'copy'
  writerLeaseHash: string
  writerDigest: string
  manifest: FrozenReaderViewEntry[]
  dirs: string[]
  depPolicy?: FrozenReaderViewMeta['depPolicy']
  frozenGit?: FrozenReaderViewMeta['frozenGit']
}): string {
  return hash(
    stable([
      meta.viewId,
      meta.genId,
      meta.writerKind,
      meta.writerLeaseHash,
      meta.writerDigest,
      meta.manifest,
      meta.dirs,
      meta.depPolicy ?? null,
      meta.frozenGit ?? null,
    ]),
  )
}

function isPlainRecord(v: unknown): v is Record<string, unknown> {
  return Boolean(v && typeof v === 'object' && !Array.isArray(v))
}

function verifyFrozenGitProjectionMeta(
  ew: WorkspaceLease,
  fg: FrozenReaderViewMeta['frozenGit'],
  verifyTreeInObjectStore: boolean,
): boolean {
  if (ew.kind !== 'git') return fg === undefined
  if (
    !isPlainRecord(fg) ||
    typeof fg.commonDir !== 'string' ||
    typeof fg.expectedCommonIdentity !== 'string' ||
    typeof fg.commitOid !== 'string' ||
    typeof fg.treeOid !== 'string' ||
    !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(fg.commitOid) ||
    !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(fg.treeOid) ||
    fg.commitOid.length !== fg.treeOid.length ||
    fg.commitOid !== ew.base
  ) {
    return false
  }
  try {
    if (identity(fg.commonDir) !== fg.expectedCommonIdentity) return false
    if (verifyTreeInObjectStore) {
      const actualTree = execFileSync(
        'git',
        [
          '--git-dir=' + fg.commonDir,
          '-c',
          'core.hooksPath=/dev/null',
          '-c',
          'core.fsmonitor=false',
          'rev-parse',
          '--verify',
          fg.commitOid + '^{tree}',
        ],
        { encoding: 'utf8', env: gitEnv(), timeout: 15000, stdio: ['ignore', 'pipe', 'pipe'] },
      ).trim()
      if (actualTree !== fg.treeOid) return false
    }
    return true
  } catch {
    return false
  }
}

function isFrozenDepPolicyConsistent(meta: FrozenReaderViewMeta): boolean {
  if (meta.writerKind === 'git' && !meta.depPolicy) return false
  if (!meta.depPolicy) return true
  const { candidateTracked, baselineTracked, deletedPaths } = meta.depPolicy
  if (
    !Array.isArray(candidateTracked) ||
    !Array.isArray(baselineTracked) ||
    !Array.isArray(deletedPaths)
  ) {
    return false
  }
  const manifestPaths = meta.manifest.map((e) => e.path).sort()
  const sortedCand = [...candidateTracked].sort()
  if (stable(candidateTracked) !== stable(sortedCand) || stable(sortedCand) !== stable(manifestPaths)) {
    return false
  }
  const sortedBase = [...baselineTracked].sort()
  const sortedDel = [...deletedPaths].sort()
  if (stable(baselineTracked) !== stable(sortedBase) || stable(deletedPaths) !== stable(sortedDel)) {
    return false
  }
  const candSet = new Set(candidateTracked)
  const baseSet = new Set(baselineTracked)
  for (const d of deletedPaths) {
    if (!baseSet.has(d) || candSet.has(d)) return false
  }
  return true
}

function collectRelativeSubdirsSorted(root: string): string[] {
  const dirs: string[] = []
  const walk = (dirPath: string, relPrefix: string) => {
    for (const name of readDirStrictUtf8Sync(dirPath)) {
      const rel = relPrefix ? relPrefix + '/' + name : name
      const full = join(dirPath, name)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (st && st.isDirectory() && !st.isSymbolicLink()) {
        dirs.push(rel)
        walk(full, rel)
      }
    }
  }
  walk(root, '')
  return dirs.sort()
}

export function verifyFrozenReaderViewContentsSync(
  viewDir: string,
  metaPath: string,
  meta: FrozenReaderViewMeta,
  ew: WorkspaceLease,
): boolean {
  try {
    if (
      !isPlainRecord(meta) ||
      typeof meta.viewId !== 'string' ||
      typeof meta.genId !== 'string' ||
      !/^[0-9a-f]{16}$/.test(meta.genId) ||
      (meta.writerKind !== 'git' && meta.writerKind !== 'copy') ||
      meta.writerKind !== ew.kind ||
      !Array.isArray(meta.manifest) ||
      !Array.isArray(meta.dirs) ||
      typeof meta.manifestDigest !== 'string'
    ) {
      return false
    }
    const metaSt = lstatSync(metaPath, { throwIfNoEntry: false })
    if (!metaSt || !metaSt.isFile() || metaSt.isSymbolicLink() || (metaSt.mode & 0o777) !== 0o400) {
      return false
    }
    if (meta.manifestDigest !== computeFrozenReaderManifestDigest(meta)) return false
    if (!isFrozenDepPolicyConsistent(meta)) return false
    if (!verifyFrozenGitProjectionMeta(ew, meta.frozenGit, true)) return false
    const rootSt = lstatSync(viewDir, { throwIfNoEntry: false })
    if (!rootSt || !rootSt.isDirectory() || rootSt.isSymbolicLink() || (rootSt.mode & 0o777) !== 0o500) {
      return false
    }
    const actualPaths = new Set<string>()
    const actualDirs = new Set<string>()
    let sawGitPlaceholder = false
    const walk = (dirPath: string, relPrefix: string) => {
      const dirSt = lstatSync(dirPath, { throwIfNoEntry: false })
      if (!dirSt || !dirSt.isDirectory() || dirSt.isSymbolicLink() || (dirSt.mode & 0o777) !== 0o500) {
        throw Error('Unsealed or invalid frozen reader directory')
      }
      for (const name of readDirStrictUtf8Sync(dirPath)) {
        const rel = relPrefix ? relPrefix + '/' + name : name
        const full = join(dirPath, name)
        const st = lstatSync(full, { throwIfNoEntry: false })
        if (!st) throw Error('Missing frozen reader entry')
        if (!relPrefix && name === '.git' && meta.writerKind === 'git') {
          if (!st.isFile() || st.isSymbolicLink() || st.size !== 0 || (st.mode & 0o777) !== 0o400) {
            throw Error('Invalid frozen git placeholder')
          }
          sawGitPlaceholder = true
          continue
        }
        if (st.isDirectory() && !st.isSymbolicLink()) {
          actualDirs.add(rel)
          walk(full, rel)
          continue
        }
        if (!st.isFile() && !st.isSymbolicLink()) {
          throw Error('Unexpected special file in frozen reader view')
        }
        actualPaths.add(rel)
      }
    }
    walk(viewDir, '')
    if (meta.writerKind === 'git' && !sawGitPlaceholder) return false
    if (actualDirs.size !== meta.dirs.length) return false
    for (const d of meta.dirs) {
      if (!actualDirs.has(d)) return false
    }
    if (actualPaths.size !== meta.manifest.length) return false
    for (const entry of meta.manifest) {
      if (!actualPaths.has(entry.path)) return false
      const full = join(viewDir, entry.path)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st) return false
      if (entry.type === 'symlink') {
        if (!st.isSymbolicLink()) return false
        const linkBytes = readlinkSync(full, { encoding: 'buffer' })
        if (hash(linkBytes) !== entry.digest) return false
      } else {
        if (!st.isFile() || st.isSymbolicLink()) return false
        if ((st.mode & 0o222) !== 0) return false
        if ((st.mode & 0o777) !== entry.sealedMode) return false
        if (st.size !== entry.size) return false
        const measured = sha256FileNoFollowSync(full)
        if (measured.size !== entry.size || measured.digest !== entry.digest) return false
      }
    }
    if (ew.kind === 'copy') {
      const reconstructed = meta.manifest.map((e) => ({
        path: e.path,
        mode: e.mode,
        size: e.size,
        digest: e.digest,
      }))
      if (hash(stable([ew, reconstructed])) !== meta.writerDigest) return false
    }
    return true
  } catch {
    return false
  }
}

export function verifyWorkspaceIdentityOnly(job: Job) {
  const w = job.workspace
  check(w.kind !== 'preparing', 'Cannot execute an unprepared workspace')
  if (w.kind === 'copy') {
    // R53 P1-01: Classify permanent Copy writer origin/identity failures with
    // `UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT:` (while propagating transient FS errors)
    // so retained Copy writers route into zero-charge `reconcile` preserving workspace/origin leases!
    const prefix = w.writer ? 'UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT: ' : ''
    let originId: string
    let realOrigin: string
    try {
      originId = identity(job.repo.path)
      realOrigin = realpathSync(job.repo.path)
    } catch (e) {
      if (isTransientFsError(e) || !w.writer) throw e
      throw Error(
        prefix + 'Copy origin changed: ' + (e instanceof Error ? e.message : String(e)),
      )
    }
    check(originId === w.originIdentity && realOrigin === job.repo.path, prefix + 'Copy origin changed')
    let realWork: string
    let workId: string
    try {
      realWork = realpathSync(w.path)
      workId = identity(w.path)
    } catch (e) {
      if (isTransientFsError(e) || !w.writer) throw e
      throw Error(
        prefix + 'Copy identity changed: ' + (e instanceof Error ? e.message : String(e)),
      )
    }
    check(
      job.repo.write &&
        w.origin === job.repo.path &&
        w.path === join(state, 'copies', job.task, 'work') &&
        realWork === w.path &&
        workId === w.identity,
      prefix + 'Copy identity changed',
    )
  } else if (w.kind === 'reader') {
    const normW = normalizeReaderLease(w, job.repo.path) as Extract<
      WorkspaceLease,
      { kind: 'reader' }
    >
    const live = inspect(job.repo, normW.path, false, '', {
      originKind: normW.originKind,
      sourceTask: normW.sourceTask,
      copyBaseline: normW.copyBaseline,
      copyOriginIdentity: normW.copyOriginIdentity,
    })
    check(stable(normW) === stable(live), 'Workspace identity changed')
  } else {
    // R57 P1-03: Convert transient Git subprocess I/O errors during identity/index inspection
    // into `OperationalFsError` so callers retry cleanly instead of failing permanently!
    try {
      check(
        stable(w) === stable(inspect(job.repo, w.path, w.writer, w.writer ? w.branch : undefined)),
        'Workspace identity changed',
      )
      // R44 P1-09: Reject Git writers with assume-unchanged / skip-worktree special index flags!
      if (w.kind === 'git' && w.writer) {
        const idxCheck = hasSpecialGitIndexFlags(w.path)
        check(
          idxCheck.ok,
          idxCheck.ok
            ? ''
            : 'GIT_SPECIAL_INDEX_FLAG: worktree has special index flag (' +
                idxCheck.flag +
                ') on ' +
                idxCheck.path,
        )
      }
    } catch (e) {
      if (isTransientGitSubprocessError(e) && !isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient Git error verifying workspace identity: ' +
            (e instanceof Error ? e.message : String(e)),
          'EIO',
        )
      }
      throw e
    }
  }
}

export function verifyFrozenReaderViewBinding(job: Job, verifyContents = false) {
  const ew = job.expectedWriter
  const rv = job.readerView
  check(Boolean(ew && rv), 'FROZEN_READER_VIEW_CORRUPT: missing frozen reader view')
  const expectedViewId = readerViewId(ew!)
  check(rv!.viewId === expectedViewId, 'FROZEN_READER_VIEW_CORRUPT: frozen reader view ID mismatch')
  check(
    typeof rv!.genId === 'string' && /^[0-9a-f]{16}$/.test(rv!.genId),
    'FROZEN_READER_VIEW_CORRUPT: invalid frozen reader view generation',
  )
  const viewsRoot = join(state, 'reader-views')
  const expectedPath = join(viewsRoot, 'rv-' + expectedViewId + '-' + rv!.genId)
  check(rv!.path === expectedPath, 'FROZEN_READER_VIEW_CORRUPT: frozen reader view path mismatch')
  const st = lstatSync(expectedPath, { throwIfNoEntry: false })
  check(
    Boolean(
      st &&
        st.isDirectory() &&
        !st.isSymbolicLink() &&
        (st.mode & 0o777) === 0o500 &&
        realpathSync(expectedPath) === expectedPath &&
        identity(expectedPath) === rv!.identity,
    ),
    'FROZEN_READER_VIEW_CORRUPT: frozen reader view identity or mode changed',
  )
  const metaPath = expectedPath + '.json'
  const metaSt = lstatSync(metaPath, { throwIfNoEntry: false })
  check(
    Boolean(metaSt && metaSt.isFile() && !metaSt.isSymbolicLink() && (metaSt.mode & 0o777) === 0o400),
    'FROZEN_READER_VIEW_CORRUPT: missing or unsealed frozen reader view metadata',
  )
  let rawMeta: unknown
  try {
    rawMeta = JSON.parse(readFileSync(metaPath, 'utf8'))
  } catch {
    throw Error('FROZEN_READER_VIEW_CORRUPT: malformed frozen reader view metadata')
  }
  check(isPlainRecord(rawMeta), 'FROZEN_READER_VIEW_CORRUPT: malformed frozen reader view metadata')
  const meta = rawMeta as unknown as FrozenReaderViewMeta
  check(
    meta.viewId === expectedViewId &&
      meta.genId === rv!.genId &&
      meta.writerKind === ew!.workspace.kind &&
      meta.viewPath === expectedPath &&
      meta.viewIdentity === rv!.identity &&
      meta.writerDigest === ew!.digest &&
      meta.writerLeaseHash === hash(stable(ew!.workspace)) &&
      Array.isArray(meta.manifest) &&
      Array.isArray(meta.dirs) &&
      meta.manifestDigest === computeFrozenReaderManifestDigest(meta) &&
      isFrozenDepPolicyConsistent(meta),
    'FROZEN_READER_VIEW_CORRUPT: frozen reader view metadata mismatch',
  )
  if (ew!.workspace.kind === 'git') {
    check(
      Boolean(
        rv!.frozenGit &&
          meta.frozenGit &&
          stable(rv!.frozenGit) === stable(meta.frozenGit) &&
          verifyFrozenGitProjectionMeta(ew!.workspace, meta.frozenGit, verifyContents),
      ),
      'FROZEN_READER_VIEW_CORRUPT: frozen Git reader view metadata mismatch',
    )
  } else {
    check(
      rv!.frozenGit === undefined && meta.frozenGit === undefined,
      'FROZEN_READER_VIEW_CORRUPT: unexpected frozen Git metadata on non-Git view',
    )
  }
  if (verifyContents) {
    check(
      verifyFrozenReaderViewContentsSync(expectedPath, metaPath, meta, ew!.workspace),
      'FROZEN_READER_VIEW_CORRUPT: frozen reader view content integrity mismatch',
    )
  }
}

export function ensureFrozenReaderViewSync(
  job: Job,
  effectiveDeps: string[] = job.facts?.deps ?? [],
): FrozenReaderViewReady {
  const ew = job.expectedWriter
  check(Boolean(ew), 'Missing expected writer binding')
  verifyWorkspaceIdentityOnly(job)
  check(
    job.workspace.path === ew!.workspace.path && job.workspace.identity === ew!.workspace.identity,
    'Dependent reader workspace does not match expected writer',
  )
  const viewsRoot = privateDir(join(state, 'reader-views'))
  const viewId = readerViewId(ew!)
  const pointerPath = join(viewsRoot, 'rv-' + viewId + '.current.json')
  const leaseHash = hash(stable(ew!.workspace))
  const lockFd = kernelLock(join(state, 'lock-' + hash('reader-view:' + viewId)), 90)
  try {
    // R30 P1-01, P2-04 & R45 P2-13: Validate current immutable generation pointer & sealed
    // contents using nonblocking regular-file reads so a FIFO at pointer/metadata paths can NEVER
    // hold the reader-view lock and exhaust the bounded verification worker pool!
    if (existsSync(pointerPath)) {
      try {
        const ptrRead = readRegularFileNonBlockingSync(pointerPath, 1024 * 1024, {
          throwTransient: true,
        })
        if (!ptrRead.ok) throw Error('Unreadable reader-view pointer: ' + ptrRead.reason)
        const ptrRaw: unknown = JSON.parse(ptrRead.data.toString('utf8'))
        if (
          isPlainRecord(ptrRaw) &&
          ptrRaw.viewId === viewId &&
          typeof ptrRaw.genId === 'string' &&
          /^[0-9a-f]{16}$/.test(ptrRaw.genId)
        ) {
          const curViewDir = join(viewsRoot, 'rv-' + viewId + '-' + ptrRaw.genId)
          const curMetaPath = curViewDir + '.json'
          if (existsSync(curViewDir) && existsSync(curMetaPath)) {
            const st = lstatSync(curViewDir, { throwIfNoEntry: false })
            const metaRead = readRegularFileNonBlockingSync(curMetaPath, 64 * 1024 * 1024, {
              throwTransient: true,
            })
            if (!metaRead.ok) throw Error('Unreadable reader-view metadata: ' + metaRead.reason)
            const metaRaw: unknown = JSON.parse(metaRead.data.toString('utf8'))
            if (isPlainRecord(metaRaw)) {
              const meta = metaRaw as unknown as FrozenReaderViewMeta
              const depPolicyReady = effectiveDeps.length === 0 || Boolean(meta.depPolicy)
              if (
                st &&
                st.isDirectory() &&
                !st.isSymbolicLink() &&
                (st.mode & 0o777) === 0o500 &&
                realpathSync(curViewDir) === curViewDir &&
                meta.viewId === viewId &&
                meta.genId === ptrRaw.genId &&
                meta.writerKind === ew!.workspace.kind &&
                meta.viewPath === curViewDir &&
                meta.viewIdentity === identity(curViewDir) &&
                meta.writerDigest === ew!.digest &&
                meta.writerLeaseHash === leaseHash &&
                depPolicyReady &&
                verifyFrozenReaderViewContentsSync(curViewDir, curMetaPath, meta, ew!.workspace)
              ) {
                return {
                  viewId,
                  genId: meta.genId,
                  viewPath: curViewDir,
                  viewIdentity: meta.viewIdentity,
                  ...(meta.frozenGit ? { frozenGit: meta.frozenGit } : {}),
                  ...(meta.depPolicy ? { depPolicy: meta.depPolicy } : {}),
                }
              }
            }
          }
        }
      } catch {}
    }

    const genId = randomUUID().replaceAll('-', '').slice(0, 16)
    const viewDir = join(viewsRoot, 'rv-' + viewId + '-' + genId)
    const metaPath = viewDir + '.json'
    const stageDir = join(viewsRoot, '.tmp-' + randomUUID())
    const stageIdxDir = join(viewsRoot, '.tmpidx-' + randomUUID())
    let frozenGit: FrozenReaderViewMeta['frozenGit']
    let depPolicy: FrozenReaderViewMeta['depPolicy']
    let manifest: FrozenReaderViewEntry[] = []
    try {
      if (ew!.workspace.kind === 'copy') {
        const live = copySnapshot(ew!.workspace, ew!.workspace.path)
        check(live.digest === ew!.digest, 'Writer checkpoint mismatch')
        const { frozenFiles } = materializeFrozenCopyVerifyDir(
          ew!.workspace,
          live.files,
          ew!.digest,
          stageDir,
        )
        manifest = frozenFiles.map((f) => {
          const sealedMode = (f.mode & 0o555) | 0o400
          chmodSync(join(stageDir, f.path), sealedMode)
          return {
            path: f.path,
            type: 'file' as const,
            mode: f.mode,
            sealedMode,
            size: f.size,
            digest: f.digest,
          }
        })
        const manifestExists = existsSync(join(dirname(ew!.workspace.path), 'manifest'))
        const needDeps = effectiveDeps.length > 0
        if (manifestExists || needDeps) {
          const manifestEntries = loadValidatedCopyManifest(
            ew!.workspace.path,
            job.repo.path,
            ew!.workspace,
          )
          const candidateTracked = frozenFiles.map((f) => f.path).sort()
          const candSet = new Set(candidateTracked)
          const baselineTracked = manifestEntries.map((f) => f.path).sort()
          const deletedPaths = baselineTracked.filter((p) => !candSet.has(p))
          depPolicy = { candidateTracked, baselineTracked, deletedPaths }
        }
      } else if (ew!.workspace.kind === 'git') {
        check(
          git(ew!.workspace.path, 'rev-parse', 'HEAD').trim() === ew!.workspace.base,
          'Writer checkpoint mismatch',
        )
        const live = snapshot(ew!.workspace, false, ew!.workspace.path)
        check(live.digest === ew!.digest, 'Writer checkpoint mismatch')
        const gitCtx = materializeFrozenGitVerifyDir(
          ew!.workspace,
          live.files,
          stageDir,
          stageIdxDir,
        )
        check(gitCtx.headOid === ew!.workspace.base, 'Writer checkpoint mismatch')
        manifest = [...gitCtx.preFiles.entries()]
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
          .map(([rel, exp]) => {
            if (exp.type === 'symlink') {
              return {
                path: rel,
                type: 'symlink' as const,
                mode: exp.mode,
                sealedMode: exp.mode,
                size: 0,
                digest: exp.digest,
              }
            }
            const full = join(stageDir, rel)
            const sealedMode = (exp.mode & 0o555) | 0o400
            chmodSync(full, sealedMode)
            const sz = lstatSync(full).size
            return {
              path: rel,
              type: 'file' as const,
              mode: exp.mode,
              sealedMode,
              size: sz,
              digest: exp.digest,
            }
          })
        chmodSync(join(stageDir, '.git'), 0o400)
        frozenGit = {
          commonDir: gitCtx.shared,
          expectedCommonIdentity: gitCtx.commonIdentity,
          commitOid: gitCtx.headOid,
          treeOid: gitCtx.headTreeOid,
        }
        const candidateTracked = manifest.map((e) => e.path).sort()
        const candSet = new Set(candidateTracked)
        const baselineTracked = [...gitCtx.policy.baselineTracked].sort()
        const baseSet = new Set(baselineTracked)
        const deletedPaths = [...gitCtx.policy.deletedPaths]
          .filter((p) => baseSet.has(p) && !candSet.has(p))
          .sort()
        depPolicy = { candidateTracked, baselineTracked, deletedPaths }
      } else {
        throw Error('Unsupported writer workspace kind for frozen reader view')
      }
      const dirs = collectRelativeSubdirsSorted(stageDir)
      chmodSubdirsReadOnlySync(stageDir)
      renameSync(stageDir, viewDir)
      chmodSync(viewDir, 0o500)
      const viewIdentity = identity(viewDir)
      const manifestDigest = computeFrozenReaderManifestDigest({
        viewId,
        genId,
        writerKind: ew!.workspace.kind,
        writerLeaseHash: leaseHash,
        writerDigest: ew!.digest,
        manifest,
        dirs,
        depPolicy,
        frozenGit,
      })
      const meta: FrozenReaderViewMeta = {
        viewId,
        genId,
        viewPath: viewDir,
        viewIdentity,
        writerDigest: ew!.digest,
        writerLeaseHash: leaseHash,
        writerPath: ew!.workspace.path,
        writerKind: ew!.workspace.kind,
        ...(frozenGit ? { frozenGit } : {}),
        ...(depPolicy ? { depPolicy } : {}),
        dirs,
        manifest,
        manifestDigest,
        createdAt: Date.now(),
      }
      atomic(metaPath, JSON.stringify(meta))
      chmodSync(metaPath, 0o400)
      const pointer: FrozenReaderViewPointer = {
        viewId,
        genId,
        viewPath: viewDir,
        metaPath,
        viewIdentity,
      }
      atomic(pointerPath, JSON.stringify(pointer))
      return {
        viewId,
        genId,
        viewPath: viewDir,
        viewIdentity,
        ...(frozenGit ? { frozenGit } : {}),
        ...(depPolicy ? { depPolicy } : {}),
      }
    } catch (e) {
      try {
        removeReadOnlyTreeSync(stageDir)
      } catch {}
      throw e
    } finally {
      try {
        if (existsSync(stageIdxDir)) rmSync(stageIdxDir, { recursive: true, force: true })
      } catch {}
    }
  } finally {
    try {
      closeSync(lockFd)
    } catch {}
  }
}

export function verifyWorkspace(job: Job) {
  const w = job.workspace
  // R48 P1-01 & R49 P1-04: Run unlaunched baseline check BEFORE `verifyWorkspaceIdentityOnly` so
  // an externally advanced Git HEAD or Copy drift ALWAYS throws `UNVERIFIABLE_ALLOCATION` and
  // routes into zero-charge reconciliation preserving workspace ownership!
  if (w.writer && job.unlaunchedBaseline && !job.expected && w.kind !== 'preparing') {
    const rec = recoverAllocatedWorkspace(job.repo, job.attempt, job.task, w)
    check(
      rec.state === 'found',
      'UNVERIFIABLE_ALLOCATION: ' +
        (rec.state === 'unverifiable'
          ? rec.reason + ' (' + rec.path + ')'
          : 'Unlaunched workspace missing before first dispatch'),
    )
  }
  verifyWorkspaceIdentityOnly(job)
  // R53 P1-02: Validate the lease-bound Copy manifest for EVERY Copy writer (including retained
  // writers with `job.expected`, explicit verification, and zero dep mounts) BEFORE launch so a
  // missing or corrupt manifest escalates cleanly to zero-charge `reconcile` before provider spend!
  if (w.kind === 'copy' && w.writer) {
    loadValidatedCopyManifestEnvelope(w.path, job.repo.path, w)
  }
  if (job.expected) {
    try {
      check(snapshot(w, false).digest === job.expected, 'Checkpoint mismatch')
    } catch (e) {
      if (isTransientGitSubprocessError(e) && !isTransientFsError(e)) {
        throw new OperationalFsError(
          'Transient Git error verifying checkpoint: ' +
            (e instanceof Error ? e.message : String(e)),
          'EIO',
        )
      }
      throw e
    }
  }
  if (job.expectedWriter) {
    if (job.readerView) {
      verifyFrozenReaderViewBinding(job, true)
    } else {
      const ew = job.expectedWriter.workspace
      try {
        if (ew.kind === 'git') {
          check(git(w.path, 'rev-parse', 'HEAD').trim() === ew.base, 'Writer checkpoint mismatch')
        }
        check(
          snapshot(ew, false, w.path).digest === job.expectedWriter.digest,
          'Writer checkpoint mismatch',
        )
      } catch (e) {
        if (isTransientGitSubprocessError(e) && !isTransientFsError(e)) {
          throw new OperationalFsError(
            'Transient Git error verifying expected writer: ' +
              (e instanceof Error ? e.message : String(e)),
            'EIO',
          )
        }
        throw e
      }
    }
  }
}
function gitAsyncRaw(cwd: string, ...args: string[]): Promise<Buffer> {
  return new Promise((res, rej) => {
    const child = spawn(
      'git',
      ['-C', cwd, '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', ...args],
      { env: gitEnv(), stdio: ['ignore', 'pipe', 'pipe'] },
    )
    const out: Buffer[] = []
    const errChunks: Buffer[] = []
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL')
      } catch {}
    }, 60000)
    timer.unref?.()
    // R57 P1-02: Register `error` listener IMMEDIATELY and attach stream handlers only after
    // `'spawn'` so `EMFILE`/`ENFILE` spawn failures never dereference null streams or crash!
    child.on('error', (e) => {
      clearTimeout(timer)
      rej(e)
    })
    child.once('spawn', () => {
      child.stdout?.on('data', (c: Buffer) => out.push(c))
      child.stderr?.on('data', (c: Buffer) => errChunks.push(c))
    })
    child.on('close', (code, signal) => {
      clearTimeout(timer)
      if (code !== 0 || signal !== null) {
        rej(
          Error(
            Buffer.concat(errChunks).toString('utf8').trim() ||
              'git failed (status=' + String(code) + (signal ? ', signal=' + signal : '') + ')',
          ),
        )
      } else res(Buffer.concat(out))
    })
  })
}

// P1-04: Shared top-down memoized ancestor boundary checks!
// Inspects every ancestor component from `wtPath` downward BEFORE any child `lstat`/`open` so an
// intermediate symlink pointing to a real external directory can NEVER be traversed outside `wtPath`!
export type AncestorKind = 'dir' | 'file' | 'symlink' | 'missing' | 'special'
export type AncestorCheck =
  | { ok: true }
  | { ok: false; displacedBy: string; kind: Exclude<AncestorKind, 'dir'> }

export function checkWorktreeAncestorBoundarySync(
  wtPath: string,
  rel: string,
  cache: Map<string, AncestorKind>,
): AncestorCheck {
  const segs = rel.split('/')
  let cur = wtPath
  let ancRel = ''
  for (let i = 0; i < segs.length - 1; i++) {
    cur = join(cur, segs[i])
    ancRel = ancRel ? ancRel + '/' + segs[i] : segs[i]
    let kind = cache.get(ancRel)
    if (!kind) {
      const st = lstatSync(cur, { bigint: true, throwIfNoEntry: false })
      if (!st) kind = 'missing'
      else if (st.isSymbolicLink()) kind = 'symlink'
      else if (st.isDirectory()) kind = 'dir'
      else if (st.isFile()) kind = 'file'
      else kind = 'special'
      cache.set(ancRel, kind)
    }
    if (kind !== 'dir') return { ok: false, displacedBy: ancRel, kind }
  }
  return { ok: true }
}

async function checkWorktreeAncestorBoundaryAsync(
  wtPath: string,
  rel: string,
  cache: Map<string, AncestorKind>,
): Promise<AncestorCheck> {
  const segs = rel.split('/')
  let cur = wtPath
  let ancRel = ''
  for (let i = 0; i < segs.length - 1; i++) {
    cur = join(cur, segs[i])
    ancRel = ancRel ? ancRel + '/' + segs[i] : segs[i]
    let kind = cache.get(ancRel)
    if (!kind) {
      let st
      try {
        st = await lstat(cur, { bigint: true })
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
        else throw e
      }
      if (!st) kind = 'missing'
      else if (st.isSymbolicLink()) kind = 'symlink'
      else if (st.isDirectory()) kind = 'dir'
      else if (st.isFile()) kind = 'file'
      else kind = 'special'
      cache.set(ancRel, kind)
    }
    if (kind !== 'dir') return { ok: false, displacedBy: ancRel, kind }
  }
  return { ok: true }
}

async function streamBlobAsync(path: string): Promise<string> {
  const fh = await openAsync(
    path,
    constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
  )
  const sha = createHash('sha256')
  const b = Buffer.allocUnsafe(128 * 1024)
  let chunks = 0
  try {
    const fst = await fh.stat()
    check(fst.isFile(), 'Unsupported special file: ' + path)
    for (;;) {
      const { bytesRead } = await fh.read(b, 0, b.length, null)
      if (!bytesRead) break
      sha.update(b.subarray(0, bytesRead))
      if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
    }
    return sha.digest('hex')
  } finally {
    await fh.close()
  }
}
// P0-01: Parse `git ls-files --stage -z` with lossless UTF-8 decoding to extract BOTH all
// tracked paths AND all submodule gitlink (`160000`) paths independently of `.git` presence!
function parseStageTrackedAndGitlinks(stageRaw: Buffer): {
  tracked: string[]
  gitlinks: Set<string>
} {
  const trackedSet = new Set<string>()
  const gitlinks = new Set<string>()
  for (const rec of splitRawNulBuffers(stageRaw)) {
    const tab = rec.indexOf(0x09)
    check(tab > 6, 'Malformed ls-files --stage record')
    const mode = rec.subarray(0, 6).toString('ascii')
    const path = decodeStrictUtf8Path(rec.subarray(tab + 1))
    trackedSet.add(path)
    if (mode === '160000') gitlinks.add(path)
  }
  return { tracked: [...trackedSet], gitlinks }
}
async function parseStageTrackedAndGitlinksAsync(stageRaw: Buffer): Promise<{
  tracked: string[]
  gitlinks: Set<string>
}> {
  const trackedSet = new Set<string>()
  const gitlinks = new Set<string>()
  let start = 0
  let records = 0
  let bytesSinceYield = 0
  while (start < stageRaw.length) {
    const nul = stageRaw.indexOf(0, start)
    const end = nul === -1 ? stageRaw.length : nul
    if (end > start) {
      const rec = stageRaw.subarray(start, end)
      const tab = rec.indexOf(0x09)
      check(tab > 6, 'Malformed ls-files --stage record')
      const mode = rec.subarray(0, 6).toString('ascii')
      const path = decodeStrictUtf8Path(rec.subarray(tab + 1))
      trackedSet.add(path)
      if (mode === '160000') gitlinks.add(path)
      bytesSinceYield += rec.length
      if (++records >= 128 || bytesSinceYield >= 128 * 1024) {
        records = 0
        bytesSinceYield = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
    start = nul === -1 ? stageRaw.length : nul + 1
  }
  return { tracked: [...trackedSet], gitlinks }
}
// R54 P2-12: Event-loop-yielding deduplication + iterative merge sort for large Git path lists
// so combining and sorting 10k-100k file lists never monopolizes the scheduler thread!
async function dedupeAndSortStringsAsync(lists: string[][]): Promise<string[]> {
  const seen = new Set<string>()
  let ops = 0
  for (const list of lists) {
    for (let i = 0; i < list.length; i++) {
      seen.add(list[i])
      if (++ops >= 512) {
        ops = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
  }
  const arr = [...seen]
  if (arr.length <= 2048) {
    arr.sort()
    return arr
  }
  let src = arr
  let dst = new Array<string>(arr.length)
  let comps = 0
  for (let width = 1; width < arr.length; width *= 2) {
    for (let left = 0; left < arr.length; left += width * 2) {
      const mid = Math.min(left + width, arr.length)
      const right = Math.min(left + width * 2, arr.length)
      let i = left,
        j = mid,
        k = left
      while (i < mid && j < right) {
        if (src[i] <= src[j]) dst[k++] = src[i++]
        else dst[k++] = src[j++]
        if (++comps >= 2048) {
          comps = 0
          await new Promise<void>((r) => setImmediate(r))
        }
      }
      while (i < mid) dst[k++] = src[i++]
      while (j < right) dst[k++] = src[j++]
    }
    const tmp = src
    src = dst
    dst = tmp
  }
  return src
}
export async function snapshotAsync(w: WorkspaceLease, physicalPath = w.path) {
  if (w.kind === 'copy') return copySnapshotAsync(w, physicalPath)
  // R45 P1-04: Enforce special Git index flag protection (`assume-unchanged` / `skip-worktree`)
  // on async integration snapshots too so hidden modifications can never bypass verification!
  const idxFlags = await hasSpecialGitIndexFlagsAsync(physicalPath)
  check(
    idxFlags.ok,
    idxFlags.ok
      ? ''
      : 'GIT_SPECIAL_INDEX_FLAG: worktree has special index flag (' +
          idxFlags.flag +
          ') on ' +
          idxFlags.path,
  )
  // P0-03 & P0-01: Strict raw-Buffer UTF-8 decoding + genuine `--exclude-standard` ignore policy
  // + uninitialized non-empty submodule gitlink guard!
  const [stagedBuf, diffHeadBuf, diffCachedBuf, othersBuf, stageIndexBuf] = await Promise.all([
    gitAsyncRaw(physicalPath, 'diff', '--cached', ...options, '--raw', '--no-abbrev', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'diff', ...options, '--name-only', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'diff', '--cached', ...options, '--name-only', '-z', 'HEAD'),
    gitAsyncRaw(physicalPath, 'ls-files', '--others', '--exclude-standard', '-z'),
    gitAsyncRaw(physicalPath, 'ls-files', '--stage', '-z'),
  ])
  const { gitlinks } = await parseStageTrackedAndGitlinksAsync(stageIndexBuf)
  const [diffHeadNames, diffCachedNames, otherNames] = await Promise.all([
    decodeStrictUtf8RecordsAsync(diffHeadBuf),
    decodeStrictUtf8RecordsAsync(diffCachedBuf),
    decodeStrictUtf8RecordsAsync(othersBuf),
  ])
  const names = await dedupeAndSortStringsAsync([diffHeadNames, diffCachedNames, otherNames])
  const files: any[] = []
  const ancCache = new Map<string, AncestorKind>()
  // P0-01: Reject any uninitialized submodule gitlink (`160000`) directory containing real files/subdirs!
  for (const gl of gitlinks) {
    const anc = await checkWorktreeAncestorBoundaryAsync(physicalPath, gl, ancCache)
    if (!anc.ok) continue
    const glFull = resolve(physicalPath, gl)
    check(glFull.startsWith(physicalPath + sep), 'Path outside worktree')
    let glSt
    try {
      glSt = await lstat(glFull)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') glSt = undefined
      else throw e
    }
    if (glSt && glSt.isDirectory() && !glSt.isSymbolicLink()) {
      let hasDotGit = false
      try {
        await lstat(join(glFull, '.git'))
        hasDotGit = true
      } catch {}
      if (!hasDotGit) {
        const glEntries = await readdir(glFull, { encoding: 'buffer' })
        if (glEntries.length > 0) {
          throw Error(
            'UNSUPPORTED_SUBMODULE_CHANGE: uninitialized submodule gitlink "' +
              gl +
              '" contains files or subdirectories',
          )
        }
      }
    }
  }
  for (let i = 0; i < names.length; i++) {
    if (i > 0 && i % 16 === 0) await new Promise<void>((r) => setImmediate(r))
    const path = names[i]
    const file = resolve(physicalPath, path)
    check(file.startsWith(physicalPath + sep), 'Path outside worktree')
    const anc = await checkWorktreeAncestorBoundaryAsync(physicalPath, path, ancCache)
    if (!anc.ok) {
      files.push({ path, deleted: true })
      continue
    }
    let st
    try {
      st = await lstat(file)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
      else throw e
    }
    if (!st) {
      files.push({ path, deleted: true })
      continue
    }
    if (st.isSymbolicLink()) {
      const link = await readlinkAsync(file, { encoding: 'buffer' })
      files.push({ path, mode: st.mode, digest: hash(link) })
      continue
    }
    if (st.isDirectory()) {
      files.push({ path, mode: st.mode, directory: true })
      continue
    }
    check(st.isFile(), 'Unsupported special file: ' + path)
    files.push({ path, mode: st.mode, digest: await streamBlobAsync(file) })
  }
  // R52 P2-10, R53 P2-08 & R54 P2-12: Stream `stagedBuf` NUL-delimited records directly through
  // strict UTF-8 decoding + surrogate-safe JSON escaping into SHA-256 alongside `w` and `files`
  // with ZERO whole-buffer `toString('utf8')` allocation and periodic `setImmediate` yields!
  const sha = createHash('sha256')
  sha.update('[' + stable(w) + ',"')
  let pos = 0
  let stagedRecs = 0
  let stagedBytes = 0
  while (pos < stagedBuf.length) {
    const nul = stagedBuf.indexOf(0, pos)
    const end = nul === -1 ? stagedBuf.length : nul
    if (end > pos) {
      const rec = stagedBuf.subarray(pos, end)
      const str = decodeStrictUtf8Path(rec)
      let off = 0
      while (off < str.length) {
        let chunkEnd = Math.min(str.length, off + 65536)
        if (chunkEnd < str.length) {
          const last = str.charCodeAt(chunkEnd - 1)
          const next = str.charCodeAt(chunkEnd)
          if (last >= 0xd800 && last <= 0xdbff && next >= 0xdc00 && next <= 0xdfff) chunkEnd++
        }
        sha.update(JSON.stringify(str.slice(off, chunkEnd)).slice(1, -1))
        off = chunkEnd
        if (off < str.length) await new Promise<void>((r) => setImmediate(r))
      }
      stagedBytes += rec.length
    }
    if (nul !== -1) sha.update('\\u0000')
    if (++stagedRecs >= 128 || stagedBytes >= 128 * 1024) {
      stagedRecs = 0
      stagedBytes = 0
      await new Promise<void>((r) => setImmediate(r))
    }
    pos = nul === -1 ? stagedBuf.length : nul + 1
  }
  sha.update('",[')
  for (let i = 0; i < files.length; i++) {
    if (i > 0) sha.update(',')
    sha.update(stable(files[i]))
    if ((i & 127) === 127) await new Promise<void>((r) => setImmediate(r))
  }
  sha.update(']]')
  return { files, digest: sha.digest('hex') }
}
async function inspectGitWriterAsync(repo: Repo, path: string, branch = ''): Promise<WorkspaceLease> {
  check(path === realpathSync(path) && statSync(path).isDirectory(), 'Invalid cwd')
  check(!overlap(repo.path, state), 'Repository must be outside Omen state')
  check(
    repo.write && path !== repo.path && realpathSync(repo.path) === repo.path,
    'No writer grant',
  )
  const [rootRaw, adminRaw, repoCommonRaw, pathCommonRaw, symRaw, baseRaw] = await Promise.all([
    gitAsyncRaw(path, 'rev-parse', '--show-toplevel'),
    gitAsyncRaw(path, 'rev-parse', '--absolute-git-dir'),
    gitAsyncRaw(repo.path, 'rev-parse', '--path-format=absolute', '--git-common-dir'),
    gitAsyncRaw(path, 'rev-parse', '--path-format=absolute', '--git-common-dir'),
    gitAsyncRaw(path, 'symbolic-ref', 'HEAD'),
    gitAsyncRaw(path, 'rev-parse', 'HEAD'),
  ])
  const root = realpathSync(rootRaw.toString('utf8').trim())
  const admin = realpathSync(adminRaw.toString('utf8').trim())
  const shared = realpathSync(repoCommonRaw.toString('utf8').trim())
  const pathCommon = realpathSync(pathCommonRaw.toString('utf8').trim())
  check(
    root === path &&
      admin !== shared &&
      pathCommon === shared &&
      admin.startsWith(join(shared, 'worktrees') + sep),
    'Expected linked worktree',
  )
  check(symRaw.toString('utf8').trim() === 'refs/heads/' + branch, 'Wrong branch')
  check(lstatSync(join(path, '.git')).isFile(), 'Invalid worktree pointer')
  return {
    path,
    kind: 'git',
    identity: identity(path),
    common: identity(shared),
    writer: true,
    branch,
    base: baseRaw.toString('utf8').trim(),
  }
}
export async function verifyWorkspaceAsync(job: Job) {
  const w = job.workspace
  check(w.kind !== 'preparing', 'Cannot execute an unprepared workspace')
  if (w.kind === 'copy') {
    const prefix = w.writer ? 'UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT: ' : ''
    let originId: string
    let realOrigin: string
    try {
      originId = identity(job.repo.path)
      realOrigin = realpathSync(job.repo.path)
    } catch (e) {
      if (isTransientFsError(e) || !w.writer) throw e
      throw Error(
        prefix + 'Copy origin changed: ' + (e instanceof Error ? e.message : String(e)),
      )
    }
    check(originId === w.originIdentity && realOrigin === job.repo.path, prefix + 'Copy origin changed')
    let realWork: string
    let workId: string
    try {
      realWork = realpathSync(w.path)
      workId = identity(w.path)
    } catch (e) {
      if (isTransientFsError(e) || !w.writer) throw e
      throw Error(
        prefix + 'Copy identity changed: ' + (e instanceof Error ? e.message : String(e)),
      )
    }
    check(
      job.repo.write &&
        w.origin === job.repo.path &&
        w.path === join(state, 'copies', job.task, 'work') &&
        realWork === w.path &&
        workId === w.identity,
      prefix + 'Copy identity changed',
    )
    if (w.writer) loadValidatedCopyManifestEnvelope(w.path, job.repo.path, w)
  } else if (w.kind === 'reader') {
    const normW = normalizeReaderLease(w, job.repo.path) as Extract<
      WorkspaceLease,
      { kind: 'reader' }
    >
    const live = inspect(job.repo, normW.path, false, '', {
      originKind: normW.originKind,
      sourceTask: normW.sourceTask,
      copyBaseline: normW.copyBaseline,
      copyOriginIdentity: normW.copyOriginIdentity,
    })
    check(stable(normW) === stable(live), 'Workspace identity changed')
  } else {
    const live = await inspectGitWriterAsync(job.repo, w.path, w.branch)
    check(stable(w) === stable(live), 'Workspace identity changed')
    // R45 P1-04: Reject Git writers with special index flags during async verification too!
    if (w.kind === 'git' && w.writer) {
      const idxFlags = await hasSpecialGitIndexFlagsAsync(w.path)
      check(
        idxFlags.ok,
        idxFlags.ok
          ? ''
          : 'GIT_SPECIAL_INDEX_FLAG: worktree has special index flag (' +
              idxFlags.flag +
              ') on ' +
              idxFlags.path,
      )
    }
  }
  if (!job.expected) return undefined
  const snap = await snapshotAsync(w)
  check(snap.digest === job.expected, 'Checkpoint mismatch')
  return snap
}
export function resources(w: WorkspaceLease) {
  if (!w.writer) return []
  const locks = ['path:' + w.path, 'inode:' + w.identity]
  if (w.kind === 'preparing') return locks
  if (w.kind === 'copy') return [...locks, 'path:' + w.origin, 'inode:' + w.originIdentity]
  return [...locks, 'branch:' + w.common + ':' + w.branch]
}
// P1-04, P2-01, N3 & N6: Persistent, self-healing CAS registration + crash-recoverable `cas_pending` protocol!
// - Creates `.pending-*` exclusively (`'wx'`), records ONE `cas_pending` active row with `file_identity`,
//   performs ALL existing-object SHA-256 verification OUTSIDE `BEGIN IMMEDIATE` (zero SQLite lock
//   contention even on multi-GB files!), then atomically installs/reuses, updates `cas_objects` +
//   `cas_refs`, and deletes the `cas_pending` row in ONE microsecond `BEGIN IMMEDIATE` transaction!
export type CasFileMeta = {
  curId: string
  curSize: number
  curMtime: string
  curCtime: string
}
type CasObjRecord = {
  verified_identity?: string | null
  verified_size?: number | null
  verified_mtime_ns?: string | null
  verified_ctime_ns?: string | null
}
type CasDbSession = {
  db: DatabaseSyncType
  selectObj: ReturnType<DatabaseSyncType['prepare']>
  upsertObj: ReturnType<DatabaseSyncType['prepare']>
  insertRef: ReturnType<DatabaseSyncType['prepare']>
  insertPending: ReturnType<DatabaseSyncType['prepare']>
  setPendingClaim: ReturnType<DatabaseSyncType['prepare']>
  clearPendingClaim: ReturnType<DatabaseSyncType['prepare']>
  preservePending: ReturnType<DatabaseSyncType['prepare']>
  deletePending: ReturnType<DatabaseSyncType['prepare']>
}
function isTrustedCasRecord(rec: CasObjRecord | undefined, cur: CasFileMeta): boolean {
  return (
    Boolean(rec) &&
    rec!.verified_identity === cur.curId &&
    Number(rec!.verified_size) === cur.curSize &&
    rec!.verified_mtime_ns === cur.curMtime &&
    rec!.verified_ctime_ns === cur.curCtime
  )
}
let cachedDatabaseSyncCtor: typeof DatabaseSyncType | undefined
function getDatabaseSyncCtor(): typeof DatabaseSyncType {
  if (!cachedDatabaseSyncCtor) {
    const req = createRequire(import.meta.url)
    cachedDatabaseSyncCtor = (req('node:sqlite') as typeof import('node:sqlite')).DatabaseSync
  }
  return cachedDatabaseSyncCtor
}
export function casMetaFromStat(st: {
  dev: bigint
  ino: bigint
  size: bigint
  mtimeNs: bigint
  ctimeNs: bigint
}): CasFileMeta {
  return {
    curId: `${st.dev}-${st.ino}`,
    curSize: Number(st.size),
    curMtime: String(st.mtimeNs),
    curCtime: String(st.ctimeNs),
  }
}
export function casMetaMatches(a: CasFileMeta, b: CasFileMeta): boolean {
  return (
    a.curId === b.curId &&
    a.curSize === b.curSize &&
    a.curMtime === b.curMtime &&
    a.curCtime === b.curCtime
  )
}
function openCasDbSession(): CasDbSession | undefined {
  const dbPath = join(state, 'omen.db')
  if (!existsSync(dbPath)) return undefined
  const DatabaseSyncCtor = getDatabaseSyncCtor()
  const db = new DatabaseSyncCtor(dbPath)
  db.exec(
    "PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS cas_objects(digest TEXT PRIMARY KEY,state TEXT NOT NULL DEFAULT 'live',created INTEGER NOT NULL,updated INTEGER NOT NULL,pending_since INTEGER,verified_identity TEXT,verified_size INTEGER,verified_mtime_ns TEXT,verified_ctime_ns TEXT); CREATE TABLE IF NOT EXISTS cas_refs(attempt TEXT NOT NULL,digest TEXT NOT NULL,created INTEGER NOT NULL,PRIMARY KEY(attempt,digest)); CREATE INDEX IF NOT EXISTS cas_refs_by_digest ON cas_refs(digest); CREATE TABLE IF NOT EXISTS cas_pending(path TEXT PRIMARY KEY,attempt TEXT,file_identity TEXT,state TEXT NOT NULL DEFAULT 'planned',created INTEGER NOT NULL,updated INTEGER NOT NULL,claim_path TEXT); CREATE INDEX IF NOT EXISTS cas_pending_active ON cas_pending(state) WHERE state IN ('planned','active');",
  )
  const cols = new Set(
    (db.prepare('PRAGMA table_info(cas_objects)').all() as any[]).map((r) => String(r.name)),
  )
  for (const [col, def] of [
    ['verified_identity', 'TEXT'],
    ['verified_size', 'INTEGER'],
    ['verified_mtime_ns', 'TEXT'],
    ['verified_ctime_ns', 'TEXT'],
  ] as const) {
    if (!cols.has(col)) db.exec(`ALTER TABLE cas_objects ADD COLUMN ${col} ${def}`)
  }
  const pendingCols = new Set(
    (db.prepare('PRAGMA table_info(cas_pending)').all() as any[]).map((r) => String(r.name)),
  )
  if (!pendingCols.has('claim_path')) {
    db.exec('ALTER TABLE cas_pending ADD COLUMN claim_path TEXT')
  }
  db.exec(
    'CREATE INDEX IF NOT EXISTS cas_pending_by_claim ON cas_pending(claim_path) WHERE claim_path IS NOT NULL',
  )
  return {
    db,
    selectObj: db.prepare(
      'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
    ),
    upsertObj: db.prepare(
      "INSERT INTO cas_objects(digest,state,created,updated,pending_since,verified_identity,verified_size,verified_mtime_ns,verified_ctime_ns) VALUES(?,'live',?,?,NULL,?,?,?,?) ON CONFLICT(digest) DO UPDATE SET state='live',updated=excluded.updated,pending_since=NULL,verified_identity=excluded.verified_identity,verified_size=excluded.verified_size,verified_mtime_ns=excluded.verified_mtime_ns,verified_ctime_ns=excluded.verified_ctime_ns",
    ),
    insertRef: db.prepare('INSERT OR IGNORE INTO cas_refs(attempt,digest,created) VALUES(?,?,?)'),
    insertPending: db.prepare(
      "INSERT OR REPLACE INTO cas_pending(path,attempt,file_identity,state,created,updated,claim_path) VALUES(?,?,?,'active',?,?,NULL)",
    ),
    setPendingClaim: db.prepare(
      "UPDATE cas_pending SET claim_path=?,updated=? WHERE path=? AND state!='preserved' AND claim_path IS NULL",
    ),
    clearPendingClaim: db.prepare(
      'UPDATE cas_pending SET claim_path=NULL,updated=? WHERE path=? AND claim_path=?',
    ),
    preservePending: db.prepare("UPDATE cas_pending SET state='preserved',updated=? WHERE path=?"),
    deletePending: db.prepare('DELETE FROM cas_pending WHERE path=?'),
  }
}
// P0-02 & B2: Atomic rename-claim + identity check before unlinking a CAS `.pending-*` file!
// Persists `claim_path` in `cas_pending` BEFORE `renameSync` whenever `casDb` is provided so
// an interrupted rename-claim (SIGKILL or EACCES on `lstatSync(claim)`) NEVER orphans an
// externally replaced inode as an untracked `.rm-*` file!
// Always returns boolean (never throws on EACCES/metadata errors) so batch cleanup cannot abort early.
function safeUnlinkOwnedPending(
  tempPath: string,
  expectedIdentity: string | null,
  casDb?: CasDbSession,
): boolean {
  try {
    if (!expectedIdentity) return !existsSync(tempPath)
    const st = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
    if (!st) return true
    if (!st.isFile() || st.isSymbolicLink()) return false
    if (`${st.dev}-${st.ino}` !== expectedIdentity) return false
    const claim = join(dirname(tempPath), '.rm-' + randomUUID())
    if (casDb) {
      try {
        const res = casDb.setPendingClaim.run(claim, Date.now(), tempPath) as {
          changes?: number | bigint
        }
        if (Number(res.changes ?? 0) !== 1) return false
      } catch {
        // Cannot durably record claim_path before rename: leave tempPath protected under its
        // existing `cas_pending.path` row instead of renaming into an untracked `.rm-*` name!
        return false
      }
    }
    try {
      renameSync(tempPath, claim)
    } catch (e: any) {
      if (casDb) {
        try {
          casDb.clearPendingClaim.run(Date.now(), tempPath, claim)
        } catch {}
      }
      if (e?.code === 'ENOENT') return true
      return false
    }
    const claimSt = lstatSync(claim, { bigint: true, throwIfNoEntry: false })
    if (!claimSt) return true
    if (
      !claimSt.isFile() ||
      claimSt.isSymbolicLink() ||
      `${claimSt.dev}-${claimSt.ino}` !== expectedIdentity
    ) {
      // Non-clobbering rollback if slot is still vacant; clear claim_path ONLY if rollback succeeds.
      let rolledBack = false
      try {
        linkSync(claim, tempPath)
        unlinkSync(claim)
        rolledBack = true
      } catch {}
      if (rolledBack && casDb) {
        try {
          casDb.clearPendingClaim.run(Date.now(), tempPath, claim)
        } catch {}
      }
      return false
    }
    try {
      unlinkSync(claim)
      return true
    } catch {
      return false
    }
  } catch {
    return false
  }
}
// P1-01: Bracketed post-fsync FD re-read verification on a newly written `.pending-*` object!
// Proves the ACTUAL flushed disk bytes match `expectedDigest` and stat remained invariant before
// recording trusted `verified_*` metadata!
function verifyWrittenPendingFd(fd: number, tempPath: string, expectedDigest: string): CasFileMeta {
  fsyncSync(fd)
  const preMeta = casMetaFromStat(fstatSync(fd, { bigint: true }))
  const sha = createHash('sha256')
  const buf = Buffer.allocUnsafe(64 * 1024)
  let pos = 0
  for (;;) {
    const n = readSync(fd, buf, 0, buf.length, pos)
    if (!n) break
    sha.update(buf.subarray(0, n))
    pos += n
  }
  const actualDigest = sha.digest('hex')
  check(
    actualDigest === expectedDigest && pos === preMeta.curSize,
    'CAS_INTEGRITY_FAILED: temporary CAS object content mismatch after fsync: ' + expectedDigest,
  )
  const postFdMeta = casMetaFromStat(fstatSync(fd, { bigint: true }))
  check(
    casMetaMatches(preMeta, postFdMeta),
    'CAS_INTEGRITY_FAILED: temporary CAS object mutated during post-fsync verification: ' +
      expectedDigest,
  )
  const pathSt = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
  check(
    Boolean(
      pathSt &&
        pathSt.isFile() &&
        !pathSt.isSymbolicLink() &&
        casMetaMatches(casMetaFromStat(pathSt), preMeta),
    ),
    'CAS_INTEGRITY_FAILED: temporary CAS path replaced during post-fsync verification: ' +
      expectedDigest,
  )
  return preMeta
}
// N3: Pre-verify existing CAS object OUTSIDE SQLite write lock, capturing pre/post stat metadata!
export function preVerifyExistingCasObject(
  objectPath: string,
  expectedDigest: string,
): CasFileMeta | null {
  const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (!preSt || !preSt.isFile() || preSt.isSymbolicLink()) return null
  const preMeta = casMetaFromStat(preSt)
  let fd = -1
  try {
    // R44 P2-17: Nonblocking open + regular-file validation so a FIFO at `objectPath` never hangs!
    fd = openSync(objectPath, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const fdSt = fstatSync(fd, { bigint: true })
    if (!fdSt.isFile() || !casMetaMatches(casMetaFromStat(fdSt), preMeta)) return null
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    for (;;) {
      const n = readSync(fd, buf, 0, buf.length, null)
      if (!n) break
      sha.update(buf.subarray(0, n))
    }
    if (sha.digest('hex') !== expectedDigest) return null
    const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (!postSt || !postSt.isFile() || postSt.isSymbolicLink()) return null
    const postMeta = casMetaFromStat(postSt)
    return casMetaMatches(postMeta, preMeta) ? postMeta : null
  } catch (e: any) {
    // R43 P2-12: Propagate transient operational FS errors (`EIO`/`EMFILE`/etc.) instead of
    // returning `null` and permanently converting them into `CAS_INTEGRITY_FAILED`!
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error verifying CAS object ' + objectPath + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return null
  } finally {
    if (fd !== -1) closeSync(fd)
  }
}
class CasConcurrentReplaceError extends Error {
  constructor(
    readonly digest: string,
    readonly objectPath: string,
  ) {
    super('CAS object concurrently replaced during install: ' + digest)
    this.name = 'CasConcurrentReplaceError'
  }
}
function installOrReuseCasObjectLocked(
  objectPath: string,
  tempPath: string,
  tempMeta: CasFileMeta,
  digest: string,
  preVerifiedMeta: CasFileMeta | null,
  recorded?: {
    verified_identity?: string | null
    verified_size?: number | null
    verified_mtime_ns?: string | null
    verified_ctime_ns?: string | null
  },
  allowInlinePostRenameVerify = true,
  tempAlreadyConsumed = false,
): { meta: CasFileMeta; reused: boolean } {
  const st = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (st && st.isFile() && !st.isSymbolicLink()) {
    const curMeta = casMetaFromStat(st)
    const trustedDbMatch =
      Boolean(recorded) &&
      recorded!.verified_identity === curMeta.curId &&
      Number(recorded!.verified_size) === curMeta.curSize &&
      recorded!.verified_mtime_ns === curMeta.curMtime &&
      recorded!.verified_ctime_ns === curMeta.curCtime
    const preVerifiedMatch = Boolean(preVerifiedMeta && casMetaMatches(curMeta, preVerifiedMeta))
    if (trustedDbMatch || preVerifiedMatch) return { meta: curMeta, reused: true }
  }
  // Absent, corrupt, or changed concurrently -> atomically install/self-heal from our verified & fsync'd `tempPath`!
  if (st && st.isDirectory() && !st.isSymbolicLink()) {
    throw Error('CAS_REPAIR_FAILED: target CAS object path is a directory: ' + digest)
  }
  if (tempAlreadyConsumed) {
    // Our verified temp file was already renamed into `objectPath` on an earlier attempt and then
    // replaced again before retry — re-verify `objectPath` outside any SQLite write lock!
    if (!allowInlinePostRenameVerify) throw new CasConcurrentReplaceError(digest, objectPath)
    const verifiedReplacement = preVerifyExistingCasObject(objectPath, digest)
    check(
      Boolean(verifiedReplacement),
      'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' + digest,
    )
    return { meta: verifiedReplacement!, reused: false }
  }
  const liveTempSt = lstatSync(tempPath, { bigint: true, throwIfNoEntry: false })
  check(
    Boolean(
      liveTempSt &&
        liveTempSt.isFile() &&
        !liveTempSt.isSymbolicLink() &&
        casMetaMatches(casMetaFromStat(liveTempSt), tempMeta),
    ),
    'CAS_REPAIR_FAILED: temporary CAS object changed before install: ' + digest,
  )
  try {
    renameSync(tempPath, objectPath)
  } catch (e: any) {
    // R44 P2-15: Preserve transient filesystem error classification (`EIO`/`EBUSY`/`EAGAIN`/etc.)
    // instead of wrapping into a plain `CAS_REPAIR_FAILED` error that loses retry semantics!
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error installing verified CAS object ' +
          digest +
          ': ' +
          (e?.message ?? String(e)),
        e?.code,
      )
    }
    throw Error('CAS_REPAIR_FAILED: unable to install verified CAS object ' + digest + ': ' + String(e))
  }
  const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (
    postSt &&
    postSt.isFile() &&
    !postSt.isSymbolicLink() &&
    postSt.dev === liveTempSt!.dev &&
    postSt.ino === liveTempSt!.ino &&
    Number(postSt.size) === tempMeta.curSize &&
    String(postSt.mtimeNs) === tempMeta.curMtime
  ) {
    return { meta: casMetaFromStat(postSt), reused: false }
  }
  // R45 P2-12 & R46 P2-12: A concurrent lock-free CAS repair worker can replace `objectPath` with
  // equally valid bytes for `digest` between our rename and post-rename stat. Never stream-hash
  // `objectPath` while holding SQLite `BEGIN IMMEDIATE`: signal caller to ROLLBACK, verify
  // outside the transaction, and retry!
  if (!allowInlinePostRenameVerify) {
    throw new CasConcurrentReplaceError(digest, objectPath)
  }
  const verifiedReplacement = preVerifyExistingCasObject(objectPath, digest)
  check(
    Boolean(verifiedReplacement),
    'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' + digest,
  )
  return { meta: verifiedReplacement!, reused: false }
}
// R42 P1-08: Synchronize BOTH `state/objects` and its parent `state/` directory after installing
// or repairing CAS objects so SQLite commits never outlive an unsynced CAS directory entry!
function fsyncCasDirSync(casDir: string): void {
  const fd = openSync(casDir, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    fsyncSync(fd)
  } finally {
    closeSync(fd)
  }
  const parentFd = openSync(dirname(casDir), constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    fsyncSync(parentFd)
  } finally {
    closeSync(parentFd)
  }
}
// P1-02 & A4: Lock-free atomic self-heal of a missing/corrupt CAS object directly from verified
// live workspace content (ONLY if live workspace bytes hash cryptographically to `expectedDigest`!).
export function repairCasObjectFromWorkspace(
  workPath: string,
  relPath: string,
  expectedMode: number,
  expectedDigest: string,
): CasFileMeta | null {
  try {
    const anc = checkWorktreeAncestorBoundarySync(workPath, relPath, new Map())
    if (!anc.ok) return null
    const full = resolve(workPath, relPath)
    if (!full.startsWith(workPath + sep)) return null
    const st = lstatSync(full, { throwIfNoEntry: false })
    if (!st) return null
    const casDir = privateDir(join(state, 'objects'))
    const objectPath = join(casDir, expectedDigest)
    const targetSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (targetSt && targetSt.isDirectory() && !targetSt.isSymbolicLink()) return null

    const ftype = expectedMode & 0o170000
    const temp = join(casDir, '.pending-' + randomUUID())
    let tempExpectedIdentity: string | null = null
    let dest = -1
    let src = -1
    try {
      dest = openSync(temp, 'wx+', 0o600)
      const dst0 = fstatSync(dest, { bigint: true })
      tempExpectedIdentity = `${dst0.dev}-${dst0.ino}`
      if (ftype === 0o120000) {
        if (!st.isSymbolicLink()) return null
        const linkBytes = readlinkSync(full, { encoding: 'buffer' })
        if (hash(linkBytes) !== expectedDigest) return null
        for (let off = 0; off < linkBytes.length; )
          off += writeSync(dest, linkBytes, off, linkBytes.length - off)
      } else if (ftype === 0o100000) {
        if (!st.isFile() || st.isSymbolicLink()) return null
        // R43 P1-09: Nonblocking open + post-open `fstatSync` regular-file validation so a
        // substituted FIFO can never hang CAS repair indefinitely!
        src = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
        const srcSt = fstatSync(src)
        if (!srcSt.isFile()) return null
        const sha = createHash('sha256')
        const buf = Buffer.allocUnsafe(128 * 1024)
        for (;;) {
          const n = readSync(src, buf, 0, buf.length, null)
          if (!n) break
          sha.update(buf.subarray(0, n))
          for (let off = 0; off < n; ) off += writeSync(dest, buf, off, n - off)
        }
        if (sha.digest('hex') !== expectedDigest) return null
      } else {
        return null
      }
      const tempMeta = verifyWrittenPendingFd(dest, temp, expectedDigest)
      closeSync(dest)
      dest = -1
      const liveTempSt = lstatSync(temp, { bigint: true, throwIfNoEntry: false })
      if (
        !liveTempSt ||
        !liveTempSt.isFile() ||
        liveTempSt.isSymbolicLink() ||
        !casMetaMatches(casMetaFromStat(liveTempSt), tempMeta)
      ) {
        return null
      }
      renameSync(temp, objectPath)
      fsyncCasDirSync(casDir)
      const postSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
      if (
        postSt &&
        postSt.isFile() &&
        !postSt.isSymbolicLink() &&
        postSt.dev === liveTempSt.dev &&
        postSt.ino === liveTempSt.ino &&
        Number(postSt.size) === tempMeta.curSize &&
        String(postSt.mtimeNs) === tempMeta.curMtime
      ) {
        return casMetaFromStat(postSt)
      }
      // R44 P2-16: Another concurrent repair worker may have replaced `objectPath` with valid bytes
      // for the same digest between `renameSync` and `lstatSync` — validate the replacement before
      // concluding repair failed!
      return preVerifyExistingCasObject(objectPath, expectedDigest)
    } finally {
      if (src !== -1) closeSync(src)
      if (dest !== -1) closeSync(dest)
      safeUnlinkOwnedPending(temp, tempExpectedIdentity)
    }
  } catch (e: any) {
    // R43 P2-12: Propagate transient FS errors (including during repair read or directory fsync)
    // so the scheduler defers retry instead of permanently blocking a verified writer!
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient error repairing CAS object ' + expectedDigest + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return null
  }
}
function commitCasObject(
  casDb: CasDbSession | undefined,
  digest: string,
  tempPath: string,
  tempMeta: CasFileMeta,
  objectPath: string,
  attemptId?: string,
): { reused: boolean } {
  // Check & hash existing object OUTSIDE `BEGIN IMMEDIATE` so large files NEVER hold SQLite write lock (N3)!
  let preVerifiedMeta: CasFileMeta | null = null
  const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
  if (preSt && preSt.isFile() && !preSt.isSymbolicLink()) {
    const preCur = casMetaFromStat(preSt)
    let alreadyTrusted = false
    if (casDb) {
      const rec = casDb.selectObj.get(digest) as
        | {
            verified_identity?: string | null
            verified_size?: number | null
            verified_mtime_ns?: string | null
            verified_ctime_ns?: string | null
          }
        | undefined
      alreadyTrusted =
        Boolean(rec) &&
        rec!.verified_identity === preCur.curId &&
        Number(rec!.verified_size) === preCur.curSize &&
        rec!.verified_mtime_ns === preCur.curMtime &&
        rec!.verified_ctime_ns === preCur.curCtime
    }
    if (!alreadyTrusted) {
      preVerifiedMeta = preVerifyExistingCasObject(objectPath, digest)
    }
  }
  if (!casDb) {
    const { reused } = installOrReuseCasObjectLocked(
      objectPath,
      tempPath,
      tempMeta,
      digest,
      preVerifiedMeta,
    )
    // R43 P1-10: Without a trusted SQLite record proving prior durability, ALWAYS sync the CAS
    // directory boundary before returning (covering both fresh install and disk-only reuse!).
    fsyncCasDirSync(dirname(objectPath))
    return { reused }
  }
  let tempConsumed = false
  for (let retry = 0; retry < 3; retry++) {
    const now = Date.now()
    casDb.db.exec('BEGIN IMMEDIATE')
    try {
      const existing = casDb.selectObj.get(digest) as
        | {
            verified_identity?: string | null
            verified_size?: number | null
            verified_mtime_ns?: string | null
            verified_ctime_ns?: string | null
          }
        | undefined
      const { meta, reused } = installOrReuseCasObjectLocked(
        objectPath,
        tempPath,
        tempMeta,
        digest,
        preVerifiedMeta,
        existing,
        false,
        tempConsumed,
      )
      const alreadyCommittedTrusted = reused && isTrustedCasRecord(existing, meta)
      casDb.upsertObj.run(
        digest,
        now,
        now,
        meta.curId,
        meta.curSize,
        meta.curMtime,
        meta.curCtime,
      )
      if (attemptId) casDb.insertRef.run(attemptId, digest, now)
      // R43 P1-10: Sync `objects/` + `state/` whenever installing OR reusing a disk-only object not
      // yet committed as trusted in SQLite (recovering cleanly if a prior fsync failed mid-install!).
      if (!alreadyCommittedTrusted) {
        fsyncCasDirSync(dirname(objectPath))
      }
      // Delete `cas_pending` inside COMMIT when `tempPath` was atomically renamed away (either
      // in this attempt or an earlier attempt before a concurrent replacement retry); otherwise
      // retain durable ownership until proven unlink (B2)!
      const tempRemoved = !reused || tempConsumed
      if (tempRemoved) {
        casDb.deletePending.run(tempPath)
      }
      casDb.db.exec('COMMIT')
      return { reused: !tempRemoved }
    } catch (e) {
      try {
        casDb.db.exec('ROLLBACK')
      } catch {}
      if (e instanceof CasConcurrentReplaceError && retry < 2) {
        tempConsumed = true
        const verified = preVerifyExistingCasObject(e.objectPath, e.digest)
        check(
          Boolean(verified),
          'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' +
            e.digest,
        )
        preVerifiedMeta = verified
        continue
      }
      throw e
    }
  }
  throw Error(
    'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' + digest,
  )
}

function streamBlob(path: string, save: boolean, casDb?: CasDbSession, attemptId?: string) {
  const temp = join(state, 'objects', '.pending-' + randomUUID())
  // R44 P2-17: Nonblocking open + immediate `fstatSync` regular-file check to defeat FIFO blocks!
  const src = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  let dest = -1
  let tempExpectedIdentity: string | null = null
  let pendingRegistered = false
  let pendingDeletedInCommit = false
  const sha = createHash('sha256'),
    b = Buffer.allocUnsafe(128 * 1024)
  try {
    check(fstatSync(src).isFile(), 'Unsupported special file: ' + path)
    if (save) {
      dest = openSync(temp, 'wx+', 0o600)
      const st = fstatSync(dest, { bigint: true })
      tempExpectedIdentity = `${st.dev}-${st.ino}`
      if (casDb) {
        const ts = Date.now()
        casDb.insertPending.run(temp, attemptId ?? null, tempExpectedIdentity, ts, ts)
        pendingRegistered = true
      }
    }
    for (;;) {
      const n = readSync(src, b, 0, b.length, null)
      if (!n) break
      sha.update(b.subarray(0, n))
      if (save) for (let off = 0; off < n; ) off += writeSync(dest, b, off, n - off)
    }
    const digest = sha.digest('hex')
    const object = join(state, 'objects', digest)
    if (save) {
      // P1-01: Bracketed post-fsync FD re-read verification BEFORE trusting `tempMeta`!
      const tempMeta = verifyWrittenPendingFd(dest, temp, digest)
      closeSync(dest)
      dest = -1
      const { reused } = commitCasObject(casDb, digest, temp, tempMeta, object, attemptId)
      pendingDeletedInCommit = !reused
    }
    return digest
  } finally {
    try {
      closeSync(src)
    } catch {}
    if (dest !== -1) {
      try {
        closeSync(dest)
      } catch {}
      dest = -1
    }
    if (save && !pendingDeletedInCommit) {
      // P0-02 & B2: Atomic rename-claim + inode identity check; NEVER delete a replaced path!
      const cleaned = safeUnlinkOwnedPending(
        temp,
        tempExpectedIdentity,
        pendingRegistered ? casDb : undefined,
      )
      if (pendingRegistered && casDb) {
        try {
          if (cleaned) casDb.deletePending.run(temp)
          else casDb.preservePending.run(Date.now(), temp)
        } catch {}
      }
    }
  }
}
function saveSymlinkBlob(
  casDir: string,
  linkBytes: Buffer,
  digest: string,
  casDb?: CasDbSession,
  attemptId?: string,
) {
  const temp = join(casDir, '.pending-' + randomUUID())
  const object = join(casDir, digest)
  let tempExpectedIdentity: string | null = null
  let pendingRegistered = false
  let pendingDeletedInCommit = false
  let fd = -1
  try {
    fd = openSync(temp, 'wx+', 0o600)
    const st = fstatSync(fd, { bigint: true })
    tempExpectedIdentity = `${st.dev}-${st.ino}`
    if (casDb) {
      const ts = Date.now()
      casDb.insertPending.run(temp, attemptId ?? null, tempExpectedIdentity, ts, ts)
      pendingRegistered = true
    }
    for (let off = 0; off < linkBytes.length; )
      off += writeSync(fd, linkBytes, off, linkBytes.length - off)
    const tempMeta = verifyWrittenPendingFd(fd, temp, digest)
    closeSync(fd)
    fd = -1
    const { reused } = commitCasObject(casDb, digest, temp, tempMeta, object, attemptId)
    pendingDeletedInCommit = !reused
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
      fd = -1
    }
    if (!pendingDeletedInCommit) {
      const cleaned = safeUnlinkOwnedPending(
        temp,
        tempExpectedIdentity,
        pendingRegistered ? casDb : undefined,
      )
      if (pendingRegistered && casDb) {
        try {
          if (cleaned) casDb.deletePending.run(temp)
          else casDb.preservePending.run(Date.now(), temp)
        } catch {}
      }
    }
  }
}
const CAS_BATCH_SIZE = 16
const CAS_BUFFER_MAX_FILE = 1024 * 1024
const CAS_BUFFER_MAX_BATCH = 8 * 1024 * 1024

type CasBatchPayload = { digest: string; bytes: Buffer; objectPath: string }
type CasReuseCandidate = CasBatchPayload & { preVerifiedMeta: CasFileMeta | null }
type CasWriteItem = CasBatchPayload & {
  temp: string
  fd: number
  tempExpectedIdentity: string | null
  pendingRegistered: boolean
  pendingDeletedInCommit: boolean
  tempMeta: CasFileMeta | null
}

function readBoundedRegularFile(
  path: string,
  maxBytes: number,
): { bytes: Buffer; digest: string } | null {
  // R44 P2-17: Nonblocking open + regular-file check so a substituted FIFO cannot hang checkpoint!
  const src = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  const chunks: Buffer[] = []
  const sha = createHash('sha256')
  const buf = Buffer.allocUnsafe(64 * 1024)
  let total = 0
  try {
    check(fstatSync(src).isFile(), 'Unsupported special file: ' + path)
    for (;;) {
      const n = readSync(src, buf, 0, buf.length, null)
      if (!n) break
      total += n
      if (total > maxBytes) return null
      const slice = Buffer.from(buf.subarray(0, n))
      chunks.push(slice)
      sha.update(slice)
    }
    return {
      bytes: chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, total),
      digest: sha.digest('hex'),
    }
  } finally {
    closeSync(src)
  }
}

// 3.0.1: Bounded CAS transaction batching + zero-write reuse of verified existing objects.
// Preserves 100% of Round 1-26 CAS invariants:
// - Durable `cas_pending` registration strictly precedes content writing for every new blob.
// - Every written blob retains `fsyncSync`, post-fsync FD re-read SHA-256 verification, and
//   identity checks completely outside any SQLite write lock.
// - Already-trusted existing CAS objects are re-verified via `lstat` inside `BEGIN IMMEDIATE`
//   with zero temp file writes and automatic fallback to full write+fsync if evicted concurrently.
// - Partial failure / external temp replacement preserves `cas_pending` ownership boundaries (B2).
function executeCasBatchWriteAndCommit(
  reuseCandidates: CasReuseCandidate[],
  writeQueue: CasBatchPayload[],
  casDir: string,
  casDb: CasDbSession | undefined,
  attemptId?: string,
): CasBatchPayload[] {
  const writeItems: CasWriteItem[] = writeQueue.map((entry) => ({
    ...entry,
    temp: join(casDir, '.pending-' + randomUUID()),
    fd: -1,
    tempExpectedIdentity: null,
    pendingRegistered: false,
    pendingDeletedInCommit: false,
    tempMeta: null,
  }))
  const fallbackWrites: CasBatchPayload[] = []
  try {
    if (writeItems.length > 0) {
      for (const wi of writeItems) {
        wi.fd = openSync(wi.temp, 'wx+', 0o600)
        const st = fstatSync(wi.fd, { bigint: true })
        wi.tempExpectedIdentity = `${st.dev}-${st.ino}`
      }
      if (casDb) {
        const ts = Date.now()
        casDb.db.exec('BEGIN IMMEDIATE')
        try {
          for (const wi of writeItems) {
            casDb.insertPending.run(wi.temp, attemptId ?? null, wi.tempExpectedIdentity, ts, ts)
          }
          casDb.db.exec('COMMIT')
          for (const wi of writeItems) wi.pendingRegistered = true
        } catch (e) {
          try {
            casDb.db.exec('ROLLBACK')
          } catch {}
          throw e
        }
      }
      for (const wi of writeItems) {
        for (let off = 0; off < wi.bytes.length; ) {
          off += writeSync(wi.fd, wi.bytes, off, wi.bytes.length - off)
        }
        wi.tempMeta = verifyWrittenPendingFd(wi.fd, wi.temp, wi.digest)
        closeSync(wi.fd)
        wi.fd = -1
      }
    }

    if (!casDb) {
      for (const rc of reuseCandidates) {
        const st = lstatSync(rc.objectPath, { bigint: true, throwIfNoEntry: false })
        if (
          !st ||
          !st.isFile() ||
          st.isSymbolicLink() ||
          !rc.preVerifiedMeta ||
          !casMetaMatches(casMetaFromStat(st), rc.preVerifiedMeta)
        ) {
          fallbackWrites.push({ digest: rc.digest, bytes: rc.bytes, objectPath: rc.objectPath })
        }
      }
      for (const wi of writeItems) {
        const { reused } = installOrReuseCasObjectLocked(
          wi.objectPath,
          wi.temp,
          wi.tempMeta!,
          wi.digest,
          null,
        )
        wi.pendingDeletedInCommit = !reused
      }
      // R43 P1-10: Synchronize `objects/` + `state/` on the DB-free batch path too!
      const samplePath = writeItems[0]?.objectPath ?? reuseCandidates[0]?.objectPath
      if (samplePath) fsyncCasDirSync(dirname(samplePath))
      return fallbackWrites
    }

    const preVerifiedWriteByDigest = new Map<string, CasFileMeta>()
    const consumedTempPaths = new Set<string>()
    for (let retry = 0; retry < 3; retry++) {
      fallbackWrites.length = 0
      const now = Date.now()
      casDb.db.exec('BEGIN IMMEDIATE')
      try {
        const validReuses: { rc: CasReuseCandidate; curMeta: CasFileMeta; trustedInDb: boolean }[] =
          []
        for (const rc of reuseCandidates) {
          const st = lstatSync(rc.objectPath, { bigint: true, throwIfNoEntry: false })
          const rec = casDb.selectObj.get(rc.digest) as CasObjRecord | undefined
          if (st && st.isFile() && !st.isSymbolicLink()) {
            const curMeta = casMetaFromStat(st)
            const trustedInDb = isTrustedCasRecord(rec, curMeta)
            if (
              trustedInDb ||
              (rc.preVerifiedMeta && casMetaMatches(curMeta, rc.preVerifiedMeta))
            ) {
              validReuses.push({ rc, curMeta, trustedInDb })
              continue
            }
          }
          fallbackWrites.push({ digest: rc.digest, bytes: rc.bytes, objectPath: rc.objectPath })
        }

        // Pre-validate every write item BEFORE executing any `renameSync` so precondition errors
        // roll back cleanly with zero partial filesystem mutations.
        const existingByDigest = new Map<string, CasObjRecord | undefined>()
        for (const wi of writeItems) {
          const rec = casDb.selectObj.get(wi.digest) as CasObjRecord | undefined
          existingByDigest.set(wi.digest, rec)
          const st = lstatSync(wi.objectPath, { bigint: true, throwIfNoEntry: false })
          if (st && st.isDirectory() && !st.isSymbolicLink()) {
            throw Error('CAS_REPAIR_FAILED: target CAS object path is a directory: ' + wi.digest)
          }
          const preMeta = preVerifiedWriteByDigest.get(wi.digest) ?? null
          const alreadyReusable = Boolean(
            st &&
              st.isFile() &&
              !st.isSymbolicLink() &&
              (isTrustedCasRecord(rec, casMetaFromStat(st)) ||
                (preMeta && casMetaMatches(casMetaFromStat(st), preMeta))),
          )
          if (!alreadyReusable && !consumedTempPaths.has(wi.temp)) {
            const liveTempSt = lstatSync(wi.temp, { bigint: true, throwIfNoEntry: false })
            check(
              Boolean(
                liveTempSt &&
                  liveTempSt.isFile() &&
                  !liveTempSt.isSymbolicLink() &&
                  casMetaMatches(casMetaFromStat(liveTempSt), wi.tempMeta!),
              ),
              'CAS_REPAIR_FAILED: temporary CAS object changed before install: ' + wi.digest,
            )
          }
        }

        let needsDirSync = false
        for (const { rc, curMeta, trustedInDb } of validReuses) {
          if (!trustedInDb) needsDirSync = true
          casDb.upsertObj.run(
            rc.digest,
            now,
            now,
            curMeta.curId,
            curMeta.curSize,
            curMeta.curMtime,
            curMeta.curCtime,
          )
          if (attemptId) casDb.insertRef.run(attemptId, rc.digest, now)
        }
        const deletedInTx: CasWriteItem[] = []
        for (const wi of writeItems) {
          const prevRec = existingByDigest.get(wi.digest)
          const preMeta = preVerifiedWriteByDigest.get(wi.digest) ?? null
          const { meta, reused } = installOrReuseCasObjectLocked(
            wi.objectPath,
            wi.temp,
            wi.tempMeta!,
            wi.digest,
            preMeta,
            prevRec,
            false,
            consumedTempPaths.has(wi.temp),
          )
          if (!reused) {
            consumedTempPaths.add(wi.temp)
            preVerifiedWriteByDigest.set(wi.digest, meta)
          }
          if (!reused || !isTrustedCasRecord(prevRec, meta)) needsDirSync = true
          casDb.upsertObj.run(
            wi.digest,
            now,
            now,
            meta.curId,
            meta.curSize,
            meta.curMtime,
            meta.curCtime,
          )
          if (attemptId) casDb.insertRef.run(attemptId, wi.digest, now)
          // Retain durable `cas_pending` ownership across COMMIT whenever an existing CAS object
          // was reused without consuming `wi.temp` (so `wi.temp` stays protected until unlink!).
          if (!reused || consumedTempPaths.has(wi.temp)) {
            casDb.deletePending.run(wi.temp)
            deletedInTx.push(wi)
          }
        }
        // R43 P1-10: Sync `objects/` + `state/` before COMMIT whenever ANY item was newly installed
        // OR reused from disk without a previously committed trusted SQLite record!
        if (needsDirSync) {
          const samplePath = writeItems[0]?.objectPath ?? validReuses[0]?.rc.objectPath
          if (samplePath) fsyncCasDirSync(dirname(samplePath))
        }
        casDb.db.exec('COMMIT')
        for (const wi of deletedInTx) wi.pendingDeletedInCommit = true
        return fallbackWrites
      } catch (e) {
        try {
          casDb.db.exec('ROLLBACK')
        } catch {}
        if (e instanceof CasConcurrentReplaceError && retry < 2) {
          const matchingWi = writeItems.find(
            (wi) => wi.digest === e.digest && wi.objectPath === e.objectPath,
          )
          if (matchingWi) consumedTempPaths.add(matchingWi.temp)
          const verified = preVerifyExistingCasObject(e.objectPath, e.digest)
          check(
            Boolean(verified),
            'CAS_REPAIR_FAILED: installed CAS object failed post-rename identity verification: ' +
              e.digest,
          )
          preVerifiedWriteByDigest.set(e.digest, verified!)
          continue
        }
        throw e
      }
    }
    throw Error('CAS_REPAIR_FAILED: batch CAS install exceeded concurrent replacement retries')
  } finally {
    // Pass 1: Unconditionally close EVERY open pending FD before any filesystem cleanup.
    for (const wi of writeItems) {
      if (wi.fd !== -1) {
        try {
          closeSync(wi.fd)
        } catch {}
        wi.fd = -1
      }
    }
    // Pass 2: Isolated per-item identity-checked cleanup for any unrenamed pending files.
    const pendingOps: { kind: 'delete' | 'preserve'; path: string }[] = []
    for (const wi of writeItems) {
      if (wi.pendingDeletedInCommit) continue
      let cleaned = false
      try {
        cleaned = safeUnlinkOwnedPending(
          wi.temp,
          wi.tempExpectedIdentity,
          wi.pendingRegistered ? casDb : undefined,
        )
      } catch {
        cleaned = false
      }
      if (wi.pendingRegistered && casDb) {
        pendingOps.push({ kind: cleaned ? 'delete' : 'preserve', path: wi.temp })
      }
    }
    // Pass 3: Update durable `cas_pending` rows ONLY after proven cleanup (or mark preserved).
    if (pendingOps.length > 0 && casDb) {
      try {
        const ts = Date.now()
        casDb.db.exec('BEGIN IMMEDIATE')
        try {
          for (const op of pendingOps) {
            if (op.kind === 'delete') casDb.deletePending.run(op.path)
            else casDb.preservePending.run(ts, op.path)
          }
          casDb.db.exec('COMMIT')
        } catch {
          try {
            casDb.db.exec('ROLLBACK')
          } catch {}
        }
      } catch {}
    }
  }
}

function flushCasBatch(
  byDigest: Map<string, Buffer>,
  casDir: string,
  casDb: CasDbSession | undefined,
  attemptId?: string,
) {
  if (!byDigest.size) return
  const reuseCandidates: CasReuseCandidate[] = []
  const writeQueue: CasBatchPayload[] = []
  for (const [digest, bytes] of byDigest) {
    const objectPath = join(casDir, digest)
    const preSt = lstatSync(objectPath, { bigint: true, throwIfNoEntry: false })
    if (preSt && preSt.isFile() && !preSt.isSymbolicLink()) {
      const preCur = casMetaFromStat(preSt)
      if (
        casDb &&
        isTrustedCasRecord(casDb.selectObj.get(digest) as CasObjRecord | undefined, preCur)
      ) {
        reuseCandidates.push({ digest, bytes, objectPath, preVerifiedMeta: null })
        continue
      }
      const preVerified = preVerifyExistingCasObject(objectPath, digest)
      if (preVerified) {
        reuseCandidates.push({ digest, bytes, objectPath, preVerifiedMeta: preVerified })
        continue
      }
    }
    writeQueue.push({ digest, bytes, objectPath })
  }
  const fallbackWrites = executeCasBatchWriteAndCommit(
    reuseCandidates,
    writeQueue,
    casDir,
    casDb,
    attemptId,
  )
  if (fallbackWrites.length > 0) {
    executeCasBatchWriteAndCommit([], fallbackWrites, casDir, casDb, attemptId)
  }
  byDigest.clear()
}

const options = ['--no-ext-diff', '--no-textconv', '--no-renames', '--ignore-submodules=none']
export function snapshot(w: WorkspaceLease, save = true, physicalPath = w.path, attemptId?: string) {
  if (w.kind === 'copy') return copySnapshot(w, physicalPath)
  // R44 P1-09: Reject special Git index flags (`assume-unchanged` / `skip-worktree`) during BOTH
  // verification snapshots and final writer checkpoints so hidden changes cannot slip through!
  const idxFlags = hasSpecialGitIndexFlags(physicalPath)
  check(
    idxFlags.ok,
    idxFlags.ok
      ? ''
      : 'GIT_SPECIAL_INDEX_FLAG: worktree has special index flag (' +
          idxFlags.flag +
          ') on ' +
          idxFlags.path,
  )
  // Use both index and working changes. A staged edit can be undone in the working file.
  // Always hash with the logical immutable lease `w` so quarantined worktree re-verification
  // produces the exact checkpoint digest (P0-02, P1-01).
  // P0-03 & P0-01: Strict raw-Buffer UTF-8 decoding + genuine `--exclude-standard` ignore policy
  // + uninitialized non-empty submodule gitlink guard!
  const { gitlinks } = parseStageTrackedAndGitlinks(gitRaw(physicalPath, 'ls-files', '--stage', '-z'))
  const stagedBuf = gitRaw(
    physicalPath,
    'diff',
    '--cached',
    ...options,
    '--raw',
    '--no-abbrev',
    '-z',
    'HEAD',
  )
  decodeStrictUtf8Records(stagedBuf)
  const staged = stagedBuf.toString('utf8')
  const names = [
    ...new Set([
      ...decodeStrictUtf8Records(gitRaw(physicalPath, 'diff', ...options, '--name-only', '-z', 'HEAD')),
      ...decodeStrictUtf8Records(
        gitRaw(physicalPath, 'diff', '--cached', ...options, '--name-only', '-z', 'HEAD'),
      ),
      ...decodeStrictUtf8Records(
        gitRaw(physicalPath, 'ls-files', '--others', '--exclude-standard', '-z'),
      ),
    ]),
  ].sort()
  const cas = save ? privateDir(join(state, 'objects')) : ''
  const casDb = save ? openCasDbSession() : undefined
  const ancCache = new Map<string, AncestorKind>()
  try {
    // P0-01: Reject any uninitialized submodule gitlink (`160000`) directory containing real files/subdirs!
    for (const gl of gitlinks) {
      const anc = checkWorktreeAncestorBoundarySync(physicalPath, gl, ancCache)
      if (!anc.ok) continue
      const glFull = resolve(physicalPath, gl)
      check(glFull.startsWith(physicalPath + sep), 'Path outside worktree')
      let glSt
      try {
        glSt = lstatSync(glFull, { throwIfNoEntry: false })
      } catch (e: any) {
        if (e?.code === 'ENOTDIR') glSt = undefined
        else throw e
      }
      if (glSt && glSt.isDirectory() && !glSt.isSymbolicLink()) {
        if (!lstatSync(join(glFull, '.git'), { throwIfNoEntry: false })) {
          const glEntries = readdirSync(glFull, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            throw Error(
              'UNSUPPORTED_SUBMODULE_CHANGE: uninitialized submodule gitlink "' +
                gl +
                '" contains files or subdirectories',
            )
          }
        }
      }
    }
    const batch = new Map<string, Buffer>()
    let batchBytes = 0
    const flushIfNeeded = (incomingBytes = 0, force = false) => {
      if (
        batch.size > 0 &&
        (force ||
          batch.size >= CAS_BATCH_SIZE ||
          batchBytes + incomingBytes > CAS_BUFFER_MAX_BATCH)
      ) {
        flushCasBatch(batch, cas, casDb, attemptId)
        batchBytes = 0
      }
    }
    const files = names.map((path) => {
      const file = resolve(physicalPath, path)
      check(file.startsWith(physicalPath + sep), 'Path outside worktree')
      // P1-04: Top-down ancestor boundary check BEFORE touching child path!
      const anc = checkWorktreeAncestorBoundarySync(physicalPath, path, ancCache)
      if (!anc.ok) return { path, deleted: true }
      let st
      try {
        st = lstatSync(file, { throwIfNoEntry: false })
      } catch (e: any) {
        if (e?.code === 'ENOTDIR') return { path, deleted: true }
        throw e
      }
      if (!st) return { path, deleted: true }
      if (st.isSymbolicLink()) {
        const link = readlinkSync(file, { encoding: 'buffer' }),
          digest = hash(link)
        if (save) {
          if (link.length > CAS_BUFFER_MAX_FILE) {
            flushIfNeeded(0, true)
            saveSymlinkBlob(cas, link, digest, casDb, attemptId)
          } else {
            flushIfNeeded(link.length)
            if (!batch.has(digest)) {
              batch.set(digest, link)
              batchBytes += link.length
            }
          }
        }
        return { path, mode: st.mode, digest }
      }
      if (st.isDirectory()) return { path, mode: st.mode, directory: true }
      check(st.isFile(), 'Unsupported special file: ' + path)
      if (!save) return { path, mode: st.mode, digest: streamBlob(file, false) }
      if (st.size <= CAS_BUFFER_MAX_FILE) {
        const loaded = readBoundedRegularFile(file, CAS_BUFFER_MAX_FILE)
        if (loaded) {
          flushIfNeeded(loaded.bytes.length)
          if (!batch.has(loaded.digest)) {
            batch.set(loaded.digest, loaded.bytes)
            batchBytes += loaded.bytes.length
          }
          return { path, mode: st.mode, digest: loaded.digest }
        }
      }
      flushIfNeeded(0, true)
      return { path, mode: st.mode, digest: streamBlob(file, true, casDb, attemptId) }
    })
    flushIfNeeded(0, true)
    return { files, staged, digest: hash(stable([w, staged, files])) }
  } finally {
    try {
      casDb?.db.close()
    } catch {}
  }
}
function lowerBoundPath(sorted: string[], prefix: string): number {
  let lo = 0
  let hi = sorted.length
  while (lo < hi) {
    const mid = (lo + hi) >>> 1
    if (sorted[mid] < prefix) lo = mid + 1
    else hi = mid
  }
  return lo
}
function forEachPathWithPrefix(sorted: string[], prefix: string, fn: (item: string) => void) {
  for (let i = lowerBoundPath(sorted, prefix); i < sorted.length && sorted[i].startsWith(prefix); i++) {
    fn(sorted[i])
  }
}
function hasPathWithPrefix(sorted: string[], prefix: string): boolean {
  const i = lowerBoundPath(sorted, prefix)
  return i < sorted.length && sorted[i].startsWith(prefix)
}
// P0-01: Materialize an isolated, frozen Git verification directory directly from `HEAD` + verified
// `liveFiles` so `verifyResult()` NEVER mounts the mutable live Git worktree (eliminates ABA!).
export type FrozenGitVerifyContext = {
  shared: string
  commonIdentity: string
  headOid: string
  headTreeOid: string
  vidxPath: string
  preFiles: Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>
  preFilesSorted?: string[]
  policy: {
    candidateTracked: Set<string>
    baselineTracked: Set<string>
    deletedPaths: Set<string>
  }
}
function collectFrozenVerifyEntries(
  root: string,
  relPrefix: string,
  out: Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>,
) {
  for (const name of readDirStrictUtf8Sync(relPrefix ? join(root, relPrefix) : root)) {
    if (!relPrefix && name === '.git') continue
    const rel = relPrefix ? relPrefix + '/' + name : name
    const full = join(root, rel)
    const st = lstatSync(full)
    if (st.isSymbolicLink()) {
      const link = readlinkSync(full, { encoding: 'buffer' })
      out.set(rel, { type: 'symlink', mode: st.mode & 0o777, digest: hash(link) })
    } else if (st.isDirectory()) {
      collectFrozenVerifyEntries(root, rel, out)
    } else if (st.isFile()) {
      const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
      const sha = createHash('sha256')
      const buf = Buffer.allocUnsafe(64 * 1024)
      try {
        for (;;) {
          const n = readSync(fd, buf, 0, buf.length, null)
          if (!n) break
          sha.update(buf.subarray(0, n))
        }
      } finally {
        closeSync(fd)
      }
      out.set(rel, { type: 'file', mode: st.mode & 0o777, digest: sha.digest('hex') })
    }
  }
}
function execGitNormalized(
  args: string[],
  env: NodeJS.ProcessEnv,
  timeout = 60000,
): string {
  try {
    return execFileSync('git', args, {
      encoding: 'utf8',
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      timeout,
    })
  } catch (e: any) {
    if (isTransientGitSubprocessError(e)) {
      if (isTransientFsError(e)) throw e
      throw new OperationalFsError(
        'Transient Git subprocess error (' +
          args.slice(0, 4).join(' ') +
          '): ' +
          (e?.message ?? String(e)),
        e?.code ?? 'EIO',
      )
    }
    throw e
  }
}

export function materializeFrozenGitVerifyDir(
  w: Extract<WorkspaceLease, { kind: 'git' }>,
  liveFiles: any[],
  vdir: string,
  vidxDir: string,
  onCreated?: (ids: { vdirIdentity?: string; vidxDirIdentity?: string }) => void,
): FrozenGitVerifyContext {
  mkdirSync(vdir, { recursive: false, mode: 0o700 })
  onCreated?.({ vdirIdentity: identity(vdir) })
  mkdirSync(vidxDir, { recursive: false, mode: 0o700 })
  onCreated?.({ vidxDirIdentity: identity(vidxDir) })
  const ancCache = new Map<string, AncestorKind>()
  const shared = common(w.path)
  const commonIdentity = identity(shared)
  // R59 P1-02: Materialize strictly from the immutable lease base `w.base` (verifying live HEAD
  // equals `w.base` and deriving `headTreeOid` from that exact commit OID, NEVER mutable `HEAD`)!
  const headOid = w.base
  check(
    git(w.path, 'rev-parse', '--verify', 'HEAD').trim() === headOid,
    'Writer HEAD diverged from lease base during verification materialization',
  )
  const headTreeOid = git(w.path, 'rev-parse', '--verify', headOid + '^{tree}').trim()
  const vidxPath = join(vidxDir, 'index')
  const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: vidxPath }
  // R59 P1-01: Normalize transient Git subprocess I/O errors into `OperationalFsError`!
  execGitNormalized(
    [
      '--git-dir=' + shared,
      '-c',
      'core.hooksPath=/dev/null',
      '-c',
      'core.fsmonitor=false',
      'read-tree',
      headOid,
    ],
    vIdxEnv,
  )
  const baselineTracked = new Set(
    decodeStrictUtf8Records(gitRaw(w.path, 'ls-tree', '-r', '-z', '--name-only', headOid)),
  )
  if (baselineTracked.size > 0) {
    execGitNormalized(
      [
        '--git-dir=' + shared,
        '--work-tree=' + vdir,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'checkout-index',
        '-a',
        '-f',
      ],
      vIdxEnv,
    )
  }
  const candidateTracked = new Set(baselineTracked)
  const deletedPaths = new Set<string>()
  const deletedEntries = liveFiles.filter((f) => f.deleted)
  const dirEntries = liveFiles.filter((f) => !f.deleted && f.directory)
  const fileEntries = liveFiles.filter((f) => !f.deleted && !f.directory)
  // 3.0.1: Pre-sort the union of baseline + incoming candidate paths once so D/F child cleanup
  // runs in O(log N + K) per edited file instead of scanning `[...candidateTracked]` every time.
  const allCandidatePathsSorted = [
    ...new Set([...baselineTracked, ...fileEntries.map((f) => f.path)]),
  ].sort()

  for (const f of deletedEntries) {
    const target = resolve(vdir, f.path)
    check(target.startsWith(vdir + sep), 'Path outside frozen verify dir')
    rmSync(target, { recursive: true, force: true })
    candidateTracked.delete(f.path)
    deletedPaths.add(f.path)
  }
  for (const f of dirEntries) {
    const p = resolve(vdir, f.path)
    check(p.startsWith(vdir + sep), 'Path outside frozen verify dir')
    const st = lstatSync(p, { throwIfNoEntry: false })
    if (st && !st.isDirectory()) rmSync(p, { force: true })
    candidateTracked.delete(f.path)
    if (baselineTracked.has(f.path)) deletedPaths.add(f.path)
  }
  for (const f of fileEntries) {
    const dst = resolve(vdir, f.path)
    check(dst.startsWith(vdir + sep), 'Path outside frozen verify dir')
    const anc = checkWorktreeAncestorBoundarySync(w.path, f.path, ancCache)
    check(anc.ok, 'Workspace ancestor changed during frozen Git verification materialization: ' + f.path)
    // Clear D/F conflicts along ancestors and at target
    let slash = f.path.indexOf('/')
    while (slash !== -1) {
      const parentRel = f.path.slice(0, slash)
      const parentFull = join(vdir, parentRel)
      const pst = lstatSync(parentFull, { throwIfNoEntry: false })
      if (pst && !pst.isDirectory()) {
        rmSync(parentFull, { force: true })
        candidateTracked.delete(parentRel)
        if (baselineTracked.has(parentRel)) deletedPaths.add(parentRel)
      }
      slash = f.path.indexOf('/', slash + 1)
    }
    const existingSt = lstatSync(dst, { throwIfNoEntry: false })
    if (existingSt) rmSync(dst, { recursive: true, force: true })
    forEachPathWithPrefix(allCandidatePathsSorted, f.path + '/', (p) => {
      if (candidateTracked.delete(p) && baselineTracked.has(p)) {
        deletedPaths.add(p)
      }
    })
    mkdirSync(dirname(dst), { recursive: true, mode: 0o700 })
    const src = resolve(w.path, f.path)
    check(src.startsWith(w.path + sep), 'Source path outside worktree')
    const ftype = f.mode & 0o170000
    if (ftype === 0o120000) {
      const linkBytes = readlinkSync(src, { encoding: 'buffer' })
      check(
        hash(linkBytes) === f.digest,
        'Workspace changed during frozen Git verification materialization: ' + f.path,
      )
      symlinkSync(linkBytes, dst)
    } else if (ftype === 0o100000) {
      // R43 P1-09 & R44 P2-19: Stream chunks directly from nonblocking `src` fd to `dst` fd using
      // a single 64 KiB buffer (constant memory instead of 2x full-file `Buffer.concat`) while
      // computing SHA-256 on the fly and verifying against `f.digest`!
      const fd = openSync(src, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
      let dstFd = -1
      const sha = createHash('sha256')
      try {
        const srcSt = fstatSync(fd)
        check(
          srcSt.isFile(),
          'Non-regular file substituted during frozen Git verification materialization: ' + f.path,
        )
        dstFd = openSync(
          dst,
          constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW,
          0o600,
        )
        const buf = Buffer.allocUnsafe(64 * 1024)
        for (;;) {
          const n = readSync(fd, buf, 0, buf.length, null)
          if (!n) break
          sha.update(buf.subarray(0, n))
          for (let off = 0; off < n; ) off += writeSync(dstFd, buf, off, n - off)
        }
        fchmodSync(dstFd, f.mode & 0o777)
      } finally {
        if (dstFd !== -1) closeSync(dstFd)
        closeSync(fd)
      }
      check(
        sha.digest('hex') === f.digest,
        'Workspace changed during frozen Git verification materialization: ' + f.path,
      )
    }
    candidateTracked.add(f.path)
    deletedPaths.delete(f.path)
  }

  const preFiles = new Map<string, { type: 'file' | 'symlink'; mode: number; digest: string }>()
  collectFrozenVerifyEntries(vdir, '', preFiles)
  const preFilesSorted = [...preFiles.keys()].sort()
  // Create 0-byte `.git` placeholder so bwrap binds frozen read-only `verifyFrozenGit` cleanly!
  writeFileSync(join(vdir, '.git'), '', { mode: 0o600 })
  return {
    shared,
    commonIdentity,
    headOid,
    headTreeOid,
    vidxPath,
    preFiles,
    preFilesSorted,
    policy: { candidateTracked, baselineTracked, deletedPaths },
  }
}
export function verifyFrozenGitVerifyDir(vdir: string, ctx: FrozenGitVerifyContext): boolean {
  try {
    // 1. Every materialized source file/symlink MUST still exist with identical type, mode, and SHA-256!
    for (const [rel, exp] of ctx.preFiles) {
      const full = join(vdir, rel)
      const st = lstatSync(full, { throwIfNoEntry: false })
      if (!st) return false
      if (exp.type === 'symlink') {
        if (!st.isSymbolicLink()) return false
        if ((st.mode & 0o777) !== exp.mode) return false
        if (hash(readlinkSync(full, { encoding: 'buffer' })) !== exp.digest) return false
      } else {
        if (!st.isFile() || st.isSymbolicLink()) return false
        if ((st.mode & 0o777) !== exp.mode) return false
        const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW)
        const sha = createHash('sha256')
        const buf = Buffer.allocUnsafe(64 * 1024)
        try {
          for (;;) {
            const n = readSync(fd, buf, 0, buf.length, null)
            if (!n) break
            sha.update(buf.subarray(0, n))
          }
        } finally {
          closeSync(fd)
        }
        if (sha.digest('hex') !== exp.digest) return false
      }
    }
    // 2. Deleted tracked paths MUST NOT be recreated by the verifier (except:
    //    (a) when an ancestor was legitimately replaced by a verified file or symlink in `ctx.preFiles`,
    //        e.g., replacing directory `old/` with symlink `old -> new`, or
    //    (b) as a non-symlink directory that is a strict ancestor of at least one materialized file
    //        in `ctx.preFiles`, e.g., replacing tracked file `foo` with directory `foo/bar`).
    const delAncCache = new Map<string, AncestorKind>()
    let sortedPreFiles = ctx.preFilesSorted
    for (const rel of ctx.policy.deletedPaths) {
      const anc = checkWorktreeAncestorBoundarySync(vdir, rel, delAncCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') continue
        if ((anc.kind === 'file' || anc.kind === 'symlink') && ctx.preFiles.has(anc.displacedBy)) {
          continue
        }
        return false
      }
      const full = join(vdir, rel)
      let st
      try {
        st = lstatSync(full)
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') st = undefined
        else return false
      }
      if (!st) continue
      if (st.isDirectory() && !st.isSymbolicLink()) {
        sortedPreFiles ??= [...ctx.preFiles.keys()].sort()
        if (hasPathWithPrefix(sortedPreFiles, rel + '/')) continue
      }
      return false
    }
    // 3. Zero new non-ignored files may have been created inside `vdir`!
    const vIdxEnv = { ...gitEnv(), GIT_INDEX_FILE: ctx.vidxPath }
    const othersRaw = execFileSync(
      'git',
      [
        '--git-dir=' + ctx.shared,
        '--work-tree=' + vdir,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'ls-files',
        '--others',
        '--exclude-standard',
        '-z',
      ],
      { env: vIdxEnv, stdio: ['ignore', 'pipe', 'pipe'], timeout: 30000 },
    )
    for (const rel of decodeStrictUtf8Records(othersRaw)) {
      if (!ctx.preFiles.has(rel)) return false
    }
    return true
  } catch {
    return false
  }
}
function patchFile(w: WorkspaceLease, target: string, index: boolean) {
  // R50 P1-10: Write git diff to a fresh exclusive `wx` temp file and atomically rename over
  // `target` (never opening an existing FIFO at `diff`/`staged` in blocking write mode!).
  const tmp = target + '.' + randomUUID()
  let fd = -1
  let renamed = false
  try {
    fd = openSync(
      tmp,
      constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW,
      0o600,
    )
    execFileSync(
      'git',
      [
        '-C',
        w.path,
        '-c',
        'core.hooksPath=/dev/null',
        '-c',
        'core.fsmonitor=false',
        'diff',
        ...options,
        '--binary',
        '--full-index',
        ...(index ? ['--cached'] : []),
        'HEAD',
      ],
      {
        env: gitEnv(),
        stdio: ['ignore', fd, 'pipe'],
        timeout: 120000,
      },
    )
    fsyncSync(fd)
    closeSync(fd)
    fd = -1
    renameSync(tmp, target)
    renamed = true
    const parentFd = openSync(dirname(target), constants.O_RDONLY | constants.O_NOFOLLOW)
    try {
      fsyncSync(parentFd)
    } finally {
      closeSync(parentFd)
    }
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
    }
    if (!renamed) {
      try {
        unlinkSync(tmp)
      } catch {}
    }
  }
}
export type GcInventoryResult =
  | { state: 'ready'; digest: string }
  | { state: 'unknown'; reason: string }

const GC_UNTRACKED_MAX_FILES = 10000
const GC_UNTRACKED_MAX_TOTAL_BYTES = 32 * 1024 * 1024
const GC_UNTRACKED_MAX_SINGLE_FILE = 4 * 1024 * 1024
// P2-02: Separate generous streaming bounds for tracked repository files so repos with
// normal large tracked assets (e.g. >4 MiB fixtures/bundles) remain cleanly GC-eligible.
const GC_TRACKED_MAX_FILES = 100000
const GC_TRACKED_MAX_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
const GC_TRACKED_MAX_SINGLE_FILE = 256 * 1024 * 1024

// P0-03: Detect `assume-unchanged` ('h'), `skip-worktree` ('S'/'s'), or any non-standard index
// bit (plus non-UTF-8 paths!) via raw-Buffer `git ls-files -v -z`.
export function hasSpecialGitIndexFlags(
  wtPath: string,
): { ok: true } | { ok: false; flag: string; path: string } {
  const entries = decodeStrictUtf8Records(gitRaw(wtPath, 'ls-files', '-v', '-z'))
  for (const entry of entries) {
    const flag = entry[0]
    if (flag !== 'H') {
      return { ok: false, flag: flag ?? '?', path: entry.slice(2) }
    }
  }
  return { ok: true }
}

export async function hasSpecialGitIndexFlagsAsync(
  wtPath: string,
): Promise<{ ok: true } | { ok: false; flag: string; path: string }> {
  const buf = await gitAsyncRaw(wtPath, 'ls-files', '-v', '-z')
  let start = 0
  let records = 0
  let bytesSinceYield = 0
  while (start < buf.length) {
    const nul = buf.indexOf(0, start)
    const end = nul === -1 ? buf.length : nul
    if (end > start) {
      const rec = buf.subarray(start, end)
      const entry = decodeStrictUtf8Path(rec)
      const flag = entry[0]
      if (flag !== 'H') {
        return { ok: false, flag: flag ?? '?', path: entry.slice(2) }
      }
      bytesSinceYield += rec.length
      if (++records >= 128 || bytesSinceYield >= 128 * 1024) {
        records = 0
        bytesSinceYield = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
    start = nul === -1 ? buf.length : nul + 1
  }
  return { ok: true }
}

// Bounded, streaming physical content + raw metadata inventory of ALL files in a Git worktree
// (BOTH tracked `git ls-files -z` AND untracked/ignored `git ls-files --others -z`) for GC safety!
// - Strict raw-Buffer UTF-8 decoding (P0-03): any non-UTF-8 filename returns `state: 'unknown'`.
// - Top-down ancestor symlink/file boundary check BEFORE any child `lstat`/`open` (P1-04 & P2-01):
//   NEVER traverses an intermediate symlink to an external directory!
// - Defeats Git normalization (`ident`, `core.filemode=false`, `text eol=lf`/`autocrlf`) and
//   `assume-unchanged`/`skip-worktree`.
export function computeGitGcInventory(
  wtPath: string,
  opts?: { throwTransient?: boolean },
): GcInventoryResult {
  try {
    const idxCheck = hasSpecialGitIndexFlags(wtPath)
    if (!idxCheck.ok) {
      return {
        state: 'unknown',
        reason:
          'Worktree contains assume-unchanged/skip-worktree index entry (' +
          idxCheck.flag +
          '): ' +
          idxCheck.path,
      }
    }
    const { tracked, gitlinks } = parseStageTrackedAndGitlinks(
      gitRaw(wtPath, 'ls-files', '--stage', '-z'),
    )
    const others = decodeStrictUtf8Records(gitRaw(wtPath, 'ls-files', '--others', '-z'))
    if (tracked.length > GC_TRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Tracked file count exceeds auto-GC inventory bound' }
    }
    if (others.length > GC_UNTRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Untracked file count exceeds auto-GC inventory bound' }
    }
    const otherSet = new Set(others)
    const names = [...new Set([...tracked, ...others])].sort()
    const nameSet = new Set(names)
    const ancCache = new Map<string, AncestorKind>()
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let trackedBytes = 0n
    let untrackedBytes = 0n
    for (const rel of names) {
      const full = resolve(wtPath, rel)
      if (!full.startsWith(wtPath + sep)) return { state: 'unknown', reason: 'Path outside worktree' }
      const isUntracked = otherSet.has(rel)
      const cls = isUntracked ? 'U' : 'T'
      // P1-04 & P2-01: Top-down ancestor check FIRST — NEVER follow a symlinked directory outside `wtPath`!
      const anc = checkWorktreeAncestorBoundarySync(wtPath, rel, ancCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') {
          sha.update(`${cls}M\0${rel}\0`)
          continue
        }
        if ((anc.kind === 'file' || anc.kind === 'symlink') && nameSet.has(anc.displacedBy)) {
          sha.update(`${cls}X\0${rel}\0${anc.displacedBy}\0`)
          continue
        }
        return {
          state: 'unknown',
          reason: 'Worktree ancestor replaced by untracked or special entry: ' + anc.displacedBy,
        }
      }
      const st = lstatSync(full, { bigint: true, throwIfNoEntry: false })
      if (!st) {
        sha.update(`${cls}M\0${rel}\0`)
        continue
      }
      if (st.isSymbolicLink()) {
        sha.update(`${cls}L\0${rel}\0`)
        sha.update(readlinkSync(full, { encoding: 'buffer' }))
        sha.update('\0')
      } else if (st.isDirectory()) {
        if (gitlinks.has(rel)) {
          // P0-01: Submodule gitlink (`160000`) is ONLY safe for auto-GC if physically EMPTY!
          const glEntries = readdirSync(full, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            return {
              state: 'unknown',
              reason: 'Worktree contains non-empty submodule gitlink directory: ' + rel,
            }
          }
          sha.update(`TGL_EMPTY\0${rel}\0${st.mode}\0`)
        } else {
          if (isUntracked || existsSync(join(full, '.git'))) {
            return {
              state: 'unknown',
              reason: 'Worktree contains nested Git repository or unexpanded directory: ' + rel,
            }
          }
          sha.update(`${cls}D\0${rel}\0${st.mode}\0`)
        }
      } else if (st.isFile()) {
        if (isUntracked) {
          if (st.size > BigInt(GC_UNTRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Untracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          untrackedBytes += st.size
          if (untrackedBytes > BigInt(GC_UNTRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Untracked bytes exceed auto-GC inventory bound' }
          }
        } else {
          if (st.size > BigInt(GC_TRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Tracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          trackedBytes += st.size
          if (trackedBytes > BigInt(GC_TRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Tracked bytes exceed auto-GC inventory bound' }
          }
        }
        sha.update(
          `${cls}F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
        )
        const maxSingle = BigInt(isUntracked ? GC_UNTRACKED_MAX_SINGLE_FILE : GC_TRACKED_MAX_SINGLE_FILE)
        // R44 P2-17 & P2-18, R45 P1-10: Nonblocking open + complete pre/post fd identity & mtime/
        // ctime validation + per-iteration byte cap so substituted FIFOs, growing files, OR
        // same-size in-place concurrent modifications are immediately caught!
        const fd = openSync(full, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
        try {
          const fst = fstatSync(fd, { bigint: true })
          if (
            !fst.isFile() ||
            fst.dev !== st.dev ||
            fst.ino !== st.ino ||
            fst.size !== st.size ||
            fst.ctimeNs !== st.ctimeNs ||
            fst.mtimeNs !== st.mtimeNs
          ) {
            return { state: 'unknown', reason: 'File changed or replaced during inventory: ' + rel }
          }
          let readTotal = 0n
          for (;;) {
            const remaining = st.size - readTotal
            const toRead = remaining >= BigInt(buf.length) ? buf.length : Number(remaining) + 1
            const n = readSync(fd, buf, 0, Math.min(buf.length, Math.max(1, toRead)), null)
            if (!n) break
            readTotal += BigInt(n)
            if (readTotal > st.size || readTotal > maxSingle) {
              return { state: 'unknown', reason: 'File grew during inventory: ' + rel }
            }
            sha.update(buf.subarray(0, n))
          }
          const postSt = fstatSync(fd, { bigint: true })
          if (
            readTotal !== st.size ||
            postSt.dev !== st.dev ||
            postSt.ino !== st.ino ||
            postSt.size !== st.size ||
            postSt.ctimeNs !== st.ctimeNs ||
            postSt.mtimeNs !== st.mtimeNs
          ) {
            return { state: 'unknown', reason: 'File changed during inventory: ' + rel }
          }
        } finally {
          closeSync(fd)
        }
        sha.update('\0')
      } else {
        return { state: 'unknown', reason: 'Special file in worktree: ' + rel }
      }
    }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    if (opts?.throwTransient && isTransientGitSubprocessError(e)) {
      if (isTransientFsError(e)) throw e
      throw new OperationalFsError(
        'Transient Git inventory subprocess error: ' + (e instanceof Error ? e.message : String(e)),
        'EIO',
      )
    }
    return { state: 'unknown', reason: 'GC inventory unavailable: ' + String(e) }
  }
}

// P2-02: Non-blocking, event-loop-yielding async physical inventory for `runGcAsync()`!
// Produces the EXACT byte-for-byte identical digest as `computeGitGcInventory()`, yielding to the
// event loop every 16 files and every 256 KiB so large 2,000–100,000 file repos never stall scheduling!
export async function computeGitGcInventoryAsync(wtPath: string): Promise<GcInventoryResult> {
  try {
    const idxCheck = await hasSpecialGitIndexFlagsAsync(wtPath)
    if (!idxCheck.ok) {
      return {
        state: 'unknown',
        reason:
          'Worktree contains assume-unchanged/skip-worktree index entry (' +
          idxCheck.flag +
          '): ' +
          idxCheck.path,
      }
    }
    const [stageBuf, othersBuf] = await Promise.all([
      gitAsyncRaw(wtPath, 'ls-files', '--stage', '-z'),
      gitAsyncRaw(wtPath, 'ls-files', '--others', '-z'),
    ])
    const { tracked, gitlinks } = await parseStageTrackedAndGitlinksAsync(stageBuf)
    const others = await decodeStrictUtf8RecordsAsync(othersBuf)
    if (tracked.length > GC_TRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Tracked file count exceeds auto-GC inventory bound' }
    }
    if (others.length > GC_UNTRACKED_MAX_FILES) {
      return { state: 'unknown', reason: 'Untracked file count exceeds auto-GC inventory bound' }
    }
    const otherSet = new Set(others)
    const names = await dedupeAndSortStringsAsync([tracked, others])
    const nameSet = new Set<string>()
    for (let i = 0; i < names.length; i++) {
      nameSet.add(names[i])
      if ((i & 511) === 511) await new Promise<void>((r) => setImmediate(r))
    }
    const ancCache = new Map<string, AncestorKind>()
    const sha = createHash('sha256')
    const buf = Buffer.allocUnsafe(64 * 1024)
    let trackedBytes = 0n
    let untrackedBytes = 0n
    for (let i = 0; i < names.length; i++) {
      if (i > 0 && i % 16 === 0) await new Promise<void>((r) => setImmediate(r))
      const rel = names[i]
      const full = resolve(wtPath, rel)
      if (!full.startsWith(wtPath + sep)) return { state: 'unknown', reason: 'Path outside worktree' }
      const isUntracked = otherSet.has(rel)
      const cls = isUntracked ? 'U' : 'T'
      const anc = await checkWorktreeAncestorBoundaryAsync(wtPath, rel, ancCache)
      if (!anc.ok) {
        if (anc.kind === 'missing') {
          sha.update(`${cls}M\0${rel}\0`)
          continue
        }
        if ((anc.kind === 'file' || anc.kind === 'symlink') && nameSet.has(anc.displacedBy)) {
          sha.update(`${cls}X\0${rel}\0${anc.displacedBy}\0`)
          continue
        }
        return {
          state: 'unknown',
          reason: 'Worktree ancestor replaced by untracked or special entry: ' + anc.displacedBy,
        }
      }
      let st
      try {
        st = await lstat(full, { bigint: true })
      } catch (e: any) {
        if (e?.code === 'ENOENT') st = undefined
        else throw e
      }
      if (!st) {
        sha.update(`${cls}M\0${rel}\0`)
        continue
      }
      if (st.isSymbolicLink()) {
        sha.update(`${cls}L\0${rel}\0`)
        sha.update(await readlinkAsync(full, { encoding: 'buffer' }))
        sha.update('\0')
      } else if (st.isDirectory()) {
        if (gitlinks.has(rel)) {
          // P0-01: Submodule gitlink (`160000`) is ONLY safe for auto-GC if physically EMPTY!
          const glEntries = await readdir(full, { encoding: 'buffer' })
          if (glEntries.length > 0) {
            return {
              state: 'unknown',
              reason: 'Worktree contains non-empty submodule gitlink directory: ' + rel,
            }
          }
          sha.update(`TGL_EMPTY\0${rel}\0${st.mode}\0`)
        } else {
          if (isUntracked || existsSync(join(full, '.git'))) {
            return {
              state: 'unknown',
              reason: 'Worktree contains nested Git repository or unexpanded directory: ' + rel,
            }
          }
          sha.update(`${cls}D\0${rel}\0${st.mode}\0`)
        }
      } else if (st.isFile()) {
        if (isUntracked) {
          if (st.size > BigInt(GC_UNTRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Untracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          untrackedBytes += st.size
          if (untrackedBytes > BigInt(GC_UNTRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Untracked bytes exceed auto-GC inventory bound' }
          }
        } else {
          if (st.size > BigInt(GC_TRACKED_MAX_SINGLE_FILE)) {
            return {
              state: 'unknown',
              reason: 'Tracked file exceeds auto-GC hash size bound: ' + rel,
            }
          }
          trackedBytes += st.size
          if (trackedBytes > BigInt(GC_TRACKED_MAX_TOTAL_BYTES)) {
            return { state: 'unknown', reason: 'Tracked bytes exceed auto-GC inventory bound' }
          }
        }
        sha.update(
          `${cls}F\0${rel}\0${st.mode}\0${st.size}\0${st.dev}-${st.ino}\0${st.ctimeNs}\0${st.mtimeNs}\0`,
        )
        const maxSingle = BigInt(isUntracked ? GC_UNTRACKED_MAX_SINGLE_FILE : GC_TRACKED_MAX_SINGLE_FILE)
        // R44 P2-17 & P2-18, R45 P1-10: Nonblocking open + complete pre/post fd identity & mtime/
        // ctime validation + per-iteration byte cap!
        const fh = await openAsync(
          full,
          constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
        )
        try {
          const fst = await fh.stat({ bigint: true })
          if (
            !fst.isFile() ||
            fst.dev !== st.dev ||
            fst.ino !== st.ino ||
            fst.size !== st.size ||
            fst.ctimeNs !== st.ctimeNs ||
            fst.mtimeNs !== st.mtimeNs
          ) {
            return { state: 'unknown', reason: 'File changed or replaced during inventory: ' + rel }
          }
          let readTotal = 0n
          let chunks = 0
          for (;;) {
            const remaining = st.size - readTotal
            const toRead = remaining >= BigInt(buf.length) ? buf.length : Number(remaining) + 1
            const { bytesRead } = await fh.read(
              buf,
              0,
              Math.min(buf.length, Math.max(1, toRead)),
              null,
            )
            if (!bytesRead) break
            readTotal += BigInt(bytesRead)
            if (readTotal > st.size || readTotal > maxSingle) {
              return { state: 'unknown', reason: 'File grew during inventory: ' + rel }
            }
            sha.update(buf.subarray(0, bytesRead))
            if (++chunks % 4 === 0) await new Promise<void>((r) => setImmediate(r))
          }
          const postSt = await fh.stat({ bigint: true })
          if (
            readTotal !== st.size ||
            postSt.dev !== st.dev ||
            postSt.ino !== st.ino ||
            postSt.size !== st.size ||
            postSt.ctimeNs !== st.ctimeNs ||
            postSt.mtimeNs !== st.mtimeNs
          ) {
            return { state: 'unknown', reason: 'File changed during inventory: ' + rel }
          }
        } finally {
          await fh.close()
        }
        sha.update('\0')
      } else {
        return { state: 'unknown', reason: 'Special file in worktree: ' + rel }
      }
    }
    return { state: 'ready', digest: sha.digest('hex') }
  } catch (e) {
    return { state: 'unknown', reason: 'GC inventory unavailable: ' + String(e) }
  }
}
export type ExistingCheckpointInspection =
  | { state: 'absent' }
  | { state: 'valid'; digest: string; paths: string[] }
  | { state: 'corrupt'; reason: string }

// R50 P1-05, P1-06, P1-07, P2-11 & P2-12: Off-thread nonblocking inspection of existing durable
// writer checkpoint artifacts (`checkpoint` + `changes`) BEFORE deciding whether to run
// `checkpoint(job)`. Rejects partial (`changes` without `checkpoint` or vice versa), non-regular,
// mismatched, or cryptographically inconsistent checkpoint artifacts rather than overwriting them
// with intervening external workspace edits, and restores accurate change-path summaries for BOTH
// Git (`ckpt.files`) and Copy (`ckpt.changes`)!
export function inspectExistingCheckpointSync(
  job: Job,
  expectedDigest?: string,
): ExistingCheckpointInspection {
  const folder = dir(job.attempt)
  const ckptPath = join(folder, 'checkpoint')
  const changesPath = join(folder, 'changes')
  const hasCkpt = probeFileExistsStrict(ckptPath)
  const hasChanges = probeFileExistsStrict(changesPath)
  if (!hasCkpt && !hasChanges) {
    if (typeof expectedDigest === 'string' && expectedDigest.length > 0) {
      return {
        state: 'corrupt',
        reason: 'PARTIAL_CHECKPOINT_ARTIFACTS: result records checkpoint but artifacts are missing',
      }
    }
    return { state: 'absent' }
  }
  if (!hasCkpt || !hasChanges) {
    return {
      state: 'corrupt',
      reason: hasChanges
        ? 'PARTIAL_CHECKPOINT_ARTIFACTS: changes manifest exists without durable checkpoint'
        : 'PARTIAL_CHECKPOINT_ARTIFACTS: checkpoint exists without changes manifest',
    }
  }
  const ckptRead = readRegularFileNonBlockingSync(ckptPath, 64 * 1024 * 1024, {
    throwTransient: true,
  })
  if (!ckptRead.ok) {
    return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: ' + ckptRead.reason }
  }
  const changesRead = readRegularFileNonBlockingSync(changesPath, 64 * 1024 * 1024, {
    throwTransient: true,
  })
  if (!changesRead.ok) {
    return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: ' + changesRead.reason }
  }
  let ckpt: any
  let changesData: any
  try {
    ckpt = JSON.parse(ckptRead.data.toString('utf8'))
    changesData = JSON.parse(changesRead.data.toString('utf8'))
  } catch {
    return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: invalid checkpoint or changes JSON' }
  }
  if (
    !ckpt ||
    typeof ckpt !== 'object' ||
    Array.isArray(ckpt) ||
    !Array.isArray(changesData) ||
    typeof ckpt.digest !== 'string' ||
    !/^[0-9a-f]{64}$/.test(ckpt.digest)
  ) {
    return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: invalid checkpoint envelope' }
  }
  if (expectedDigest !== undefined && ckpt.digest !== expectedDigest) {
    return {
      state: 'corrupt',
      reason: 'CORRUPT_EXISTING_CHECKPOINT: result checkpoint digest differs from durable checkpoint',
    }
  }
  if (!ckpt.workspace || stable(ckpt.workspace) !== stable(job.workspace)) {
    return {
      state: 'corrupt',
      reason: 'CORRUPT_EXISTING_CHECKPOINT: checkpoint workspace lease mismatch',
    }
  }
  if (job.workspace.kind === 'git') {
    if (typeof ckpt.staged !== 'string' || !Array.isArray(ckpt.files)) {
      return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: missing Git checkpoint fields' }
    }
    const changesHash = hash(stable(changesData))
    if (
      changesHash !== hash(stable(ckpt.files)) ||
      (ckpt.filesDigest !== undefined && ckpt.filesDigest !== changesHash) ||
      hash(stable([job.workspace, ckpt.staged, ckpt.files])) !== ckpt.digest
    ) {
      return {
        state: 'corrupt',
        reason: 'CORRUPT_EXISTING_CHECKPOINT: Git checkpoint/changes digest mismatch',
      }
    }
    const paths = ckpt.files
      .slice(0, 12)
      .map((f: any) => (typeof f?.path === 'string' ? f.path.slice(0, 100) : ''))
      .filter(Boolean)
    return { state: 'valid', digest: ckpt.digest, paths }
  }
  if (job.workspace.kind === 'copy') {
    if (!Array.isArray(ckpt.files) || !Array.isArray(ckpt.changes)) {
      return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: missing Copy checkpoint fields' }
    }
    if (hash(stable([job.workspace, ckpt.files])) !== ckpt.digest) {
      return {
        state: 'corrupt',
        reason: 'CORRUPT_EXISTING_CHECKPOINT: Copy checkpoint digest mismatch',
      }
    }
    // R51 P1-01: Reconstruct and cryptographically verify the COMPLETE delta against the validated
    // Copy allocation baseline manifest and `ckpt.files` (never comparing path names alone!).
    let baseFiles
    try {
      baseFiles = loadValidatedCopyManifest(job.workspace.path, job.repo.path, job.workspace, {
        checkSourceGitState: false,
      })
    } catch (e) {
      if (isTransientFsError(e)) throw e
      return {
        state: 'corrupt',
        reason: 'CORRUPT_EXISTING_CHECKPOINT: unable to validate Copy baseline manifest',
      }
    }
    let expectedDelta
    try {
      expectedDelta = copyChanges(baseFiles, ckpt.files)
    } catch {
      return {
        state: 'corrupt',
        reason: 'CORRUPT_EXISTING_CHECKPOINT: invalid Copy checkpoint file list',
      }
    }
    const expectedPaths = expectedDelta.map((d) => d.path)
    if (
      hash(stable(changesData)) !== hash(stable(expectedDelta)) ||
      stable(ckpt.changes) !== stable(expectedPaths)
    ) {
      return {
        state: 'corrupt',
        reason: 'CORRUPT_EXISTING_CHECKPOINT: Copy checkpoint/changes delta mismatch',
      }
    }
    const paths = expectedPaths.slice(0, 12).map((p) => p.slice(0, 100))
    return { state: 'valid', digest: ckpt.digest, paths }
  }
  return { state: 'corrupt', reason: 'CORRUPT_EXISTING_CHECKPOINT: unexpected workspace kind' }
}

export function checkpoint(job: Job) {
  const w = job.workspace,
    root = dir(job.attempt)
  if (w.kind === 'copy') return copyCheckpoint(job)
  const snap = snapshot(w, true, w.path, job.attempt)
  const inv = computeGitGcInventory(w.path)
  const status = git(w.path, 'status', '--porcelain=v2', '-z', '--untracked-files=no')
  const changesJson = JSON.stringify(snap.files)
  const ckptJson = JSON.stringify({
    workspace: w,
    status,
    stagedRef: 'staged',
    filesDigest: hash(stable(snap.files)),
    gcInventoryState: inv.state,
    ...(inv.state === 'ready' ? { gcInventory: inv.digest } : { gcInventoryReason: inv.reason }),
    ...snap,
  })
  // R51 P2-07: Enforce the 64 MiB serialized bound BEFORE publishing `changes`/`checkpoint`!
  check(
    Buffer.byteLength(changesJson, 'utf8') <= MAX_COPY_MANIFEST_BYTES &&
      Buffer.byteLength(ckptJson, 'utf8') <= MAX_COPY_MANIFEST_BYTES,
    'GIT_CHECKPOINT_TOO_LARGE: serialized Git checkpoint or changes exceeds 64 MiB limit',
  )
  atomic(join(root, 'changes'), changesJson)
  patchFile(w, join(root, 'diff'), false)
  patchFile(w, join(root, 'staged'), true)
  atomic(join(root, 'checkpoint'), ckptJson)
  return { digest: snap.digest, paths: snap.files.slice(0, 12).map((f) => f.path.slice(0, 100)) }
}
// Expose HEAD and index through a private Git directory. Never mount the repository's
// hooks, config, remote URLs or mutable refs. Objects are read-only.
export function gitView(w: WorkspaceLease, root: string) {
  const view = join(root, 'git')
  const oid = git(w.path, 'rev-parse', '--verify', 'HEAD').trim()
  const shared = common(w.path)
  const commonIdentity = identity(shared)
  const objects = realpathSync(join(shared, 'objects'))
  const symRes = spawnSync('git', ['-C', w.path, 'symbolic-ref', '-q', 'HEAD'], {
    encoding: 'utf8',
    env: gitEnv(),
  })
  const symbolicHead = symRes.status === 0 ? symRes.stdout.trim() : 'HEAD'
  const branch = symbolicHead.startsWith('refs/heads/') ? symbolicHead.slice(11) : 'HEAD'
  const readyTag = hash(stable([oid, symbolicHead, commonIdentity])).slice(0, 16)
  if (existsSync(join(view, 'index')) && existsSync(join(view, 'ready-' + readyTag)))
    return { view, objects, oid, symbolicHead, commonIdentity }
  mkdirSync(join(view, 'refs', 'heads'), { recursive: true, mode: 0o700 })
  mkdirSync(join(view, 'objects'), { recursive: true, mode: 0o700 })
  writeFileSync(join(view, 'pointer'), 'gitdir: /run/omen/git\n')
  writeFileSync(join(view, 'HEAD'), oid + '\n', { mode: 0o600 })
  if (branch !== 'HEAD') {
    git(w.path, 'check-ref-format', 'refs/heads/' + branch)
    const ref = join(view, 'refs', 'heads', branch)
    mkdirSync(dirname(ref), { recursive: true, mode: 0o700 })
    writeFileSync(ref, oid + '\n')
    writeFileSync(join(view, 'HEAD'), 'ref: refs/heads/' + branch + '\n')
  }
  writeFileSync(
    join(view, 'config'),
    oid.length === 64
      ? '[core]\n repositoryformatversion=1\n[extensions]\n objectformat=sha256\n'
      : '[core]\n repositoryformatversion=0\n',
  )
  execGitNormalized(
    ['--git-dir=' + view, '--work-tree=' + w.path, 'read-tree', oid],
    {
      PATH: process.env.PATH,
      GIT_OBJECT_DIRECTORY: objects,
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_CONFIG_NOSYSTEM: '1',
    },
    30000,
  )
  writeFileSync(join(view, 'ready-' + readyTag), '1')
  return { view, objects, oid, symbolicHead, commonIdentity }
}

// P0-02: Build an immutable, read-only private Git projection DIRECTLY from a frozen commit OID
// and verified tree OID — NEVER reading dynamic HEAD from any mutable worktree!
export function gitViewFromCommit(opts: {
  commonDir: string
  expectedCommonIdentity: string
  commitOid: string
  treeOid: string
  projectionRoot: string
}) {
  const shared = realpathSync(opts.commonDir)
  check(shared === opts.commonDir, 'Frozen Git common-dir path mismatch')
  const commonIdentity = identity(shared)
  check(commonIdentity === opts.expectedCommonIdentity, 'Frozen Git common-dir identity changed')
  const objects = realpathSync(join(shared, 'objects'))
  const gitBaseEnv = {
    PATH: process.env.PATH,
    GIT_OBJECT_DIRECTORY: objects,
    GIT_CONFIG_GLOBAL: '/dev/null',
    GIT_CONFIG_NOSYSTEM: '1',
  }
  const verifiedCommit = execGitNormalized(
    ['--git-dir=' + shared, 'rev-parse', '--verify', opts.commitOid + '^{commit}'],
    gitEnv(),
    30000,
  ).trim()
  check(verifiedCommit === opts.commitOid, 'Frozen Git commit OID mismatch')
  const verifiedTree = execGitNormalized(
    ['--git-dir=' + shared, 'rev-parse', '--verify', opts.commitOid + '^{tree}'],
    gitEnv(),
    30000,
  ).trim()
  check(verifiedTree === opts.treeOid, 'Frozen Git tree OID mismatch')

  const view = join(opts.projectionRoot, 'git')
  const readyTag = hash(stable(['frozen', opts.commitOid, opts.treeOid, commonIdentity])).slice(
    0,
    16,
  )
  if (existsSync(join(view, 'index')) && existsSync(join(view, 'ready-' + readyTag))) {
    return { view, objects, oid: opts.commitOid, symbolicHead: 'HEAD', commonIdentity }
  }
  mkdirSync(join(view, 'refs', 'heads'), { recursive: true, mode: 0o700 })
  mkdirSync(join(view, 'objects'), { recursive: true, mode: 0o700 })
  writeFileSync(join(view, 'pointer'), 'gitdir: /run/omen/git\n')
  writeFileSync(join(view, 'HEAD'), opts.commitOid + '\n', { mode: 0o600 })
  writeFileSync(
    join(view, 'config'),
    opts.commitOid.length === 64
      ? '[core]\n repositoryformatversion=1\n[extensions]\n objectformat=sha256\n'
      : '[core]\n repositoryformatversion=0\n',
  )
  execGitNormalized(['--git-dir=' + view, 'read-tree', opts.treeOid], gitBaseEnv, 30000)
  writeFileSync(join(view, 'ready-' + readyTag), '1')
  return { view, objects, oid: opts.commitOid, symbolicHead: 'HEAD', commonIdentity }
}
// P1-01: Unified in-process FIFO async lock manager + cross-process non-blocking `flock`!
// Prevents single-event-loop self-deadlock when concurrent async tasks (or sync callers) access
// the same `git-admin` lock: in-process tasks serialize via FIFO promises, cross-process waits
// run in an async child `flock` process (never blocking Node's event loop), and synchronous
// `kernelLock()` fails fast if the same lock is currently held by an async task in this process.
const asyncLockQueues = new Map<string, Promise<void>>()
const activeAsyncLockCounts = new Map<string, number>()

export function isAsyncLockHeld(path: string): boolean {
  return (activeAsyncLockCounts.get(path) ?? 0) > 0
}

export async function waitForAllAsyncLocksIdle(): Promise<void> {
  while (asyncLockQueues.size > 0) {
    await Promise.allSettled([...asyncLockQueues.values()])
  }
}

async function acquireKernelLockAsync(path: string, waitSeconds = 90): Promise<number> {
  const fd = openSync(path, 'a+', 0o600)
  try {
    const res = await flockAsync(fd, { waitSeconds })
    if (res.status === 0) return fd
    if (res.status === 75) throw Error('Lock busy: ' + path)
    throw Error('Lock failed: ' + (res.error ? String(res.error) : 'exit ' + String(res.status)))
  } catch (e) {
    try {
      closeSync(fd)
    } catch {}
    throw e
  }
}

export async function withKernelLockAsync<T>(
  path: string,
  fn: () => Promise<T> | T,
  waitSeconds = 90,
): Promise<T> {
  const prev = asyncLockQueues.get(path) ?? Promise.resolve()
  let releaseTurn!: () => void
  const myTurn = new Promise<void>((r) => {
    releaseTurn = r
  })
  const tail = prev.then(() => myTurn)
  asyncLockQueues.set(path, tail)
  activeAsyncLockCounts.set(path, (activeAsyncLockCounts.get(path) ?? 0) + 1)

  await prev
  let fd = -1
  try {
    fd = await acquireKernelLockAsync(path, waitSeconds)
    return await fn()
  } finally {
    if (fd !== -1) {
      try {
        closeSync(fd)
      } catch {}
    }
    const next = (activeAsyncLockCounts.get(path) ?? 1) - 1
    if (next <= 0) activeAsyncLockCounts.delete(path)
    else activeAsyncLockCounts.set(path, next)
    if (asyncLockQueues.get(path) === tail) asyncLockQueues.delete(path)
    releaseTurn()
  }
}

export function withGitAdminLockAsync<T>(
  sharedId: string,
  fn: () => Promise<T> | T,
  waitSeconds = 90,
): Promise<T> {
  return withKernelLockAsync(join(state, 'lock-' + hash('git-admin:' + sharedId)), fn, waitSeconds)
}

export function kernelLock(path: string, waitSeconds = 0) {
  if (isAsyncLockHeld(path)) {
    throw Error('Lock busy (held by active async operation in current process): ' + path)
  }
  const fd = openSync(path, 'a+', 0o600)
  try {
    const res = flockSync(fd, { waitSeconds })
    if (res.status === 0) return fd
    if (res.status === 75) throw Error('Lock busy: ' + path)
    throw Error('Lock failed: ' + (res.error ? String(res.error) : 'exit ' + String(res.status)))
  } catch (e) {
    try {
      closeSync(fd)
    } catch {}
    throw e
  }
}
