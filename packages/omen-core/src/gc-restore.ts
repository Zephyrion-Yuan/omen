import { closeSync, existsSync, lstatSync, readFileSync, realpathSync, renameSync } from 'node:fs'
import { join, resolve, sep } from 'node:path'
import { spawn, spawnSync } from 'node:child_process'
import { gitEnv, gitState, listWorktrees } from './git-capability.js'
import { common, kernelLock, withGitAdminLockAsync } from './work.js'
import { identity } from './copy.js'
import { hash, state } from './paths.js'

export type GcReclaimRow = {
  id: string
  batch_id: string | null
  task: string
  run: string
  kind: 'git' | 'copy'
  repo_path: string | null
  repo_common: string | null
  branch: string | null
  branch_base: string | null
  branch_state: string
  orig_path: string
  quarantine_path: string
  work_identity: string
  expected_digest: string | null
  expected_inventory: string | null
  quarantine_digest: string | null
  quarantine_inventory: string | null
  quarantined_at: number | null
  state: string
  detail: string | null
}

type SqlExecutor = {
  exec(sql: string, ...args: (number | string | null)[]): { changes?: number | bigint }
  row(sql: string, ...args: (number | string | null)[]): any
}

const ACTIVE_RESTORE_STATES = new Set(['planned', 'quarantined', 'verified', 'deleting'])

function setReclaimStateGuarded(
  db: SqlExecutor,
  id: string,
  nextState: 'restored' | 'restore_conflict' | 'reconcile',
  detail: string | null,
) {
  db.exec(
    "UPDATE gc_reclaims SET state=?,detail=?,updated=? WHERE id=? AND state IN ('planned','quarantined','verified','deleting')",
    nextState,
    detail,
    Date.now(),
    id,
  )
}

function alreadyRestoredIdempotently(db: SqlExecutor, row: GcReclaimRow): boolean {
  const cur = db.row('SELECT state FROM gc_reclaims WHERE id=?', row.id) as
    | { state: string }
    | undefined
  if (!cur || cur.state !== 'restored') return false
  try {
    if (row.kind === 'copy') {
      const workPath = join(row.orig_path, 'work')
      return (
        existsSync(row.orig_path) &&
        realpathSync(row.orig_path) === row.orig_path &&
        existsSync(workPath) &&
        identity(workPath) === row.work_identity
      )
    }
    return (
      existsSync(row.orig_path) &&
      realpathSync(row.orig_path) === row.orig_path &&
      identity(row.orig_path) === row.work_identity
    )
  } catch {
    return false
  }
}

// Check if a `.git` file inside `wtPath` points to an admin dir under `<shared>/worktrees/`
// whose `gitdir` currently references `expectedLinkedPath/.git` (partial `git worktree move` crash).
export function canRepairPartialGitWorktreeMove(
  shared: string,
  wtPath: string,
  expectedLinkedPath: string,
): boolean {
  try {
    const dotGit = join(wtPath, '.git')
    const st = lstatSync(dotGit, { throwIfNoEntry: false })
    if (!st || !st.isFile() || st.isSymbolicLink()) return false
    const raw = readFileSync(dotGit, 'utf8').trim()
    const m = /^gitdir:\s*(.+)$/.exec(raw)
    if (!m) return false
    const adminDir = realpathSync(resolve(wtPath, m[1].trim()))
    const wtAdminRoot = realpathSync(join(shared, 'worktrees'))
    if (!adminDir.startsWith(wtAdminRoot + sep)) return false
    const recordedGitdir = readFileSync(join(adminDir, 'gitdir'), 'utf8').trim()
    return recordedGitdir === join(expectedLinkedPath, '.git')
  } catch {
    return false
  }
}

// P1-05 & P1-06: Safely restore a quarantined Git or Copy workspace back to `row.orig_path`.
// - Refuses to move if `row.orig_path` already exists (prevents `git worktree move` nesting into
//   a recreated directory!) -> transitions to `restore_conflict` preserving quarantine copy.
// - Repairs half-completed `git worktree move` via controlled `git worktree repair` inside lock.
// - Verifies post-restore realpath, inode identity, and Git registration before marking `restored`.
export function safeRestoreQuarantinedWorkspace(
  db: SqlExecutor,
  row: GcReclaimRow,
  alreadyLockedGit = false,
): 'restored' | 'restore_conflict' | 'reconcile' {
  if (row.kind === 'copy') {
    if (alreadyRestoredIdempotently(db, row)) return 'restored'
    const cur = db.row('SELECT state FROM gc_reclaims WHERE id=?', row.id) as
      | { state: string }
      | undefined
    if (!cur || !ACTIVE_RESTORE_STATES.has(cur.state)) return 'reconcile'
    const qStat = lstatSync(row.quarantine_path, { throwIfNoEntry: false })
    const origStat = lstatSync(row.orig_path, { throwIfNoEntry: false })
    if (!qStat || qStat.isSymbolicLink() || !qStat.isDirectory()) {
      setReclaimStateGuarded(db, row.id, 'reconcile', 'Quarantined path missing or invalid during restore')
      return 'reconcile'
    }
    if (origStat) {
      setReclaimStateGuarded(
        db,
        row.id,
        'restore_conflict',
        'Original workspace path was recreated while quarantined; preserved at ' +
          row.quarantine_path,
      )
      return 'restore_conflict'
    }
    const qWork = join(row.quarantine_path, 'work')
    try {
      if (
        realpathSync(row.quarantine_path) !== row.quarantine_path ||
        !existsSync(qWork) ||
        identity(qWork) !== row.work_identity
      ) {
        setReclaimStateGuarded(db, row.id, 'reconcile', 'Quarantined copy identity mismatch before restore')
        return 'reconcile'
      }
      renameSync(row.quarantine_path, row.orig_path)
      const postOrig = lstatSync(row.orig_path, { throwIfNoEntry: false })
      const postWork = join(row.orig_path, 'work')
      if (
        !existsSync(row.quarantine_path) &&
        postOrig &&
        postOrig.isDirectory() &&
        !postOrig.isSymbolicLink() &&
        realpathSync(row.orig_path) === row.orig_path &&
        existsSync(postWork) &&
        identity(postWork) === row.work_identity
      ) {
        setReclaimStateGuarded(db, row.id, 'restored', null)
        return 'restored'
      }
    } catch {}
    setReclaimStateGuarded(db, row.id, 'reconcile', 'Copy quarantine restore failed post-verification')
    return 'reconcile'
  }

  // Git worktree safe restore (P1-05, P1-06 & F1): acquire repo lock BEFORE inspecting paths or updating state!
  if (
    !row.repo_path ||
    !existsSync(row.repo_path) ||
    gitState(row.repo_path) !== 'VALID' ||
    !row.repo_common ||
    identity(common(row.repo_path)) !== row.repo_common
  ) {
    if (alreadyRestoredIdempotently(db, row)) return 'restored'
    setReclaimStateGuarded(
      db,
      row.id,
      'reconcile',
      'Origin repository unavailable or common-dir mismatch during Git restore',
    )
    return 'reconcile'
  }

  const shared = common(row.repo_path)
  const doRestore = (): 'restored' | 'restore_conflict' | 'reconcile' => {
    if (alreadyRestoredIdempotently(db, row)) return 'restored'
    const cur = db.row('SELECT state FROM gc_reclaims WHERE id=?', row.id) as
      | { state: string }
      | undefined
    if (!cur || !ACTIVE_RESTORE_STATES.has(cur.state)) return 'reconcile'

    const qStat = lstatSync(row.quarantine_path, { throwIfNoEntry: false })
    const origStat = lstatSync(row.orig_path, { throwIfNoEntry: false })
    if (!qStat || qStat.isSymbolicLink() || !qStat.isDirectory()) {
      setReclaimStateGuarded(db, row.id, 'reconcile', 'Quarantined path missing or invalid during restore')
      return 'reconcile'
    }
    if (origStat) {
      setReclaimStateGuarded(
        db,
        row.id,
        'restore_conflict',
        'Original workspace path was recreated while quarantined; preserved at ' +
          row.quarantine_path,
      )
      return 'restore_conflict'
    }

    try {
      if (
        realpathSync(row.quarantine_path) !== row.quarantine_path ||
        identity(row.quarantine_path) !== row.work_identity
      ) {
        setReclaimStateGuarded(
          db,
          row.id,
          'reconcile',
          'Quarantined Git worktree identity mismatch before restore',
        )
        return 'reconcile'
      }

      let entries = listWorktrees(row.repo_path!)
      let qEntry = entries.find((e) => e.path === row.quarantine_path)
      if (!qEntry) {
        if (!canRepairPartialGitWorktreeMove(shared, row.quarantine_path, row.orig_path)) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'Quarantined Git worktree unregistered and cannot verify partial-move ownership',
          )
          return 'reconcile'
        }
        const rep = spawnSync(
          'git',
          ['-C', row.repo_path!, 'worktree', 'repair', row.quarantine_path],
          { encoding: 'utf8', env: gitEnv() },
        )
        if (rep.status !== 0) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'git worktree repair failed during partial-move recovery',
          )
          return 'reconcile'
        }
        entries = listWorktrees(row.repo_path!)
        qEntry = entries.find((e) => e.path === row.quarantine_path)
        if (!qEntry || identity(common(row.quarantine_path)) !== row.repo_common) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'git worktree repair did not register quarantined path under expected common-dir',
          )
          return 'reconcile'
        }
      }

      if (lstatSync(row.orig_path, { throwIfNoEntry: false })) {
        setReclaimStateGuarded(
          db,
          row.id,
          'restore_conflict',
          'Original worktree path recreated right before move; preserved at ' + row.quarantine_path,
        )
        return 'restore_conflict'
      }

      const mv = spawnSync(
        'git',
        ['-C', row.repo_path!, 'worktree', 'move', row.quarantine_path, row.orig_path],
        { encoding: 'utf8', env: gitEnv() },
      )
      if (mv.status !== 0) {
        setReclaimStateGuarded(
          db,
          row.id,
          'reconcile',
          'git worktree move restore failed: ' + (mv.stderr || '').trim().slice(0, 200),
        )
        return 'reconcile'
      }

      const postOrig = lstatSync(row.orig_path, { throwIfNoEntry: false })
      const postList = listWorktrees(row.repo_path!)
      const postEntry = postList.find((e) => e.path === row.orig_path)
      if (
        !existsSync(row.quarantine_path) &&
        postOrig &&
        postOrig.isDirectory() &&
        !postOrig.isSymbolicLink() &&
        realpathSync(row.orig_path) === row.orig_path &&
        identity(row.orig_path) === row.work_identity &&
        postEntry &&
        identity(common(row.orig_path)) === row.repo_common
      ) {
        setReclaimStateGuarded(db, row.id, 'restored', null)
        return 'restored'
      }
    } catch {}
    setReclaimStateGuarded(db, row.id, 'reconcile', 'Git worktree restore failed post-verification')
    return 'reconcile'
  }

  if (alreadyLockedGit) return doRestore()
  const fd = kernelLock(join(state, 'lock-' + hash('git-admin:' + identity(shared))), 30)
  try {
    return doRestore()
  } finally {
    closeSync(fd)
  }
}

function spawnGitRestoreAsync(args: string[]): Promise<{ status: number | null; signal: NodeJS.Signals | null; stderr: string }> {
  return new Promise((res, rej) => {
    const child = spawn('git', args, { env: gitEnv(), stdio: ['ignore', 'ignore', 'pipe'] })
    const errs: Buffer[] = []
    // R58 P1-02: Register `error` listener immediately and bind streams only after `'spawn'`.
    child.on('error', rej)
    child.once('spawn', () => {
      child.stderr?.on('data', (c: Buffer) => errs.push(c))
    })
    child.on('close', (status, signal) =>
      res({ status, signal, stderr: Buffer.concat(errs).toString('utf8') }),
    )
  })
}

// P2-02 & F1: Non-blocking async variant of `safeRestoreQuarantinedWorkspace` acquiring repo lock
// BEFORE inspecting quarantine/original paths and using guarded conditional state updates!
export async function safeRestoreQuarantinedWorkspaceAsync(
  db: SqlExecutor,
  row: GcReclaimRow,
  alreadyLockedGit = false,
): Promise<'restored' | 'restore_conflict' | 'reconcile'> {
  if (row.kind === 'copy') return safeRestoreQuarantinedWorkspace(db, row, true)
  if (
    !row.repo_path ||
    !existsSync(row.repo_path) ||
    gitState(row.repo_path) !== 'VALID' ||
    !row.repo_common ||
    identity(common(row.repo_path)) !== row.repo_common
  ) {
    if (alreadyRestoredIdempotently(db, row)) return 'restored'
    setReclaimStateGuarded(
      db,
      row.id,
      'reconcile',
      'Origin repository unavailable or common-dir mismatch during Git restore',
    )
    return 'reconcile'
  }
  const shared = common(row.repo_path)
  const doRestoreAsync = async (): Promise<'restored' | 'restore_conflict' | 'reconcile'> => {
    if (alreadyRestoredIdempotently(db, row)) return 'restored'
    const cur = db.row('SELECT state FROM gc_reclaims WHERE id=?', row.id) as
      | { state: string }
      | undefined
    if (!cur || !ACTIVE_RESTORE_STATES.has(cur.state)) return 'reconcile'

    const qStat = lstatSync(row.quarantine_path, { throwIfNoEntry: false })
    const origStat = lstatSync(row.orig_path, { throwIfNoEntry: false })
    if (!qStat || qStat.isSymbolicLink() || !qStat.isDirectory()) {
      setReclaimStateGuarded(db, row.id, 'reconcile', 'Quarantined path missing or invalid during restore')
      return 'reconcile'
    }
    if (origStat) {
      setReclaimStateGuarded(
        db,
        row.id,
        'restore_conflict',
        'Original workspace path was recreated while quarantined; preserved at ' +
          row.quarantine_path,
      )
      return 'restore_conflict'
    }

    try {
      if (
        realpathSync(row.quarantine_path) !== row.quarantine_path ||
        identity(row.quarantine_path) !== row.work_identity
      ) {
        setReclaimStateGuarded(
          db,
          row.id,
          'reconcile',
          'Quarantined Git worktree identity mismatch before restore',
        )
        return 'reconcile'
      }
      let entries = listWorktrees(row.repo_path!)
      let qEntry = entries.find((e) => e.path === row.quarantine_path)
      if (!qEntry) {
        if (!canRepairPartialGitWorktreeMove(shared, row.quarantine_path, row.orig_path)) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'Quarantined Git worktree unregistered and cannot verify partial-move ownership',
          )
          return 'reconcile'
        }
        const rep = await spawnGitRestoreAsync([
          '-C',
          row.repo_path!,
          'worktree',
          'repair',
          row.quarantine_path,
        ])
        if (rep.status !== 0 || rep.signal !== null) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'git worktree repair failed during partial-move recovery',
          )
          return 'reconcile'
        }
        entries = listWorktrees(row.repo_path!)
        qEntry = entries.find((e) => e.path === row.quarantine_path)
        if (!qEntry || identity(common(row.quarantine_path)) !== row.repo_common) {
          setReclaimStateGuarded(
            db,
            row.id,
            'reconcile',
            'git worktree repair did not register quarantined path under expected common-dir',
          )
          return 'reconcile'
        }
      }
      if (lstatSync(row.orig_path, { throwIfNoEntry: false })) {
        setReclaimStateGuarded(
          db,
          row.id,
          'restore_conflict',
          'Original worktree path recreated right before move; preserved at ' + row.quarantine_path,
        )
        return 'restore_conflict'
      }
      const mv = await spawnGitRestoreAsync([
        '-C',
        row.repo_path!,
        'worktree',
        'move',
        row.quarantine_path,
        row.orig_path,
      ])
      if (mv.status !== 0 || mv.signal !== null) {
        setReclaimStateGuarded(
          db,
          row.id,
          'reconcile',
          'git worktree move restore failed: ' + mv.stderr.trim().slice(0, 200),
        )
        return 'reconcile'
      }
      const postOrig = lstatSync(row.orig_path, { throwIfNoEntry: false })
      const postEntry = listWorktrees(row.repo_path!).find((e) => e.path === row.orig_path)
      if (
        !existsSync(row.quarantine_path) &&
        postOrig &&
        postOrig.isDirectory() &&
        !postOrig.isSymbolicLink() &&
        realpathSync(row.orig_path) === row.orig_path &&
        identity(row.orig_path) === row.work_identity &&
        postEntry &&
        identity(common(row.orig_path)) === row.repo_common
      ) {
        setReclaimStateGuarded(db, row.id, 'restored', null)
        return 'restored'
      }
    } catch {}
    setReclaimStateGuarded(db, row.id, 'reconcile', 'Git worktree restore failed post-verification')
    return 'reconcile'
  }
  if (alreadyLockedGit) return await doRestoreAsync()
  return await withGitAdminLockAsync(identity(shared), doRestoreAsync, 30)
}
