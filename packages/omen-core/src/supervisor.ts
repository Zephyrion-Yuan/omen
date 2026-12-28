import { verifier } from './resources.js'
import { loadCached } from './registry.js'
import { execFileSync } from 'node:child_process'
import { dirname, join } from 'node:path'
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  lstatSync,
  openSync,
  readFileSync,
  rmdirSync,
  unlinkSync,
} from 'node:fs'
import { atomic, check, dir, hash, id, json, privateDir, state, stable } from './paths.js'
import { readRegularFileNonBlockingSync } from './profiles.js'
import { safeRemoveIntegrationResourceSync } from './resource-cleanup.js'
import {
  materializeFrozenGitVerifyDir,
  snapshot,
  verifyFrozenGitVerifyDir,
  type FrozenGitVerifyContext,
} from './work.js'
import {
  copySnapshot,
  loadValidatedCopyManifest,
  materializeFrozenCopyVerifyDir,
  validateCopyBaselineVerifyManifest,
  verifyFrozenCopyVerifyDir,
  type ValidatedCopyBaselineSnapshot,
} from './copy.js'
import { resolveCopyFactsFromValidatedSnapshot, resolveFacts } from './facts.js'
import type { Config, Job, Outcome, Repo, RepoFacts, WorkspaceLease } from './types.js'
import type { Store } from './storage/store.js'
import { execute, resolveSafeDepMounts } from './sandbox.js'

export const activeFrozenVerifyDirs = new Set<string>()

let cachedBootId: string | null | undefined
export function readBootId(): string | null {
  if (cachedBootId !== undefined) return cachedBootId
  if (process.platform === 'darwin') {
    try {
      const out = execFileSync('/usr/sbin/sysctl', ['-n', 'kern.bootsessionuuid'], {
        encoding: 'utf8',
        timeout: 2000,
      }).trim()
      cachedBootId = out || null
      return cachedBootId
    } catch {
      cachedBootId = null
      return null
    }
  }
  try {
    const out = readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim()
    cachedBootId = out || null
    return cachedBootId
  } catch {
    cachedBootId = null
    return null
  }
}

function holdFrozenDirFd(p: string, expectedId: string): number | null {
  try {
    const fd = openSync(p, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
    const st = fstatSync(fd, { bigint: true })
    if (st.dev + '-' + st.ino === expectedId) return fd
    closeSync(fd)
  } catch {}
  return null
}

function cleanBwrapStubsFromFrozenDir(vdir: string, preMissingTargets: string[]) {
  for (const rel of preMissingTargets) {
    const full = join(vdir, rel)
    const st = lstatSync(full, { throwIfNoEntry: false })
    if (!st) continue
    try {
      if (st.isFile() && st.size === 0) unlinkSync(full)
      else if (st.isDirectory()) rmdirSync(full)
    } catch {}
    // Prune newly created empty parent directories up to `vdir`
    let cur = dirname(full)
    while (cur.length > vdir.length && cur.startsWith(vdir + '/')) {
      try {
        rmdirSync(cur)
      } catch {
        break
      }
      cur = dirname(cur)
    }
  }
}

export async function verifyResult(
  job: Job,
  result: Outcome,
  ctrl: AbortController,
  opts?: {
    trustedCopyBaselineSnap?: ValidatedCopyBaselineSnapshot
    trustedPreSnap?: ReturnType<typeof copySnapshot>
    skipPermit?: boolean
  },
) {
  const folder = dir(job.attempt)
  if ((result.deniedOps ?? 0) > 0 && !result.fault) {
    result = {
      ...result,
      fault: 'policy',
      verified: false,
      verifiedDigest: undefined,
      reason: result.reason ?? 'Tool action denied by policy',
    }
  }
  if (!result.fault) {
    if (!result.answer.trim()) result = { ...result, fault: 'task', reason: 'Empty result' }
    else if (job.workspace.writer) {
      const workspaceKind: 'git' | 'copy' = job.workspace.kind === 'copy' ? 'copy' : 'git'
      // R34 P1-04, R35 P1-01, R36 P1-02 & R38 P1-04: Validate Copy baseline verification markers
      // against the allocated Copy manifest and derive BOTH `verifyDiscoverySig` AND refreshed
      // facts from that EXACT SAME single validated snapshot (ZERO second file opens)!
      const rawFacts = job.facts
      const hasExplicitVerify = Boolean(rawFacts?.verifyExplicit)
      const needsCopyBaseline =
        workspaceKind === 'copy' &&
        (!hasExplicitVerify ||
          !rawFacts ||
          (rawFacts.writerKind && rawFacts.writerKind !== 'copy') ||
          Boolean(rawFacts.scopedVerify))
      const copyBaselineSnap = needsCopyBaseline
        ? (opts?.trustedCopyBaselineSnap ??
            validateCopyBaselineVerifyManifest(job.workspace.path, job.repo.path, job.workspace))
        : undefined
      const discoveryStale =
        workspaceKind === 'copy' &&
        !hasExplicitVerify &&
        (!rawFacts?.verifyDiscoverySig ||
          rawFacts.verifyDiscoverySig !== copyBaselineSnap!.verifyDiscoverySig)
      const facts =
        rawFacts &&
        (!rawFacts.writerKind || rawFacts.writerKind === workspaceKind) &&
        !(workspaceKind === 'copy' && rawFacts.scopedVerify) &&
        !discoveryStale
          ? rawFacts
          : workspaceKind === 'copy'
            ? resolveCopyFactsFromValidatedSnapshot(job.repo, copyBaselineSnap!)
            : resolveFacts(job.repo, true, undefined, job.repo.path, 'git')
      const effectiveJob = facts === job.facts ? job : { ...job, facts }
      const verifyCmd =
        workspaceKind === 'copy' ? facts.verify : (facts.scopedVerify ?? facts.verify)
      // Only opted-in, deterministic verification commands may reuse evidence.
      const cache = job.repo.cacheVerification
      const live = opts?.trustedPreSnap ?? snapshot(job.workspace, false)
      const digest = live.digest
      let evidence: string | undefined
      if (cache) {
        const bootId = readBootId()
        if (bootId) {
          const key = hash(
            stable([
              job.repo.path,
              verifyCmd,
              facts.verifyKind,
              job.workspace.identity,
              digest,
              process.version,
              process.arch,
              bootId,
            ]),
          )
          evidence = join(state, 'verified-' + key)
        }
      }
      const tVerify = Date.now()
      if (facts.verifyKind === 'integrity') {
        // Non-Git / unborn copy workspaces without a project test suite:
        // verify structural copy integrity internally without invoking a fake binary.
        result.verified = live.files.some(
          (f) => 'size' in f && typeof f.size === 'number' && f.size > 0,
        )
        result.verifiedDigest = result.verified ? digest : undefined
        atomic(
          join(folder, 'verify'),
          JSON.stringify({ kind: 'integrity', nonEmpty: result.verified, files: live.files.length, digest }),
        )
        if (!result.verified) {
          result.fault = 'task'
          result.reason = 'Empty copy'
        }
      } else {
        // R50 P1-09: Read cached verification log nonblockingly (`O_NONBLOCK | O_NOFOLLOW` +
        // `fstatSync().isFile()`); treat FIFO/unreadable cache logs as cache miss instead of blocking!
        let cachedVerifyData: Buffer | undefined
        if (cache && evidence && existsSync(evidence)) {
          try {
            const ev = json(evidence)
            if (typeof ev?.at === 'number' && Date.now() - ev.at < 300000 && typeof ev?.attempt === 'string') {
              const r = readRegularFileNonBlockingSync(join(dir(ev.attempt), 'verify'), 64 * 1024 * 1024)
              if (r.ok) cachedVerifyData = r.data
            }
          } catch {}
        }
        if (cachedVerifyData !== undefined) {
          atomic(join(folder, 'verify'), cachedVerifyData)
          result.verified = true
          result.verifiedDigest = digest
        } else {
          check(verifyCmd.length > 0, 'A writer requires a verification command')
        const permit = opts?.skipPermit
          ? { slot: -1, release: () => {} }
          : await verifier(() => loadCached().cfg.admission.maxVerifiers, ctrl.signal)
        // P0-01: Execute verifier EXCLUSIVELY against a private, frozen snapshot directory
        // materialized from `live` (NEVER mounting the mutable live workspace!).
        // Acquire `try/finally` IMMEDIATELY after `permit` so initialization failures NEVER leak permits.
        let vdir: string | null = null
        let vidxDir: string | null = null
        let vdirIdentity: string | null = null
        let vidxDirIdentity: string | null = null
        let vdirHoldFd: number | null = null
        let vidxDirHoldFd: number | null = null
        const effectiveDeps = facts.deps ?? job.repo.deps ?? []
        let verification: Outcome
        try {
          const tmpRoot = privateDir(join(state, 'tmp'))
          vdir = join(tmpRoot, 'vfy-' + id())
          vidxDir = join(tmpRoot, 'vfyidx-' + id())
          activeFrozenVerifyDirs.add(vdir)
          activeFrozenVerifyDirs.add(vidxDir)
          let verifyJob: Job
          let gitCtx: FrozenGitVerifyContext | undefined
          const preMissingMountTargets: string[] = []
          if (job.workspace.kind === 'copy') {
            const { frozenFiles } = materializeFrozenCopyVerifyDir(
              job.workspace,
              live.files as any,
              digest,
              vdir,
              (dirId) => {
                vdirIdentity = dirId
                vdirHoldFd = holdFrozenDirFd(vdir!, dirId)
              },
            )
            let depMounts: { src: string; target: string; venvRoot?: string }[] = []
            let depCacheOverlays: Record<string, boolean> = {}
            if (effectiveDeps.length > 0) {
              const manifestEntries = loadValidatedCopyManifest(
                job.workspace.path,
                job.repo.path,
                job.workspace,
              )
              const candidateTracked = new Set(frozenFiles.map((f) => f.path))
              const baselineTracked = new Set(manifestEntries.map((f) => f.path))
              const deletedPaths = new Set<string>()
              for (const p of baselineTracked) {
                if (!candidateTracked.has(p)) deletedPaths.add(p)
              }
              const plan = resolveSafeDepMounts(job.repo.path, vdir, effectiveDeps, {
                candidateTracked,
                baselineTracked,
                deletedPaths,
              })
              depMounts = plan.mounts
              depCacheOverlays = plan.allowCacheOverlay
            }
            for (const m of depMounts) {
              if (m.target.startsWith('/work/')) {
                const rel = m.target.slice(6)
                if (!existsSync(join(vdir, rel))) preMissingMountTargets.push(rel)
              }
            }
            verifyJob = {
              ...effectiveJob,
              verifyWorkDir: vdir,
              verifyDepMounts: depMounts,
              verifyDepCacheOverlays: depCacheOverlays,
            }
          } else if (job.workspace.kind === 'git') {
            gitCtx = materializeFrozenGitVerifyDir(
              job.workspace,
              live.files,
              vdir,
              vidxDir,
              (ids) => {
                if (ids.vdirIdentity) {
                  vdirIdentity = ids.vdirIdentity
                  vdirHoldFd = holdFrozenDirFd(vdir!, ids.vdirIdentity)
                }
                if (ids.vidxDirIdentity) {
                  vidxDirIdentity = ids.vidxDirIdentity
                  vidxDirHoldFd = holdFrozenDirFd(vidxDir!, ids.vidxDirIdentity)
                }
              },
            )
            const plan = resolveSafeDepMounts(job.repo.path, vdir, effectiveDeps, gitCtx.policy)
            for (const m of plan.mounts) {
              if (m.target.startsWith('/work/')) {
                const rel = m.target.slice(6)
                if (!existsSync(join(vdir, rel))) preMissingMountTargets.push(rel)
              }
            }
            verifyJob = {
              ...effectiveJob,
              verifyWorkDir: vdir,
              verifyFrozenGit: {
                commonDir: gitCtx.shared,
                expectedCommonIdentity: gitCtx.commonIdentity,
                commitOid: gitCtx.headOid,
                treeOid: gitCtx.headTreeOid,
              },
              verifyDepMounts: plan.mounts,
              verifyDepCacheOverlays: plan.allowCacheOverlay,
            }
          } else {
            throw Error('Cannot verify unprepared workspace')
          }

          verification = await execute(verifyJob, true, ctrl.signal)
          if (process.platform === 'linux') {
            cleanBwrapStubsFromFrozenDir(vdir, preMissingMountTargets)
          }
          if (job.workspace.kind === 'copy') {
            check(
              verifyFrozenCopyVerifyDir(job.workspace, digest, vdir),
              'Verifier changed source files',
            )
          } else if (gitCtx) {
            check(verifyFrozenGitVerifyDir(vdir, gitCtx), 'Verifier changed source files')
          }
          check(snapshot(job.workspace, false).digest === digest, 'Verifier changed source files')
        } finally {
          permit.release()
          // Identity-checked atomic rename-claim cleanup while holding live directory FDs
          // (so concurrent cross-process GC NEVER touches an active frozen dir); NEVER deletes
          // a pre-existing dir on EEXIST!
          if (vdir && vdirIdentity) {
            try {
              safeRemoveIntegrationResourceSync(vdir, 'verify_frozen_dir', vdirIdentity)
            } catch {}
          }
          if (vidxDir && vidxDirIdentity) {
            try {
              safeRemoveIntegrationResourceSync(vidxDir, 'verify_frozen_index_dir', vidxDirIdentity)
            } catch {}
          }
          if (vdirHoldFd !== null) {
            try {
              closeSync(vdirHoldFd)
            } catch {}
            vdirHoldFd = null
          }
          if (vidxDirHoldFd !== null) {
            try {
              closeSync(vidxDirHoldFd)
            } catch {}
            vidxDirHoldFd = null
          }
          if (vdir) activeFrozenVerifyDirs.delete(vdir)
          if (vidxDir) activeFrozenVerifyDirs.delete(vidxDir)
        }
        result = {
          ...result,
          verified: verification.verified,
          verifiedDigest: verification.verified ? digest : undefined,
          fault: verification.fault,
          reason: verification.reason,
        }
        // R50 P1-09: Only publish verification cache evidence when our own `verify` log is a valid
        // readable regular file (never caching a FIFO/unusable log for future cache hits!).
        if (
          cache &&
          evidence &&
          result.verified &&
          readRegularFileNonBlockingSync(join(folder, 'verify'), 64 * 1024 * 1024).ok
        ) {
          atomic(evidence, JSON.stringify({ attempt: job.attempt, at: Date.now() }))
        }
        }
      }
      result = {
        ...result,
        timings: {
          ...(result.timings ?? {}),
          verifyMs: Math.max(0, Date.now() - tVerify),
        },
      }
    } else {
      result.verified = (result.deniedOps ?? 0) === 0
    }
  }
  return result
}

const activeReverifies = new Set<string>()

export type ReverifyCopyOptions = {
  ctrl?: AbortController
  reserveVerifyMemory?: (miB: number, signal: AbortSignal, key?: string) => Promise<() => void>
  resolveCopyBaselineOffThread?: (
    repo: Repo,
    work: WorkspaceLease,
    expectedDigest: string,
  ) => Promise<{
    snap: ValidatedCopyBaselineSnapshot
    facts: RepoFacts
    preSnap: ReturnType<typeof copySnapshot>
  }>
  runCopyReverifyOffThread?: (args: {
    job: Job
    summary: string
    trustedCopyBaselineSnap: ValidatedCopyBaselineSnapshot
    trustedPreSnap: ReturnType<typeof copySnapshot>
    expectedDigest: string
    signal: AbortSignal
  }) => Promise<{ verifiedOut: Outcome; postDigest?: string }>
}

// P1-05: Strict verify-only recovery EXCLUSIVELY for historical Schema <16 upgraded Copy Writers
// (`needsReverify === true`) — NEVER promotes policy-blocked/failed tasks, and fences against
// concurrent `retry`, `cancel`, `adopt`, `apply`, or GC via full epoch/ref/attempt/lease re-check!
export async function reverifyCopyTask(
  db: Store,
  cfg: Config,
  taskId: string,
  ctrlOrOpts?: AbortController | ReverifyCopyOptions,
) {
  const ctrl = ctrlOrOpts instanceof AbortController ? ctrlOrOpts : ctrlOrOpts?.ctrl
  const reserveVerifyMemory =
    ctrlOrOpts instanceof AbortController ? undefined : ctrlOrOpts?.reserveVerifyMemory
  const resolveCopyBaselineOffThread =
    ctrlOrOpts instanceof AbortController ? undefined : ctrlOrOpts?.resolveCopyBaselineOffThread
  const runCopyReverifyOffThread =
    ctrlOrOpts instanceof AbortController ? undefined : ctrlOrOpts?.runCopyReverifyOffThread
  check(!activeReverifies.has(taskId), 'Reverification already in progress for task')
  activeReverifies.add(taskId)
  const reverifyCtrl = new AbortController()
  const onParentAbort = () => reverifyCtrl.abort(ctrl?.signal.reason ?? Error('Reverification aborted'))
  if (ctrl) {
    if (ctrl.signal.aborted) onParentAbort()
    else ctrl.signal.addEventListener('abort', onParentAbort, { once: true })
  }
  const timeoutMs = Number.isFinite(cfg.timeoutMs) && cfg.timeoutMs > 0 ? cfg.timeoutMs : 1800000
  const timer = setTimeout(() => reverifyCtrl.abort(Error('Reverification timed out')), timeoutMs)
  timer.unref?.()
  let releaseMemory: (() => void) | undefined
  try {
    const t = db.task(taskId)
    check(
      t.work?.kind === 'copy' && t.work.writer && t.expected && t.ref,
      'Reverify requires a preserved Copy Writer with a checkpoint',
    )
    check(
      t.needsReverify === true && t.phase === 'blocked' && !t.verifiedDigest,
      'Task does not require schema-upgrade reverification',
    )
    check(
      !db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", t.id),
      'Task was already applied',
    )
    check(
      !db.row('SELECT 1 FROM attempts WHERE task=? AND closed=0', t.id),
      'Task has an active open attempt',
    )
    check(!db.activeWorkspaceReclaim(t.id), 'Task workspace is under active GC reclaim')
    check(
      db.row('SELECT holder FROM leases WHERE k=?', 'path:' + t.work.path)?.holder === t.id,
      'Missing copy workspace lease',
    )
    const origRun = db.row('SELECT epoch FROM runs WHERE id=?', t.run)
    check(origRun, 'Missing run for task')
    const origRunEpoch: number = origRun.epoch
    const origTaskEpoch = t.epoch
    const origRef = t.ref
    const origExpected = t.expected
    const origWorkIdentity = t.work.identity

    const repo = cfg.repos[t.spec.repo]
    check(repo && repo.write && repo.path === t.work.origin, 'Copy repository grant changed')

    const origJob = db.job(origRef)
    // R36 P1-02/P1-07, R37 P1-04, R38 P1-04, R39 P2-12 & R40 P2-10: Perform BOTH the pre-verify
    // Copy snapshot AND manifest-validated baseline discovery OFF-THREAD (zero synchronous tree
    // hashing on the scheduler thread!), then reuse BOTH snapshots inside `verifyResult()`!
    let baselineSnap: ValidatedCopyBaselineSnapshot
    let freshFacts: RepoFacts
    let preSnap: ReturnType<typeof copySnapshot>
    if (resolveCopyBaselineOffThread) {
      const resolved = await resolveCopyBaselineOffThread(repo, t.work, origExpected)
      baselineSnap = resolved.snap
      freshFacts = resolved.facts
      preSnap = resolved.preSnap
    } else {
      preSnap = copySnapshot(t.work)
      check(preSnap.digest === origExpected, 'Copy workspace changed since original checkpoint')
      baselineSnap = validateCopyBaselineVerifyManifest(t.work.path, repo.path, t.work)
      freshFacts = resolveCopyFactsFromValidatedSnapshot(repo, baselineSnap)
    }
    const reverifyAttempt = 'reverify-' + id()
    // P2-03: Register reverification evidence under GC-managed `integration_artifacts` so
    // `Store.artifactDir()` recognizes it and both sync & async GC reclaim it cleanly after TTL!
    db.exec(
      'INSERT INTO integration_artifacts(id,run,integration_id,command,commit_oid,created) VALUES(?,?,?,?,?,?)',
      reverifyAttempt,
      t.run,
      'reverify:' + t.id,
      JSON.stringify(freshFacts.verify ?? []),
      origExpected,
      Date.now(),
    )
    privateDir(dir(reverifyAttempt))
    const reverifyJob: Job = {
      ...origJob,
      attempt: reverifyAttempt,
      repo,
      facts: freshFacts,
      workspace: t.work,
    }
    let verifiedOut: Outcome
    let postDigest: string | undefined
    let releasePermit: (() => void) | undefined
    try {
      if (reserveVerifyMemory && freshFacts.verifyKind !== 'integrity') {
        releaseMemory = await reserveVerifyMemory(
          cfg.admission.writerMiB,
          reverifyCtrl.signal,
          reverifyAttempt,
        )
      }
      if (runCopyReverifyOffThread) {
        // Hold `maxVerifiers` permit on the scheduler thread and delegate frozen verification +
        // post-snapshot hashing entirely to a Worker thread (R40 P2-10).
        if (freshFacts.verifyKind !== 'integrity') {
          const p = await verifier(
            () => loadCached().cfg.admission.maxVerifiers,
            reverifyCtrl.signal,
          )
          releasePermit = () => p.release()
        }
        const off = await runCopyReverifyOffThread({
          job: reverifyJob,
          summary: t.summary || 'reverify preserved copy workspace',
          trustedCopyBaselineSnap: baselineSnap,
          trustedPreSnap: preSnap,
          expectedDigest: origExpected,
          signal: reverifyCtrl.signal,
        })
        verifiedOut = off.verifiedOut
        postDigest = off.postDigest
      } else {
        verifiedOut = await verifyResult(
          reverifyJob,
          { answer: t.summary || 'reverify preserved copy workspace' },
          reverifyCtrl,
          { trustedCopyBaselineSnap: baselineSnap, trustedPreSnap: preSnap },
        )
      }
    } catch (e) {
      if (reverifyCtrl.signal.aborted) {
        return {
          task: t.id,
          verified: false,
          reason:
            reverifyCtrl.signal.reason instanceof Error
              ? reverifyCtrl.signal.reason.message
              : 'Reverification timed out',
        }
      }
      throw e
    } finally {
      releasePermit?.()
    }
    if (reverifyCtrl.signal.aborted) {
      return {
        task: t.id,
        verified: false,
        reason:
          verifiedOut.reason ??
          (reverifyCtrl.signal.reason instanceof Error
            ? reverifyCtrl.signal.reason.message
            : 'Reverification timed out'),
      }
    }
    if (!verifiedOut.verified || verifiedOut.verifiedDigest !== origExpected) {
      return {
        task: t.id,
        verified: false,
        reason: verifiedOut.reason ?? 'Reverification failed',
      }
    }
    const finalDigest = postDigest ?? copySnapshot(t.work).digest
    check(finalDigest === origExpected, 'WORKSPACE_CHANGED_AFTER_VERIFICATION')

    db.tx(() => {
      const liveRun = db.row('SELECT epoch FROM runs WHERE id=?', t.run)
      const liveTask = db.task(taskId)
      check(
        Boolean(
          liveRun &&
            liveRun.epoch === origRunEpoch &&
            liveTask.phase === 'blocked' &&
            liveTask.needsReverify === true &&
            !liveTask.verifiedDigest &&
            liveTask.epoch === origTaskEpoch &&
            liveTask.ref === origRef &&
            liveTask.expected === origExpected &&
            liveTask.work?.kind === 'copy' &&
            liveTask.work.identity === origWorkIdentity &&
            !db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", liveTask.id) &&
            !db.row('SELECT 1 FROM attempts WHERE task=? AND closed=0', liveTask.id) &&
            !db.activeWorkspaceReclaim(liveTask.id) &&
            db.row('SELECT holder FROM leases WHERE k=?', 'path:' + liveTask.work.path)?.holder ===
              liveTask.id,
        ),
        'Task state changed during reverification',
      )
      liveTask.verifiedDigest = verifiedOut.verifiedDigest
      delete liveTask.needsReverify
      db.persist(liveTask, 'succeeded', 'Reverified preserved copy workspace')
    })
    return {
      task: t.id,
      verified: true,
      verifiedDigest: verifiedOut.verifiedDigest,
    }
  } finally {
    releaseMemory?.()
    clearTimeout(timer)
    ctrl?.signal.removeEventListener('abort', onParentAbort)
    activeReverifies.delete(taskId)
  }
}
