import { parentPort, workerData } from 'node:worker_threads'
import { lstatSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { basename, dirname, join } from 'node:path'
import {
  allocate,
  casMetaFromStat,
  inspect,
  inspectExistingCheckpointSync,
  checkpoint,
  preVerifyExistingCasObject,
  recoverAllocatedWorkspace,
  repairCasObjectFromWorkspace,
  verifyWorkspace,
  ensureFrozenReaderViewSync,
  removeReadOnlyTreeSync,
  statStamp,
  writeAllocReceipt,
  type CasFileMeta,
} from './work.js'
import { setVerifierPidObserver } from './resources.js'
import {
  isTransientFsError,
  probeFileExistsStrict,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import { planFrozenReaderViewDeps } from './sandbox.js'
import {
  preflightVerify,
  resolveCopyBaselineFacts,
  resolveCopyFactsFromValidatedSnapshot,
  resolveFacts,
} from './facts.js'
import {
  copySnapshot,
  validateCopyBaselineVerifyManifest,
  type ValidatedCopyBaselineSnapshot,
} from './copy.js'
import { resolveProject } from './auto.js'
import { readArtifactPage } from './tokens.js'
import { readPartial, type PartialRequest } from './partial.js'
import { inspectCopyGcManifestSync, readRecordedGcInventory, scanCasChangesSync } from './gc.js'
import { check, dir, hash, stable, state } from './paths.js'
import type { Config, Job, Outcome, Repo, WorkspaceLease } from './types.js'
const data = workerData as
  | Job
  | { mode: 'reader-view'; job: Job; effectiveDeps?: string[] }
  | { mode: 'validate-stamps'; stamps: { path: string; stamp: string }[] }
  | { mode: 'resolve-ro-facts'; repo: Repo }
  | {
      mode: 'resolve-rw-facts'
      repo: Repo
      nodeVerify?: string
      workspaceKind?: 'git' | 'copy'
      workspacePath?: string
      workspaceLease?: WorkspaceLease
    }
  | {
      mode: 'resolve-copy-reverify-facts'
      repo: Repo
      work: WorkspaceLease
      expectedDigest?: string
    }
  | {
      mode: 'run-copy-reverify'
      job: Job
      summary: string
      trustedCopyBaselineSnap: ValidatedCopyBaselineSnapshot
      trustedPreSnap: ReturnType<typeof copySnapshot>
      expectedDigest: string
    }
  | {
      mode: 'recover-allocated-workspace'
      repo: Repo
      attemptId: string
      taskId: string
      persistedWorkspace?: WorkspaceLease
    }
  | {
      mode: 'prepare-git-cas-proof'
      workspacePath: string
      strict: boolean
      uncached: { digest: string; entries: { path: string; mode: number }[] }[]
    }
  | {
      mode: 'prepare-git-cas-proof-full'
      dbPath: string
      job: Job
      result: Outcome
    }
  | { mode: 'resolve-roster-facts'; repo: Repo; writer: boolean }
  | {
      mode: 'resolve-roster-check'
      cfg: Config
      requested: string
      cwd?: string
      access: 'ro' | 'rw'
    }
  | { mode: 'verify-workspace'; job: Job }
  | {
      mode: 'load-integrate-checkpoint'
      attemptId: string
      taskNodeId: string
      expected: string
      workspace: Extract<WorkspaceLease, { kind: 'git' }>
    }
  | { mode: 'remove-tree'; path: string }
  | { mode: 'scan-cas-changes'; runsRoot: string }
  | {
      mode: 'inspect-copy-gc-manifest'
      copyDir: string
      work: Extract<WorkspaceLease, { kind: 'copy' }>
    }
  | PartialRequest
  | { mode: 'read-artifact-page'; path: string; cursor: number; tokens: number }
  | { mode: 'inspect-existing-checkpoint'; job: Job; expectedDigest?: string }
  | { mode: 'read-recorded-gc-inventory'; attemptRef?: string }
if (data && typeof data === 'object' && 'mode' in data && data.mode === 'reader-view') {
  const effectiveDeps =
    data.effectiveDeps ?? (data.job.facts ?? resolveFacts(data.job.repo, false)).deps
  const ready = ensureFrozenReaderViewSync(data.job, effectiveDeps)
  let depMounts: { src: string; target: string; venvRoot?: string }[] = []
  let depCacheOverlays: Record<string, boolean> = {}
  let depStamps: { path: string; stamp: string }[] = []
  if (effectiveDeps.length > 0) {
    check(Boolean(ready.depPolicy), 'FROZEN_READER_VIEW_CORRUPT: missing frozen dependency policy')
    const planned = planFrozenReaderViewDeps(
      data.job.repo.path,
      ready.viewPath,
      effectiveDeps,
      ready.depPolicy!,
    )
    depMounts = planned.depMounts
    depCacheOverlays = planned.depCacheOverlays
    depStamps = planned.depStamps
  }
  const view: NonNullable<Job['readerView']> = {
    path: ready.viewPath,
    identity: ready.viewIdentity,
    viewId: ready.viewId,
    genId: ready.genId,
    ...(ready.frozenGit ? { frozenGit: ready.frozenGit } : {}),
    depMounts,
    depCacheOverlays,
    depStamps,
  }
  parentPort!.postMessage({ view, depStamps })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'resolve-ro-facts') {
  parentPort!.postMessage(resolveFacts(data.repo, false))
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'resolve-rw-facts') {
  // R35 P1-01, R38 P1-04 & P2-01: For Copy workspaces with a `workspacePath` (`copies/<task>/work`
  // or explicit lease), perform manifest-validated single-snapshot discovery off the scheduler
  // thread (`resolveCopyBaselineFacts`) so verification commands and `verifyDiscoverySig` derive
  // from ONE manifest-verified pass without blocking the scheduler event loop!
  if (data.workspaceKind === 'copy' && data.workspacePath) {
    const copyWorkPath =
      basename(data.workspacePath) === 'base'
        ? join(dirname(data.workspacePath), 'work')
        : data.workspacePath
    const facts = resolveCopyBaselineFacts(data.repo, copyWorkPath, data.workspaceLease)
    const preflightRoot = join(dirname(copyWorkPath), 'base')
    preflightVerify(facts, data.repo, preflightRoot)
    parentPort!.postMessage(facts)
  } else {
    const rootOverride = data.workspacePath || undefined
    const facts = resolveFacts(data.repo, true, data.nodeVerify, rootOverride, data.workspaceKind)
    preflightVerify(facts, data.repo, data.workspacePath)
    parentPort!.postMessage(facts)
  }
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'resolve-copy-reverify-facts') {
  // R39 P2-12 & R40 P2-10: Off-thread pre-snapshot + single manifest-validated Copy baseline pass!
  const preSnap = copySnapshot(data.work)
  if (data.expectedDigest !== undefined) {
    check(preSnap.digest === data.expectedDigest, 'Copy workspace changed since original checkpoint')
  }
  const snap = validateCopyBaselineVerifyManifest(data.work.path, data.repo.path, data.work)
  const facts = resolveCopyFactsFromValidatedSnapshot(data.repo, snap)
  parentPort!.postMessage({ snap, facts, preSnap })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'run-copy-reverify') {
  // R40 P2-10 & R41 P2-08: Run frozen verification + post-snapshot hashing off the scheduler
  // thread while forwarding verifier child PID registrations back to the scheduler isolate!
  const workerCtrl = new AbortController()
  const onMsg = (m: unknown) => {
    if (m === 'abort') workerCtrl.abort(Error('Reverification timed out'))
  }
  parentPort!.on('message', onMsg)
  setVerifierPidObserver((op, key, pid) => {
    parentPort!.postMessage({ type: 'verifier-pid', op, key, pid })
  })
  try {
    const { verifyResult } = await import('./supervisor.js')
    const verifiedOut = await verifyResult(
      data.job,
      { answer: data.summary },
      workerCtrl,
      {
        trustedCopyBaselineSnap: data.trustedCopyBaselineSnap,
        trustedPreSnap: data.trustedPreSnap,
        skipPermit: true,
      },
    )
    let postDigest: string | undefined
    if (
      !workerCtrl.signal.aborted &&
      verifiedOut.verified &&
      verifiedOut.verifiedDigest === data.expectedDigest
    ) {
      postDigest = copySnapshot(data.job.workspace).digest
    }
    parentPort!.postMessage({ type: 'result', verifiedOut, postDigest })
  } finally {
    setVerifierPidObserver(undefined)
    parentPort!.off('message', onMsg)
  }
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'prepare-git-cas-proof') {
  // R41 P2-12: Off-thread SHA-256 verification and workspace-backed CAS repair (zero synchronous
  // large-object reads on the scheduler thread!).
  const verified: [string, CasFileMeta][] = []
  let failReason: string | undefined
  for (const item of data.uncached) {
    const objPath = join(state, 'objects', item.digest)
    let verifiedMeta = preVerifyExistingCasObject(objPath, item.digest)
    if (!verifiedMeta && data.strict) {
      for (const fe of item.entries) {
        const repaired = repairCasObjectFromWorkspace(
          data.workspacePath,
          fe.path,
          fe.mode,
          item.digest,
        )
        if (repaired) {
          verifiedMeta = repaired
          break
        }
      }
    }
    if (!verifiedMeta) {
      if (data.strict) {
        failReason =
          'CAS_INTEGRITY_FAILED: missing or corrupt checkpoint CAS object ' +
          item.digest.slice(0, 12) +
          ' for ' +
          item.entries[0].path
        break
      }
      continue
    }
    verified.push([item.digest, verifiedMeta])
  }
  parentPort!.postMessage(
    failReason ? { ok: false, reason: failReason, verified } : { ok: true, verified },
  )
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'prepare-git-cas-proof-full') {
  // R43 P2-15: Perform the ENTIRE Git Writer CAS manifest read, canonicalization/hash validation,
  // read-only SQLite `cas_objects` cache check, and cold SHA-256 verification/repair OFF the
  // scheduler event loop in one single bounded worker call!
  const { job, result, dbPath } = data
  const needsStrictWriterVerify =
    job.workspace.writer &&
    !result.prepareFailed &&
    result.fault !== 'environment_changed' &&
    !result.fault &&
    Boolean(result.verified) &&
    (result.deniedOps ?? 0) === 0 &&
    !result.uncertain &&
    Boolean(result.checkpoint)
  const writerVerifyMismatch =
    (job.workspace.writer &&
      !result.prepareFailed &&
      result.fault !== 'environment_changed' &&
      !result.fault &&
      !result.uncertain &&
      Boolean(result.verificationMismatch)) ||
    (needsStrictWriterVerify &&
      (typeof result.verifiedDigest !== 'string' ||
        !/^[0-9a-f]{64}$/.test(result.verifiedDigest) ||
        result.verifiedDigest !== result.checkpoint))
  const strictRequired =
    job.workspace.kind === 'git' && needsStrictWriterVerify && !writerVerifyMismatch
  const proofs: [string, CasFileMeta][] = []
  const finishMsg = (ok: boolean, reason?: string) => {
    parentPort!.postMessage(ok ? { ok: true, proofs } : { ok: false, reason, proofs })
  }
  if (job.workspace.kind !== 'git' || !job.workspace.writer || !result.checkpoint) {
    finishMsg(true)
  } else {
    const changesFile = join(dir(job.attempt), 'changes')
    const ckptFile = join(dir(job.attempt), 'checkpoint')
    let abortedReason: string | undefined
    let skipEntries = false
    if (strictRequired) {
      if (typeof result.checkpoint !== 'string' || !/^[0-9a-f]{64}$/.test(result.checkpoint)) {
        abortedReason = 'CAS_INTEGRITY_FAILED: invalid checkpoint digest format'
      } else if (!probeFileExistsStrict(ckptFile) || !probeFileExistsStrict(changesFile)) {
        abortedReason = 'CAS_INTEGRITY_FAILED: missing checkpoint or changes artifact'
      }
    } else if (!probeFileExistsStrict(changesFile)) {
      skipEntries = true
    }
    if (abortedReason) {
      finishMsg(false, abortedReason)
    } else if (skipEntries) {
      finishMsg(true)
    } else {
      let items: any
      try {
        // R44 P2-17: Use nonblocking regular-file reads (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync`)
        // so a FIFO substituted at `changes` or `checkpoint` fails immediately without hanging!
        const chRead = readRegularFileNonBlockingSync(changesFile, 64 * 1024 * 1024, {
          throwTransient: true,
        })
        if (!chRead.ok) throw Error('unreadable changes artifact: ' + chRead.reason)
        items = JSON.parse(chRead.data.toString('utf8'))
        if (!Array.isArray(items)) throw Error('changes is not an array')
        if (strictRequired) {
          const ckRead = readRegularFileNonBlockingSync(ckptFile, 64 * 1024 * 1024, {
            throwTransient: true,
          })
          if (!ckRead.ok) throw Error('unreadable checkpoint artifact: ' + ckRead.reason)
          const ckpt = JSON.parse(ckRead.data.toString('utf8'))
          const fullRecomputed =
            ckpt &&
            typeof ckpt === 'object' &&
            typeof ckpt.staged === 'string' &&
            Array.isArray(ckpt.files)
              ? hash(stable([ckpt.workspace, ckpt.staged, ckpt.files]))
              : null
          if (
            !ckpt ||
            typeof ckpt !== 'object' ||
            typeof ckpt.staged !== 'string' ||
            ckpt.digest !== result.checkpoint ||
            fullRecomputed !== result.checkpoint ||
            fullRecomputed !== result.verifiedDigest ||
            stable(ckpt.workspace) !== stable(job.workspace) ||
            !Array.isArray(ckpt.files) ||
            typeof ckpt.filesDigest !== 'string' ||
            hash(stable(ckpt.files)) !== ckpt.filesDigest ||
            stable(items) !== stable(ckpt.files)
          ) {
            abortedReason =
              'CAS_INTEGRITY_FAILED: checkpoint manifest, full digest, workspace lease, or changes file do not match'
          }
        }
      } catch (e) {
        if (isTransientFsError(e)) throw e
        if (strictRequired) {
          abortedReason = 'CAS_INTEGRITY_FAILED: corrupt checkpoint changes file: ' + String(e)
        } else {
          skipEntries = true
        }
      }
      if (abortedReason) {
        finishMsg(false, abortedReason)
      } else if (skipEntries) {
        finishMsg(true)
      } else {
        const entriesByDigest = new Map<string, { path: string; mode: number }[]>()
        for (const item of items) {
          if (item?.deleted || item?.directory) continue
          if (
            typeof item?.path !== 'string' ||
            typeof item?.digest !== 'string' ||
            !/^[0-9a-f]{64}$/.test(item.digest) ||
            typeof item?.mode !== 'number'
          ) {
            if (strictRequired) {
              abortedReason =
                'CAS_INTEGRITY_FAILED: invalid checkpoint file entry: ' + String(item?.path ?? '?')
              break
            }
            continue
          }
          const list = entriesByDigest.get(item.digest)
          if (list) list.push({ path: item.path, mode: item.mode })
          else entriesByDigest.set(item.digest, [{ path: item.path, mode: item.mode }])
        }
        if (abortedReason) {
          finishMsg(false, abortedReason)
        } else {
          const roDb = new DatabaseSync(dbPath, { readOnly: true })
          try {
            roDb.exec('PRAGMA busy_timeout=5000')
            const selObj = roDb.prepare(
              'SELECT verified_identity, verified_size, verified_mtime_ns, verified_ctime_ns FROM cas_objects WHERE digest=?',
            )
            for (const [digest, fileEntries] of entriesByDigest) {
              const objPath = join(state, 'objects', digest)
              const st = lstatSync(objPath, { bigint: true, throwIfNoEntry: false })
              let verifiedMeta: CasFileMeta | null = null
              if (st && st.isFile() && !st.isSymbolicLink()) {
                const curMeta = casMetaFromStat(st)
                const existing = selObj.get(digest) as
                  | {
                      verified_identity?: string | null
                      verified_size?: number | null
                      verified_mtime_ns?: string | null
                      verified_ctime_ns?: string | null
                    }
                  | undefined
                if (
                  existing &&
                  existing.verified_identity === curMeta.curId &&
                  Number(existing.verified_size) === curMeta.curSize &&
                  existing.verified_mtime_ns === curMeta.curMtime &&
                  existing.verified_ctime_ns === curMeta.curCtime
                ) {
                  verifiedMeta = curMeta
                } else {
                  verifiedMeta = preVerifyExistingCasObject(objPath, digest)
                }
              }
              if (!verifiedMeta && strictRequired) {
                for (const fe of fileEntries) {
                  const repaired = repairCasObjectFromWorkspace(
                    job.workspace.path,
                    fe.path,
                    fe.mode,
                    digest,
                  )
                  if (repaired) {
                    verifiedMeta = repaired
                    break
                  }
                }
              }
              if (!verifiedMeta) {
                if (strictRequired) {
                  abortedReason =
                    'CAS_INTEGRITY_FAILED: missing or corrupt checkpoint CAS object ' +
                    digest.slice(0, 12) +
                    ' for ' +
                    fileEntries[0].path
                  break
                }
                continue
              }
              proofs.push([digest, verifiedMeta])
            }
          } finally {
            roDb.close()
          }
          finishMsg(!abortedReason, abortedReason)
        }
      }
    }
  }
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'recover-allocated-workspace') {
  // R40 P2-11 & R47 P1-01: Run Copy manifest / Git worktree recovery & persisted-ownership
  // baseline verification off the scheduler thread and outside SQLite!
  parentPort!.postMessage(
    recoverAllocatedWorkspace(data.repo, data.attemptId, data.taskId, data.persistedWorkspace),
  )
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'resolve-roster-facts') {
  parentPort!.postMessage(resolveFacts(data.repo, data.writer))
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'resolve-roster-check') {
  // R35 P2-09: Execute BOTH automatic project resolution (`writerKind`/`gitState`) AND facts
  // discovery off the scheduler thread!
  const resolved = resolveProject(data.cfg, data.requested, data.cwd, data.access)
  const facts = resolveFacts(resolved.repo, data.access === 'rw' || resolved.repo.write)
  parentPort!.postMessage({ ...resolved, facts })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'validate-stamps') {
  const ok = data.stamps.every((s) => statStamp(s.path) === s.stamp)
  parentPort!.postMessage({ ok })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'verify-workspace') {
  verifyWorkspace(data.job)
  parentPort!.postMessage({ ok: true })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'scan-cas-changes') {
  parentPort!.postMessage(scanCasChangesSync(data.runsRoot))
} else if (
  data &&
  typeof data === 'object' &&
  'mode' in data &&
  data.mode === 'inspect-copy-gc-manifest'
) {
  parentPort!.postMessage(inspectCopyGcManifestSync(data.copyDir, data.work))
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'read-partial') {
  parentPort!.postMessage(await readPartial(data))
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'read-artifact-page') {
  parentPort!.postMessage(readArtifactPage(data.path, data.cursor, data.tokens))
} else if (
  data &&
  typeof data === 'object' &&
  'mode' in data &&
  data.mode === 'inspect-existing-checkpoint'
) {
  parentPort!.postMessage(inspectExistingCheckpointSync(data.job, data.expectedDigest))
} else if (
  data &&
  typeof data === 'object' &&
  'mode' in data &&
  data.mode === 'read-recorded-gc-inventory'
) {
  parentPort!.postMessage(readRecordedGcInventory(data.attemptRef))
} else if (
  data &&
  typeof data === 'object' &&
  'mode' in data &&
  data.mode === 'load-integrate-checkpoint'
) {
  // R55 P2-15: Read, decode, JSON-parse, and cryptographically verify up to 64 MiB integration
  // checkpoints completely OFF the scheduler thread (with `O_NONBLOCK | O_NOFOLLOW` FIFO safety)!
  const ckptPath = join(dir(data.attemptId), 'checkpoint')
  const ckRead = readRegularFileNonBlockingSync(ckptPath, 64 * 1024 * 1024, {
    throwTransient: true,
  })
  if (!ckRead.ok) {
    throw Error(
      ckRead.missing
        ? 'Checkpoint artifact missing for writer: ' + data.taskNodeId
        : 'Checkpoint artifact unreadable for writer ' + data.taskNodeId + ': ' + ckRead.reason,
    )
  }
  const ckpt = JSON.parse(ckRead.data.toString('utf8'))
  check(
    ckpt &&
      ckpt.digest === data.expected &&
      stable(ckpt.workspace) === stable(data.workspace) &&
      Array.isArray(ckpt.files),
    'Checkpoint artifact mismatch for writer: ' + data.taskNodeId,
  )
  const filesHash = hash(stable(ckpt.files))
  if (typeof ckpt.filesDigest === 'string') {
    check(
      filesHash === ckpt.filesDigest,
      'Corrupt checkpoint manifest digest for writer: ' + data.taskNodeId,
    )
  }
  parentPort!.postMessage({ base: data.workspace.base, files: ckpt.files, filesHash })
} else if (data && typeof data === 'object' && 'mode' in data && data.mode === 'remove-tree') {
  const viewsRoot = join(state, 'reader-views')
  check(
    dirname(data.path) === viewsRoot &&
      /^(?:\.rm-|\.tmp(?:idx)?-)[0-9a-f-]{36}$/.test(basename(data.path)),
    'Invalid reader-view cleanup path',
  )
  removeReadOnlyTreeSync(data.path)
  parentPort!.postMessage({ ok: true })
} else {
  const job = data as Job
  if (job.workspace.kind === 'preparing') {
    const live = inspect(job.repo, job.repo.path, false)
    if (live.identity !== job.workspace.identity) throw Error('Source identity changed')
    const lease = allocate(job.repo, job.task, true)
    // R36 P1-05: Persist durable allocation receipt before returning so crash or SQLite busy
    // timeout during ownership commit can ALWAYS recover `lease` without orphaning or reallocating!
    if (typeof job.attempt === 'string' && job.attempt) {
      writeAllocReceipt(job.attempt, job.task, lease)
    }
    parentPort!.postMessage(lease)
  } else {
    verifyWorkspace({ ...job, expected: undefined, unlaunchedBaseline: undefined })
    parentPort!.postMessage(checkpoint(job))
  }
}
