import { WaitHub } from './wait.js'
import { authorized } from './fingerprints.js'
import {
  Admission,
  advanceAgedCursorsOnAdmit,
  arbitrateAgedPriorities,
  buildPendingClassCache,
  canDiscoverWriterPriority,
  createAgeProbeCursors,
  createClassScanState,
  createFairState,
  discoverClassPriority,
  effectiveMemoryHeadroom,
  interleaveRunnableClasses,
  patchPendingClassCacheDelta,
  patchPendingClassCacheOnAdmit,
  reconcileClassScanAfterAdmit,
  recordAdmitted,
  selectFirstTurn,
  setNextAgedClass,
  unpinFailedAgedCandidate,
  writerSlotLimit,
  type AccessClass,
  type AgedPriorityEval,
  type BackfillPriority,
  type FairPendingItem,
  type PendingClassCache,
  type PulledCandidate,
} from './admission.js'
import { HostManager, emptyGroup, isValidHostGroup } from './host-manager.js'
import { resolveProject } from './auto.js'
import { grants, repoAllowsSource, resolvedRepoSources } from './project.js'
import { computeFastRwEnvSig, computeVerifyDiscoverySig } from './facts.js'
import {
  isTransientDbError,
  isTransientFsError,
  probeFileExistsStrict,
  readRegularFileNonBlockingSync,
} from './profiles.js'
import {
  applyCopy,
  recoverCopyApplies,
  type copySnapshot,
  type ValidatedCopyBaselineSnapshot,
} from './copy.js'
import { reverifyCopyTask } from './supervisor.js'
import { integrateRun, reconcileIntegration, recoverIntegrations } from './integrate.js'
import { recoverGcReclaims, restoreQuarantinedForRetryAsync, runGcAsync } from './gc.js'
import {
  measureVerifyCharges,
  MemoryMonitor,
  reconfirmVerifyCharges,
  registerVerifierPid,
  unregisterVerifierPid,
  verifierCgroupBounds,
  type Charge,
} from './resources.js'
import {
  CasStatMutatedError,
  Store,
  type ReaderHostFeasibilityCache,
  type ReaderPlacementAssessment,
  type SimulatedReservation,
  type SweepDomainHostCache,
  type Task,
} from './storage/store.js'
import {
  BackoffReopenTracker,
  ReaderViewCoordinator,
  RoFactsCache,
  WarmupReopenTracker,
  readerViewPlanKey,
  resolveRoFactsForTick,
  type CachedReaderViewPlan,
  type RoFactsTickCacheEntry,
} from './scheduler-caches.js'
import { VERSION } from './version.js'
import { workerData, parentPort, Worker } from 'node:worker_threads'
import { closeSync, existsSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { execFile } from 'node:child_process'
import { promisify, transferableAbortController } from 'node:util'
import { MAX_PARTIAL_BYTES, type PartialRequest } from './partial.js'
import { setTimeout as sleep } from 'node:timers/promises'
import {
  atomic,
  atomicFast,
  prepareFailure,
  hash,
  id,
  check,
  dir,
  err,
  privateDir,
  state,
  portable,
  stable,
} from './paths.js'
import {
  Router,
  loadCached,
  subscribe,
  save,
  change,
  discover,
  mergeDiscovered,
} from './registry.js'
import {
  inspect,
  verifyWorkspace,
  kernelLock,
  overlap,
  removeAllocReceipt,
  resources,
  readerViewId,
  type CasFileMeta,
  type ExistingCheckpointInspection,
  type RecoveredAllocation,
} from './work.js'
import {
  ENGINE_CAPABILITIES,
  callerMeta,
  gcOptions,
  requests,
  type Config,
  type Job,
  type PersistedCaller,
  type WorkspaceLease,
  type RepoFacts,
  type Roster,
  type Submit,
  type Outcome,
  type Repo,
  type Endpoint,
} from './types.js'
import { sanitizePathText } from './caller.js'
import { host, unit } from './pool.js'
import { profileKey, ProfileBusy } from './profiles.js'
import { probeProfile, quotaKey, accountKey } from './quota.js'
const exec = promisify(execFile)
const port = parentPort!
const db = new Store(join(state, 'omen.db'))
let current = loadCached(),
  router = new Router(current.cfg)
const memoryMonitor = new MemoryMonitor()
const manager = new HostManager(db, schedule, () => memoryMonitor.invalidate())
const waits = new WaitHub(db, reply)
const partialReads = new Map<string, AbortController>()
db.onEvent = (run) => waits.notify(run)
const overrides = new Map<string, Record<string, string[]>>()
const liveSessions = new Set<string>()
const launching = new Set<string>()
const verifyCharges = new Map<string, { charge: Charge; key?: string }>()
const fairState = createFairState()
const classScan = createClassScanState()
const rwAgeCursors = createAgeProbeCursors()
const roAgeCursors = createAgeProbeCursors()
let cachedVerify: { charges: Charge[]; sampledAt: number } | undefined
let roPendingCache: PendingClassCache | undefined
let rwPendingCache: PendingClassCache | undefined
let pressureTimer: NodeJS.Timeout | undefined

function activeVerifyCharges(): Charge[] {
  return measureVerifyCharges(verifyCharges.values())
}

async function reserveVerifyMemory(
  miB: number,
  signal: AbortSignal,
  key?: string,
): Promise<() => void> {
  const token = id()
  const deadline = Date.now() + Math.min(current.cfg.timeoutMs, 120000)
  for (;;) {
    signal.throwIfAborted()
    // Coherently refresh both host measurements and global/daemon-cgroup availability together.
    // Evaluate verifier pressure against host PSI + MemAvailable + verifier cgroup bounds ONLY
    // (never worker-only app.slice headroom when omend runs in an unrelated scope).
    const { charges: preCharges, idle } = manager.reconcile(current.cfg.admission, true)
    const preVerify = activeVerifyCharges()
    const l = current.cfg.admission
    const snap = memoryMonitor.sample(l.hostReserveMiB, true)
    const cgBounds = verifierCgroupBounds()
    const allCharges = [
      ...manager.reconfirmAfterGlobalSample(preCharges),
      ...reconfirmVerifyCharges(preVerify, verifyCharges.values()),
    ]
    const headroom = effectiveMemoryHeadroom(
      l,
      allCharges,
      snap.availableMiB,
      cgBounds.sharedHeadroomMiB,
      cgBounds.privateHeadroomMiB,
      Infinity,
      {
        sharedLimitMiB: cgBounds.sharedLimitMiB,
        daemonPrivateLimitMiB: cgBounds.privateLimitMiB,
      },
    )
    const verifierPressureRed =
      snap.psiRed ||
      snap.availableMiB - l.hostReserveMiB <= 0 ||
      cgBounds.sharedHeadroomMiB <= 0 ||
      cgBounds.privateHeadroomMiB <= 0
    if (!verifierPressureRed && miB <= headroom.effectiveRemaining) {
      verifyCharges.set(token, {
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
      cachedVerify = undefined
      memoryMonitor.invalidate()
      return () => {
        verifyCharges.delete(token)
        cachedVerify = undefined
        memoryMonitor.invalidate()
        schedule()
      }
    }
    if (idle.length) manager.drain(idle[0])
    check(
      Date.now() < deadline,
      'Insufficient host memory headroom for integration verification (need ' +
        miB +
        ' MiB within workerBudgetMiB=' +
        String(l.workerBudgetMiB) +
        ', hostReserveMiB=' +
        l.hostReserveMiB +
        ')',
    )
    await sleep(150, undefined, { signal })
  }
}
function allowed(j: Job) {
  if (j.workspace.writer && !ENGINE_CAPABILITIES[j.endpoint.engine].writable) return false
  return authorized(current.cfg, j)
}
const probing = new Map<string, number>()
function monitorQuotas(force = false) {
  const groups = new Map<string, { repo: Repo; endpoints: Map<string, Endpoint> }>()
  for (const repo of Object.values(current.cfg.repos)) {
    if (!repo.network) continue
    for (const source of resolvedRepoSources(current.cfg, repo)) {
      const e = current.cfg.sources[source]
      if (!e?.enabled || e.quota !== 'native' || e.engine === 'gemini' || e.engine === 'opencode')
        continue
      const k = profileKey(repo, e)
      const group = groups.get(k) ?? { repo, endpoints: new Map<string, Endpoint>() }
      group.endpoints.set(quotaKey(repo, e), e)
      groups.set(k, group)
    }
  }
  for (const [key, group] of groups) {
    const next = probing.get(key) ?? 0
    if (next === Infinity || (!force && next > Date.now())) continue
    probing.set(key, Infinity)
    const endpoints = [...group.endpoints.values()]
    let retry = 60000
    void probeProfile(group.repo, endpoints)
      .then((values) =>
        db.tx(() => {
          values.forEach((q, i) => db.updateQuota(group.repo, endpoints[i], q))
        }),
      )
      .catch((error) => {
        if (error instanceof ProfileBusy) retry = 15000
        else console.error('Quota unavailable for ' + endpoints[0].engine)
      })
      .finally(() => {
        probing.set(key, Date.now() + retry)
        schedule()
      })
  }
}
function refresh(strict = false) {
  try {
    const s = loadCached()
    if (s.rev !== current.rev) {
      current = s
      router = new Router(s.cfg)
      roFacts.invalidateAll()
      rwFacts.invalidateAll()
      monitorQuotas()
      manager.notifyPolicyChanged()
      for (const { job } of db.outstanding()) if (!allowed(job)) stop(job)
      schedule()
    }
  } catch (e) {
    if (strict) throw Error('REGISTRY_LOAD_FAILED: ' + err(e))
    console.error('Registry retained:', err(e))
  }
}
subscribe(refresh)
// R45 P1-03: Nonblocking regular-file metadata readers for scheduler thread (`O_NONBLOCK |
// O_NOFOLLOW` + `fstatSync` regular-file check) so a FIFO at `cgroup`/`owner`/`result`/`job`
// can NEVER block the scheduler event loop!
function readSmallTextNonBlocking(p: string, maxBytes = 64 * 1024): string {
  const r = readRegularFileNonBlockingSync(p, maxBytes, { throwTransient: true })
  check(r.ok, r.ok ? '' : 'Unreadable metadata file ' + p + ': ' + r.reason)
  return r.data.toString('utf8')
}
function readJsonNonBlocking<T = any>(p: string, maxBytes = 64 * 1024 * 1024): T {
  const r = readRegularFileNonBlockingSync(p, maxBytes, { throwTransient: true })
  check(r.ok, r.ok ? '' : 'Unreadable JSON metadata file ' + p + ': ' + r.reason)
  return JSON.parse(r.data.toString('utf8')) as T
}
function stop(j: Job) {
  try {
    privateDir(dir(j.attempt))
    // R45 P1-03: `atomicFast` writes a fresh `wx` temp file and renames over `stop`, NEVER
    // opening an existing FIFO at `stop`!
    atomicFast(join(dir(j.attempt), 'stop'), 'stop')
  } catch (e) {
    // R44 P1-05: Never allow a read-only attempt directory (`EACCES`/`EROFS`) to block sending
    // socket cancellation to a live running host (`manager.cancelOnly` / `manager.dispatch`)!
    if (isTransientFsError(e)) throw e
  }
}
function isWriterBaselineDriftError(msg: string): boolean {
  return (
    msg.includes('UNVERIFIABLE_ALLOCATION') ||
    msg.includes('COPY_BASELINE_CORRUPT') ||
    msg.includes('COPY_BASELINE_MISSING') ||
    msg.includes('COPY_BASELINE_INVALID') ||
    msg.includes('WRITER_GIT_STATE_CHANGED')
  )
}
function unstarted(j: Job, e: unknown) {
  const result = prepareFailure(e)
  try {
    atomic(join(dir(j.attempt), 'result'), JSON.stringify(result))
  } catch (writeErr) {
    // R46 P1-07: Rethrow transient FS errors for retry, but on permanent attempt-dir write
    // errors (`EROFS`/`EACCES`), settle directly in SQLite so reservations/leases refund cleanly!
    if (isTransientFsError(writeErr)) throw writeErr
    if (db.cancelProvenUnstartedAttempt(j, result.reason ?? err(e), current.cfg, false)) {
      schedule()
      return
    }
    if (db.finish(j, result, current.cfg)) {
      schedule()
      return
    }
    throw writeErr
  }
  db.finish(j, result, current.cfg)
  schedule()
}
function empty(j: Job) {
  const p = join(dir(j.attempt), 'cgroup')
  if (!probeFileExistsStrict(p)) return false
  const raw = readSmallTextNonBlocking(p).trim()
  if (!isValidHostGroup(host(j), raw)) return false
  return emptyGroup(host(j), raw)
}
// R42 P1-05, R43 P1-06, R44 P1-04 & R45 P1-02/P1-03: Classify writer process-tree status using
// nonblocking reads of attempt `cgroup`, host `owner` / persisted `group_id`, or confirmed dead
// host state, validating `isValidHostGroup()` BEFORE calling `emptyGroup()`!
function writerTreeEmptyState(j: Job): 'empty' | 'active' | 'unknown' {
  const hostId = host(j)
  const readGroupFileSafe = (p: string): string | undefined => {
    if (!probeFileExistsStrict(p)) return undefined
    try {
      return readSmallTextNonBlocking(p)
    } catch (e) {
      if (isTransientFsError(e)) throw e
      return undefined
    }
  }
  const probeGroupStr = (raw: string | null | undefined): 'empty' | 'active' | undefined => {
    const trimmed = typeof raw === 'string' ? raw.trim() : ''
    if (!isValidHostGroup(hostId, trimmed)) return undefined
    try {
      return emptyGroup(hostId, trimmed) ? 'empty' : 'active'
    } catch (e) {
      if (isTransientFsError(e)) throw e
      return undefined
    }
  }
  const cgSt = probeGroupStr(readGroupFileSafe(join(dir(j.attempt), 'cgroup')))
  if (cgSt) return cgSt
  const ownSt = probeGroupStr(readGroupFileSafe(join(dir(hostId), 'owner')))
  if (ownSt) return ownSt
  const hRow = j.hostId
    ? (db.row('SELECT state, group_id FROM hosts WHERE id=?', j.hostId) as
        | { state: string; group_id: string | null }
        | undefined)
    : undefined
  const dbSt = probeGroupStr(hRow?.group_id)
  if (dbSt) return dbSt
  // R46 P1-02: Never treat `hosts.state === 'dead'` with `group_id = NULL` (e.g. retired due to
  // malformed/empty `owner` marker) as proof that the writer process tree has exited!
  return 'unknown'
}
// R42 P1-02: Persist updated `result` artifact without discarding measured billing/feedback on
// permanent write errors (e.g. read-only attempt directory); rethrow transient FS errors for retry.
function persistUpdatedResultGuarded(folder: string, result: Outcome): void {
  try {
    atomic(join(folder, 'result'), JSON.stringify(result))
  } catch (writeErr) {
    if (isTransientFsError(writeErr)) throw writeErr
    result.uncertain = true
    result.checkpoint = undefined
    result.reason =
      (result.reason ? result.reason + '; ' : '') +
      'RESULT_WRITE_FAILED: ' +
      err(writeErr).slice(0, 200)
  }
}
// R40 P1-01: Only the seed attempt (`j.hostId === j.attempt`) is launched directly by `launch(j)`
// before `owner`/`group_id` exists; multiplexed sibling readers (`j.hostId !== j.attempt`) are
// NEVER executed until their disk job is written and `submit` is sent over the synced host socket!
function attemptHostSpawning(j: Job): boolean {
  return Boolean(j.hostId && j.hostId === j.attempt && manager.isHostSpawning(j.hostId))
}
function workspaceWorker<T>(
  payload:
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
    | PartialRequest
    | { mode: 'read-artifact-page'; path: string; cursor: number; tokens: number }
    | { mode: 'inspect-existing-checkpoint'; job: Job; expectedDigest?: string },
) {
  return new Promise<T>((resolve, reject) => {
    const signal = 'mode' in payload && payload.mode === 'read-partial' ? payload.signal : undefined
    signal?.throwIfAborted()
    const worker = new Worker(new URL('./snapshot-worker.js', import.meta.url), {
      workerData: payload,
      transferList: signal ? [signal] : [],
    })
    if (signal) {
      // Also interrupt CPU-bound parsing/tokenization if the worker cannot handle the signal.
      const cancel = () => { void worker.terminate() }
      signal.addEventListener('abort', cancel, { once: true })
      worker.once('exit', () => signal.removeEventListener('abort', cancel))
    }
    worker.once('message', resolve)
    worker.once('error', reject)
    worker.once('exit', (code) => reject(Error('Missing workspace result ' + code)))
  })
}
function runAbortableCopyReverifyWorker(args: {
  job: Job
  summary: string
  trustedCopyBaselineSnap: ValidatedCopyBaselineSnapshot
  trustedPreSnap: ReturnType<typeof copySnapshot>
  expectedDigest: string
  signal: AbortSignal
}): Promise<{ verifiedOut: Outcome; postDigest?: string }> {
  return new Promise((resolve, reject) => {
    if (args.signal.aborted) {
      reject(args.signal.reason ?? Error('Reverification aborted'))
      return
    }
    const worker = new Worker(new URL('./snapshot-worker.js', import.meta.url), {
      workerData: {
        mode: 'run-copy-reverify',
        job: args.job,
        summary: args.summary,
        trustedCopyBaselineSnap: args.trustedCopyBaselineSnap,
        trustedPreSnap: args.trustedPreSnap,
        expectedDigest: args.expectedDigest,
      },
    })
    let settled = false
    let killTimer: NodeJS.Timeout | undefined
    const cleanup = () => {
      args.signal.removeEventListener('abort', onAbort)
      if (killTimer) clearTimeout(killTimer)
      unregisterVerifierPid(args.job.attempt)
    }
    const onAbort = () => {
      try {
        worker.postMessage('abort')
      } catch {}
      killTimer = setTimeout(() => {
        void worker.terminate()
      }, 5000)
      killTimer.unref?.()
    }
    args.signal.addEventListener('abort', onAbort, { once: true })
    // R41 P2-08: Receive live verifier PID notifications from the off-thread worker so the
    // scheduler's `measureVerifyCharges()` tracks actual verifier memory accurately!
    const onMsg = (msg: any) => {
      if (msg && msg.type === 'verifier-pid') {
        if (msg.op === 'register' && typeof msg.pid === 'number') {
          registerVerifierPid(String(msg.key), msg.pid)
        } else {
          unregisterVerifierPid(String(msg.key))
        }
        return
      }
      if (settled) return
      settled = true
      worker.off('message', onMsg)
      cleanup()
      resolve(
        msg && msg.type === 'result'
          ? { verifiedOut: msg.verifiedOut, postDigest: msg.postDigest }
          : msg,
      )
    }
    worker.on('message', onMsg)
    worker.once('error', (e) => {
      if (settled) return
      settled = true
      worker.off('message', onMsg)
      cleanup()
      reject(e)
    })
    worker.once('exit', (code) => {
      if (settled) return
      settled = true
      worker.off('message', onMsg)
      cleanup()
      reject(
        args.signal.aborted
          ? (args.signal.reason ?? Error('Reverification aborted'))
          : Error('Missing reverify worker result ' + code),
      )
    })
  })
}
const MAX_VERIFY_WORKERS = 4
let activeVerifyWorkers = 0
const verifyWorkerWaiters: (() => void)[] = []
async function runBoundedVerifyWorker<T>(
  payload:
    | Job
    | { mode: 'reader-view'; job: Job; effectiveDeps?: string[] }
    | { mode: 'verify-workspace'; job: Job }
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
    | PartialRequest
    | { mode: 'read-artifact-page'; path: string; cursor: number; tokens: number }
    | { mode: 'inspect-existing-checkpoint'; job: Job; expectedDigest?: string },
): Promise<T> {
  while (activeVerifyWorkers >= MAX_VERIFY_WORKERS) {
    await new Promise<void>((r) => verifyWorkerWaiters.push(r))
  }
  activeVerifyWorkers++
  try {
    return await workspaceWorker<T>(payload)
  } finally {
    activeVerifyWorkers--
    const next = verifyWorkerWaiters.shift()
    if (next) next()
  }
}
async function verifyWorkspaceOffThread(j: Job): Promise<void> {
  await runBoundedVerifyWorker<{ ok: true }>({ mode: 'verify-workspace', job: j })
}
// R30 P2-05 & R31-R33: Cross-tick read-only & writer facts caches (both off-thread with bounded
// nonblocking fast signatures, fingerprint-scoped invalidation, and generation-scoped warmup reopen
// tracking) plus generation-fenced reader-view coordinator.
const warmupTracker = new WarmupReopenTracker()
const rwWarmupTracker = new WarmupReopenTracker()
const roFacts = new RoFactsCache({
  ttlMs: 2000,
  uncacheableTtlMs: 1000,
  resolveOffThread: (repo) =>
    runBoundedVerifyWorker<RepoFacts>({ mode: 'resolve-ro-facts', repo }),
  onSettled: (key, gen) => {
    warmupTracker.noteSettled(key, gen)
    schedule()
  },
})
const parseRwFactsArg = (
  arg?: string,
): {
  nodeVerify?: string
  workspaceKind?: 'git' | 'copy'
  workspacePath?: string
  workspaceLease?: WorkspaceLease
} => {
  if (!arg) return {}
  if (arg.startsWith('{')) {
    try {
      const p = JSON.parse(arg)
      return {
        nodeVerify: typeof p.v === 'string' && p.v ? p.v : undefined,
        workspaceKind: p.k === 'copy' || p.k === 'git' ? p.k : undefined,
        workspacePath: typeof p.p === 'string' && p.p ? p.p : undefined,
        workspaceLease: p.l && typeof p.l === 'object' ? (p.l as WorkspaceLease) : undefined,
      }
    } catch {}
  }
  return { nodeVerify: arg }
}
// R36 P1-03 & R38 P2-01: Build workspace-specific writer facts cache key/arg for retained writers
// with ZERO synchronous baseline file hashing on the scheduler thread! Full Copy manifest byte
// validation runs off-thread inside bounded `resolve-rw-facts` workers!
function rwFactsSpecForTask(t: Task): { cacheKey: string; arg: string } {
  if (t.work?.writer && t.work.kind !== 'preparing') {
    const workspaceKind: 'git' | 'copy' = t.work.kind === 'copy' ? 'copy' : 'git'
    const arg = JSON.stringify({
      v: t.node.verify ?? '',
      k: workspaceKind,
      p: t.work.path,
      ...(workspaceKind === 'copy' ? { l: t.work } : {}),
    })
    return { cacheKey: t.spec.repo + ':rw:' + hash(arg), arg }
  }
  const arg = JSON.stringify({ v: t.node.verify ?? '' })
  return { cacheKey: t.spec.repo + ':rw:' + (t.node.verify ?? ''), arg }
}
const rwFacts = new RoFactsCache({
  ttlMs: 2000,
  uncacheableTtlMs: 1000,
  computeSig: (repo, arg) => {
    const p = parseRwFactsArg(arg)
    // Fast stat-only metadata signature against `<copyDir>/base` (ZERO synchronous content hashing!)
    const sigRoot =
      p.workspaceKind === 'copy' && p.workspacePath
        ? join(dirname(p.workspacePath), 'base')
        : p.workspacePath
    return computeFastRwEnvSig(repo, p.nodeVerify, sigRoot)
  },
  resolveOffThread: (repo, arg) => {
    const p = parseRwFactsArg(arg)
    return runBoundedVerifyWorker<RepoFacts>({
      mode: 'resolve-rw-facts',
      repo,
      nodeVerify: p.nodeVerify,
      workspaceKind: p.workspaceKind,
      workspacePath: p.workspacePath,
      workspaceLease: p.workspaceLease,
    })
  },
  onSettled: (key, gen) => {
    rwWarmupTracker.noteSettled(key, gen)
    schedule()
  },
})
const backoffTracker = new BackoffReopenTracker(schedule)
// R36 P2-14 & R37 P1-02: Per-attempt retry deadline so transient errors in `inspectAttempt()`
// actually delay retries across immediate sibling ticks. Normal retries allow cancellation/
// revocation to bypass immediately, while unresolved ownership retries (`ownershipRetryAttempts`)
// preserve the 250ms delay to avoid tight I/O spin loops during cancellation!
const attemptRetryNotBefore = new Map<string, number>()
const ownershipRetryAttempts = new Set<string>()
function scheduleBackoff(ms: number, cls?: AccessClass) {
  backoffTracker.schedule(ms, cls)
}
function deferAttemptRetry(
  attemptId: string,
  cls: AccessClass,
  ms = 250,
  preserveDelayOnCancel = false,
) {
  const delay = Math.max(50, Math.min(15000, Math.ceil(ms)))
  attemptRetryNotBefore.set(attemptId, Date.now() + delay)
  if (preserveDelayOnCancel) ownershipRetryAttempts.add(attemptId)
  else ownershipRetryAttempts.delete(attemptId)
  backoffTracker.schedule(delay + 10, cls)
}
const readerViewCoordinator = new ReaderViewCoordinator({
  buildView: (j, effectiveDeps) =>
    runBoundedVerifyWorker<CachedReaderViewPlan>({
      mode: 'reader-view',
      job: j,
      effectiveDeps,
    }),
  validateStampsOffThread: (stamps) =>
    runBoundedVerifyWorker<{ ok: boolean }>({
      mode: 'validate-stamps',
      stamps,
    }).then((r) => Boolean(r?.ok)),
})
async function inspectAttempt(row: any) {
  const j: Job = row.job,
    a = j.attempt,
    folder = dir(a)
  if (launching.has(a)) return
  const retryAt = attemptRetryNotBefore.get(a)
  if (retryAt !== undefined) {
    if (Date.now() < retryAt) {
      let bypass = false
      if (!ownershipRetryAttempts.has(a)) {
        try {
          const lt = db.task(j.task)
          bypass = lt.phase === 'cancelling' || lt.phase === 'blocked' || !allowed(j)
        } catch {
          bypass = false
        }
      }
      if (!bypass) {
        scheduleBackoff(retryAt - Date.now() + 10, j.workspace.writer ? 'rw' : 'ro')
        return
      }
    }
    attemptRetryNotBefore.delete(a)
    ownershipRetryAttempts.delete(a)
  }
  launching.add(a)
  try {
    // R35 P1-04: Perform attempt-directory setup and task lookup INSIDE the error boundary so
    // operational FS errors never become unhandled rejections terminating the scheduler worker!
    const t = db.task(j.task)
    if (t.phase === 'reconcile') return
    privateDir(folder)
    // Round 21 P1-03: Clean up any stranded unstarted attempt on an already-blocked task cleanly
    // without creating a tight retry loop.
    if (t.phase === 'blocked' || t.phase === 'cancelled') {
      const isProvenUnstarted = db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)
      if (isProvenUnstarted) {
        // R37 P1-02/P1-03 & R38 P1-01/P1-05: Atomically persist recovered ownership AND close the
        // blocked/cancelled preparing attempt in ONE transaction (removing receipt only after commit!),
        // deferring on transient errors and escalating unverifiable allocations to `reconcile`!
        let recoveredWork: WorkspaceLease | undefined
        let hasReceipt = false
        if (row.state === 'preparing' && !(t.work && t.work.writer && t.work.kind !== 'preparing')) {
          try {
            const rec = await runBoundedVerifyWorker<RecoveredAllocation>({
            mode: 'recover-allocated-workspace',
            repo: j.repo,
            attemptId: a,
            taskId: j.task,
          })
            if (rec.state === 'unverifiable') {
              db.uncertain(j, 'UNVERIFIABLE_ALLOCATION: ' + rec.reason + ' (' + rec.path + ')')
              schedule()
              return
            }
            if (rec.state === 'found') {
              recoveredWork = rec.workspace
              hasReceipt = rec.hasReceipt
            }
          } catch (e) {
            if (isTransientFsError(e) || isTransientDbError(e)) {
              deferAttemptRetry(a, 'rw', 250, true)
              return
            }
            throw e
          }
        }
        if (
          db.blockIncompatibleAttempt(
            j,
            t.reason ?? 'Closed stranded unstarted attempt',
            recoveredWork,
          )
        ) {
          if (hasReceipt) removeAllocReceipt(a)
          schedule()
        }
        return
      }
      // R39 P1-05 & R40 P1-03/P1-04: Handle inactive (`blocked`/`cancelled`) attempts with launch
      // evidence explicitly via process-tree emptiness check + final writer checkpoint + durable
      // result settlement, cancellation-only control, or reconciliation — never leaving capacity
      // stuck, retry blocked, or writer `t.expected` stale!
      if (probeFileExistsStrict(join(folder, 'result'))) {
        const result: Outcome = readJsonNonBlocking<Outcome>(join(folder, 'result'))
        if (j.workspace.writer && !result.prepareFailed && result.fault !== 'environment_changed') {
          const treeState = writerTreeEmptyState(j)
          if (treeState === 'active') {
            setTimeout(schedule, 75)
            return
          }
          if (treeState === 'unknown') {
            // R42 P1-05: Missing cgroup/host process-tree metadata -> settle durable outcome as
            // uncertain into `reconcile` instead of polling every 75ms forever!
            result.uncertain = true
            result.checkpoint = undefined
            result.reason =
              (result.reason ? result.reason + '; ' : '') +
              'MISSING_WRITER_CGROUP: cannot verify writer process tree exited'
            persistUpdatedResultGuarded(folder, result)
            if (db.settleInactiveAttempt(j, result, current.cfg)) schedule()
            return
          }
          // R50 P1-05/P1-06/P1-07/P2-11/P2-12 & R51 P1-02: Inspect existing durable checkpoint
          // artifacts OFF-THREAD before running `checkpoint(j)` on inactive (`blocked`/`cancelled`)
          // writers too — never overwriting an existing checkpoint, trusting corrupt/partial
          // artifacts, or re-entering `checkpoint(j)` after `checkpointCorrupt` was already recorded!
          if (result.checkpointCorrupt) {
            result.uncertain = true
            result.checkpoint = undefined
          } else {
            try {
              const existingCkpt = await runBoundedVerifyWorker<ExistingCheckpointInspection>({
                mode: 'inspect-existing-checkpoint',
                job: j,
                expectedDigest: result.checkpoint,
              })
              if (existingCkpt.state === 'valid') {
                result.checkpoint = existingCkpt.digest
                result.changes = existingCkpt.paths
              } else if (existingCkpt.state === 'corrupt') {
                result.uncertain = true
                result.checkpoint = undefined
                result.checkpointCorrupt = true
                result.reason =
                  (result.reason ? result.reason + '; ' : '') + existingCkpt.reason.slice(0, 400)
              } else {
                const snap = await runBoundedVerifyWorker<{ digest: string; paths: string[] }>(j)
                result.checkpoint = snap.digest
                result.changes = snap.paths
              }
            } catch (ckptErr) {
              if (isTransientFsError(ckptErr) || isTransientDbError(ckptErr)) throw ckptErr
              // R41 P1-02: Permanent checkpoint failure preserves durable billing & throttle
              // feedback by marking `result.uncertain = true` and settling into `reconcile`!
              result.uncertain = true
              result.checkpoint = undefined
              result.reason =
                (result.reason ? result.reason + '; ' : '') +
                'CHECKPOINT_FAILED: ' +
                err(ckptErr).slice(0, 400)
            }
            persistUpdatedResultGuarded(folder, result)
          }
        }
        if (db.settleInactiveAttempt(j, result, current.cfg)) schedule()
        return
      }
      stop(j)
      if (manager.cancelOnly(j)) return
      if (probeFileExistsStrict(join(folder, 'result'))) {
        schedule()
        return
      }
      if (db.isJobProvenUnstarted(j) && !attemptHostSpawning(j)) {
        if (db.blockIncompatibleAttempt(j, t.reason ?? 'Closed stranded unstarted attempt')) {
          schedule()
        }
        return
      }
      db.uncertain(j, 'Inactive task attempt had launch evidence; stopped for reconciliation')
      schedule()
      return
    }
    if (row.state === 'preparing') {
      // R35 P1-05, R36 P1-05, R37 P1-02/P1-03 & R38 P1-05: ALWAYS resolve durable allocation
      // ownership BEFORE closing for cancellation, revocation, or resume incompatibility;
      // escalate existing-but-unverifiable allocations to `reconcile` (NEVER treat as absent!).
      let hasPersistedOwnership = Boolean(t.work && t.work.writer && t.work.kind !== 'preparing')
      let allocatedWork: WorkspaceLease | undefined = hasPersistedOwnership ? t.work! : undefined
      if (hasPersistedOwnership) {
        removeAllocReceipt(a)
        // R47 P1-01: A crash between `recordAllocatedWorkspace()` and `db.prepared()` leaves a
        // preparing attempt with persisted ownership but NO checkpoint yet (`row.state === 'preparing'`).
        // Re-verify the unlaunched Copy/Git baseline off-thread BEFORE allowing first dispatch!
        try {
          const rec = await runBoundedVerifyWorker<RecoveredAllocation>({
            mode: 'recover-allocated-workspace',
            repo: j.repo,
            attemptId: a,
            taskId: j.task,
            persistedWorkspace: allocatedWork,
          })
          if (rec.state !== 'found') {
            db.uncertain(
              j,
              'UNVERIFIABLE_ALLOCATION: ' +
                (rec.state === 'unverifiable'
                  ? rec.reason + ' (' + rec.path + ')'
                  : 'Persisted workspace missing before launch'),
            )
            schedule()
            return
          }
          allocatedWork = rec.workspace
        } catch (e) {
          if (isTransientFsError(e) || isTransientDbError(e)) {
            deferAttemptRetry(a, 'rw', 250, true)
            return
          }
          throw e
        }
      } else {
        try {
          const rec = await runBoundedVerifyWorker<RecoveredAllocation>({
            mode: 'recover-allocated-workspace',
            repo: j.repo,
            attemptId: a,
            taskId: j.task,
          })
          if (rec.state === 'unverifiable') {
            db.uncertain(j, 'UNVERIFIABLE_ALLOCATION: ' + rec.reason + ' (' + rec.path + ')')
            schedule()
            return
          }
          if (rec.state === 'found') {
            allocatedWork = rec.workspace
            check(db.recordAllocatedWorkspace(j, rec.workspace), 'Stale preparation')
            if (rec.hasReceipt) removeAllocReceipt(a)
            hasPersistedOwnership = true
          }
        } catch (e) {
          if (isTransientFsError(e) || isTransientDbError(e)) {
            deferAttemptRetry(a, 'rw', 250, true)
            return
          }
          throw e
        }
      }
      const prepResumeCheck = db.inspectOutstandingResumeJob(t, j, {
        checkArchive: t.phase !== 'cancelling' && allowed(j),
      })
      if (!prepResumeCheck.ok) {
        const changed =
          prepResumeCheck.action === 'requeue'
            ? db.requeueMismatchedResumeAttempt(j, prepResumeCheck.reason)
            : db.blockIncompatibleAttempt(j, prepResumeCheck.reason)
        if (changed) schedule()
        return
      }
      try {
        let work: WorkspaceLease
        if (allocatedWork) {
          work = allocatedWork
        } else {
          // R41 P2-10: Re-read fresh task state AFTER async ownership recovery so cancellation
          // arriving during recovery aborts cleanly BEFORE starting Copy/Git allocation!
          const preAllocTask = db.task(j.task)
          const preAllocResumeCheck = db.inspectOutstandingResumeJob(preAllocTask, j, {
            checkArchive: preAllocTask.phase !== 'cancelling' && allowed(j),
          })
          if (!preAllocResumeCheck.ok) {
            const changed =
              preAllocResumeCheck.action === 'requeue'
                ? db.requeueMismatchedResumeAttempt(j, preAllocResumeCheck.reason)
                : db.blockIncompatibleAttempt(j, preAllocResumeCheck.reason)
            if (changed) schedule()
            return
          }
          check(
            allowed(j) &&
              preAllocTask.phase !== 'cancelling' &&
              preAllocTask.ref === j.attempt &&
              preAllocTask.epoch === j.epoch,
            'Preparation revoked',
          )
          work = await workspaceWorker<WorkspaceLease>(j)
          allocatedWork = work
          check(db.recordAllocatedWorkspace(j, work), 'Stale preparation')
          removeAllocReceipt(a)
          hasPersistedOwnership = true
        }
        const liveTask = db.task(j.task)
        const liveResumeCheck = db.inspectOutstandingResumeJob(
          liveTask,
          { ...j, workspace: work },
          { checkArchive: liveTask.phase !== 'cancelling' && allowed(j) },
        )
        if (!liveResumeCheck.ok) {
          const changed =
            liveResumeCheck.action === 'requeue'
              ? db.requeueMismatchedResumeAttempt(j, liveResumeCheck.reason)
              : db.blockIncompatibleAttempt(j, liveResumeCheck.reason)
          if (changed) schedule()
          return
        }
        check(allowed(j) && liveTask.phase !== 'cancelling', 'Preparation revoked')
        // R34 P1-04, R35 P1-01, R38 P1-04 & P2-01: For Copy writers, delegate full manifest-
        // validated single-snapshot discovery OFF-THREAD (zero synchronous scheduler hashing!).
        let effectiveFacts = j.facts
        const allocatedKind: 'git' | 'copy' = work.kind === 'copy' ? 'copy' : 'git'
        const writerFactsInvalid =
          !effectiveFacts ||
          effectiveFacts.unverifiable === true ||
          effectiveFacts.writerKind !== allocatedKind ||
          (allocatedKind === 'copy' &&
            (Boolean(effectiveFacts.scopedVerify) || !effectiveFacts.verifyExplicit)) ||
          (allocatedKind === 'git' &&
            !effectiveFacts.verifyExplicit &&
            (!effectiveFacts.verifyDiscoverySig ||
              effectiveFacts.verifyDiscoverySig !== computeVerifyDiscoverySig(work.path)))
        if (writerFactsInvalid) {
          effectiveFacts = await runBoundedVerifyWorker<RepoFacts>({
            mode: 'resolve-rw-facts',
            repo: j.repo,
            nodeVerify: liveTask.node.verify,
            workspaceKind: allocatedKind,
            workspacePath: work.path,
            ...(allocatedKind === 'copy' ? { workspaceLease: work } : {}),
          })
          const liveAfter = db.task(j.task)
          check(
            liveAfter.ref === j.attempt &&
              liveAfter.epoch === j.epoch &&
              liveAfter.phase !== 'cancelling' &&
              allowed(j),
            'Preparation revoked',
          )
        }
        db.prepared(j, work, effectiveFacts)
        attemptRetryNotBefore.delete(a)
        ownershipRetryAttempts.delete(a)
        schedule()
      } catch (e) {
        // R37 P1-02/P1-03, R38 P1-05, R39 P1-06 & R41 P1-06: Recheck durable allocation evidence
        // on ANY failure before deciding whether to close via `unstarted()`, and NEVER close via
        // `unstarted()` unless EITHER ownership is committed (`hasPersistedOwnership`) OR absence
        // is affirmatively confirmed (`ownershipConfirmedAbsent`)!
        let commitErr: unknown
        let ownershipConfirmedAbsent = false
        if (!hasPersistedOwnership) {
          try {
            if (!allocatedWork) {
              const rec = await runBoundedVerifyWorker<RecoveredAllocation>({
                mode: 'recover-allocated-workspace',
                repo: j.repo,
                attemptId: a,
                taskId: j.task,
              })
              if (rec.state === 'unverifiable') {
                db.uncertain(j, 'UNVERIFIABLE_ALLOCATION: ' + rec.reason + ' (' + rec.path + ')')
                schedule()
                return
              }
              if (rec.state === 'found') allocatedWork = rec.workspace
              else ownershipConfirmedAbsent = true
            }
            if (allocatedWork) {
              if (db.recordAllocatedWorkspace(j, allocatedWork)) {
                removeAllocReceipt(a)
                hasPersistedOwnership = true
              }
            }
          } catch (recErr) {
            commitErr = recErr
            if (isTransientDbError(recErr) || isTransientFsError(recErr)) {
              deferAttemptRetry(a, 'rw', 250, true)
              return
            }
          }
        }
        if (!hasPersistedOwnership && !ownershipConfirmedAbsent) {
          // Preserve `alloc-receipt` on disk and escalate to operator reconciliation (NEVER drop
          // ownership via `unstarted()` when allocation commit OR absence probing failed!).
          db.uncertain(
            j,
            allocatedWork
              ? 'OWNERSHIP_COMMIT_FAILED: allocated workspace at ' +
                  allocatedWork.path +
                  ' could not be recorded (' +
                  err(commitErr ?? e) +
                  ')'
              : 'OWNERSHIP_RECOVERY_FAILED: unable to confirm workspace absence before closing (' +
                  err(commitErr ?? e) +
                  ')',
          )
          schedule()
          return
        }
        const prepErrMsg = err(e)
        // R51 P1-05 & P1-06: If durable workspace ownership exists and baseline/Copy manifest
        // verification failed during `preparing`, escalate directly to `reconcile` preserving
        // workspace ownership rather than calling `unstarted()` (which would release leases)!
        if (hasPersistedOwnership && isWriterBaselineDriftError(prepErrMsg)) {
          db.uncertain(j, prepErrMsg)
          schedule()
          return
        }
        if (isTransientFsError(e) || isTransientDbError(e)) {
          let shouldRetry = !hasPersistedOwnership && Boolean(allocatedWork)
          if (!shouldRetry) {
            try {
              const liveNow = db.task(j.task)
              shouldRetry = liveNow.phase !== 'cancelling' && allowed(j)
            } catch {
              shouldRetry = true
            }
          }
          if (shouldRetry) {
            deferAttemptRetry(a, 'rw', 250, !hasPersistedOwnership)
            return
          }
        }
        unstarted(j, e)
      }
      return
    }
    const done = probeFileExistsStrict(join(folder, 'result'))
    // R55 P1-06 & R56 P1-08: Restrict archive availability probing strictly to attempts that can
    // still launch (`!done && not cancelling && allowed && provenUnstarted`), so an inaccessible
    // prior archive NEVER blocks terminal settlement, cancellation, OR dead-host `host_lost`!
    const canStillLaunch =
      !done && t.phase !== 'cancelling' && allowed(j) && db.isJobProvenUnstarted(j, row.state)
    const resumeCheck = db.inspectOutstandingResumeJob(t, j, {
      checkArchive: canStillLaunch,
    })
    const needsReaderBindingCheck =
      !done &&
      !j.workspace.writer &&
      j.workspace.kind === 'reader' &&
      t.node.deps.length > 0 &&
      !t.spec.resume &&
      (!j.depSnapshots ||
        (!j.expectedWriter && j.workspace.path !== j.repo.path) ||
        (!probeFileExistsStrict(join(folder, 'claimed')) &&
          !probeFileExistsStrict(join(folder, 'job'))))
    if (needsReaderBindingCheck) {
      const readerCheck = db.inspectOutstandingDependentReaderJob(t, j)
      if (!readerCheck.ok) {
        if (db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)) {
          if (db.requeueUnstartedDependentReader(j, readerCheck.reason)) schedule()
          return
        }
        // Never launch a host or submit an unbound pre-upgrade reader to a model provider!
        stop(j)
        if (manager.cancelOnly(j)) return
        if (probeFileExistsStrict(join(folder, 'result'))) {
          schedule()
          return
        }
        if (db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)) {
          if (db.requeueUnstartedDependentReader(j, readerCheck.reason)) schedule()
          return
        }
        db.uncertain(j, readerCheck.reason + ' (stopped for reconciliation)')
        schedule()
        return
      }
    }
    if (!resumeCheck.ok) {
      if (!done && db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)) {
        const changed =
          resumeCheck.action === 'requeue'
            ? db.requeueMismatchedResumeAttempt(j, resumeCheck.reason)
            : db.blockIncompatibleAttempt(j, resumeCheck.reason)
        if (changed) schedule()
        return
      }
      if (!done) {
        // R43 P1-02: Only write `stop` when no durable terminal result exists yet so a read-only
        // attempt directory can never prevent settling an already-published provider outcome!
        stop(j)
        // Round 21 P1-01: Send cancellation-only control message to any running host without ever
        // launching a new host or submitting work!
        if (manager.cancelOnly(j)) return
        if (probeFileExistsStrict(join(folder, 'result'))) {
          schedule()
          return
        }
        // Host is dead or never launched: if still proven unstarted, close & refund cleanly;
        // otherwise move to `reconcile`!
        if (db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)) {
          const changed =
            resumeCheck.action === 'requeue'
              ? db.requeueMismatchedResumeAttempt(j, resumeCheck.reason)
              : db.blockIncompatibleAttempt(j, resumeCheck.reason)
          if (changed) schedule()
          return
        }
        db.uncertain(j, resumeCheck.reason + ' (stopped for reconciliation)')
        schedule()
        return
      }
    }
    if (!done && (t.phase === 'cancelling' || !allowed(j))) stop(j)
    if (done) {
      let result: Outcome = readJsonNonBlocking<Outcome>(join(folder, 'result'))
      // R29 P2-04, R30 P1-02/P2-03, R31 P1-03/P1-04 & R32 P1-02/P2-09:
      // - Deduplicate reader-view invalidation by failed plan identity and facts invalidation by
      //   failed envFingerprint so staggered late siblings NEVER disrupt a healthy replacement!
      // - Preserve recoverable ENV_FINGERPRINT_CHANGED / READER_VIEW_SUPERSEDED during recovery!
      if (!j.workspace.writer && j.expectedWriter) {
        const vid = readerViewId(j.expectedWriter)
        let failedPlanKey: string | undefined
        try {
          failedPlanKey = readerViewPlanKey(
            readJsonNonBlocking<Job>(join(folder, 'job'))?.readerView,
          )
        } catch {}
        if (
          typeof result.reason === 'string' &&
          result.reason.includes('FROZEN_READER_VIEW_CORRUPT')
        ) {
          // R39 P2-10: Skip frozen-view reconstruction for cancelling or revoked attempts so
          // transient recovery I/O errors can never hold cancellation open!
          if (result.prepareFailed && t.phase !== 'cancelling' && allowed(j)) {
            try {
              await readerViewCoordinator.coalesceRecovery(j, failedPlanKey)
              result = {
                ...result,
                fault: 'environment_changed',
                prepareFailed: false,
              }
            } catch (e) {
              // R38 P2-02 & R39 P2-10: Recheck cancellation/revocation after async failure before
              // deferring retry on transient FS/DB errors!
              if (isTransientFsError(e) || isTransientDbError(e)) {
                let cancellingNow = false
                try {
                  const liveNow = db.task(j.task)
                  cancellingNow = liveNow.phase === 'cancelling' || !allowed(j)
                } catch {}
                if (!cancellingNow) {
                  deferAttemptRetry(a, 'ro', 250)
                  return
                }
              }
              const msg = err(e)
              readerViewCoordinator.invalidateForFailedPlan(vid, failedPlanKey)
              if (
                msg.includes('ENV_FINGERPRINT_CHANGED') ||
                msg.includes('READER_VIEW_SUPERSEDED')
              ) {
                if (msg.includes('ENV_FINGERPRINT_CHANGED')) {
                  roFacts.invalidate(j.repoKey, j.repo.path, j.facts?.envFingerprint)
                  rwFacts.invalidate(undefined, j.repo.path, j.facts?.envFingerprint)
                }
                result = {
                  ...result,
                  fault: 'environment_changed',
                  prepareFailed: false,
                  uncertain: false,
                  reason: msg,
                }
              }
            }
          } else {
            readerViewCoordinator.invalidateForFailedPlan(vid, failedPlanKey)
          }
        } else if (result.fault === 'environment_changed') {
          if (readerViewCoordinator.invalidateForFailedPlan(vid, failedPlanKey)) {
            roFacts.invalidate(j.repoKey, j.repo.path, j.facts?.envFingerprint)
            rwFacts.invalidate(undefined, j.repo.path, j.facts?.envFingerprint)
          }
        }
      } else if (result.fault === 'environment_changed') {
        roFacts.invalidate(j.repoKey, j.repo.path, j.facts?.envFingerprint)
        rwFacts.invalidate(undefined, j.repo.path, j.facts?.envFingerprint)
      }
      if (j.workspace.writer && !result.prepareFailed && result.fault !== 'environment_changed') {
        const treeState = writerTreeEmptyState(j)
        if (treeState === 'active') {
          setTimeout(schedule, 75)
          return
        }
        if (treeState === 'unknown') {
          // R42 P1-05: Missing cgroup/host process-tree metadata -> settle durable outcome as
          // uncertain into `reconcile` instead of polling every 75ms forever!
          result.uncertain = true
          result.checkpoint = undefined
          result.reason =
            (result.reason ? result.reason + '; ' : '') +
            'MISSING_WRITER_CGROUP: cannot verify writer process tree exited'
          persistUpdatedResultGuarded(folder, result)
          db.finish(j, result, current.cfg)
          schedule()
          return
        }
        // R49 P1-06, R50 P1-05/P1-06/P2-11/P2-12 & R51 P1-02: Off-thread nonblocking verification
        // of any existing durable `checkpoint` + `changes` artifacts (never blocking the scheduler
        // event loop on 64 MiB JSON, never overwriting partial/published checkpoints, validating
        // exact cryptographic correspondence, restoring Git `files` / Copy `changes` summaries,
        // and never re-running `checkpoint(j)` on retry once `checkpointCorrupt` was persisted)!
        if (result.checkpointCorrupt) {
          result.uncertain = true
          result.checkpoint = undefined
        } else {
          try {
            const existingCkpt = await runBoundedVerifyWorker<ExistingCheckpointInspection>({
              mode: 'inspect-existing-checkpoint',
              job: j,
              expectedDigest: result.checkpoint,
            })
            if (existingCkpt.state === 'valid') {
              result.checkpoint = existingCkpt.digest
              result.changes = existingCkpt.paths
              if (result.verified && !result.fault) {
                if (!result.verifiedDigest || result.verifiedDigest !== existingCkpt.digest) {
                  result.verificationMismatch = true
                  result.reason =
                    'WORKSPACE_CHANGED_AFTER_VERIFICATION: checkpoint digest (' +
                    existingCkpt.digest.slice(0, 12) +
                    ') does not match verified digest (' +
                    String(result.verifiedDigest ?? 'missing').slice(0, 12) +
                    ')'
                }
              }
            } else if (existingCkpt.state === 'corrupt') {
              result.uncertain = true
              result.checkpoint = undefined
              result.checkpointCorrupt = true
              result.reason =
                (result.reason ? result.reason + '; ' : '') + existingCkpt.reason.slice(0, 400)
            } else {
              // R43 P2-14: Route writer checkpointing through the bounded verification worker pool!
              const snap = await runBoundedVerifyWorker<{ digest: string; paths: string[] }>(j)
              result.checkpoint = snap.digest
              result.changes = snap.paths
              // P0-02 & P1-02: Preserve original verification fact and flag explicit mismatch so
              // `Store.finish()` executes the unified `verification_mismatch` terminal state & lease cleanup!
              if (result.verified && !result.fault) {
                if (!result.verifiedDigest || result.verifiedDigest !== snap.digest) {
                  result.verificationMismatch = true
                  result.reason =
                    'WORKSPACE_CHANGED_AFTER_VERIFICATION: checkpoint digest (' +
                    snap.digest.slice(0, 12) +
                    ') does not match verified digest (' +
                    String(result.verifiedDigest ?? 'missing').slice(0, 12) +
                    ')'
                }
              }
            }
          } catch (ckptErr) {
            if (isTransientFsError(ckptErr) || isTransientDbError(ckptErr)) throw ckptErr
            // R41 P1-02: Permanent checkpoint failure preserves durable billing & throttle feedback
            // by marking `result.uncertain = true` and settling through `Store.finish()` into `reconcile`!
            result.uncertain = true
            result.checkpoint = undefined
            result.reason =
              (result.reason ? result.reason + '; ' : '') +
              'CHECKPOINT_FAILED: ' +
              err(ckptErr).slice(0, 400)
          }
          persistUpdatedResultGuarded(folder, result)
        }
      }
      // R41 P2-12, R42 P2-10 & R43 P2-15: Offload the ENTIRE Git CAS manifest read, canonical
      // digest verification, read-only SQLite cache lookup, and cold SHA-256 verification/repair
      // to a bounded Worker thread across ALL retry attempts!
      const needsGitCasOffThread =
        j.workspace.kind === 'git' &&
        j.workspace.writer &&
        Boolean(result.checkpoint) &&
        !result.prepareFailed &&
        result.fault !== 'environment_changed'
      if (needsGitCasOffThread) {
        for (let casRetry = 0; casRetry < 3; casRetry++) {
          let preCasPrep:
            | { ok: true; proofs: Map<string, CasFileMeta> }
            | { ok: false; reason: string; proofs: Map<string, CasFileMeta> }
          if (db.path && db.path !== ':memory:') {
            const off = await runBoundedVerifyWorker<{
              ok: boolean
              reason?: string
              proofs: [string, CasFileMeta][]
            }>({
              mode: 'prepare-git-cas-proof-full',
              dbPath: db.path,
              job: j,
              result,
            })
            const proofsMap = new Map<string, CasFileMeta>(off.proofs)
            preCasPrep = off.ok
              ? { ok: true, proofs: proofsMap }
              : { ok: false, reason: off.reason ?? 'CAS_INTEGRITY_FAILED', proofs: proofsMap }
          } else {
            const plan = db.planGitWriterCasProof(j, result)
            if (plan.done) {
              preCasPrep = plan.prep
            } else {
              const off = await runBoundedVerifyWorker<{
                ok: boolean
                reason?: string
                verified: [string, CasFileMeta][]
              }>({
                mode: 'prepare-git-cas-proof',
                workspacePath: j.workspace.path,
                strict: plan.strict,
                uncached: plan.uncached,
              })
              const merged = new Map<string, CasFileMeta>([...plan.cachedProofs, ...off.verified])
              preCasPrep = off.ok
                ? { ok: true, proofs: merged }
                : { ok: false, reason: off.reason ?? 'CAS_INTEGRITY_FAILED', proofs: merged }
            }
          }
          try {
            db.finish(j, result, current.cfg, preCasPrep, true)
            break
          } catch (e) {
            if (e instanceof CasStatMutatedError) {
              if (casRetry < 2) continue
              db.finish(
                j,
                result,
                current.cfg,
                {
                  ok: false,
                  reason: 'CAS_INTEGRITY_FAILED: checkpoint CAS object mutated concurrently during commit',
                  proofs: new Map(),
                },
                true,
              )
              break
            }
            throw e
          }
        }
      } else {
        db.finish(j, result, current.cfg)
      }
      schedule()
      return
    }
    if (!j.hostId) {
      if (empty(j) || !probeFileExistsStrict(join(folder, 'cgroup')))
        db.uncertain(j, 'Legacy attempt without terminal result')
      return
    }
    const claimed = probeFileExistsStrict(join(folder, 'claimed'))
    const cancel = t.phase === 'cancelling' || !allowed(j)
    const diskJobPath = join(folder, 'job')
    // R37 P1-05 & P2-07, R38 P1-07 & R40 P1-01: Check Store's full proven-unstarted criteria using
    // throwing metadata probes BEFORE touching an existing disk job, and check `attemptHostSpawning`
    // so multiplexed siblings on already-running (or booting) hosts ALWAYS write their `job` file!
    const provenUnstarted =
      !claimed && db.isJobProvenUnstarted(j, row.state) && !attemptHostSpawning(j)
    if (provenUnstarted && cancel) {
      // R45 P1-07: Settle proven-unstarted cancellation directly in SQLite via
      // `cancelProvenUnstartedAttempt()` so a read-only attempt directory never blocks refunding!
      if (db.cancelProvenUnstartedAttempt(j, 'Cancelled before launch', current.cfg, false)) {
        schedule()
        return
      }
      if (probeFileExistsStrict(join(folder, 'result'))) {
        schedule()
        return
      }
    }
    const diskJobExists = probeFileExistsStrict(diskJobPath)
    let needsReaderViewBackfill = false
    let needsWriterFactsRefresh = false
    let needsBaselineUpgrade = false
    if (provenUnstarted && j.workspace.writer && j.workspace.kind !== 'preparing' && !j.expected) {
      // R50 P1-03: Pre-upgrade pending writer jobs created prior to `unlaunchedBaseline` MUST
      // still be upgraded & baseline-verified before first dispatch if no prior attempt launched!
      if (!j.unlaunchedBaseline && db.isUnlaunchedWriterTask(j.task)) {
        needsBaselineUpgrade = true
      }
    }
    if (provenUnstarted && diskJobExists) {
      if (!j.workspace.writer && Boolean(j.expectedWriter)) {
        try {
          needsReaderViewBackfill = !readJsonNonBlocking<Job>(diskJobPath)?.readerView
        } catch (e) {
          if (isTransientFsError(e)) throw e
          needsReaderViewBackfill = true
        }
      } else if (j.workspace.writer && j.workspace.kind !== 'preparing') {
        // R36 P1-04, R37 P1-04/P1-05 & R38 P2-01: Restart recovery revalidates ONLY proven-
        // unstarted writer disk jobs; Copy writers delegate baseline manifest validation off-thread
        // (zero synchronous Copy baseline hashing on the scheduler event loop!).
        try {
          const diskJob = readJsonNonBlocking<Job>(diskJobPath)
          if (!j.expected && !diskJob?.unlaunchedBaseline && db.isUnlaunchedWriterTask(j.task)) {
            needsBaselineUpgrade = true
          }
          const retainedKind: 'git' | 'copy' = j.workspace.kind === 'copy' ? 'copy' : 'git'
          const df = diskJob?.facts
          needsWriterFactsRefresh =
            !df ||
            df.unverifiable === true ||
            df.writerKind !== retainedKind ||
            (retainedKind === 'copy' && (Boolean(df.scopedVerify) || !df.verifyExplicit)) ||
            (retainedKind === 'git' &&
              !df.verifyExplicit &&
              (!df.verifyDiscoverySig ||
                df.verifyDiscoverySig !== computeVerifyDiscoverySig(j.workspace.path)))
        } catch (e) {
          if (isTransientFsError(e)) throw e
          needsWriterFactsRefresh = true
        }
      }
    }
    if (
      provenUnstarted &&
      (!diskJobExists || needsReaderViewBackfill || needsWriterFactsRefresh || needsBaselineUpgrade)
    ) {
      try {
        check(!cancel, 'Cancelled before launch')
        let jobToWrite = j
        if (!j.workspace.writer && j.expectedWriter) {
          const view = await readerViewCoordinator.prepare(j)
          const liveTask = db.task(j.task)
          check(
            liveTask.ref === j.attempt &&
              liveTask.epoch === j.epoch &&
              liveTask.phase !== 'cancelling' &&
              allowed(j),
            'Cancelled before launch',
          )
          check(
            db.isJobProvenUnstarted(j) && !attemptHostSpawning(j),
            'Launch state changed before disk job write',
          )
          jobToWrite = { ...j, readerView: view }
        } else if (j.workspace.writer && j.workspace.kind !== 'preparing') {
          if (needsBaselineUpgrade) {
            jobToWrite = { ...jobToWrite, unlaunchedBaseline: true }
          }
          // R50 P1-04 & R54 P2-11: Validate ALL writer workspaces (Git AND Copy, including
          // verification-mismatch retries without `expected`) OFF-THREAD before facts refresh so
          // Copy baseline drift always escalates cleanly AND 64 MiB Copy manifests never hash
          // synchronously on the scheduler event loop!
          await verifyWorkspaceOffThread(jobToWrite)
          const retainedKind: 'git' | 'copy' = j.workspace.kind === 'copy' ? 'copy' : 'git'
          let effectiveFacts = j.facts
          const writerFactsInvalid =
            needsWriterFactsRefresh ||
            !effectiveFacts ||
            effectiveFacts.unverifiable === true ||
            effectiveFacts.writerKind !== retainedKind ||
            (retainedKind === 'copy' &&
              (Boolean(effectiveFacts.scopedVerify) || !effectiveFacts.verifyExplicit)) ||
            (retainedKind === 'git' &&
              !effectiveFacts.verifyExplicit &&
              (!effectiveFacts.verifyDiscoverySig ||
                effectiveFacts.verifyDiscoverySig !== computeVerifyDiscoverySig(j.workspace.path)))
          if (writerFactsInvalid) {
            effectiveFacts = await runBoundedVerifyWorker<RepoFacts>({
              mode: 'resolve-rw-facts',
              repo: j.repo,
              nodeVerify: t.node.verify,
              workspaceKind: retainedKind,
              workspacePath: j.workspace.path,
              ...(retainedKind === 'copy' ? { workspaceLease: j.workspace } : {}),
            })
            jobToWrite = { ...jobToWrite, facts: effectiveFacts }
          }
          const liveTask = db.task(j.task)
          check(
            liveTask.ref === j.attempt &&
              liveTask.epoch === j.epoch &&
              liveTask.phase !== 'cancelling' &&
              allowed(j),
            'Cancelled before launch',
          )
          // R37 P1-05: Revalidate proven-unstarted state after async refresh AND require the
          // pending outbox update to succeed before rewriting `diskJobPath`!
          check(
            db.isJobProvenUnstarted(j) && !attemptHostSpawning(j),
            'Launch state changed before facts commit',
          )
          if (writerFactsInvalid || needsBaselineUpgrade) {
            check(
              db.updatePendingJobFacts(
                j,
                writerFactsInvalid ? effectiveFacts! : undefined,
                needsBaselineUpgrade || undefined,
              ),
              'Launch state changed before facts commit',
            )
          }
        } else if (j.expected) {
          // R28 P2-07 & R29 P2-08: Off-thread checkpoint verification
          await verifyWorkspaceOffThread(j)
          const liveTask = db.task(j.task)
          check(
            liveTask.ref === j.attempt &&
              liveTask.epoch === j.epoch &&
              liveTask.phase !== 'cancelling' &&
              allowed(j),
            'Cancelled before launch',
          )
          check(
            db.isJobProvenUnstarted(j) && !attemptHostSpawning(j),
            'Launch state changed before disk job write',
          )
        } else {
          verifyWorkspace(j)
        }
        atomicFast(diskJobPath, JSON.stringify(jobToWrite))
      } catch (e) {
        const msg = err(e)
        // R37 P1-05: Once launch evidence exists (`!isJobProvenUnstarted` or spawning host), NEVER
        // settle via `unstarted()` (which would refund a launched attempt)!
        const stillProvenUnstarted = db.isJobProvenUnstarted(j) && !attemptHostSpawning(j)
        if (!stillProvenUnstarted) {
          try {
            const liveNow = db.task(j.task)
            if (liveNow.phase === 'cancelling' || !allowed(j)) stop(j)
          } catch {}
          schedule()
          return
        }
        // R48 P1-01, R50 P1-04 & R51 P1-05/P1-06: Escalate unlaunched baseline drift, Copy
        // baseline corruption, or writer Git state change straight to `reconcile` (preserving
        // workspace ownership rather than releasing via `unstarted`)!
        if (j.workspace.writer && isWriterBaselineDriftError(msg)) {
          db.uncertain(j, msg)
          schedule()
          return
        }
        // R31 P1-04: Preserve proven-unstarted recoverable classification when preparation is
        // superseded by a concurrent view generation bump or host dependency drift!
        if (
          !j.workspace.writer &&
          j.expectedWriter &&
          (msg.includes('READER_VIEW_SUPERSEDED') || msg.includes('ENV_FINGERPRINT_CHANGED'))
        ) {
          if (msg.includes('ENV_FINGERPRINT_CHANGED')) {
            roFacts.invalidate(j.repoKey, j.repo.path, j.facts?.envFingerprint)
            rwFacts.invalidate(undefined, j.repo.path, j.facts?.envFingerprint)
          }
          const result: Outcome = {
            answer: '',
            fault: 'environment_changed',
            uncertain: false,
            reason: msg,
          }
          // R47 P1-10: Never allow a permanent attempt-dir write error (`EACCES`/`EROFS`) to
          // bypass the proven-unstarted `environment_changed` refund & requeue path!
          try {
            atomic(join(folder, 'result'), JSON.stringify(result))
          } catch (writeErr) {
            if (isTransientFsError(writeErr)) throw writeErr
          }
          db.finish(j, result, current.cfg)
          schedule()
          return
        }
        if (
          !j.workspace.writer &&
          j.expectedWriter &&
          msg.includes('FROZEN_READER_VIEW_CORRUPT')
        ) {
          readerViewCoordinator.invalidateForFailedPlan(readerViewId(j.expectedWriter))
        }
        if (isTransientFsError(e) || isTransientDbError(e)) {
          let shouldRetry = true
          try {
            const liveNow = db.task(j.task)
            if (liveNow.phase === 'cancelling' || !allowed(j)) shouldRetry = false
          } catch {
            shouldRetry = true
          }
          if (shouldRetry) {
            deferAttemptRetry(a, j.workspace.writer ? 'rw' : 'ro', 250)
            return
          }
        }
        unstarted(j, e)
        return
      }
    }
    if (manager.dispatch(j, cancel)) return
    if (probeFileExistsStrict(join(folder, 'result'))) {
      schedule()
      return
    }
    // R32 P1-01, R33 P1-01/P2-06, R34 P1-01, R38 P1-06 & R40 P1-02: Require FRESH proven-unstarted
    // evidence (`isJobProvenUnstarted(j, undefined, unsubmittedDraining)` — NEVER short-circuiting
    // launch evidence on draining hosts!) AND a non-spawning host for EVERY unstarted requeue/cancel!
    const why = manager.failure(host(j))
    const unsubmittedDraining = manager.consumeUnsubmittedDraining(j.attempt)
    const freshClaimed = probeFileExistsStrict(join(folder, 'claimed'))
    const hostSpawning = Boolean(j.hostId && manager.isHostSpawning(j.hostId))
    if (hostSpawning) return
    const freshProvenUnstarted =
      !freshClaimed && db.isJobProvenUnstarted(j, undefined, unsubmittedDraining)
    if (freshProvenUnstarted) {
      if (cancel) {
        if (
          db.cancelProvenUnstartedAttempt(
            j,
            'Cancelled before launch',
            current.cfg,
            unsubmittedDraining,
          )
        ) {
          schedule()
          return
        }
        if (probeFileExistsStrict(join(folder, 'result'))) {
          schedule()
          return
        }
      } else {
        const isFreeSibling = unsubmittedDraining || Boolean(j.hostId && j.hostId !== j.attempt)
        const reason = unsubmittedDraining
          ? 'Host entered draining before submitting lane'
          : why
            ? 'Host failed before claiming attempt: ' + why
            : 'Host retired before claiming unstarted attempt'
        if (
          db.requeueUnstartedAttempt(j, reason, current.cfg, {
            free: isFreeSibling,
            unsubmittedOnDraining: unsubmittedDraining,
          })
        ) {
          schedule()
          return
        }
        // R39 P1-01: `requeueUnstartedAttempt()` already settles pre-claim retry cap exhaustion and
        // returns `true`; `false` means launch evidence or inactive state intervened — NEVER call
        // `unstarted(j, why)` here! Recheck terminal result before following launch-evidence recovery.
        if (probeFileExistsStrict(join(folder, 'result'))) {
          schedule()
          return
        }
      }
    }
    // R41 P1-01: NEVER synthesize `host_lost` or escalate to writer `uncertain` while the assigned
    // host is still alive (`state !== 'dead'`, e.g., a live draining host still running this lane)!
    const assignedHostRow = j.hostId
      ? (db.row('SELECT state FROM hosts WHERE id=?', j.hostId) as { state: string } | undefined)
      : undefined
    if (assignedHostRow && assignedHostRow.state !== 'dead') {
      if (cancel) {
        stop(j)
        manager.cancelOnly(j)
      }
      return
    }
    if (j.workspace.writer) {
      db.uncertain(
        j,
        why
          ? 'Writer host failed with launch evidence: ' + why
          : 'Writer host exited without terminal result',
        'host_lost',
      )
      schedule()
      return
    }
    // R39 P1-02, R42 P1-01 & R43 P1-01: Recheck terminal result before writing synthetic
    // `host_lost`. Because `operations` appends are unsynced and can be lost on host crash/power
    // loss, ANY retired network reader with durable launch evidence (`!freshProvenUnstarted`)
    // MUST escalate as `uncertain: true` rather than risking duplicate external operations!
    if (probeFileExistsStrict(join(folder, 'result'))) {
      schedule()
      return
    }
    const result: Outcome = {
      answer: '',
      fault: 'host_lost',
      stopReason: 'host_lost',
      uncertain: true,
      possiblyExternal: true,
      externalEvidence: 'Reader host exited without terminal result',
      reason: 'Reader host exited',
    }
    try {
      atomic(join(folder, 'result'), JSON.stringify(result))
    } catch (writeErr) {
      if (isTransientFsError(writeErr)) throw writeErr
    }
    db.finish(j, result, current.cfg)
    schedule()
  } catch (e) {
    // R34 P1-03, R35 P1-04 & R36 P2-14: Never convert a transient operational FS/DB error into
    // operator reconciliation or an unhandled rejection; delay per-attempt retry cleanly!
    if (isTransientFsError(e) || isTransientDbError(e)) {
      deferAttemptRetry(a, j.workspace.writer ? 'rw' : 'ro', 250)
      return
    }
    try {
      db.uncertain(j, err(e).slice(0, 500))
      schedule()
    } catch (inner) {
      console.error('inspectAttempt recovery error:', err(inner))
    }
  } finally {
    launching.delete(a)
  }
}
let retryTimer: NodeJS.Timeout | undefined
function scheduleRecovery() {
  clearTimeout(retryTimer)
  const now = Date.now()
  const { at } = db.row('SELECT min(until_ms) at FROM provider_windows WHERE until_ms>?', now)
  if (at) retryTimer = setTimeout(schedule, Math.min(2147483647, Math.ceil(at - now)))
}
let scheduled = false
function schedule() {
  if (!scheduled) {
    scheduled = true
    setImmediate(tick)
  }
}
function intent(
  t: Task,
  factsCache: Map<string, RepoFacts>,
  depCache?: Map<string, Task | null>,
  roFactsStatusCache?: Map<string, RoFactsTickCacheEntry>,
  rwFactsStatusCache?: Map<string, RoFactsTickCacheEntry>,
): { work: WorkspaceLease; facts: RepoFacts } | 'warming' {
  const repo = current.cfg.repos[t.spec.repo]
  check(repo, 'Missing repository')
  const isWriter = t.node.access === 'rw'
  const rwSpec = isWriter ? rwFactsSpecForTask(t) : undefined
  const cacheKey = isWriter ? rwSpec!.cacheKey : t.spec.repo + ':ro'
  let facts: RepoFacts | undefined = factsCache.get(cacheKey)
  if (!facts) {
    if (!isWriter) {
      const warmed = roFactsStatusCache
        ? resolveRoFactsForTick(
            t.spec.repo,
            repo,
            roFacts,
            roFactsStatusCache,
            factsCache,
            warmupTracker,
          )
        : roFacts.getOrWarm(t.spec.repo, repo)
      if (warmed.status === 'warming') {
        warmupTracker.noteWarming(warmed.cappedKey ?? t.spec.repo, warmed.warmupGen)
        return 'warming'
      }
      if (warmed.status === 'deferred') return 'warming'
      if (warmed.status === 'error') {
        if (warmed.transient) {
          scheduleBackoff(250, 'ro')
          return 'warming'
        }
        throw Error(warmed.error)
      }
      facts = warmed.facts
    } else {
      // R33 P1-05 & R36 P1-03: Resolve writer facts & verify preflight off the scheduler thread
      // (against retained baseline when `t.work` is already allocated!).
      const warmed = rwFactsStatusCache
        ? resolveRoFactsForTick(
            t.spec.repo,
            repo,
            rwFacts,
            rwFactsStatusCache,
            factsCache,
            rwWarmupTracker,
            { factsCacheKey: cacheKey, arg: rwSpec!.arg },
          )
        : rwFacts.getOrWarm(cacheKey, repo, rwSpec!.arg)
      if (warmed.status === 'warming') {
        rwWarmupTracker.noteWarming(warmed.cappedKey ?? cacheKey, warmed.warmupGen)
        return 'warming'
      }
      if (warmed.status === 'deferred') return 'warming'
      if (warmed.status === 'error') {
        if (warmed.transient) {
          scheduleBackoff(250, 'rw')
          return 'warming'
        }
        throw Error(warmed.error)
      }
      facts = warmed.facts
    }
    factsCache.set(cacheKey, facts)
  }
  if (!isWriter && t.node.deps.length) {
    const writers = db
      .depTasks(t.run, t.node.deps, { spec: t.spec, cache: depCache })
      .filter((d) => d.work?.writer)
    const writer = writers.length === 1 ? writers[0] : undefined
    if (writer?.work) {
      const expectedOriginKind = writer.work.kind === 'copy' ? 'copy' : 'git'
      if (
        t.work &&
        t.work.kind === 'reader' &&
        t.work.path === writer.work.path &&
        t.work.identity === writer.work.identity &&
        (!t.work.sourceTask || t.work.sourceTask === writer.id) &&
        t.work.originKind === expectedOriginKind
      ) {
        return { work: t.work, facts }
      }
      const inspected = inspect(repo, writer.work.path, false, '', {
        originKind: expectedOriginKind,
        sourceTask: writer.id,
        ...(writer.work.kind === 'copy'
          ? {
              copyBaseline: writer.work.baseline,
              copyOriginIdentity: writer.work.originIdentity,
            }
          : {}),
      })
      check(
        inspected.identity === writer.work.identity,
        'WRITER_WORKSPACE_REPLACED: dependent writer workspace identity changed',
      )
      return { work: inspected, facts }
    }
    if (
      t.work &&
      t.work.kind === 'reader' &&
      t.work.path === repo.path &&
      !t.work.sourceTask &&
      (!t.work.originKind || t.work.originKind === 'repo')
    ) {
      return { work: t.work, facts }
    }
  } else if (t.work) {
    return { work: t.work, facts }
  }
  const origin = inspect(repo, repo.path, false)
  return {
    work: isWriter ? { ...origin, kind: 'preparing', writer: true } : origin,
    facts,
  }
}
function tick() {
  scheduled = false
  try {
    const active = db.outstanding()
    const count = current.cfg.capacity - active.length
    const hasPending = count > 0 && db.hasPendingWork()
    // R30 P2-07: Separate lifecycle reconciliation from admission sampling! When no work can be
    // admitted (`!hasPending`), reconcile host lifecycles & idle draining with ZERO cgroup reads
    // (deferring coherent full resampling until an actual admission decision needs it).
    const cachedMem = memoryMonitor.peekFresh()
    const verifyEpochValid =
      verifyCharges.size === 0 ||
      Boolean(cachedMem && cachedVerify && cachedVerify.sampledAt === cachedMem.sampledAt)
    const rec = manager.reconcile(
      current.cfg.admission,
      hasPending && !(cachedMem && verifyEpochValid),
      hasPending,
      !hasPending,
    )
    const { charges, idle } = rec
    if (attemptRetryNotBefore.size > 0) {
      const activeIds = new Set(active.map((r) => r.job.attempt))
      for (const idKey of attemptRetryNotBefore.keys()) {
        if (!activeIds.has(idKey)) {
          attemptRetryNotBefore.delete(idKey)
          ownershipRetryAttempts.delete(idKey)
        }
      }
    }
    for (const row of active) {
      void inspectAttempt(row).catch((e) => {
        console.error('inspectAttempt failed:', err(e))
        if (isTransientFsError(e) || isTransientDbError(e)) {
          deferAttemptRetry(row.job.attempt, row.job.workspace.writer ? 'rw' : 'ro', 250)
        }
      })
    }
    if (hasPending && !rec.drainingUpdateFailed) {
      const freshGlobal = !(
        cachedMem &&
        verifyEpochValid &&
        !rec.sampledAll &&
        !rec.measurementsChanged
      )
      const preVerify = freshGlobal
        ? verifyCharges.size
          ? activeVerifyCharges()
          : []
        : (cachedVerify?.charges ?? [])
      const mem = freshGlobal
        ? memoryMonitor.sample(current.cfg.admission.hostReserveMiB, true)
        : cachedMem!
      const postVerify = freshGlobal
        ? preVerify.length
          ? reconfirmVerifyCharges(preVerify, verifyCharges.values())
          : []
        : preVerify
      if (freshGlobal) {
        cachedVerify = { charges: postVerify, sampledAt: mem.sampledAt }
      }
      const allCharges = freshGlobal
        ? [...manager.reconfirmAfterGlobalSample(charges), ...postVerify]
        : [...charges, ...postVerify]
      const now = Date.now()
      const preGate = new Admission(current.cfg.admission, allCharges, mem.availableMiB, {
        pressure: mem.pressure,
        rawPressure: mem.rawPressure,
        cgroupAvail: mem.cgroupHeadroomMiB,
        cgroupLimitMiB: mem.cgroupLimitMiB,
        workerOnlyCgroupAvail: mem.workerOnlyCgroupHeadroomMiB,
        workerOnlyCgroupLimitMiB: mem.workerOnlyCgroupLimitMiB,
      })
      const liveRoDbVer = db.pendingClassCacheKey('ro')
      const liveRwDbVer = db.pendingClassCacheKey('rw')
      const roCacheKey = `${liveRoDbVer}:${fairState.roVersion}`
      const rwCacheKey = `${liveRwDbVer}:${fairState.rwVersion}`
      if (!roPendingCache || roPendingCache.key !== roCacheKey) {
        let deltaPatched = false
        if (
          roPendingCache &&
          roPendingCache.dbVer !== liveRoDbVer &&
          roPendingCache.fairVer === fairState.roVersion
        ) {
          const delta = db.consumePendingDelta('ro', roPendingCache.dbVer)
          if (delta && delta.toVer === liveRoDbVer) {
            deltaPatched = patchPendingClassCacheDelta(
              roPendingCache,
              delta.added,
              delta.removed,
              roCacheKey,
              liveRoDbVer,
              classScan.ro,
              roAgeCursors,
              fairState,
            )
          }
        }
        if (!deltaPatched) {
          roPendingCache = buildPendingClassCache(
            roCacheKey,
            db.pendingGroupedByAccess('ro', fairState),
            liveRoDbVer,
            fairState.roVersion,
            roAgeCursors,
          )
        }
      }
      if (!rwPendingCache || rwPendingCache.key !== rwCacheKey) {
        let deltaPatched = false
        if (
          rwPendingCache &&
          rwPendingCache.dbVer !== liveRwDbVer &&
          rwPendingCache.fairVer === fairState.rwVersion
        ) {
          const delta = db.consumePendingDelta('rw', rwPendingCache.dbVer)
          if (delta && delta.toVer === liveRwDbVer) {
            deltaPatched = patchPendingClassCacheDelta(
              rwPendingCache,
              delta.added,
              delta.removed,
              rwCacheKey,
              liveRwDbVer,
              classScan.rw,
              rwAgeCursors,
              fairState,
            )
          }
        }
        if (!deltaPatched) {
          rwPendingCache = buildPendingClassCache(
            rwCacheKey,
            db.pendingGroupedByAccess('rw', fairState),
            liveRwDbVer,
            fairState.rwVersion,
            rwAgeCursors,
          )
        }
      }
      const roCache = roPendingCache!
      const rwCache = rwPendingCache!
      const ro = roCache.groups
      const rw = rwCache.groups
      const roCount = roCache.count
      const rwCount = rwCache.count
      const roLocById = roCache.locById
      const rwLocById = rwCache.locById
      const totalPending = roCount + rwCount
      if (roCount === 0) {
        warmupTracker.clear()
        backoffTracker.clearExpired('ro')
      }
      if (rwCount === 0) {
        rwWarmupTracker.clear()
        backoffTracker.clearExpired('rw')
      }
      if (totalPending > 0) {
        const factsCache = new Map<string, RepoFacts>()
        const roFactsStatusCache = new Map<string, RoFactsTickCacheEntry>()
        const rwFactsStatusCache = new Map<string, RoFactsTickCacheEntry>()
        const readerHostExistCache: ReaderHostFeasibilityCache = {}
        const originCache = new Map<string, WorkspaceLease | null>()
        const depCache = new Map<string, Task | null>()
        const blockedThisTick = new Set<string>()
        const roCandidateTransientTasks = new Set<string>()
        const rwCandidateTransientTasks = new Set<string>()
        let nextRoBackoffMs = Infinity
        let nextRwBackoffMs = Infinity
        const writerSlotsOpen = db.usedWriterSlots() < writerSlotLimit(current.cfg)
        const writerDiscovery = canDiscoverWriterPriority(preGate, writerSlotsOpen)
        const readerClassFeasible =
          preGate.pressure !== 'red' && preGate.totalColdStartCap() > 0

        const preGateDomainCache: SweepDomainHostCache = new Map()
        const checkReaderAffordableNow = (
          t: Task,
          repo: Repo,
          keys: string[],
          targetGate: Admission,
          simReserve?: SimulatedReservation,
          domainCache?: SweepDomainHostCache,
        ): boolean => {
          let probeWork: WorkspaceLease | undefined = t.work
          let probeFacts: RepoFacts | undefined
          if (!t.spec.resume) {
            const cacheK = t.spec.repo + ':ro'
            probeFacts = factsCache.get(cacheK)
            if (!probeFacts) {
              const warmed = resolveRoFactsForTick(
                t.spec.repo,
                repo,
                roFacts,
                roFactsStatusCache,
                factsCache,
                warmupTracker,
              )
              if (warmed.status !== 'ready') return false
              probeFacts = warmed.facts
            }
            probeWork = db.resolveReaderProbeWork(t, repo, originCache, depCache)
          }
          return db.hasAffordableRoute(
            t,
            router,
            targetGate,
            keys,
            probeWork,
            probeFacts,
            simReserve,
            domainCache,
          )
        }

        const evalPriorityWriter = (it: FairPendingItem): AgedPriorityEval => {
          const repo = current.cfg.repos[it.task.spec.repo]
          if (!repo || !repo.write)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          if ((it.task.preClaimNotBefore ?? 0) > now) {
            nextRwBackoffMs = Math.min(nextRwBackoffMs, it.task.preClaimNotBefore! - now)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (db.hasWorkspaceLeaseConflict(it.task, repo, true)) {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          let r: ReturnType<Store['candidates']>
          try {
            r = db.candidates(it.task, router)
          } catch (e) {
            if (isTransientFsError(e) || isTransientDbError(e)) {
              nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            if (db.markPendingBlocked(it.task, 'Invalid route')) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (
            r.allKeys.length > 0 &&
            !db.hasAnyRouteWithinBudget(it.task, router, r.allKeys, false)
          ) {
            if (db.markPendingBlocked(it.task, 'Budget exhausted', router)) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (r.hadTransientError) rwCandidateTransientTasks.add(it.task.id)
          if (!r.keys.length)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          const openKeys = r.keys.filter((k) => {
            const ep = current.cfg.sources[k]
            return (
              Boolean(ep && ENGINE_CAPABILITIES[ep.engine].writable) &&
              db.hasOpenBudgetedRoute(it.task, router, [k])
            )
          })
          if (!openKeys.length)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          let affordablePrefKey: string | undefined
          const accessibleOpenKeys: string[] = []
          for (const k of openKeys) {
            try {
              const ok = db.hasAffordableRoute(it.task, router, preGate, [k], it.task.work)
              accessibleOpenKeys.push(k)
              if (ok && affordablePrefKey === undefined) {
                affordablePrefKey = k
              }
            } catch (e) {
              if (isTransientFsError(e)) {
                nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
                continue
              }
              throw e
            }
          }
          if (!accessibleOpenKeys.length)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          const minNeed = db.minOpenBudgetedMemoryMiB(it.task, router, accessibleOpenKeys)
          if (!Number.isFinite(minNeed) || minNeed > preGate.maxAchievableWriterBudget) {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          const fitsNow = affordablePrefKey !== undefined
          // R34 P2-02/P2-06, R36 P1-03 & R38 P2-01: Only enqueue new writer facts workers when
          // currently affordable, resolving retained writers off-thread against their allocated
          // baseline with ZERO synchronous scheduler hashing!
          const rwSpec = rwFactsSpecForTask(it.task)
          const warmed = resolveRoFactsForTick(
            it.task.spec.repo,
            repo,
            rwFacts,
            rwFactsStatusCache,
            factsCache,
            rwWarmupTracker,
            { factsCacheKey: rwSpec.cacheKey, arg: rwSpec.arg, canEnqueue: () => fitsNow },
          )
          if (warmed.status === 'warming') {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (warmed.status === 'error') {
            if (warmed.transient) {
              nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            if (db.markPendingBlocked(it.task, 'PREPARE_FAILED: ' + warmed.error)) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          const prefKey = affordablePrefKey ?? accessibleOpenKeys[0]
          const prefEp = prefKey ? current.cfg.sources[prefKey] : undefined
          const prefAcc = repo.network && prefEp ? accountKey(repo, prefEp) : undefined
          return { ok: true, minNeed, fitsNow, openKeys: accessibleOpenKeys, prefKey, prefAcc }
        }

        const evalPriorityReader = (it: FairPendingItem): AgedPriorityEval => {
          const repo = current.cfg.repos[it.task.spec.repo]
          if (!repo) return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          if ((it.task.preClaimNotBefore ?? 0) > now) {
            nextRoBackoffMs = Math.min(nextRoBackoffMs, it.task.preClaimNotBefore! - now)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          let r: ReturnType<Store['candidates']>
          try {
            r = db.candidates(it.task, router)
          } catch (e) {
            if (isTransientFsError(e) || isTransientDbError(e)) {
              nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            if (db.markPendingBlocked(it.task, 'Invalid route')) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (
            r.allKeys.length > 0 &&
            !db.hasAnyRouteWithinBudget(it.task, router, r.allKeys, false)
          ) {
            if (db.markPendingBlocked(it.task, 'Budget exhausted', router)) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (r.hadTransientError) roCandidateTransientTasks.add(it.task.id)
          if (!r.keys.length)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          const openKeys = r.keys.filter((k) => db.hasOpenBudgetedRoute(it.task, router, [k]))
          if (!openKeys.length)
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          const minNeed = db.minOpenBudgetedMemoryMiB(it.task, router, openKeys)
          if (!Number.isFinite(minNeed) || minNeed > preGate.maxAchievableReaderBudget) {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          // R31 P2-07, R32 P2-07/P2-08, R34 P2-02/P2-06, R35 P2-01/P2-02 & R36 P2-10:
          // Gate new worker creation on compatible placement feasibility AND preserve transient
          // marker inaccessibility so broken endpoints never qualify for backfill memory holds!
          let placement: ReaderPlacementAssessment | undefined
          const warmed = resolveRoFactsForTick(
            it.task.spec.repo,
            repo,
            roFacts,
            roFactsStatusCache,
            factsCache,
            warmupTracker,
            {
              canEnqueue: (unverifiable) => {
                placement = db.assessReaderPlacement(
                  it.task,
                  repo,
                  openKeys,
                  router,
                  preGate,
                  unverifiable,
                  readerHostExistCache,
                  originCache,
                  depCache,
                )
                return placement.feasible
              },
            },
          )
          if (placement?.hadTransientError) {
            nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
          }
          if (warmed.status === 'warming') {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          if (warmed.status === 'error') {
            if (warmed.transient) {
              nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            if (db.markPendingBlocked(it.task, 'PREPARE_FAILED: ' + warmed.error)) {
              blockedThisTick.add(it.task.id)
              schedule()
            }
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          let affordablePrefKey: string | undefined
          let effectiveOpenKeys = openKeys
          if (warmed.status === 'deferred' && placement) {
            if (!placement.accessibleKeys.length) {
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            effectiveOpenKeys = placement.accessibleKeys
          }
          if (warmed.status === 'ready') {
            const accessibleOpenKeys: string[] = []
            for (const k of openKeys) {
              try {
                const ok = checkReaderAffordableNow(
                  it.task,
                  repo,
                  [k],
                  preGate,
                  undefined,
                  preGateDomainCache,
                )
                accessibleOpenKeys.push(k)
                if (ok && affordablePrefKey === undefined) {
                  affordablePrefKey = k
                }
              } catch (e) {
                if (isTransientFsError(e)) {
                  nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
                  continue
                }
                throw e
              }
            }
            if (!accessibleOpenKeys.length) {
              return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
            }
            effectiveOpenKeys = accessibleOpenKeys
          }
          const effMinNeed =
            effectiveOpenKeys === openKeys
              ? minNeed
              : db.minOpenBudgetedMemoryMiB(it.task, router, effectiveOpenKeys)
          if (!Number.isFinite(effMinNeed) || effMinNeed > preGate.maxAchievableReaderBudget) {
            return { ok: false, minNeed: Infinity, fitsNow: false, openKeys: [] }
          }
          const fitsNow = affordablePrefKey !== undefined
          const prefKey = affordablePrefKey ?? effectiveOpenKeys[0]
          const prefEp = prefKey ? current.cfg.sources[prefKey] : undefined
          const prefAcc = repo.network && prefEp ? accountKey(repo, prefEp) : undefined
          return { ok: true, minNeed: effMinNeed, fitsNow, openKeys: effectiveOpenKeys, prefKey, prefAcc }
        }

        const agedCutoff = now - 30000

        // 1 & 2. Discover eligible priority writer and reader using ONE shared `<= 32` callback
        // budget, per-tick memoization, AND fair-caller-rotation aged priority!
        const prioRw = discoverClassPriority(
          rwCache,
          'rw',
          agedCutoff,
          writerDiscovery.discover,
          rwAgeCursors,
          classScan.backfillQueue,
          classScan.backfillProbeCursor,
          evalPriorityWriter,
          32,
          writerDiscovery.allowBackfill,
          fairState.callerOrder.get('rw'),
          fairState.runOrderByClass.rw,
        ).pick
        const prioRo = discoverClassPriority(
          roCache,
          'ro',
          agedCutoff,
          readerClassFeasible,
          roAgeCursors,
          classScan.backfillQueue,
          classScan.backfillProbeCursor,
          evalPriorityReader,
          32,
          true,
          fairState.callerOrder.get('ro'),
          fairState.runOrderByClass.ro,
        ).pick

        // 3. Arbitrate per-resource between `prioRw` and `prioRo` using `nextAgedClassByKey`,
        // simulating the writer's memory, cold-start, endpoint, window, probe-group, AND shared
        // budget reservations so fallback routes cannot falsely report combined affordability!
        const { activePrioRw, activePrioRo, contentionKey } = arbitrateAgedPriorities(
          prioRw,
          prioRo,
          fairState,
          count,
          () => {
            if (!prioRw || !prioRo || !prioRw.fitsNow || !prioRo.fitsNow) return 'mem'
            const wKey = prioRw.prefKey
            const wEp = wKey ? current.cfg.sources[wKey] : undefined
            const wRepo = current.cfg.repos[prioRw.loc.item.task.spec.repo]
            const roTask = prioRo.loc.item.task
            const roRepo = current.cfg.repos[roTask.spec.repo]
            if (!wKey || !wEp || !ENGINE_CAPABILITIES[wEp.engine].writable || !wRepo || !roRepo)
              return 'mem'
            const probeBothGate = new Admission(current.cfg.admission, allCharges, mem.availableMiB, {
              pressure: mem.pressure,
              rawPressure: mem.rawPressure,
              cgroupAvail: mem.cgroupHeadroomMiB,
              cgroupLimitMiB: mem.cgroupLimitMiB,
              workerOnlyCgroupAvail: mem.workerOnlyCgroupHeadroomMiB,
              workerOnlyCgroupLimitMiB: mem.workerOnlyCgroupLimitMiB,
            })
            if (!probeBothGate.canRun(wEp, true)) {
              return probeBothGate.memoryBlocked ? 'mem' : 'cold'
            }
            probeBothGate.reserve(wEp, true)
            const simReserve = db.buildSimulatedReservation(
              prioRw.loc.item.task,
              wRepo,
              wEp,
              wKey,
              current.cfg,
            )
            try {
              if (
                checkReaderAffordableNow(roTask, roRepo, prioRo.openKeys, probeBothGate, simReserve)
              ) {
                return 'both'
              }
            } catch (e) {
              if (isTransientFsError(e)) {
                nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
                return 'cold'
              }
              throw e
            }
            if (probeBothGate.memoryBlocked) return 'mem'
            if (!db.hasOpenBudgetedRoute(roTask, router, prioRo.openKeys, simReserve)) {
              return 'budget'
            }
            return 'cold'
          },
        )

        const hasAgedEligibleWriter = Boolean(activePrioRw)
        const hasLiveWorkers = allCharges.some((c) => c.kind !== 'verify')
        const backfillHold: { needMiB: number; cls: AccessClass } | undefined =
          !activePrioRw && activePrioRo && !activePrioRo.fitsNow && hasLiveWorkers
            ? { needMiB: activePrioRo.minNeed, cls: 'ro' }
            : undefined
        const pinnedLoc: PulledCandidate | undefined =
          activePrioRw && activePrioRw.fitsNow ? activePrioRw.loc : undefined
        const pinnedRoLoc: PulledCandidate | undefined =
          activePrioRo && activePrioRo.fitsNow ? activePrioRo.loc : undefined

        const gate = activePrioRw
          ? new Admission(current.cfg.admission, allCharges, mem.availableMiB, {
              pressure: mem.pressure,
              rawPressure: mem.rawPressure,
              cgroupAvail: mem.cgroupHeadroomMiB,
              cgroupLimitMiB: mem.cgroupLimitMiB,
              workerOnlyCgroupAvail: mem.workerOnlyCgroupHeadroomMiB,
              workerOnlyCgroupLimitMiB: mem.workerOnlyCgroupLimitMiB,
              agedWriterNeedMiB: activePrioRw.minNeed,
            })
          : backfillHold
            ? new Admission(current.cfg.admission, allCharges, mem.availableMiB, {
                pressure: mem.pressure,
                rawPressure: mem.rawPressure,
                cgroupAvail: mem.cgroupHeadroomMiB,
                cgroupLimitMiB: mem.cgroupLimitMiB,
                workerOnlyCgroupAvail: mem.workerOnlyCgroupHeadroomMiB,
                workerOnlyCgroupLimitMiB: mem.workerOnlyCgroupLimitMiB,
                backfillHoldMiB: backfillHold.needMiB,
                backfillHoldClass: backfillHold.cls,
              })
            : preGate
        const admitGateDomainCache: SweepDomainHostCache =
          gate === preGate ? preGateDomainCache : new Map()
        const preferReadersFirst = gate.protectedReaderDeficit > 0
        const firstTurn = selectFirstTurn({
          pinnedLoc,
          pinnedRoLoc,
          activePrioRw,
          preferReadersFirst,
          hasAgedEligibleWriter,
          fairState,
        })
        // Keep maxInspect unclamped to totalPending so small multi-class queues never starve
        // a pinned/runnable writer behind a single blocked writer.
        const maxInspect = Math.max(256, count * 8)
        const maxBatch = Math.min(totalPending, Math.max(32, count * 4))
        const memorySkipped: BackfillPriority[] = []
        const memorySkippedIds = new Set<string>()
        const reopenRoWarmup = warmupTracker.consumeIfRoDone(classScan.ro.done)
        const reopenRoBackoff = backoffTracker.consumeIfDone('ro', classScan.ro.done)
        const reopenRoForWarmup = reopenRoWarmup || reopenRoBackoff
        const reopenRwWarmup = rwWarmupTracker.consumeIfRoDone(classScan.rw.done)
        const reopenRwBackoff = backoffTracker.consumeIfDone('rw', classScan.rw.done)
        const reopenRwForWarmup = reopenRwWarmup || reopenRwBackoff
        const { runnable, pulled, moreInSweep } = interleaveRunnableClasses(
          ro,
          rw,
          firstTurn,
          maxInspect,
          maxBatch,
          (t) => {
            if (blockedThisTick.has(t.id)) return 'skip'
            const tCls: AccessClass = t.node.access === 'rw' ? 'rw' : 'ro'
            const noteTaskBackoff = (ms: number) => {
              if (tCls === 'rw') nextRwBackoffMs = Math.min(nextRwBackoffMs, ms)
              else nextRoBackoffMs = Math.min(nextRoBackoffMs, ms)
            }
            if ((t.preClaimNotBefore ?? 0) > now) {
              noteTaskBackoff(t.preClaimNotBefore! - now)
              return 'skip'
            }
            if (gate.pressure === 'red') return 'skip'
            if (t.node.access === 'rw' && (gate.writersFull || !writerSlotsOpen)) return 'skip'
            const repo = current.cfg.repos[t.spec.repo]
            if (repo) {
              if (t.node.access === 'rw' && db.hasWorkspaceLeaseConflict(t, repo, false)) {
                return 'skip'
              }
              let r: ReturnType<Store['candidates']>
              try {
                r = db.candidates(t, router)
              } catch (e) {
                if (isTransientFsError(e) || isTransientDbError(e)) {
                  noteTaskBackoff(250)
                  return 'skip'
                }
                if (db.markPendingBlocked(t, 'Invalid route')) {
                  blockedThisTick.add(t.id)
                  schedule()
                }
                return 'skip'
              }
              if (
                r.allKeys.length > 0 &&
                !db.hasAnyRouteWithinBudget(t, router, r.allKeys, false)
              ) {
                if (db.markPendingBlocked(t, 'Budget exhausted', router)) {
                  blockedThisTick.add(t.id)
                  schedule()
                }
                return 'skip'
              }
              if (r.hadTransientError) {
                if (tCls === 'rw') rwCandidateTransientTasks.add(t.id)
                else roCandidateTransientTasks.add(t.id)
              }
              if (r.original > 0 && !r.keys.length) {
                if (t.phase !== 'waiting') db.markPendingWaiting(t, 'Capacity cooldown')
                return 'skip'
              }
              const eligibleKeys =
                t.node.access === 'rw'
                  ? r.keys.filter((k) => {
                      const ep = current.cfg.sources[k]
                      return Boolean(ep && ENGINE_CAPABILITIES[ep.engine].writable)
                    })
                  : r.keys
              if (eligibleKeys.length > 0) {
                if (!db.hasOpenBudgetedRoute(t, router, eligibleKeys)) return 'skip'
                let affordable = false
                if (t.node.access === 'ro') {
                  let placement: ReaderPlacementAssessment | undefined
                  const warmed = resolveRoFactsForTick(
                    t.spec.repo,
                    repo,
                    roFacts,
                    roFactsStatusCache,
                    factsCache,
                    warmupTracker,
                    {
                      canEnqueue: (unverifiable) => {
                        placement = db.assessReaderPlacement(
                          t,
                          repo,
                          eligibleKeys,
                          router,
                          gate,
                          unverifiable,
                          readerHostExistCache,
                          originCache,
                          depCache,
                        )
                        return placement.feasible
                      },
                    },
                  )
                  if (placement?.hadTransientError) noteTaskBackoff(250)
                  if (warmed.status === 'warming') return 'skip'
                  if (warmed.status === 'error') {
                    if (warmed.transient) {
                      noteTaskBackoff(250)
                      return 'skip'
                    }
                    if (db.markPendingBlocked(t, 'PREPARE_FAILED: ' + warmed.error)) {
                      blockedThisTick.add(t.id)
                      schedule()
                    }
                    return 'skip'
                  }
                  if (warmed.status === 'deferred' && placement && !placement.accessibleKeys.length) {
                    return 'skip'
                  }
                  if (warmed.status === 'ready') {
                    try {
                      affordable = checkReaderAffordableNow(
                        t,
                        repo,
                        eligibleKeys,
                        gate,
                        undefined,
                        admitGateDomainCache,
                      )
                    } catch (e) {
                      if (isTransientFsError(e)) {
                        noteTaskBackoff(250)
                        return 'skip'
                      }
                      throw e
                    }
                  }
                } else {
                  try {
                    affordable = db.hasAffordableRoute(t, router, gate, eligibleKeys, t.work)
                  } catch (e) {
                    if (isTransientFsError(e)) {
                      noteTaskBackoff(250)
                      return 'skip'
                    }
                    throw e
                  }
                  if (affordable) {
                    const rwSpec = rwFactsSpecForTask(t)
                    const warmed = resolveRoFactsForTick(
                      t.spec.repo,
                      repo,
                      rwFacts,
                      rwFactsStatusCache,
                      factsCache,
                      rwWarmupTracker,
                      { factsCacheKey: rwSpec.cacheKey, arg: rwSpec.arg },
                    )
                    if (warmed.status === 'warming') return 'skip'
                    if (warmed.status === 'error') {
                      if (warmed.transient) {
                        noteTaskBackoff(250)
                        return 'skip'
                      }
                      if (db.markPendingBlocked(t, 'PREPARE_FAILED: ' + warmed.error)) {
                        blockedThisTick.add(t.id)
                        schedule()
                      }
                      return 'skip'
                    }
                  }
                }
                if (!affordable) {
                  // Record idle-achievable tasks skipped ONLY by current memory saturation so if
                  // smaller tasks admit around them in this tick, they immediately enter
                  // `backfillQueue` and qualify for a memory-accumulation hold!
                  if (memorySkipped.length < 8 && !memorySkippedIds.has(t.id)) {
                    const minNeed = db.minOpenBudgetedMemoryMiB(t, router, eligibleKeys)
                    const cls: AccessClass = t.node.access === 'rw' ? 'rw' : 'ro'
                    const maxAch =
                      cls === 'rw'
                        ? preGate.maxAchievableWriterBudget
                        : preGate.maxAchievableReaderBudget
                    if (Number.isFinite(minNeed) && minNeed <= maxAch) {
                      const loc = (cls === 'ro' ? roLocById : rwLocById).get(t.id)
                      if (loc) {
                        memorySkippedIds.add(t.id)
                        memorySkipped.push({
                          cls,
                          callerKey: loc.callerKey,
                          runKey: loc.runKey,
                          taskId: t.id,
                          itemIndex: loc.itemIndex,
                        })
                      }
                    }
                  }
                  return 'skip'
                }
              } else if (t.node.access === 'rw' && r.keys.length > 0) {
                return 'skip'
              }
            }
            return 'ok'
          },
          classScan,
          {
            roSnapshotKey: roCacheKey,
            rwSnapshotKey: rwCacheKey,
            priorityRo: pinnedRoLoc,
            priorityRw: pinnedLoc,
            reopenRo: reopenRoForWarmup,
            reopenRw: reopenRwForWarmup,
          },
        )
        const itemByTask = new Map(runnable.map((it) => [it.task.id, it]))
        const batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[] = []
        const batchIdxByTask = new Map<string, number>()
        for (const it of runnable) {
          try {
            const built = intent(it.task, factsCache, depCache, roFactsStatusCache, rwFactsStatusCache)
            if (built === 'warming') continue
            batchIdxByTask.set(it.task.id, batch.length)
            batch.push({ task: it.task.id, work: built.work, facts: built.facts })
          } catch (e) {
            // R39 P2-13: Classify transient FS/DB errors during `intent()` workspace inspection so
            // they schedule class-specific 250ms retry instead of permanently blocking valid tasks!
            if (isTransientFsError(e) || isTransientDbError(e)) {
              if (it.access === 'rw') nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
              else nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
              continue
            }
            if (db.markPendingBlocked(it.task, 'PREPARE_FAILED: ' + err(e))) {
              blockedThisTick.add(it.task.id)
            }
            schedule()
          }
        }
        const admittedHostIds = new Set<string>()
        const admittedTaskIds = new Set<string>()
        let jobs: Job[] = []
        // R35 P2-06, R36 P2-15 & R38 P2-03: Consume per-class transient admission errors AND catch
        // transient DB contention acquiring the outer `BEGIN IMMEDIATE` transaction so affected
        // classes always schedule bounded 250ms delayed reopening instead of stalling 5s!
        if (batch.length) {
          try {
            jobs = db.admit(batch, router, gate, count)
            const transientCls = db.consumeLastAdmitTransientClasses()
            if (transientCls.rw) nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
            if (transientCls.ro) nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
          } catch (e) {
            if (isTransientDbError(e) || isTransientFsError(e)) {
              if (batch.some((b) => b.work.writer)) nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
              if (batch.some((b) => !b.work.writer)) nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
            } else {
              throw e
            }
          }
        }
        let admittedWriter = false
        let lastAdmittedBatchIdx = -1
        for (const j of jobs) {
          admittedTaskIds.add(j.task)
          const bIdx = batchIdxByTask.get(j.task)
          if (bIdx !== undefined && bIdx > lastAdmittedBatchIdx) lastAdmittedBatchIdx = bIdx
          if (j.hostId) admittedHostIds.add(j.hostId)
          const fi = itemByTask.get(j.task)
          if (fi) {
            recordAdmitted(fairState, fi, { deferAgedReset: hasAgedEligibleWriter })
            if (fi.access === 'rw') {
              admittedWriter = true
              rwFacts.noteAdmitted(rwFactsSpecForTask(fi.task).cacheKey)
            } else {
              roFacts.noteAdmitted(fi.task.spec.repo)
            }
          }
          if (
            j.hostId &&
            j.hostId !== j.attempt &&
            (j.width ?? 1) > 1 &&
            (j.admittedIncrement ?? 0) > 0
          ) {
            manager.noteLaneAttached(j.hostId, j.attempt, j.admittedIncrement!)
          }
        }
        if (admittedTaskIds.size > 0) {
          if (rwPendingCache) advanceAgedCursorsOnAdmit(rwPendingCache, rwAgeCursors, admittedTaskIds)
          if (roPendingCache) advanceAgedCursorsOnAdmit(roPendingCache, roAgeCursors, admittedTaskIds)
        }
        if (hasAgedEligibleWriter && admittedWriter) {
          fairState.agedWriterStreak = Math.max(1, fairState.agedWriterStreak)
        }
        // Flip per-resource `nextAgedClassByKey` on the actual admitted endpoint/account, on any
        // `contentionKey` that actively suppressed the losing class in this tick (so fallback
        // routing by the selected winner can NEVER leave the suppressed class locked out!), and
        // on `'slot'` whenever `count < 2`.
        const jobByTask = new Map(jobs.map((j) => [j.task, j]))
        const rwPrioJob = activePrioRw ? jobByTask.get(activePrioRw.loc.item.task.id) : undefined
        const roPrioJob = activePrioRo ? jobByTask.get(activePrioRo.loc.item.task.id) : undefined
        if (rwPrioJob) {
          setNextAgedClass(fairState, 'ep:' + rwPrioJob.source, 'ro')
          if (rwPrioJob.repo.network) {
            setNextAgedClass(fairState, 'acc:' + accountKey(rwPrioJob.repo, rwPrioJob.endpoint), 'ro')
          }
          if (contentionKey) setNextAgedClass(fairState, contentionKey, 'ro')
          else setNextAgedClass(fairState, 'mem', 'ro')
          if (count < 2) setNextAgedClass(fairState, 'slot', 'ro')
        }
        if (roPrioJob) {
          setNextAgedClass(fairState, 'ep:' + roPrioJob.source, 'rw')
          if (roPrioJob.repo.network) {
            setNextAgedClass(fairState, 'acc:' + accountKey(roPrioJob.repo, roPrioJob.endpoint), 'rw')
          }
          if (contentionKey) setNextAgedClass(fairState, contentionKey, 'rw')
          if (count < 2) setNextAgedClass(fairState, 'slot', 'rw')
        }
        // Unpin a priority candidate ONLY if it was actually attempted by `db.admit()` (or blocked
        // during `intent()`) and failed to admit — NEVER unpin unattempted tail candidates skipped
        // solely because `count` filled earlier!
        const lastAttemptedBatchIdx = jobs.length >= count ? lastAdmittedBatchIdx : batch.length - 1
        if (
          rwAgeCursors.pinnedId &&
          itemByTask.has(rwAgeCursors.pinnedId) &&
          !admittedTaskIds.has(rwAgeCursors.pinnedId) &&
          rwPendingCache
        ) {
          const bIdx = batchIdxByTask.get(rwAgeCursors.pinnedId)
          if (bIdx === undefined || bIdx <= lastAttemptedBatchIdx) {
            unpinFailedAgedCandidate(rwPendingCache, rwAgeCursors, rwAgeCursors.pinnedId)
          }
        }
        if (
          roAgeCursors.pinnedId &&
          itemByTask.has(roAgeCursors.pinnedId) &&
          !admittedTaskIds.has(roAgeCursors.pinnedId) &&
          roPendingCache
        ) {
          const bIdx = batchIdxByTask.get(roAgeCursors.pinnedId)
          if (bIdx === undefined || bIdx <= lastAttemptedBatchIdx) {
            unpinFailedAgedCandidate(roPendingCache, roAgeCursors, roAgeCursors.pinnedId)
          }
        }
        const admitted = jobs.length
        if (gate.memoryBlocked) classScan.sweepMemoryBlocked = true
        if (admitted > 0) {
          // Preserve sweepMemoryBlocked across partial admissions whenever memoryBlocked occurred
          // or unfinished work remains in this sweep, so idle-host drain still triggers at sweep end.
          if (!gate.memoryBlocked && !moreInSweep) classScan.sweepMemoryBlocked = false
          // O(|admitted|) in-place cache patching ONLY when the post-commit live DB pending version
          // matches the exact committed fast-patch version token (rejecting concurrent external
          // submissions so they can NEVER be hidden by a stale scheduler snapshot!).
          const fast = db.lastAdmitFastPatched()
          const admittedRoIds = new Set<string>()
          const admittedRwIds = new Set<string>()
          for (const j of jobs) {
            if (j.workspace.writer) admittedRwIds.add(j.task)
            else admittedRoIds.add(j.task)
          }
          const nextSnapshotKeys: { ro?: string; rw?: string } = {}
          if (admittedRoIds.size > 0) {
            const liveRoDbKey = db.pendingClassCacheKey('ro')
            if (
              fast.ro !== undefined &&
              fast.roFrom !== undefined &&
              roPendingCache &&
              fast.roFrom === roPendingCache.dbVer &&
              liveRoDbKey === fast.ro
            ) {
              const allRoRemoved = new Set<string>(admittedRoIds)
              for (const rid of fast.roRemoved ?? []) {
                allRoRemoved.add(rid)
              }
              const nextRoKey = `${fast.ro}:${fairState.roVersion}`
              advanceAgedCursorsOnAdmit(roPendingCache, roAgeCursors, allRoRemoved)
              if (
                patchPendingClassCacheOnAdmit(
                  roPendingCache,
                  allRoRemoved,
                  nextRoKey,
                  roAgeCursors,
                  fast.ro,
                  fairState.roVersion,
                  fairState,
                )
              ) {
                nextSnapshotKeys.ro = nextRoKey
              } else {
                roPendingCache = undefined
              }
            } else {
              roPendingCache = undefined
            }
          }
          if (admittedRwIds.size > 0) {
            const liveRwDbKey = db.pendingClassCacheKey('rw')
            if (
              fast.rw !== undefined &&
              fast.rwFrom !== undefined &&
              rwPendingCache &&
              fast.rwFrom === rwPendingCache.dbVer &&
              liveRwDbKey === fast.rw
            ) {
              const allRwRemoved = new Set<string>(admittedRwIds)
              for (const rid of fast.rwRemoved ?? []) {
                allRwRemoved.add(rid)
              }
              const nextRwKey = `${fast.rw}:${fairState.rwVersion}`
              advanceAgedCursorsOnAdmit(rwPendingCache, rwAgeCursors, allRwRemoved)
              if (
                patchPendingClassCacheOnAdmit(
                  rwPendingCache,
                  allRwRemoved,
                  nextRwKey,
                  rwAgeCursors,
                  fast.rw,
                  fairState.rwVersion,
                  fairState,
                )
              ) {
                nextSnapshotKeys.rw = nextRwKey
              } else {
                rwPendingCache = undefined
              }
            } else {
              rwPendingCache = undefined
            }
          }
          reconcileClassScanAfterAdmit(
            classScan,
            ro,
            rw,
            pulled,
            admittedTaskIds,
            admitted >= count,
            memorySkipped,
            nextSnapshotKeys,
          )
        }
        const drainableIdle = idle.find(
          (hid) =>
            !admittedHostIds.has(hid) &&
            Number(db.row('SELECT used FROM host_open_lanes WHERE host=?', hid)?.used ?? 0) === 0,
        )
        if (admitted > 0 && (hasAgedEligibleWriter || Boolean(backfillHold)) && drainableIdle) {
          manager.drain(drainableIdle)
        }
        // R37 P2-11: Merge candidate-level transient marker deadlines ONLY for tasks that remained
        // unadmitted and non-blocked (successful fallback route B avoids unnecessary 250ms reopens!).
        for (const tid of roCandidateTransientTasks) {
          if (!admittedTaskIds.has(tid) && !blockedThisTick.has(tid)) {
            nextRoBackoffMs = Math.min(nextRoBackoffMs, 250)
            break
          }
        }
        for (const tid of rwCandidateTransientTasks) {
          if (!admittedTaskIds.has(tid) && !blockedThisTick.has(tid)) {
            nextRwBackoffMs = Math.min(nextRwBackoffMs, 250)
            break
          }
        }
        // R34 P2-03 & R35 P2-05: Register per-class earliest backoff deadlines unconditionally AND
        // keep an expired-backoff reopen signal alive until the affected class actually reopens!
        if (Number.isFinite(nextRoBackoffMs)) scheduleBackoff(nextRoBackoffMs, 'ro')
        if (Number.isFinite(nextRwBackoffMs)) scheduleBackoff(nextRwBackoffMs, 'rw')
        // Continue sweeping if any job admitted, uninspected candidates remain in this sweep, OR
        // a deferred warmup/backoff settled and its class sweep just finished!
        const needWarmupReopen =
          ((warmupTracker.hasSettled() || backoffTracker.hasExpired('ro')) && classScan.ro.done) ||
          ((rwWarmupTracker.hasSettled() || backoffTracker.hasExpired('rw')) && classScan.rw.done)
        if (admitted > 0 || moreInSweep || needWarmupReopen) schedule()
        else {
          const starved = gate.starved || classScan.sweepMemoryBlocked
          classScan.sweepMemoryBlocked = false
          if ((drainableIdle || gate.pressure !== 'green') && starved) {
            if (drainableIdle) manager.drain(drainableIdle)
            if (!pressureTimer) {
              pressureTimer = setTimeout(() => {
                pressureTimer = undefined
                schedule()
              }, gate.pressure === 'red' ? 500 : 250)
              pressureTimer.unref?.()
            }
          }
        }
      }
      scheduleRecovery()
    }
    // Catch up raw SQL transitions and writes from other connections.
    waits.flush()
  } catch (e) {
    console.error('Scheduler:', err(e))
  }
}
function reply(id: string, value: unknown, error?: string) {
  port.postMessage({ id, value, error })
}
async function roster(a: Roster, session: string, admin: boolean, cwd?: string) {
  if (a.op === 'list' || a.op === 'check') refresh(true)
  if (a.op === 'check') {
    check(a.repo, 'Specify an Omen repo ID')
    // R34 P2-07, R35 P2-09/P2-10 & R36 P2-17: Capture config+rev atomically, execute BOTH
    // automatic project resolution (`writerKind`/`gitState`) AND facts discovery off the scheduler
    // thread, and retry once (on BOTH success AND rejection!) if the registry revision changed
    // during the await — always returning the exact `snap.rev` used!
    for (let attempt = 0; attempt < 2; attempt++) {
      const snap = current
      let resolved: {
        key: string
        repo: Repo
        register: boolean
        facts: RepoFacts
      }
      try {
        resolved = await runBoundedVerifyWorker<{
          key: string
          repo: Repo
          register: boolean
          facts: RepoFacts
        }>({
          mode: 'resolve-roster-check',
          cfg: snap.cfg,
          requested: a.repo,
          cwd,
          access: a.access ?? 'ro',
        })
      } catch (e) {
        if (attempt === 0 && current.rev !== snap.rev) continue
        throw e
      }
      if (attempt === 0 && current.rev !== snap.rev) continue
      const sources = resolvedRepoSources(snap.cfg, resolved.repo).filter(
        (k) => snap.cfg.sources[k]?.enabled,
      )
      return {
        repo: resolved.key,
        automatic: !!resolved.repo.automatic,
        registered: !resolved.register,
        access: resolved.repo.write ? 'rw' : 'ro',
        network: resolved.repo.network,
        web: !!resolved.repo.web,
        sources,
        facts: {
          writerKind: resolved.facts.writerKind,
          deps: resolved.facts.deps,
          verifyKind: resolved.facts.verifyKind,
          verify: resolved.facts.verify,
        },
        rev: snap.rev,
      }
    }
  }
  const c = current.cfg
  if (a.op === 'list')
    return {
      version: VERSION,
      rev: current.rev,
      repos: grants(c),
      autoGrant: c.autoGrant ? (c.autoGrant.byName ? 'cwd-or-name' : 'cwd') : false,
      roles: Object.keys(c.roles),
      sources: Object.keys(c.sources).length,
      enabled: Object.keys(c.sources).filter((s) => c.sources[s].enabled),
      cooldowns: db.health(),
    }
  if (a.op === 'show')
    return {
      rev: current.rev,
      roles: c.roles,
      overrides: overrides.get(session),
      sources: Object.fromEntries(
        Object.entries(c.sources).filter(
          ([k, s]) => (!a.source || a.source === k) && (!a.pool || s.pool === a.pool),
        ),
      ),
    }
  if (a.op === 'resolve') {
    check(a.role && c.roles[a.role], 'Role required')
    return {
      role: a.role,
      chain: overrides.get(session)?.[a.role] ?? c.roles[a.role].chain,
      rev: current.rev,
    }
  }
  if (a.scope === 'session') {
    check(
      ['bind', 'chain'].includes(a.op) &&
        a.role &&
        a.chain?.length &&
        a.chain.every((p) => c.roles[a.role!]?.chain.includes(p)),
      'Invalid session edit: session scope only supports bind/chain narrowing for a role; use CLI `omen models prefer` for source priority',
    )
    overrides.set(session, { ...overrides.get(session), [a.role]: a.chain })
    return { role: a.role, chain: a.chain }
  }
  check(admin || c.manageFromMcp, 'User configuration access disabled')
  check(a.rev === current.rev, 'Revision conflict')
  const before = current,
    next = structuredClone(c)
  let warnings: string[] = []
  if (a.op === 'sync') {
    const found = await discover()
    warnings = found.warnings
    next.sources = mergeDiscovered(next.sources, found.sources)
  } else change(next, a)
  save(before, next)
  refresh()
  return { rev: current.rev, warnings }
}
port.on('message', async ({ id, op, args, session, admin, cwd, caller }) => {
  try {
    if (op === 'disconnect') {
      overrides.delete(session)
      liveSessions.delete(session)
      return
    }
    if (session) liveSessions.add(session)
    if (op === 'abort') {
      waits.abort(id)
      partialReads.get(id)?.abort()
      return
    }
    if (op === 'reauthorized') {
      check(admin, 'Local operator required')
      const cfg = current.cfg
      for (const repo of Object.values(cfg.repos)) {
        for (const k of resolvedRepoSources(cfg, repo)) {
          const ep = cfg.sources[k]
          if (
            repo.network &&
            profileKey(repo, ep) === args.profile &&
            (!args.provider || args.provider === ep.provider)
          )
            db.reauthorized(repo, ep)
        }
      }
      schedule()
      monitorQuotas(true)
      return reply(id, { state: 'eligible for a gated retry' })
    }
    if (op === 'reverify') {
      check(admin, 'Local operator required')
      refresh(true)
      // R39 P2-12 & R40 P2-10: Perform BOTH pre-snapshot + baseline discovery AND frozen
      // verification + post-snapshot hashing entirely off the scheduler thread!
      const res = await reverifyCopyTask(db, current.cfg, String(args.task), {
        reserveVerifyMemory,
        resolveCopyBaselineOffThread: (repo, work, expectedDigest) =>
          runBoundedVerifyWorker<{
            snap: ValidatedCopyBaselineSnapshot
            facts: RepoFacts
            preSnap: ReturnType<typeof copySnapshot>
          }>({
            mode: 'resolve-copy-reverify-facts',
            repo,
            work,
            expectedDigest,
          }),
        runCopyReverifyOffThread: (reverifyArgs) => runAbortableCopyReverifyWorker(reverifyArgs),
      })
      return reply(id, res)
    }
    if (op === 'apply') {
      check(admin, 'Local operator required')
      refresh(true)
      const t = db.task(String(args.task))
      check(
        t.phase === 'succeeded' &&
          t.expected &&
          t.verifiedDigest &&
          t.verifiedDigest === t.expected &&
          t.work?.kind === 'copy' &&
          t.ref,
        'Apply requires a successful verified unaccepted copy Writer',
      )
      check(allowed(db.job(t.ref)), 'Project authorization changed')
      check(
        db.all(t.run).every((x) => x.phase === 'succeeded'),
        'Run has incomplete or unverified tasks',
      )
      check(
        db.row('SELECT holder FROM leases WHERE k=?', 'path:' + t.work.path)?.holder === t.id,
        'Missing copy lease',
      )
      const origin = t.work.origin
      check(
        !db
          .rows("SELECT k FROM leases WHERE k LIKE 'path:%'")
          .some((row) => overlap(origin, row.k.slice(5))) &&
          !db.row('SELECT 1 FROM leases WHERE k=?', 'inode:' + t.work.originIdentity),
        'Source busy',
      )
      const previous = db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", t.id)
      check(!previous, 'Already applied')
      const locks: number[] = []
      try {
        for (const key of resources(t.work))
          locks.push(kernelLock(join(state, 'lock-' + hash(key))))
        const paths = applyCopy(t.work, t.expected, {
          taskId: t.id,
          db,
          verifiedDigest: t.verifiedDigest,
        })
        if (!db.row("SELECT 1 FROM events WHERE task=? AND kind='applied'", t.id)) {
          db.event(t, 'applied', String(paths.length))
        }
        return reply(id, { task: t.id, applied: paths })
      } finally {
        for (const fd of locks) closeSync(fd)
      }
    }
    if (op === 'integrate') {
      check(admin, 'Local operator required')
      refresh(true)
      const res = await integrateRun(db, current.cfg, String(args.run), {
        merge: Boolean(args.merge),
        configProvider: () => {
          refresh(true)
          return current.cfg
        },
        reserveVerifyMemory,
      })
      return reply(id, res)
    }
    if (op === 'gc') {
      check(admin, 'Local operator required')
      refresh(true)
      const opts = gcOptions.parse(args ?? {})
      const res = await runCoordinatedGc(opts)
      return reply(id, res)
    }
    if (op === 'receipt') {
      check(admin, 'Local operator required')
      const receipt = db.receipt(args.ref, args.amount)
      schedule()
      return reply(id, receipt)
    }
    if (op === 'usage') {
      const cfg = current.cfg
      if (admin && args?.refresh) monitorQuotas(true)
      if (admin && args?.source) {
        const r = cfg.repos[args.repo],
          e = cfg.sources[args.source]
        check(
          e?.quota === 'manual' && r && repoAllowsSource(cfg, r, args.source),
          'Manual quota source required',
        )
        const remaining = Number(args.percent)
        check(
          Number.isFinite(remaining) && remaining >= 0 && remaining <= 100,
          'Invalid quota percentage',
        )
        db.updateQuota(r, e, { remaining, observedAt: Date.now(), origin: 'manual' })
        schedule()
      }
      return reply(id, {
        ...db.balances(),
        metrics: { ...db.metrics(), waits: waits.metrics() },
        hosts: db.hosts().map(({ id, state, width, used, base, extra, cursor }) => ({
          id,
          state,
          width,
          used,
          reservedMiB: base + Math.max(0, used - 1) * extra,
          cursor,
        })),
        admission: cfg.admission,
        providerWindows: db.rows('SELECT * FROM provider_windows'),
        sources: db.sourceStats(current.cfg),
        cooldowns: db.health(),
        quota: Object.entries(cfg.repos).flatMap(([repo, r]) =>
          resolvedRepoSources(cfg, r).map((k) => ({
            repo,
            source: k,
            snapshot: db.quota(r, cfg.sources[k]) ?? null,
          })),
        ),
      })
    }
    if (op === 'ps') {
      check(admin, 'Local operator required')
      refresh(true)
      manager.reconcile(current.cfg.admission, false, false)
      return reply(
        id,
        db.ps(
          current.cfg,
          requests.ps.parse(args ?? {}),
          liveSessions,
          manager.hostTelemetry(current.cfg.admission),
        ),
      )
    }
    if (op === 'roster')
      return reply(id, await roster(requests.roster.parse(args), session, !!admin, cwd))
    if (op === 'wait') return waits.wait(id, requests.wait.parse(args))
    if (op === 'run') {
      const a: Submit = requests.run.parse(args)
      a.overrides = { ...overrides.get(session), ...a.overrides }
      // A CLI registration can precede the debounced file watcher.
      refresh(true)
      const binding = resolveProject(current.cfg, a.repo, cwd, a.access)
      a.repo = binding.key
      if (binding.register) {
        const next = structuredClone(current.cfg)
        next.repos[binding.key] = binding.repo
        save(current, next)
        refresh(true)
      }
      // If resuming immediately while background archiving is still pending, wait up to 10.5s
      // (matching the 10s archive timeout) until archiveState transitions to ready/failed.
      if (a.resume) {
        try {
          const prior = db.task(a.resume)
          if (prior.ref && prior.session && prior.archiveState === 'pending') {
            const archiveFile = join(dir(prior.ref), 'native-session')
            const deadline = Date.now() + 10500
            while (Date.now() < deadline) {
              manager.reconcile(current.cfg.admission, false, false)
              if (existsSync(archiveFile)) {
                db.setAttemptResumable(prior.ref, true)
                break
              }
              const latest = db.task(a.resume)
              if (latest.archiveState === 'ready' || latest.archiveState === 'failed') break
              await sleep(25)
            }
          }
        } catch {}
      }
      const parsedCaller = caller !== undefined ? callerMeta.safeParse(caller) : undefined
      const baseCaller = parsedCaller?.success ? parsedCaller.data : undefined
      const remote = cwd === undefined || Boolean(baseCaller?.remote)
      const persistedCaller: PersistedCaller = {
        via: baseCaller?.via ?? (admin ? 'cli' : 'unknown'),
        ...(baseCaller?.client ? { client: baseCaller.client } : {}),
        ...(baseCaller?.clientVersion ? { clientVersion: baseCaller.clientVersion } : {}),
        ...(!remote && (baseCaller?.cwd || cwd)
          ? { cwd: baseCaller?.cwd ?? sanitizePathText(cwd, 4096) }
          : {}),
        ...(!remote && baseCaller?.pid ? { pid: baseCaller.pid } : {}),
        ...(!remote && baseCaller?.ppid ? { ppid: baseCaller.ppid } : {}),
        ...(baseCaller?.conversationId ? { conversationId: baseCaller.conversationId } : {}),
        ...(baseCaller?.paneId ? { paneId: baseCaller.paneId } : {}),
        remote,
        session,
        reqKey: a.key,
      }
      const res = db.submit(a, router, persistedCaller)
      schedule()
      if (a.waitMs) return waits.wait(id, { run: res.run, after: 0, mode: 'all', ms: a.waitMs }, true)
      return reply(id, res)
    }
    if (op === 'reconcile') {
      check(admin, 'Local operator required')
      if (args.integration) {
        refresh(true)
        const resolution = args.resolution === 'published' ? 'published' : 'failed'
        const result = reconcileIntegration(
          db,
          current.cfg,
          String(args.integration),
          String(args.run),
          resolution,
        )
        schedule()
        return reply(id, result)
      }
      const j = db.job(String(args.attempt))
      check(
        args.confirm === j.task && !launching.has(j.attempt),
        'Confirmation does not match task',
      )
      const cgroupPath = join(dir(j.attempt), 'cgroup')
      const hasCgroup = probeFileExistsStrict(cgroupPath)
      if (!portable) {
        const unitState = await exec(
          'systemctl',
          ['--user', 'show', unit(host(j)), '-p', 'ActiveState', '--value'],
          { timeout: 5000 },
        )
        check(['inactive', 'failed'].includes(unitState.stdout.trim()), 'Supervisor not stopped')
      } else if (!hasCgroup) {
        const ownerPath = join(dir(host(j)), 'owner')
        const hostRow = j.hostId
          ? db.row('SELECT state, group_id FROM hosts WHERE id=?', j.hostId)
          : undefined
        // R39 P1-04 & R45 P1-03: Use nonblocking metadata probes (`probeFileExistsStrict` +
        // `readSmallTextNonBlocking`) for `cgroup`, `owner`, and `claimed`!
        const ownerGroup = probeFileExistsStrict(ownerPath)
          ? readSmallTextNonBlocking(ownerPath).trim()
          : (hostRow?.group_id ?? '')
        if (ownerGroup) {
          check(emptyGroup(host(j), ownerGroup), 'Process tree still active')
        } else {
          // Round 21 P1-02: Allow operator reconcile in process mode when durable ownership/claim
          // evidence proves the supervisor never launched!
          check(
            !probeFileExistsStrict(join(dir(j.attempt), 'claimed')) &&
              (!j.hostId || !manager.isHostSpawning(j.hostId)),
            'No proven process group',
          )
        }
      }
      if (hasCgroup) {
        check(
          emptyGroup(host(j), readSmallTextNonBlocking(cgroupPath).trim()),
          'Process tree still active',
        )
      }
      // R40 P2-11: Run Copy manifest / Git worktree recovery for preparing attempts off-thread and
      // outside SQLite's write lock before committing operator reconciliation!
      let preRecovered: RecoveredAllocation | undefined
      const recOutbox = db.row(
        'SELECT state FROM dispatch_outbox WHERE attempt_id=?',
        j.attempt,
      ) as { state: string } | undefined
      const recTask = db.task(j.task)
      if (
        recTask.phase === 'reconcile' &&
        recTask.ref === j.attempt &&
        recTask.epoch === j.epoch &&
        recOutbox?.state === 'preparing' &&
        !(recTask.work && recTask.work.writer && recTask.work.kind !== 'preparing')
      ) {
        preRecovered = await runBoundedVerifyWorker<RecoveredAllocation>({
          mode: 'recover-allocated-workspace',
          repo: j.repo,
          attemptId: j.attempt,
          taskId: j.task,
        })
      }
      const result = db.reconcile(j, preRecovered)
      schedule()
      return reply(id, result)
    }
    if (op === 'control') {
      const parsed = requests.control.parse(args)
      if (parsed.op === 'integrate') {
        refresh(true)
        const reqKey = 'control:' + parsed.key
        const digest = hash(stable(parsed))
        const res = await integrateRun(db, current.cfg, parsed.target, {
          merge: Boolean(admin && parsed.merge),
          expectedEpoch: parsed.epoch,
          reqKey,
          reqDigest: digest,
          configProvider: () => {
            refresh(true)
            return current.cfg
          },
          reserveVerifyMemory,
        })
        return reply(id, res)
      }
      if (parsed.op === 'retry') {
        // P2-01: Validate digest & reserve idempotency key BEFORE any async quarantine restore!
        const reqKey = 'control:' + parsed.key
        const slot = db.reserveRequest(reqKey, parsed)
        if ('cached' in slot) return reply(id, slot.cached)
        try {
          await restoreQuarantinedForRetryAsync(db, parsed.target, parsed.epoch)
          const res = db.control(parsed, { key: reqKey, digest: slot.digest })
          schedule()
          return reply(id, res)
        } catch (e) {
          db.releasePendingRequest(reqKey, slot.digest)
          throw e
        }
      }
      const res = db.control(parsed)
      schedule()
      return reply(id, res)
    }
    if (op === 'read') {
      const a = requests.read.parse(args)
      const ref = a.task ? db.all(a.ref).find((t) => t.node.id === a.task)?.ref : a.ref
      check(ref, 'Unknown task reference')
      const folder = db.artifactDir(ref)
      if (a.part === 'partial') {
        const lane = db.row(
          'SELECT a.task, a.closed, session, turn FROM attempts a LEFT JOIN host_attempts h ON h.attempt=a.id WHERE a.id=?',
          ref,
        )
        check(lane, 'Unknown attempt')
        const task = db.task(lane.task)
        const current = task.ref === ref
        const ctrl = transferableAbortController()
        partialReads.set(id, ctrl)
        try {
          const page = await runBoundedVerifyWorker({
            mode: 'read-partial', folder, cursor: a.cursor, tokens: a.tokens,
            threadId: lane.session || (current && lane.closed && task.session) || db.job(ref).session,
            turnId: lane.turn || undefined,
            stopReason: current ? task.stopReason : undefined,
            maxBytes: MAX_PARTIAL_BYTES, signal: ctrl.signal,
          })
          if (!ctrl.signal.aborted) reply(id, page)
        } catch (e) {
          if (!ctrl.signal.aborted) throw e
        } finally {
          if (partialReads.get(id) === ctrl) partialReads.delete(id)
        }
        return
      }
      const p = join(folder, a.part)
      // R46 P1-03 & R49 P2-12: Stream-page arbitrarily large (>64 MiB) artifacts OFF the scheduler
      // thread with nonblocking regular-file validation (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync`)!
      const paged = await runBoundedVerifyWorker<{ content: string; next: number | null }>({
        mode: 'read-artifact-page',
        path: p,
        cursor: a.cursor,
        tokens: a.tokens,
      })
      return reply(id, paged)
    }
    if (op === 'events') {
      const run = String(args.run),
        seq = Number(args.after) || 0
      return reply(
        id,
        db.rows('SELECT * FROM events WHERE run=? AND seq>? ORDER BY seq LIMIT 200', run, seq),
      )
    }
    throw Error('Unknown operation')
  } catch (e) {
    reply(id, null, err(e))
  }
})
try {
  db.cleanupStalePendingControlRequests()
  recoverIntegrations(db, current.cfg)
  recoverGcReclaims(db, current.cfg)
  recoverCopyApplies(db)
} catch (e) {
  console.error('Startup recovery:', err(e))
}
monitorQuotas()
setInterval(() => monitorQuotas(), 15000).unref()
setInterval(schedule, 5000).unref()
// P1-02: Shared in-process GC execution coordinator unifying manual `op === 'gc'` and periodic GC!
let gcChain: Promise<unknown> = Promise.resolve()
let gcInFlight = 0
function runCoordinatedGc(opts: Parameters<typeof runGcAsync>[2]) {
  gcInFlight++
  const run = gcChain
    .catch(() => {})
    .then(() => runGcAsync(db, current.cfg, opts))
    .finally(() => {
      gcInFlight = Math.max(0, gcInFlight - 1)
    })
  gcChain = run
  return run
}
setInterval(() => {
  if (gcInFlight > 0) return
  void runCoordinatedGc({ pruneObjects: false }).catch((e) => {
    console.error('GC:', err(e))
  })
}, 6 * 3600 * 1000).unref()
schedule()
port.postMessage({ ready: true, version: workerData.version })
