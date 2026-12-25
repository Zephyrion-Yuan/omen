import { authorized } from './fingerprints.js'
import { Admission, admitWithSlidingScan, type ScanState } from './admission.js'
import { HostManager, emptyGroup } from './host-manager.js'
import { resolveProject } from './auto.js'
import { grants, repoAllowsSource, resolvedRepoSources } from './project.js'
import { preflightVerify, resolveFacts } from './facts.js'
import { applyCopy, recoverCopyApplies } from './copy.js'
import { reverifyCopyTask } from './supervisor.js'
import { integrateRun, reconcileIntegration, recoverIntegrations } from './integrate.js'
import { recoverGcReclaims, restoreQuarantinedForRetryAsync, runGcAsync } from './gc.js'
import { memoryAvailable, type Charge } from './resources.js'
import { Store, type Task } from './storage/store.js'
import { VERSION } from './version.js'
import { workerData, parentPort, Worker } from 'node:worker_threads'
import { closeSync, readFileSync, existsSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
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
  json,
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
import { inspect, verifyWorkspace, kernelLock, overlap, resources } from './work.js'
import {
  callerMeta,
  gcOptions,
  requests,
  type Job,
  type PersistedCaller,
  type WorkspaceLease,
  type Query,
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
import { probeProfile, quotaKey } from './quota.js'
import { page } from './tokens.js'
const exec = promisify(execFile)
const port = parentPort!
const db = new Store(join(state, 'omen.db'))
let current = loadCached(),
  router = new Router(current.cfg)
const manager = new HostManager(db, schedule)
const waits = new Map<string, { args: Query; timer: NodeJS.Timeout; inline?: boolean }>()
const overrides = new Map<string, Record<string, string[]>>()
const liveSessions = new Set<string>()
const launching = new Set<string>()
const verifyCharges = new Map<string, Charge>()
const scanState: ScanState = { cursor: 0, sweepScanned: 0 }
async function reserveVerifyMemory(miB: number, signal: AbortSignal): Promise<() => void> {
  const token = id()
  const deadline = Date.now() + Math.min(current.cfg.timeoutMs, 120000)
  for (;;) {
    signal.throwIfAborted()
    const { charges, idle } = manager.reconcile(current.cfg.admission)
    const allCharges = [...charges, ...verifyCharges.values()]
    const l = current.cfg.admission
    let budget = l.workerBudgetMiB
    let headroom = memoryAvailable() - l.hostReserveMiB
    for (const c of allCharges) {
      budget -= Math.max(c.reserved, c.measured)
      headroom -= Math.max(0, c.reserved - c.measured)
    }
    if (miB <= Math.min(budget, headroom)) {
      verifyCharges.set(token, { reserved: miB, measured: 0, writer: true, starting: false })
      return () => {
        verifyCharges.delete(token)
        schedule()
      }
    }
    if (idle.length) manager.drain(idle[0])
    check(
      Date.now() < deadline,
      'Insufficient host memory headroom for integration verification (need ' +
        miB +
        ' MiB within workerBudgetMiB=' +
        l.workerBudgetMiB +
        ', hostReserveMiB=' +
        l.hostReserveMiB +
        ')',
    )
    await sleep(150, undefined, { signal })
  }
}
function allowed(j: Job) {
  return authorized(current.cfg, j)
}
const probing = new Map<string, number>()
function monitorQuotas(force = false) {
  const groups = new Map<string, { repo: Repo; endpoints: Map<string, Endpoint> }>()
  for (const repo of Object.values(current.cfg.repos)) {
    if (!repo.network) continue
    for (const source of resolvedRepoSources(current.cfg, repo)) {
      const e = current.cfg.sources[source]
      if (!e?.enabled || e.quota !== 'native') continue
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
function stop(j: Job) {
  privateDir(dir(j.attempt))
  writeFileSync(join(dir(j.attempt), 'stop'), 'stop', { mode: 0o600 })
}
function unstarted(j: Job, e: unknown) {
  const result = prepareFailure(e)
  atomic(join(dir(j.attempt), 'result'), JSON.stringify(result))
  db.finish(j, result, current.cfg)
  schedule()
}
function empty(j: Job) {
  const p = join(dir(j.attempt), 'cgroup')
  return existsSync(p) && emptyGroup(host(j), readFileSync(p, 'utf8'))
}
function workspaceWorker<T>(j: Job) {
  return new Promise<T>((resolve, reject) => {
    const worker = new Worker(new URL('./snapshot-worker.js', import.meta.url), { workerData: j })
    worker.once('message', resolve)
    worker.once('error', reject)
    worker.once('exit', (code) => reject(Error('Missing workspace result ' + code)))
  })
}
async function inspectAttempt(row: any) {
  const j: Job = row.job,
    a = j.attempt,
    folder = privateDir(dir(a))
  if (launching.has(a)) return
  const t = db.task(j.task)
  if (t.phase === 'reconcile') return
  launching.add(a)
  try {
    // Round 21 P1-03: Clean up any stranded unstarted attempt on an already-blocked task cleanly
    // without creating a tight retry loop.
    if (t.phase === 'blocked') {
      if (
        db.isJobProvenUnstarted(j, row.state) &&
        (!j.hostId || !manager.isHostSpawning(j.hostId))
      ) {
        if (db.blockIncompatibleAttempt(j, t.reason ?? 'Closed stranded unstarted attempt')) {
          schedule()
        }
      }
      return
    }
    const resumeCheck = db.inspectOutstandingResumeJob(t, j)
    if (row.state === 'preparing') {
      if (!resumeCheck.ok) {
        const changed =
          resumeCheck.action === 'requeue'
            ? db.requeueMismatchedResumeAttempt(j, resumeCheck.reason)
            : db.blockIncompatibleAttempt(j, resumeCheck.reason)
        if (changed) schedule()
        return
      }
      try {
        check(allowed(j) && t.phase !== 'cancelling', 'Preparation revoked')
        const work = await workspaceWorker<WorkspaceLease>(j)
        const liveTask = db.task(j.task)
        const liveResumeCheck = db.inspectOutstandingResumeJob(liveTask, { ...j, workspace: work })
        if (!liveResumeCheck.ok) {
          const changed =
            liveResumeCheck.action === 'requeue'
              ? db.requeueMismatchedResumeAttempt(j, liveResumeCheck.reason)
              : db.blockIncompatibleAttempt(j, liveResumeCheck.reason)
          if (changed) schedule()
          return
        }
        check(allowed(j) && liveTask.phase !== 'cancelling', 'Preparation revoked')
        db.prepared(j, work)
        schedule()
      } catch (e) {
        unstarted(j, e)
      }
      return
    }
    const done = existsSync(join(folder, 'result'))
    if (!resumeCheck.ok) {
      if (
        !done &&
        db.isJobProvenUnstarted(j, row.state) &&
        (!j.hostId || !manager.isHostSpawning(j.hostId))
      ) {
        const changed =
          resumeCheck.action === 'requeue'
            ? db.requeueMismatchedResumeAttempt(j, resumeCheck.reason)
            : db.blockIncompatibleAttempt(j, resumeCheck.reason)
        if (changed) schedule()
        return
      }
      stop(j)
      if (!done) {
        // Round 21 P1-01: Send cancellation-only control message to any running host without ever
        // launching a new host or submitting work!
        if (manager.cancelOnly(j)) return
        if (existsSync(join(folder, 'result'))) {
          schedule()
          return
        }
        // Host is dead or never launched: if still proven unstarted, close & refund cleanly;
        // otherwise move to `reconcile`!
        if (
          db.isJobProvenUnstarted(j, row.state) &&
          (!j.hostId || !manager.isHostSpawning(j.hostId))
        ) {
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
    if (t.phase === 'cancelling' || !allowed(j)) stop(j)
    if (done) {
      const result: Outcome = json(join(folder, 'result'))
      if (j.workspace.writer && !result.prepareFailed && !empty(j)) {
        setTimeout(schedule, 75)
        return
      }
      if (j.workspace.writer && !result.prepareFailed) {
        const snap = await workspaceWorker<{ digest: string; paths: string[] }>(j)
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
        atomic(join(folder, 'result'), JSON.stringify(result))
      }
      db.finish(j, result, current.cfg)
      schedule()
      return
    }
    if (!j.hostId) {
      if (empty(j) || !existsSync(join(folder, 'cgroup')))
        db.uncertain(j, 'Legacy attempt without terminal result')
      return
    }
    const claimed = existsSync(join(folder, 'claimed'))
    const cancel = t.phase === 'cancelling' || !allowed(j)
    if (!claimed && !existsSync(join(folder, 'job'))) {
      try {
        check(!cancel, 'Cancelled before launch')
        verifyWorkspace(j)
        atomicFast(join(folder, 'job'), JSON.stringify(j))
      } catch (e) {
        unstarted(j, e)
        return
      }
    }
    if (manager.dispatch(j, cancel)) return
    if (existsSync(join(folder, 'result'))) {
      schedule()
      return
    }
    const why = manager.failure(host(j))
    if (why && !claimed) {
      unstarted(j, why)
      return
    }
    if (j.workspace.writer) {
      db.uncertain(j, 'Writer host exited without terminal result')
      schedule()
      return
    }
    const file = join(folder, 'operations')
    const uncertain =
      claimed &&
      j.repo.network &&
      (!existsSync(file) || readFileSync(file, 'utf8').includes('"possiblyExternal":true'))
    const result: Outcome = {
      answer: '',
      fault: 'host_lost',
      uncertain,
      reason: 'Reader host exited',
    }
    atomic(join(folder, 'result'), JSON.stringify(result))
    db.finish(j, result, current.cfg)
    schedule()
  } catch (e) {
    db.uncertain(j, err(e).slice(0, 500))
    schedule()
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
): { work: WorkspaceLease; facts: RepoFacts } {
  const repo = current.cfg.repos[t.spec.repo]
  check(repo, 'Missing repository')
  const isWriter = t.node.access === 'rw'
  const cacheKey = t.spec.repo + ':' + (isWriter ? 'rw' : 'ro') + ':' + (t.node.verify ?? '')
  let facts = factsCache.get(cacheKey)
  if (!facts) {
    facts = resolveFacts(repo, isWriter, t.node.verify)
    if (isWriter) preflightVerify(facts, repo)
    factsCache.set(cacheKey, facts)
  }
  if (t.work) return { work: t.work, facts }
  if (!isWriter && t.node.deps.length) {
    const writers = db.all(t.run).filter((d) => t.node.deps.includes(d.node.id) && d.work?.writer)
    const writer = writers.length === 1 ? writers[0] : undefined
    if (writer?.work) {
      return {
        work: inspect(repo, writer.work.path, false, '', {
          originKind: writer.work.kind === 'copy' ? 'copy' : 'git',
          sourceTask: writer.id,
          ...(writer.work.kind === 'copy'
            ? {
                copyBaseline: writer.work.baseline,
                copyOriginIdentity: writer.work.originIdentity,
              }
            : {}),
        }),
        facts,
      }
    }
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
    const { charges, idle } = manager.reconcile(current.cfg.admission)
    const active = db.outstanding()
    for (const row of active) void inspectAttempt(row)
    const count = current.cfg.capacity - active.length
    if (count > 0) {
      const gate = new Admission(current.cfg.admission, [...charges, ...verifyCharges.values()])
      const pending = db.pending()
      const factsCache = new Map<string, RepoFacts>()
      const { admitted, continueSweep } = admitWithSlidingScan(
        pending,
        count,
        scanState,
        (t) => {
          if (t.node.access === 'rw' && gate.writersFull) return 'skip'
          const repo = current.cfg.repos[t.spec.repo]
          if (repo) {
            const r = db.candidates(t, router)
            if (r.original > 0 && !r.keys.length) {
              if (t.phase !== 'waiting') db.tx(() => db.persist(t, 'waiting', 'Capacity cooldown'))
              return 'skip'
            }
            if (r.keys.length > 0 && !db.hasOpenCapacity(t, router, r.keys)) return 'skip'
          }
          return 'ok'
        },
        (t) => {
          try {
            const { work, facts } = intent(t, factsCache)
            return { task: t.id, work, facts }
          } catch (e) {
            db.persist(t, 'blocked', 'PREPARE_FAILED: ' + err(e))
            schedule()
            return undefined
          }
        },
        (batch, remaining) => db.admit(batch, router, gate, remaining).length,
      )
      if (admitted > 0 || continueSweep) schedule()
      else if (pending.length && idle.length && gate.starved) {
        manager.drain(idle[0])
        setTimeout(schedule, 250)
      }
      scheduleRecovery()
    }
    for (const [id, w] of waits) {
      const out = db.query(w.args)
      if ('complete' in out && (out.complete || (w.args.mode === 'any' && out.ready?.length)))
        reply(id, out)
    }
  } catch (e) {
    console.error('Scheduler:', err(e))
  }
}
function compact(value: any) {
  if (!value.complete || value.state !== 'succeeded') return value
  const ready = value.ready ?? []
  return {
    run: value.run,
    epoch: value.epoch,
    seq: value.seq,
    state: value.state,
    ...(value.summary
      ? { summary: value.summary, reviewRounds: value.reviewRounds }
      : { results: Object.fromEntries(ready.map((r: any) => [r.name, r.summary])) }),
  }
}
function reply(id: string, value: unknown, error?: string) {
  if (waits.get(id)?.inline && !error) value = compact(value)
  clearTimeout(waits.get(id)?.timer)
  waits.delete(id)
  port.postMessage({ id, value, error })
}
function wait(id: string, a: Query, inline = false) {
  if (a.key !== undefined) {
    check(a.run === undefined, 'Specify key or run, not both')
    const saved = db.row('SELECT response FROM requests WHERE k=?', 'run:' + a.key)
    if (!saved) return reply(id, { found: false, state: 'not_found' })
    a = { ...a, run: JSON.parse(saved.response).run }
  }
  const value = db.query(a)
  if (
    !a.run ||
    !a.ms ||
    ('complete' in value && (value.complete || (a.mode === 'any' && value.ready?.length)))
  )
    return reply(id, inline ? compact(value) : value)
  waits.set(id, {
    args: a,
    inline,
    timer: setTimeout(() => reply(id, { ...db.query(a), expired: true }), a.ms),
  })
}
async function roster(a: Roster, session: string, admin: boolean, cwd?: string) {
  if (a.op === 'list' || a.op === 'check') refresh(true)
  const c = current.cfg
  if (a.op === 'check') {
    check(a.repo, 'Specify an Omen repo ID')
    const { key, repo, register } = resolveProject(c, a.repo, cwd, a.access ?? 'ro')
    const sources = resolvedRepoSources(c, repo).filter((k) => c.sources[k]?.enabled)
    const facts = resolveFacts(repo, a.access === 'rw' || repo.write)
    return {
      repo: key,
      automatic: !!repo.automatic,
      registered: !register,
      access: repo.write ? 'rw' : 'ro',
      network: repo.network,
      web: !!repo.web,
      sources,
      facts: {
        writerKind: facts.writerKind,
        deps: facts.deps,
        verifyKind: facts.verifyKind,
        verify: facts.verify,
      },
      rev: current.rev,
    }
  }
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
      clearTimeout(waits.get(id)?.timer)
      waits.delete(id)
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
      const res = await reverifyCopyTask(db, current.cfg, String(args.task), {
        reserveVerifyMemory,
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
        metrics: db.metrics(),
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
      return reply(id, db.ps(current.cfg, requests.ps.parse(args ?? {}), liveSessions))
    }
    if (op === 'roster')
      return reply(id, await roster(requests.roster.parse(args), session, !!admin, cwd))
    if (op === 'wait') return wait(id, requests.wait.parse(args))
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
              manager.reconcile(current.cfg.admission)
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
      if (a.waitMs) return wait(id, { run: res.run, after: 0, mode: 'all', ms: a.waitMs }, true)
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
      if (!portable) {
        const unitState = await exec(
          'systemctl',
          ['--user', 'show', unit(host(j)), '-p', 'ActiveState', '--value'],
          { timeout: 5000 },
        )
        check(['inactive', 'failed'].includes(unitState.stdout.trim()), 'Supervisor not stopped')
      } else {
        const hasCgroup = existsSync(join(dir(j.attempt), 'cgroup'))
        if (!hasCgroup) {
          const ownerPath = join(dir(host(j)), 'owner')
          const hostRow = j.hostId
            ? db.row('SELECT state, group_id FROM hosts WHERE id=?', j.hostId)
            : undefined
          const ownerGroup = existsSync(ownerPath)
            ? readFileSync(ownerPath, 'utf8')
            : (hostRow?.group_id ?? '')
          if (ownerGroup) {
            check(emptyGroup(host(j), ownerGroup), 'Process tree still active')
          } else {
            // Round 21 P1-02: Allow operator reconcile in process mode when durable ownership/claim
            // evidence proves the supervisor never launched!
            check(
              !existsSync(join(dir(j.attempt), 'claimed')) &&
                (!j.hostId || !manager.isHostSpawning(j.hostId)),
              'No proven process group',
            )
          }
        }
      }
      if (existsSync(join(dir(j.attempt), 'cgroup'))) check(empty(j), 'Process tree still active')
      const result = db.reconcile(j)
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
      const p = join(folder, a.part)
      check(existsSync(p), 'Artifact unavailable')
      const content = readFileSync(p, 'utf8')
      return reply(id, page(content, a.cursor, a.tokens))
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
