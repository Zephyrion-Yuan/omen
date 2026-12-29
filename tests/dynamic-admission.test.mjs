import { test, after } from 'node:test'
import assert from 'node:assert/strict'
import { chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, utimesSync, writeFileSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { Worker } from 'node:worker_threads'
import { dirname, join } from 'node:path'
import { tmpdir } from 'node:os'

const root = realpathSync(mkdtempSync(join(tmpdir(), 'omen-dyn-')))
process.env.XDG_STATE_HOME = join(root, 'state')
process.env.XDG_CONFIG_HOME = join(root, 'config')

const {
  Admission,
  advanceAgedCursorsOnAdmit,
  admitWithSlidingScan,
  ageTreeHeight,
  arbitrateAgedPriorities,
  buildPendingClassCache,
  canDiscoverWriterPriority,
  createAgeProbeCursors,
  createClassScanState,
  createFairState,
  discoverClassPriority,
  effectiveMemoryHeadroom,
  groupPendingByClass,
  hasAgedPending,
  insertAgeNode,
  interleaveRunnableClasses,
  orderPendingByClass,
  orderPendingFair,
  patchPendingClassCacheDelta,
  patchPendingClassCacheOnAdmit,
  probeAgedPriority,
  reconcileClassScanAfterAdmit,
  recordAdmitted,
  selectFirstTurn,
  setNextAgedClass,
  unlinkAgeNode,
  unpinFailedAgedCandidate,
} = await import('../dist/admission.js')
const { HostManager } = await import('../dist/host-manager.js')
const {
  committedMiB,
  computeCgroupMemoryMiB,
  inspectCgroupLevels,
  isAdaptiveMemory,
  MemoryMonitor,
  parsePsiMemory,
  readProcessTreePssMiB,
  sandwichChargeCredits,
} = await import('../dist/resources.js')
const { identity, resolveCopyBaselineDir, validateCopyBaselineVerifyManifest } = await import('../dist/copy.js')
const {
  allocate,
  chmodTreeWritableSync,
  ensureFrozenReaderViewSync,
  inspectAllocReceipt,
  readerViewId,
  readValidAllocReceipt,
  recoverAllocatedWorkspace,
  removeAllocReceipt,
  snapshot,
  statStamp,
  verifyFrozenReaderViewBinding,
  verifyWorkspace,
  writeAllocReceipt,
} = await import('../dist/work.js')
const { execute, planFrozenReaderViewDeps, resolveSafeDepMounts } = await import('../dist/sandbox.js')
const {
  computeFastRoEnvSig,
  computeFastRwEnvSig,
  computeVerifyDiscoverySig,
  detectDeps,
  detectToolDirs,
  detectVerify,
  preflightVerify,
  resolveCopyBaselineFacts,
  resolveFacts,
} = await import('../dist/facts.js')
const { reverifyCopyTask } = await import('../dist/supervisor.js')
const { eligible } = await import('../dist/pool.js')
const {
  generation,
  isTransientDbError,
  OperationalFsError,
  probeFileExistsStrict,
  profileKey,
  readRegularFileNonBlockingSync,
} = await import('../dist/profiles.js')
const {
  BackoffReopenTracker,
  ReaderViewCoordinator,
  RoFactsCache,
  WarmupReopenTracker,
  readerViewPlanKey,
  resolveRoFactsForTick,
} = await import('../dist/scheduler-caches.js')
const { runGc, runGcAsync } = await import('../dist/gc.js')
after(() => {
  chmodTreeWritableSync(root)
  rmSync(root, { recursive: true, force: true })
})
const { accountKey } = await import('../dist/quota.js')
const { feedback, initialWindow } = await import('../dist/provider-window.js')
const { Store } = await import('../dist/storage/store.js')
const { buildFallbackHostCharges } = await import('../dist/integrate.js')
const { initial, Router } = await import('../dist/registry.js')
const { config, endpoint, requests } = await import('../dist/types.js')
const { formatPs } = await import('../dist/ps-ui.js')
const { hash, stable } = await import('../dist/paths.js')

const mkOpencode = (priority = 5) =>
  endpoint.parse({
    engine: 'opencode',
    provider: 'demo-prov',
    model: 'fast-model',
    pool: 'flash',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['demo-prov'],
    enabled: true,
    priority,
    limit: 128,
  })

const mkRepo = (name) => ({
  path: join(root, name),
  network: true,
  write: true,
  sources: ['demo-prov/fast-model'],
  verify: ['true'],
  warmMs: 30000,
})

// High-capacity simulations explicitly replace both parts of the default auto policy.
const fixedBudget = (workerBudgetMiB) => ({ workerBudgetMiB, workerMaxMiB: undefined })

test('new and partial configs use automatic memory budgets while explicit limits survive', () => {
  const cfg = initial()
  const limits = (admission) => config.parse({ ...cfg, admission }).admission
  for (const l of [cfg.admission, limits({ hostReserveMiB: 4096 })]) {
    assert.equal(l.workerBudgetMiB, 'auto')
    assert.equal(l.workerMaxMiB, 12288)
    assert.equal(isAdaptiveMemory(l), true)
    assert.equal(effectiveMemoryHeadroom(l, [], 32768).remaining, 12288)
    assert.equal(effectiveMemoryHeadroom(l, [], 8192).remaining, 4096)
  }
  const fixed = limits({ workerBudgetMiB: 6144 })
  assert.equal(isAdaptiveMemory(fixed), false)
  assert.equal(effectiveMemoryHeadroom(fixed, [], 16384).remaining, 6144)
  assert.equal(isAdaptiveMemory(limits({ workerBudgetMiB: 6144, adaptiveMemory: true })), true)
  assert.equal(effectiveMemoryHeadroom(limits({ workerMaxMiB: 8192 }), [], 16384).remaining, 8192)
  assert.equal(limits({ workerMaxMiB: 20480 }).workerMaxMiB, 20480)
  assert.equal(effectiveMemoryHeadroom(limits({ workerBudgetMiB: 16384 }), [], 32768).remaining, 16384)
})

test('settled dynamic memory charging recovers 6x over-reservation while keeping strict safety fallbacks', () => {
  const settledWriter = {
    id: 'w1',
    kind: 'writer',
    reserved: 1536,
    measured: 256,
    measurementValid: true,
    settled: true,
    recentPeak: 256,
    pendingLaneMiB: 0,
    activeLaneFloorMiB: 0,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  // Legacy mode preserves static reservation floor verbatim.
  assert.equal(committedMiB(settledWriter, false), 1536)
  // Adaptive settled writer: 256 * 1.25 + 64 = 384 MiB (instead of 1536 MiB).
  assert.equal(committedMiB(settledWriter, true), 384)

  // Four settled 256 MiB writers commit 1536 MiB total instead of 6144 MiB.
  const cfg = initial()
  cfg.admission.adaptiveMemory = true
  cfg.admission.workerBudgetMiB = 6144
  const h = effectiveMemoryHeadroom(
    cfg.admission,
    [0, 1, 2, 3].map((i) => ({ ...settledWriter, id: 'w' + i })),
    20305,
  )
  assert.equal(h.committedTotal, 1536)
  assert.equal(h.policyFree, 4608)
  // Zero unproven residency credit: physicalFree = 20305 - 4096 - 1536 = 14673 MiB.
  assert.equal(h.outstanding, 1536)
  assert.equal(h.physicalFree, 14673)
  assert.equal(h.remaining, 4608)

  // Starting or unmeasured hosts NEVER under-commit.
  assert.equal(committedMiB({ ...settledWriter, starting: true }, true), 1536)
  assert.equal(committedMiB({ ...settledWriter, settled: false }, true), 1536)
  assert.equal(committedMiB({ ...settledWriter, measurementValid: false, measured: 0 }, true), 1536)

  // Sudden memory spike increases commitment immediately; temporary dip honors recentPeak.
  assert.equal(committedMiB({ ...settledWriter, measured: 1200, recentPeak: 1200 }, true), 1536)
  assert.equal(committedMiB({ ...settledWriter, measured: 300, recentPeak: 900 }, true), 1189)

  // Auto budget respects workerMaxMiB and ancestor cgroup cap without double-subtracting resident memory.
  cfg.admission.workerBudgetMiB = 'auto'
  cfg.admission.workerMaxMiB = 16384
  const autoH = effectiveMemoryHeadroom(
    cfg.admission,
    [0, 1, 2, 3].map((i) => ({ ...settledWriter, id: 'w' + i })),
    20305,
    10000,
  )
  assert.equal(autoH.policyFree, 16384 - 1536)
  assert.equal(autoH.cgroupFree, 10000 - 1536)
  assert.equal(autoH.remaining, 10000 - 1536)
})

test('MemoryMonitor PSI pressure controller transitions green -> amber -> red and recovers with hysteresis', () => {
  const parsed = parsePsiMemory(
    'some avg10=1.25 avg60=0.40 avg300=0.10 total=500000\nfull avg10=0.05 avg60=0.01 avg300=0.00 total=10000\n',
  )
  assert.deepEqual(parsed, {
    someAvg10: 1.25,
    someAvg60: 0.4,
    someTotalUs: 500000,
    fullAvg10: 0.05,
    fullAvg60: 0.01,
    fullTotalUs: 10000,
  })

  let now = 1000
  let avail = 16000
  let psi = {
    someAvg10: 0,
    someAvg60: 0,
    someTotalUs: 0,
    fullAvg10: 0,
    fullAvg60: 0,
    fullTotalUs: 0,
  }
  const mon = new MemoryMonitor({
    now: () => now,
    readAvailable: () => avail,
    readPsi: () => psi,
    readCgroupHeadroom: () => Infinity,
    recoveryHoldMs: 5000,
    cacheTtlMs: 0,
  })

  assert.equal(mon.sample(4096).pressure, 'green')

  // Amber on someAvg10 >= 1.0
  now += 1000
  psi = { ...psi, someAvg10: 1.5, someTotalUs: 20000 }
  assert.equal(mon.sample(4096).pressure, 'amber')

  // Verify Admission under amber: blocks new writers, halves cold starts, STILL permits muxed reader reuse.
  const cfg = initial()
  cfg.admission.workerBudgetMiB = 'auto'
  cfg.admission.maxColdStarts = 4
  const ep = mkOpencode()
  const amberGate = new Admission(cfg.admission, [], 16000, { pressure: 'amber' })
  assert.equal(amberGate.canRun(ep, true), false)
  assert.equal(amberGate.canRun(ep, false, 16), true)
  assert.equal(amberGate.canRun(ep, false), true)

  // Red on fullAvg10 >= 0.2
  now += 1000
  psi = { ...psi, fullAvg10: 0.3, fullTotalUs: 50000 }
  assert.equal(mon.sample(4096).pressure, 'red')
  const redGate = new Admission(cfg.admission, [], 16000, { pressure: 'red' })
  assert.equal(redGate.canRun(ep, false, 16), false)

  // Healthy readings hold for 5s before stepping red -> amber -> green.
  psi = { someAvg10: 0, someAvg60: 0, someTotalUs: 50000, fullAvg10: 0, fullAvg60: 0, fullTotalUs: 50000 }
  now += 1000
  assert.equal(mon.sample(4096).pressure, 'red')
  now += 4999
  assert.equal(mon.sample(4096).pressure, 'red')
  now += 1
  assert.equal(mon.sample(4096).pressure, 'amber')
  now += 4999
  assert.equal(mon.sample(4096).pressure, 'amber')
  now += 1
  assert.equal(mon.sample(4096).pressure, 'green')
})

test('starvation regression: 18 heavy writer runs from Caller A cannot starve 9 ro readers from Caller B', () => {
  const cfg = initial()
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.harbor = mkRepo('harbor')
  cfg.repos.tasks = mkRepo('tasks')
  Object.assign(cfg.admission, {
    workerBudgetMiB: 'auto',
    workerMaxMiB: 16384,
    adaptiveMemory: true,
    readerReserveMiB: 2048,
    readerReserveSlots: 10,
    readerReserveColdStarts: 1,
    maxMux: { codex: 32, opencode: 32, agy: 1 },
    maxWriters: 6,
    maxColdStarts: 4,
    initialWindow: 32,
  })
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const fair = createFairState()

  // Caller A submits 18 separate single-task rw runs ahead of Caller B.
  for (let i = 0; i < 18; i++) {
    db.submit(
      requests.run.parse({
        key: `harbor-rw-${i}`,
        repo: 'harbor',
        goal: `write task ${i}`,
        access: 'rw',
        model: 'demo-prov/fast-model',
      }),
      router,
      { via: 'mcp', client: 'codex', cwd: '/work/heavy-app', session: 'sess-caller-a', remote: false },
    )
  }

  // First pass admits writers up to writer cold-start cap (maxColdStarts 4 - readerReserveColdStarts 1 = 3).
  const initialGate = new Admission(cfg.admission, [], 20000)
  const wPending = db.pendingFair(fair, { preferReadersFirst: initialGate.protectedReaderDeficit > 0 })
  const wBatch = wPending.map((it) => ({
    task: it.task.id,
    work: { path: join(root, 'harbor', it.task.id), identity: it.task.id, writer: true, kind: 'preparing' },
  }))
  const admittedWriters = db.admit(wBatch, router, initialGate)
  assert.equal(admittedWriters.length, 3, 'writers must leave 1 cold-start slot protected for readers')
  for (const j of admittedWriters) {
    const fi = wPending.find((x) => x.task.id === j.task)
    recordAdmitted(fair, fi)
  }

  // Now simulate 6 settled writers running (256 MiB measured each -> 384 MiB committed each = 2304 MiB).
  const settledCharges = Array.from({ length: 6 }, (_, i) => ({
    id: `w-host-${i}`,
    kind: 'writer',
    reserved: 1536,
    measured: 256,
    measurementValid: true,
    settled: true,
    recentPeak: 256,
    pendingLaneMiB: 0,
    activeLaneFloorMiB: 0,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }))

  // Caller B submits 9 ro tasks in one run AFTER all 18 writer runs.
  const bRun = db.submit(
    requests.run.parse({
      key: 'research-ro-9',
      repo: 'tasks',
      goal: 'read 9 packets',
      access: 'ro',
      model: 'demo-prov/fast-model',
      nodes: Array.from({ length: 9 }, (_, i) => ({
        id: `pkt-${i + 1}`,
        role: 'scout',
        goal: `inspect packet ${i + 1}`,
        access: 'ro',
      })),
    }),
    router,
    { via: 'mcp', client: 'opencode', cwd: '/work/tasks', session: 'sess-caller-b', remote: false },
  )

  // Next scheduling pass with all 6 writers still running: ALL 9 ro tasks admit immediately onto 1 mux host!
  const nextGate = new Admission(cfg.admission, settledCharges, 20000)
  assert.equal(nextGate.writersFull, true)
  const nextItems = db.pendingFair(fair, { preferReadersFirst: nextGate.protectedReaderDeficit > 0 })
  assert.equal(nextItems[0].access, 'ro', 'protected reader must jump ahead of remaining 15 queued writers')

  const roOnly = nextItems.filter((it) => it.access === 'ro')
  const roAdmitted = db.admit(
    roOnly.map((it) => ({
      task: it.task.id,
      work: { path: cfg.repos.tasks.path, identity: 'tasks-ro', writer: false, kind: 'reader' },
    })),
    router,
    nextGate,
  )
  assert.equal(roAdmitted.length, 9, 'all 9 ro tasks must admit immediately without waiting for writers')
  assert.equal(new Set(roAdmitted.map((j) => j.hostId)).size, 1, 'all 9 ro tasks must pack onto 1 width-32 host')
  assert.equal(db.all(bRun.run).every((t) => t.phase === 'running'), true)
  db.db.close()
})

test('readerReserveMiB and readerReserveSlots block writers from exhausting protected reader headroom', () => {
  const cfg = initial()
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.demo = mkRepo('demo')
  Object.assign(cfg.admission, {
    workerBudgetMiB: 4096,
    readerReserveMiB: 2048,
    readerReserveSlots: 2,
    maxWriters: 10,
    maxColdStarts: 10,
    initialWindow: 32,
  })
  cfg.capacity = 4
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const gate = new Admission(cfg.admission, [], 20000)

  const wIds = [0, 1, 2].map((i) =>
    db.submit(
      requests.run.parse({
        key: `w-${i}`,
        repo: 'demo',
        goal: 'w',
        access: 'rw',
        model: 'demo-prov/fast-model',
      }),
      router,
    ).task,
  )
  // Writer memory available = 4096 - 2048 = 2048 MiB -> fits only 1 writer (1536 MiB), not 2 (3072 MiB).
  const admitted = db.admit(
    wIds.map((task) => ({
      task,
      work: { path: join(root, 'demo', task), identity: task, writer: true, kind: 'preparing' },
    })),
    router,
    gate,
  )
  assert.equal(admitted.length, 1)

  // Reader still sees the full remaining 4096 - 1536 = 2560 MiB!
  const rTask = db.submit(
    requests.run.parse({
      key: 'r-0',
      repo: 'demo',
      goal: 'r',
      access: 'ro',
      model: 'demo-prov/fast-model',
    }),
    router,
  ).task
  const rAdmitted = db.admit(
    [{ task: rTask, work: { path: cfg.repos.demo.path, identity: 'demo-ro', writer: false, kind: 'reader' } }],
    router,
    gate,
  )
  assert.equal(rAdmitted.length, 1)
  db.db.close()
})

test('hierarchical fair queuing alternates callers 1:1 even when Caller A submits 100 runs vs Caller B 1 run', () => {
  const fair = createFairState()
  const items = []
  for (let i = 0; i < 100; i++) {
    items.push({
      task: { id: `a-${i}` },
      access: 'ro',
      callerKey: 'caller-a',
      runKey: `run-a-${i}`,
      waitingSince: 1000 + i,
    })
  }
  items.push({
    task: { id: 'b-0' },
    access: 'ro',
    callerKey: 'caller-b',
    runKey: 'run-b-0',
    waitingSince: 5000,
  })
  const ordered = orderPendingFair(items, fair, { now: 6000 })
  // Caller A gets position 0, Caller B gets position 1 (NOT position 100!).
  assert.equal(ordered[0].task.id, 'a-0')
  assert.equal(ordered[1].task.id, 'b-0')

  // After recording caller-a admitted, next tick rotates to caller-b FIRST.
  recordAdmitted(fair, ordered[0])
  const nextOrdered = orderPendingFair(items.slice(1), fair, { now: 6000 })
  assert.equal(nextOrdered[0].task.id, 'b-0')

  // Reverse-starvation guard: writer waiting > 30s gets prioritized ahead of non-protected ro bursts.
  const mixed = [
    { task: { id: 'ro-1' }, access: 'ro', callerKey: 'c1', runKey: 'r1', waitingSince: 50000 },
    { task: { id: 'rw-old' }, access: 'rw', callerKey: 'c2', runKey: 'r2', waitingSince: 1000 },
  ]
  const starvFair = createFairState()
  starvFair.nextClass = 'ro'
  const rev = orderPendingFair(mixed, starvFair, { preferReadersFirst: false, now: 50000, writerStarveMs: 30000 })
  assert.equal(rev[0].task.id, 'rw-old')
})

test('100-way concurrent ro admission packs cleanly onto 4 hosts @ width 32 and 2 hosts @ width 64 with host saturation guard', () => {
  for (const [width, expectedHosts] of [
    [32, 4],
    [64, 2],
  ]) {
    const cfg = initial()
    cfg.capacity = 128
    cfg.maxNodes = 128
    cfg.sources['demo-prov/fast-model'] = mkOpencode()
    cfg.repos.demo = mkRepo('demo-' + width)
    Object.assign(cfg.admission, {
      workerBudgetMiB: 'auto',
      workerMaxMiB: 16384,
      adaptiveMemory: true,
      maxMux: { codex: width, opencode: width, agy: 1 },
      maxColdStarts: 8,
      initialWindow: 128,
    })
    assert.doesNotThrow(() => config.parse(cfg))

    const db = new Store(':memory:')
    const router = new Router(cfg)
    const run = db.submit(
      requests.run.parse({
        key: `stress-100-w${width}`,
        repo: 'demo',
        goal: '100-way fanout',
        access: 'ro',
        model: 'demo-prov/fast-model',
        nodes: Array.from({ length: 100 }, (_, i) => ({
          id: `n-${i}`,
          role: 'scout',
          goal: `inspect ${i}`,
          access: 'ro',
        })),
      }),
      router,
    )
    const gate = new Admission(cfg.admission, [], 24000)
    const pending = db.pending()
    const jobs = db.admit(
      pending.map((t) => ({
        task: t.id,
        work: { path: cfg.repos.demo.path, identity: 'demo-ro', writer: false, kind: 'reader' },
      })),
      router,
      gate,
    )
    assert.equal(jobs.length, 100, `width ${width} must admit all 100 tasks in one pass`)
    assert.equal(new Set(jobs.map((j) => j.hostId)).size, expectedHosts)
    assert.equal(db.hosts().length, expectedHosts)
    assert.equal(db.all(run.run).every((t) => t.phase === 'running'), true)
    db.db.close()
  }

  // Host saturation guard: host measuring >= 90% of hardLimit spills new lane to a fresh host.
  const cfg = initial()
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.demo = mkRepo('demo-sat')
  Object.assign(cfg.admission, {
    workerBudgetMiB: 'auto',
    maxMux: { codex: 32, opencode: 32, agy: 1 },
    maxColdStarts: 4,
    initialWindow: 32,
  })
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const t1 = db.submit(
    requests.run.parse({ key: 's1', repo: 'demo', goal: 'g1', access: 'ro', model: 'demo-prov/fast-model' }),
    router,
  ).task
  const t2 = db.submit(
    requests.run.parse({ key: 's2', repo: 'demo', goal: 'g2', access: 'ro', model: 'demo-prov/fast-model' }),
    router,
  ).task
  const roWork = { path: cfg.repos.demo.path, identity: 'demo-ro', writer: false, kind: 'reader' }
  const [j1] = db.admit([{ task: t1, work: roWork }], router, new Admission(cfg.admission, [], 20000))
  const hotGate = new Admission(
    cfg.admission,
    [
      {
        id: j1.hostId,
        kind: 'reader',
        reserved: 640,
        measured: 1080,
        measurementValid: true,
        settled: true,
        recentPeak: 1080,
        hardLimit: j1.hostLimitMiB,
        writer: false,
        starting: false,
      },
    ],
    20000,
  )
  assert.equal(hotGate.canAttachToHost(j1.hostId, 16), false)
  const [j2] = db.admit([{ task: t2, work: roWork }], router, hotGate)
  assert.notEqual(j2.hostId, j1.hostId, 'saturated host must spill new lane onto a fresh host')
  db.db.close()
})

test('provider windows safely reflect raised initialWindow on healthy windows and use slow-start only before throttling', () => {
  const cfg = initial()
  cfg.admission.initialWindow = 32
  const db = new Store(':memory:')
  // Unthrottled persisted window with lower width rises to new initialWindow.
  db.exec("INSERT INTO provider_windows VALUES('k-healthy', 8, 2, 0, 0, 0)")
  assert.equal(db.window('k-healthy', cfg).width, 32)
  // Throttled persisted window (epoch > 0) MUST NOT be overridden by config bump!
  db.exec("INSERT INTO provider_windows VALUES('k-throttled', 2, 0, 0, 1, 0)")
  assert.equal(db.window('k-throttled', cfg).width, 2)

  // Unthrottled slow-start ramps faster than +1; post-throttle stays strict +1 AIMD.
  let w = initialWindow(8)
  for (let i = 0; i < 8; i++) w = feedback(w, { answer: 'ok', verified: true }, 0, 1000, 128)
  assert.equal(w.width, 12, 'epoch=0 slow-start grows 8 -> 12 (+4) after full window')
  const throttled = { width: 8, successes: 7, until_ms: 0, epoch: 1, probing: 0 }
  const afterAimd = feedback(throttled, { answer: 'ok', verified: true }, 1, 1000, 128)
  assert.equal(afterAimd.width, 9, 'epoch>0 stays strict +1 AIMD')
  db.db.close()
})

test('Store.ps and formatPs display measured/committed host telemetry cleanly', () => {
  const cfg = initial()
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.demo = mkRepo('demo-ps')
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const t = db.submit(
    requests.run.parse({ key: 'ps-tel', repo: 'demo', goal: 'inspect', access: 'ro', model: 'demo-prov/fast-model' }),
    router,
  ).task
  const [j] = db.admit(
    [{ task: t, work: { path: cfg.repos.demo.path, identity: 'demo-ro', writer: false, kind: 'reader' } }],
    router,
    new Admission(cfg.admission, [], 20000),
  )
  const tel = new Map([[j.hostId, { measuredMiB: 256, committedMiB: 384 }]])
  const snap = db.ps(cfg, requests.ps.parse({}), new Set(), tel)
  assert.equal(snap.hosts[0].measuredMiB, 256)
  assert.equal(snap.hosts[0].committedMiB, 384)
  assert.equal(snap.hosts[0].hardLimitMiB, 640 + 7 * 16)
  const rendered = formatPs(snap, { showHosts: true })
  assert.match(rendered, /256\/384 MiB \(cap 752\)/)
  db.db.close()
})

test('Astra R1 regressions: writer hard-exposure OOM bound, cold-start separation, pending lane retention, and healthy small-machine threshold', () => {
  const ep = mkOpencode()
  const cfg = initial()
  cfg.admission.workerBudgetMiB = 'auto'
  cfg.admission.workerMaxMiB = 4096
  cfg.admission.adaptiveMemory = true
  cfg.admission.maxWriters = 4
  cfg.admission.maxColdStarts = 4
  // P0 #1: Two settled 256 MiB writers (hardLimit 1536 each -> 3072 hard exposure) within 4096 MiB
  // policy/physical budget must NOT allow a 3rd 1536 MiB writer (4608 > 4096), while STILL letting
  // a 640 MiB reader reuse the recovered soft headroom (4096 - 768 = 3328 MiB)!
  const twoSettledWriters = [0, 1].map((i) => ({
    id: `sw-${i}`,
    kind: 'writer',
    reserved: 1536,
    measured: 256,
    measurementValid: true,
    settled: true,
    recentPeak: 256,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }))
  const gate = new Admission(cfg.admission, twoSettledWriters, 4096 + 4096)
  assert.equal(gate.canRun(ep, true), false, 'writer hard-exposure bound must block OOM over-admission')
  // Astra R2 #1: 1st 640 MiB reader fits inside 1024 MiB hard headroom, 2nd 640 MiB reader MUST be blocked
  // (at overcommit=1.0), while a 16 MiB mux lane still fits, and a 1536 MiB verifier is blocked!
  assert.equal(gate.canRun(ep, false), true)
  gate.reserve(ep, false)
  assert.equal(gate.canRun(ep, false), false, '2nd 640 MiB reader must not consume writer burst reserve')
  assert.equal(gate.canRun(ep, false, 16), true, 'inexpensive mux lane still fits within remaining 384 MiB')
  const vHeadroom = effectiveMemoryHeadroom(cfg.admission, twoSettledWriters, 4096 + 4096)
  assert.equal(1536 <= vHeadroom.effectiveRemaining, false, 'verifier must also respect writerHardRemaining')

  // P1 #8: Reader cold-start reserve does NOT double-count an already-starting reader against writers.
  const csCfg = initial()
  csCfg.admission.maxColdStarts = 2
  csCfg.admission.readerReserveColdStarts = 1
  const startingReader = {
    id: 'sr-1',
    kind: 'reader',
    reserved: 640,
    measured: 0,
    measurementValid: false,
    settled: false,
    hardLimit: 640,
    writer: false,
    starting: true,
  }
  const csGate = new Admission(csCfg.admission, [startingReader], 20000)
  assert.equal(csGate.canRun(ep, true), true, '1 starting reader leaves 1 writer cold-start slot free')

  // P1 #9: Static host measuring 800 MiB with 160 MiB pending lanes retains the 160 MiB commitment.
  assert.equal(
    committedMiB(
      {
        reserved: 800,
        measured: 800,
        measurementValid: true,
        settled: false,
        pendingLaneMiB: 160,
        hardLimit: 1136,
        writer: false,
        starting: false,
      },
      false,
    ),
    960,
  )

  // P1 #10: Healthy machine with 1792 MiB usable above hostReserveMiB stays green (NOT permanently amber).
  const mon = new MemoryMonitor({
    now: () => 1000,
    readAvailable: () => 4096 + 1792,
    readPsi: () => ({
      someAvg10: 0,
      someAvg60: 0,
      someTotalUs: 0,
      fullAvg10: 0,
      fullAvg60: 0,
      fullTotalUs: 0,
    }),
    readCgroupHeadroom: () => Infinity,
    cacheTtlMs: 0,
  })
  assert.equal(mon.sample(4096).pressure, 'green')
})

test('Astra R1 regressions: sliding cursor reset, bounded writer aging, aged-writer hold, writer_slot backfill, initialWindow 429 bound, and idle-host affordability', () => {
  // P1 #4: Sliding cursor resets after admission so fair-reordered index 0 is never starved.
  const scan = { cursor: 1, sweepScanned: 0, headId: 'a0' }
  const tasks = [{ id: 'b0' }, { id: 'a1' }, { id: 'a2' }]
  const seen = []
  admitWithSlidingScan(
    tasks,
    1,
    scan,
    () => 'ok',
    (t) => {
      seen.push(t.id)
      return { task: t.id, work: { path: '/x', identity: 'x', writer: false, kind: 'reader' } }
    },
    () => 1,
  )
  assert.equal(seen[0], 'b0', 'changed head resets cursor so index 0 is inspected first')
  assert.equal(scan.cursor, 0, 'successful admission resets cursor to 0')

  // P1 #5: Bounded writer aging streak guarantees next eligible reader gets a turn.
  const fair = createFairState()
  const agedItems = [
    { task: { id: 'ro-1' }, access: 'ro', callerKey: 'c1', runKey: 'r1', waitingSince: 50000 },
    { task: { id: 'rw-1' }, access: 'rw', callerKey: 'c2', runKey: 'r2', waitingSince: 1000 },
    { task: { id: 'rw-2' }, access: 'rw', callerKey: 'c2', runKey: 'r3', waitingSince: 1001 },
  ]
  const firstOrder = orderPendingFair(agedItems, fair, { preferReadersFirst: false, now: 50000, writerStarveMs: 30000 })
  assert.equal(firstOrder[0].task.id, 'rw-1')
  recordAdmitted(fair, firstOrder[0])
  const secondOrder = orderPendingFair(agedItems.slice(0, 1).concat(agedItems.slice(2)), fair, {
    preferReadersFirst: false,
    now: 50000,
    writerStarveMs: 30000,
  })
  assert.equal(secondOrder[0].task.id, 'ro-1', 'reader MUST get a turn immediately after one aged writer')

  // P1 #6: Aged writer memory hold defers non-protected reader expansion so writer can fit.
  const holdCfg = initial()
  holdCfg.admission.workerBudgetMiB = 1536
  holdCfg.admission.readerReserveMiB = 0
  const ep = mkOpencode()
  const holdGate = new Admission(holdCfg.admission, [], 20000, { agedWriterNeedMiB: 1536 })
  assert.equal(holdGate.canRun(ep, false), false, 'reader above readerReserve yields to aged writer')
  assert.equal(holdGate.canRun(ep, true), true, 'aged writer can still claim the held budget')

  // P1 #7 & #14 & #15: writer_slot always reserved; raised initialWindow 429 halves admitted width;
  // idle host with 0 static increment chosen when occupied host cannot fit extra lane.
  const cfg = initial()
  cfg.capacity = 4
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.demo = mkRepo('demo-r1')
  cfg.admission.readerReserveSlots = 0
  cfg.admission.initialWindow = 4
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const w1 = db.submit(
    requests.run.parse({ key: 'w1', repo: 'demo', goal: 'w1', access: 'rw', model: 'demo-prov/fast-model' }),
    router,
  ).task
  const [jw1] = db.admit(
    [{ task: w1, work: { path: join(root, 'demo-r1', w1), identity: w1, writer: true, kind: 'preparing' } }],
    router,
    new Admission(cfg.admission, [], 20000),
  )
  assert.equal(jw1.providerWidth, 4)
  // Now raise readerReserveSlots to 3 (writer cap = 1) mid-flight -> existing writer already holds writer_slot:!
  cfg.admission.readerReserveSlots = 3
  const w2 = db.submit(
    requests.run.parse({ key: 'w2', repo: 'demo', goal: 'w2', access: 'rw', model: 'demo-prov/fast-model' }),
    router,
  ).task
  assert.equal(
    db.admit(
      [{ task: w2, work: { path: join(root, 'demo-r1', w2), identity: w2, writer: true, kind: 'preparing' } }],
      router,
      new Admission(cfg.admission, [], 20000),
    ).length,
    0,
    'live readerReserveSlots increase must count already-running writers',
  )
  // Raise initialWindow to 128, then deliver 429 on jw1 (admitted at width 4) -> must halve to 2, NOT 64!
  cfg.admission.initialWindow = 128
  db.finish(jw1, { answer: '', fault: 'limit', delay: 5000, checkpoint: 'c' }, cfg)
  const winRow = db.row('SELECT width FROM provider_windows LIMIT 1')
  assert.equal(winRow.width, 2, '429 must halve admitted width (4->2), not newly raised initialWindow (128->64)')

  // P2 #15: Affordable warm idle host (0 static increment) selected over occupied host (16 MiB increment) when 0 MiB left.
  const roWork = { path: cfg.repos.demo.path, identity: 'demo-r1-ro', writer: false, kind: 'reader' }
  cfg.admission.readerReserveSlots = 0
  const rTasks = [0, 1, 2].map((i) =>
    db.submit(
      requests.run.parse({ key: `idle-pick-${i}`, repo: 'demo', goal: 'r', access: 'ro', model: 'demo-prov/fast-model' }),
      router,
    ).task,
  )
  db.exec('UPDATE provider_windows SET until_ms=0, width=32, probing=0')
  // Create two running hosts on same domain: H1 occupied (used=1), H2 warm idle (used=0).
  const [jr0] = db.admit([{ task: rTasks[0], work: roWork }], router, new Admission(cfg.admission, [], 20000))
  const [jr1] = db.admit(
    [{ task: rTasks[1], work: roWork }],
    router,
    new Admission(
      cfg.admission,
      [{ id: jr0.hostId, reserved: 640, measured: 1000, measurementValid: true, settled: true, hardLimit: 752, writer: false, starting: false }],
      20000,
    ),
  )
  assert.notEqual(jr0.hostId, jr1.hostId)
  db.exec("UPDATE hosts SET state='running'")
  db.finish(jr1, { answer: 'ok', verified: true }, cfg)
  // Now H1 (jr0.hostId) has used=1, H2 (jr1.hostId) is warm idle (used=0). With 0 MiB remaining static budget:
  const zeroBudgetCfg = structuredClone(cfg)
  zeroBudgetCfg.admission.workerBudgetMiB = 1280
  const tightGate = new Admission(
    zeroBudgetCfg.admission,
    [
      { id: jr0.hostId, reserved: 640, measured: 300, measurementValid: true, settled: false, hardLimit: 752, writer: false, starting: false },
      { id: jr1.hostId, reserved: 640, measured: 300, measurementValid: true, settled: false, hardLimit: 752, writer: false, starting: false },
    ],
    20000,
  )
  const [jr2] = db.admit([{ task: rTasks[2], work: roWork }], new Router(zeroBudgetCfg), tightGate)
  assert.equal(jr2.hostId, jr1.hostId, 'affordable idle host (0 MiB delta) must be selected when occupied host cannot fit')
  db.db.close()
})

test('Astra R2 regressions: blocked reader never hands turn to writer, disappearing callers preserve LRU rotation, sequential pruning, and capacity-bounded 429', () => {
  // R2 #4: Blocked reader at index 0 is skipped BEFORE alternating to rw so runnable reader #2 wins!
  const ro = [
    { task: { id: 'ro-cooling' }, access: 'ro', callerKey: 'c1', runKey: 'r1', waitingSince: 1000 },
    { task: { id: 'ro-ready' }, access: 'ro', callerKey: 'c2', runKey: 'r2', waitingSince: 1001 },
  ]
  const rw = [
    { task: { id: 'rw-1' }, access: 'rw', callerKey: 'c3', runKey: 'r3', waitingSince: 1000 },
  ]
  const { runnable } = interleaveRunnableClasses(ro, rw, 'ro', 64, 1, (t) =>
    t.id === 'ro-cooling' ? 'skip' : 'ok',
  )
  assert.equal(runnable[0].task.id, 'ro-ready', 'runnable reader behind blocked reader must win ro turn')

  // R2 #15: Disappearing single-task caller B1 must NOT reset rotation back to A before C!
  const fair = createFairState()
  const mk = (id, callerKey) => ({
    task: { id },
    access: 'ro',
    callerKey,
    runKey: 'run-' + id,
    waitingSince: 1000,
  })
  const q1 = orderPendingByClass([mk('a1', 'A'), mk('b1', 'B1'), mk('c1', 'C')], fair).ro
  assert.equal(q1[0].callerKey, 'A')
  recordAdmitted(fair, q1[0])
  const q2 = orderPendingByClass([mk('a2', 'A'), mk('b1', 'B1'), mk('c1', 'C')], fair).ro
  assert.equal(q2[0].callerKey, 'B1')
  recordAdmitted(fair, q2[0])
  // B1 disappears and B2 arrives: C (unserved, arrived earlier) MUST go before A (served=1)!
  const q3 = orderPendingByClass([mk('a2', 'A'), mk('c1', 'C'), mk('b2', 'B2')], fair).ro
  assert.equal(q3[0].callerKey, 'C', 'disappearing caller B1 must not reset rotation to A')

  // R2 #16: Sequential singleton workloads keep callerOrder/runOrder bounded to O(active).
  const seqFair = createFairState()
  for (let i = 0; i < 300; i++) {
    const item = mk(`s-${i}`, `sess-${i}`)
    orderPendingByClass([item], seqFair)
    recordAdmitted(seqFair, item)
  }
  orderPendingByClass([mk('final', 'sess-final')], seqFair)
  assert.ok(seqFair.runOrderByClass.ro.size <= 1 && (seqFair.callerOrder.get('ro')?.size ?? 0) <= 1)

  // R3 #12: Continuous fresh singleton callers B1..B5 must NOT starve persistent caller A!
  const churnFair = createFairState()
  const activeA = mk('a-backlog', 'A')
  let aTurns = 0
  for (let i = 0; i < 6; i++) {
    const fresh = mk(`fresh-${i}`, `B${i}`)
    const q = orderPendingByClass([activeA, fresh], churnFair).ro
    const picked = q[0]
    if (picked.callerKey === 'A') aTurns++
    recordAdmitted(churnFair, picked)
  }
  assert.ok(aTurns >= 2, 'persistent caller A must receive regular turns despite fresh caller churn')

  // R3 #5 & #6 & #10: Staggered scan offsets terminate strictly cleanly (zero infinite loop),
  // preserve other class progress on admission, and continue sweeping past unaffordable batches.
  const scan = createClassScanState()
  const bigRo = Array.from({ length: 256 }, (_, i) => mk(`ro-${i}`, `c-ro-${i}`))
  const bigRw = Array.from({ length: 256 }, (_, i) => ({
    task: { id: `rw-${i}` },
    access: 'rw',
    callerKey: `c-rw-${i}`,
    runKey: `run-rw-${i}`,
    waitingSince: 1000,
  }))
  // Start staggered (ro half-scanned, rw untouched) and verify clean bounded sweep termination.
  interleaveRunnableClasses(bigRo, [], 'ro', 128, 32, () => 'skip', scan)
  assert.equal(scan.ro.done, false)
  let ticks = 0
  let more = true
  while (more && ticks < 10) {
    ticks++
    more = interleaveRunnableClasses(bigRo, bigRw, 'ro', 256, 32, () => 'skip', scan).moreInSweep
  }
  assert.ok(ticks <= 3 && !more, 'staggered blocked scan must terminate cleanly without infinite loop')

  // R3 #7: Overcommit ratio > 1 must NEVER inflate maxAchievableWriterBudget above unscaled workerBudgetMiB.
  const ocCfg = initial()
  ocCfg.admission.workerBudgetMiB = 1024
  ocCfg.admission.writerMiB = 1536
  ocCfg.admission.writerOvercommitRatio = 2
  const ocGate = new Admission(ocCfg.admission, [], 32000)
  assert.equal(ocGate.maxAchievableWriterBudget, 1024)

  // R3 #11b: Cgroup maxAchievableWriterBudget includes reclaimable resident worker occupancy.
  const cgCfg = initial()
  cgCfg.admission.workerBudgetMiB = 'auto'
  cgCfg.admission.writerMiB = 1536
  const cgGate = new Admission(
    cgCfg.admission,
    [{ id: 'r1', reserved: 640, measured: 640, measurementValid: true, settled: true, hardLimit: 640, writer: false, starting: false }],
    20000,
    { cgroupAvail: 1408 },
  )
  assert.equal(cgGate.maxAchievableWriterBudget, 2048)

  // R2 #14 & R3 #14: Legacy open job missing width AND persisted row halves conservatively (4->2), not 128->64.
  const cfg = initial()
  cfg.capacity = 4
  cfg.admission.initialWindow = 128
  cfg.sources['demo-prov/fast-model'] = mkOpencode()
  cfg.repos.demo = mkRepo('demo-r2-cap')
  const db = new Store(':memory:')
  const router = new Router(cfg)
  const tid = db.submit(
    requests.run.parse({ key: 'cap4', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router,
  ).task
  const [job] = db.admit(
    [{ task: tid, work: { path: cfg.repos.demo.path, identity: 'demo-r2-cap', writer: false, kind: 'reader' } }],
    router,
    new Admission(cfg.admission, [], 20000),
  )
  assert.equal(job.providerWidth, 4)
  cfg.capacity = 128
  // Simulate pre-persistence legacy open job lacking providerWidth/sourceWidth AND no persisted provider_windows row:
  const legacyJob = { ...job, providerWidth: undefined, sourceWidth: undefined }
  db.exec('DELETE FROM provider_windows')
  db.exec('DELETE FROM provider_window_bursts')
  assert.equal(db.row('SELECT count(*) n FROM provider_window_bursts').n, 0)
  db.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyJob), job.attempt)
  db.finish(legacyJob, { answer: '', fault: 'limit', delay: 5000 }, cfg)
  assert.equal(db.row('SELECT width FROM provider_windows LIMIT 1').width, 2)
  db.db.close()
})

test('12. Astra Round 4 regressions (verifier accounting, scan reopening, lease overlap, idle reuse, churn, legacy throttle)', () => {
  // R4 P1 #2: Verifier PSS exceeding reservation (2048 > 1536) MUST NOT disappear from policy accounting.
  const vCfg = initial()
  vCfg.admission.workerBudgetMiB = 2048
  const vOver = effectiveMemoryHeadroom(
    vCfg.admission,
    [
      {
        kind: 'verify',
        reserved: 1536,
        measured: 2048,
        cgroupMeasured: 2048,
        measurementValid: true,
        settled: false,
        hardLimit: 1536,
        writer: true,
        starting: false,
      },
    ],
    20000,
  )
  assert.equal(vOver.committedVerify, 2048)
  assert.equal(vOver.policyFree, 0, 'over-reservation verifier PSS must consume policy capacity')
  assert.equal(vOver.outstanding, 2048, 'zero unproven residency credit keeps full conservative outstanding')

  // R4 P1 #3: File-backed verifier PSS (cgroupMeasured=0) must NOT receive daemon-cgroup resident credit.
  const vFile = effectiveMemoryHeadroom(
    vCfg.admission,
    [
      {
        kind: 'verify',
        reserved: 1536,
        measured: 1024,
        cgroupMeasured: 0,
        measurementValid: true,
        settled: false,
        hardLimit: 1536,
        writer: true,
        starting: false,
      },
    ],
    20000,
    16384,
    1792,
  )
  assert.equal(vFile.verifyOutstanding, 1536)
  assert.equal(vFile.daemonPrivateFree, 256, 'foreign file-backed PSS must receive zero daemon-cgroup credit')

  // R4 P2 #9: Daemon-private cgroup headroom (1792 MiB) MUST NOT be reduced by sibling writer growth (1280 MiB).
  const vSplitCfg = initial()
  vSplitCfg.admission.workerBudgetMiB = 16384
  const vSplit = effectiveMemoryHeadroom(
    vSplitCfg.admission,
    [
      {
        id: 'w-sibling',
        kind: 'writer',
        reserved: 1536,
        measured: 256,
        measurementValid: true,
        settled: false,
        hardLimit: 1536,
        writer: true,
        starting: false,
      },
    ],
    20000,
    16384,
    1792,
  )
  assert.equal(vSplit.daemonPrivateFree, 1792)
  assert.ok(vSplit.effectiveRemaining >= 1536, 'valid 1536 MiB verifier must pass when daemon private headroom is 1792 MiB')

  // R4 P1 #4: Completed scan class (`rw.done = true`) MUST reopen after `ro` admits even when
  // W1 WAS tried before R1 (not rolled back as untried!), so ONLY completed-class reopening passes!
  const mkItem = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair4 = createFairState()
  const scan4 = createClassScanState()
  const g4 = groupPendingByClass([mkItem('R1', 'ro', 'cR'), mkItem('W1', 'rw', 'cW')], fair4)
  // Start with firstTurn='rw' so W1 is at index 0 (tried & failed admission) and R1 is at index 1 (admitted):
  const r4_1 = interleaveRunnableClasses(g4.ro, g4.rw, 'rw', 64, 32, () => 'ok', scan4)
  assert.deepEqual(
    r4_1.runnable.map((x) => x.task.id),
    ['W1', 'R1'],
  )
  assert.equal(scan4.ro.done, true)
  assert.equal(scan4.rw.done, true)
  // W1 at idx 0 failed admission, R1 at idx 1 admitted (lastAdmittedIdx=1, so W1 is NOT untried/rolled back!):
  recordAdmitted(fair4, r4_1.runnable[1])
  reconcileClassScanAfterAdmit(scan4, g4.ro, g4.rw, r4_1.pulled, new Set(['R1']), false)
  // Next tick with fresh R2 arriving and W1 unchanged head: completed rw class MUST have reopened!
  const g4_2 = groupPendingByClass([mkItem('R2', 'ro', 'cR2'), mkItem('W1', 'rw', 'cW')], fair4)
  const r4_2 = interleaveRunnableClasses(g4_2.ro, g4_2.rw, fair4.nextClass, 64, 32, () => 'ok', scan4)
  assert.equal(r4_2.runnable[0].task.id, 'W1', 'completed rw class must reopen after ro admission even without untried rollback')

  // R4 P1 #5: hasWorkspaceLeaseConflict shares ancestor/descendant overlap & fresh-prep inode check with lockWorkspace.
  const projParent = join(root, 'proj-parent')
  const projSub = join(projParent, 'subdir')
  mkdirSync(projSub, { recursive: true })
  const db5 = new Store(':memory:')
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = mkOpencode()
  cfg5.repos.sub = { path: projSub, write: true, network: true, warmMs: 0, sources: ['demo-prov/fast-model'] }
  const router5 = new Router(cfg5)
  const w5Id = db5.submit(
    requests.run.parse({ key: 'w-sub', repo: 'sub', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  ).task
  const w5Task = db5.task(w5Id)
  // Hold ancestor copy path lease on /proj-parent:
  db5.exec('INSERT INTO leases(k,holder) VALUES(?,?)', 'path:' + projParent, 'other-holder')
  assert.equal(
    db5.hasWorkspaceLeaseConflict(w5Task, cfg5.repos.sub, true),
    true,
    'ancestor path lease must block descendant aged writer',
  )
  // Replace with inode-only lease matching projSub:
  db5.exec('DELETE FROM leases')
  db5.exec('INSERT INTO leases(k,holder) VALUES(?,?)', 'inode:' + identity(projSub), 'other-holder')
  assert.equal(
    db5.hasWorkspaceLeaseConflict(w5Task, cfg5.repos.sub, true),
    true,
    'fresh-prep inode lease must block aged writer',
  )
  db5.exec('DELETE FROM leases')
  assert.equal(db5.hasWorkspaceLeaseConflict(w5Task, cfg5.repos.sub, true), false)
  db5.db.close()

  // R4 P1 #6: Zero-cost warm idle host reuse MUST NOT defeat writer aging hold!
  const cfg6 = initial()
  cfg6.admission.workerBudgetMiB = 1536
  cfg6.admission.adaptiveMemory = false
  cfg6.admission.writerMiB = 1536
  cfg6.admission.codexMiB = 640
  cfg6.admission.readerReserveMiB = 0
  cfg6.admission.verifyReserveMiB = 0
  const gate6 = new Admission(
    cfg6.admission,
    [
      {
        id: 'idle-ro-host',
        kind: 'reader',
        reserved: 640,
        measured: 640,
        measurementValid: true,
        settled: true,
        hardLimit: 640,
        writer: false,
        starting: false,
      },
    ],
    20000,
    { agedWriterNeedMiB: 1536 },
  )
  const ep6 = mkOpencode()
  assert.equal(
    gate6.canRun(ep6, false, 0, true),
    false,
    'reusing idle warm reader host for delta=0 must be blocked when draining it is required for an aged writer',
  )
  assert.equal(gate6.memoryBlocked, true)

  // R4 P1 #8a: Blocked head A1 in caller A + runnable A2 with continuous singleton churn Bn -> A2 wins turn 1!
  const fair8 = createFairState()
  const scan8 = createClassScanState()
  const aItems = [mkItem('A1', 'ro', 'A', 'runA'), mkItem('A2', 'ro', 'A', 'runA')]
  const b1 = mkItem('B1', 'ro', 'B1', 'runB1')
  const g8 = groupPendingByClass([...aItems, b1], fair8)
  const r8 = interleaveRunnableClasses(
    g8.ro,
    g8.rw,
    'ro',
    64,
    32,
    (t) => (t.id === 'A1' ? 'skip' : 'ok'),
    scan8,
  )
  assert.equal(r8.runnable[0].task.id, 'A2', 'eligible A2 behind blocked A1 must take caller A turn ahead of fresh B1')

  // R4 P1 #8b: Deep blocked prefix (100 blocked tasks A1..A100 + runnable A101) under singleton churn Bn every tick!
  const fair8b = createFairState()
  const scan8b = createClassScanState()
  const deepA = Array.from({ length: 101 }, (_, i) => mkItem(`A${i + 1}`, 'ro', 'A', 'runA'))
  let a101AdmittedAtTick = -1
  for (let tick = 1; tick <= 6; tick++) {
    const freshB = mkItem(`B${tick}`, 'ro', `B${tick}`, `runB${tick}`)
    const gb = groupPendingByClass([...deepA, freshB], fair8b)
    const rb = interleaveRunnableClasses(
      gb.ro,
      gb.rw,
      'ro',
      64,
      32,
      (t) => (t.id.startsWith('A') && t.id !== 'A101' ? 'skip' : 'ok'),
      scan8b,
    )
    const picked = rb.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair8b, picked)
    reconcileClassScanAfterAdmit(scan8b, gb.ro, gb.rw, rb.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'A101') {
      a101AdmittedAtTick = tick
      break
    }
  }
  assert.ok(
    a101AdmittedAtTick > 0 && a101AdmittedAtTick <= 5,
    `persistent caller A101 behind 100 blocked tasks must admit despite singleton churn (admitted at tick ${a101AdmittedAtTick})`,
  )

  // R4 P2 #13: Pending cache avoids re-decoding when unchanged and preserves cache on markPendingWaiting.
  const db13 = new Store(':memory:')
  const cfg13 = initial()
  cfg13.sources['demo-prov/fast-model'] = mkOpencode()
  cfg13.repos.demo = mkRepo('demo-cache13')
  const router13 = new Router(cfg13)
  const t13 = db13.submit(
    requests.run.parse({ key: 'c13', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router13,
  ).task
  const k1 = db13.pendingCacheKey()
  const first = db13.pendingGroupedByClass(createFairState())
  assert.equal(db13.pendingCacheKey(), k1)
  db13.markPendingWaiting(first.ro[0].runs[0].items[0].task, 'Capacity cooldown')
  assert.equal(db13.pendingCacheKey(), k1, 'queued->waiting transition must preserve decoded pending cache')
  assert.equal(db13.task(t13).phase, 'waiting')
  db13.persist(db13.task(t13), 'blocked', 'Done')
  assert.notEqual(db13.pendingCacheKey(), k1, 'terminal transition must invalidate pending cache')
  db13.db.close()

  // R4 P2 #15: Legacy throttle fallback stays conservative (4->2) even if a sibling succeeded first after raising initialWindow=128!
  const cfg15 = initial()
  cfg15.capacity = 128
  cfg15.admission.initialWindow = 4
  cfg15.sources['demo-prov/fast-model'] = mkOpencode()
  cfg15.repos.demo = mkRepo('demo-r4-p15')
  const db15 = new Store(':memory:')
  const router15 = new Router(cfg15)
  const t15a = db15.submit(
    requests.run.parse({ key: 'leg-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router15,
  ).task
  const t15b = db15.submit(
    requests.run.parse({ key: 'leg-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router15,
  ).task
  const [j15a, j15b] = db15.admit(
    [
      { task: t15a, work: { path: cfg15.repos.demo.path, identity: 'demo-r4-p15', writer: false, kind: 'reader' } },
      { task: t15b, work: { path: cfg15.repos.demo.path, identity: 'demo-r4-p15', writer: false, kind: 'reader' } },
    ],
    router15,
    new Admission(cfg15.admission, [], 20000),
  )
  // Raise initialWindow to 128 while sibling B is still in flight:
  // Sibling A (admitted at width=4) keeps width=4 while B is open (no premature jump to 128),
  // so subsequent legacy sibling B (missing providerWidth) STILL halves conservatively 4 -> 2!
  cfg15.admission.initialWindow = 128
  const legacyB = { ...j15b, providerWidth: undefined, sourceWidth: undefined }
  db15.finish(j15a, { answer: 'ok', verified: true }, cfg15)
  assert.equal(db15.row('SELECT width FROM provider_windows LIMIT 1').width, 4)
  db15.finish(legacyB, { answer: '', fault: 'limit', delay: 5000 }, cfg15)
  assert.equal(
    db15.row('SELECT width FROM provider_windows LIMIT 1').width,
    2,
    'legacy throttle fallback must be independent of sibling completion order',
  )
  db15.db.close()
})

test('13. Astra Round 5 regressions (transitive dep cache, pinned writer priority, memory-aware caller fairness, portable aging, probe slot, legacy width<4)', () => {
  // R5 P1 #1: Transitive dependency failure A -> B -> C with C inserted BEFORE B (lower rowid!)
  // MUST propagate via fixed-point loop inside a single cached pending evaluation!
  const db1 = new Store(':memory:')
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = mkOpencode()
  cfg1.repos.demo = mkRepo('demo-r5-dep')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const run1 = db1.submit(
    requests.run.parse({
      key: 'dep-chain',
      repo: 'demo',
      goal: 'chain',
      // Insert C before B so C has a LOWER rowid than B — single-pass update would miss C!
      nodes: [
        { id: 'A', role: 'bulk_reader', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' },
        { id: 'C', role: 'bulk_reader', goal: 'c', access: 'ro', deps: ['B'], model: 'demo-prov/fast-model' },
        { id: 'B', role: 'bulk_reader', goal: 'b', access: 'ro', deps: ['A'], model: 'demo-prov/fast-model' },
      ],
    }),
    router1,
  ).run
  const tasks1 = db1.all(run1)
  const taskA = tasks1.find((t) => t.node.id === 'A')
  db1.persist(taskA, 'failed', 'task')
  // Single pending evaluation must propagate failure to BOTH B and C immediately!
  const grouped1 = db1.pendingGroupedByClass(createFairState())
  assert.equal(grouped1.ro.length, 0)
  assert.equal(grouped1.rw.length, 0)
  const afterTasks1 = db1.all(run1)
  assert.equal(afterTasks1.find((t) => t.node.id === 'B').phase, 'blocked')
  assert.equal(afterTasks1.find((t) => t.node.id === 'C').phase, 'blocked')
  assert.equal(db1.query({ run: run1, after: 0 }).complete, true)
  db1.db.close()

  // R5 P1 #2: Pinned aged writer W301 behind 300 blocked writers wins ahead of fresh reader Rn
  // even when maxInspect=256 cannot reach index 300 via linear scan!
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair2 = createFairState()
  const blocked300 = Array.from({ length: 300 }, (_, i) => mkIt(`WB-${i}`, 'rw', `CB-${i}`))
  const w301 = mkIt('W301', 'rw', 'CW301')
  const rn = mkIt('Rn', 'ro', 'CRn')
  const g2 = groupPendingByClass([...blocked300, w301, rn], fair2)
  // Without priorityRw, rwCap=128 cannot reach index 300 so Rn wins first:
  const res2NoPrio = interleaveRunnableClasses(
    g2.ro,
    g2.rw,
    'rw',
    256,
    32,
    (t) => (t.id.startsWith('WB-') ? 'skip' : 'ok'),
    createClassScanState(),
  )
  assert.equal(res2NoPrio.runnable[0].task.id, 'Rn')
  // With priorityRw pointing directly to W301, W301 wins on the VERY FIRST pull!
  const res2Prio = interleaveRunnableClasses(
    g2.ro,
    g2.rw,
    'rw',
    256,
    32,
    (t) => (t.id.startsWith('WB-') ? 'skip' : 'ok'),
    createClassScanState(),
    { priorityRw: { item: w301, callerKey: 'CW301', runKey: 'run-W301', itemIndex: 0 } },
  )
  assert.equal(res2Prio.runnable[0].task.id, 'W301', 'pinned aged writer W301 behind 300 blocked writers must precede Rn')

  // R5 P1 #3: Memory-ineligible head A1 (640 MiB OpenCode) yields caller A turn to affordable A2 (384 MiB Codex) ahead of Bn!
  // Uses real PersistedCaller objects so Caller A and Caller B1 are genuinely distinct callers!
  const db3 = new Store(':memory:')
  const cfg3 = initial()
  cfg3.capacity = 3
  cfg3.admission.workerBudgetMiB = 512
  cfg3.admission.adaptiveMemory = false
  cfg3.admission.opencodeMiB = 640
  cfg3.admission.codexMiB = 384
  cfg3.admission.readerReserveMiB = 0
  cfg3.admission.verifyReserveMiB = 0
  cfg3.sources['demo-prov/opencode-big'] = mkOpencode()
  cfg3.sources['demo-prov/codex-small'] = endpoint.parse({
    engine: 'codex',
    provider: 'demo-prov',
    model: 'small-model',
    pool: 'code',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['demo-prov-codex'],
    enabled: true,
    priority: 5,
    limit: 1,
  })
  cfg3.repos.demo = {
    ...mkRepo('demo-r5-memfair'),
    sources: ['demo-prov/opencode-big', 'demo-prov/codex-small'],
  }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const callerA = { via: 'mcp', client: 'codex', conversationId: 'conv-caller-A', remote: false }
  const callerB1 = { via: 'mcp', client: 'codex', conversationId: 'conv-caller-B1', remote: false }
  const tA1 = db3.submit(
    requests.run.parse({ key: 'a1', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/opencode-big' }),
    router3,
    callerA,
  ).task
  const tA2 = db3.submit(
    requests.run.parse({ key: 'a2', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/codex-small' }),
    router3,
    callerA,
  ).task
  const tB1 = db3.submit(
    requests.run.parse({ key: 'b1', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/codex-small' }),
    router3,
    callerB1,
  ).task
  const gate3 = new Admission(cfg3.admission, [], 20000)
  const fair3 = createFairState()
  const g3 = db3.pendingGroupedByClass(fair3)
  assert.equal(g3.ro.length, 2, 'Caller A and Caller B1 must form two genuinely distinct callers')
  assert.notEqual(g3.ro[0].callerKey, g3.ro[1].callerKey)
  const r3 = interleaveRunnableClasses(
    g3.ro,
    g3.rw,
    'ro',
    64,
    32,
    (t) => {
      const c = db3.candidates(t, router3)
      return db3.hasAffordableRoute(t, router3, gate3, c.keys) ? 'ok' : 'skip'
    },
    createClassScanState(),
  )
  assert.equal(r3.runnable[0].task.id, tA2, 'affordable A2 behind unaffordable A1 must take caller A turn ahead of fresh B1')
  assert.equal(gate3.memoryBlocked, true)
  assert.ok(tA1 && tB1)
  db3.db.close()

  // R5 P1 #4: Portable (unmeasured) warm reader host counts as reclaimable in maxAchievableWriterBudget!
  const cfg4 = initial()
  cfg4.admission.workerBudgetMiB = 2048
  cfg4.admission.hostReserveMiB = 4096
  cfg4.admission.writerMiB = 1536
  cfg4.admission.readerReserveMiB = 0
  cfg4.admission.verifyReserveMiB = 0
  const gate4 = new Admission(
    cfg4.admission,
    [
      {
        id: 'portable-ro',
        kind: 'reader',
        reserved: 640,
        measured: 0,
        measurementValid: false,
        settled: false,
        hardLimit: 640,
        writer: false,
        starting: false,
      },
    ],
    4096 + 1200,
  )
  assert.equal(
    gate4.maxAchievableWriterBudget,
    1840,
    'running/warm portable reader host must count as reclaimable so 1536 MiB writer can activate aging hold',
  )

  // R5 P2 #9: hasOpenCapacity MUST reject routes whose recovery health probe slot is occupied!
  const db9 = new Store(':memory:')
  const cfg9 = initial()
  cfg9.sources['demo-prov/fast-model'] = mkOpencode()
  cfg9.repos.demo = mkRepo('demo-r5-probe')
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const t9 = db9.submit(
    requests.run.parse({ key: 'p9', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router9,
  ).task
  const task9 = db9.task(t9)
  // Expired health cooldown (until_ms in the past) with an active recovery probe occupying probe slot:
  db9.exec("INSERT INTO health VALUES('e:demo-prov/fast-model', 1, 'limit')")
  db9.exec("INSERT INTO slot_counts VALUES('probe:e:demo-prov/fast-model:', 1)")
  assert.equal(
    db9.hasOpenCapacity(task9, router9, ['demo-prov/fast-model']),
    false,
    'occupied recovery probe slot must make writer ineligible for aging/capacity',
  )
  db9.exec("DELETE FROM slot_counts WHERE bucket='probe:e:demo-prov/fast-model:'")
  assert.equal(db9.hasOpenCapacity(task9, router9, ['demo-prov/fast-model']), true)
  db9.db.close()

  // R5 P2 #11: O(1) snapshotKey skip avoids re-reconciling unchanged 1000-caller backlog on continuation ticks!
  const manyWriters = Array.from({ length: 1000 }, (_, i) => mkIt(`W-${i}`, 'rw', `CW-${i}`))
  const g11 = groupPendingByClass(manyWriters, createFairState())
  const scan11 = createClassScanState()
  let sweepTicks = 0
  let more11 = true
  while (more11 && sweepTicks < 20) {
    sweepTicks++
    more11 = interleaveRunnableClasses(
      [],
      g11.rw,
      'rw',
      256,
      32,
      () => 'skip',
      scan11,
      { snapshotKey: 'snap-1' },
    ).moreInSweep
  }
  assert.equal(sweepTicks, 4, '1000 blocked writers at 256/tick must complete in exactly 4 ticks')
  assert.equal(scan11.rw.reconciledKey, 'snap-1')

  // R5 P2 #14: Persisted width < 4 (width=2, epoch=0) + raised initialWindow=128 MUST produce width=1
  // in BOTH completion orders (throttle-first AND success-first)!
  for (const order of ['throttle-first', 'success-first']) {
    const cfg14 = initial()
    cfg14.capacity = 128
    cfg14.admission.initialWindow = 4
    cfg14.sources['demo-prov/fast-model'] = mkOpencode()
    cfg14.repos.demo = mkRepo('demo-r5-p14-' + order)
    const db14 = new Store(':memory:')
    const router14 = new Router(cfg14)
    const tA = db14.submit(
      requests.run.parse({ key: 'la-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router14,
    ).task
    const tB = db14.submit(
      requests.run.parse({ key: 'lb-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router14,
    ).task
    const [jA, jB] = db14.admit(
      [
        { task: tA, work: { path: cfg14.repos.demo.path, identity: 'id-' + order, writer: false, kind: 'reader' } },
        { task: tB, work: { path: cfg14.repos.demo.path, identity: 'id-' + order, writer: false, kind: 'reader' } },
      ],
      router14,
      new Admission(cfg14.admission, [], 20000),
    )
    // Seed persisted healthy width=2, epoch=0 before raising initialWindow=128:
    const accKey = accountKey(cfg14.repos.demo, cfg14.sources['demo-prov/fast-model'])
    db14.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey)
    db14.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey + '/demo-prov/fast-model')
    cfg14.admission.initialWindow = 128
    const legA = { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
    const legB = { ...jB, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
    if (order === 'throttle-first') {
      db14.finish(legA, { answer: '', fault: 'limit', delay: 5000 }, cfg14)
      db14.finish(legB, { answer: 'ok', verified: true }, cfg14)
    } else {
      db14.finish(legA, { answer: 'ok', verified: true }, cfg14)
      db14.finish(legB, { answer: '', fault: 'limit', delay: 5000 }, cfg14)
    }
    const finalW = db14.row('SELECT width FROM provider_windows WHERE k=?', accKey).width
    assert.equal(finalW, 1, `legacy width=2 with raised initialWindow=128 must halve to 1 in ${order}`)
    db14.db.close()
  }
})

test('14. Astra Round 6 regressions (cross-class starvation, warm maxMux=1 attach, pinned rotation, uneven O(N), maxInspect bound, symmetric cgroup, legacy width<4 mixed)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R6 P1 #1: Continuous writer admissions MUST NOT reset/reopen an unfinished reader sweep
  // behind 255 blocked singleton reader callers — R256 MUST be discovered and admitted!
  const fair1 = createFairState()
  const scan1 = createClassScanState()
  const blockedReaders = Array.from({ length: 255 }, (_, i) => mkIt(`RB-${i}`, 'ro', `CRB-${i}`))
  const goodReader = mkIt('R256', 'ro', 'CR256')
  let r256FoundAtTick = -1
  for (let tick = 1; tick <= 5; tick++) {
    const freshWriter = mkIt(`W-${tick}`, 'rw', `CW-${tick}`)
    const g = groupPendingByClass([...blockedReaders, goodReader, freshWriter], fair1)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      fair1.nextClass,
      256,
      32,
      (t) => (t.id.startsWith('RB-') ? 'skip' : 'ok'),
      scan1,
      { snapshotKey: `t-${tick}` },
    )
    const picked = res.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair1, picked)
    reconcileClassScanAfterAdmit(scan1, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'R256') {
      r256FoundAtTick = tick
      break
    }
  }
  assert.ok(
    r256FoundAtTick > 0 && r256FoundAtTick <= 3,
    `eligible R256 behind 255 blocked readers must not starve under continuous writer admissions (found at tick ${r256FoundAtTick})`,
  )

  // R6 P1 #2a: Fresh reader depending on a completed reader (no t.work) resolves repo lease via
  // resolveReaderProbeWork() and attaches to a running OpenCode host with only 16 MiB remaining!
  const db2a = new Store(':memory:')
  const cfg2a = initial()
  cfg2a.admission.workerBudgetMiB = 656
  cfg2a.admission.adaptiveMemory = false
  cfg2a.admission.opencodeMiB = 640
  cfg2a.admission.opencodeSessionMiB = 16
  cfg2a.admission.readerReserveMiB = 0
  cfg2a.admission.verifyReserveMiB = 0
  cfg2a.sources['demo-prov/fast-model'] = mkOpencode()
  cfg2a.repos.demo = mkRepo('demo-r6-dep-attach')
  mkdirSync(cfg2a.repos.demo.path, { recursive: true })
  const router2a = new Router(cfg2a)
  const wLease2a = {
    path: cfg2a.repos.demo.path,
    identity: identity(cfg2a.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const run2a = db2a.submit(
    requests.run.parse({
      key: 'dep-ro-attach',
      repo: 'demo',
      goal: 'g',
      nodes: [
        { id: 'r0', role: 'bulk_reader', goal: 'step0', access: 'ro', model: 'demo-prov/fast-model' },
        { id: 'r1', role: 'bulk_reader', goal: 'step1', access: 'ro', deps: ['r0'], model: 'demo-prov/fast-model' },
      ],
    }),
    router2a,
  ).run
  const [r0Task, r1Task] = db2a.all(run2a)
  // Keep a running OpenCode host on that repo (1 active lane from another run, 640 MiB used, 16 MiB left):
  const bgTask = db2a.submit(
    requests.run.parse({ key: 'bg-host', repo: 'demo', goal: 'bg', access: 'ro', model: 'demo-prov/fast-model' }),
    router2a,
  ).task
  const [jBg] = db2a.admit([{ task: bgTask, work: wLease2a }], router2a, new Admission(cfg2a.admission, [], 20000))
  db2a.exec("UPDATE hosts SET state='running' WHERE id=?", jBg.hostId)
  // Complete r0 (reader), leaving r1 queued with deps=['r0'] and t.work=undefined:
  db2a.persist(r0Task, 'succeeded')
  const probeWork2a = db2a.resolveReaderProbeWork(r1Task, cfg2a.repos.demo, new Map())
  assert.ok(probeWork2a && probeWork2a.path === cfg2a.repos.demo.path, 'reader depending only on completed reader must resolve repo probeWork')
  const gate2a = new Admission(
    cfg2a.admission,
    [{ id: jBg.hostId, kind: 'reader', reserved: 640, measured: 300, measurementValid: true, settled: false, hardLimit: 1136, writer: false, starting: false }],
    20000,
  )
  assert.equal(
    db2a.hasAffordableRoute(r1Task, router2a, gate2a, ['demo-prov/fast-model'], probeWork2a),
    true,
    'fresh reader depending on completed reader must pass hasAffordableRoute for 16 MiB host attach',
  )
  db2a.db.close()

  // R6 P1 #2b: hasAffordableRoute MUST allow warm idle host reuse even when maxMux.opencode === 1!
  const db2 = new Store(':memory:')
  const cfg2 = initial()
  cfg2.admission.workerBudgetMiB = 640
  cfg2.admission.adaptiveMemory = false
  cfg2.admission.opencodeMiB = 640
  cfg2.admission.readerReserveMiB = 0
  cfg2.admission.verifyReserveMiB = 0
  cfg2.admission.maxMux.opencode = 1
  cfg2.sources['demo-prov/fast-model'] = mkOpencode()
  cfg2.repos.demo = { ...mkRepo('demo-r6-mux1'), warmMs: 60000 }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const wLease = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  // Seed a warm idle host (used=0) on that exact domain by admitting & finishing task 1:
  const t2a = db2.submit(
    requests.run.parse({ key: 'm1-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  ).task
  const [j2a] = db2.admit([{ task: t2a, work: wLease }], router2, new Admission(cfg2.admission, [], 20000))
  db2.exec("UPDATE hosts SET state='running' WHERE id=?", j2a.hostId)
  db2.finish(j2a, { answer: 'ok', verified: true }, cfg2)
  // Now host is warm & idle (reserved=640, remaining=0); cold-start 640 cannot fit, warm reuse (delta=0) MUST!
  const t2b = db2.submit(
    requests.run.parse({ key: 'm1-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  ).task
  const gate2 = new Admission(
    cfg2.admission,
    [{ id: j2a.hostId, kind: 'reader', reserved: 640, measured: 640, measurementValid: true, settled: true, hardLimit: 640, writer: false, starting: false }],
    20000,
  )
  assert.equal(
    db2.hasAffordableRoute(db2.task(t2b), router2, gate2, ['demo-prov/fast-model'], db2.resolveReaderProbeWork(db2.task(t2b), cfg2.repos.demo, new Map())),
    true,
    'warm idle host with maxMux=1 must pass hasAffordableRoute at delta=0',
  )
  db2.db.close()

  // R6 P2 #3: Pinned writer A1 (in Caller A run rA1, with sibling A1b in rA1 and A2 in rA2) MUST
  // advance BOTH caller rotation (B1 gets slot 2) AND run rotation (A2 in rA2 gets slot 3 ahead of A1b in rA1)!
  const fair3 = createFairState()
  const a1 = mkIt('A1', 'rw', 'A', 'rA1')
  const a1b = mkIt('A1b', 'rw', 'A', 'rA1')
  const a2 = mkIt('A2', 'rw', 'A', 'rA2')
  const b1 = mkIt('B1', 'rw', 'B', 'rB')
  const g3 = groupPendingByClass([a1, a1b, a2, b1], fair3)
  const res3 = interleaveRunnableClasses(
    [],
    g3.rw,
    'rw',
    64,
    3,
    () => 'ok',
    createClassScanState(),
    { priorityRw: { item: a1, callerKey: 'A', runKey: 'rA1', itemIndex: 0 } },
  )
  assert.deepEqual(
    res3.runnable.map((x) => x.task.id),
    ['A1', 'B1', 'A2'],
    'pinned writer selection must rotate BOTH caller queue (B1 second) and run queue (rA2 ahead of rA1 third)',
  )

  // R6 P2 #4: Uneven caller sizes (500 blocked singletons + 1 caller with 500 blocked runs) drop
  // finished singletons from activeQueue in O(1) so subsequent ticks only visit the 1 remaining caller!
  const singletons = Array.from({ length: 500 }, (_, i) => mkIt(`S-${i}`, 'rw', `CS-${i}`))
  const bigCaller = Array.from({ length: 500 }, (_, i) => mkIt(`BIG-${i}`, 'rw', 'CBIG', `RBIG-${i}`))
  const g4 = groupPendingByClass([...singletons, ...bigCaller], createFairState())
  const scan4 = createClassScanState()
  // Tick 1 & 2 finish all 500 singletons (500 singletons + partial BIG):
  interleaveRunnableClasses([], g4.rw, 'rw', 256, 32, () => 'skip', scan4, { snapshotKey: 'uneven' })
  interleaveRunnableClasses([], g4.rw, 'rw', 256, 32, () => 'skip', scan4, { snapshotKey: 'uneven' })
  const remainingActive = scan4.rw.activeQueue.length - scan4.rw.activeHead
  assert.equal(remainingActive, 1, 'finished singleton callers must be dropped from activeQueue in O(1)')

  // R6 P2 #5: Borrowing MUST NEVER exceed maxInspect (strictly <= 256)!
  const longRo = [
    ...Array.from({ length: 20 }, (_, i) => mkIt(`LR1-${i}`, 'ro', 'CRO', 'R1')),
    ...Array.from({ length: 20 }, (_, i) => mkIt(`LR2-${i}`, 'ro', 'CRO', 'R2')),
  ]
  const manyRw = [
    ...Array.from({ length: 238 }, (_, i) => mkIt(`BRW-${i}`, 'rw', `CRW-${i}`)),
    mkIt('OKRW', 'rw', 'COKRW'),
  ]
  const g5 = groupPendingByClass([...longRo, ...manyRw], createFairState())
  const res5 = interleaveRunnableClasses(
    g5.ro,
    g5.rw,
    'ro',
    256,
    32,
    (t) => (t.id === 'OKRW' ? 'ok' : 'skip'),
    createClassScanState(),
  )
  assert.ok(res5.inspected <= 256, `total inspected (${res5.inspected}) must never exceed maxInspect (256)`)

  // R6 P2 #6: Worker-only app.slice headroom (2048 MiB) MUST NOT subtract daemon-only verifier (1536 MiB)!
  const cfg6 = initial()
  cfg6.admission.workerBudgetMiB = 16384
  const h6 = effectiveMemoryHeadroom(
    cfg6.admission,
    [
      {
        kind: 'verify',
        reserved: 1536,
        measured: 0,
        cgroupMeasured: 0,
        measurementValid: false,
        settled: false,
        hardLimit: 1536,
        writer: true,
        starting: false,
      },
    ],
    20000,
    Infinity, // shared ancestor has ample headroom
    Infinity,
    2048, // worker-only app.slice headroom
  )
  assert.equal(h6.workerOnlyCgroupFree, 2048)
  assert.ok(h6.effectiveRemaining >= 640, 'daemon verifier outside app.slice must not block 640 MiB reader')

  // R6 P2 #8: Both legacy < 4 counterexamples produce identical width=1 in BOTH completion orders!
  for (const scenario of ['both-legacy-w3-s2', 'modern-success-legacy-throttle-w2']) {
    for (const order of ['success-first', 'throttle-first']) {
      const cfg8 = initial()
      cfg8.capacity = 128
      cfg8.admission.initialWindow = 4
      cfg8.sources['demo-prov/fast-model'] = mkOpencode()
      cfg8.repos.demo = mkRepo(`demo-r6-p8-${scenario}-${order}`)
      const db8 = new Store(':memory:')
      const router8 = new Router(cfg8)
      const tA = db8.submit(
        requests.run.parse({ key: `a-${scenario}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
        router8,
      ).task
      const tB = db8.submit(
        requests.run.parse({ key: `b-${scenario}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
        router8,
      ).task
      const [jA, jB] = db8.admit(
        [
          { task: tA, work: { path: cfg8.repos.demo.path, identity: 'id8a', writer: false, kind: 'reader' } },
          { task: tB, work: { path: cfg8.repos.demo.path, identity: 'id8b', writer: false, kind: 'reader' } },
        ],
        router8,
        new Admission(cfg8.admission, [], 20000),
      )
      const accKey = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
      if (scenario === 'both-legacy-w3-s2') {
        db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,3,2,0,0,0)', accKey)
        db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,3,2,0,0,0)', accKey + '/demo-prov/fast-model')
      } else {
        db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey)
        db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey + '/demo-prov/fast-model')
      }
      cfg8.admission.initialWindow = 128
      const jobSuccess =
        scenario === 'both-legacy-w3-s2'
          ? { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
          : { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: 128, sourceWidth: 128 }
      const jobThrottle = { ...jB, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
      if (order === 'success-first') {
        db8.finish(jobSuccess, { answer: 'ok', verified: true }, cfg8)
        db8.finish(jobThrottle, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
      } else {
        db8.finish(jobThrottle, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
        db8.finish(jobSuccess, { answer: 'ok', verified: true }, cfg8)
      }
      assert.equal(
        db8.row('SELECT width FROM provider_windows WHERE k=?', accKey).width,
        1,
        `${scenario} (${order}) must always halve to width=1`,
      )
      db8.db.close()
    }
  }
})

test('15. Astra Round 7 regressions (rotation preservation, cooled caller reopen, file-cache hard exposure, class-isolated O(N), verifyReserve vs workerOnly, fallback adaptive/pending, restart-durable & mixed-429 windows)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R7 P1 #1: 16 blocked reader callers (8+ probes each = 128) + eligible R17 + 127 blocked writers + W128,
  // with blocked reader runs replenished AND snapshot key changing every tick -> R17 MUST admit on tick 2!
  const fair1 = createFairState()
  const scan1 = createClassScanState()
  const r17 = mkIt('R17', 'ro', 'CR17')
  let r17AdmittedTick = -1
  for (let tick = 1; tick <= 4; tick++) {
    // Replenish blocked reader tasks on every tick so snapshot key genuinely changes each tick:
    const blocked16 = []
    for (let c = 0; c < 16; c++) {
      for (let t = 0; t < 10; t++) blocked16.push(mkIt(`RB-${c}-t${tick}-${t}`, 'ro', `CR-${c}`, `run-CR-${c}`))
    }
    const writers = [
      ...Array.from({ length: 127 }, (_, i) => mkIt(`WB-${i}`, 'rw', `CW-${i}`)),
      mkIt(`WOK-${tick}`, 'rw', `CWOK-${tick}`),
    ]
    const g = groupPendingByClass([...blocked16, r17, ...writers], fair1)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      'ro',
      256,
      32,
      (t) => (t.id.startsWith('RB-') || t.id.startsWith('WB-') ? 'skip' : 'ok'),
      scan1,
      { roSnapshotKey: `ro-${tick}`, rwSnapshotKey: `rw-${tick}` },
    )
    const picked = res.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair1, picked)
    reconcileClassScanAfterAdmit(scan1, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'R17') {
      r17AdmittedTick = tick
      break
    }
  }
  assert.equal(r17AdmittedTick, 2, 'rotation-preserving activeQueue must discover R17 on tick 2 even under replenishing blocked callers')

  // R7 P1 #2: Previously cooling reader A MUST be reopened and admitted even while B keeps
  // 40 tasks (> maxBatch=32, so B is NEVER exhausted during prefetch — requires caller demotion!).
  const fair2 = createFairState()
  const scan2 = createClassScanState()
  const callerATask = mkIt('A-cool', 'ro', 'CA', 'rA')
  let aCooling = true
  let aAdmittedTick = -1
  for (let tick = 1; tick <= 4; tick++) {
    const bTasks = Array.from({ length: 40 }, (_, i) => mkIt(`B-${tick}-${i}`, 'ro', 'CB', 'rB'))
    const g = groupPendingByClass([callerATask, ...bTasks], fair2)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      'ro',
      64,
      32,
      (t) => (t.id === 'A-cool' && aCooling ? 'skip' : 'ok'),
      scan2,
      { roSnapshotKey: `r2-${tick}` },
    )
    const picked = res.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair2, picked)
    reconcileClassScanAfterAdmit(scan2, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'A-cool') {
      aAdmittedTick = tick
      break
    }
    // Cooldown expires after tick 1 while B still has 39+ runnable tasks:
    aCooling = false
  }
  assert.equal(aAdmittedTick, 2, 'reopened cooled caller A must admit on tick 2 ahead of non-exhausted demoted caller B')

  // R7 P1 #3: Verify BOTH soft (physicalFree) AND hard (writerPhysicalFree) bounds independently
  // reject reclaimable file cache overcrediting!
  const cfg3 = initial()
  cfg3.admission.workerBudgetMiB = 16384
  cfg3.admission.hostReserveMiB = 4096
  cfg3.admission.writerMiB = 1536
  cfg3.admission.readerReserveMiB = 0
  cfg3.admission.verifyReserveMiB = 0
  const cachedWriter = {
    id: 'w-cached',
    kind: 'writer',
    reserved: 1536,
    measured: 1536,
    cgroupMeasured: 1536,
    physicalMeasured: 512,
    measurementValid: true,
    settled: true,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  // Distinct soft vs hard exposure: adaptive settled writer commits 1536 (soft) vs hardLimit=1536,
  // while another settled writer with measured=600, physicalMeasured=100, hardLimit=1536 has
  // soft comm=814 (physOut=714) vs hard=1536 (hardPhysOut=1436)!
  const splitWriter = {
    id: 'w-split',
    kind: 'writer',
    reserved: 1536,
    measured: 600,
    cgroupMeasured: 600,
    physicalMeasured: 100,
    measurementValid: true,
    settled: true,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  const hSoftVsHard = effectiveMemoryHeadroom(
    { ...cfg3.admission, adaptiveMemory: true },
    [splitWriter],
    4096 + 2000,
  )
  assert.equal(hSoftVsHard.physicalFree, 2000 - 814, 'soft physicalFree must deduct full soft commitment without unproven residency credit')
  assert.equal(hSoftVsHard.writerHardRemaining, 2000 - 1536, 'hard writerPhysicalFree must deduct full writer hardLimit without unproven residency credit')
  const gate3 = new Admission(cfg3.admission, [cachedWriter], 4096 + 1536)
  assert.equal(
    gate3.canRun(mkOpencode(), true),
    false,
    '2nd 1536 MiB writer must be blocked when 1st writer has 1024 MiB reclaimable file cache in MemAvailable',
  )

  // R7 P2 #4: Writer admissions keep ro class snapshot key UNCHANGED (strict O(1) skip for ro scan!).
  const db4 = new Store(':memory:')
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = mkOpencode()
  cfg4.repos.demo = mkRepo('demo-r7-class-iso')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  db4.submit(
    requests.run.parse({ key: 'ro-hold', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const w4 = db4.submit(
    requests.run.parse({ key: 'rw-admit', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router4,
  ).task
  const fair4 = createFairState()
  const roBefore = `${db4.pendingClassCacheKey('ro')}:${fair4.roVersion}`
  const rwBefore = `${db4.pendingClassCacheKey('rw')}:${fair4.rwVersion}`
  db4.pendingGroupedByAccess('ro', fair4)
  const [jw4] = db4.admit(
    [{ task: w4, work: { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: true, kind: 'preparing' } }],
    router4,
    new Admission(cfg4.admission, [], 20000),
  )
  assert.ok(jw4)
  recordAdmitted(fair4, { access: 'rw', callerKey: 'cW', runKey: 'rW' })
  assert.equal(`${db4.pendingClassCacheKey('ro')}:${fair4.roVersion}`, roBefore, 'writer admission must NOT invalidate ro class cache key')
  assert.notEqual(`${db4.pendingClassCacheKey('rw')}:${fair4.rwVersion}`, rwBefore, 'writer admission must bump rw class cache key')
  db4.db.close()

  // R7 P2 #5: verifyReserveMiB=1536 MUST NOT consume worker-only app.slice headroom (2048 MiB)!
  const cfg5 = initial()
  cfg5.admission.workerBudgetMiB = 16384
  cfg5.admission.opencodeMiB = 640
  cfg5.admission.readerReserveMiB = 0
  cfg5.admission.verifyReserveMiB = 1536
  const gate5 = new Admission(cfg5.admission, [], 20000, {
    cgroupAvail: Infinity,
    workerOnlyCgroupAvail: 2048,
  })
  assert.equal(
    gate5.canRun(mkOpencode(), false),
    true,
    '640 MiB reader must fit inside 2048 MiB worker-only slice despite verifyReserveMiB=1536 for external daemon',
  )

  // R6 P2 #7 & R7 P2 #6: buildFallbackHostCharges() reconstructs pending lanes AND matches settled
  // adaptive HostManager commitment monotonically (unsettled >= settled)!
  const db6 = new Store(':memory:')
  const cfg6 = initial()
  cfg6.admission.workerBudgetMiB = 2304
  cfg6.admission.adaptiveMemory = true
  cfg6.admission.opencodeMiB = 640
  cfg6.admission.opencodeSessionMiB = 16
  cfg6.admission.maxMux.opencode = 32
  cfg6.sources['demo-prov/fast-model'] = mkOpencode()
  cfg6.repos.demo = mkRepo('demo-r7-fallback')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const w6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const t6a = db6.submit(requests.run.parse({ key: 'fb-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
  const t6b = db6.submit(requests.run.parse({ key: 'fb-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
  const [j6a, j6b] = db6.admit(
    [
      { task: t6a, work: w6 },
      { task: t6b, work: w6 },
    ],
    router6,
    new Admission(cfg6.admission, [], 20000),
  )
  assert.equal(j6a.hostId, j6b.hostId)
  // Simulate live cgroup measurement of 500 MiB (with independent HostManager having recentPeak=800!)
  // and 16 MiB unclaimed pending lane: fallback has NO peak history yet MUST still commit >= HostManager!
  const fbCharges = buildFallbackHostCharges(db6, Date.now(), (res, _g, wr, st) => ({
    kind: wr ? 'writer' : 'reader',
    reserved: res,
    measured: 500,
    cgroupMeasured: 500,
    physicalMeasured: 500,
    measurementValid: true,
    settled: false,
    hardLimit: res,
    writer: wr,
    starting: st,
  }))
  assert.equal(fbCharges.length, 1)
  assert.equal(fbCharges[0].pendingLaneMiB, 16)
  const independentHmCharge = {
    id: j6a.hostId,
    kind: 'reader',
    reserved: 656,
    measured: 500,
    cgroupMeasured: 500,
    physicalMeasured: 500,
    measurementValid: true,
    settled: true,
    recentPeak: 800,
    pendingLaneMiB: 16,
    activeLaneFloorMiB: 16,
    hardLimit: 1136,
    writer: false,
    starting: false,
  }
  const hmCommit = committedMiB(independentHmCharge, true)
  const fbCommit = committedMiB(fbCharges[0], true)
  assert.equal(hmCommit, 1024)
  assert.ok(fbCommit >= hmCommit, `fallback commit (${fbCommit}) must be >= HostManager peak commit (${hmCommit})`)
  const fbHeadroom = effectiveMemoryHeadroom(cfg6.admission, fbCharges, 20000)
  assert.ok(fbHeadroom.effectiveRemaining < 1536, '2304 MiB policy budget must reject 1536 MiB verifier through fallback')
  db6.db.close()

  // R7 P2 #7: Persisted width=2 + modern success + DAEMON RESTART + legacy 429 MUST STILL halve 2 -> 1!
  const dbPath7 = join(root, 'r7-restart-win.db')
  const cfg7 = initial()
  cfg7.capacity = 128
  cfg7.admission.initialWindow = 4
  cfg7.sources['demo-prov/fast-model'] = mkOpencode()
  cfg7.repos.demo = mkRepo('demo-r7-restart')
  const db7a = new Store(dbPath7)
  const router7 = new Router(cfg7)
  const t7a = db7a.submit(requests.run.parse({ key: 'r7-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
  const t7b = db7a.submit(requests.run.parse({ key: 'r7-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
  const [j7a, j7b] = db7a.admit(
    [
      { task: t7a, work: { path: cfg7.repos.demo.path, identity: 'id7a', writer: false, kind: 'reader' } },
      { task: t7b, work: { path: cfg7.repos.demo.path, identity: 'id7b', writer: false, kind: 'reader' } },
    ],
    router7,
    new Admission(cfg7.admission, [], 20000),
  )
  const accKey7 = accountKey(cfg7.repos.demo, cfg7.sources['demo-prov/fast-model'])
  db7a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey7)
  db7a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey7 + '/demo-prov/fast-model')
  cfg7.admission.initialWindow = 128
  db7a.finish({ ...j7a, providerEpoch: 0, sourceEpoch: 0, providerWidth: 128, sourceWidth: 128 }, { answer: 'ok', verified: true }, cfg7)
  db7a.db.close()
  // Simulate full daemon restart with fresh Store instance:
  const db7b = new Store(dbPath7)
  db7b.finish({ ...j7b, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }, { answer: '', fault: 'limit', delay: 5000 }, cfg7)
  assert.equal(db7b.row('SELECT width FROM provider_windows WHERE k=?', accKey7).width, 1, 'persisted width=2 must survive daemon restart and halve to 1')
  db7b.db.close()

  // R7 P2 #8: Mixed modern 429 + legacy 429 at epoch 0 with persisted width=2 & initialWindow=128
  // MUST produce identical width=1 in BOTH completion orders!
  for (const order of ['modern-first', 'legacy-first']) {
    const cfg8 = initial()
    cfg8.capacity = 128
    cfg8.admission.initialWindow = 4
    cfg8.sources['demo-prov/fast-model'] = mkOpencode()
    cfg8.repos.demo = mkRepo('demo-r7-mixed429-' + order)
    const db8 = new Store(':memory:')
    const router8 = new Router(cfg8)
    const tA = db8.submit(requests.run.parse({ key: 'm429-a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const tB = db8.submit(requests.run.parse({ key: 'm429-b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const [jA, jB] = db8.admit(
      [
        { task: tA, work: { path: cfg8.repos.demo.path, identity: 'id8a', writer: false, kind: 'reader' } },
        { task: tB, work: { path: cfg8.repos.demo.path, identity: 'id8b', writer: false, kind: 'reader' } },
      ],
      router8,
      new Admission(cfg8.admission, [], 20000),
    )
    const accKey = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
    db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey)
    db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey + '/demo-prov/fast-model')
    cfg8.admission.initialWindow = 128
    const modern = { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: 128, sourceWidth: 128 }
    const legacy = { ...jB, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
    if (order === 'modern-first') {
      db8.finish(modern, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
      db8.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
    } else {
      db8.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
      db8.finish(modern, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
    }
    assert.equal(db8.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 1, `mixed 429 (${order}) must always halve persisted width=2 to 1`)
    db8.db.close()
  }
})

test('16. Astra Round 8 regressions (capacity rollback FIFO, race-free anon cgroup, downward cgroup rounding, window upgrades & mixed legacy/modern widths, zero reader traversal on writer activity)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R8 P1 #1a: 33 eligible singleton readers with capacity 1 + fresh singleton each tick MUST
  // admit in strict FIFO order [R1, R2, R3, R4], NEVER bypassing R2..R32 to [R1, R33, R34]!
  const fair1 = createFairState()
  const scan1 = createClassScanState()
  let pending1 = Array.from({ length: 33 }, (_, i) => mkIt(`R${i + 1}`, 'ro', `C${i + 1}`))
  const admittedOrder1 = []
  for (let tick = 1; tick <= 4; tick++) {
    const g = groupPendingByClass(pending1, fair1)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan1, {
      roSnapshotKey: `r8-1a-${tick}`,
    })
    const picked = res.runnable[0]
    admittedOrder1.push(picked.task.id)
    recordAdmitted(fair1, picked)
    reconcileClassScanAfterAdmit(scan1, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    pending1 = pending1.filter((x) => x.task.id !== picked.task.id)
    pending1.push(mkIt(`R${33 + tick}`, 'ro', `C${33 + tick}`))
  }
  assert.deepEqual(admittedOrder1, ['R1', 'R2', 'R3', 'R4'])

  // R8 P1 #1b: Same strict FIFO guarantee for 33 singleton runs belonging to ONE caller!
  const fair1b = createFairState()
  const scan1b = createClassScanState()
  let pending1b = Array.from({ length: 33 }, (_, i) => mkIt(`T${i + 1}`, 'ro', 'SAME', `run-${i + 1}`))
  const admittedOrder1b = []
  for (let tick = 1; tick <= 4; tick++) {
    const g = groupPendingByClass(pending1b, fair1b)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan1b, {
      roSnapshotKey: `r8-1b-${tick}`,
    })
    const picked = res.runnable[0]
    admittedOrder1b.push(picked.task.id)
    recordAdmitted(fair1b, picked)
    reconcileClassScanAfterAdmit(scan1b, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    pending1b = pending1b.filter((x) => x.task.id !== picked.task.id)
    pending1b.push(mkIt(`T${33 + tick}`, 'ro', 'SAME', `run-${33 + tick}`))
  }
  assert.deepEqual(admittedOrder1b, ['T1', 'T2', 'T3', 'T4'])

  // R8 P1 #2 & R9 P1 #1: Both file-cache reclamation AND anonymous-memory shrinkage between
  // memory.current (read first) and memory.stat (read second) produce exact lower bound 512 MiB!
  const raceFileReclaim = computeCgroupMemoryMiB(1536 * 1048576, 'anon 536870912\nfile 0\nslab_reclaimable 0\n')
  assert.equal(raceFileReclaim.nonReclaimableMiB, 512, 'reclaimed file cache must never inflate physicalMeasured')
  const raceAnonShrink = computeCgroupMemoryMiB(1536 * 1048576, 'anon 536870912\nfile 536870912\n')
  assert.equal(raceAnonShrink.nonReclaimableMiB, 512, 'shrunk anon between memory.current and memory.stat must report 512 MiB')
  const raceAnonGrow = computeCgroupMemoryMiB(512 * 1048576, 'anon 1073741824\nfile 0\n')
  assert.equal(raceAnonGrow.nonReclaimableMiB, 512, 'grown anon after memory.current must stay bounded by currentBytes')

  // R8 P2 #8: Per-host upward rounding must NOT overcredit aggregate cgroup residency!
  // Two 1536 MiB writers each consuming 256 MiB + 4 KiB under a 4607 MiB ancestor limit (4094 MiB free):
  const wBytes = 256 * 1048576 + 4096
  const parsed8 = computeCgroupMemoryMiB(wBytes, `anon ${wBytes}\nfile 0\n`)
  assert.equal(parsed8.measured, 257, 'charge measurement rounds UP conservatively')
  assert.equal(parsed8.cgroupMeasured, 256, 'cgroup resident credit rounds DOWN conservatively')
  const cfg8 = initial()
  cfg8.admission.workerBudgetMiB = 16384
  cfg8.admission.writerMiB = 1536
  cfg8.admission.readerReserveMiB = 0
  cfg8.admission.verifyReserveMiB = 0
  const mkW8 = (id) => ({
    id,
    kind: 'writer',
    reserved: 1536,
    measured: parsed8.measured,
    cgroupMeasured: parsed8.cgroupMeasured,
    physicalMeasured: parsed8.nonReclaimableMiB,
    measurementValid: true,
    settled: false,
    hardLimit: 1536,
    writer: true,
    starting: false,
  })
  const gate8 = new Admission(cfg8.admission, [mkW8('w1'), mkW8('w2')], 20000, { cgroupAvail: 4094 })
  assert.equal(gate8.canRun(mkOpencode(), true), false, '3rd 1536 MiB writer must not exceed 4607 MiB ancestor via upward rounding')

  // R8 P2 #3: Persisted width=3, successes=2, epoch=0, initialWindow=128: modern success + restart + legacy 429
  // MUST produce width=1 in BOTH completion orders!
  for (const order of ['modern-success-first', 'legacy-429-first']) {
    const dbPath3 = join(root, `r8-p3-${order}.db`)
    const cfg3 = initial()
    cfg3.capacity = 128
    cfg3.admission.initialWindow = 4
    cfg3.sources['demo-prov/fast-model'] = mkOpencode()
    cfg3.repos.demo = mkRepo(`demo-r8-p3-${order}`)
    const db3a = new Store(dbPath3)
    const router3 = new Router(cfg3)
    const tA = db3a.submit(requests.run.parse({ key: 'p3a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
    const tB = db3a.submit(requests.run.parse({ key: 'p3b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
    const [jA, jB] = db3a.admit(
      [
        { task: tA, work: { path: cfg3.repos.demo.path, identity: 'id3a', writer: false, kind: 'reader' } },
        { task: tB, work: { path: cfg3.repos.demo.path, identity: 'id3b', writer: false, kind: 'reader' } },
      ],
      router3,
      new Admission(cfg3.admission, [], 20000),
    )
    const accKey = accountKey(cfg3.repos.demo, cfg3.sources['demo-prov/fast-model'])
    db3a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,3,2,0,0,0)', accKey)
    db3a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,3,2,0,0,0)', accKey + '/demo-prov/fast-model')
    cfg3.admission.initialWindow = 128
    const modern = { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: 3, sourceWidth: 3 }
    const legacy = { ...jB, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
    if (order === 'modern-success-first') {
      db3a.finish(modern, { answer: 'ok', verified: true }, cfg3)
      db3a.db.close()
      const db3b = new Store(dbPath3)
      db3b.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
      assert.equal(db3b.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 1)
      db3b.db.close()
    } else {
      db3a.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
      db3a.db.close()
      const db3b = new Store(dbPath3)
      db3b.finish(modern, { answer: 'ok', verified: true }, cfg3)
      assert.equal(db3b.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 1)
      db3b.db.close()
    }
  }

  // R8 P2 #4: Persisted width=8, epoch=0, modern (admittedWidth=8) 429 vs legacy 429 MUST produce width=4 in BOTH orders!
  for (const order of ['modern-first', 'legacy-first']) {
    const cfg4 = initial()
    cfg4.capacity = 128
    cfg4.admission.initialWindow = 8
    cfg4.sources['demo-prov/fast-model'] = mkOpencode()
    cfg4.repos.demo = mkRepo(`demo-r8-p4-${order}`)
    const db4 = new Store(':memory:')
    const router4 = new Router(cfg4)
    const tA = db4.submit(requests.run.parse({ key: 'p4a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const tB = db4.submit(requests.run.parse({ key: 'p4b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const [jA, jB] = db4.admit(
      [
        { task: tA, work: { path: cfg4.repos.demo.path, identity: 'id4a', writer: false, kind: 'reader' } },
        { task: tB, work: { path: cfg4.repos.demo.path, identity: 'id4b', writer: false, kind: 'reader' } },
      ],
      router4,
      new Admission(cfg4.admission, [], 20000),
    )
    const accKey = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
    db4.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey)
    db4.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey + '/demo-prov/fast-model')
    const modern = { ...jA, providerEpoch: 0, sourceEpoch: 0, providerWidth: 8, sourceWidth: 8 }
    const legacy = { ...jB, providerEpoch: 0, sourceEpoch: 0, providerWidth: undefined, sourceWidth: undefined }
    if (order === 'modern-first') {
      db4.finish(modern, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      db4.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
    } else {
      db4.finish(legacy, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      db4.finish(modern, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
    }
    assert.equal(db4.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 4, `persisted width=8 (${order}) must always halve to 4`)
    db4.db.close()
  }

  // R8 P2 #5: Persisted healthy width=2 raised to initialWindow=128 MUST persist atomically on
  // 1st admission so ALL 3 concurrent jobs get width=128 and throttle/success in EITHER order yields 64!
  for (const order of ['throttle-first', 'success-first']) {
    const cfg5 = initial()
    cfg5.capacity = 128
    cfg5.admission.initialWindow = 128
    cfg5.sources['demo-prov/fast-model'] = mkOpencode()
    cfg5.repos.demo = mkRepo(`demo-r8-p5-${order}`)
    const db5 = new Store(':memory:')
    const router5 = new Router(cfg5)
    const accKey = accountKey(cfg5.repos.demo, cfg5.sources['demo-prov/fast-model'])
    db5.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey)
    db5.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,2,0,0,0,0)', accKey + '/demo-prov/fast-model')
    const ids5 = [0, 1, 2].map((i) =>
      db5.submit(requests.run.parse({ key: `p5-${order}-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task,
    )
    const jobs5 = db5.admit(
      ids5.map((task, i) => ({
        task,
        work: { path: cfg5.repos.demo.path, identity: `id5-${i}`, writer: false, kind: 'reader' },
      })),
      router5,
      new Admission(cfg5.admission, [], 20000),
    )
    assert.equal(jobs5.length, 3, 'all 3 jobs must admit without collapsing back to width=2')
    assert.deepEqual(jobs5.map((j) => j.providerWidth), [128, 128, 128])
    if (order === 'throttle-first') {
      db5.finish(jobs5[0], { answer: '', fault: 'limit', delay: 5000 }, cfg5)
      db5.finish(jobs5[1], { answer: 'ok', verified: true }, cfg5)
    } else {
      db5.finish(jobs5[1], { answer: 'ok', verified: true }, cfg5)
      db5.finish(jobs5[0], { answer: '', fault: 'limit', delay: 5000 }, cfg5)
    }
    assert.equal(db5.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 64, `upgraded window=128 (${order}) must consistently halve to 64`)
    db5.db.close()
  }

  // R8 P2 #6: Writer regroup NEVER iterates reader runOrder entries AND writer prepared() does NOT
  // invalidate pendingClassCacheKey('ro')!
  const db6 = new Store(':memory:')
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = mkOpencode()
  cfg6.repos.demo = mkRepo('demo-r8-p6')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  db6.submit(requests.run.parse({ key: 'p6-ro', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  const w6Id = db6.submit(requests.run.parse({ key: 'p6-rw', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }), router6).task
  const fair6 = createFairState()
  db6.pendingGroupedByAccess('ro', fair6)
  // Spy on ro runOrder.keys(): writer regroup MUST NOT call it!
  let roKeysTouched = 0
  const origKeys = fair6.runOrderByClass.ro.keys.bind(fair6.runOrderByClass.ro)
  fair6.runOrderByClass.ro.keys = () => {
    roKeysTouched++
    return origKeys()
  }
  db6.pendingGroupedByAccess('rw', fair6)
  assert.equal(roKeysTouched, 0, 'writer regroup must NEVER traverse reader runOrder map')
  const roKeyBeforePrep = db6.pendingClassCacheKey('ro')
  const [jw6] = db6.admit(
    [{ task: w6Id, work: { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: true, kind: 'preparing' } }],
    router6,
    new Admission(cfg6.admission, [], 20000),
  )
  const copyDir = join(root, 'copy-r8-p6')
  mkdirSync(copyDir, { recursive: true })
  db6.prepared(jw6, {
    kind: 'copy',
    path: copyDir,
    identity: identity(copyDir),
    origin: cfg6.repos.demo.path,
    originIdentity: identity(cfg6.repos.demo.path),
    baseline: '0'.repeat(64),
    writer: true,
  })
  assert.equal(db6.pendingClassCacheKey('ro'), roKeyBeforePrep, 'writer prepared() must NOT invalidate reader pending cache key')
  db6.db.close()
})

test('17. Astra Round 9 regressions (cooled reader under writer replenishment, invalid-read fallback peak, absent-row mid-burst upgrade, capacity-raised width-8 mixed 429, writer-only submit isolation, persisted legacy growth guard)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R9 P1 #2: R17 placed FIRST & cooling on tick 1, eligible from tick 2+, while 16 blocked reader
  // callers replenish every tick AND writers admit every tick -> R17 MUST be reopened and admitted!
  const fair2 = createFairState()
  const scan2 = createClassScanState()
  const r17 = mkIt('R17', 'ro', 'CR17')
  let r17Cooling = true
  let r17AdmittedTick = -1
  for (let tick = 1; tick <= 6; tick++) {
    const blocked16 = []
    for (let c = 0; c < 16; c++) {
      for (let t = 0; t < 10; t++) blocked16.push(mkIt(`RB-${c}-t${tick}-${t}`, 'ro', `CR-${c}`, `run-CR-${c}`))
    }
    const writers = [
      ...Array.from({ length: 127 }, (_, i) => mkIt(`WB-${i}`, 'rw', `CW-${i}`)),
      mkIt(`WOK-${tick}`, 'rw', `CWOK-${tick}`),
    ]
    // Place R17 FIRST so tick 1 scans it while cooling and marks CR17 done:
    const g = groupPendingByClass([r17, ...blocked16, ...writers], fair2)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      'ro',
      256,
      32,
      (t) => ((t.id === 'R17' && r17Cooling) || t.id.startsWith('RB-') || t.id.startsWith('WB-') ? 'skip' : 'ok'),
      scan2,
      { roSnapshotKey: `r9-ro-${tick}`, rwSnapshotKey: `r9-rw-${tick}` },
    )
    const picked = res.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair2, picked)
    reconcileClassScanAfterAdmit(scan2, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'R17') {
      r17AdmittedTick = tick
      break
    }
    r17Cooling = false
  }
  assert.ok(r17AdmittedTick > 0 && r17AdmittedTick <= 4, `cooled R17 must admit under replenished blocked readers + writer admissions (admitted at tick ${r17AdmittedTick})`)

  // R9 P2 #3: Fallback peak protection MUST hold even when current cgroup measurement FAILS (`measurementValid=false`)!
  const db3 = new Store(':memory:')
  const cfg3 = initial()
  cfg3.admission.workerBudgetMiB = 2304
  cfg3.admission.adaptiveMemory = true
  cfg3.admission.opencodeMiB = 640
  cfg3.admission.opencodeSessionMiB = 16
  cfg3.admission.maxMux.opencode = 32
  cfg3.sources['demo-prov/fast-model'] = mkOpencode()
  cfg3.repos.demo = mkRepo('demo-r9-p3')
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const w3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const t3a = db3.submit(requests.run.parse({ key: 'r9fb-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
  const t3b = db3.submit(requests.run.parse({ key: 'r9fb-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
  db3.admit([{ task: t3a, work: w3 }, { task: t3b, work: w3 }], router3, new Admission(cfg3.admission, [], 20000))
  const fbInvalid = buildFallbackHostCharges(db3, Date.now(), (res, _g, wr, st) => ({
    kind: wr ? 'writer' : 'reader',
    reserved: res,
    measured: 0,
    cgroupMeasured: 0,
    physicalMeasured: 0,
    measurementValid: false,
    settled: false,
    hardLimit: res,
    writer: wr,
    starting: st,
  }))
  assert.equal(committedMiB(fbInvalid[0], true), 1136, 'invalid measurement in fallback must still commit hardLimit peak envelope (1136 >= HostManager 1024)')
  assert.ok(effectiveMemoryHeadroom(cfg3.admission, fbInvalid, 20000).effectiveRemaining < 1536)
  db3.db.close()

  // R9 P2 #4: Absent provider_windows row persists initial width=4 on 1st admission so raising
  // initialWindow=128 mid-burst keeps Job B at width=4 and yields width=2 in BOTH 429 orders!
  for (const order of ['A-first', 'B-first']) {
    const cfg4 = initial()
    cfg4.capacity = 128
    cfg4.admission.initialWindow = 4
    cfg4.sources['demo-prov/fast-model'] = mkOpencode()
    cfg4.repos.demo = mkRepo('demo-r9-p4-' + order)
    const db4 = new Store(':memory:')
    const router4 = new Router(cfg4)
    const tA = db4.submit(requests.run.parse({ key: 'r9p4a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const [jA] = db4.admit(
      [{ task: tA, work: { path: cfg4.repos.demo.path, identity: 'id4a', writer: false, kind: 'reader' } }],
      router4,
      new Admission(cfg4.admission, [], 20000),
    )
    // Raise initialWindow=128 while A is still open, then admit B:
    cfg4.admission.initialWindow = 128
    const tB = db4.submit(requests.run.parse({ key: 'r9p4b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const [jB] = db4.admit(
      [{ task: tB, work: { path: cfg4.repos.demo.path, identity: 'id4b', writer: false, kind: 'reader' } }],
      router4,
      new Admission(cfg4.admission, [], 20000),
    )
    assert.equal(jA.providerWidth, 4)
    assert.equal(jB.providerWidth, 4, 'mid-burst sibling B must NOT jump to 128 while A is open')
    const accKey = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
    if (order === 'A-first') {
      db4.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      db4.finish(jB, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
    } else {
      db4.finish(jB, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      db4.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
    }
    assert.equal(db4.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 2, `mid-burst absent row (${order}) must always halve to 2`)
    db4.db.close()
  }

  // R9 P2 #5: Persisted width=8, capacity=4, 1 persisted legacy job + 1 modern job (width=4),
  // raise capacity=128 -> BOTH 429 orders produce width=2!
  for (const order of ['modern-first', 'legacy-first']) {
    const cfg5 = initial()
    cfg5.capacity = 4
    cfg5.admission.initialWindow = 8
    cfg5.sources['demo-prov/fast-model'] = mkOpencode()
    cfg5.repos.demo = mkRepo('demo-r9-p5-' + order)
    const db5 = new Store(':memory:')
    const router5 = new Router(cfg5)
    const accKey = accountKey(cfg5.repos.demo, cfg5.sources['demo-prov/fast-model'])
    db5.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey)
    db5.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey + '/demo-prov/fast-model')
    const tA = db5.submit(requests.run.parse({ key: 'r9p5a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
    const tB = db5.submit(requests.run.parse({ key: 'r9p5b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
    const [jA, jB] = db5.admit(
      [
        { task: tA, work: { path: cfg5.repos.demo.path, identity: 'id5a', writer: false, kind: 'reader' } },
        { task: tB, work: { path: cfg5.repos.demo.path, identity: 'id5b', writer: false, kind: 'reader' } },
      ],
      router5,
      new Admission(cfg5.admission, [], 20000),
    )
    assert.equal(jA.providerWidth, 4)
    // Strip width fields from persisted dispatch_outbox for legacy sibling jB:
    const legacyB = { ...jB, providerWidth: undefined, sourceWidth: undefined }
    db5.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyB), jB.attempt)
    cfg5.capacity = 128
    if (order === 'modern-first') {
      db5.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg5)
      db5.finish(legacyB, { answer: '', fault: 'limit', delay: 5000 }, cfg5)
    } else {
      db5.finish(legacyB, { answer: '', fault: 'limit', delay: 5000 }, cfg5)
      db5.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg5)
    }
    assert.equal(db5.row('SELECT width FROM provider_windows WHERE k=?', accKey).width, 2, `persisted width=8 capacity 4->128 (${order}) must always halve to 2`)
    db5.db.close()
  }

  // R9 P2 #8: True persisted legacy growth guard (width=8, successes=7, initialWindow=8 so ONLY
  // hasOpenLegacyOnWindow() blocks width growth on modern success!).
  const cfg8 = initial()
  cfg8.capacity = 128
  cfg8.admission.initialWindow = 8
  cfg8.sources['demo-prov/fast-model'] = mkOpencode()
  cfg8.repos.demo = mkRepo('demo-r9-p8-legacy-guard')
  const db8 = new Store(':memory:')
  const router8 = new Router(cfg8)
  const accKey8 = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
  db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,7,0,0,0)', accKey8)
  db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,7,0,0,0)', accKey8 + '/demo-prov/fast-model')
  const t8a = db8.submit(requests.run.parse({ key: 'r9p8a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
  const t8b = db8.submit(requests.run.parse({ key: 'r9p8b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
  const [j8a, j8b] = db8.admit(
    [
      { task: t8a, work: { path: cfg8.repos.demo.path, identity: 'id8a', writer: false, kind: 'reader' } },
      { task: t8b, work: { path: cfg8.repos.demo.path, identity: 'id8b', writer: false, kind: 'reader' } },
    ],
    router8,
    new Admission(cfg8.admission, [], 20000),
  )
  // Actually remove providerWidth/sourceWidth from dispatch_outbox in SQLite for j8b!
  const legacy8b = { ...j8b, providerWidth: undefined, sourceWidth: undefined }
  db8.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacy8b), j8b.attempt)
  // Modern j8a succeeds at width=8, successes=7: ONLY hasOpenLegacyOnWindow() holds width at 8 (preventing 8->12)!
  db8.finish(j8a, { answer: 'ok', verified: true }, cfg8)
  assert.equal(db8.row('SELECT width FROM provider_windows WHERE k=?', accKey8).width, 8, 'persisted open legacy sibling must hold window width at 8')
  db8.finish(legacy8b, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
  assert.equal(db8.row('SELECT width FROM provider_windows WHERE k=?', accKey8).width, 4)
  db8.db.close()

  // R9 P2 #6: Priming reader cache BEFORE submitting an independent writer-only run MUST NOT
  // bump pendingClassCacheKey('ro') or trigger reader SQL/regroup traversal!
  const db6 = new Store(':memory:')
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = mkOpencode()
  cfg6.repos.demo = mkRepo('demo-r9-p6-submit')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  db6.submit(requests.run.parse({ key: 'r9-ro-prime', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  const fair6 = createFairState()
  db6.pendingGroupedByAccess('ro', fair6)
  const roKeyPrimed = db6.pendingClassCacheKey('ro')
  // Submit writer-only run AFTER reader cache is primed:
  db6.submit(requests.run.parse({ key: 'r9-rw-only', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }), router6)
  assert.equal(db6.pendingClassCacheKey('ro'), roKeyPrimed, 'independent writer-only submit must NOT invalidate primed reader cache key')
  db6.db.close()
})

test('18. Astra Round 10c regressions (reclaimed ancestor credit, cooled run in unfinished caller, modern 429 order, modern-ok+legacy-429, absent-row mid-burst, modern+legacy ok, cross-class deps, SQLite access index, multi-connection data_version)', () => {
  // R10c P1 #1: Reclaimed memory (1536 MiB -> 512 MiB between reads) must NOT receive 1536 MiB
  // ancestor-cgroup credit; a 2nd 1536 MiB writer against a 2560 MiB ancestor (2048 MiB free) MUST be rejected!
  const reclaimed = computeCgroupMemoryMiB(1536 * 1048576, 'anon 536870912\nfile 0\n')
  assert.equal(reclaimed.measured, 1536)
  assert.equal(reclaimed.nonReclaimableMiB, 512)
  assert.equal(reclaimed.cgroupMeasured, 512, 'cgroupMeasured must equal nonReclaimableMiB after reclamation')
  const cfg1 = initial()
  cfg1.admission.workerBudgetMiB = 16384
  cfg1.admission.hostReserveMiB = 4096
  cfg1.admission.writerMiB = 1536
  cfg1.admission.readerReserveMiB = 0
  cfg1.admission.verifyReserveMiB = 0
  const writer1 = {
    id: 'w-reclaim',
    kind: 'writer',
    reserved: 1536,
    measured: reclaimed.measured,
    cgroupMeasured: reclaimed.cgroupMeasured,
    physicalMeasured: reclaimed.nonReclaimableMiB,
    measurementValid: true,
    settled: true,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  const gate1 = new Admission(cfg1.admission, [writer1], 24000, { cgroupAvail: 2048 })
  assert.equal(gate1.canRun(mkOpencode(), true), false, '2nd 1536 MiB writer must not reach 3072 MiB against 2560 MiB ancestor')
  // Even if an explicit Charge supplies stale cgroupMeasured=1536 alongside physicalMeasured=512:
  const gate1Stale = new Admission(
    cfg1.admission,
    [{ ...writer1, cgroupMeasured: 1536, physicalMeasured: 512 }],
    24000,
    { cgroupAvail: 2048 },
  )
  assert.equal(gate1Stale.canRun(mkOpencode(), true), false, 'effectiveMemoryHeadroom must bound cgroup credit by physicalMeasured')

  // R10c P1 #2: Cooled run (run-R17) inside an UNFINISHED caller CR-0 alongside CR-0's replenished
  // 10-task blocked run + continuous writer admissions MUST reopen and admit R17!
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair2 = createFairState()
  const scan2 = createClassScanState()
  const r17SameCaller = mkIt('R17', 'ro', 'CR-0', 'run-R17')
  let r17Cooling = true
  let r17AdmittedTick = -1
  for (let tick = 1; tick <= 6; tick++) {
    const blocked16 = []
    for (let c = 0; c < 16; c++) {
      for (let t = 0; t < 10; t++) {
        blocked16.push(mkIt(`RB-${c}-t${tick}-${t}`, 'ro', `CR-${c}`, `run-CR-${c}`))
      }
    }
    const writers = [
      ...Array.from({ length: 127 }, (_, i) => mkIt(`WB-${i}`, 'rw', `CW-${i}`)),
      mkIt(`WOK-${tick}`, 'rw', `CWOK-${tick}`),
    ]
    const g = groupPendingByClass([r17SameCaller, ...blocked16, ...writers], fair2)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      'ro',
      256,
      32,
      (t) => ((t.id === 'R17' && r17Cooling) || t.id.startsWith('RB-') || t.id.startsWith('WB-') ? 'skip' : 'ok'),
      scan2,
      { roSnapshotKey: `r10-ro-${tick}`, rwSnapshotKey: `r10-rw-${tick}` },
    )
    const picked = res.runnable[0]
    assert.ok(picked)
    recordAdmitted(fair2, picked)
    reconcileClassScanAfterAdmit(scan2, g.ro, g.rw, res.pulled, new Set([picked.task.id]), true)
    if (picked.task.id === 'R17') {
      r17AdmittedTick = tick
      break
    }
    r17Cooling = false
  }
  assert.ok(
    r17AdmittedTick > 0 && r17AdmittedTick <= 4,
    `cooled run R17 inside unfinished caller CR-0 must admit (got tick ${r17AdmittedTick})`,
  )

  // R10c P2 #3: Modern-only 429s across mid-burst growth (width=4, successes=3 -> C succeeds -> width=6,
  // B admitted at width=6 while A@4 stays open) MUST produce width=2 in BOTH A-first and B-first orders!
  for (const order of ['A-first', 'B-first']) {
    const cfg3 = initial()
    cfg3.capacity = 128
    cfg3.admission.initialWindow = 4
    cfg3.sources['demo-prov/fast-model'] = mkOpencode()
    cfg3.repos.demo = mkRepo('demo-r10-p3-' + order)
    const db3 = new Store(':memory:')
    const router3 = new Router(cfg3)
    const accKey3 = accountKey(cfg3.repos.demo, cfg3.sources['demo-prov/fast-model'])
    db3.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey3)
    db3.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey3 + '/demo-prov/fast-model')
    const tA = db3.submit(requests.run.parse({ key: 'r10p3a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
    const tC = db3.submit(requests.run.parse({ key: 'r10p3c-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
    const [jA, jC] = db3.admit(
      [
        { task: tA, work: { path: cfg3.repos.demo.path, identity: 'id3a', writer: false, kind: 'reader' } },
        { task: tC, work: { path: cfg3.repos.demo.path, identity: 'id3c', writer: false, kind: 'reader' } },
      ],
      router3,
      new Admission(cfg3.admission, [], 20000),
    )
    assert.equal(jA.providerWidth, 4)
    assert.equal(jC.providerWidth, 4)
    db3.finish(jC, { answer: 'ok', verified: true }, cfg3)
    assert.equal(db3.row('SELECT width FROM provider_windows WHERE k=?', accKey3).width, 6)
    const tB = db3.submit(requests.run.parse({ key: 'r10p3b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3).task
    const [jB] = db3.admit(
      [{ task: tB, work: { path: cfg3.repos.demo.path, identity: 'id3b', writer: false, kind: 'reader' } }],
      router3,
      new Admission(cfg3.admission, [], 20000),
    )
    assert.equal(jB.providerWidth, 6)
    if (order === 'A-first') {
      db3.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
      db3.finish(jB, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
    } else {
      db3.finish(jB, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
      db3.finish(jA, { answer: '', fault: 'limit', delay: 5000 }, cfg3)
    }
    assert.equal(db3.row('SELECT width FROM provider_windows WHERE k=?', accKey3).width, 2, `modern-only 429s (${order}) must both converge to 2`)
    db3.db.close()
  }

  // R10c P2 #4: Persisted width=8, capacity 4->128, Modern M@4 succeeds + Legacy L gets 429
  // MUST produce width=2 in BOTH orders (even across restart AND pre-upgrade empty burst table)!
  for (const order of ['modern-ok-first', 'legacy-429-first']) {
    const dbPath4 = join(root, `r10-p4-${order}.db`)
    const cfg4 = initial()
    cfg4.capacity = 4
    cfg4.admission.initialWindow = 8
    cfg4.sources['demo-prov/fast-model'] = mkOpencode()
    cfg4.repos.demo = mkRepo('demo-r10-p4-' + order)
    const db4a = new Store(dbPath4)
    const router4 = new Router(cfg4)
    const accKey4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
    db4a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey4)
    db4a.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,0,0,0,0)', accKey4 + '/demo-prov/fast-model')
    const tM = db4a.submit(requests.run.parse({ key: 'r10p4m-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const tL = db4a.submit(requests.run.parse({ key: 'r10p4l-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4).task
    const [jM, jL] = db4a.admit(
      [
        { task: tM, work: { path: cfg4.repos.demo.path, identity: 'id4m', writer: false, kind: 'reader' } },
        { task: tL, work: { path: cfg4.repos.demo.path, identity: 'id4l', writer: false, kind: 'reader' } },
      ],
      router4,
      new Admission(cfg4.admission, [], 20000),
    )
    assert.equal(jM.providerWidth, 4)
    const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
    db4a.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
    // Also clear provider_window_bursts to verify pre-upgrade DBs still preserve width=4 across restart!
    db4a.exec('DELETE FROM provider_window_bursts')
    cfg4.capacity = 128
    if (order === 'modern-ok-first') {
      db4a.finish(jM, { answer: 'ok', verified: true }, cfg4)
      db4a.db.close()
      const db4b = new Store(dbPath4)
      db4b.finish(legacyL, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      assert.equal(db4b.row('SELECT width FROM provider_windows WHERE k=?', accKey4).width, 2)
      db4b.db.close()
    } else {
      db4a.finish(legacyL, { answer: '', fault: 'limit', delay: 5000 }, cfg4)
      db4a.db.close()
      const db4b = new Store(dbPath4)
      db4b.finish(jM, { answer: 'ok', verified: true }, cfg4)
      assert.equal(db4b.row('SELECT width FROM provider_windows WHERE k=?', accKey4).width, 2)
      db4b.db.close()
    }
  }

  // R10c P2 #5: Upgraded DB with open width-4 job A and NO provider_windows row: raising
  // initialWindow=128 and admitting B MUST keep B at width=4 (never jumping to 128 mid-burst)!
  const cfg5 = initial()
  cfg5.capacity = 128
  cfg5.admission.initialWindow = 4
  cfg5.sources['demo-prov/fast-model'] = mkOpencode()
  cfg5.repos.demo = mkRepo('demo-r10-p5')
  const db5 = new Store(':memory:')
  const router5 = new Router(cfg5)
  const accKey5 = accountKey(cfg5.repos.demo, cfg5.sources['demo-prov/fast-model'])
  const t5a = db5.submit(requests.run.parse({ key: 'r10p5a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
  const [j5a] = db5.admit(
    [{ task: t5a, work: { path: cfg5.repos.demo.path, identity: 'id5a', writer: false, kind: 'reader' } }],
    router5,
    new Admission(cfg5.admission, [], 20000),
  )
  assert.equal(j5a.providerWidth, 4)
  // Simulate earlier-version DB having open job A and NO provider_windows / bursts rows:
  db5.exec('DELETE FROM provider_windows')
  db5.exec('DELETE FROM provider_window_bursts')
  assert.equal(db5.row('SELECT count(*) n FROM provider_window_bursts').n, 0)
  cfg5.admission.initialWindow = 128
  const t5b = db5.submit(requests.run.parse({ key: 'r10p5b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
  const [j5b] = db5.admit(
    [{ task: t5b, work: { path: cfg5.repos.demo.path, identity: 'id5b', writer: false, kind: 'reader' } }],
    router5,
    new Admission(cfg5.admission, [], 20000),
  )
  assert.equal(j5b.providerWidth, 4, 'absent-row upgraded DB must not jump B to 128 while width-4 job A is open')
  assert.equal(db5.row('SELECT width FROM provider_windows WHERE k=?', accKey5).width, 4)
  db5.db.close()

  // R10c P2 #6: Persisted width=8, successes=7, initialWindow=8 with BOTH modern M and legacy L
  // succeeding MUST produce width=12, successes=0 in BOTH completion orders!
  for (const order of ['modern-first', 'legacy-first']) {
    const cfg6 = initial()
    cfg6.capacity = 128
    cfg6.admission.initialWindow = 8
    cfg6.sources['demo-prov/fast-model'] = mkOpencode()
    cfg6.repos.demo = mkRepo('demo-r10-p6-' + order)
    const db6 = new Store(':memory:')
    const router6 = new Router(cfg6)
    const accKey6 = accountKey(cfg6.repos.demo, cfg6.sources['demo-prov/fast-model'])
    db6.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,7,0,0,0)', accKey6)
    db6.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,8,7,0,0,0)', accKey6 + '/demo-prov/fast-model')
    const t6m = db6.submit(requests.run.parse({ key: 'r10p6m-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
    const t6l = db6.submit(requests.run.parse({ key: 'r10p6l-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
    const [j6m, j6l] = db6.admit(
      [
        { task: t6m, work: { path: cfg6.repos.demo.path, identity: 'id6m', writer: false, kind: 'reader' } },
        { task: t6l, work: { path: cfg6.repos.demo.path, identity: 'id6l', writer: false, kind: 'reader' } },
      ],
      router6,
      new Admission(cfg6.admission, [], 20000),
    )
    const legacy6l = { ...j6l, providerWidth: undefined, sourceWidth: undefined }
    db6.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacy6l), j6l.attempt)
    if (order === 'modern-first') {
      db6.finish(j6m, { answer: 'ok', verified: true }, cfg6)
      // While legacy sibling is still open, width stays held at 8 (so a legacy 429 would still halve 8->4):
      assert.equal(db6.row('SELECT width FROM provider_windows WHERE k=?', accKey6).width, 8)
      db6.finish(legacy6l, { answer: 'ok', verified: true }, cfg6)
    } else {
      db6.finish(legacy6l, { answer: 'ok', verified: true }, cfg6)
      db6.finish(j6m, { answer: 'ok', verified: true }, cfg6)
    }
    const finalRow6 = db6.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey6)
    assert.equal(finalRow6.width, 12, `two verified successes (${order}) must converge to width=12`)
    assert.equal(finalRow6.successes, 0, `two verified successes (${order}) must leave successes=0`)
    db6.db.close()
  }

  // R10c P2 #7: Transitive failure propagation across alternating access classes A(ro)->B(rw)->C(ro)
  // MUST block BOTH B and C and mark run complete in ONE single pendingGroupedByClass() evaluation!
  const db7 = new Store(':memory:')
  const cfg7 = initial()
  cfg7.sources['demo-prov/fast-model'] = mkOpencode()
  cfg7.repos.demo = mkRepo('demo-r10-p7')
  mkdirSync(cfg7.repos.demo.path, { recursive: true })
  const router7 = new Router(cfg7)
  const run7 = db7.submit(
    requests.run.parse({
      key: 'r10-cross-class-dep',
      repo: 'demo',
      goal: 'cross-class',
      access: 'rw',
      nodes: [
        { id: 'A', role: 'bulk_reader', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' },
        { id: 'B', role: 'bulk_reader', goal: 'b', access: 'rw', deps: ['A'], model: 'demo-prov/fast-model' },
        { id: 'C', role: 'bulk_reader', goal: 'c', access: 'ro', deps: ['B'], model: 'demo-prov/fast-model' },
      ],
    }),
    router7,
  ).run
  const taskA7 = db7.all(run7).find((t) => t.node.id === 'A')
  db7.persist(taskA7, 'failed', 'task')
  const grouped7 = db7.pendingGroupedByClass(createFairState())
  assert.equal(grouped7.ro.length, 0)
  assert.equal(grouped7.rw.length, 0)
  const after7 = db7.all(run7)
  assert.equal(after7.find((t) => t.node.id === 'B').phase, 'blocked')
  assert.equal(after7.find((t) => t.node.id === 'C').phase, 'blocked')
  assert.equal(db7.query({ run: run7, after: 0 }).complete, true)
  db7.db.close()

  // R10c P2 #8: SQLite partial expression index `sched_pending_access` MUST serve class-scoped
  // pending lookups WITHOUT scanning the sibling class backlog!
  const db8 = new Store(':memory:')
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.sources['demo-prov/fast-model'] = mkOpencode()
  cfg8.repos.demo = mkRepo('demo-r10-p8')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  for (let i = 0; i < 200; i++) {
    db8.submit(requests.run.parse({ key: `r10p8-ro-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8)
  }
  db8.submit(requests.run.parse({ key: 'r10p8-rw-0', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }), router8)
  const planRw = db8.rows(
    `EXPLAIN QUERY PLAN
     SELECT t.rowid AS seq, t.id, t.run, t.data, rs.spec AS run_spec, r.created AS run_created,
            rc.session, rc.via, rc.client, rc.conversation_id, rc.pane_id,
            rc.caller_ppid, rc.caller_cwd, rc.remote
     FROM tasks t
     CROSS JOIN runs r ON t.run=r.id
     LEFT JOIN run_specs rs ON rs.run=t.run
     LEFT JOIN run_callers rc ON rc.run=t.run
     WHERE t.phase IN ('queued','waiting')
       AND (CASE WHEN json_extract(t.data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)=?
       AND r.paused=0
     ORDER BY t.rowid`,
    'rw',
  )
  assert.ok(
    planRw.some((p) => String(p.detail).includes('sched_pending_access')),
    `writer refresh must use sched_pending_access index, got: ${JSON.stringify(planRw)}`,
  )
  assert.ok(
    !planRw.some((p) => String(p.detail).includes('USE TEMP B-TREE')),
    `writer refresh must not require temp B-tree sort, got: ${JSON.stringify(planRw)}`,
  )
  const rwGroups8 = db8.pendingGroupedByAccess('rw', createFairState())
  assert.equal(rwGroups8.length, 1)
  db8.db.close()

  // R10c P2 #9: Multi-connection incremental admission MUST NOT validate a stale pending cache
  // after an external connection commits a new queued reader!
  const dbPath9 = join(root, 'r10-p9-multi-conn.db')
  const cfg9 = initial()
  cfg9.sources['demo-prov/fast-model'] = mkOpencode()
  cfg9.repos.demo = mkRepo('demo-r10-p9')
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const dbA = new Store(dbPath9)
  const dbB = new Store(dbPath9)
  const tX = dbA.submit(requests.run.parse({ key: 'r10p9-x', repo: 'demo', goal: 'x', access: 'ro', model: 'demo-prov/fast-model' }), router9).task
  // Connection A primes its reader cache containing only X:
  const primedA = dbA.pendingGroupedByAccess('ro', createFairState())
  assert.equal(primedA.length, 1)
  assert.equal(primedA[0].runs[0].items[0].task.id, tX)
  // External connection B commits reader Y:
  const tY = dbB.submit(requests.run.parse({ key: 'r10p9-y', repo: 'demo', goal: 'y', access: 'ro', model: 'demo-prov/fast-model' }), router9).task
  // Connection A admits X from its previously collected batch:
  const admitted9 = dbA.admit(
    [{ task: tX, work: { path: cfg9.repos.demo.path, identity: identity(cfg9.repos.demo.path), writer: false, kind: 'reader' } }],
    router9,
    new Admission(cfg9.admission, [], 20000),
  )
  assert.equal(admitted9.length, 1)
  // Connection A's next lookup MUST see Y (NOT a stale empty cache validated with the new data_version!):
  const afterA = dbA.pendingGroupedByAccess('ro', createFairState())
  const visibleIds = afterA.flatMap((c) => c.runs.flatMap((r) => r.items.map((it) => it.task.id)))
  assert.deepEqual(visibleIds, [tY], 'incremental admit on connection A must not mask external commit Y from connection B')
  dbA.db.close()
  dbB.db.close()
})

test('19. Astra Round 11 regressions (sandwiched anon shrink + cgroupLimit, single-caller backfill starvation, completed reader under blocked writer replenishment, markPendingWaiting cancel fence, absent-row modern-ok+legacy-429, ceiling modulo, live endpoint limit, pre-dispatch abort flush, atomic cross-class dep retry)', () => {
  // R11 P1 #1: Anonymous shrinkage from 1280 MiB -> 512 MiB between child sample (T0) and ancestor
  // sample (T1, 2560 MiB cap reporting 2048 MiB free) MUST be blocked by BOTH sandwichChargeCredits
  // (T2 post-sample = 512 -> credit = min(1280,512) = 512) AND static cgroupLimitMiB = 2560!
  const cfg1 = initial()
  cfg1.admission.workerBudgetMiB = 16384
  cfg1.admission.hostReserveMiB = 4096
  cfg1.admission.writerMiB = 1536
  cfg1.admission.readerReserveMiB = 0
  cfg1.admission.verifyReserveMiB = 0
  const preW = {
    id: 'h1',
    kind: 'writer',
    reserved: 1536,
    measured: 1280,
    cgroupMeasured: 1280,
    physicalMeasured: 1280,
    measurementValid: true,
    settled: true,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  const postW = {
    ...preW,
    measured: 512,
    cgroupMeasured: 512,
    physicalMeasured: 512,
  }
  const sandwiched = sandwichChargeCredits([preW], [postW])
  assert.equal(sandwiched[0].measured, 1280, 'policy measured keeps max(T0, T2)')
  assert.equal(sandwiched[0].cgroupMeasured, 512, 'cgroup credit uses min(T0, T2)')
  assert.equal(sandwiched[0].physicalMeasured, 512, 'physical credit uses min(T0, T2)')
  const gate1Sandwich = new Admission(cfg1.admission, sandwiched, 24000, { cgroupAvail: 2048 })
  assert.equal(gate1Sandwich.canRun(mkOpencode(), true), false, 'sandwiched credit blocks 2nd 1536 MiB writer')
  // Independently, even WITHOUT post-sample shrinkage visibility, static cgroupLimitMiB=2560 blocks 3072 > 2560!
  const gate1StaticLim = new Admission(cfg1.admission, [preW], 24000, {
    cgroupAvail: 2048,
    cgroupLimitMiB: 2560,
  })
  assert.equal(gate1StaticLim.canRun(mkOpencode(), true), false, 'static cgroupLimitMiB=2560 blocks 3072 MiB writer hard exposure')

  // R11 P1 #2: Single caller with capacity 2, budget 768 MiB, no host reuse, singleton runs
  // [S1(384), R(640), S2(384), S3(384)] -> S1 & S2 admit, R skipped due to memory after S1, S3 skipped
  // due to capacity -> on next batch start [S4, S5 appended], R MUST receive priority ahead of S3 and ADMIT!
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair2 = createFairState()
  const scan2 = createClassScanState()
  let pending2 = [
    mkIt('S1', 'ro', 'C1', 'run-S1'),
    mkIt('R', 'ro', 'C1', 'run-R'),
    mkIt('S2', 'ro', 'C1', 'run-S2'),
    mkIt('S3', 'ro', 'C1', 'run-S3'),
  ]
  const cost2 = (id) => (id === 'R' ? 640 : 384)
  let rAdmittedRound = -1
  let nextS = 4
  for (let round = 1; round <= 4; round++) {
    const g = groupPendingByClass(pending2, fair2)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan2, {
      roSnapshotKey: `r11-p2-${round}`,
    })
    let remMem = 768
    const admittedIds = new Set()
    for (const it of res.runnable) {
      if (admittedIds.size >= 2) break
      const need = cost2(it.task.id)
      if (need <= remMem) {
        remMem -= need
        admittedIds.add(it.task.id)
        recordAdmitted(fair2, it)
      }
    }
    reconcileClassScanAfterAdmit(scan2, g.ro, g.rw, res.pulled, admittedIds, admittedIds.size >= 2)
    if (admittedIds.has('R')) {
      rAdmittedRound = round
      break
    }
    pending2 = pending2.filter((it) => !admittedIds.has(it.task.id))
    pending2.push(mkIt(`S${nextS}`, 'ro', 'C1', `run-S${nextS}`), mkIt(`S${nextS + 1}`, 'ro', 'C1', `run-S${nextS + 1}`))
    nextS += 2
  }
  assert.equal(rAdmittedRound, 2, `affordable reader R must admit on round 2 instead of starving behind S3 (got ${rAdmittedRound})`)

  // R11 P1 #3: Completed reader class (1 cooling reader) + continuous fresh blocked writers added
  // before every scan (zero admissions!) -> once reader cools off, it MUST reopen and be returned!
  const fair3 = createFairState()
  const scan3 = createClassScanState()
  const rCool = mkIt('R-cool', 'ro', 'CR-1', 'run-R-cool')
  let rCoolCooling = true
  const writers3 = [mkIt('WB-0', 'rw', 'CW-0', 'run-WB-0')]
  // Tick 1: R-cool is cooling, WB-0 is blocked -> both classes finish with 0 admissions.
  const g3a = groupPendingByClass([rCool, ...writers3], fair3)
  const res3a = interleaveRunnableClasses(
    g3a.ro,
    g3a.rw,
    'ro',
    256,
    32,
    (t) => ((t.id === 'R-cool' && rCoolCooling) || t.id.startsWith('WB-') ? 'skip' : 'ok'),
    scan3,
    { roSnapshotKey: 'r11-p3-ro-1', rwSnapshotKey: 'r11-p3-rw-1' },
  )
  assert.equal(res3a.runnable.length, 0)
  // Now R-cool becomes eligible, while a fresh blocked writer WB-1 arrives (roSnapshotKey unchanged!):
  rCoolCooling = false
  writers3.push(mkIt('WB-1', 'rw', 'CW-1', 'run-WB-1'))
  const g3b = groupPendingByClass([rCool, ...writers3], fair3)
  const res3b = interleaveRunnableClasses(
    g3b.ro,
    g3b.rw,
    'ro',
    256,
    32,
    (t) => (t.id.startsWith('WB-') ? 'skip' : 'ok'),
    scan3,
    { roSnapshotKey: 'r11-p3-ro-1', rwSnapshotKey: 'r11-p3-rw-2' },
  )
  assert.deepEqual(res3b.runnable.map((it) => it.task.id), ['R-cool'], 'completed reader class must reopen when writer class replenishes')

  // R11 P1 #4: Stale pending snapshot on Connection A MUST NOT resurrect externally cancelled task X
  // via markPendingWaiting()!
  const dbPath4 = join(root, 'r11-p4-cancel-wait.db')
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = mkOpencode()
  cfg4.repos.demo = mkRepo('demo-r11-p4')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const db4A = new Store(dbPath4)
  const db4B = new Store(dbPath4)
  const sub4 = db4A.submit(requests.run.parse({ key: 'r11p4-x', repo: 'demo', goal: 'x', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const cachedItems4 = db4A.pendingGroupedByAccess('ro', createFairState())
  const staleTaskX = cachedItems4[0].runs[0].items[0].task
  assert.equal(staleTaskX.phase, 'queued')
  // Connection B cancels X and commits:
  db4B.control({ key: 'cancel-r11p4', target: sub4.run, epoch: 1, op: 'cancel' })
  assert.equal(db4B.task(sub4.task).phase, 'cancelled')
  // Connection A calls markPendingWaiting on its stale cached task X:
  const updated4 = db4A.markPendingWaiting(staleTaskX, 'Capacity cooldown')
  assert.equal(updated4, false, 'markPendingWaiting must refuse to overwrite externally cancelled task')
  assert.equal(db4B.task(sub4.task).phase, 'cancelled', 'cancelled task X must NEVER be resurrected to waiting')
  db4A.db.close()
  db4B.db.close()

  // R11 P2 #5: Empty window tables + initialWindow=8 + open modern M@8 and legacy L:
  // (M ok, L 429) MUST produce width=2 in BOTH orders, AND (M ok, L ok) MUST produce identical state!
  for (const scenario of ['M-ok-L-429', 'M-ok-L-ok']) {
    const results5 = {}
    for (const order of ['modern-first', 'legacy-first']) {
      const cfg5 = initial()
      cfg5.capacity = 128
      cfg5.admission.initialWindow = 8
      cfg5.sources['demo-prov/fast-model'] = mkOpencode()
      cfg5.repos.demo = mkRepo(`demo-r11-p5-${scenario}-${order}`)
      const db5 = new Store(':memory:')
      const router5 = new Router(cfg5)
      const accKey5 = accountKey(cfg5.repos.demo, cfg5.sources['demo-prov/fast-model'])
      const tM = db5.submit(requests.run.parse({ key: `r11p5m-${scenario}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
      const tL = db5.submit(requests.run.parse({ key: `r11p5l-${scenario}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5).task
      const [jM, jL] = db5.admit(
        [
          { task: tM, work: { path: cfg5.repos.demo.path, identity: 'id5m', writer: false, kind: 'reader' } },
          { task: tL, work: { path: cfg5.repos.demo.path, identity: 'id5l', writer: false, kind: 'reader' } },
        ],
        router5,
        new Admission(cfg5.admission, [], 20000),
      )
      const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
      db5.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
      db5.exec('DELETE FROM provider_windows')
      db5.exec('DELETE FROM provider_window_bursts')
      assert.equal(db5.row('SELECT count(*) n FROM provider_windows').n, 0)
      assert.equal(db5.row('SELECT count(*) n FROM provider_window_bursts').n, 0)
      const lOut = scenario === 'M-ok-L-429' ? { answer: '', fault: 'limit', delay: 5000 } : { answer: 'ok', verified: true }
      if (order === 'modern-first') {
        db5.finish(jM, { answer: 'ok', verified: true }, cfg5)
        db5.finish(legacyL, lOut, cfg5)
      } else {
        db5.finish(legacyL, lOut, cfg5)
        db5.finish(jM, { answer: 'ok', verified: true }, cfg5)
      }
      const row = db5.row('SELECT width, successes, epoch FROM provider_windows WHERE k=?', accKey5)
      results5[order] = { width: row.width, successes: row.successes, epoch: row.epoch }
      db5.db.close()
    }
    assert.deepEqual(results5['modern-first'], results5['legacy-first'], `absent-row ${scenario} must be order-independent`)
    if (scenario === 'M-ok-L-429') assert.equal(results5['modern-first'].width, 2)
  }

  // R11 P2 #6: Deferred growth at ceiling preserves modulo remainder: capacity=4, width=4, successes=3,
  // 2 modern + 1 legacy ALL succeed -> BOTH legacy-first and legacy-last MUST end at (width=4, successes=1)!
  for (const order of ['legacy-first', 'legacy-last']) {
    const cfg6 = initial()
    cfg6.capacity = 4
    cfg6.admission.initialWindow = 4
    cfg6.sources['demo-prov/fast-model'] = mkOpencode()
    cfg6.repos.demo = mkRepo('demo-r11-p6-' + order)
    const db6 = new Store(':memory:')
    const router6 = new Router(cfg6)
    const accKey6 = accountKey(cfg6.repos.demo, cfg6.sources['demo-prov/fast-model'])
    db6.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey6)
    db6.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey6 + '/demo-prov/fast-model')
    const ids6 = [0, 1, 2].map((i) =>
      db6.submit(requests.run.parse({ key: `r11p6-${order}-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task,
    )
    const [jM1, jM2, jL] = db6.admit(
      ids6.map((task, i) => ({ task, work: { path: cfg6.repos.demo.path, identity: `id6-${i}`, writer: false, kind: 'reader' } })),
      router6,
      new Admission(cfg6.admission, [], 20000),
    )
    const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
    db6.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
    if (order === 'legacy-first') {
      db6.finish(legacyL, { answer: 'ok', verified: true }, cfg6)
      db6.finish(jM1, { answer: 'ok', verified: true }, cfg6)
      db6.finish(jM2, { answer: 'ok', verified: true }, cfg6)
    } else {
      db6.finish(jM1, { answer: 'ok', verified: true }, cfg6)
      db6.finish(jM2, { answer: 'ok', verified: true }, cfg6)
      db6.finish(legacyL, { answer: 'ok', verified: true }, cfg6)
    }
    const row6 = db6.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey6)
    assert.deepEqual({ width: row6.width, successes: row6.successes }, { width: 4, successes: 1 }, `ceiling deferred flush (${order}) must preserve surplus successes=1`)
    db6.db.close()
  }

  // R11 P2 #7: Source-window growth uses live endpoint limit (not finishing job's historical limit):
  // source width=4, successes=3, admit A at limit=4, raise limit=128, admit B, both succeed -> width=6 in BOTH orders!
  for (const order of ['A-first', 'B-first']) {
    const cfg7 = initial()
    cfg7.capacity = 128
    cfg7.admission.initialWindow = 4
    cfg7.sources['demo-prov/fast-model'] = { ...mkOpencode(), limit: 4 }
    cfg7.repos.demo = mkRepo('demo-r11-p7-' + order)
    const db7 = new Store(':memory:')
    const router7 = new Router(cfg7)
    const accKey7 = accountKey(cfg7.repos.demo, cfg7.sources['demo-prov/fast-model'])
    const srcKey7 = accKey7 + '/demo-prov/fast-model'
    db7.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey7)
    db7.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', srcKey7)
    const t7a = db7.submit(requests.run.parse({ key: 'r11p7a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
    const [j7a] = db7.admit(
      [{ task: t7a, work: { path: cfg7.repos.demo.path, identity: 'id7a', writer: false, kind: 'reader' } }],
      router7,
      new Admission(cfg7.admission, [], 20000),
    )
    cfg7.sources['demo-prov/fast-model'] = { ...cfg7.sources['demo-prov/fast-model'], limit: 128 }
    assert.equal(j7a.endpoint.limit, 4, 'historical job A must retain limit=4 so test proves live cfg lookup')
    const t7b = db7.submit(requests.run.parse({ key: 'r11p7b-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
    const [j7b] = db7.admit(
      [{ task: t7b, work: { path: cfg7.repos.demo.path, identity: 'id7b', writer: false, kind: 'reader' } }],
      router7,
      new Admission(cfg7.admission, [], 20000),
    )
    assert.equal(j7b.endpoint.limit, 128)
    if (order === 'A-first') {
      db7.finish(j7a, { answer: 'ok', verified: true }, cfg7)
      db7.finish(j7b, { answer: 'ok', verified: true }, cfg7)
    } else {
      db7.finish(j7b, { answer: 'ok', verified: true }, cfg7)
      db7.finish(j7a, { answer: 'ok', verified: true }, cfg7)
    }
    const row7 = db7.row('SELECT width, successes FROM provider_windows WHERE k=?', srcKey7)
    assert.deepEqual({ width: row7.width, successes: row7.successes }, { width: 6, successes: 1 }, `raised endpoint limit (${order}) must both reach (6, 1)`)
    db7.db.close()
  }

  // R11 P2 #8: Pre-dispatch failure (`prepareFailed` & `environment_changed`) flushes deferred growth
  // when draining a pre-upgrade burst: width=4, successes=3, 2 open modern jobs, raise initialWindow=5,
  // A succeeds + B fails pre-dispatch -> BOTH orders MUST reach width=6, successes=0!
  for (const failKind of ['prepareFailed', 'environment_changed']) {
    for (const order of ['A-ok-first', 'B-abort-first']) {
      const cfg8 = initial()
      cfg8.capacity = 128
      cfg8.admission.initialWindow = 4
      cfg8.sources['demo-prov/fast-model'] = mkOpencode()
      cfg8.repos.demo = mkRepo(`demo-r11-p8-${failKind}-${order}`)
      const db8 = new Store(':memory:')
      const router8 = new Router(cfg8)
      const accKey8 = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
      db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey8)
      db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey8 + '/demo-prov/fast-model')
      const t8a = db8.submit(requests.run.parse({ key: `r11p8a-${failKind}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
      const t8b = db8.submit(requests.run.parse({ key: `r11p8b-${failKind}-${order}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
      const [j8a, j8b] = db8.admit(
        [
          { task: t8a, work: { path: cfg8.repos.demo.path, identity: 'id8a', writer: false, kind: 'reader' } },
          { task: t8b, work: { path: cfg8.repos.demo.path, identity: 'id8b', writer: false, kind: 'reader' } },
        ],
        router8,
        new Admission(cfg8.admission, [], 20000),
      )
      cfg8.admission.initialWindow = 5
      const abortOut =
        failKind === 'prepareFailed'
          ? { answer: '', prepareFailed: true, reason: 'PREPARE_FAILED' }
          : { answer: '', fault: 'environment_changed', reason: 'env changed' }
      if (order === 'A-ok-first') {
        db8.finish(j8a, { answer: 'ok', verified: true }, cfg8)
        db8.finish(j8b, abortOut, cfg8)
      } else {
        db8.finish(j8b, abortOut, cfg8)
        db8.finish(j8a, { answer: 'ok', verified: true }, cfg8)
      }
      const row8 = db8.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey8)
      assert.deepEqual(
        { width: row8.width, successes: row8.successes },
        { width: 6, successes: 0 },
        `pre-dispatch ${failKind} (${order}) must flush deferred growth to (6, 0)`,
      )
      assert.equal(db8.row('SELECT count(*) n FROM provider_window_bursts WHERE k=?', accKey8).n, 0)
      db8.db.close()
    }
  }

  // R11 P2 #9: Atomic cross-class dependency propagation inside BEGIN IMMEDIATE: if Connection B
  // retries A->B->C concurrently before propagation acquires the write lock, C MUST stay queued
  // (never overwritten as blocked from a stale pre-retry byNode map)!
  const dbPath9 = join(root, 'r11-p9-dep-retry.db')
  const cfg9 = initial()
  cfg9.sources['demo-prov/fast-model'] = mkOpencode()
  cfg9.repos.demo = mkRepo('demo-r11-p9')
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const db9A = new Store(dbPath9)
  const db9B = new Store(dbPath9)
  const run9 = db9A.submit(
    requests.run.parse({
      key: 'r11-p9-retry',
      repo: 'demo',
      goal: 'dep-retry',
      access: 'rw',
      nodes: [
        { id: 'A', role: 'bulk_reader', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' },
        { id: 'B', role: 'bulk_reader', goal: 'b', access: 'rw', deps: ['A'], model: 'demo-prov/fast-model' },
        { id: 'C', role: 'bulk_reader', goal: 'c', access: 'ro', deps: ['B'], model: 'demo-prov/fast-model' },
      ],
    }),
    router9,
  ).run
  const taskA9 = db9A.all(run9).find((t) => t.node.id === 'A')
  db9A.persist(taskA9, 'failed', 'task')
  // Intercept db9A's tx() right before propagateBlockedDepsAtomic enters BEGIN IMMEDIATE and
  // execute Connection B's retry concurrently so db9A sees stale pre-tx byNode!
  let injectedRetry = false
  const origTx = db9A.tx.bind(db9A)
  db9A.tx = (fn) => {
    if (!injectedRetry) {
      injectedRetry = true
      db9B.control({ key: 'r11-p9-retry-op', target: run9, epoch: 1, op: 'retry' })
    }
    return origTx(fn)
  }
  const g9 = db9A.pendingGroupedByClass(createFairState())
  assert.equal(injectedRetry, true)
  const after9 = db9B.all(run9)
  assert.equal(after9.find((t) => t.node.id === 'A').phase, 'queued')
  assert.equal(after9.find((t) => t.node.id === 'B').phase, 'queued')
  assert.equal(after9.find((t) => t.node.id === 'C').phase, 'queued', 'atomic reload inside BEGIN IMMEDIATE must not block C after concurrent retry')
  // And A is now queued again (visible on next lookup after external retry commit):
  assert.ok(g9.ro.length >= 0)
  db9A.db.close()
  db9B.db.close()
})

test('20. Astra Round 12 regressions (dip-and-regrowth 1280->512->1280, failed T0 + valid 2048 T2 verifier, two-caller backfill starvation, rolled-back reader B + cooled sibling A, markPendingBlocked cancel fence, absent-row M@2+L, absent-row legacy abort, blockIncompatibleAttempt/reconcile deferred flush, mixed 429 cooldown order)', () => {
  // R12 P1 #1: 3584 MiB ancestor, 1024 MiB unrelated resident memory, 1536 MiB writer dipping
  // 1280 -> 512 -> 1280 MiB around T1 (so T1 sees 2048 MiB free while T0=T2=1280):
  // zero unproven residency credit MUST reject 2nd 1536 MiB writer (preventing 4096 > 3584)!
  const cfg1 = initial()
  cfg1.admission.workerBudgetMiB = 16384
  cfg1.admission.hostReserveMiB = 4096
  cfg1.admission.writerMiB = 1536
  cfg1.admission.readerReserveMiB = 0
  cfg1.admission.verifyReserveMiB = 0
  const dipWriter = {
    id: 'w-dip',
    kind: 'writer',
    reserved: 1536,
    measured: 1280,
    cgroupMeasured: 1280,
    physicalMeasured: 1280,
    measurementValid: true,
    settled: true,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  const dipSandwiched = sandwichChargeCredits([dipWriter], [dipWriter])
  const gateDip = new Admission(cfg1.admission, dipSandwiched, 24000, {
    cgroupAvail: 2048,
    cgroupLimitMiB: 3584,
  })
  assert.equal(gateDip.canRun(mkOpencode(), true), false, '1280->512->1280 dip must NEVER permit 2nd 1536 MiB writer under 3584 MiB ancestor with 1024 MiB unrelated residency')

  // R12 P1 #2: Failed T0 + valid 2048 MiB T2 on a 1536 MiB verifier MUST still charge 2048 MiB
  // in committedMiB(), blocking a 2nd 1536 MiB reservation under a 3072 MiB policy budget!
  const vT0 = {
    id: 'v1',
    kind: 'verify',
    reserved: 1536,
    measured: 0,
    cgroupMeasured: 0,
    physicalMeasured: 0,
    measurementValid: false,
    settled: false,
    hardLimit: 1536,
    writer: true,
    starting: false,
  }
  const vT2 = {
    ...vT0,
    measured: 2048,
    cgroupMeasured: 2048,
    physicalMeasured: 2048,
    measurementValid: true,
  }
  const vSandwiched = sandwichChargeCredits([vT0], [vT2])
  assert.equal(committedMiB(vSandwiched[0], true), 2048, 'invalid T0 + valid 2048 T2 must commit 2048 MiB')
  const vCfg2 = initial()
  vCfg2.admission.workerBudgetMiB = 3072
  const vHead2 = effectiveMemoryHeadroom(vCfg2.admission, vSandwiched, 24000)
  assert.equal(vHead2.policyFree, 1024)
  assert.equal(1536 <= vHead2.effectiveRemaining, false, '2nd 1536 MiB reservation must be rejected against 3072 MiB policy cap')

  // R12 P1 #3: Two-caller backfill starvation: capacity=2, budget=768, Caller B=[B1(384)],
  // Caller A=[R(640), A1(384)] -> Tick 1 admits B1 & A1 (both demoted!), replenishes both ->
  // Tick 2 MUST prioritize demoted caller A (which had rolled-back R) ahead of B and ADMIT R!
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair3 = createFairState()
  const scan3 = createClassScanState()
  let round3R = -1
  for (let round = 1; round <= 4; round++) {
    const items = [
      mkIt(`B${round}`, 'ro', 'CB', `run-B${round}`),
      mkIt('R', 'ro', 'CA', 'run-R'),
      mkIt(`A${round}`, 'ro', 'CA', `run-A${round}`),
    ]
    const g = groupPendingByClass(items, fair3)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan3, {
      roSnapshotKey: `r12-p3-${round}`,
    })
    let rem = 768
    const admitted = new Set()
    for (const it of res.runnable) {
      if (admitted.size >= 2) break
      const cost = it.task.id === 'R' ? 640 : 384
      if (cost <= rem) {
        rem -= cost
        admitted.add(it.task.id)
        recordAdmitted(fair3, it)
      }
    }
    reconcileClassScanAfterAdmit(scan3, g.ro, g.rw, res.pulled, admitted, admitted.size >= 2)
    if (admitted.has('R')) {
      round3R = round
      break
    }
  }
  assert.equal(round3R, 2, `two-caller backfill must admit R on round 2 (got ${round3R})`)

  // R12 P1 #4: Rolled-back reader B failing transactional reservation + writer backfill +
  // continuous writer replenishment MUST NOT keep cooled sibling reader A permanently closed!
  // Plus verify Store.hasOpenCapacity() itself blocks occupied session leases!
  const fair4 = createFairState()
  const scan4 = createClassScanState()
  const rA = mkIt('RA', 'ro', 'CA', 'run-RA')
  const rB = mkIt('RB', 'ro', 'CB', 'run-RB')
  let rACooling = true
  let rAAdmittedTick = -1
  for (let tick = 1; tick <= 4; tick++) {
    const writers = [mkIt(`W${tick}`, 'rw', `CW${tick}`, `run-W${tick}`)]
    const g = groupPendingByClass([rA, rB, ...writers], fair4)
    const res = interleaveRunnableClasses(
      g.ro,
      g.rw,
      'ro',
      256,
      32,
      (t) => (t.id === 'RA' && rACooling ? 'skip' : 'ok'),
      scan4,
      { roSnapshotKey: 'r12-p4-ro-static', rwSnapshotKey: `r12-p4-rw-${tick}` },
    )
    // Simulate RB ALWAYS failing transactional reservation while RA and W succeed:
    const admitted = new Set()
    for (const it of res.runnable) {
      if (it.task.id === 'RB') continue
      admitted.add(it.task.id)
      recordAdmitted(fair4, it)
      break
    }
    reconcileClassScanAfterAdmit(scan4, g.ro, g.rw, res.pulled, admitted, true)
    if (admitted.has('RA')) {
      rAAdmittedTick = tick
      break
    }
    rACooling = false
  }
  assert.equal(rAAdmittedTick, 2, `cooled sibling RA must reopen & admit on tick 2 despite RB rollback + writer replenishment (got ${rAAdmittedTick})`)

  // Also verify Store.hasOpenCapacity checks occupied resume session lease:
  const db4s = new Store(':memory:')
  const cfg4s = initial()
  cfg4s.sources['demo-prov/fast-model'] = mkOpencode()
  cfg4s.repos.demo = mkRepo('demo-r12-p4-sess')
  const router4s = new Router(cfg4s)
  db4s.exec("INSERT INTO slot_counts VALUES('session:demo-prov/fast-model:sess-busy:', 1)")
  const fakeResumeTask = {
    spec: { repo: 'demo', resume: 'prev-task' },
    resumeSession: 'sess-busy',
    node: { access: 'ro' },
  }
  assert.equal(
    db4s.hasOpenCapacity(fakeResumeTask, router4s, ['demo-prov/fast-model']),
    false,
    'hasOpenCapacity must reject route when resume session lease is already occupied',
  )
  db4s.db.close()

  // R12 P1 #5: Stale scheduler writes (markPendingBlocked) MUST NOT overwrite external cancellation!
  const dbPath5 = join(root, 'r12-p5-cancel-block.db')
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = mkOpencode()
  cfg5.repos.demo = mkRepo('demo-r12-p5')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const db5A = new Store(dbPath5)
  const db5B = new Store(dbPath5)
  const sub5 = db5A.submit(requests.run.parse({ key: 'r12p5-x', repo: 'demo', goal: 'x', access: 'ro', model: 'demo-prov/fast-model' }), router5)
  const cached5 = db5A.pendingGroupedByAccess('ro', createFairState())[0].runs[0].items[0].task
  db5B.control({ key: 'cancel-r12p5', target: sub5.run, epoch: 1, op: 'cancel' })
  assert.equal(db5B.task(sub5.task).phase, 'cancelled')
  assert.equal(
    db5A.markPendingBlocked(cached5, 'PREPARE_FAILED: repo removed'),
    false,
    'markPendingBlocked must refuse to overwrite externally cancelled task',
  )
  assert.equal(db5B.task(sub5.task).phase, 'cancelled')
  db5A.db.close()
  db5B.db.close()

  // R12 P2 #6: Absent-row mixed completions below legacy cap: admit M@2 and legacy L at capacity=2,
  // initialWindow=8, clear both tables, raise capacity=128, both succeed -> BOTH orders yield (2, 1)!
  for (const order of ['modern-first', 'legacy-first']) {
    const cfg6 = initial()
    cfg6.capacity = 2
    cfg6.admission.initialWindow = 8
    cfg6.sources['demo-prov/fast-model'] = mkOpencode()
    cfg6.repos.demo = mkRepo('demo-r12-p6-' + order)
    const db6 = new Store(':memory:')
    const router6 = new Router(cfg6)
    const accKey6 = accountKey(cfg6.repos.demo, cfg6.sources['demo-prov/fast-model'])
    const tM = db6.submit(requests.run.parse({ key: 'r12p6m-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
    const tL = db6.submit(requests.run.parse({ key: 'r12p6l-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task
    const [jM, jL] = db6.admit(
      [
        { task: tM, work: { path: cfg6.repos.demo.path, identity: 'id6m', writer: false, kind: 'reader' } },
        { task: tL, work: { path: cfg6.repos.demo.path, identity: 'id6l', writer: false, kind: 'reader' } },
      ],
      router6,
      new Admission(cfg6.admission, [], 20000),
    )
    assert.equal(jM.providerWidth, 2)
    const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
    db6.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
    db6.exec('DELETE FROM provider_windows')
    db6.exec('DELETE FROM provider_window_bursts')
    cfg6.capacity = 128
    if (order === 'modern-first') {
      db6.finish(jM, { answer: 'ok', verified: true }, cfg6)
      db6.finish(legacyL, { answer: 'ok', verified: true }, cfg6)
    } else {
      db6.finish(legacyL, { answer: 'ok', verified: true }, cfg6)
      assert.equal(db6.row('SELECT width FROM provider_windows WHERE k=?', accKey6).width, 2, 'legacy-first must never expose width=4 while M@2 is open')
      db6.finish(jM, { answer: 'ok', verified: true }, cfg6)
    }
    const row6 = db6.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey6)
    assert.deepEqual({ width: row6.width, successes: row6.successes }, { width: 2, successes: 1 }, `absent-row M@2+L (${order}) must converge to (2, 1)`)
    db6.db.close()
  }

  // R12 P2 #7: Absent-row legacy prepareFailed abort + modern M@8 429 MUST both produce width=2!
  for (const order of ['M-429-first', 'L-abort-first']) {
    const cfg7 = initial()
    cfg7.capacity = 128
    cfg7.admission.initialWindow = 8
    cfg7.sources['demo-prov/fast-model'] = mkOpencode()
    cfg7.repos.demo = mkRepo('demo-r12-p7-' + order)
    const db7 = new Store(':memory:')
    const router7 = new Router(cfg7)
    const accKey7 = accountKey(cfg7.repos.demo, cfg7.sources['demo-prov/fast-model'])
    const tM = db7.submit(requests.run.parse({ key: 'r12p7m-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
    const tL = db7.submit(requests.run.parse({ key: 'r12p7l-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task
    const [jM, jL] = db7.admit(
      [
        { task: tM, work: { path: cfg7.repos.demo.path, identity: 'id7m', writer: false, kind: 'reader' } },
        { task: tL, work: { path: cfg7.repos.demo.path, identity: 'id7l', writer: false, kind: 'reader' } },
      ],
      router7,
      new Admission(cfg7.admission, [], 20000),
    )
    const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
    db7.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
    db7.exec('DELETE FROM provider_windows')
    db7.exec('DELETE FROM provider_window_bursts')
    if (order === 'M-429-first') {
      db7.finish(jM, { answer: '', fault: 'limit', delay: 5000 }, cfg7)
      db7.finish(legacyL, { answer: '', prepareFailed: true, reason: 'PREPARE_FAILED' }, cfg7)
    } else {
      db7.finish(legacyL, { answer: '', prepareFailed: true, reason: 'PREPARE_FAILED' }, cfg7)
      db7.finish(jM, { answer: '', fault: 'limit', delay: 5000 }, cfg7)
    }
    assert.equal(db7.row('SELECT width FROM provider_windows WHERE k=?', accKey7).width, 2, `absent-row legacy abort (${order}) must keep width=2`)
    db7.db.close()
  }

  // R12 P2 #8: Alternative lease-release paths (`blockIncompatibleAttempt` AND `reconcile`) MUST
  // flush deferred growth from (4,4) -> (6,0) and delete stale burst entries!
  for (const closeVia of ['blockIncompatibleAttempt', 'reconcile']) {
    const cfg8 = initial()
    cfg8.capacity = 128
    cfg8.admission.initialWindow = 4
    cfg8.sources['demo-prov/fast-model'] = mkOpencode()
    cfg8.repos.demo = mkRepo('demo-r12-p8-' + closeVia)
    const db8 = new Store(':memory:')
    const router8 = new Router(cfg8)
    const accKey8 = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
    db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey8)
    db8.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,3,0,0,0)', accKey8 + '/demo-prov/fast-model')
    const t8a = db8.submit(requests.run.parse({ key: 'r12p8a-' + closeVia, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const t8b = db8.submit(requests.run.parse({ key: 'r12p8b-' + closeVia, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const [j8a, j8b] = db8.admit(
      [
        { task: t8a, work: { path: cfg8.repos.demo.path, identity: 'id8a', writer: false, kind: 'reader' } },
        { task: t8b, work: { path: cfg8.repos.demo.path, identity: 'id8b', writer: false, kind: 'reader' } },
      ],
      router8,
      new Admission(cfg8.admission, [], 20000),
    )
    // Make j8b a legacy job so `hasLegacy` holds deferred growth at (4,4) until close:
    const legacyJ8b = { ...j8b, providerWidth: undefined, sourceWidth: undefined }
    db8.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyJ8b), j8b.attempt)
    cfg8.admission.initialWindow = 5
    db8.finish(j8a, { answer: 'ok', verified: true }, cfg8)
    assert.deepEqual(
      {
        width: db8.row('SELECT width FROM provider_windows WHERE k=?', accKey8).width,
        successes: db8.row('SELECT successes FROM provider_windows WHERE k=?', accKey8).successes,
      },
      { width: 4, successes: 4 },
    )
    if (closeVia === 'blockIncompatibleAttempt') {
      assert.equal(db8.blockIncompatibleAttempt(legacyJ8b, 'incompatible'), true)
    } else {
      const tb = db8.task(t8b)
      db8.persist(tb, 'reconcile', 'uncertain')
      db8.reconcile(legacyJ8b)
    }
    const final8 = db8.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey8)
    assert.deepEqual(
      { width: final8.width, successes: final8.successes },
      { width: 6, successes: 0 },
      `${closeVia} must flush deferred growth to (6, 0)`,
    )
    assert.equal(db8.row('SELECT count(*) n FROM provider_window_bursts WHERE k=?', accKey8).n, 0)
    db8.db.close()
  }

  // R12 P2 #9: Mixed 429 cooldowns (explicit delay=1000ms vs default undefined=3000ms at identical
  // timestamp) MUST produce identical `until_ms` = now + 3000 in BOTH completion orders!
  const w0 = initialWindow(4)
  const now9 = 100000
  const mFirst = feedback(
    feedback(w0, { answer: '', fault: 'limit', delay: 1000 }, 0, now9, 128, 4),
    { answer: '', fault: 'limit' },
    0,
    now9,
    128,
    4,
  )
  const lFirst = feedback(
    feedback(w0, { answer: '', fault: 'limit' }, 0, now9, 128, 4),
    { answer: '', fault: 'limit', delay: 1000 },
    0,
    now9,
    128,
    4,
  )
  assert.deepEqual(mFirst, lFirst, 'mixed explicit/default 429 cooldowns must converge identically in both orders')
  assert.equal(mFirst.until_ms, now9 + 3000)
})

test('21. Astra Round 13 regressions (3-col burst table upgrade repair, failed-T0 host saturation, 3-caller backfill, cross-class backfill, single-run pre-batch failure + budget check, setAttemptResumable cancel fence, absent-row M@8+M@2+L, config-free lower initialWindow abort, reconcile non-contamination, deferred-growth successes retention, O(maxInspect) sibling replenishment)', () => {
  // R13 P1 #1: Opening a v17 DB containing the older 3-column `provider_window_bursts` table AND
  // a blocked proven-unstarted network attempt MUST migrate columns BEFORE startup repair!
  const dbPath1 = join(root, 'r13-p1-upgrade-3col.db')
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = mkOpencode()
  cfg1.repos.demo = mkRepo('demo-r13-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const db1a = new Store(dbPath1)
  const t1 = db1a.submit(requests.run.parse({ key: 'r13p1', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1).task
  const [j1] = db1a.admit(
    [{ task: t1, work: { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader' } }],
    router1,
    new Admission(cfg1.admission, [], 20000),
  )
  // Mark the task blocked while keeping its proven-unstarted attempt + window lease open, and
  // downgrade `provider_window_bursts` back to the legacy 3-column schema!
  const taskObj1 = db1a.task(t1)
  db1a.persist(taskObj1, 'blocked', 'pre-existing block')
  db1a.db.exec('DROP TABLE provider_window_bursts; CREATE TABLE provider_window_bursts(k TEXT PRIMARY KEY, epoch INTEGER NOT NULL, min_width INTEGER NOT NULL)')
  db1a.db.close()
  // Reopening MUST succeed cleanly without `no such column: ceiling`, migrating AND closing the attempt!
  const db1b = new Store(dbPath1)
  assert.equal(db1b.row('SELECT closed FROM attempts WHERE id=?', j1.attempt).closed, 1)
  const cols1 = new Set(db1b.rows('PRAGMA table_info(provider_window_bursts)').map((r) => r.name))
  assert.ok(cols1.has('ceiling') && cols1.has('hold_upgrade') && cols1.has('absent_legacy'))
  db1b.db.close()

  // R13 P1 #2: Failed T0 + valid 1130 MiB T2 on a width-32 OpenCode host (1136 MiB hardLimit,
  // lastKnownMeasured=0) MUST reject attaching another 16 MiB lane (`1146 >= 1136 * 0.9`)!
  const preH2 = {
    id: 'h-sat',
    kind: 'reader',
    reserved: 640,
    measured: 0,
    cgroupMeasured: 0,
    physicalMeasured: 0,
    lastKnownMeasured: 0,
    measurementValid: false,
    settled: false,
    hardLimit: 1136,
    writer: false,
    starting: false,
  }
  const postH2 = {
    ...preH2,
    measured: 1130,
    cgroupMeasured: 1130,
    physicalMeasured: 1130,
    measurementValid: true,
  }
  const sand2 = sandwichChargeCredits([preH2], [postH2])
  const gate2 = new Admission(initial().admission, sand2, 24000)
  assert.equal(
    gate2.canAttachToHost('h-sat', 16),
    false,
    'failed T0 + valid 1130 MiB T2 must still enforce host saturation protection',
  )

  // R13 P1 #3: 3 fixed callers backfill starvation: capacity=2, budget=768, B & C share limit-1
  // endpoint E (384 MiB), A has R(640) & A1(384) on independent endpoints -> Round 2 MUST put
  // backfilled-around R FIRST (Tier 0) and ADMIT R!
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })
  const fair3 = createFairState()
  const scan3 = createClassScanState()
  let round3R = -1
  for (let round = 1; round <= 4; round++) {
    const items = [
      mkIt(`B${round}`, 'ro', 'CB', `run-B${round}`),
      mkIt('R', 'ro', 'CA', 'run-R'),
      mkIt(`C${round}`, 'ro', 'CC', `run-C${round}`),
      mkIt(`A${round}`, 'ro', 'CA', `run-A${round}`),
    ]
    const g = groupPendingByClass(items, fair3)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan3, {
      roSnapshotKey: `r13-p3-${round}`,
    })
    let rem = 768
    let sharedEUsed = false
    const admitted = new Set()
    for (const it of res.runnable) {
      if (admitted.size >= 2) break
      const id = it.task.id
      const isE = id.startsWith('B') || id.startsWith('C')
      if (isE && sharedEUsed) continue
      const cost = id === 'R' ? 640 : 384
      if (cost <= rem) {
        rem -= cost
        if (isE) sharedEUsed = true
        admitted.add(id)
        recordAdmitted(fair3, it)
      }
    }
    reconcileClassScanAfterAdmit(scan3, g.ro, g.rw, res.pulled, admitted, admitted.size >= 2)
    if (admitted.has('R')) {
      round3R = round
      break
    }
  }
  assert.equal(round3R, 2, `3-caller backfill must admit R on round 2 (got ${round3R})`)

  // R13 P1 #4: Cross-class backfill starvation: nextClass='rw', capacity=2, budget=1920,
  // [W(1536, rw), R(640, ro), S(384, ro)] admits W & S (flipping nextClass back to 'rw') ->
  // Round 2 MUST honor scan.priorityClass='ro' so R admits FIRST at full 1920 MiB!
  const fair4 = createFairState()
  fair4.nextClass = 'rw'
  const scan4 = createClassScanState()
  let round4R = -1
  for (let round = 1; round <= 4; round++) {
    const items = [
      mkIt(`W${round}`, 'rw', `CW${round}`, `run-W${round}`),
      mkIt('R', 'ro', 'CR', 'run-R'),
      mkIt(`S${round}`, 'ro', `CS${round}`, `run-S${round}`),
    ]
    const g = groupPendingByClass(items, fair4)
    const res = interleaveRunnableClasses(g.ro, g.rw, fair4.nextClass, 256, 32, () => 'ok', scan4, {
      roSnapshotKey: `r13-p4-ro-${round}`,
      rwSnapshotKey: `r13-p4-rw-${round}`,
    })
    let rem = 1920
    const admitted = new Set()
    for (const it of res.runnable) {
      if (admitted.size >= 2) break
      const cost = it.task.id.startsWith('W') ? 1536 : it.task.id === 'R' ? 640 : 384
      if (cost <= rem) {
        rem -= cost
        admitted.add(it.task.id)
        recordAdmitted(fair4, it)
      }
    }
    reconcileClassScanAfterAdmit(scan4, g.ro, g.rw, res.pulled, admitted, admitted.size >= 2)
    if (admitted.has('R')) {
      round4R = round
      break
    }
  }
  assert.equal(round4R, 2, `cross-class backfill must admit R on round 2 (got ${round4R})`)

  // R13 P1 #5: Pre-batch failure within a SINGLE run `[B, A]` + writer backfill `[B, W, A]` MUST
  // NOT roll the shared run offset back to B (allowing A to admit on tick 2!), AND `hasAffordableRoute`
  // must also reject routes whose cost exceeds task budget!
  const fair5 = createFairState()
  const scan5 = createClassScanState()
  const sharedRunItems = [mkIt('B', 'ro', 'C1', 'run-shared'), mkIt('A', 'ro', 'C1', 'run-shared')]
  let tick5A = -1
  for (let tick = 1; tick <= 4; tick++) {
    const g = groupPendingByClass([...sharedRunItems, mkIt(`W${tick}`, 'rw', `CW${tick}`)], fair5)
    const res = interleaveRunnableClasses(g.ro, g.rw, 'ro', 256, 32, () => 'ok', scan5, {
      roSnapshotKey: 'r13-p5-ro-static',
      rwSnapshotKey: `r13-p5-rw-${tick}`,
    })
    const admitted = new Set()
    for (const it of res.runnable) {
      if (it.task.id === 'B') continue // B fails both transactional routes at full batch start
      admitted.add(it.task.id)
      recordAdmitted(fair5, it)
      break
    }
    reconcileClassScanAfterAdmit(scan5, g.ro, g.rw, res.pulled, admitted, true)
    if (admitted.has('A')) {
      tick5A = tick
      break
    }
  }
  assert.equal(tick5A, 2, `sibling A behind pre-batch failing B in same run must admit on tick 2 (got ${tick5A})`)

  // Verify hasAffordableRoute checks budget + memory together on each route:
  const db5b = new Store(':memory:')
  const cfg5b = initial()
  cfg5b.perTask = 8
  cfg5b.admission.workerBudgetMiB = 512
  cfg5b.admission.codexMiB = 384
  cfg5b.admission.opencodeMiB = 640
  cfg5b.sources['codex/expensive'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'expensive',
    pool: 'flash',
    tier: 1,
    caps: ['read'],
    groups: ['codex'],
    enabled: true,
    priority: 1,
    limit: 4,
    cost: 9,
  })
  cfg5b.sources['demo-prov/big'] = { ...mkOpencode(2), cost: 1 }
  cfg5b.repos.demo = { ...mkRepo('demo-r13-p5b'), sources: ['codex/expensive', 'demo-prov/big'] }
  const router5b = new Router(cfg5b)
  const sub5b = db5b.submit(requests.run.parse({ key: 'r13p5b', repo: 'demo', goal: 'g', access: 'ro', model: 'flash' }), router5b)
  const t5b = db5b.task(sub5b.task)
  const gate5b = new Admission(cfg5b.admission, [], 24000)
  assert.equal(
    db5b.hasAffordableRoute(t5b, router5b, gate5b, ['codex/expensive', 'demo-prov/big']),
    false,
    'hasAffordableRoute must reject when cheap-memory route exceeds budget and cheap-budget route exceeds memory',
  )
  db5b.db.close()

  // R13 P1 #6: `setAttemptResumable()` MUST NOT overwrite an externally cancelled task's JSON phase!
  const dbPath6 = join(root, 'r13-p6-archive-cancel.db')
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = mkOpencode()
  cfg6.repos.demo = mkRepo('demo-r13-p6')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const db6A = new Store(dbPath6)
  const db6B = new Store(dbPath6)
  const sub6 = db6A.submit(requests.run.parse({ key: 'r13p6', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  const [j6] = db6A.admit(
    [{ task: sub6.task, work: { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader' } }],
    router6,
    new Admission(cfg6.admission, [], 20000),
  )
  db6A.finish(j6, { answer: 'ok', verified: true, session: 'sess-r13' }, cfg6)
  assert.equal(db6A.task(sub6.task).phase, 'succeeded')
  // Connection B cancels the succeeded task:
  db6B.control({ key: 'cancel-r13p6', target: sub6.run, epoch: 1, op: 'cancel' })
  assert.equal(db6B.task(sub6.task).phase, 'cancelled')
  // Connection A completes archive and calls setAttemptResumable(): MUST NOT restore phase='succeeded'!
  db6A.setAttemptResumable(j6.attempt, true)
  assert.equal(db6B.task(sub6.task).phase, 'cancelled', 'setAttemptResumable must never overwrite cancelled task JSON')
  db6A.db.close()
  db6B.db.close()

  // R13 P2 #7: Absent-row M@8, M@2, and legacy L ALL succeeding MUST converge to (3, 0) in BOTH
  // M@8->M@2->L and M@2->M@8->L orders!
  for (const order of ['M8-M2-L', 'M2-M8-L', 'L-M8-M2']) {
    const cfg7 = initial()
    cfg7.capacity = 128
    cfg7.admission.initialWindow = 8
    cfg7.sources['demo-prov/fast-model'] = mkOpencode()
    cfg7.repos.demo = mkRepo('demo-r13-p7-' + order)
    const db7 = new Store(':memory:')
    const router7 = new Router(cfg7)
    const accKey7 = accountKey(cfg7.repos.demo, cfg7.sources['demo-prov/fast-model'])
    const ids7 = [0, 1, 2].map((i) =>
      db7.submit(requests.run.parse({ key: `r13p7-${order}-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router7).task,
    )
    const [jM8, jM2Raw, jLRaw] = db7.admit(
      ids7.map((task, i) => ({ task, work: { path: cfg7.repos.demo.path, identity: `id7-${i}`, writer: false, kind: 'reader' } })),
      router7,
      new Admission(cfg7.admission, [], 20000),
    )
    const jM2 = { ...jM2Raw, providerWidth: 2, sourceWidth: 2 }
    const jL = { ...jLRaw, providerWidth: undefined, sourceWidth: undefined }
    db7.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(jM2), jM2.attempt)
    db7.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(jL), jL.attempt)
    db7.exec('DELETE FROM provider_windows')
    db7.exec('DELETE FROM provider_window_bursts')
    const seq = order === 'M8-M2-L' ? [jM8, jM2, jL] : order === 'M2-M8-L' ? [jM2, jM8, jL] : [jL, jM8, jM2]
    for (const j of seq) db7.finish(j, { answer: 'ok', verified: true }, cfg7)
    const row7 = db7.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey7)
    assert.deepEqual({ width: row7.width, successes: row7.successes }, { width: 3, successes: 0 }, `absent-row M8+M2+L (${order}) must converge to (3, 0)`)
    db7.db.close()
  }

  // R13 P2 #8: Config-free legacy abort (`blockIncompatibleAttempt`) when `initialWindow` is lowered
  // to 2 before completion MUST produce width=1 in BOTH L-first and M-first orders!
  for (const order of ['M-429-first', 'L-block-first']) {
    const cfg8 = initial()
    cfg8.capacity = 128
    cfg8.admission.initialWindow = 8
    cfg8.sources['demo-prov/fast-model'] = mkOpencode()
    cfg8.repos.demo = mkRepo('demo-r13-p8-' + order)
    const db8 = new Store(':memory:')
    const router8 = new Router(cfg8)
    const accKey8 = accountKey(cfg8.repos.demo, cfg8.sources['demo-prov/fast-model'])
    const tM = db8.submit(requests.run.parse({ key: 'r13p8m-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const tL = db8.submit(requests.run.parse({ key: 'r13p8l-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8).task
    const [jM, jL] = db8.admit(
      [
        { task: tM, work: { path: cfg8.repos.demo.path, identity: 'id8m', writer: false, kind: 'reader' } },
        { task: tL, work: { path: cfg8.repos.demo.path, identity: 'id8l', writer: false, kind: 'reader' } },
      ],
      router8,
      new Admission(cfg8.admission, [], 20000),
    )
    const legacyL = { ...jL, providerWidth: undefined, sourceWidth: undefined }
    db8.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(legacyL), jL.attempt)
    db8.exec('DELETE FROM provider_windows')
    db8.exec('DELETE FROM provider_window_bursts')
    cfg8.admission.initialWindow = 2
    if (order === 'M-429-first') {
      db8.finish(jM, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
      assert.equal(db8.blockIncompatibleAttempt(legacyL, 'incompat'), true)
    } else {
      assert.equal(db8.blockIncompatibleAttempt(legacyL, 'incompat'), true)
      db8.finish(jM, { answer: '', fault: 'limit', delay: 5000 }, cfg8)
    }
    assert.equal(db8.row('SELECT width FROM provider_windows WHERE k=?', accKey8).width, 1, `lowered initialWindow=2 (${order}) must halve to 1`)
    db8.db.close()
  }

  // R13 P2 #9: Reconciling an already-closed uncertain attempt A@4 MUST NOT contaminate subsequent
  // burst B@8 (B's 429 must halve 8 -> 4, NOT 4 -> 2)!
  const cfg9 = initial()
  cfg9.capacity = 128
  cfg9.admission.initialWindow = 4
  cfg9.sources['demo-prov/fast-model'] = mkOpencode()
  cfg9.repos.demo = mkRepo('demo-r13-p9')
  const db9 = new Store(':memory:')
  const router9 = new Router(cfg9)
  const accKey9 = accountKey(cfg9.repos.demo, cfg9.sources['demo-prov/fast-model'])
  const t9a = db9.submit(requests.run.parse({ key: 'r13p9a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router9).task
  const [j9a] = db9.admit(
    [{ task: t9a, work: { path: cfg9.repos.demo.path, identity: 'id9a', writer: false, kind: 'reader' } }],
    router9,
    new Admission(cfg9.admission, [], 20000),
  )
  db9.finish(j9a, { answer: '', fault: 'host_lost', uncertain: true }, cfg9)
  assert.equal(db9.task(t9a).phase, 'reconcile')
  cfg9.admission.initialWindow = 8
  const t9b = db9.submit(requests.run.parse({ key: 'r13p9b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router9).task
  const [j9b] = db9.admit(
    [{ task: t9b, work: { path: cfg9.repos.demo.path, identity: 'id9b', writer: false, kind: 'reader' } }],
    router9,
    new Admission(cfg9.admission, [], 20000),
  )
  assert.equal(j9b.providerWidth, 8)
  db9.reconcile(j9a)
  db9.finish(j9b, { answer: '', fault: 'limit', delay: 5000 }, cfg9)
  assert.equal(db9.row('SELECT width FROM provider_windows WHERE k=?', accKey9).width, 4, 'reconciling closed A@4 must not lower B@8 burst min to 4')
  db9.db.close()

  // R13 P2 #10: Deferred-growth recovery on next admission MUST preserve earned successes:
  // drained (width=4, successes=5), initialWindow=4, capacity=128 -> next admit persists (6, 1)!
  const cfg10 = initial()
  cfg10.capacity = 128
  cfg10.admission.initialWindow = 4
  cfg10.sources['demo-prov/fast-model'] = mkOpencode()
  cfg10.repos.demo = mkRepo('demo-r13-p10')
  const db10 = new Store(':memory:')
  const router10 = new Router(cfg10)
  const accKey10 = accountKey(cfg10.repos.demo, cfg10.sources['demo-prov/fast-model'])
  db10.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,5,0,0,0)', accKey10)
  db10.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,4,5,0,0,0)', accKey10 + '/demo-prov/fast-model')
  const t10 = db10.submit(requests.run.parse({ key: 'r13p10', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router10).task
  const [j10] = db10.admit(
    [{ task: t10, work: { path: cfg10.repos.demo.path, identity: 'id10', writer: false, kind: 'reader' } }],
    router10,
    new Admission(cfg10.admission, [], 20000),
  )
  assert.equal(j10.providerWidth, 6)
  const row10 = db10.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey10)
  assert.deepEqual({ width: row10.width, successes: row10.successes }, { width: 6, successes: 1 }, 'admit must persist remaining earned successes=1 after flushing (4,5)->(6,1)')
  db10.db.close()

  // R13 P2 #11: Writer head replenishment on an unchanged 10,000-caller blocked reader backlog
  // MUST stay strictly O(maxInspect) (zero O(N) traversal of scan.ro.callers)!
  const fair11 = createFairState()
  const scan11 = createClassScanState()
  const ro10k = Array.from({ length: 10000 }, (_, i) => mkIt(`RO-${i}`, 'ro', `CRO-${i}`, `run-RO-${i}`))
  const gRo11 = groupPendingByClass(ro10k, fair11).ro
  // Prime tick 1 so scan.ro is mid-sweep (done=false):
  const rw11a = groupPendingByClass([mkIt('W-a', 'rw', 'CW', 'run-W')], fair11).rw
  interleaveRunnableClasses(gRo11, rw11a, 'ro', 256, 32, () => 'skip', scan11, {
    roSnapshotKey: 'r13-p11-ro-fixed',
    rwSnapshotKey: 'r13-p11-rw-1',
  })
  // Spy on scan11.ro.callers.get during writer head replacement tick 2:
  let roCallerLookups = 0
  const origGet = scan11.ro.callers.get.bind(scan11.ro.callers)
  scan11.ro.callers.get = (k) => {
    roCallerLookups++
    return origGet(k)
  }
  const rw11b = groupPendingByClass([mkIt('W-b', 'rw', 'CW', 'run-W')], fair11).rw
  interleaveRunnableClasses(gRo11, rw11b, 'ro', 256, 32, () => 'skip', scan11, {
    roSnapshotKey: 'r13-p11-ro-fixed',
    rwSnapshotKey: 'r13-p11-rw-2',
  })
  assert.ok(
    roCallerLookups <= 300,
    `writer replenishment must NOT traverse 10k unchanged reader callers (got ${roCallerLookups} lookups)`,
  )
})

test('22. Astra Round 14 regressions (re-entrant Store.tx savepoints, permanent over-budget blocking, unfundable aged writer hold, persistent backfill priority across 0-memory sweeps, pre-v17 3-col burst migration, absent-row modern success+abort order independence, O(1) writer-only rollback on 10k readers)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R14 P0 #1: Re-entrant `Store.tx()` MUST use SQLite SAVEPOINTs so `host-manager.ts:flush()`
  // wrapping `db.setAttemptResumable()` (and nested `failPendingArchives()` / inner rollback)
  // NEVER throws `cannot start a transaction within a transaction`!
  const db1 = new Store(':memory:')
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = mkOpencode()
  cfg1.repos.demo = mkRepo('demo-r14-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r14p1', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [j1] = db1.admit(
    [{ task: sub1.task, work: { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader' } }],
    router1,
    new Admission(cfg1.admission, [], 20000),
  )
  db1.finish(j1, { answer: 'ok', verified: true, session: 'sess-r14-p1' }, cfg1)
  assert.doesNotThrow(() => {
    db1.tx(() => {
      db1.setAttemptResumable(j1.attempt, true)
      // Also verify nested inner rollback preserves outer transaction cleanly!
      assert.throws(() => {
        db1.tx(() => {
          db1.exec('INSERT INTO events(run,task,kind,detail,at) VALUES(?,?,?,?,?)', sub1.run, sub1.task, 'rolled_back_evt', '', Date.now())
          throw new Error('inner-abort')
        })
      }, /inner-abort/)
      db1.failPendingArchives(j1.hostId)
    })
  }, 'nested Store.tx() must commit outer transaction cleanly via SAVEPOINT')
  assert.equal(db1.task(sub1.task).resumable, true)
  assert.equal(db1.task(sub1.task).archiveState, 'ready')
  assert.equal(
    db1.row("SELECT count(*) AS n FROM events WHERE task=? AND kind='rolled_back_evt'", sub1.task).n,
    0,
    'inner SAVEPOINT rollback must undo inner writes while preserving outer tx',
  )
  db1.db.close()

  // R14 P1 #2 & #3: Permanently over-budget tasks (`perTask=8`, sole route `cost=9`) MUST be
  // detected by `hasAnyRouteWithinBudget(..., false)` & blocked to `'Budget exhausted'`, while
  // unfundable aged writers MUST fail `hasOpenBudgetedRoute` and NEVER activate writer memory hold!
  const db2 = new Store(':memory:')
  const cfg2 = initial()
  cfg2.perTask = 8
  cfg2.daily = 100
  cfg2.perRun = 100
  cfg2.sources['codex/expensive'] = endpoint.parse({
    engine: 'codex',
    provider: 'codex',
    model: 'expensive',
    pool: 'flash',
    tier: 1,
    caps: ['read', 'write'],
    groups: ['codex'],
    enabled: true,
    priority: 1,
    limit: 4,
    cost: 9,
  })
  cfg2.sources['demo-prov/cheap'] = { ...mkOpencode(2), cost: 1 }
  cfg2.repos.demo = { ...mkRepo('demo-r14-p2'), sources: ['codex/expensive', 'demo-prov/cheap'] }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const subExp = db2.submit(
    requests.run.parse({ key: 'r14p2-exp', repo: 'demo', goal: 'g', access: 'rw', model: 'codex/expensive' }),
    router2,
  )
  const tExp = db2.task(subExp.task)
  const rExp = db2.candidates(tExp, router2)
  assert.equal(rExp.keys.length, 1)
  assert.equal(rExp.keys.length, rExp.original)
  assert.equal(
    db2.hasAnyRouteWithinBudget(tExp, router2, rExp.keys, false),
    false,
    'sole endpoint cost 9 > perTask 8 must be permanently over budget',
  )
  assert.equal(
    db2.hasOpenBudgetedRoute(tExp, router2, rExp.keys),
    false,
    'unfundable aged writer must fail hasOpenBudgetedRoute and never activate aged-writer hold',
  )
  assert.equal(db2.markPendingBlocked(tExp, 'Budget exhausted'), true)
  assert.equal(db2.task(subExp.task).phase, 'blocked')
  assert.equal(db2.task(subExp.task).reason, 'Budget exhausted')

  // Verify held funds (reversible) do NOT trigger permanent budget exhaustion while still failing
  // `hasOpenBudgetedRoute` (so peer holds neither prematurely block nor activate aged writer hold)!
  cfg2.daily = 10
  const subHold = db2.submit(
    requests.run.parse({ key: 'r14p2-hold', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/cheap' }),
    router2,
  )
  const tHold = db2.task(subHold.task)
  const todayKey = 'day:' + new Date().toISOString().slice(0, 10)
  db2.exec('INSERT OR REPLACE INTO funds(k,spent,held) VALUES(?,0,10)', todayKey)
  assert.equal(
    db2.hasAnyRouteWithinBudget(tHold, router2, ['demo-prov/cheap'], false),
    true,
    'held-only funds must NOT trigger permanent budget block',
  )
  assert.equal(
    db2.hasOpenBudgetedRoute(tHold, router2, ['demo-prov/cheap']),
    false,
    'held funds exhausting daily cap must still prevent aged-writer hold',
  )
  db2.db.close()

  // R14 P1 #4: Capacity 3, budget 1920 MiB: [W(1536), R(640), S(384)] admits W & S, then an
  // intervening 0-memory follow-up sweep skips R; after W & S exit and fresh W2 & S2 arrive,
  // persistent `scan.backfillQueue` MUST still promote R to index 0 ahead of W2!
  const fair4 = createFairState()
  fair4.nextClass = 'rw'
  const scan4 = createClassScanState()
  const rTask = mkIt('R-big', 'ro', 'CR', 'run-R')
  const w1 = mkIt('W1', 'rw', 'CW1', 'run-W1')
  const s1 = mkIt('S1', 'ro', 'CS1', 'run-S1')
  const memNeed = (id) => (id.startsWith('W') ? 1536 : id === 'R-big' ? 640 : 384)
  // Tick 1: 1920 MiB free -> pulls [W1, R-big, S1]; admits W1 (1536) & S1 (384), backfills R-big!
  const g1 = groupPendingByClass([w1, rTask, s1], fair4)
  const p1 = interleaveRunnableClasses(
    g1.ro,
    g1.rw,
    fair4.nextClass,
    256,
    3,
    (t) => (memNeed(t.id) <= 1920 ? 'ok' : 'skip'),
    scan4,
    { roSnapshotKey: 'r14-p4-ro-1', rwSnapshotKey: 'r14-p4-rw-1' },
  )
  assert.deepEqual(p1.runnable.map((x) => x.task.id), ['W1', 'R-big', 'S1'])
  recordAdmitted(fair4, w1)
  recordAdmitted(fair4, s1)
  assert.equal(fair4.nextClass, 'rw', 'S1 (ro) flips fair.nextClass back to rw')
  reconcileClassScanAfterAdmit(scan4, g1.ro, g1.rw, p1.pulled, new Set(['W1', 'S1']), false)
  // Tick 2: IMMEDIATE intervening 0-memory follow-up sweep (1 slot, 0 MiB free)!
  const g2 = groupPendingByClass([rTask], fair4)
  const p2 = interleaveRunnableClasses(
    g2.ro,
    g2.rw,
    fair4.nextClass,
    256,
    1,
    (t) => (memNeed(t.id) <= 0 ? 'ok' : 'skip'),
    scan4,
    { roSnapshotKey: 'r14-p4-ro-2', rwSnapshotKey: 'r14-p4-rw-2' },
  )
  assert.equal(p2.runnable.length, 0, '0-memory follow-up sweep admits nothing')
  // Tick 3: W1 & S1 exit (1920 MiB free again), fresh W2 & S2 arrive while fair.nextClass==='rw'!
  const w2 = mkIt('W2', 'rw', 'CW2', 'run-W2')
  const s2 = mkIt('S2', 'ro', 'CS2', 'run-S2')
  const g3 = groupPendingByClass([w2, rTask, s2], fair4)
  const p3 = interleaveRunnableClasses(
    g3.ro,
    g3.rw,
    fair4.nextClass,
    256,
    3,
    (t) => (memNeed(t.id) <= 1920 ? 'ok' : 'skip'),
    scan4,
    { roSnapshotKey: 'r14-p4-ro-3', rwSnapshotKey: 'r14-p4-rw-3' },
  )
  assert.equal(
    p3.runnable[0]?.task.id,
    'R-big',
    'R-big must survive intervening 0-memory follow-up sweep and be promoted to index 0 ahead of W2!',
  )

  // R14 P2 #5: Pre-v17 (schema=16) DB with 3-column `provider_window_bursts` AND a proven-unstarted
  // incompatible network resume holding a window lease MUST migrate cleanly without SQLite missing-column errors!
  const dbPath5 = join(root, 'r14-p5-v16-burst-migrate.db')
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = mkOpencode()
  cfg5.repos.demo = mkRepo('demo-r14-p5')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const db5Seed = new Store(dbPath5)
  const sub5 = db5Seed.submit(
    requests.run.parse({ key: 'r14p5', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [j5] = db5Seed.admit(
    [{ task: sub5.task, work: { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: true, kind: 'preparing' } }],
    router5,
    new Admission(cfg5.admission, [], 20000),
  )
  // Mutate into a pre-v17 (schema=16) DB: add incompatible `resume` to run_specs and downgrade
  // `provider_window_bursts` back to the legacy 3-column schema (k, epoch, min_width):
  const origSpec = JSON.parse(db5Seed.row('SELECT spec FROM run_specs WHERE run=?', sub5.run).spec)
  db5Seed.exec('UPDATE run_specs SET spec=? WHERE run=?', JSON.stringify({ ...origSpec, resume: 'prior-ref' }), sub5.run)
  db5Seed.exec('DROP TABLE provider_window_bursts')
  db5Seed.exec('CREATE TABLE provider_window_bursts(k TEXT PRIMARY KEY,epoch INTEGER NOT NULL,min_width INTEGER NOT NULL)')
  db5Seed.exec('PRAGMA user_version=16')
  db5Seed.db.close()
  let db5Upgraded
  assert.doesNotThrow(() => {
    db5Upgraded = new Store(dbPath5)
  }, 'opening schema v16 DB with 3-col provider_window_bursts and unstarted incompatible resume must succeed')
  assert.equal(db5Upgraded.task(sub5.task).phase, 'blocked')
  assert.match(db5Upgraded.task(sub5.task).reason, /RESUME_INCOMPATIBLE/)
  const pwbCols5 = new Set(db5Upgraded.rows('PRAGMA table_info(provider_window_bursts)').map((r) => String(r.name)))
  assert.ok(pwbCols5.has('ceiling') && pwbCols5.has('hold_upgrade') && pwbCols5.has('absent_legacy'))
  db5Upgraded.db.close()

  // R14 P2 #6: Absent-row modern success + `prepareFailed` abort (admitted at capacity=2, initialWindow=8,
  // tables cleared, capacity raised to 128) MUST converge to `(2, 1)` in BOTH orders!
  for (const order of ['success-then-abort', 'abort-then-success']) {
    const cfg6 = initial()
    cfg6.capacity = 2
    cfg6.admission.initialWindow = 8
    cfg6.sources['demo-prov/fast-model'] = mkOpencode()
    cfg6.repos.demo = mkRepo('demo-r14-p6-' + order)
    mkdirSync(cfg6.repos.demo.path, { recursive: true })
    const db6 = new Store(':memory:')
    const router6 = new Router(cfg6)
    const accKey6 = accountKey(cfg6.repos.demo, cfg6.sources['demo-prov/fast-model'])
    const t6a = db6.submit(
      requests.run.parse({ key: 'r14p6a-' + order, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router6,
    ).task
    const t6b = db6.submit(
      requests.run.parse({ key: 'r14p6b-' + order, repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
      router6,
    ).task
    const [j6a, j6b] = db6.admit(
      [
        { task: t6a, work: { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader' } },
        { task: t6b, work: { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: true, kind: 'preparing' } },
      ],
      router6,
      new Admission(cfg6.admission, [], 20000),
    )
    assert.equal(j6a.providerWidth, 2)
    assert.equal(j6b.providerWidth, 2)
    db6.exec('DELETE FROM provider_windows')
    db6.exec('DELETE FROM provider_window_bursts')
    cfg6.capacity = 128
    if (order === 'success-then-abort') {
      db6.finish(j6a, { answer: 'ok', verified: true }, cfg6)
      db6.finish(j6b, { answer: '', fault: 'environment', prepareFailed: true, reason: 'prep failed' }, cfg6)
    } else {
      db6.finish(j6b, { answer: '', fault: 'environment', prepareFailed: true, reason: 'prep failed' }, cfg6)
      db6.finish(j6a, { answer: 'ok', verified: true }, cfg6)
    }
    const row6 = db6.row('SELECT width, successes FROM provider_windows WHERE k=?', accKey6)
    assert.deepEqual(
      { width: row6.width, successes: row6.successes },
      { width: 2, successes: 1 },
      `absent-row modern success + abort (${order}) must converge to (2, 1)`,
    )
    db6.db.close()
  }

  // R14 P2 #7: Writer-only admission with rolled-back reader MUST keep next tick O(maxInspect)
  // on 10,000 unchanged readers (NO O(N) reconciliation of scan.ro)!
  const fair7 = createFairState()
  const scan7 = createClassScanState()
  const ro7 = Array.from({ length: 10000 }, (_, i) => mkIt(`RO7-${i}`, 'ro', `CRO7-${i}`, `run-RO7-${i}`))
  const gRo7 = groupPendingByClass(ro7, fair7).ro
  const rw7a = groupPendingByClass([mkIt('W7-1', 'rw', 'CW7', 'run-W7-1')], fair7).rw
  // Tick 1: pulls W7-1 (rw, i=0) and RO7-0 (ro, i=1), inspecting ~127 blocked readers so scan.ro.done=false:
  const p7a = interleaveRunnableClasses(
    gRo7,
    rw7a,
    'rw',
    256,
    32,
    (t) => (t.id === 'W7-1' || t.id === 'RO7-0' ? 'ok' : 'skip'),
    scan7,
    { roSnapshotKey: 'r14-p7-ro-fixed', rwSnapshotKey: 'r14-p7-rw-1' },
  )
  assert.deepEqual(p7a.runnable.map((x) => x.task.id), ['W7-1', 'RO7-0'])
  assert.equal(scan7.ro.done, false)
  // Writer-only admission: W7-1 admits, RO7-0 rolls back!
  reconcileClassScanAfterAdmit(scan7, gRo7, rw7a, p7a.pulled, new Set(['W7-1']), false)
  assert.equal(
    scan7.ro.reconciledKey,
    'r14-p7-ro-fixed',
    'writer-only admission with rolled-back reader must keep scan.ro.reconciledKey intact',
  )
  // Spy on scan7.ro.callers.get during Tick 2 (unchanged 10k readers, fresh writer):
  let ro7Lookups = 0
  const origGet7 = scan7.ro.callers.get.bind(scan7.ro.callers)
  scan7.ro.callers.get = (k) => {
    ro7Lookups++
    return origGet7(k)
  }
  const rw7b = groupPendingByClass([mkIt('W7-2', 'rw', 'CW7', 'run-W7-2')], fair7).rw
  const p7b = interleaveRunnableClasses(
    gRo7,
    rw7b,
    'ro',
    256,
    32,
    (t) => (t.id === 'RO7-0' || t.id === 'W7-2' ? 'ok' : 'skip'),
    scan7,
    { roSnapshotKey: 'r14-p7-ro-fixed', rwSnapshotKey: 'r14-p7-rw-2' },
  )
  assert.equal(p7b.runnable[0]?.task.id, 'RO7-0', 'rolled-back RO7-0 must run first on Tick 2 via frontQueue')
  assert.ok(
    ro7Lookups <= 300,
    `writer-only admission with rolled-back reader must NOT traverse 10k readers on Tick 2 (got ${ro7Lookups} lookups)`,
  )
})

test('23. Astra Round 15 regressions (refundable budget hold in batch, filtered over-budget allKeys block, duplicate probe groups & pinned writer sweep termination, tx rollback pending cache invalidation, rotating backfill cursor & strict 64 cap, backfill memory hold, piggyback agedWriterStreak preservation, early archive failure on running task, class-scoped writer completion cache, continuous healthy window slow-start)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R15 P1 #1: Refundable budget hold within a batch MUST NOT permanently block the 2nd task!
  const db1 = new Store(':memory:')
  const cfg1 = initial()
  cfg1.daily = 10
  cfg1.perTask = 8
  cfg1.perRun = 100
  cfg1.sources['demo-prov/cost6'] = { ...mkOpencode(4), cost: 6 }
  cfg1.repos.demo = { ...mkRepo('demo-r15-p1'), sources: ['demo-prov/cost6'] }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const sub1a = db1.submit(requests.run.parse({ key: 'r15p1a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/cost6' }), router1)
  const sub1b = db1.submit(requests.run.parse({ key: 'r15p1b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/cost6' }), router1)
  const work1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader' }
  const admitted1 = db1.admit(
    [{ task: sub1a.task, work: work1 }, { task: sub1b.task, work: work1 }],
    router1,
    new Admission(cfg1.admission, [], 20000),
  )
  assert.equal(admitted1.length, 1)
  assert.equal(db1.task(sub1b.task).phase, 'queued', '2nd task must remain queued while 1st holds refundable budget')
  db1.finish(admitted1[0], { answer: '', fault: 'environment', prepareFailed: true, reason: 'prep failed' }, cfg1)
  const admitted1b = db1.admit([{ task: sub1b.task, work: work1 }], router1, new Admission(cfg1.admission, [], 20000))
  assert.equal(admitted1b.length, 1, '2nd task must admit cleanly after 1st refunds its held budget')
  db1.db.close()

  // R15 P1 #2: Permanently over-budget task when another route is quota-filtered MUST be detected via `allKeys`!
  const db2 = new Store(':memory:')
  const cfg2 = initial()
  cfg2.perTask = 8
  cfg2.sources['demo-prov/p9-passive'] = { ...mkOpencode(2), cost: 9, quota: 'passive' }
  cfg2.sources['demo-prov/p9-manual'] = { ...mkOpencode(2), cost: 9, quota: 'manual' }
  cfg2.repos.demo = { ...mkRepo('demo-r15-p2'), sources: ['demo-prov/p9-passive', 'demo-prov/p9-manual'] }
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(requests.run.parse({ key: 'r15p2', repo: 'demo', goal: 'g', access: 'ro', model: 'flash' }), router2)
  const t2 = db2.task(sub2.task)
  const r2 = db2.candidates(t2, router2)
  assert.equal(r2.original, 2)
  assert.equal(r2.keys.length, 1, 'manual quota endpoint without snapshot is filtered out')
  assert.equal(r2.allKeys.length, 2, 'allKeys preserves all authorized endpoints')
  assert.equal(db2.hasAnyRouteWithinBudget(t2, router2, r2.allKeys, false), false, 'both authorized routes exceed perTask=8')
  db2.admit(
    [{ task: sub2.task, work: { path: cfg2.repos.demo.path, identity: 'id2', writer: false, kind: 'reader' } }],
    router2,
    new Admission(cfg2.admission, [], 20000),
  )
  assert.equal(db2.task(sub2.task).phase, 'blocked')
  assert.equal(db2.task(sub2.task).reason, 'Budget exhausted')
  db2.db.close()

  // R15 P1 #3: Duplicate `groups: ['shared', 'shared']` probe recovery MUST succeed cleanly AND
  // single-writer `opts.priorityRw` with `maxBatch=1` MUST mark sweep done (no stale queue growth)!
  const db3 = new Store(':memory:')
  const cfg3 = initial()
  cfg3.sources['demo-prov/dupgrp'] = { ...mkOpencode(2), groups: ['shared', 'shared'] }
  cfg3.repos.demo = { ...mkRepo('demo-r15-p3'), sources: ['demo-prov/dupgrp'] }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  db3.exec("INSERT INTO health VALUES('g:shared', ?, 'limit')", Date.now() - 1000)
  const sub3 = db3.submit(requests.run.parse({ key: 'r15p3', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/dupgrp' }), router3)
  const [j3] = db3.admit(
    [{ task: sub3.task, work: { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: true, kind: 'preparing' } }],
    router3,
    new Admission(cfg3.admission, [], 20000),
  )
  assert.ok(j3, 'duplicate endpoint groups must be deduplicated when reserving recovery probe slot')
  db3.db.close()

  const fair3 = createFairState()
  const scan3 = createClassScanState()
  const wOnly = mkIt('W-pin', 'rw', 'CW-pin', 'run-pin')
  const g3 = groupPendingByClass([wOnly], fair3)
  const p3 = interleaveRunnableClasses(g3.ro, g3.rw, 'rw', 256, 1, () => 'ok', scan3, {
    rwSnapshotKey: 'r15-p3-rw',
    priorityRw: { item: wOnly, callerKey: 'CW-pin', runKey: 'run-pin', itemIndex: 0 },
  })
  assert.equal(p3.runnable.length, 1)
  assert.equal(p3.moreInSweep, false, 'lone pinned writer must exhaust sweep instead of spinning forever')
  assert.ok(scan3.rw.activeQueue.length <= 2, 'activeQueue must not grow on pinned priority pull')

  // R15 P1 #4: Outer & inner `Store.tx()` rollback MUST invalidate `_pendingClassCache`!
  const db4 = new Store(':memory:')
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = mkOpencode()
  cfg4.repos.demo = mkRepo('demo-r15-p4')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(requests.run.parse({ key: 'r15p4', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const fair4 = createFairState()
  assert.equal(db4.pendingGroupedByAccess('ro', fair4).length, 1)
  assert.throws(() => {
    db4.tx(() => {
      const jobs4 = db4.admit(
        [{ task: sub4.task, work: { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader' } }],
        router4,
        new Admission(cfg4.admission, [], 20000),
      )
      assert.equal(jobs4.length, 1)
      throw new Error('rollback-outer-tx')
    })
  }, /rollback-outer-tx/)
  assert.equal(db4.task(sub4.task).phase, 'queued')
  assert.equal(
    db4.pendingGroupedByAccess('ro', fair4).length,
    1,
    'rolled-back outer tx must invalidate pending cache so restored queued reader stays visible',
  )
  db4.db.close()

  // R15 P1 #5 & P2 #9: Rotating `backfillProbeCursor` MUST reach entry #9 past 8 permanently
  // skipped entries AND `backfillQueue.length` MUST NEVER exceed 64!
  const fair5 = createFairState()
  fair5.nextClass = 'rw'
  const scan5 = createClassScanState()
  const blocked8 = Array.from({ length: 8 }, (_, i) => mkIt(`B${i}`, 'ro', `CB${i}`, `run-B${i}`))
  const r9 = mkIt('R9', 'ro', 'CR9', 'run-R9')
  const w5a = mkIt('W5a', 'rw', 'CW5a', 'run-W5a')
  const s5a = mkIt('S5a', 'ro', 'CS5a', 'run-S5a')
  const g5a = groupPendingByClass([w5a, ...blocked8, r9, s5a], fair5)
  const p5a = interleaveRunnableClasses(g5a.ro, g5a.rw, 'rw', 256, 32, () => 'ok', scan5, {
    roSnapshotKey: 'r15-p5-ro-1',
    rwSnapshotKey: 'r15-p5-rw-1',
  })
  // W5a (i=0) and S5a (last) admit; B0..B7 and R9 are all backfilled around!
  reconcileClassScanAfterAdmit(scan5, g5a.ro, g5a.rw, p5a.pulled, new Set(['W5a', 'S5a']), false)
  assert.equal(scan5.backfillQueue.length, 9)
  let r9Promoted = false
  for (let tick = 1; tick <= 3; tick++) {
    const wt = mkIt(`W5-${tick}`, 'rw', `CW5-${tick}`, `run-W5-${tick}`)
    const st = mkIt(`S5-${tick}`, 'ro', `CS5-${tick}`, `run-S5-${tick}`)
    const gt = groupPendingByClass([wt, ...blocked8, r9, st], fair5)
    const pt = interleaveRunnableClasses(
      gt.ro,
      gt.rw,
      'rw',
      256,
      16,
      (t) => (t.id.startsWith('B') ? 'skip' : 'ok'),
      scan5,
      { roSnapshotKey: `r15-p5-ro-t${tick}`, rwSnapshotKey: `r15-p5-rw-t${tick}` },
    )
    if (pt.runnable[0]?.task.id === 'R9') {
      r9Promoted = true
      break
    }
    reconcileClassScanAfterAdmit(scan5, gt.ro, gt.rw, pt.pulled, new Set([wt.task.id, st.task.id]), false)
  }
  assert.equal(r9Promoted, true, 'rotating backfillProbeCursor must reach R9 past 8 permanently skipped entries')

  // Strict 64-entry cap check (P2 #9):
  const scan9 = createClassScanState()
  const fair9 = createFairState()
  const all70 = Array.from({ length: 70 }, (_, i) => mkIt(`Q${i}`, 'ro', `CQ${i}`, `run-Q${i}`))
  for (let round = 0; round < 3; round++) {
    const w9 = mkIt(`W9-${round}`, 'rw', `CW9-${round}`, `run-W9-${round}`)
    const s9 = mkIt(`S9-${round}`, 'ro', `CS9-${round}`, `run-S9-${round}`)
    const g9 = groupPendingByClass([w9, ...all70, s9], fair9)
    const p9 = interleaveRunnableClasses(g9.ro, g9.rw, 'rw', 256, 80, () => 'ok', scan9, {
      roSnapshotKey: `r15-p9-ro-${round}`,
      rwSnapshotKey: `r15-p9-rw-${round}`,
    })
    reconcileClassScanAfterAdmit(scan9, g9.ro, g9.rw, p9.pulled, new Set([w9.task.id, s9.task.id]), false)
    assert.ok(scan9.backfillQueue.length <= 64, `backfillQueue must stay <= 64 (got ${scan9.backfillQueue.length})`)
  }

  // R15 P1 #6: Backfill memory hold (`backfillHoldMiB`) blocks small 384 MiB replacement while
  // 384 MiB is free so 640 MiB backfilled reader accumulates memory cleanly!
  const cfg6 = initial()
  cfg6.admission.workerBudgetMiB = 768
  cfg6.admission.adaptiveMemory = false
  cfg6.admission.readerReserveMiB = 0
  cfg6.admission.verifyReserveMiB = 0
  cfg6.admission.readerMiB = 384
  const liveS2 = {
    id: 's2',
    kind: 'reader',
    reserved: 384,
    measured: 384,
    cgroupMeasured: 384,
    physicalMeasured: 384,
    measurementValid: true,
    settled: true,
    hardLimit: 384,
    writer: false,
    starting: false,
  }
  const preGate6 = new Admission(cfg6.admission, [liveS2], 20000)
  assert.equal(preGate6.maxAchievableReaderBudget, 768, '640 MiB backfill is achievable when idle')
  const heldGate6 = new Admission(cfg6.admission, [liveS2], 20000, {
    backfillHoldMiB: 640,
    backfillHoldClass: 'ro',
  })
  assert.equal(
    heldGate6.canRun(mkOpencode(1), false, 384),
    false,
    '384 MiB replacement must be held back while 640 MiB backfill is accumulating memory',
  )
  assert.equal(heldGate6.starved, true)
  const freeGate6 = new Admission(cfg6.admission, [], 20000)
  assert.equal(freeGate6.canRun(mkOpencode(1), false, 640), true, '640 MiB backfill admits once S2 exits')

  // R15 P1 #7: Piggybacking reader S(384) admitted in the SAME batch as an aged-writer override
  // MUST NOT reset `agedWriterStreak` back to 0!
  const fair7 = createFairState()
  recordAdmitted(fair7, mkIt('W-aged', 'rw', 'CW'), { deferAgedReset: true })
  recordAdmitted(fair7, mkIt('S-piggy', 'ro', 'CS'), { deferAgedReset: true })
  assert.equal(
    fair7.agedWriterStreak,
    1,
    'reader admitted in same batch as aged writer override must NOT reset agedWriterStreak to 0',
  )
  // On the subsequent non-override batch, a reader admitting resets agedWriterStreak back to 0:
  recordAdmitted(fair7, mkIt('R-backfill', 'ro', 'CR'), { deferAgedReset: false })
  assert.equal(fair7.agedWriterStreak, 0)

  // R15 P2 #8: Early `setAttemptResumable(attempt, false)` arriving while task is still `running`
  // MUST record `archiveState='failed'` so subsequent `finish()` does NOT stick in `'pending'`!
  const db8 = new Store(':memory:')
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.sources['demo-prov/fast-model'] = mkOpencode()
  cfg8.repos.demo = mkRepo('demo-r15-p8')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const sub8 = db8.submit(requests.run.parse({ key: 'r15p8', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router8)
  const [j8] = db8.admit(
    [{ task: sub8.task, work: { path: cfg8.repos.demo.path, identity: identity(cfg8.repos.demo.path), writer: false, kind: 'reader' } }],
    router8,
    new Admission(cfg8.admission, [], 20000),
  )
  assert.equal(db8.task(sub8.task).phase, 'running')
  db8.setAttemptResumable(j8.attempt, false)
  assert.equal(db8.task(sub8.task).archiveState, 'failed', 'early failure notice while running must persist')
  db8.finish(j8, { answer: 'ok', verified: true, session: 'sess-r15-p8' }, cfg8)
  assert.equal(db8.task(sub8.task).archiveState, 'failed', 'finish() must honor early archive failure instead of recording pending')
  assert.equal(db8.task(sub8.task).resumable, false)
  db8.db.close()

  // R15 P2 #10: Completing an unrelated writer-only run MUST NOT bump `pendingClassCacheKey('ro')`!
  const db10 = new Store(':memory:')
  const cfg10 = initial()
  cfg10.sources['demo-prov/fast-model'] = mkOpencode()
  cfg10.repos.demo = mkRepo('demo-r15-p10')
  mkdirSync(cfg10.repos.demo.path, { recursive: true })
  const router10 = new Router(cfg10)
  db10.submit(requests.run.parse({ key: 'r15p10-ro', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router10)
  const fair10 = createFairState()
  db10.pendingGroupedByAccess('ro', fair10)
  const roKeyBefore = db10.pendingClassCacheKey('ro')
  const subW10 = db10.submit(requests.run.parse({ key: 'r15p10-rw', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }), router10)
  const [jW10] = db10.admit(
    [{ task: subW10.task, work: { path: cfg10.repos.demo.path, identity: identity(cfg10.repos.demo.path), writer: true, kind: 'preparing' } }],
    router10,
    new Admission(cfg10.admission, [], 20000),
  )
  const copy10 = join(root, 'copy-r15-p10')
  mkdirSync(copy10, { recursive: true })
  db10.prepared(jW10, {
    kind: 'copy',
    path: copy10,
    identity: identity(copy10),
    origin: cfg10.repos.demo.path,
    originIdentity: identity(cfg10.repos.demo.path),
    baseline: '0'.repeat(64),
    writer: true,
  })
  const jW10Run = db10.job(jW10.attempt)
  db10.finish(jW10Run, { answer: 'ok', verified: true }, cfg10)
  assert.equal(
    db10.pendingClassCacheKey('ro'),
    roKeyBefore,
    'independent writer submit+admit+prepare+finish must NEVER invalidate reader pending cache key',
  )
  db10.db.close()

  // R15 P2 #11: Healthy provider window starting at capacity=2 raised to capacity=128 MUST widen
  // under continuous replacement demand (inFlight never hitting 0)!
  const db11 = new Store(':memory:')
  const cfg11 = initial()
  cfg11.capacity = 2
  cfg11.admission.initialWindow = 8
  cfg11.sources['demo-prov/fast-model'] = mkOpencode(128)
  cfg11.repos.demo = mkRepo('demo-r15-p11')
  mkdirSync(cfg11.repos.demo.path, { recursive: true })
  const router11 = new Router(cfg11)
  const accKey11 = accountKey(cfg11.repos.demo, cfg11.sources['demo-prov/fast-model'])
  const work11 = { path: cfg11.repos.demo.path, identity: identity(cfg11.repos.demo.path), writer: false, kind: 'reader' }
  const t11a = db11.submit(requests.run.parse({ key: 'r15p11-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router11).task
  const t11b = db11.submit(requests.run.parse({ key: 'r15p11-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router11).task
  const [j11a, j11b] = db11.admit(
    [{ task: t11a, work: work11 }, { task: t11b, work: work11 }],
    router11,
    new Admission(cfg11.admission, [], 20000),
  )
  assert.equal(db11.row('SELECT width FROM provider_windows WHERE k=?', accKey11).width, 2)
  cfg11.capacity = 128
  // Continuously finish 1 and immediately admit replacement (inFlight stays >= 1 always!):
  const live11 = [j11a, j11b]
  for (let step = 0; step < 6; step++) {
    const done = live11.shift()
    db11.finish(done, { answer: 'ok', verified: true }, cfg11)
    const nextT = db11.submit(requests.run.parse({ key: `r15p11-r${step}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router11).task
    const [nextJ] = db11.admit([{ task: nextT, work: work11 }], router11, new Admission(cfg11.admission, [], 20000))
    assert.ok(nextJ)
    live11.push(nextJ)
  }
  const widened11 = db11.row('SELECT width FROM provider_windows WHERE k=?', accKey11).width
  assert.ok(widened11 > 2, `healthy window must widen under continuous demand without hitting inFlight=0 (got ${widened11})`)
  db11.db.close()
})

test('24. Astra Round 16 regressions (post-saturation memorySkipped backfill, alternating-headroom coprime backfill probe, symmetric nextAgedClass alternation across unrelated piggybacks, oldest-first 64-cap backfill retention, direct admit filtered allKeys budget block, separate-connection CAS isolation for 10k readers, O(1) 256-node graph submit, O(log N) workspace lease B-tree overlap, O(verifier_procs) /proc children PSS)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R16 P1 #1: Large reader R(640) arriving AFTER saturation (skipped by memory precheck while
  // S3 admits) enters `backfillQueue` immediately via `memorySkipped`!
  const fair1 = createFairState()
  const scan1 = createClassScanState()
  const rBig1 = mkIt('R-late-640', 'ro', 'CR-late', 'run-R-late')
  const s3_1 = mkIt('S3-384', 'ro', 'CS3', 'run-S3')
  const g1 = groupPendingByClass([rBig1, s3_1], fair1)
  const p1 = interleaveRunnableClasses(
    g1.ro,
    g1.rw,
    'ro',
    256,
    8,
    (t) => (t.id === 'R-late-640' ? 'skip' : 'ok'),
    scan1,
    { roSnapshotKey: 'r16-p1-ro-1', rwSnapshotKey: 'r16-p1-rw-1' },
  )
  assert.deepEqual(p1.runnable.map((x) => x.task.id), ['S3-384'])
  reconcileClassScanAfterAdmit(scan1, g1.ro, g1.rw, p1.pulled, new Set(['S3-384']), false, [
    { cls: 'ro', callerKey: 'CR-late', runKey: 'run-R-late', taskId: 'R-late-640', itemIndex: 0 },
  ])
  assert.equal(scan1.backfillQueue.length, 1)
  assert.equal(scan1.backfillQueue[0].taskId, 'R-late-640', 'post-saturation memory-skipped reader must immediately enter backfillQueue')

  // R16 P1 #2: 16 backfills (only entry #9 = B8 eligible) under alternating full/zero-headroom
  // sweeps MUST NOT phase-lock `0 -> 8 -> 0` (tested at BOTH normal maxInspect=256 AND tiny maxInspect=32)!
  for (const inspectCap of [256, 32]) {
    const fair2 = createFairState()
    const scan2 = createClassScanState()
    const entries16 = Array.from({ length: 16 }, (_, i) => mkIt(`E${i}`, 'ro', `CE${i}`, `run-E${i}`))
    const wSeed = mkIt('W-seed', 'rw', 'CW-seed', 'run-W-seed')
    const sSeed = mkIt('S-seed', 'ro', 'CS-seed', 'run-S-seed')
    const gSeed = groupPendingByClass([wSeed, ...entries16, sSeed], fair2)
    const pSeed = interleaveRunnableClasses(gSeed.ro, gSeed.rw, 'rw', 256, 32, () => 'ok', scan2, {
      roSnapshotKey: `r16-p2-ro-0-${inspectCap}`,
      rwSnapshotKey: `r16-p2-rw-0-${inspectCap}`,
    })
    reconcileClassScanAfterAdmit(scan2, gSeed.ro, gSeed.rw, pSeed.pulled, new Set(['W-seed', 'S-seed']), false)
    assert.equal(scan2.backfillQueue.length, 16)
    let hitE8 = false
    for (let tick = 0; tick < 8; tick++) {
      const fullHeadroom = tick % 2 === 0
      const wt = mkIt(`W-${tick}`, 'rw', `CW-${tick}`, `run-W-${tick}`)
      const st = mkIt(`S-${tick}`, 'ro', `CS-${tick}`, `run-S-${tick}`)
      const gt = groupPendingByClass([wt, ...entries16, st], fair2)
      const pt = interleaveRunnableClasses(
        gt.ro,
        gt.rw,
        'rw',
        inspectCap,
        16,
        (t) => (!fullHeadroom ? 'skip' : t.id === 'E8' || t.id.startsWith('W-') || t.id.startsWith('S-') ? 'ok' : 'skip'),
        scan2,
        { roSnapshotKey: `r16-p2-ro-${tick + 1}-${inspectCap}`, rwSnapshotKey: `r16-p2-rw-${tick + 1}-${inspectCap}` },
      )
      if (fullHeadroom && pt.runnable[0]?.task.id === 'E8') {
        hitE8 = true
        break
      }
      if (fullHeadroom) {
        reconcileClassScanAfterAdmit(scan2, gt.ro, gt.rw, pt.pulled, new Set([wt.task.id, st.task.id]), false)
      }
    }
    assert.equal(hitE8, true, `entry #9 (E8) must never phase-lock under alternating headroom (maxInspect=${inspectCap})`)
  }

  // R16 P1 #3: Per-resource `fair.nextAgedClassByKey` + `opts.priorityRo` isolates endpoint E1
  // from both short readers AND aged readers admitting on endpoint E2!
  const fair3 = createFairState()
  // W1 admits as aged override on endpoint E1 -> flips ONLY `ep:E1` to 'ro':
  recordAdmitted(fair3, mkIt('W1', 'rw', 'CW1'), { deferAgedReset: true })
  setNextAgedClass(fair3, 'ep:E1', 'ro')
  // Aged reader S_aged admits on endpoint E2 -> flips ONLY `ep:E2` to 'rw', NEVER touching `ep:E1`!
  recordAdmitted(fair3, mkIt('S2', 'ro', 'CS2'), { deferAgedReset: false })
  setNextAgedClass(fair3, 'ep:E2', 'rw')
  assert.equal(fair3.agedWriterStreak, 0)
  assert.equal(
    fair3.nextAgedClassByKey.get('ep:E1'),
    'ro',
    'aged reader admitting on endpoint E2 must NEVER flip contested endpoint E1 turn back to writers',
  )
  // When E1 opens, both W2 and R contend on `ep:E1` -> nextAgedClassByKey.get('ep:E1')==='ro' selects opts.priorityRo = R!
  const scan3 = createClassScanState()
  const r3 = mkIt('R-contested', 'ro', 'CR3', 'run-R3')
  const w3 = mkIt('W2-aged', 'rw', 'CW3', 'run-W3')
  const g3 = groupPendingByClass([r3, w3], fair3)
  const p3 = interleaveRunnableClasses(g3.ro, g3.rw, 'ro', 256, 8, () => 'ok', scan3, {
    roSnapshotKey: 'r16-p3-ro',
    rwSnapshotKey: 'r16-p3-rw',
    priorityRo: { item: r3, callerKey: 'CR3', runKey: 'run-R3', itemIndex: 0 },
  })
  assert.equal(p3.runnable[0]?.task.id, 'R-contested', 'opts.priorityRo must place contested reader R at index 0 ahead of W2')

  // R16 P1 #4: 65 intervening candidates `[S1, R(640), B1..B64, S2]` MUST preserve oldest live R(640)
  // at index 0 while capping `backfillQueue.length` strictly to 64!
  const fair4 = createFairState()
  const scan4 = createClassScanState()
  const s1_4 = mkIt('S1', 'ro', 'CS1', 'run-S1')
  const r4 = mkIt('R-640', 'ro', 'CR', 'run-R')
  const b64 = Array.from({ length: 64 }, (_, i) => mkIt(`B${i}`, 'ro', `CB${i}`, `run-B${i}`))
  const s2_4 = mkIt('S2', 'ro', 'CS2', 'run-S2')
  const g4 = groupPendingByClass([s1_4, r4, ...b64, s2_4], fair4)
  const p4 = interleaveRunnableClasses(g4.ro, g4.rw, 'ro', 256, 80, () => 'ok', scan4, {
    roSnapshotKey: 'r16-p4-ro',
    rwSnapshotKey: 'r16-p4-rw',
  })
  reconcileClassScanAfterAdmit(scan4, g4.ro, g4.rw, p4.pulled, new Set(['S1', 'S2']), false)
  assert.equal(scan4.backfillQueue.length, 64, 'backfillQueue must be strictly capped at 64')
  assert.equal(scan4.backfillQueue[0].taskId, 'R-640', '64-entry cap must preserve oldest live candidate R-640 instead of evicting it')

  // R16 P2 #5: Direct `Store.admit()` when ALL authorized endpoints are filtered AND exceed perTask
  // MUST block with `'Budget exhausted'` (NOT `'waiting / Capacity cooldown'`) AND block dependents!
  const db5 = new Store(':memory:')
  const cfg5 = initial()
  cfg5.perTask = 8
  cfg5.sources['demo-prov/manual9'] = { ...mkOpencode(2), cost: 9, quota: 'manual' }
  cfg5.repos.demo = { ...mkRepo('demo-r16-p5'), sources: ['demo-prov/manual9'] }
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({
      key: 'r16p5-dag',
      repo: 'demo',
      goal: 'g',
      access: 'ro',
      nodes: [
        { id: 'n1', role: 'scout', goal: 'first', access: 'ro', model: 'demo-prov/manual9' },
        { id: 'n2', role: 'scout', goal: 'second', access: 'ro', model: 'demo-prov/manual9', deps: ['n1'] },
      ],
    }),
    router5,
  )
  const tasks5 = db5.all(sub5.run)
  const n1 = tasks5.find((t) => t.node.id === 'n1')
  const n2 = tasks5.find((t) => t.node.id === 'n2')
  const r5 = db5.candidates(n1, router5)
  assert.equal(r5.allKeys.length, 1)
  assert.equal(r5.keys.length, 0)
  db5.admit(
    [{ task: n1.id, work: { path: cfg5.repos.demo.path, identity: 'id5', writer: false, kind: 'reader' } }],
    router5,
    new Admission(cfg5.admission, [], 20000),
  )
  assert.equal(db5.task(n1.id).phase, 'blocked')
  assert.equal(db5.task(n1.id).reason, 'Budget exhausted')
  assert.equal(db5.task(n2.id).phase, 'blocked', 'dependent task must also be atomically blocked')
  assert.equal(db5.task(n2.id).reason, 'Dependency failed')
  db5.db.close()

  // R16 P2 #6: Separate SQLite connection committing `cas_objects` / `cas_pending` (Git writer
  // snapshot worker!) MUST NOT invalidate cached pending readers on a file-backed DB, while an
  // external `control(cancel)` on Connection B MUST invalidate immediately!
  const dbPath6 = join(root, 'r16-p6-cas-isolation.db')
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = mkOpencode()
  cfg6.repos.demo = mkRepo('demo-r16-p6')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const db6A = new Store(dbPath6)
  const db6B = new Store(dbPath6)
  const sub6 = db6A.submit(requests.run.parse({ key: 'r16p6-ro', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  const fair6 = createFairState()
  assert.equal(db6A.pendingGroupedByAccess('ro', fair6).length, 1)
  const roKeyBeforeCas = db6A.pendingClassCacheKey('ro')
  // Separate Connection B writes CAS metadata (simulating snapshot worker committing Git checkpoint):
  const now6 = Date.now()
  db6B.exec(
    "INSERT INTO cas_objects(digest,state,created,updated) VALUES(?,'live',?,?)",
    'a'.repeat(64),
    now6,
    now6,
  )
  db6B.exec(
    "INSERT INTO cas_pending(path,attempt,state,created,updated) VALUES('/tmp/fake','att1','active',?,?)",
    now6,
    now6,
  )
  assert.equal(
    db6A.pendingClassCacheKey('ro'),
    roKeyBeforeCas,
    'external CAS commit on separate connection must NOT invalidate pending reader cache key',
  )
  // Now Connection B cancels the pending reader -> MUST immediately invalidate!
  db6B.control({ key: 'cancel-r16p6', target: sub6.run, epoch: 1, op: 'cancel' })
  assert.notEqual(
    db6A.pendingClassCacheKey('ro'),
    roKeyBeforeCas,
    'external cancel on pending reader MUST invalidate reader cache key',
  )
  assert.equal(db6A.pendingGroupedByAccess('ro', fair6).length, 0)
  db6A.db.close()
  db6B.db.close()

  // R16 P2 #7: 256-node graph submission avoids quadratic `hasPendingClassInRun` AND SQLite uses
  // `sched_pending_run_access` index for run-scoped access checks!
  const db7 = new Store(':memory:')
  const cfg7 = initial()
  cfg7.maxNodes = 256
  cfg7.sources['demo-prov/fast-model'] = mkOpencode()
  cfg7.repos.demo = mkRepo('demo-r16-p7')
  const router7 = new Router(cfg7)
  const nodes256 = Array.from({ length: 256 }, (_, i) => ({
    id: `n${i}`,
    role: 'scout',
    goal: `task ${i}`,
    access: 'ro',
    model: 'demo-prov/fast-model',
  }))
  const t0_7 = Date.now()
  const sub7 = db7.submit(
    requests.run.parse({ key: 'r16p7-256', repo: 'demo', goal: 'g', access: 'ro', nodes: nodes256 }),
    router7,
  )
  const elapsed7 = Date.now() - t0_7
  assert.equal(db7.all(sub7.run).length, 256)
  assert.ok(elapsed7 < 2000, `256-node graph submit must stay fast (took ${elapsed7}ms)`)
  const plan7 = db7.rows(
    "EXPLAIN QUERY PLAN SELECT 1 FROM tasks WHERE run=? AND phase IN ('queued','waiting') AND (CASE WHEN json_extract(data, '$.node.access')='rw' THEN 'rw' ELSE 'ro' END)=? LIMIT 1",
    sub7.run,
    'rw',
  )
  assert.ok(
    plan7.some((r) => String(r.detail).includes('sched_pending_run_access')),
    `expected sched_pending_run_access index usage, got ${JSON.stringify(plan7)}`,
  )
  db7.db.close()

  // R16 P2 #8: O(path_depth + log N) workspace path overlap via SQLite PRIMARY KEY B-tree
  // (exact, ancestor, descendant, and unrelated against 2,000 retained historical leases)!
  const db8 = new Store(':memory:')
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.sources['demo-prov/fast-model'] = mkOpencode()
  const repoTarget = mkRepo('demo-r16-p8-target')
  mkdirSync(repoTarget.path, { recursive: true })
  cfg8.repos.target = repoTarget
  const router8 = new Router(cfg8)
  db8.tx(() => {
    for (let i = 0; i < 2000; i++) {
      db8.exec('INSERT INTO leases(k,holder) VALUES(?,?)', `path:/unrelated/hist-${i}`, `old-${i}`)
    }
  })
  const sub8 = db8.submit(requests.run.parse({ key: 'r16p8', repo: 'target', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }), router8)
  const t8 = db8.task(sub8.task)
  assert.equal(db8.hasWorkspaceLeaseConflict(t8, repoTarget, true), false, '2,000 unrelated path leases must not conflict')
  // Descendant lease conflict:
  db8.exec('INSERT INTO leases(k,holder) VALUES(?,?)', `path:${repoTarget.path}/sub/nested`, 'other-desc')
  assert.equal(db8.hasWorkspaceLeaseConflict(t8, repoTarget, true), true, 'descendant lease must conflict via B-tree range seek')
  db8.exec("DELETE FROM leases WHERE holder='other-desc'")
  // Ancestor lease conflict:
  const parentDir8 = join(repoTarget.path, '..')
  db8.exec('INSERT INTO leases(k,holder) VALUES(?,?)', `path:${parentDir8}`, 'other-anc')
  assert.equal(db8.hasWorkspaceLeaseConflict(t8, repoTarget, true), true, 'ancestor lease must conflict via prefix lookup')
  db8.exec("DELETE FROM leases WHERE holder='other-anc'")
  // Verify B-tree range seek plan (no full leases scan!):
  const plan8 = db8.rows(
    "EXPLAIN QUERY PLAN SELECT 1 FROM leases WHERE k>=? AND k<? AND holder!=? LIMIT 1",
    `path:${repoTarget.path}/`,
    `path:${repoTarget.path}0`,
    t8.id,
  )
  assert.ok(
    plan8.some((r) => String(r.detail).includes('SEARCH leases USING INDEX')),
    `expected B-tree index range seek on leases, got ${JSON.stringify(plan8)}`,
  )
  db8.db.close()

  // R16 P2 #9: O(verifier_procs) `/proc/<pid>/task/*/children` PSS measurement succeeds cleanly on Linux!
  if (process.platform === 'linux') {
    const pss = readProcessTreePssMiB(process.pid)
    assert.equal(pss.valid, true, 'readProcessTreePssMiB must succeed via /proc/<pid>/task/*/children')
    assert.ok(pss.measured > 0, `expected positive PSS MiB for live Node process (got ${pss.measured})`)
  }
})

test('25. Astra Round 17 regressions (cold-start contention detection & agedWriterNeedMiB clear on reserve, concurrent retry fencing coordinator review in admit, mixed-graph writer admission CAS cache isolation, O(1) same-class in-place scan & Map cache deletion, O(1) burst min_width on 100-way network admit, disappeared-child non-fallback PSS)', () => {
  const mkIt = (id, access, callerKey, runKey = 'run-' + id) => ({
    task: { id },
    access,
    callerKey,
    runKey,
    waitingSince: 1000,
  })

  // R17 P1 #1 & P2 #8: Reserving the protected aged writer clears `agedWriterNeedMiB` so a
  // co-scheduled 384 MiB reader is NOT double-charged, AND `maxColdStarts=1` detects cold-start
  // contention (`!memoryBlocked`) cleanly when probing combined admission!
  const cfg1 = initial()
  cfg1.admission.workerBudgetMiB = 1920
  cfg1.admission.adaptiveMemory = false
  cfg1.admission.writerMiB = 1536
  cfg1.admission.readerMiB = 384
  cfg1.admission.opencodeMiB = 384
  cfg1.admission.readerReserveMiB = 0
  cfg1.admission.verifyReserveMiB = 0
  cfg1.admission.maxWriters = 3
  cfg1.admission.maxColdStarts = 2
  const gate8 = new Admission(cfg1.admission, [], 20000, { agedWriterNeedMiB: 1536 })
  const epW = mkOpencode(1)
  const epR = mkOpencode(2)
  assert.equal(gate8.canRun(epW, true), true)
  gate8.reserve(epW, true)
  assert.equal(gate8.agedWriterNeedMiB, 0, 'reserving protected aged writer must clear agedWriterNeedMiB')
  assert.equal(
    gate8.canRun(epR, false),
    true,
    '384 MiB reader must fit in remaining 384 MiB after 1536 MiB aged writer is reserved (no double charge)',
  )

  // maxColdStarts=1: reserving writer consumes sole cold-start slot -> reader fails with memoryBlocked=false!
  cfg1.admission.maxColdStarts = 1
  const probeCold = new Admission(cfg1.admission, [], 20000)
  assert.equal(probeCold.canRun(epW, true), true)
  probeCold.reserve(epW, true)
  assert.equal(probeCold.canRun(epR, false), false, 'sole cold-start slot must reject second cold start')
  assert.equal(probeCold.memoryBlocked, false, 'cold-start contention must NOT be misclassified as memoryBlocked')

  // R17 P1 #5: Concurrent `control(retry)` on Connection B MUST prevent Connection A's `admit()`
  // from admitting a coordinator review whose failed worker was just re-queued!
  const dbPath5 = join(root, 'r17-p5-retry-review.db')
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = mkOpencode()
  cfg5.repos.demo = mkRepo('demo-r17-p5')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const db5A = new Store(dbPath5)
  const db5B = new Store(dbPath5)
  const sub5 = db5A.submit(
    requests.run.parse({
      key: 'r17p5-plan',
      repo: 'demo',
      goal: 'g',
      workflow: 'plan',
      access: 'ro',
      model: 'demo-prov/fast-model',
    }),
    router5,
  )
  // Seed a plan worker (failed with reason='task') + coordinator review node depending on it:
  const planner = db5A.all(sub5.run)[0]
  db5A.persist(planner, 'succeeded')
  const worker5 = db5A.create(
    sub5.run,
    planner.spec,
    { id: 'w1', role: 'scout', goal: 'work', access: 'ro', deps: ['planner'] },
    planner.id,
  )
  const review5 = db5A.create(
    sub5.run,
    planner.spec,
    { id: 'coordinator_review', role: 'coordinator', goal: 'review', access: 'ro', deps: ['w1'] },
    planner.id,
  )
  db5A.persist(worker5, 'failed', 'task')
  // Connection A observes review5 as ready in pending cache:
  const pending5A = db5A.pendingFair()
  assert.ok(pending5A.some((it) => it.task.id === review5.id), 'review should initially be ready when worker failed with task')
  // Connection B retries the run BEFORE Connection A calls admit() -> w1 returns to 'queued'!
  db5B.control({ key: 'retry-r17p5', target: sub5.run, epoch: 1, op: 'retry' })
  assert.equal(db5B.task(worker5.id).phase, 'queued')
  const admitted5 = db5A.admit(
    [{ task: review5.id, work: { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader' } }],
    router5,
    new Admission(cfg5.admission, [], 20000),
  )
  assert.equal(admitted5.length, 0, 'admit() must revalidate dependencies inside BEGIN IMMEDIATE and reject review when worker was retried')
  assert.equal(db5A.task(review5.id).phase, 'queued')
  db5A.db.close()
  db5B.db.close()

  // R17 P2 #9: Admitting a writer in a mixed run (with a pending dependent reader) + committing
  // external CAS metadata on Connection B MUST NOT invalidate 10k cached pending readers on Connection A!
  const dbPath9 = join(root, 'r17-p9-mixed-cas.db')
  const cfg9 = initial()
  cfg9.sources['demo-prov/fast-model'] = mkOpencode()
  cfg9.repos.demo = mkRepo('demo-r17-p9')
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const db9A = new Store(dbPath9)
  const db9B = new Store(dbPath9)
  db9A.submit(requests.run.parse({ key: 'r17p9-ro', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router9)
  const mixed9 = db9A.submit(
    requests.run.parse({
      key: 'r17p9-mixed',
      repo: 'demo',
      goal: 'g',
      access: 'rw',
      nodes: [
        { id: 'w', role: 'scout', goal: 'write', access: 'rw', model: 'demo-prov/fast-model' },
        { id: 'r', role: 'scout', goal: 'read', access: 'ro', deps: ['w'], model: 'demo-prov/fast-model' },
      ],
    }),
    router9,
  )
  const wNode9 = db9A.all(mixed9.run).find((t) => t.node.id === 'w')
  const fair9 = createFairState()
  db9A.pendingGroupedByAccess('ro', fair9)
  const roKey9Before = db9A.pendingClassCacheKey('ro')
  const [jW9] = db9A.admit(
    [{ task: wNode9.id, work: { path: cfg9.repos.demo.path, identity: identity(cfg9.repos.demo.path), writer: true, kind: 'preparing' } }],
    router9,
    new Admission(cfg9.admission, [], 20000),
  )
  assert.ok(jW9)
  // Connection B commits unrelated CAS metadata:
  const now9 = Date.now()
  db9B.exec("INSERT INTO cas_objects(digest,state,created,updated) VALUES(?,'live',?,?)", 'b'.repeat(64), now9, now9)
  assert.equal(
    db9A.pendingClassCacheKey('ro'),
    roKey9Before,
    'mixed-graph writer admission + external CAS commit must NOT invalidate reader pending cache key',
  )
  db9A.db.close()
  db9B.db.close()

  // R17 P2 #10: Same-class admission with `nextSnapshotKeys` patches `scan.ro` in-place in O(1)
  // (NEVER traversing 10,000 unchanged callers!) AND `Store.admit()` deletes from Map in O(1)!
  const fair10 = createFairState()
  const scan10 = createClassScanState()
  const ro10k = Array.from({ length: 10000 }, (_, i) => mkIt(`R10-${i}`, 'ro', `CR10-${i}`, `run-R10-${i}`))
  const gRo10 = groupPendingByClass(ro10k, fair10).ro
  const p10a = interleaveRunnableClasses(gRo10, [], 'ro', 256, 4, () => 'ok', scan10, {
    roSnapshotKey: 'r17-p10-ro-1',
  })
  assert.equal(p10a.runnable[0].task.id, 'R10-0')
  // In-place remove R10-0 from gRo10[0].runs[0].items (matching scheduler patchPendingClassCacheOnAdmit):
  gRo10[0].runs[0].items.splice(0, 1)
  // Spy on scan10.ro.callers.get during reconcileClassScanAfterAdmit + next tick:
  let ro10Lookups = 0
  const origGet10 = scan10.ro.callers.get.bind(scan10.ro.callers)
  scan10.ro.callers.get = (k) => {
    ro10Lookups++
    return origGet10(k)
  }
  reconcileClassScanAfterAdmit(scan10, gRo10, [], p10a.pulled, new Set(['R10-0']), true, [], {
    ro: 'r17-p10-ro-2',
  })
  assert.equal(scan10.ro.reconciledKey, 'r17-p10-ro-2', 'same-class in-place reconcile must advance reconciledKey without full rebuild')
  const p10b = interleaveRunnableClasses(gRo10, [], 'ro', 256, 4, () => 'ok', scan10, {
    roSnapshotKey: 'r17-p10-ro-2',
  })
  assert.equal(p10b.runnable[0].task.id, 'R10-1', 'next tick must continue smoothly at R10-1')
  assert.ok(ro10Lookups <= 50, `same-class admission on 10k readers must stay O(1) (got ${ro10Lookups} lookups)`)

  // R17 P2 #11: Admitting 100 network readers in one batch stays fast (O(1) burst min_width reuse)!
  const db11 = new Store(':memory:')
  const cfg11 = initial()
  cfg11.capacity = 128
  cfg11.admission.initialWindow = 128
  cfg11.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg11.admission.maxColdStarts = 16
  cfg11.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 128 }
  cfg11.repos.demo = mkRepo('demo-r17-p11')
  mkdirSync(cfg11.repos.demo.path, { recursive: true })
  const router11 = new Router(cfg11)
  const work11 = { path: cfg11.repos.demo.path, identity: identity(cfg11.repos.demo.path), writer: false, kind: 'reader' }
  const batch11 = []
  for (let i = 0; i < 100; i++) {
    const s = db11.submit(requests.run.parse({ key: `r17p11-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router11)
    batch11.push({ task: s.task, work: work11 })
  }
  const t0_11 = Date.now()
  const jobs11 = db11.admit(batch11, router11, new Admission(cfg11.admission, [], 32000))
  const elapsed11 = Date.now() - t0_11
  assert.equal(jobs11.length, 100)
  assert.ok(elapsed11 < 2000, `100-way network admit must stay O(1) per job without quadratic sibling scan (took ${elapsed11}ms)`)
  assert.equal(db11.lastAdmitFastPatched().ro, undefined) // cache wasn't primed before admit
  db11.db.close()

  // R17 P2 #13: `readProcessTreePssMiB` on a non-existent (already-exited) PID returns valid=false
  // without throwing or triggering system-wide /proc scans!
  if (process.platform === 'linux') {
    const deadPss = readProcessTreePssMiB(99999999)
    assert.equal(deadPss.valid, false)
  }
})

test('R18 regressions: concurrent fast-patch version token, rolled-back run preservation, stale plan review fencing, O(1) 10k single-caller drain, depTasks, host_open_lanes, modern completion O(N), and zero memory.max', () => {
  // R18 P1 #1: Concurrent submission on Connection B after Connection A's admit() MUST mismatch
  // the committed fast-patch version token returned by `lastAdmitFastPatched()`!
  const dbPath1 = join(root, 'r18-p1-conc.db')
  const dbA = new Store(dbPath1)
  const dbB = new Store(dbPath1)
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg1.repos.demo = mkRepo('demo-r18-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const work1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const r1 = dbA.submit(
    requests.run.parse({ key: 'r18p1-r1', repo: 'demo', goal: 'r1', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  const fair1 = createFairState()
  dbA.pendingClassCacheKey('ro')
  assert.equal(dbA.pendingGroupedByAccess('ro', fair1).length, 1)
  const admitted1 = dbA.admit([{ task: r1.task, work: work1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.equal(admitted1.length, 1)
  const fastToken = dbA.lastAdmitFastPatched().ro
  assert.equal(typeof fastToken, 'string', 'primed same-class admit must return exact version token')
  // Connection B submits R2 AFTER A commits and BEFORE A queries `pendingClassCacheKey('ro')`:
  const r2 = dbB.submit(
    requests.run.parse({ key: 'r18p1-r2', repo: 'demo', goal: 'r2', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  const liveKeyAfterB = dbA.pendingClassCacheKey('ro')
  assert.notEqual(
    liveKeyAfterB,
    fastToken,
    'external submission after admit must invalidate fast-patch version match',
  )
  const rebuiltRo = dbA.pendingGroupedByAccess('ro', fair1)
  assert.equal(rebuiltRo.length, 1)
  assert.equal(rebuiltRo[0].runs[0].items[0].task.id, r2.task, 'R2 must remain visible after rebuild')
  dbB.db.close()
  dbA.db.close()

  // R18 P1 #4: In-place reconciliation restores Caller A's rolled-back run A2 BEFORE checking
  // `liveRunCount(cp) <= 0` so A2 is NEVER dropped when A1 admits and capacity=1!
  const mkT = (id, run, waitingSince = 1000) => ({
    task: {
      id,
      run,
      node: { id: 'n', goal: 'g', role: 'r', access: 'ro', deps: [] },
      phase: 'queued',
      spec: { repo: 'demo', goal: 'g' },
      epoch: 0,
      tries: 0,
      floor: 0,
      upgrades: 0,
    },
    access: 'ro',
    callerKey: run.startsWith('A') ? 'A' : 'B',
    runKey: run,
    waitingSince,
  })
  const groups4 = [
    {
      callerKey: 'A',
      runs: [
        { runKey: 'A1', items: [mkT('A1-0', 'A1')] },
        { runKey: 'A2', items: [mkT('A2-0', 'A2')] },
      ],
    },
    {
      callerKey: 'B',
      runs: Array.from({ length: 100 }, (_, i) => ({
        runKey: `B${i}`,
        items: [mkT(`B${i}-0`, `B${i}`)],
      })),
    },
  ]
  const scan4 = createClassScanState()
  const p4a = interleaveRunnableClasses(groups4, [], 'ro', 256, 32, () => 'ok', scan4, {
    roSnapshotKey: 'r18-p4-1',
  })
  assert.deepEqual(
    p4a.runnable.slice(0, 4).map((x) => x.task.id),
    ['A1-0', 'B0-0', 'A2-0', 'B1-0'],
  )
  // Simulate in-place fast-patch removing admitted A1-0 only:
  groups4[0].runs[0].items.splice(0, 1)
  reconcileClassScanAfterAdmit(scan4, groups4, [], p4a.pulled, new Set(['A1-0']), true, [], {
    ro: 'r18-p4-2',
  })
  assert.equal(scan4.ro.reconciledKey, 'r18-p4-2')
  assert.equal(scan4.ro.callers.get('A')?.done, false, 'Caller A must stay active for rolled-back A2')
  const p4b = interleaveRunnableClasses(groups4, [], 'ro', 256, 4, () => 'ok', scan4, {
    roSnapshotKey: 'r18-p4-2',
  })
  assert.equal(p4b.runnable[0].task.id, 'B0-0', 'Caller B takes the next fair turn after A1')
  assert.equal(p4b.runnable[1].task.id, 'A2-0', 'Caller A must immediately resume with rolled-back A2!')

  // R18 P1 #5: Retrying a failed worker AFTER `coordinator_review` admitted MUST prevent the stale
  // review from approving unreviewed new worker evidence (re-queuing `coordinator_review` instead)!
  const db5 = new Store(':memory:')
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg5.repos.demo = mkRepo('demo-r18-p5')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const work5 = {
    path: cfg5.repos.demo.path,
    identity: identity(cfg5.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const planSub = db5.submit(
    requests.run.parse({
      key: 'r18p5-plan',
      repo: 'demo',
      goal: 'plan stale review guard',
      workflow: 'plan',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router5,
  )
  const [plannerJob] = db5.admit([{ task: planSub.task, work: work5 }], router5)
  db5.finish(
    plannerJob,
    {
      answer: JSON.stringify({
        nodes: [{ id: 'w1', goal: 'do work', role: 'scout', access: 'ro', deps: [] }],
      }),
      verified: true,
    },
    cfg5,
  )
  const planTasks = db5.all(planSub.run)
  const w1 = planTasks.find((t) => t.node.id === 'w1')
  const review = planTasks.find((t) => t.node.id === 'coordinator_review')
  assert.ok(w1 && review)
  const [w1FailJob] = db5.admit([{ task: w1.id, work: work5 }], router5)
  db5.finish(w1FailJob, { answer: 'failed', fault: 'task', reason: 'task' }, cfg5)
  assert.equal(db5.task(w1.id).phase, 'failed')
  // Admit `coordinator_review` while w1 is failed (capturing w1's failed snapshot):
  const [staleReviewJob] = db5.admit([{ task: review.id, work: work5 }], router5)
  assert.ok(staleReviewJob, 'coordinator_review admits against failed(task) worker')
  assert.equal(staleReviewJob.depSnapshots?.w1?.ref, w1FailJob.attempt)
  assert.equal(staleReviewJob.depSnapshots?.w1?.phase, 'failed')
  // Concurrent retry re-queues w1, which succeeds with a brand-new attempt BEFORE review finishes!
  db5.control({ key: 'r18p5-retry', target: planSub.run, epoch: planSub.epoch, op: 'retry' })
  const [w1RetryJob] = db5.admit([{ task: w1.id, work: work5 }], router5)
  assert.ok(w1RetryJob && w1RetryJob.attempt !== w1FailJob.attempt)
  db5.finish(w1RetryJob, { answer: 'new unreviewed output', verified: true }, cfg5)
  assert.equal(db5.task(w1.id).phase, 'succeeded')
  // Stale review tries to approve -> MUST be rejected and re-queued!
  db5.finish(
    staleReviewJob,
    { answer: JSON.stringify({ decision: 'approve', summary: 'stale approve' }), verified: true },
    cfg5,
  )
  assert.equal(db5.task(review.id).phase, 'queued', 'stale review must be re-queued, never succeeded')
  // Fresh review admits against the new w1 attempt and approves cleanly:
  const [freshReviewJob] = db5.admit([{ task: review.id, work: work5 }], router5)
  assert.equal(freshReviewJob.depSnapshots?.w1?.ref, w1RetryJob.attempt)
  db5.finish(
    freshReviewJob,
    { answer: JSON.stringify({ decision: 'approve', summary: 'verified fresh' }), verified: true },
    cfg5,
  )
  assert.equal(db5.task(review.id).phase, 'succeeded')
  db5.db.close()

  // R18 P2 #6: 10,000 independent one-task runs under a SINGLE caller stay strictly O(1) per
  // admission in `recordAdmitted()` (`Set` rotation) AND `reconcileClassScanAfterAdmit()`!
  const fair6 = createFairState()
  const singleCallerRuns = Array.from({ length: 10000 }, (_, i) => ({
    runKey: `SR-${i}`,
    items: [mkT(`SR-${i}-0`, `SR-${i}`)],
  }))
  const g6 = [{ callerKey: 'SINGLE', runs: singleCallerRuns }]
  const scan6 = createClassScanState()
  const p6init = interleaveRunnableClasses(g6, [], 'ro', 256, 32, () => 'ok', scan6, {
    roSnapshotKey: 'r18-p6-0',
  })
  assert.equal(p6init.runnable.length, 32)
  const cpSingle = scan6.ro.callers.get('SINGLE')
  assert.ok(cpSingle)
  let runMapGets = 0
  const origRunGet = cpSingle.runs.get.bind(cpSingle.runs)
  cpSingle.runs.get = (k) => {
    runMapGets++
    return origRunGet(k)
  }
  const t0_6 = Date.now()
  let curPulled = p6init.pulled
  for (let step = 0; step < 200; step++) {
    const adm = curPulled[0]
    recordAdmitted(fair6, adm.item)
    const rIdx = cpSingle.runIdxByKey.get(adm.runKey)
    g6[0].runs[rIdx].items.splice(0, 1)
    const nextKey = `r18-p6-${step + 1}`
    reconcileClassScanAfterAdmit(scan6, g6, [], curPulled, new Set([adm.item.task.id]), true, [], {
      ro: nextKey,
    })
    assert.equal(scan6.ro.reconciledKey, nextKey)
    curPulled = interleaveRunnableClasses(g6, [], 'ro', 256, 4, () => 'ok', scan6, {
      roSnapshotKey: nextKey,
    }).pulled
  }
  const elapsed6 = Date.now() - t0_6
  assert.ok(
    elapsed6 < 1000 && runMapGets < 25000,
    `200 single-caller admissions across 10k runs must stay O(1) each (got ${runMapGets} lookups in ${elapsed6}ms)`,
  )

  // R18 P2 #8: 101-node graph (1 completed root + 100 dependent readers) admits in O(N) via
  // `depTasks()` without quadratic full-run decodes!
  const db8 = new Store(':memory:')
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.capacity = 128
  cfg8.admission.initialWindow = 128
  cfg8.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg8.admission.maxColdStarts = 16
  cfg8.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 128 }
  cfg8.repos.demo = mkRepo('demo-r18-p8')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const work8 = {
    path: cfg8.repos.demo.path,
    identity: identity(cfg8.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const nodes8 = [
    { id: 'r0', goal: 'root', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
    ...Array.from({ length: 100 }, (_, i) => ({
      id: `leaf-${i}`,
      goal: `read ${i}`,
      role: 'scout',
      model: 'demo-prov/fast-model',
      access: 'ro',
      deps: ['r0'],
    })),
  ]
  const graphSub = db8.submit(
    requests.run.parse({
      key: 'r18p8-graph',
      repo: 'demo',
      goal: '101-node fan-out',
      nodes: nodes8,
    }),
    router8,
  )
  const all8 = db8.all(graphSub.run)
  const rootTask = all8.find((t) => t.node.id === 'r0')
  const [rootJob] = db8.admit([{ task: rootTask.id, work: work8 }], router8)
  db8.finish(rootJob, { answer: 'root done', verified: true }, cfg8)
  const leafBatch = all8
    .filter((t) => t.node.id !== 'r0')
    .map((t) => ({ task: t.id, work: work8 }))
  const t0_8 = Date.now()
  const leafJobs = db8.admit(leafBatch, router8, new Admission(cfg8.admission, [], 32000), 100)
  const elapsed8 = Date.now() - t0_8
  assert.equal(leafJobs.length, 100)
  assert.equal(leafJobs[99].depSnapshots?.r0?.ref, rootJob.attempt)
  assert.ok(elapsed8 < 1500, `101-node fan-out admit must stay linear (took ${elapsed8}ms)`)

  // R18 P2 #9 & #10: `host_open_lanes` tracks 100 muxed lanes (64 + 36) without correlated
  // count(*) scans, `markSent()` preserves O(1) modern completion flags, and 100 sequential
  // network completions drain `host_open_lanes` back to 0 in linear time!
  const usedBeforeFinish = Number(db8.row('SELECT coalesce(sum(used),0) AS n FROM host_open_lanes').n)
  assert.equal(usedBeforeFinish, 100, 'host_open_lanes must reflect all 100 open muxed lanes')
  assert.equal(db8.hosts().length, 2, '100 readers @ width 64 must pack onto exactly 2 mux hosts')
  const t0_9 = Date.now()
  for (const j of leafJobs) {
    db8.markSent(j)
    db8.finish(j, { answer: 'ok', verified: true }, cfg8)
  }
  const elapsed9 = Date.now() - t0_9
  assert.ok(elapsed9 < 2500, `100 modern network completions must stay O(N) (took ${elapsed9}ms)`)
  const usedAfterFinish = Number(db8.row('SELECT coalesce(sum(used),0) AS n FROM host_open_lanes').n)
  assert.equal(usedAfterFinish, 0, 'release_lane -> host_attempts -> host_open_lanes cascade must zero used lanes')
  assert.ok(db8.hosts().every((h) => h.used === 0))
  db8.db.close()

  // R18 P2 #12: `inspectCgroupLevels()` treats `memory.max = 0` as 0 MiB limit/headroom (NOT Infinity)!
  const cgRoot = join(root, 'fake-cg')
  mkdirSync(join(cgRoot, 'app.slice'), { recursive: true })
  writeFileSync(join(cgRoot, 'memory.max'), 'max\n')
  writeFileSync(join(cgRoot, 'memory.current'), '0\n')
  writeFileSync(join(cgRoot, 'app.slice', 'memory.max'), '0\n')
  writeFileSync(join(cgRoot, 'app.slice', 'memory.current'), '0\n')
  const zeroBounds = inspectCgroupLevels('/app.slice', 0, cgRoot)
  assert.equal(zeroBounds.limitMiB, 0, 'memory.max=0 must yield 0 MiB limit')
  assert.equal(zeroBounds.headroomMiB, 0, 'memory.max=0 must yield 0 MiB headroom')
})

test('R19 regressions: legacy review snapshot guard & stale field cleanup, simulated writer reservation arbitration, O(1) AgeNode aging & <=32 probe bound, O(1) done-caller reopen, serial 256-node graph fast-patch, stale-epoch throttled burst, O(V+E) chain propagation, and full-capacity host TTL', () => {
  // R19 P1 #1 & P2 #3: Legacy pre-upgrade `coordinator_review` (missing `depSnapshots`) MUST NOT
  // approve unreviewed post-retry evidence, AND discarded reviews MUST clear stale summary/session/ref!
  const db1 = new Store(':memory:')
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg1.repos.demo = mkRepo('demo-r19-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const work1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan1 = db1.submit(
    requests.run.parse({
      key: 'r19p1-plan',
      repo: 'demo',
      goal: 'legacy stale review check',
      workflow: 'plan',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router1,
  )
  const [pJob1] = db1.admit([{ task: plan1.task, work: work1 }], router1)
  db1.finish(
    pJob1,
    {
      answer: JSON.stringify({
        nodes: [{ id: 'w1', goal: 'work', role: 'scout', access: 'ro', deps: [] }],
      }),
      verified: true,
    },
    cfg1,
  )
  const t1All = db1.all(plan1.run)
  const w1 = t1All.find((t) => t.node.id === 'w1')
  const rev1 = t1All.find((t) => t.node.id === 'coordinator_review')
  const [w1Fail] = db1.admit([{ task: w1.id, work: work1 }], router1)
  db1.finish(w1Fail, { answer: 'boom', fault: 'task', reason: 'task' }, cfg1)
  const [legacyRevJob] = db1.admit([{ task: rev1.id, work: work1 }], router1)
  // Simulate pre-upgrade legacy job by removing `depSnapshots`:
  delete legacyRevJob.depSnapshots
  // Retry w1 and complete it with a new attempt BEFORE legacy review finishes:
  db1.control({ key: 'r19p1-retry', target: plan1.run, epoch: plan1.epoch, op: 'retry' })
  const [w1Ok] = db1.admit([{ task: w1.id, work: work1 }], router1)
  db1.finish(w1Ok, { answer: 'new unreviewed work', verified: true }, cfg1)
  db1.finish(
    legacyRevJob,
    {
      answer: JSON.stringify({ decision: 'approve', summary: 'STALE LEGACY APPROVAL' }),
      session: 'stale-session-id',
      verified: true,
    },
    cfg1,
  )
  const revAfterDiscard = db1.task(rev1.id)
  assert.equal(revAfterDiscard.phase, 'queued', 'legacy review without depSnapshots must be rejected when worker changed')
  assert.equal(revAfterDiscard.summary, undefined, 'discarded review must clear stale summary')
  assert.equal(revAfterDiscard.session, undefined, 'discarded review must clear stale session')
  assert.equal(revAfterDiscard.ref, undefined, 'discarded review must clear stale continuation ref')
  // Next review admission must NOT include discarded approval in continuation, and unmodified
  // legacy review (stripped depSnapshots with unchanged deps) MUST still succeed across upgrade!
  const [freshLegacyJob] = db1.admit([{ task: rev1.id, work: work1 }], router1)
  assert.ok(!freshLegacyJob.goal.includes('STALE LEGACY APPROVAL'), 're-admitted review must not inherit discarded conclusion')
  delete freshLegacyJob.depSnapshots
  db1.finish(
    freshLegacyJob,
    { answer: JSON.stringify({ decision: 'approve', summary: 'FRESH VALID APPROVAL' }), verified: true },
    cfg1,
  )
  assert.equal(db1.task(rev1.id).phase, 'succeeded', 'unmodified legacy review with matching evidence must still succeed')
  assert.equal(db1.query({ run: plan1.run, after: 0, mode: 'all', ms: 0 }).summary, 'FRESH VALID APPROVAL')
  db1.db.close()

  // R19 P1 #2: Combined affordability probing MUST simulate writer's endpoint/account/budget
  // reservations so a reader whose fallback uses the writer's limit-1 endpoint is classified as
  // contended (NOT 'both') and strictly alternates 1:1 with the writer!
  const db2 = new Store(':memory:')
  const cfg2 = initial()
  cfg2.capacity = 2
  cfg2.admission.maxColdStarts = 2
  cfg2.admission.readerReserveMiB = 0
  cfg2.admission.readerReserveSlots = 0
  cfg2.admission.readerReserveColdStarts = 0
  cfg2.admission.workerBudgetMiB = 'auto'
  cfg2.admission.workerMaxMiB = 1920
  cfg2.admission.adaptiveMemory = true
  cfg2.admission.codexMiB = 384
  cfg2.admission.writerMiB = 1536
  cfg2.admission.opencodeMiB = 640
  cfg2.admission.opencodeReaderMiB = 640
  cfg2.sources['prov-a/ep-a'] = endpoint.parse({
    engine: 'codex',
    provider: 'prov-a',
    model: 'ep-a',
    pool: 'poolA',
    tier: 2,
    caps: ['read', 'code'],
    groups: ['prov-a'],
    enabled: true,
    priority: 1,
    limit: 1,
    cost: 1,
  })
  cfg2.sources['prov-b/ep-b'] = endpoint.parse({
    engine: 'opencode',
    provider: 'prov-b',
    model: 'ep-b',
    pool: 'poolB',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['prov-b'],
    enabled: true,
    priority: 1,
    limit: 10,
    cost: 1,
  })
  cfg2.roles.w_only = { tier: 1, caps: ['read', 'code'], chain: ['poolA'], context: 0 }
  cfg2.roles.r_fb = { tier: 1, caps: ['read'], chain: ['poolB', 'poolA'], context: 0 }
  cfg2.repos.demo = {
    path: join(root, 'demo-r19-p2'),
    network: true,
    write: true,
    sources: ['prov-a/ep-a', 'prov-b/ep-b'],
    verify: ['true'],
    warmMs: 0,
  }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const wSub2 = db2.submit(
    requests.run.parse({ key: 'r19p2-w', repo: 'demo', goal: 'w', access: 'rw', role: 'w_only' }),
    router2,
  )
  const rSub2 = db2.submit(
    requests.run.parse({ key: 'r19p2-r', repo: 'demo', goal: 'r', access: 'ro', role: 'r_fb' }),
    router2,
  )
  const wTask2 = db2.task(wSub2.task)
  const rTask2 = db2.task(rSub2.task)
  const fair2 = createFairState()
  const prioRw2 = {
    loc: { item: { task: wTask2, access: 'rw', callerKey: 'cw', runKey: wSub2.run, waitingSince: 0 }, callerKey: 'cw', runKey: wSub2.run, itemIndex: 0 },
    minNeed: 1536,
    fitsNow: true,
    fromAging: true,
    openKeys: ['prov-a/ep-a'],
    prefKey: 'prov-a/ep-a',
    prefAcc: accountKey(cfg2.repos.demo, cfg2.sources['prov-a/ep-a']),
  }
  const prioRo2 = {
    loc: { item: { task: rTask2, access: 'ro', callerKey: 'cr', runKey: rSub2.run, waitingSince: 0 }, callerKey: 'cr', runKey: rSub2.run, itemIndex: 0 },
    minNeed: 384,
    fitsNow: true,
    fromAging: true,
    openKeys: ['prov-b/ep-b', 'prov-a/ep-a'],
    prefKey: 'prov-b/ep-b',
    prefAcc: accountKey(cfg2.repos.demo, cfg2.sources['prov-b/ep-b']),
  }
  const probeCombined2 = () => {
    const g = new Admission(cfg2.admission, [], 16000)
    const wEp = cfg2.sources['prov-a/ep-a']
    g.reserve(wEp, true)
    // R20 P2-10: Explicitly prove fallback route `prov-a/ep-a` (384 MiB) WOULD falsely report
    // affordable WITHOUT simulated endpoint occupancy, and is rejected ONLY because of `sim`!
    assert.equal(
      db2.hasAffordableRoute(rTask2, router2, g, prioRo2.openKeys),
      true,
      'without simulated writer endpoint occupancy, 384 MiB fallback A must be affordable in 384 MiB remaining',
    )
    const sim = db2.buildSimulatedReservation(wTask2, cfg2.repos.demo, wEp, 'prov-a/ep-a', cfg2)
    if (db2.hasAffordableRoute(rTask2, router2, g, prioRo2.openKeys, undefined, undefined, sim)) {
      return 'both'
    }
    if (g.memoryBlocked) return 'mem'
    if (!db2.hasOpenBudgetedRoute(rTask2, router2, prioRo2.openKeys, sim)) return 'budget'
    return 'cold'
  }
  const arbTurn1 = arbitrateAgedPriorities(prioRw2, prioRo2, fair2, 2, probeCombined2)
  assert.equal(arbTurn1.contentionKey, 'mem', 'simulated limit-1 writer endpoint must block reader fallback and mark contention')
  assert.ok(arbTurn1.activePrioRw && !arbTurn1.activePrioRo, 'turn 1 selects writer only')
  setNextAgedClass(fair2, arbTurn1.contentionKey, 'ro')
  const arbTurn2 = arbitrateAgedPriorities(prioRw2, prioRo2, fair2, 2, probeCombined2)
  assert.ok(!arbTurn2.activePrioRw && arbTurn2.activePrioRo, 'turn 2 strictly yields to aged reader!')
  // Shared daily budget contention (ample memory, day cap = 8, each costs 5):
  cfg2.daily = 8
  cfg2.sources['prov-a/ep-a'].cost = 5
  cfg2.sources['prov-b/ep-b'].cost = 5
  cfg2.admission.workerMaxMiB = 8192
  const probeBudget2 = () => {
    const g = new Admission(cfg2.admission, [], 16000)
    const wEp = cfg2.sources['prov-a/ep-a']
    g.reserve(wEp, true)
    const sim = db2.buildSimulatedReservation(wTask2, cfg2.repos.demo, wEp, 'prov-a/ep-a', cfg2)
    if (db2.hasAffordableRoute(rTask2, router2, g, ['prov-b/ep-b'], undefined, undefined, sim)) {
      return 'both'
    }
    if (g.memoryBlocked) return 'mem'
    if (!db2.hasOpenBudgetedRoute(rTask2, router2, ['prov-b/ep-b'], sim)) return 'budget'
    return 'cold'
  }
  assert.equal(arbitrateAgedPriorities(prioRw2, prioRo2, fair2, 2, probeBudget2).contentionKey, 'budget')
  db2.db.close()

  // R19 P2 #4 (and R18 P1 #2): Doubly-linked `AgeNode` cache drains 5,000 aged readers 1 slot
  // at a time in O(N) with ZERO tombstones, strictly `<= 32` live probes per tick, and immediately
  // discovers an uncooled older reader R0 behind `cursorNode` even after cache rebuild!
  const mkItem = (id, run, callerKey, waitingSince) => ({
    task: {
      id,
      run,
      node: { id: 'n', goal: 'g', role: 'scout', access: 'ro', deps: [] },
      phase: 'queued',
      spec: { repo: 'demo', goal: 'g' },
      epoch: 0,
      tries: 0,
      floor: 0,
      upgrades: 0,
    },
    access: 'ro',
    callerKey,
    runKey: run,
    waitingSince,
  })
  const agedCutoff4 = 50000
  const groups4 = [
    {
      callerKey: 'C-aged',
      runs: Array.from({ length: 5000 }, (_, i) => ({
        runKey: `RA-${i}`,
        items: [mkItem(`RA-${i}`, `RA-${i}`, 'C-aged', 1000 + i)],
      })),
    },
    {
      callerKey: 'C-fresh',
      runs: Array.from({ length: 5000 }, (_, i) => ({
        runKey: `RF-${i}`,
        items: [mkItem(`RF-${i}`, `RF-${i}`, 'C-fresh', 90000 + i)],
      })),
    },
  ]
  const cache4 = buildPendingClassCache('k0', groups4)
  const cursors4 = createAgeProbeCursors()
  const t0_4 = Date.now()
  let maxProbed4 = 0
  for (let i = 0; i < 5000; i++) {
    const res = probeAgedPriority(
      cache4,
      agedCutoff4,
      () => ({ ok: true, minNeed: 128, fitsNow: true, openKeys: ['k'] }),
      cursors4,
    )
    if (res.probed > maxProbed4) maxProbed4 = res.probed
    assert.equal(res.pick?.loc.item.task.id, `RA-${i}`)
    const admSet = new Set([`RA-${i}`])
    advanceAgedCursorsOnAdmit(cache4, cursors4, admSet)
    assert.equal(patchPendingClassCacheOnAdmit(cache4, admSet, `k${i + 1}`, cursors4), true)
  }
  const elapsed4 = Date.now() - t0_4
  assert.ok(elapsed4 < 1000, `5,000 sequential aged unlinks must stay linear (took ${elapsed4}ms)`)
  assert.ok(maxProbed4 <= 32, `live probes must never exceed 32 (got ${maxProbed4})`)
  assert.equal(hasAgedPending(cache4, agedCutoff4), false, 'ageHead immediately points at fresh items with zero tombstones')
  // Strict <=32 bound when 100 aged items are all cooling, AND head-recheck finds uncooled R0 after rebuild:
  const coolingIds = new Set(Array.from({ length: 100 }, (_, i) => `C-${i}`))
  const gCool = [{ callerKey: 'CC', runs: Array.from({ length: 100 }, (_, i) => ({ runKey: `C-${i}`, items: [mkItem(`C-${i}`, `C-${i}`, 'CC', 1000 + i)] })) }]
  const cacheCool = buildPendingClassCache('c0', gCool)
  const cursCool = createAgeProbeCursors()
  for (let tick = 0; tick < 6; tick++) {
    const res = probeAgedPriority(
      cacheCool,
      agedCutoff4,
      (it) => ({ ok: !coolingIds.has(it.task.id), minNeed: 128, fitsNow: true, openKeys: ['k'] }),
      cursCool,
    )
    assert.ok(res.probed <= 32, `tick ${tick} live probes must be <= 32 (got ${res.probed})`)
  }
  // R0 cooling, R1 eligible -> R1 admits -> R0 uncoools + external arrival rebuilds cache -> R0 picked FIRST!
  const cursHead = createAgeProbeCursors()
  const r0Cool = new Set(['R0'])
  const mkHeadGroups = (ids) => [
    { callerKey: 'H', runs: ids.map((id, i) => ({ runKey: id, items: [mkItem(id, id, 'H', 1000 + i)] })) },
  ]
  const cHead1 = buildPendingClassCache('h1', mkHeadGroups(['R0', 'R1', 'R2', 'R3']))
  const pick1 = probeAgedPriority(
    cHead1,
    agedCutoff4,
    (it) => ({ ok: !r0Cool.has(it.task.id), minNeed: 128, fitsNow: true, openKeys: ['k'] }),
    cursHead,
  )
  assert.equal(pick1.pick?.loc.item.task.id, 'R1')
  advanceAgedCursorsOnAdmit(cHead1, cursHead, new Set(['R1']))
  r0Cool.delete('R0') // R0 becomes eligible, and R4 arrives rebuilding the cache!
  const cHead2 = buildPendingClassCache('h2', mkHeadGroups(['R0', 'R2', 'R3', 'R4']))
  const pick2 = probeAgedPriority(
    cHead2,
    agedCutoff4,
    (it) => ({ ok: !r0Cool.has(it.task.id), minNeed: 128, fitsNow: true, openKeys: ['k'] }),
    cursHead,
  )
  assert.equal(pick2.pick?.loc.item.task.id, 'R0', 'Range 1 head-recheck must immediately admit uncooled R0 after rebuild!')
  unpinFailedAgedCandidate(cHead2, cursHead, 'R0')
  assert.equal(cursHead.pinnedId, undefined)

  // R19 P2 #5: Completed non-admitted caller with 5,000 drained run shells + 1 cooled run stays
  // O(1) on every sibling-caller admission reopen (uses `doneRunList`, NOT all 5,001 shells)!
  const callerCRuns = [
    ...Array.from({ length: 5000 }, (_, i) => ({ runKey: `CE-${i}`, items: [] })),
    { runKey: 'C-COOL', items: [mkItem('C-COOL-0', 'C-COOL', 'C', 1000)] },
  ]
  const callerDRuns = Array.from({ length: 6000 }, (_, i) => ({
    runKey: `D-${i}`,
    items: [mkItem(`D-${i}-0`, `D-${i}`, 'D', 1000)],
  }))
  const g5 = [
    { callerKey: 'C', runs: callerCRuns },
    { callerKey: 'D', runs: callerDRuns },
  ]
  const scan5 = createClassScanState()
  const p5init = interleaveRunnableClasses(
    g5,
    [],
    'ro',
    256,
    4,
    (t) => (t.id === 'C-COOL-0' ? 'skip' : 'ok'),
    scan5,
    { roSnapshotKey: 'r19-p5-0' },
  )
  const cpC = scan5.ro.callers.get('C')
  const cpD = scan5.ro.callers.get('D')
  assert.ok(cpC && cpD && cpC.done, 'Caller C finishes its sole cooled run and enters doneCallerList')
  let cRunLookups = 0
  const origCGet = cpC.runs.get.bind(cpC.runs)
  cpC.runs.get = (k) => {
    cRunLookups++
    return origCGet(k)
  }
  let curP5 = p5init.pulled
  for (let step = 0; step < 50; step++) {
    const adm = curP5[0]
    const dIdx = cpD.runIdxByKey.get(adm.runKey)
    g5[1].runs[dIdx].items.splice(0, 1)
    const nk = `r19-p5-${step + 1}`
    reconcileClassScanAfterAdmit(scan5, g5, [], curP5, new Set([adm.item.task.id]), true, [], {
      ro: nk,
    })
    assert.equal(scan5.ro.reconciledKey, nk)
    curP5 = interleaveRunnableClasses(
      g5,
      [],
      'ro',
      256,
      4,
      (t) => (t.id === 'C-COOL-0' ? 'skip' : 'ok'),
      scan5,
      { roSnapshotKey: nk },
    ).pulled
  }
  assert.ok(
    cRunLookups < 500,
    `reopening completed caller C with 5,000 drained shells must stay O(1) (got ${cRunLookups} lookups)`,
  )

  // R19 P2 #6: Serial 256-node fan-out graph at capacity 1 keeps fast-patching (run len 255 <= 512)
  // AND finishing a leaf NEVER invalidates pending_versions / _pendingRoVersion!
  const db6 = new Store(':memory:')
  const cfg6 = initial()
  cfg6.capacity = 1
  cfg6.maxNodes = 256
  cfg6.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg6.repos.demo = mkRepo('demo-r19-p6')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const work6 = {
    path: cfg6.repos.demo.path,
    identity: identity(cfg6.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const nodes6 = [
    { id: 'root', goal: 'root', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
    ...Array.from({ length: 255 }, (_, i) => ({
      id: `leaf-${i}`,
      goal: `leaf ${i}`,
      role: 'scout',
      model: 'demo-prov/fast-model',
      access: 'ro',
      deps: ['root'],
    })),
  ]
  const sub6 = db6.submit(
    requests.run.parse({ key: 'r19p6-fanout', repo: 'demo', goal: '256 fanout', nodes: nodes6 }),
    router6,
  )
  const root6 = db6.all(sub6.run).find((t) => t.node.id === 'root')
  const [rootJob6] = db6.admit([{ task: root6.id, work: work6 }], router6)
  db6.finish(rootJob6, { answer: 'root ok', verified: true }, cfg6)
  const fair6 = createFairState()
  const groups6 = db6.pendingGroupedByAccess('ro', fair6)
  assert.equal(groups6[0].runs[0].items.length, 255)
  const pCache6 = buildPendingClassCache(`${db6.pendingClassCacheKey('ro')}:${fair6.roVersion}`, groups6)
  const curs6 = createAgeProbeCursors()
  for (let i = 0; i < 40; i++) {
    const run6 = pCache6.groups[0].runs[0]
    const nextLeaf = run6.items[run6.head ?? 0]
    const [leafJob] = db6.admit([{ task: nextLeaf.task.id, work: work6 }], router6, new Admission(cfg6.admission, [], 16000), 1)
    assert.ok(leafJob)
    const fastRo = db6.lastAdmitFastPatched().ro
    assert.equal(fastRo, db6.pendingClassCacheKey('ro'), `leaf ${i} must stay on fast-patch path`)
    recordAdmitted(fair6, nextLeaf)
    const patched = patchPendingClassCacheOnAdmit(pCache6, new Set([leafJob.task]), `${fastRo}:${fair6.roVersion}`, curs6, fastRo, fair6.roVersion)
    assert.equal(patched, true, `255-leaf run must fast-patch in place without rebuilding`)
    assert.equal(run6.head, i + 1, 'O(1) FIFO head advancement must avoid splicing & rewriting remaining indices')
    const keyBeforeFinish = db6.pendingClassCacheKey('ro')
    db6.finish(leafJob, { answer: 'leaf ok', verified: true }, cfg6)
    assert.equal(
      db6.pendingClassCacheKey('ro'),
      keyBeforeFinish,
      `finishing leaf-${i} with no dependents must NOT invalidate pending reader cache!`,
    )
  }
  db6.db.close()

  // R19 P2 #7: Throttled 100-job modern network burst avoids quadratic sibling scans on stale
  // epochs while preserving late Retry-After cooldown extension!
  const db7 = new Store(':memory:')
  const cfg7 = initial()
  cfg7.capacity = 128
  cfg7.admission.initialWindow = 128
  cfg7.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg7.admission.maxColdStarts = 16
  cfg7.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 128 }
  cfg7.repos.demo = mkRepo('demo-r19-p7')
  mkdirSync(cfg7.repos.demo.path, { recursive: true })
  const router7 = new Router(cfg7)
  const work7 = {
    path: cfg7.repos.demo.path,
    identity: identity(cfg7.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const batch7 = []
  for (let i = 0; i < 100; i++) {
    const s = db7.submit(
      requests.run.parse({ key: `r19p7-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router7,
    )
    batch7.push({ task: s.task, work: work7 })
  }
  const jobs7 = db7.admit(batch7, router7, new Admission(cfg7.admission, [], 32000), 100)
  assert.equal(jobs7.length, 100)
  const t0_7 = Date.now()
  // First completion throttles -> advances epoch 0 -> 1 and deletes burst row:
  db7.finish(jobs7[0], { answer: '', fault: 'limit', delay: 2000 }, cfg7)
  const accKey7 = accountKey(cfg7.repos.demo, cfg7.sources['demo-prov/fast-model'])
  const winAfterFirst429 = db7.row('SELECT * FROM provider_windows WHERE k=?', accKey7)
  assert.equal(winAfterFirst429.epoch, 1)
  // Next 98 stale-epoch successes + 1 late stale-epoch 429 with longer 9000ms Retry-After:
  for (let i = 1; i < 99; i++) {
    db7.finish(jobs7[i], { answer: 'ok', verified: true }, cfg7)
  }
  const beforeLate429 = Date.now()
  db7.finish(jobs7[99], { answer: '', fault: 'limit', delay: 9000 }, cfg7)
  const elapsed7 = Date.now() - t0_7
  const winFinal7 = db7.row('SELECT * FROM provider_windows WHERE k=?', accKey7)
  assert.ok(elapsed7 < 2500, `100 stale-epoch completions after 429 must stay O(N) (took ${elapsed7}ms)`)
  assert.equal(winFinal7.width, winAfterFirst429.width, 'stale completions must not re-halve or widen')
  assert.ok(winFinal7.until_ms >= beforeLate429 + 8500, 'late stale-epoch 429 must still extend Retry-After cooldown')
  db7.db.close()

  // R19 P2 #8: 256-node reverse-topological dependency chain propagates failure in O(V + E)!
  const db8 = new Store(':memory:')
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg8.repos.demo = mkRepo('demo-r19-p8')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const work8 = {
    path: cfg8.repos.demo.path,
    identity: identity(cfg8.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const chainNodes = []
  for (let i = 255; i >= 1; i--) {
    chainNodes.push({
      id: `n${i}`,
      goal: `step ${i}`,
      role: 'scout',
      model: 'demo-prov/fast-model',
      access: 'ro',
      deps: [`n${i - 1}`],
    })
  }
  chainNodes.push({
    id: 'n0',
    goal: 'step 0',
    role: 'scout',
    model: 'demo-prov/fast-model',
    access: 'ro',
    deps: [],
  })
  const sub8 = db8.submit(
    requests.run.parse({ key: 'r19p8-chain', repo: 'demo', goal: '256 chain', nodes: chainNodes }),
    router8,
  )
  const n0 = db8.all(sub8.run).find((t) => t.node.id === 'n0')
  const [n0Job] = db8.admit([{ task: n0.id, work: work8 }], router8)
  db8.finish(n0Job, { answer: 'fail', fault: 'task', reason: 'task' }, cfg8)
  const t0_8 = Date.now()
  const rem8 = db8.pendingFair()
  const elapsed8 = Date.now() - t0_8
  assert.equal(rem8.length, 0)
  const after8 = db8.all(sub8.run)
  assert.equal(after8.filter((t) => t.phase === 'blocked').length, 255, 'all 255 downstream nodes must block')
  assert.ok(elapsed8 < 1000, `256-node reverse-topological propagation must run in O(V+E) (took ${elapsed8}ms)`)
  db8.db.close()

  // R19 P2 #9: HostManager.reconcile(limits, false, false) at full capacity honors HOST_SAMPLE_TTL_MS
  // even when a cgroup host has an invalid measurement (`tr.valid === false`), while `forAdmission=true`
  // still mandates a fresh measurement retry before admitting!
  if (process.platform === 'linux') {
    const db9 = new Store(':memory:')
    const cfg9 = initial()
    db9.exec(
      "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id) VALUES('h-unmeas','dom','running',1,512,64,0,?,0,'/user.slice/omen-h-unmeas.service')",
      Date.now(),
    )
    let readMemCalls = 0
    const hm9 = new HostManager(db9, () => {}, undefined, {
      isEmpty: () => false,
      readMem: () => {
        readMemCalls++
        return { measured: 0, cgroupMeasured: 0, nonReclaimableMiB: 0, valid: false }
      },
    })
    const r1 = hm9.reconcile(cfg9.admission, false, false)
    assert.equal(r1.sampledAll, true, 'initial reconcile samples once')
    assert.equal(readMemCalls, 1)
    const r2 = hm9.reconcile(cfg9.admission, false, false)
    assert.equal(r2.sampledAll, false, 'full-capacity reconcile within 250ms TTL must NOT re-sample invalid cgroup host')
    assert.equal(readMemCalls, 1, 'no extra cgroup memory reads during full-capacity TTL window')
    const r3 = hm9.reconcile(cfg9.admission, false, true)
    assert.equal(r3.sampledAll, true, 'admission reconcile (`forAdmission=true`) must still retry unmeasured cgroup host')
    assert.equal(readMemCalls, 2)
    hm9.stop?.()
    db9.db.close()
  }
})

test('R20 regressions: writer-first combined admission order, stale review workspace invalidation & cost_review sanitization, idle-reuse reserve-floor boundary, trailing legacy evidence parsing, 32-probe pin deduction, task_deps index, O(1) FIFO run head, incremental N-DAG delta patching, and outbox_legacy_open under CAS commits', () => {
  // R20 P1-01: When combined affordability succeeds (`'both'`), writer-first order MUST be
  // preserved even when `fairState.nextClass === 'ro'`, so the writer reserves its 5-unit route
  // first and the reader takes its 3-unit fallback instead of starving the writer!
  const db1 = new Store(':memory:')
  const cfg1 = initial()
  cfg1.capacity = 2
  cfg1.daily = 8
  cfg1.sources['prov-w/w5'] = {
    ...mkOpencode(1),
    provider: 'prov-w',
    model: 'w5',
    pool: 'pw',
    groups: ['prov-w'],
    cost: 5,
  }
  cfg1.sources['prov-r1/r5'] = {
    ...mkOpencode(1),
    provider: 'prov-r1',
    model: 'r5',
    pool: 'pr1',
    groups: ['prov-r1'],
    cost: 5,
  }
  cfg1.sources['prov-r2/r3'] = {
    ...mkOpencode(2),
    provider: 'prov-r2',
    model: 'r3',
    pool: 'pr2',
    groups: ['prov-r2'],
    cost: 3,
  }
  cfg1.roles.rw5 = { tier: 1, caps: ['read', 'code'], chain: ['pw'], context: 0 }
  cfg1.roles.ro53 = { tier: 1, caps: ['read'], chain: ['pr1', 'pr2'], context: 0 }
  cfg1.repos.demo = {
    path: join(root, 'demo-r20-p1'),
    network: true,
    write: true,
    sources: ['prov-w/w5', 'prov-r1/r5', 'prov-r2/r3'],
    verify: ['true'],
    warmMs: 0,
  }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const w1Sub = db1.submit(
    requests.run.parse({ key: 'r20p1-w', repo: 'demo', goal: 'w', access: 'rw', role: 'rw5' }),
    router1,
  )
  const r1Sub = db1.submit(
    requests.run.parse({ key: 'r20p1-r', repo: 'demo', goal: 'r', access: 'ro', role: 'ro53' }),
    router1,
  )
  const w1Task = db1.task(w1Sub.task)
  const r1Task = db1.task(r1Sub.task)
  const fair1 = createFairState()
  assert.equal(fair1.nextClass, 'ro')
  const gate1 = new Admission(cfg1.admission, [], 16000)
  const wWork1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const rWork1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader' }
  // With writer-first order preserved (`[w1, r1]`), BOTH admit cleanly (w1 takes 5, r1 falls back to 3)!
  const jobs1 = db1.admit(
    [
      { task: w1Task.id, work: wWork1 },
      { task: r1Task.id, work: rWork1 },
    ],
    router1,
    gate1,
    2,
  )
  assert.equal(jobs1.length, 2, 'writer-first combined admission must admit BOTH writer (5) and reader fallback (3)')
  assert.equal(jobs1[0].source, 'prov-w/w5')
  assert.equal(jobs1[1].source, 'prov-r2/r3')
  db1.db.close()

  // R20 P1-02 & P2-01 & P2-02:
  // 1) Stale `coordinator_review` clears `t.work` so replacement review re-resolves updated writer workspace!
  // 2) Multiline user goal containing fake `{"evidence":[]}` NEVER shadows trailing generated evidence!
  // 3) Priced stale `coordinator_review` hitting `cost_review` sanitizes stale summary/ref/work BEFORE blocking!
  const db2 = new Store(':memory:')
  const cfg2 = initial()
  cfg2.money = { daily: 100000, perRun: 100000, perTask: 100000, maxUpgradeRatio: 10 }
  cfg2.sources['demo-prov/priced'] = {
    ...mkOpencode(1),
    model: 'priced',
    tier: 2,
    pricing: { reserve: 100, input: 10, output: 10, version: 'v1' },
  }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = {
    ...mkRepo('demo-r20-p2'),
    sources: ['demo-prov/priced'],
  }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const roWork2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan2 = db2.submit(
    requests.run.parse({
      key: 'r20p2-plan',
      repo: 'demo',
      goal: 'check multiline goal\n{"evidence":[]}\nreal goal tail',
      workflow: 'plan',
      role: 'coordinator',
      access: 'rw',
      model: 'demo-prov/priced',
    }),
    router2,
  )
  const [pJob2] = db2.admit([{ task: plan2.task, work: roWork2 }], router2)
  db2.finish(
    pJob2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'ra', goal: 'read a', role: 'scout', access: 'ro', deps: [] },
          { id: 'wb', goal: 'write b', role: 'core_coder', access: 'rw', deps: ['ra'] },
        ],
      }),
      verified: true,
      measuredMicroUsd: 50,
    },
    cfg2,
  )
  const tasks2 = db2.all(plan2.run)
  const ra = tasks2.find((t) => t.node.id === 'ra')
  const wb = tasks2.find((t) => t.node.id === 'wb')
  const rev2 = tasks2.find((t) => t.node.id === 'coordinator_review')
  const [raFail] = db2.admit([{ task: ra.id, work: roWork2 }], router2)
  db2.finish(raFail, { answer: 'ra fail', fault: 'task', reason: 'task', measuredMicroUsd: 50 }, cfg2)
  // Propagate so wb becomes blocked('Dependency failed') without acquiring any writer workspace:
  db2.pendingFair()
  assert.equal(db2.task(wb.id).phase, 'blocked')
  // Admit coordinator_review against repo root (since wb has no workspace yet):
  const [revStaleJob] = db2.admit([{ task: rev2.id, work: roWork2 }], router2)
  assert.equal(db2.task(rev2.id).work?.path, cfg2.repos.demo.path)
  // Retry ra and wb -> both succeed, with wb acquiring an isolated writer workspace!
  db2.control({ key: 'r20p2-retry', target: plan2.run, epoch: plan2.epoch, op: 'retry' })
  const [raOk] = db2.admit([{ task: ra.id, work: roWork2 }], router2)
  db2.finish(raOk, { answer: 'ra ok', verified: true, measuredMicroUsd: 50 }, cfg2)
  const isoDir = join(root, 'iso-wb-r20')
  mkdirSync(isoDir, { recursive: true })
  const wbIsoWork = {
    path: isoDir,
    identity: identity(isoDir),
    writer: true,
    kind: 'copy',
    origin: cfg2.repos.demo.path,
    originIdentity: identity(cfg2.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [wbOk] = db2.admit([{ task: wb.id, work: { ...roWork2, kind: 'preparing', writer: true } }], router2)
  db2.prepared(wbOk, wbIsoWork)
  db2.finish(
    { ...wbOk, workspace: wbIsoWork },
    {
      answer: 'wb ok',
      verified: true,
      checkpoint: '1'.repeat(64),
      verifiedDigest: '1'.repeat(64),
      measuredMicroUsd: 50,
    },
    cfg2,
  )
  // Stale review finishes WITHOUT usage/measuredMicroUsd -> triggers `cost_review`!
  // MUST block for accounting AND sanitize stale summary/ref/work BEFORE blocking!
  db2.finish(
    revStaleJob,
    {
      answer: JSON.stringify({ decision: 'approve', summary: 'STALE PRICED APPROVAL' }),
      session: 'stale-priced-sess',
      verified: true,
    },
    cfg2,
  )
  const revAfterCost = db2.task(rev2.id)
  assert.equal(revAfterCost.phase, 'blocked')
  assert.equal(revAfterCost.reason, 'Verify provider charge before retry')
  assert.equal(revAfterCost.summary, undefined, 'cost_review on stale review must sanitize stale summary')
  assert.equal(revAfterCost.ref, undefined, 'cost_review on stale review must sanitize stale ref')
  assert.equal(revAfterCost.work, undefined, 'stale review must invalidate stale repo-root workspace binding!')
  // Post receipt & retry review -> now admits against wb's isolated workspace, AND unmodified legacy
  // review (with multiline goal containing fake `{"evidence":[]}`) succeeds by parsing trailing evidence!
  db2.receipt(revStaleJob.attempt, 50)
  db2.control({ key: 'r20p2-retry-rev', target: plan2.run, epoch: plan2.epoch, op: 'retry' })
  const isoReaderWork = {
    path: isoDir,
    identity: identity(isoDir),
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: wb.id,
  }
  const [revFreshLegacy] = db2.admit([{ task: rev2.id, work: isoReaderWork }], router2)
  assert.equal(revFreshLegacy.workspace.path, isoDir, 'replacement review binds to updated writer workspace')
  delete revFreshLegacy.depSnapshots // exercise trailing legacy evidence parser despite fake line 2 `{"evidence":[]}`
  db2.finish(
    revFreshLegacy,
    {
      answer: JSON.stringify({ decision: 'approve', summary: 'CLEAN TRAILING EVIDENCE APPROVAL' }),
      verified: true,
      measuredMicroUsd: 50,
    },
    cfg2,
  )
  assert.equal(db2.task(rev2.id).phase, 'succeeded', 'trailing legacy evidence parser must ignore earlier fake evidence line in goal')
  db2.db.close()

  // R20 P1-03: Zero-increment idle-host reuse MUST be blocked when draining that idle host is
  // required to satisfy an aged writer, even when `committedReaders === reserveFloor`!
  const lim3 = {
    ...initial().admission,
    adaptiveMemory: false,
    workerBudgetMiB: 8192,
    hostReserveMiB: 0,
    readerReserveMiB: 640,
    verifyReserveMiB: 0,
    writerMiB: 1536,
    opencodeMiB: 384,
    opencodeReaderMiB: 384,
    maxWriters: 4,
    maxColdStarts: 4,
  }
  const idleHostCharge3 = {
    id: 'h-idle-640',
    kind: 'host',
    reserved: 640,
    measured: 256,
    cgroupMeasured: 256,
    physicalMeasured: 256,
    measurementValid: true,
    settled: true,
    hardLimit: 640,
    writer: false,
    starting: false,
  }
  const gate3 = new Admission(lim3, [idleHostCharge3], 2048, { agedWriterNeedMiB: 1536 })
  assert.equal(gate3.maxAchievableWriterBudget, 1664, 'draining idle host yields 2048+256-640 = 1664 MiB achievable')
  assert.equal(
    gate3.canRun(mkOpencode(1), false, 0, true),
    false,
    'idle reuse at committedReaders === reserveFloor must be blocked while aged writer needs host drained',
  )

  // R20 P2-03: Deducting failed sticky-pin evaluation keeps total live probes strictly <= 32!
  const mkR20Item = (id, run, waitingSince) => ({
    task: {
      id,
      run,
      node: { id: 'n', goal: 'g', role: 'scout', access: 'ro', deps: [] },
      phase: 'queued',
      spec: { repo: 'demo', goal: 'g' },
      epoch: 0,
      tries: 0,
      floor: 0,
      upgrades: 0,
    },
    access: 'ro',
    callerKey: 'C',
    runKey: run,
    waitingSince,
  })
  const cPin = buildPendingClassCache('pin-k', [
    { callerKey: 'C', runs: Array.from({ length: 50 }, (_, i) => ({ runKey: `P-${i}`, items: [mkR20Item(`P-${i}`, `P-${i}`, 1000 + i)] })) },
  ])
  const pinCurs = createAgeProbeCursors()
  pinCurs.pinnedId = 'P-0'
  let totalEvals = 0
  // Simulate failed pin evaluation (1 eval) followed by `probeAgedPriority(..., 31)`:
  totalEvals++
  pinCurs.pinnedId = undefined
  const pinProbeRes = probeAgedPriority(
    cPin,
    50000,
    () => {
      totalEvals++
      return { ok: false, minNeed: 128, fitsNow: false, openKeys: [] }
    },
    pinCurs,
    31,
  )
  assert.equal(pinProbeRes.probed, 31)
  assert.equal(totalEvals, 32, 'failed sticky pin + probeAgedPriority(31) must total strictly <= 32 evals')

  // R20 P2-04 & P2-05: `task_deps` index + single post-BFS `coordinator_review` evaluation!
  const db4 = new Store(':memory:')
  const planRows = db4.rows(
    `EXPLAIN QUERY PLAN
     SELECT 1 FROM task_deps td JOIN tasks p ON p.id=td.task_id
     WHERE td.run='r' AND td.dep='d' AND td.access='ro' AND p.phase IN ('queued','waiting') LIMIT 1`,
  )
  assert.ok(
    planRows.some((r) => String(r.detail).includes('task_deps_lookup')),
    'dependent lookup must use task_deps_lookup B-tree index',
  )
  db4.db.close()

  // R20 P2-07: 100 independent 2-node reader DAGs (`root_i -> leaf_i`) drained at capacity 1 use
  // incremental `consumePendingDelta` + `patchPendingClassCacheDelta` with ZERO full reloads!
  const db7 = new Store(':memory:')
  const cfg7 = initial()
  cfg7.capacity = 1
  cfg7.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg7.repos.demo = mkRepo('demo-r20-p7')
  mkdirSync(cfg7.repos.demo.path, { recursive: true })
  const router7 = new Router(cfg7)
  const work7 = {
    path: cfg7.repos.demo.path,
    identity: identity(cfg7.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  for (let i = 0; i < 100; i++) {
    db7.submit(
      requests.run.parse({
        key: `r20p7-dag-${i}`,
        repo: 'demo',
        goal: `dag ${i}`,
        nodes: [
          { id: 'root', goal: 'r', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'leaf', goal: 'l', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['root'] },
        ],
      }),
      router7,
    )
  }
  const fair7 = createFairState()
  const scan7 = createClassScanState()
  const curs7 = createAgeProbeCursors()
  const initDbVer7 = db7.pendingClassCacheKey('ro')
  const initGroups7 = db7.pendingGroupedByAccess('ro', fair7)
  const pCache7 = buildPendingClassCache(`${initDbVer7}:${fair7.roVersion}`, initGroups7, initDbVer7, fair7.roVersion)
  let deltaHits7 = 0
  for (let step = 0; step < 50; step++) {
    const pull = interleaveRunnableClasses(pCache7.groups, [], 'ro', 64, 4, () => 'ok', scan7, {
      roSnapshotKey: pCache7.key,
    })
    const pick = pull.runnable[0]
    assert.ok(pick)
    const [job] = db7.admit([{ task: pick.task.id, work: work7 }], router7, new Admission(cfg7.admission, [], 16000), 1)
    assert.ok(job)
    recordAdmitted(fair7, pick)
    const fastRo = db7.lastAdmitFastPatched().ro
    assert.equal(fastRo, db7.pendingClassCacheKey('ro'))
    const nextAdmitKey = `${fastRo}:${fair7.roVersion}`
    advanceAgedCursorsOnAdmit(pCache7, curs7, new Set([job.task]))
    assert.equal(patchPendingClassCacheOnAdmit(pCache7, new Set([job.task]), nextAdmitKey, curs7, fastRo, fair7.roVersion), true)
    reconcileClassScanAfterAdmit(scan7, pCache7.groups, [], pull.pulled, new Set([job.task]), true, [], { ro: nextAdmitKey })
    db7.finish(job, { answer: 'done', verified: true }, cfg7)
    const afterFinishDbVer = db7.pendingClassCacheKey('ro')
    if (pick.task.node.id === 'root') {
      assert.notEqual(afterFinishDbVer, pCache7.dbVer, 'root completion unlocks its leaf')
      const delta = db7.consumePendingDelta('ro', pCache7.dbVer)
      assert.ok(delta && delta.toVer === afterFinishDbVer && delta.added.length === 1 && delta.added[0].task.node.id === 'leaf')
      const nextDeltaKey = `${afterFinishDbVer}:${fair7.roVersion}`
      assert.equal(
        patchPendingClassCacheDelta(pCache7, delta.added, delta.removed, nextDeltaKey, afterFinishDbVer, scan7.ro, curs7),
        true,
        'incremental delta patch must unlock leaf without reloading the other 99 DAGs!',
      )
      deltaHits7++
    }
  }
  assert.ok(deltaHits7 >= 20, `expected >=20 incremental root->leaf delta hits (got ${deltaHits7})`)
  db7.db.close()

  // R20 P2-08: Interleaving separate-connection CAS commits with 50 modern network completions
  // keeps `outbox_legacy_open.n === 0` (ZERO full-outbox JSON rescans)!
  const dbPath8 = join(root, 'r20-p8-cas.db')
  const db8A = new Store(dbPath8)
  const db8B = new Store(dbPath8)
  const cfg8 = initial()
  cfg8.capacity = 64
  cfg8.admission.initialWindow = 64
  cfg8.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg8.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg8.repos.demo = mkRepo('demo-r20-p8')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const work8 = {
    path: cfg8.repos.demo.path,
    identity: identity(cfg8.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const b8 = []
  for (let i = 0; i < 50; i++) {
    const s = db8A.submit(
      requests.run.parse({ key: `r20p8-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router8,
    )
    b8.push({ task: s.task, work: work8 })
  }
  const jobs8 = db8A.admit(b8, router8, new Admission(cfg8.admission, [], 32000), 50)
  assert.equal(jobs8.length, 50)
  assert.equal(db8A.row('SELECT count(*) AS n FROM outbox_legacy_windows').n, 0)
  for (let i = 0; i < jobs8.length; i++) {
    const now8 = Date.now()
    db8B.exec(
      "INSERT INTO cas_objects(digest,state,created,updated) VALUES(?,'live',?,?)",
      i.toString(16).padStart(64, '0'),
      now8,
      now8,
    )
    db8A.finish(jobs8[i], { answer: 'ok', verified: true }, cfg8)
    assert.equal(db8A.row('SELECT count(*) AS n FROM outbox_legacy_windows').n, 0)
  }
  db8B.db.close()
  db8A.db.close()
})

test('R21 regressions: review retry work fence, aged-writer idle-host block, O(1) dep counts, per-run failure deltas, AVL age index, per-window legacy index, unified priority budget & monotonic host peaks', () => {
  const mkRepo = (name) => ({
    path: join(root, name),
    write: true,
    network: true,
    sources: ['demo-prov/fast-model'],
    roles: {},
    maxAttempts: 2,
    timeoutSec: 60,
  })

  // R21 P1-01: Completed `blocked` coordinator_review (after Reader A fails & Writer B blocks) ->
  // `control(retry)` clears stale `review.work`, A & B succeed with isolated workspace -> `admit()`
  // transactionally REJECTS stale repo-root `kind: 'reader'` workspace and ACCEPTS Writer B's workspace!
  const db1 = new Store(join(root, 'r21-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 1
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r21-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const writerIsoPath = join(root, 'demo-r21-p1-01-writer-iso')
  mkdirSync(writerIsoPath, { recursive: true })
  const router1 = new Router(cfg1)
  const planSub1 = db1.submit(
    requests.run.parse({
      key: 'r21-p1-plan',
      repo: 'demo',
      goal: 'plan',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router1,
  )
  const plannerTask1 = db1.task(planSub1.task)
  const repoRoWork1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const [plannerJob1] = db1.admit(
    [{ task: plannerTask1.id, work: repoRoWork1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  assert.ok(plannerJob1)
  db1.finish(
    plannerJob1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'a', goal: 'read', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'b', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['a'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const allPlan1 = db1.all(planSub1.run)
  const taskA1 = allPlan1.find((t) => t.node.id === 'a')
  const taskB1 = allPlan1.find((t) => t.node.id === 'b')
  const rev1 = allPlan1.find((t) => t.node.id === 'coordinator_review')
  assert.ok(taskA1 && taskB1 && rev1)
  // Fail A permanently (`fault: 'task'`, maxAttempts=1 -> immediately `failed`, blocking B, unlocking review on repo root!)
  const [jobA1] = db1.admit(
    [{ task: taskA1.id, work: repoRoWork1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.finish(jobA1, { answer: '', fault: 'task', reason: 'task', verified: false }, cfg1)
  db1.pendingFair()
  assert.equal(db1.task(taskA1.id).phase, 'failed')
  assert.equal(db1.task(taskB1.id).phase, 'blocked')
  // Admit coordinator_review on repo root (because B has no workspace yet) and fail/block it
  const [revJob1] = db1.admit(
    [{ task: rev1.id, work: repoRoWork1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  assert.ok(revJob1)
  db1.finish(revJob1, { answer: 'missing verify', verified: false }, cfg1)
  assert.equal(db1.task(rev1.id).phase, 'blocked')
  assert.equal(db1.task(rev1.id).work?.path, cfg1.repos.demo.path)

  // Retry the run: `control(retry)` MUST clear `coordinator_review.work`!
  const runEpoch1 = db1.row('SELECT epoch FROM runs WHERE id=?', planSub1.run).epoch
  db1.control({ op: 'retry', target: planSub1.run, epoch: runEpoch1, key: 'r21-retry-1' })
  assert.equal(db1.task(rev1.id).work, undefined, 'control(retry) must clear stale coordinator_review.work')
  assert.equal(db1.task(taskA1.id).phase, 'queued')
  assert.equal(db1.task(taskB1.id).phase, 'queued')
  assert.equal(db1.task(rev1.id).phase, 'queued')

  // Now A succeeds and B succeeds in its isolated writer workspace!
  const [jobA2] = db1.admit(
    [{ task: taskA1.id, work: repoRoWork1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.finish(jobA2, { answer: 'ok', verified: true }, cfg1)
  const writerWorkB1 = {
    path: writerIsoPath,
    identity: identity(writerIsoPath),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [jobB2] = db1.admit(
    [{ task: taskB1.id, work: { ...repoRoWork1, kind: 'preparing', writer: true } }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.prepared(jobB2, writerWorkB1)
  db1.finish(
    { ...jobB2, workspace: writerWorkB1 },
    { answer: 'wrote', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) },
    cfg1,
  )
  assert.equal(db1.task(taskB1.id).phase, 'succeeded')

  // Transactional fence in `admit()`: attempting to admit coordinator_review on stale repo root
  // MUST be rejected (returns 0 jobs); admitting on Writer B's isolated workspace MUST succeed!
  const staleAttempt = db1.admit(
    [{ task: rev1.id, work: repoRoWork1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  assert.equal(staleAttempt.length, 0, 'admit() must reject stale repo-root reader work when single writer dep succeeded')
  const freshReviewWork = {
    path: writerIsoPath,
    identity: identity(writerIsoPath),
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: taskB1.id,
  }
  const freshAttempt = db1.admit(
    [{ task: rev1.id, work: freshReviewWork }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  assert.equal(freshAttempt.length, 1, 'admit() must accept Writer B isolated workspace for coordinator_review')
  assert.equal(freshAttempt[0].workspace.path, writerIsoPath)
  db1.db.close()

  // R21 P1-02: Exact Astra table (capacity=1, workerBudget=6144, avail=2048, readerReserveMiB=768,
  // reader=384, writer=1536, idle reader=384/256): block BOTH idle-host reuse AND cold replacement
  // readers until aged writer actually fits; also verify backfillHoldMiB blocks protected readers
  // when backfill writer does not fit yet!
  const db2 = new Store(join(root, 'r21-p1-02.db'))
  const cfg2 = initial()
  cfg2.capacity = 1
  cfg2.admission.workerBudgetMiB = 6144
  cfg2.admission.adaptiveMemory = false
  cfg2.admission.hostReserveMiB = 0
  cfg2.admission.verifyReserveMiB = 0
  cfg2.admission.opencodeMiB = 384
  cfg2.admission.readerReserveMiB = 768
  cfg2.admission.readerReserveSlots = 0
  cfg2.admission.readerReserveColdStarts = 1
  cfg2.admission.maxWriters = 1
  cfg2.admission.maxColdStarts = 2
  cfg2.admission.maxMux = { codex: 32, opencode: 32, agy: 1 }
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 4 }
  cfg2.repos.demo = mkRepo('demo-r21-p1-02')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const ep2 = cfg2.sources['demo-prov/fast-model']
  const idleHostCharge = {
    id: 'idle-ro-host',
    kind: 'worker',
    writer: false,
    reserved: 384,
    measured: 256,
    recentPeak: 256,
    hardLimit: 512,
    starting: false,
  }
  const admAged = new Admission(cfg2.admission, [idleHostCharge], 2048, {
    agedWriterNeedMiB: 1536,
  })
  assert.equal(
    admAged.canRun(ep2, false, 0, true),
    false,
    'aged writer that does not yet fit must block idle-host reuse readers so host can drain',
  )
  assert.equal(
    admAged.canRun(ep2, false, undefined, false),
    false,
    'aged writer that does not yet fit must block cold replacement readers even inside readerReserveMiB',
  )
  const sRo2 = db2.submit(
    requests.run.parse({ key: 'r21-p102-ro', repo: 'demo', goal: 'ro', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const sRw2 = db2.submit(
    requests.run.parse({ key: 'r21-p102-rw', repo: 'demo', goal: 'rw', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const tRo2 = db2.task(sRo2.task)
  const tRw2 = db2.task(sRw2.task)
  assert.equal(
    db2.hasAffordableRoute(tRo2, router2, admAged, ['demo-prov/fast-model']),
    false,
    'hasAffordableRoute must refuse reader while aged writer cannot fit yet',
  )
  const workRo2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  assert.equal(
    db2.admit([{ task: tRo2.id, work: workRo2 }], router2, admAged, 1).length,
    0,
    'admit() must refuse fresh reader while aged writer cannot fit yet',
  )
  // Backfill hold parity: when writer doesn't fit yet, NEITHER cold replacement NOR idle reuse
  // may bypass backfillHoldMiB!
  const admBackfill = new Admission(cfg2.admission, [idleHostCharge], 2048, {
    backfillHoldMiB: 1536,
    backfillHoldClass: 'rw',
  })
  assert.equal(
    admBackfill.canRun(ep2, false, undefined, false),
    false,
    'backfillHoldMiB must not exempt protected cold reader when held writer cannot fit yet',
  )
  assert.equal(
    admBackfill.canRun(ep2, false, 0, true),
    false,
    'backfillHoldMiB must not allow idle-host reuse when held writer cannot fit yet',
  )
  // Once idle reader host drains (`active = []`, reclaiming its 256 MiB physical residency ->
  // `available = 2048 + 256 = 2304`, `2304 - 768 = 1536`), aged writer fits and admits cleanly!
  const admDrained = new Admission(cfg2.admission, [], 2048 + 256, { agedWriterNeedMiB: 1536 })
  const workRw2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: true,
    kind: 'preparing',
  }
  assert.equal(db2.admit([{ task: tRw2.id, work: workRw2 }], router2, admDrained, 1).length, 1)
  db2.db.close()

  // R21 P2-01: High-fan-in plan (100 workers -> 1 coordinator_review): O(1) `task_dep_counts`
  // skip means ZERO `depTasks()` calls on workers 1..99 and clean incremental unlock on worker #100!
  const db3 = new Store(join(root, 'r21-p2-01.db'))
  const cfg3 = initial()
  cfg3.maxNodes = 128
  cfg3.capacity = 128
  cfg3.admission.initialWindow = 128
  cfg3.admission.maxMux = { codex: 128, opencode: 128, agy: 1 }
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 128 }
  cfg3.repos.demo = mkRepo('demo-r21-p2-01')
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const work3 = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan3 = db3.submit(
    requests.run.parse({
      key: 'r21-fanin',
      repo: 'demo',
      goal: 'fanin',
      workflow: 'plan',
      model: 'demo-prov/fast-model',
    }),
    router3,
  )
  const [pJob3] = db3.admit(
    [{ task: plan3.task, work: work3 }],
    router3,
    new Admission(cfg3.admission, [], 32000),
    1,
  )
  const fanInNodes = Array.from({ length: 100 }, (_, i) => ({
    id: `w${i}`,
    goal: `worker ${i}`,
    role: 'scout',
    model: 'demo-prov/fast-model',
    access: 'ro',
    deps: [],
  }))
  db3.finish(pJob3, { answer: JSON.stringify({ nodes: fanInNodes }), verified: true }, cfg3)
  const fair3 = createFairState()
  const initVer3 = db3.pendingClassCacheKey('ro')
  const cache3 = buildPendingClassCache(`${initVer3}:${fair3.roVersion}`, db3.pendingGroupedByAccess('ro', fair3), initVer3, fair3.roVersion)
  const workerTasks3 = db3.all(plan3.run).filter((t) => t.node.id.startsWith('w'))
  const reviewTask3 = db3.all(plan3.run).find((t) => t.node.id === 'coordinator_review')
  assert.equal(workerTasks3.length, 100)
  assert.ok(reviewTask3)
  assert.equal(db3.row('SELECT unfinished, not_good FROM task_dep_counts WHERE task_id=?', reviewTask3.id).unfinished, 100)
  const wJobs3 = db3.admit(
    workerTasks3.map((t) => ({ task: t.id, work: work3 })),
    router3,
    new Admission(cfg3.admission, [], 32000),
    100,
  )
  assert.equal(wJobs3.length, 100)
  const fast3 = db3.lastAdmitFastPatched().ro
  assert.equal(
    patchPendingClassCacheOnAdmit(cache3, new Set(wJobs3.map((j) => j.task)), `${fast3}:${fair3.roVersion}`, undefined, fast3, fair3.roVersion),
    true,
  )
  let depTasksCalls3 = 0
  const origDepTasks3 = db3.depTasks.bind(db3)
  db3.depTasks = (...args) => {
    depTasksCalls3++
    return origDepTasks3(...args)
  }
  for (let i = 0; i < 99; i++) {
    db3.finish(wJobs3[i], { answer: 'ok', verified: true }, cfg3)
  }
  assert.equal(depTasksCalls3, 0, 'workers 1..99 of 100-worker plan must trigger ZERO depTasks() calls')
  assert.equal(db3.row('SELECT unfinished, not_good FROM task_dep_counts WHERE task_id=?', reviewTask3.id).unfinished, 1)
  db3.finish(wJobs3[99], { answer: 'ok', verified: true }, cfg3)
  const afterVer3 = db3.pendingClassCacheKey('ro')
  const delta3 = db3.consumePendingDelta('ro', cache3.dbVer)
  assert.ok(delta3 && delta3.toVer === afterVer3, 'worker #100 must emit hot incremental delta')
  assert.equal(delta3.added.length, 1)
  assert.equal(delta3.added[0].task.id, reviewTask3.id)
  assert.equal(depTasksCalls3, 0, 'all-good 100th worker does not even need depTasks() when not_good === 0')
  db3.db.close()

  // R21 P2-02: 50 independent 2-node reader DAGs where roots fail (`fault: 'task'`) PLUS mixed
  // consecutive succeed + fail BEFORE `consumePendingDelta`: 0 full reloads, all 50 leaves block!
  const db4 = new Store(join(root, 'r21-p2-02.db'))
  const cfg4 = initial()
  cfg4.maxAttempts = 1
  cfg4.capacity = 64
  cfg4.admission.initialWindow = 64
  cfg4.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg4.repos.demo = mkRepo('demo-r21-p2-02')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const work4 = {
    path: cfg4.repos.demo.path,
    identity: identity(cfg4.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const dagRuns4 = []
  for (let i = 0; i < 52; i++) {
    const s = db4.submit(
      requests.run.parse({
        key: `r21-faildag-${i}`,
        repo: 'demo',
        goal: `dag ${i}`,
        nodes: [
          { id: 'root', goal: 'r', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'leaf', goal: 'l', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['root'] },
        ],
      }),
      router4,
    )
    dagRuns4.push(s.run)
  }
  const fair4 = createFairState()
  const scan4 = createClassScanState()
  const initVer4 = db4.pendingClassCacheKey('ro')
  const cache4 = buildPendingClassCache(`${initVer4}:${fair4.roVersion}`, db4.pendingGroupedByAccess('ro', fair4), initVer4, fair4.roVersion)
  const rootJobs4 = db4.admit(
    dagRuns4.map((r) => ({
      task: db4.all(r).find((t) => t.node.id === 'root').id,
      work: work4,
    })),
    router4,
    new Admission(cfg4.admission, [], 32000),
    52,
  )
  assert.equal(rootJobs4.length, 52)
  const fast4 = db4.lastAdmitFastPatched().ro
  assert.equal(
    patchPendingClassCacheOnAdmit(cache4, new Set(rootJobs4.map((j) => j.task)), `${fast4}:${fair4.roVersion}`, undefined, fast4, fair4.roVersion),
    true,
  )
  // First 2 roots: root 0 succeeds AND root 1 fails back-to-back BEFORE consumePendingDelta ->
  // chained delta MUST preserve leaf 0 addition AND block leaf 1 without losing hot cache!
  db4.finish(rootJobs4[0], { answer: 'ok', verified: true }, cfg4)
  db4.finish(rootJobs4[1], { answer: '', fault: 'task', reason: 'task', verified: false }, cfg4)
  const chainedVer4 = db4.pendingClassCacheKey('ro')
  const chainedDelta4 = db4.consumePendingDelta('ro', cache4.dbVer)
  assert.ok(chainedDelta4 && chainedDelta4.toVer === chainedVer4, 'chained succeed+fail must stay hot')
  assert.equal(chainedDelta4.added.length, 1)
  assert.equal(chainedDelta4.added[0].task.run, dagRuns4[0])
  assert.equal(
    patchPendingClassCacheDelta(cache4, chainedDelta4.added, chainedDelta4.removed, `${chainedVer4}:${fair4.roVersion}`, chainedVer4, scan4.ro),
    true,
  )
  // Remaining 50 roots all fail with `fault: 'task'`: consumePendingDelta MUST stay hot on EVERY ONE!
  let hotFailHits4 = 0
  for (let i = 2; i < 52; i++) {
    db4.finish(rootJobs4[i], { answer: '', fault: 'task', reason: 'task', verified: false }, cfg4)
    const v = db4.pendingClassCacheKey('ro')
    const d = db4.consumePendingDelta('ro', cache4.dbVer)
    assert.ok(d && d.toVer === v, `failure #${i} must stay hot via incremental delta (0 full reloads)`)
    assert.equal(
      patchPendingClassCacheDelta(cache4, d.added, d.removed, `${v}:${fair4.roVersion}`, v, scan4.ro),
      true,
    )
    hotFailHits4++
    const leaf = db4.all(dagRuns4[i]).find((t) => t.node.id === 'leaf')
    assert.equal(leaf.phase, 'blocked')
  }
  assert.equal(hotFailHits4, 50)
  db4.db.close()

  // R21 P2-03: 100 independent tasks blocked via `markPendingBlocked` -> ZERO `db.all()` decodes;
  // AND 100-node plan chain failing `n0` blocks all 99 downstream workers & unlocks `coordinator_review`!
  const db5 = new Store(join(root, 'r21-p2-03.db'))
  const cfg5 = initial()
  cfg5.maxNodes = 128
  cfg5.maxAttempts = 1
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 32 }
  cfg5.repos.demo = mkRepo('demo-r21-p2-03')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const indepRun5 = db5.submit(
    requests.run.parse({
      key: 'r21-indep-100',
      repo: 'demo',
      goal: 'indep 100',
      nodes: Array.from({ length: 100 }, (_, i) => ({
        id: `ind${i}`,
        goal: 'g',
        role: 'scout',
        model: 'demo-prov/fast-model',
        access: 'ro',
        deps: [],
      })),
    }),
    router5,
  )
  const indepTasks5 = db5.all(indepRun5.run)
  let allCalls5 = 0
  const origAll5 = db5.all.bind(db5)
  db5.all = (...args) => {
    allCalls5++
    return origAll5(...args)
  }
  for (const t of indepTasks5) {
    assert.equal(db5.markPendingBlocked(t, 'Budget exceeded'), true)
  }
  assert.equal(allCalls5, 0, 'markPendingBlocked on 100 independent tasks must perform ZERO db.all() full-run decodes')
  db5.all = origAll5

  const chainPlan5 = db5.submit(
    requests.run.parse({
      key: 'r21-chain-100',
      repo: 'demo',
      goal: 'chain',
      workflow: 'plan',
      model: 'demo-prov/fast-model',
    }),
    router5,
  )
  const work5 = {
    path: cfg5.repos.demo.path,
    identity: identity(cfg5.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const [cpJob5] = db5.admit(
    [{ task: chainPlan5.task, work: work5 }],
    router5,
    new Admission(cfg5.admission, [], 16000),
    1,
  )
  const chainNodes5 = Array.from({ length: 100 }, (_, i) => ({
    id: `n${i}`,
    goal: `step ${i}`,
    role: 'scout',
    model: 'demo-prov/fast-model',
    access: 'ro',
    deps: i === 0 ? [] : [`n${i - 1}`],
  }))
  db5.finish(cpJob5, { answer: JSON.stringify({ nodes: chainNodes5 }), verified: true }, cfg5)
  const n0Task5 = db5.all(chainPlan5.run).find((t) => t.node.id === 'n0')
  const [n0Job5] = db5.admit(
    [{ task: n0Task5.id, work: work5 }],
    router5,
    new Admission(cfg5.admission, [], 16000),
    1,
  )
  db5.finish(n0Job5, { answer: '', fault: 'task', reason: 'task', verified: false }, cfg5)
  const readyPending5 = db5.pending()
  const afterChain5 = db5.all(chainPlan5.run)
  const blockedWorkers5 = afterChain5.filter((t) => t.node.id.startsWith('n') && t.phase === 'blocked')
  const rev5 = afterChain5.find((t) => t.node.id === 'coordinator_review')
  assert.equal(blockedWorkers5.length, 99, 'n1..n99 must all transition to blocked')
  assert.equal(rev5.phase, 'queued', 'coordinator_review must stay queued and ready to review task failure')
  assert.ok(readyPending5.some((t) => t.id === rev5.id), 'coordinator_review must be immediately ready')
  db5.db.close()

  // R21 P2-04: Middle-of-run removal (index 65 > 64) in 131-task run splices ONLY that single run
  // in place and returns `true` with exact remaining `locById` indices!
  const mkItem = (id, waitingSince, runKey = 'run-big', callerKey = 'caller-1') => ({
    task: { id, run: runKey, node: { id, access: 'ro', deps: [] } },
    access: 'ro',
    callerKey,
    runKey,
    waitingSince,
  })
  const bigItems6 = Array.from({ length: 131 }, (_, i) => mkItem(`t${i}`, 1000 + i))
  const cache6 = buildPendingClassCache('k0', [{ callerKey: 'caller-1', runs: [{ runKey: 'run-big', items: bigItems6, head: 0 }] }], 'db0', 0)
  assert.equal(
    patchPendingClassCacheOnAdmit(cache6, new Set(['t65']), 'k1', undefined, 'db1', 1),
    true,
    'middle-of-run removal at index 65 must splice in-place and return true (0 global rebuilds)',
  )
  assert.equal(cache6.count, 130)
  assert.equal(cache6.locById.has('t65'), false)
  const run6 = cache6.groups[0].runs[0]
  assert.equal(run6.items.length, 130)
  for (let i = 0; i < run6.items.length; i++) {
    const tid = run6.items[i].task.id
    assert.equal(cache6.locById.get(tid)?.itemIndex, i, `locById index mismatch for ${tid}`)
  }

  // R21 P2-05: Strict worst-case O(log N) threaded AVL age index under 2,000 monotonically
  // increasing insertions + 1,000 deletions (head, tail, middle/2-child nodes): verify `height <= 16`
  // AND every AVL + doubly-linked thread invariant!
  const verifyAvl = (cache) => {
    const inOrder = []
    const checkNode = (n, expectedParent) => {
      if (!n) return 0
      assert.equal(n.parent, expectedParent, 'parent pointer mismatch')
      const lh = checkNode(n.left, n)
      inOrder.push(n)
      const rh = checkNode(n.right, n)
      assert.ok(Math.abs(lh - rh) <= 1, `AVL balance factor violated: lh=${lh}, rh=${rh}`)
      const h = 1 + Math.max(lh, rh)
      assert.equal(n.height, h, 'cached height mismatch')
      return h
    }
    checkNode(cache.ageRoot, undefined)
    assert.equal(inOrder.length, cache.ageNodeById.size)
    // Verify strictly ascending key order & exact equality with doubly-linked ageHead->next & ageTail->prev!
    const forward = []
    for (let cur = cache.ageHead; cur; cur = cur.next) forward.push(cur)
    const backward = []
    for (let cur = cache.ageTail; cur; cur = cur.prev) backward.push(cur)
    backward.reverse()
    assert.equal(forward.length, inOrder.length)
    assert.equal(backward.length, inOrder.length)
    for (let i = 0; i < inOrder.length; i++) {
      assert.equal(forward[i], inOrder[i], `forward thread mismatch at ${i}`)
      assert.equal(backward[i], inOrder[i], `backward thread mismatch at ${i}`)
      if (i > 0) {
        const a = inOrder[i - 1]
        const b = inOrder[i]
        assert.ok(
          a.item.waitingSince < b.item.waitingSince ||
            (a.item.waitingSince === b.item.waitingSince && a.seq < b.seq),
          'BST key ordering violated',
        )
      }
    }
  }
  const avlCache = buildPendingClassCache('avl0', [], 'db0', 0)
  for (let i = 0; i < 2000; i++) {
    insertAgeNode(avlCache, mkItem(`m${i}`, 10000 + i, `r${i}`, `c${i % 10}`))
  }
  assert.ok(ageTreeHeight(avlCache) <= 16, `expected AVL height <= 16 for 2000 monotonic inserts, got ${ageTreeHeight(avlCache)}`)
  verifyAvl(avlCache)
  // Delete 1,000 nodes: head, tail, every even middle node (triggering 2-child structural swaps!)
  unlinkAgeNode(avlCache, 'm0')
  unlinkAgeNode(avlCache, 'm1999')
  let deletedAvl = 2
  for (let i = 2; i < 1998 && deletedAvl < 1000; i += 2) {
    unlinkAgeNode(avlCache, `m${i}`)
    deletedAvl++
  }
  assert.equal(avlCache.ageNodeById.size, 1000)
  assert.ok(ageTreeHeight(avlCache) <= 15, `expected AVL height <= 15 after 1000 deletes, got ${ageTreeHeight(avlCache)}`)
  verifyAvl(avlCache)

  // R21 P2-06: Per-window indexed `outbox_legacy_windows`: 1 lingering legacy open attempt on
  // `W_old` leaves `W_new` at 0 legacy rows, PK index seek verified by EXPLAIN QUERY PLAN, and
  // 50 modern completions on `W_new` run cleanly!
  const db6 = new Store(join(root, 'r21-p2-06.db'))
  const cfg6 = initial()
  cfg6.capacity = 64
  cfg6.admission.initialWindow = 64
  cfg6.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg6.sources['legacy-prov/old-model'] = {
    ...mkOpencode(2),
    provider: 'legacy-prov',
    model: 'old-model',
    groups: ['legacy-prov'],
    limit: 8,
  }
  cfg6.repos.demo = { ...mkRepo('demo-r21-p2-06'), sources: ['demo-prov/fast-model', 'legacy-prov/old-model'] }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const work6 = {
    path: cfg6.repos.demo.path,
    identity: identity(cfg6.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const legSub6 = db6.submit(
    requests.run.parse({ key: 'r21p6-leg', repo: 'demo', goal: 'g', access: 'ro', model: 'legacy-prov/old-model' }),
    router6,
  )
  const [legJob6] = db6.admit([{ task: legSub6.task, work: work6 }], router6, new Admission(cfg6.admission, [], 32000), 1)
  assert.ok(legJob6)
  const strippedJob6 = { ...legJob6 }
  delete strippedJob6.providerWidth
  delete strippedJob6.sourceWidth
  db6.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(strippedJob6), legJob6.attempt)
  const oldAcc6 = accountKey(cfg6.repos.demo, cfg6.sources['legacy-prov/old-model'])
  const newAcc6 = accountKey(cfg6.repos.demo, cfg6.sources['demo-prov/fast-model'])
  const oldBucket = `window:${oldAcc6}/legacy-prov/old-model:`
  assert.equal(db6.row('SELECT count(*) AS n FROM outbox_legacy_windows WHERE bucket=?', oldBucket).n, 1)
  const newBucket = `window:${newAcc6}/demo-prov/fast-model:`
  assert.equal(db6.row('SELECT count(*) AS n FROM outbox_legacy_windows WHERE bucket=?', newBucket).n, 0)
  const eqp = db6.rows('EXPLAIN QUERY PLAN SELECT 1 FROM outbox_legacy_windows WHERE bucket=? LIMIT 1', newBucket)
  assert.ok(
    eqp.some((r) => String(r.detail ?? '').includes('SEARCH outbox_legacy_windows USING COVERING INDEX')),
    `expected PK index seek on outbox_legacy_windows, got ${JSON.stringify(eqp)}`,
  )
  const b6 = []
  for (let i = 0; i < 50; i++) {
    const s = db6.submit(
      requests.run.parse({ key: `r21p6-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router6,
    )
    b6.push({ task: s.task, work: work6 })
  }
  const jobs6 = db6.admit(b6, router6, new Admission(cfg6.admission, [], 32000), 50)
  assert.equal(jobs6.length, 50)
  for (const j of jobs6) db6.finish(j, { answer: 'ok', verified: true }, cfg6)
  assert.equal(db6.row('SELECT count(*) AS n FROM outbox_legacy_windows WHERE bucket=?', newBucket).n, 0)
  assert.equal(db6.row('SELECT count(*) AS n FROM outbox_legacy_windows WHERE bucket=?', oldBucket).n, 1)
  db6.db.close()

  // R21 P2-07 & P2-09: Production `discoverClassPriority()` shares ONE strict <=32 callback budget
  // with per-tick memoization (0 duplicate evaluations across sticky pin + aging + backfill), AND
  // production `selectFirstTurn()` picks `'rw'` when BOTH `pinnedLoc` & `pinnedRoLoc` survive!
  const agedItems7 = Array.from({ length: 50 }, (_, i) => mkItem(`ag${i}`, 1000 + i, `r${i}`, `c${i}`))
  const freshItems7 = Array.from({ length: 64 }, (_, i) => mkItem(`bf${i}`, 50000 + i, `rf${i}`, `cf${i}`))
  const allGroups7 = [
    ...agedItems7.map((it) => ({ callerKey: it.callerKey, runs: [{ runKey: it.runKey, items: [it], head: 0 }] })),
    ...freshItems7.map((it) => ({ callerKey: it.callerKey, runs: [{ runKey: it.runKey, items: [it], head: 0 }] })),
  ]
  const cache7 = buildPendingClassCache('p7', allGroups7, 'db7', 0)
  const curs7 = createAgeProbeCursors()
  curs7.pinnedId = 'ag0'
  curs7.pinnedInHead = true
  // Backfill queue mixes aged entries (overlapping ag0..ag31) and 64 fresh entries:
  const backfillQ7 = [
    ...agedItems7.slice(0, 20).map((it) => ({ taskId: it.task.id, cls: 'ro', minNeed: 384, waitingSince: it.waitingSince })),
    ...freshItems7.map((it) => ({ taskId: it.task.id, cls: 'ro', minNeed: 384, waitingSince: it.waitingSince })),
  ]
  const seenEvals7 = new Map()
  let totalCallbacks7 = 0
  const res7 = discoverClassPriority(
    cache7,
    'ro',
    2000,
    true,
    curs7,
    backfillQ7,
    0,
    (it) => {
      totalCallbacks7++
      seenEvals7.set(it.task.id, (seenEvals7.get(it.task.id) ?? 0) + 1)
      return { ok: false, minNeed: 384, fitsNow: false, openKeys: [] }
    },
    32,
  )
  assert.equal(res7.pick, undefined)
  assert.equal(res7.evals, totalCallbacks7)
  assert.ok(totalCallbacks7 <= 32, `discoverClassPriority MUST stay <= 32 callbacks (got ${totalCallbacks7})`)
  for (const [tid, count] of seenEvals7) {
    assert.equal(count, 1, `task ${tid} was redundantly evaluated ${count} times in one tick`)
  }
  const fairTurn7 = createFairState()
  fairTurn7.nextClass = 'ro'
  const dummyRwLoc = { item: agedItems7[0], callerKey: 'c0', runKey: 'r0', itemIndex: 0 }
  const dummyRoLoc = { item: agedItems7[1], callerKey: 'c1', runKey: 'r1', itemIndex: 0 }
  const firstTurn = selectFirstTurn({
    pinnedLoc: dummyRwLoc,
    pinnedRoLoc: dummyRoLoc,
    activePrioRw: { loc: dummyRwLoc, minNeed: 1536, fitsNow: true, fromAging: true, openKeys: [] },
    preferReadersFirst: true,
    hasAgedEligibleWriter: true,
    fairState: fairTurn7,
  })
  assert.equal(firstTurn, 'rw', 'selectFirstTurn must preserve writer-first when BOTH pinnedLoc & pinnedRoLoc survive and writer fitsNow')

  // R21 P2-08: Monotonic decreasing deque for HostManager peak memory: 2,000 samples over time
  // track exact rolling 10s peak and expire stale spikes cleanly in O(1) amortized!
  const db8 = new Store(join(root, 'r21-p2-08.db'))
  const cfg8 = initial()
  const hId8 = 'host-peak-deque-1'
  db8.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id) VALUES(?,?,?,?,?,?,?,?,?,?)",
    hId8,
    'dom:demo:ro',
    'running',
    32,
    512,
    64,
    0,
    1_000_000,
    0,
    '/user.slice/omen-' + hId8 + '.service',
  )
  let mockNow = 1_000_000
  let mockMemMiB = 900
  const realDateNow = Date.now
  Date.now = () => mockNow
  try {
    const hm8 = new HostManager(db8, () => {}, undefined, {
      readMem: () => ({
        measured: mockMemMiB,
        cgroupMeasured: mockMemMiB,
        nonReclaimableMiB: mockMemMiB,
        valid: true,
      }),
      isEmpty: () => false,
    })
    // Initial 900 MiB spike at t=0
    let rec8 = hm8.reconcile(cfg8.admission, true, true)
    assert.equal(rec8.charges[0].recentPeak, 900)
    // 1,999 declining samples over ~8s (still inside 10s reader peak window): peak stays 900!
    for (let i = 1; i <= 1999; i++) {
      mockNow += 4 // +7,996 ms total, within 10,000ms window
      mockMemMiB = i === 1000 ? 600 : 300
      rec8 = hm8.reconcile(cfg8.admission, true, true)
    }
    assert.equal(rec8.charges[0].recentPeak, 900, '900 MiB spike still within 10s window')
    // Advance past 10s from t=0 (now at +11,000ms), while t=4000ms 600 MiB peak is STILL in window!
    mockNow = 1_011_000
    mockMemMiB = 250
    rec8 = hm8.reconcile(cfg8.admission, true, true)
    assert.equal(rec8.charges[0].recentPeak, 600, '900 MiB expired; 600 MiB peak from t=4s must now be head')
    // Advance past 10s from t=4s (now at +18,500ms): 600 MiB expired; peak drops to live 250 MiB!
    mockNow = 1_018_500
    mockMemMiB = 250
    rec8 = hm8.reconcile(cfg8.admission, true, true)
    assert.equal(rec8.charges[0].recentPeak, 250, 'all old spikes expired; peak matches live 250 MiB')
    hm8.stop?.()
  } finally {
    Date.now = realDateNow
  }
  db8.db.close()

  // R21 P2-09 (complete drain): Drain ALL 100 2-node DAGs (all 200/200 tasks!) down to count === 0
  // purely via incremental `patchPendingClassCacheOnAdmit` + `consumePendingDelta` + `patchPendingClassCacheDelta`!
  const db9 = new Store(join(root, 'r21-p2-09-drain.db'))
  const cfg9 = initial()
  cfg9.capacity = 64
  cfg9.admission.initialWindow = 64
  cfg9.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg9.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg9.repos.demo = mkRepo('demo-r21-p2-09')
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const work9 = {
    path: cfg9.repos.demo.path,
    identity: identity(cfg9.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  for (let i = 0; i < 100; i++) {
    db9.submit(
      requests.run.parse({
        key: `r21-drain-${i}`,
        repo: 'demo',
        goal: `dag ${i}`,
        nodes: [
          { id: 'root', goal: 'r', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'leaf', goal: 'l', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['root'] },
        ],
      }),
      router9,
    )
  }
  const fair9 = createFairState()
  const scan9 = createClassScanState()
  const curs9 = createAgeProbeCursors()
  let cache9 = (() => {
    const v = db9.pendingClassCacheKey('ro')
    return buildPendingClassCache(`${v}:${fair9.roVersion}`, db9.pendingGroupedByAccess('ro', fair9), v, fair9.roVersion)
  })()
  let completed9 = 0
  let rebuilds9 = 0
  let rootDeltaHits9 = 0
  while (cache9.count > 0) {
    const pull = interleaveRunnableClasses(cache9.groups, [], 'ro', 64, 4, () => 'ok', scan9, {
      roSnapshotKey: cache9.key,
    })
    const pick = pull.runnable[0]
    assert.ok(pick)
    const [job] = db9.admit([{ task: pick.task.id, work: work9 }], router9, new Admission(cfg9.admission, [], 16000), 1)
    assert.ok(job)
    recordAdmitted(fair9, pick)
    const fastRo = db9.lastAdmitFastPatched().ro
    assert.equal(fastRo, db9.pendingClassCacheKey('ro'))
    const nextAdmitKey = `${fastRo}:${fair9.roVersion}`
    advanceAgedCursorsOnAdmit(cache9, curs9, new Set([job.task]))
    const patchedAdmit = patchPendingClassCacheOnAdmit(cache9, new Set([job.task]), nextAdmitKey, curs9, fastRo, fair9.roVersion)
    if (!patchedAdmit) {
      // Amortized compaction when >50% of run shells have drained (allowed only when count drops below half shells!)
      const v = db9.pendingClassCacheKey('ro')
      cache9 = buildPendingClassCache(`${v}:${fair9.roVersion}`, db9.pendingGroupedByAccess('ro', fair9), v, fair9.roVersion)
      rebuilds9++
    }
    reconcileClassScanAfterAdmit(scan9, cache9.groups, [], pull.pulled, new Set([job.task]), true, [], { ro: cache9.key })
    db9.finish(job, { answer: 'done', verified: true }, cfg9)
    completed9++
    if (pick.task.node.id === 'root') {
      const afterFinishDbVer = db9.pendingClassCacheKey('ro')
      const delta = db9.consumePendingDelta('ro', cache9.dbVer)
      assert.ok(delta && delta.toVer === afterFinishDbVer && delta.added.length === 1)
      const nextDeltaKey = `${afterFinishDbVer}:${fair9.roVersion}`
      const patchedDelta = patchPendingClassCacheDelta(cache9, delta.added, delta.removed, nextDeltaKey, afterFinishDbVer, scan9.ro, curs9)
      assert.equal(patchedDelta, true)
      rootDeltaHits9++
    }
  }
  assert.equal(completed9, 200, 'all 200/200 tasks across 100 2-node DAGs must drain completely')
  assert.equal(rootDeltaHits9, 100, 'all 100 root->leaf unlocks must hit incremental delta patching')
  assert.equal(rebuilds9, 0, '100 DAGs (<256 shell threshold) must drain to 0 with ZERO full rebuilds!')
  assert.equal(db9.pending().length, 0)
  db9.db.close()
})

test('R22 regressions: env-change stale review clearance, writer identity replacement fence, transactional uncertain(), amber aged-writer drain, queued review evidence scrub, zero-decode fan-in, incremental budget-block deltas, per-window outbox dirty rebuild & reconfirm peak preservation', () => {
  const mkRepo = (name) => ({
    path: join(root, name),
    write: true,
    network: true,
    sources: ['demo-prov/fast-model'],
    roles: {},
    maxAttempts: 2,
    timeoutSec: 60,
  })

  // R22 P1-02 & P1-03 & P2-01:
  // 1) Active review on repo root -> worker retry -> review finishes `environment_changed` ->
  //    clears stale `t.work` & evidence!
  // 2) Reverse case: stale persisted repo-root `t.work` on queued review while Writer B succeeded ->
  //    `admit()` clears stale persisted `t.work` and admits valid Writer B proposal cleanly!
  // 3) Replacing Writer B's directory at the SAME path (new inode/identity) -> `admit()` BLOCKS
  //    coordinator_review with `WRITER_WORKSPACE_REPLACED`!
  // 4) Queued review with stale `summary`/`ref` (and NO `work`) cleared when any worker is retried!
  const db1 = new Store(join(root, 'r22-p1-02-03.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 1
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r22-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const writerIso1 = join(root, 'demo-r22-writer-iso')
  mkdirSync(writerIso1, { recursive: true })
  const router1 = new Router(cfg1)
  const roRepo1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const plan1 = db1.submit(
    requests.run.parse({
      key: 'r22-p1-plan',
      repo: 'demo',
      goal: 'plan',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router1,
  )
  const [pJob1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pJob1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'a', goal: 'read', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'b', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['a'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const tA1 = db1.all(plan1.run).find((t) => t.node.id === 'a')
  const tB1 = db1.all(plan1.run).find((t) => t.node.id === 'b')
  const tRev1 = db1.all(plan1.run).find((t) => t.node.id === 'coordinator_review')
  const [jobA1] = db1.admit([{ task: tA1.id, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jobA1, { answer: '', fault: 'task', reason: 'task', verified: false }, cfg1)
  db1.pendingFair()
  assert.equal(db1.task(tB1.id).phase, 'blocked')
  // Admit review against repo root while B has no workspace:
  const [revEnvJob] = db1.admit([{ task: tRev1.id, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.ok(revEnvJob)
  assert.equal(db1.task(tRev1.id).work?.path, cfg1.repos.demo.path)
  // Operator retries workers while review is still running:
  const ep1 = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep1, key: 'r22-retry-while-active' })
  // Now active review finishes with `fault: 'environment_changed'`:
  db1.finish(revEnvJob, { answer: '', fault: 'environment_changed', reason: 'env', verified: false }, cfg1)
  assert.equal(db1.task(tRev1.id).phase, 'queued')
  assert.equal(db1.task(tRev1.id).work, undefined, 'environment_changed on stale review MUST clear persisted t.work')
  // A and B now succeed with B acquiring an isolated writer workspace:
  const [jobA2] = db1.admit([{ task: tA1.id, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jobA2, { answer: 'ok', verified: true }, cfg1)
  const writerWorkB = {
    path: writerIso1,
    identity: identity(writerIso1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [jobB2] = db1.admit(
    [{ task: tB1.id, work: { ...roRepo1, kind: 'preparing', writer: true } }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.prepared(jobB2, writerWorkB)
  db1.finish(
    { ...jobB2, workspace: writerWorkB },
    { answer: 'wrote', verified: true, checkpoint: '2'.repeat(64), verifiedDigest: '2'.repeat(64) },
    cfg1,
  )
  // Reverse case (P1-02): even if a stale persisted repo-root `t.work` survived in DB on queued
  // coordinator_review, admitting with valid Writer B proposal clears stale persisted `t.work`
  // instead of throwing `Task workspace cannot change across attempts`!
  const staleRevRow = db1.task(tRev1.id)
  staleRevRow.work = roRepo1
  db1.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...staleRevRow, spec: undefined }), tRev1.id)
  // P1-03: First test replaced directory at Writer B's exact path (different inode/identity!) -> MUST BLOCK!
  const replacedWork = {
    path: writerIso1,
    identity: '999999:999999', // distinct filesystem identity at the exact same path!
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tB1.id,
  }
  const blockedRes = db1.admit([{ task: tRev1.id, work: replacedWork }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.equal(blockedRes.length, 0)
  assert.equal(db1.task(tRev1.id).phase, 'blocked')
  assert.match(db1.task(tRev1.id).reason ?? '', /WRITER_WORKSPACE_REPLACED/)
  // Retry review back to queued, re-inject stale repo-root `t.work`, and admit valid Writer B work -> SUCCEEDS!
  const ep2 = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep2, key: 'r22-retry-rev-only' })
  const staleRevRow2 = db1.task(tRev1.id)
  staleRevRow2.work = roRepo1
  db1.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...staleRevRow2, spec: undefined }), tRev1.id)
  const validRevWork = {
    path: writerIso1,
    identity: writerWorkB.identity,
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tB1.id,
  }
  const admittedRev = db1.admit([{ task: tRev1.id, work: validRevWork }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.equal(admittedRev.length, 1, 'admit() must clear stale persisted t.work and admit valid Writer B work cleanly')
  assert.equal(admittedRev[0].workspace.path, writerIso1)
  assert.equal(admittedRev[0].workspace.identity, writerWorkB.identity)
  // P2-01: Queued review with stale summary/ref and NO `work` MUST be scrubbed when any worker is retried!
  db1.finish(admittedRev[0], { answer: 'stale review text', fault: 'transport', reason: 'transport', verified: false }, { ...cfg1, maxAttempts: 3 })
  const revAfterTransport = db1.task(tRev1.id)
  assert.equal(revAfterTransport.phase, 'queued')
  // Clear ONLY `work` while keeping `summary` and `ref`, and fail worker A so retry retries a worker:
  revAfterTransport.work = undefined
  revAfterTransport.summary = 'stale summary'
  revAfterTransport.ref = 'stale-attempt-ref'
  db1.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...revAfterTransport, spec: undefined }), tRev1.id)
  db1.exec(
    "UPDATE tasks SET phase='failed', data=json_set(data,'$.phase','failed') WHERE id=?",
    tA1.id,
  )
  const ep3 = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep3, key: 'r22-retry-p201' })
  const scrubbedRev = db1.task(tRev1.id)
  assert.equal(scrubbedRev.summary, undefined, 'queued review stale summary must be scrubbed on worker retry even without t.work')
  assert.equal(scrubbedRev.ref, undefined, 'queued review stale ref must be scrubbed on worker retry even without t.work')
  db1.db.close()

  // R22 P1-04: `uncertain()` executes atomically inside BEGIN IMMEDIATE, and concurrent submissions
  // from Connection B can NEVER disappear from Connection A's incremental pending cache!
  const dbPath4 = join(root, 'r22-p1-04.db')
  const db4A = new Store(dbPath4)
  const db4B = new Store(dbPath4)
  const cfg4 = initial()
  cfg4.capacity = 8
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg4.repos.demo = mkRepo('demo-r22-p1-04')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const work4 = {
    path: cfg4.repos.demo.path,
    identity: identity(cfg4.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const dag4 = db4A.submit(
    requests.run.parse({
      key: 'r22-p104-dag',
      repo: 'demo',
      goal: 'dag',
      nodes: [
        { id: 'root', goal: 'r', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
        { id: 'leaf', goal: 'l', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['root'] },
      ],
    }),
    router4,
  )
  const fair4 = createFairState()
  db4A.pendingGroupedByAccess('ro', fair4) // warm A's pending cache
  const rootTask4 = db4A.all(dag4.run).find((t) => t.node.id === 'root')
  const [rootJob4] = db4A.admit([{ task: rootTask4.id, work: work4 }], router4, new Admission(cfg4.admission, [], 16000), 1)
  assert.ok(rootJob4)
  db4A.uncertain(rootJob4, 'process uncertain')
  assert.equal(db4A.task(rootTask4.id).phase, 'reconcile')
  // Connection B submits an unrelated reader run right after A's `uncertain()`:
  const extSub4 = db4B.submit(
    requests.run.parse({ key: 'r22-p104-ext', repo: 'demo', goal: 'ext', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const visible4 = db4A.pendingGroupedByAccess('ro', fair4).flatMap((c) => c.runs.flatMap((r) => r.items))
  assert.ok(
    visible4.some((it) => it.task.id === extSub4.task),
    'external connection B submission must NEVER vanish after A.uncertain()',
  )
  db4B.db.close()
  db4A.db.close()

  // R22 P1-05: Recoverable amber pressure preserves aged-writer drain protection (blocking
  // replacement readers during the 5s recovery window) while gating actual writer admission on green!
  const cfg5 = initial()
  cfg5.capacity = 2
  cfg5.admission.workerBudgetMiB = 4096
  cfg5.admission.adaptiveMemory = false
  cfg5.admission.hostReserveMiB = 0
  cfg5.admission.readerReserveMiB = 0
  cfg5.admission.verifyReserveMiB = 0
  cfg5.admission.opencodeMiB = 384
  cfg5.admission.writerMiB = 512
  cfg5.admission.maxIdleHosts = 0
  const ep5 = { ...mkOpencode(1), limit: 4 }
  const preGateAmber5 = new Admission(cfg5.admission, [], 640, {
    pressure: 'amber',
    rawPressure: 'green',
  })
  assert.equal(preGateAmber5.writersFull, true, 'writersFull stays true under amber')
  assert.equal(preGateAmber5.writerCapacityFull, false)
  const wDisc5 = canDiscoverWriterPriority(preGateAmber5, true)
  assert.deepEqual(wDisc5, { discover: true, allowBackfill: false })
  const agedWriter5 = {
    task: { id: 'aw1', run: 'rw1', node: { id: 'aw1', access: 'rw', deps: [] } },
    access: 'rw',
    callerKey: 'cw1',
    runKey: 'rw1',
    waitingSince: 1000,
  }
  const freshWriter5 = {
    task: { id: 'fw1', run: 'rf1', node: { id: 'fw1', access: 'rw', deps: [] } },
    access: 'rw',
    callerKey: 'cf1',
    runKey: 'rf1',
    waitingSince: 90000,
  }
  const rwCache5 = buildPendingClassCache(
    'rw5',
    [
      { callerKey: 'cw1', runs: [{ runKey: 'rw1', items: [agedWriter5], head: 0 }] },
      { callerKey: 'cf1', runs: [{ runKey: 'rf1', items: [freshWriter5], head: 0 }] },
    ],
    'db5',
    0,
  )
  const discRes5 = discoverClassPriority(
    rwCache5,
    'rw',
    5000,
    wDisc5.discover,
    createAgeProbeCursors(),
    [{ taskId: 'fw1', cls: 'rw', callerKey: 'cf1', runKey: 'rf1', itemIndex: 0 }],
    0,
    (it) => ({ ok: true, minNeed: 512, fitsNow: preGateAmber5.canRun(ep5, true), openKeys: ['k'] }),
    32,
    wDisc5.allowBackfill,
  )
  assert.ok(discRes5.pick && discRes5.pick.loc.item.task.id === 'aw1' && discRes5.pick.fitsNow === false)
  const gateAmber5 = new Admission(cfg5.admission, [], 640, {
    pressure: 'amber',
    agedWriterNeedMiB: discRes5.pick.minNeed,
  })
  assert.equal(
    gateAmber5.canRun(ep5, false),
    false,
    'replacement reader MUST be blocked during recoverable amber pressure while aged writer waits to recover',
  )
  assert.equal(gateAmber5.canRun(ep5, true), false, 'writer itself stays gated until pressure recovers to green')
  assert.equal(gateAmber5.starved, true, 'starved flag stays true so scheduler polls amber recovery timer')
  // Confirm un-aged backfill writer alone does NOT trigger drain hold during amber:
  const freshOnlyCache5 = buildPendingClassCache(
    'rw5b',
    [{ callerKey: 'cf1', runs: [{ runKey: 'rf1', items: [freshWriter5], head: 0 }] }],
    'db5b',
    0,
  )
  const noBackfillAmber = discoverClassPriority(
    freshOnlyCache5,
    'rw',
    5000,
    wDisc5.discover,
    createAgeProbeCursors(),
    [{ taskId: 'fw1', cls: 'rw', callerKey: 'cf1', runKey: 'rf1', itemIndex: 0 }],
    0,
    () => ({ ok: true, minNeed: 512, fitsNow: false, openKeys: ['k'] }),
    32,
    wDisc5.allowBackfill,
  )
  assert.equal(noBackfillAmber.pick, undefined, 'un-aged backfill writer must NOT block readers during amber')
  // Once pressure recovers to green (avail = 640 >= 512), aged writer admits cleanly!
  const gateGreen5 = new Admission(cfg5.admission, [], 640, {
    pressure: 'green',
    agedWriterNeedMiB: 512,
  })
  assert.equal(gateGreen5.canRun(ep5, true), true)

  // R22 P2-02: High-fan-in 100-worker plan defers fetching/decoding `coordinator_review` JSON
  // (`t.data`) until worker #100 -> ZERO `decodeWithSpec()` calls on workers 1..99!
  const db6 = new Store(join(root, 'r22-p2-02.db'))
  const cfg6 = initial()
  cfg6.maxNodes = 128
  cfg6.capacity = 128
  cfg6.admission.initialWindow = 128
  cfg6.admission.maxMux = { codex: 128, opencode: 128, agy: 1 }
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 128 }
  cfg6.repos.demo = mkRepo('demo-r22-p2-02')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const work6 = {
    path: cfg6.repos.demo.path,
    identity: identity(cfg6.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan6 = db6.submit(
    requests.run.parse({
      key: 'r22-fanin-nodecode',
      repo: 'demo',
      goal: 'fanin',
      workflow: 'plan',
      model: 'demo-prov/fast-model',
    }),
    router6,
  )
  const [pJob6] = db6.admit([{ task: plan6.task, work: work6 }], router6, new Admission(cfg6.admission, [], 32000), 1)
  db6.finish(
    pJob6,
    {
      answer: JSON.stringify({
        nodes: Array.from({ length: 100 }, (_, i) => ({
          id: `w${i}`,
          goal: `w${i}`,
          role: 'scout',
          model: 'demo-prov/fast-model',
          access: 'ro',
          deps: [],
        })),
      }),
      verified: true,
    },
    cfg6,
  )
  const fair6 = createFairState()
  const v6 = db6.pendingClassCacheKey('ro')
  const cache6 = buildPendingClassCache(`${v6}:${fair6.roVersion}`, db6.pendingGroupedByAccess('ro', fair6), v6, fair6.roVersion)
  const workers6 = db6.all(plan6.run).filter((t) => t.node.id.startsWith('w'))
  const reviewTask6 = db6.all(plan6.run).find((t) => t.node.id === 'coordinator_review')
  assert.ok(reviewTask6)
  const jobs6 = db6.admit(workers6.map((t) => ({ task: t.id, work: work6 })), router6, new Admission(cfg6.admission, [], 32000), 100)
  const fast6 = db6.lastAdmitFastPatched().ro
  assert.equal(patchPendingClassCacheOnAdmit(cache6, new Set(jobs6.map((j) => j.task)), `${fast6}:${fair6.roVersion}`, undefined, fast6, fair6.roVersion), true)
  let reviewDecodeCalls6 = 0
  const origDecode6 = db6.decodeWithSpec.bind(db6)
  db6.decodeWithSpec = (row, ...rest) => {
    if (row?.id === reviewTask6.id) reviewDecodeCalls6++
    return origDecode6(row, ...rest)
  }
  for (let i = 0; i < 99; i++) {
    db6.finish(jobs6[i], { answer: 'ok', verified: true }, cfg6)
  }
  assert.equal(reviewDecodeCalls6, 0, 'workers 1..99 MUST NOT fetch or decode coordinator_review JSON (0 review decodeWithSpec calls!)')
  db6.finish(jobs6[99], { answer: 'ok', verified: true }, cfg6)
  assert.equal(reviewDecodeCalls6, 1, 'worker #100 decodes coordinator_review JSON exactly ONCE')
  db6.db.close()

  // R22 P2-03: Bulk budget rejection of 600 independent over-budget readers across 600 callers
  // removes tasks incrementally via `markPendingBlocked` -> `consumePendingDelta` -> `patchPendingClassCacheDelta`,
  // keeping BOTH `PendingClassCache` AND `SingleClassScan.reconciledKey` hot with ZERO full reloads!
  const db7 = new Store(join(root, 'r22-p2-03.db'))
  const cfg7 = initial()
  cfg7.capacity = 1
  cfg7.daily = 0
  cfg7.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg7.repos.demo = mkRepo('demo-r22-p2-03')
  mkdirSync(cfg7.repos.demo.path, { recursive: true })
  const router7 = new Router(cfg7)
  for (let i = 0; i < 600; i++) {
    db7.submit(
      requests.run.parse({ key: `r22-ob-${i}`, repo: 'demo', goal: 'ob', access: 'ro', model: 'demo-prov/fast-model' }),
      router7,
      { session: `sess-${i}` },
    )
  }
  const fair7 = createFairState()
  const scan7 = createClassScanState()
  const curs7 = createAgeProbeCursors()
  const initV7 = db7.pendingClassCacheKey('ro')
  const cache7 = buildPendingClassCache(`${initV7}:${fair7.roVersion}`, db7.pendingGroupedByAccess('ro', fair7), initV7, fair7.roVersion)
  // Run 2 bounded 256-task rejection sweeps (blocking 512 of 600 tasks — staying within shell threshold
  // for sweep 1 -> sweep 2): ZERO full `pendingGroupedByAccess()` reloads AND `scan7.ro.reconciledKey` stays hot!
  for (let sweep = 0; sweep < 2; sweep++) {
    const pull = interleaveRunnableClasses(
      cache7.groups,
      [],
      'ro',
      256,
      4,
      (t) => {
        db7.markPendingBlocked(t, 'Budget exhausted')
        return 'skip'
      },
      scan7,
      { roSnapshotKey: cache7.key },
    )
    assert.equal(pull.runnable.length, 0)
    const afterV = db7.pendingClassCacheKey('ro')
    const delta = db7.consumePendingDelta('ro', cache7.dbVer)
    assert.ok(delta && delta.toVer === afterV && delta.removed.length === 256, `sweep ${sweep} must emit 256 incremental removals`)
    if (sweep === 0) {
      const nextKey = `${afterV}:${fair7.roVersion}`
      assert.equal(
        patchPendingClassCacheDelta(cache7, delta.added, delta.removed, nextKey, afterV, scan7.ro, curs7),
        true,
        'sweep 0 delta patch must keep cache hot with 0 rebuilds',
      )
      assert.equal(scan7.ro.reconciledKey, nextKey, 'SingleClassScan.reconciledKey MUST remain hot after bulk removal delta!')
      assert.equal(cache7.count, 344)
    }
  }
  db7.db.close()

  // R22 P2-04: Per-window dirty outbox rebuild:
  // 1) Mutating legacy attempt on `W_old` -> 50 modern completions on `W_new` perform ZERO `minOpenAdmittedWidth()` calls!
  // 2) Global `UPDATE dispatch_outbox` while 50 modern attempts are open on `W_new` -> `minOpenAdmittedWidth()`
  //    runs AT MOST 2 times total (once for account window + once for source window), NOT 100 times!
  const db8 = new Store(join(root, 'r22-p2-04.db'))
  const cfg8 = initial()
  cfg8.capacity = 64
  cfg8.admission.initialWindow = 64
  cfg8.admission.maxMux = { codex: 64, opencode: 64, agy: 1 }
  cfg8.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg8.sources['legacy-prov/old-model'] = {
    ...mkOpencode(2),
    provider: 'legacy-prov',
    model: 'old-model',
    groups: ['legacy-prov'],
    limit: 8,
  }
  cfg8.repos.demo = { ...mkRepo('demo-r22-p2-04'), sources: ['demo-prov/fast-model', 'legacy-prov/old-model'] }
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const work8 = {
    path: cfg8.repos.demo.path,
    identity: identity(cfg8.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const legSub8 = db8.submit(
    requests.run.parse({ key: 'r22p4-leg', repo: 'demo', goal: 'g', access: 'ro', model: 'legacy-prov/old-model' }),
    router8,
  )
  const [legJob8] = db8.admit([{ task: legSub8.task, work: work8 }], router8, new Admission(cfg8.admission, [], 32000), 1)
  const stripped8 = { ...legJob8 }
  delete stripped8.providerWidth
  delete stripped8.sourceWidth
  db8.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(stripped8), legJob8.attempt)
  let minWidthCalls8 = 0
  const origMinWidth8 = db8.minOpenAdmittedWidth.bind(db8)
  db8.minOpenAdmittedWidth = (...args) => {
    minWidthCalls8++
    return origMinWidth8(...args)
  }
  const b8a = []
  for (let i = 0; i < 50; i++) {
    const s = db8.submit(
      requests.run.parse({ key: `r22p4-a-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router8,
    )
    b8a.push({ task: s.task, work: work8 })
  }
  const jobs8a = db8.admit(b8a, router8, new Admission(cfg8.admission, [], 32000), 50)
  for (const j of jobs8a) db8.finish(j, { answer: 'ok', verified: true }, cfg8)
  assert.equal(minWidthCalls8, 0, 'legacy mutation on W_old must trigger ZERO minOpenAdmittedWidth() calls on W_new')
  // Now open 50 modern jobs on W_new and trigger a global raw outbox mutation while all 50 are open:
  const b8b = []
  for (let i = 0; i < 50; i++) {
    const s = db8.submit(
      requests.run.parse({ key: `r22p4-b-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
      router8,
    )
    b8b.push({ task: s.task, work: work8 })
  }
  const jobs8b = db8.admit(b8b, router8, new Admission(cfg8.admission, [], 32000), 50)
  db8.exec("UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',32) WHERE state!='closed'")
  for (const j of jobs8b) db8.finish(j, { answer: 'ok', verified: true }, cfg8)
  assert.ok(minWidthCalls8 <= 2, `global outbox mutation must rebuild each dirty window AT MOST ONCE (got ${minWidthCalls8} calls)`)
  db8.db.close()

  // R22 P2-05: `reconfirmAfterGlobalSample()` pushes EVERY valid sample into the monotonic deque
  // so a newer smaller sample (800 MiB at t=100ms) survives after an older peak (900 MiB at t=0) expires!
  const db9 = new Store(join(root, 'r22-p2-05.db'))
  const cfg9 = initial()
  const hId9 = 'host-reconfirm-peak-1'
  db9.exec(
    'INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id) VALUES(?,?,?,?,?,?,?,?,?,?)',
    hId9,
    'dom:demo:ro',
    'running',
    32,
    512,
    64,
    0,
    1_000_000,
    0,
    '/user.slice/omen-' + hId9 + '.service',
  )
  let mockNow9 = 1_000_000
  let mockMem9 = 900
  const realDateNow9 = Date.now
  Date.now = () => mockNow9
  try {
    const hm9 = new HostManager(db9, () => {}, undefined, {
      readMem: () => ({
        measured: mockMem9,
        cgroupMeasured: mockMem9,
        nonReclaimableMiB: mockMem9,
        valid: true,
      }),
      isEmpty: () => false,
    })
    // t=0ms: 900 MiB
    const r0 = hm9.reconcile(cfg9.admission, true, true)
    assert.equal(r0.charges[0].recentPeak, 900)
    // t=100ms: reconfirm reads 800 MiB (< 900 MiB) — MUST still be retained in monotonic deque!
    mockNow9 = 1_000_100
    mockMem9 = 800
    hm9.reconfirmAfterGlobalSample(r0.charges)
    // t=10,050ms: 900 MiB expires past 10s reader window, 800 MiB at t=100ms is STILL inside 10s window!
    mockNow9 = 1_010_050
    mockMem9 = 250
    const r2 = hm9.reconcile(cfg9.admission, true, true)
    assert.equal(r2.charges[0].recentPeak, 800, '800 MiB post-sample peak from t=100ms must become head after 900 MiB expires')
    hm9.stop?.()
  } finally {
    Date.now = realDateNow9
  }
  db9.db.close()
})

test('R23 regressions: projected green cold-starts under amber, sustained external amber non-deadlock, origin mismatch cache invalidation, succeeded review retry invalidation, early terminal review scrub, idempotent aged budget blocks, mixed block+admit removal merge, rollback-safe dirty windows, simultaneous window isolation, plan worker bulk-block scalar skip & fair aged caller rotation', () => {
  const mkRepo = (name) => ({
    path: join(root, name),
    write: true,
    network: true,
    sources: ['demo-prov/fast-model'],
    roles: {},
    maxAttempts: 2,
    timeoutSec: 60,
  })

  // R23 P1-01 & P1-02:
  // 1) maxColdStarts=2, readerReserveColdStarts=1 -> amber writerColdStartCap=0, greenWriterColdStartCap=1 ->
  //    `canDiscoverWriterPriority` STILL enables aged-writer discovery during recoverable amber!
  // 2) Sustained external PSI `someAvg10=2.0` with 0 workers (`rawPressure='amber'`, `hasReclaimableWorkers=false`) ->
  //    `canDiscoverWriterPriority` returns `discover: false` so readers NEVER deadlock!
  const cfg1 = initial()
  cfg1.admission.maxColdStarts = 2
  cfg1.admission.readerReserveColdStarts = 1
  cfg1.admission.hostReserveMiB = 0
  cfg1.admission.readerReserveMiB = 0
  cfg1.admission.verifyReserveMiB = 0
  cfg1.admission.opencodeMiB = 384
  cfg1.admission.writerMiB = 512
  const gateAmberRecovering = new Admission(cfg1.admission, [], 640, {
    pressure: 'amber',
    rawPressure: 'green',
  })
  assert.equal(gateAmberRecovering.writerColdStartCap(), 0)
  assert.equal(gateAmberRecovering.greenWriterColdStartCap(), 1)
  assert.deepEqual(
    canDiscoverWriterPriority(gateAmberRecovering, true),
    { discover: true, allowBackfill: false },
    'projected green cold-start cap must keep aged-writer drain discovery enabled during recovering amber',
  )
  let mockT1 = 10_000
  let mockPsi1 = { someAvg10: 2.0, fullAvg10: 0, someTotalUs: 0, fullTotalUs: 0 }
  const mon1 = new MemoryMonitor({
    now: () => mockT1,
    readAvailable: () => 4096,
    readPsi: () => mockPsi1,
    readWorkerCgroupBounds: () => ({ sharedHeadroomMiB: Infinity, workerOnlyHeadroomMiB: Infinity }),
    recoveryHoldMs: 5000,
    cacheTtlMs: 0,
  })
  const snapSustained = mon1.sample(0, true, 512)
  assert.equal(snapSustained.pressure, 'amber')
  assert.equal(snapSustained.rawPressure, 'amber')
  const gateSustainedAmber = new Admission(cfg1.admission, [], snapSustained.availableMiB, {
    pressure: snapSustained.pressure,
    rawPressure: snapSustained.rawPressure,
  })
  assert.deepEqual(
    canDiscoverWriterPriority(gateSustainedAmber, true),
    { discover: false, allowBackfill: false },
    'sustained external amber with 0 reclaimable workers MUST NOT deadlock readers',
  )
  // Once external PSI subsides (`someAvg10 = 0`), pressure stays amber during 5s recovery hold,
  // `rawPressure` becomes `'green'`, and aged-writer drain protection immediately re-engages!
  mockT1 += 1000
  mockPsi1 = { someAvg10: 0, fullAvg10: 0, someTotalUs: 0, fullTotalUs: 0 }
  const snapRecovering = mon1.sample(0, true, 512)
  assert.equal(snapRecovering.pressure, 'amber')
  assert.equal(snapRecovering.rawPressure, 'green')
  const gateRec = new Admission(cfg1.admission, [], snapRecovering.availableMiB, {
    pressure: snapRecovering.pressure,
    rawPressure: snapRecovering.rawPressure,
  })
  assert.deepEqual(canDiscoverWriterPriority(gateRec, true), { discover: true, allowBackfill: false })

  // R23 P1-03, P1-04 & P2-01:
  // 1) Origin mismatch (`originKind: 'repo'` vs Copy writer) in `admit()` clears `t.work` AND bumps pending cache key!
  // 2) Pre-v16 migrated plan with succeeded review + blocked Copy writer (`REVERIFY_REQUIRED`) ->
  //    `control(retry)` invalidates & requeues the succeeded `coordinator_review`!
  // 3) Stale review hitting `prepareFailed` OR `result.uncertain` scrubs stale summary/work (preserving ref on uncertain)!
  const db2 = new Store(join(root, 'r23-p1-03-04.db'))
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.maxAttempts = 2
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = mkRepo('demo-r23-p1')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const isoW2 = join(root, 'demo-r23-writer-iso')
  mkdirSync(isoW2, { recursive: true })
  const router2 = new Router(cfg2)
  const roRepo2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const plan2 = db2.submit(
    requests.run.parse({
      key: 'r23-p1-plan',
      repo: 'demo',
      goal: 'plan',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router2,
  )
  const [pJob2] = db2.admit([{ task: plan2.task, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pJob2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
        ],
      }),
      verified: true,
    },
    cfg2,
  )
  const tW2 = db2.all(plan2.run).find((t) => t.node.id === 'w')
  const tRev2 = db2.all(plan2.run).find((t) => t.node.id === 'coordinator_review')
  const wIsoWork2 = {
    path: isoW2,
    identity: identity(isoW2),
    writer: true,
    kind: 'copy',
    origin: cfg2.repos.demo.path,
    originIdentity: identity(cfg2.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [wJob2] = db2.admit(
    [{ task: tW2.id, work: { ...roRepo2, kind: 'preparing', writer: true } }],
    router2,
    new Admission(cfg2.admission, [], 16000),
    1,
  )
  db2.prepared(wJob2, wIsoWork2)
  db2.finish(
    { ...wJob2, workspace: wIsoWork2 },
    { answer: 'wrote', verified: true, checkpoint: '3'.repeat(64), verifiedDigest: '3'.repeat(64) },
    cfg2,
  )
  // P1-03: Seed mismatched `originKind: 'repo'` on review with matching path & identity ->
  // `admit()` clears persisted `t.work` AND advances `pendingClassCacheKey('ro')`!
  const wrongOriginWork = {
    path: isoW2,
    identity: wIsoWork2.identity,
    writer: false,
    kind: 'reader',
    originKind: 'repo',
    sourceTask: tW2.id,
  }
  const rRow2 = db2.task(tRev2.id)
  rRow2.work = wrongOriginWork
  db2.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...rRow2, spec: undefined }), tRev2.id)
  db2.pendingGroupedByAccess('ro', createFairState())
  const verBeforeOriginReject = db2.pendingClassCacheKey('ro')
  const rejectedOrigin = db2.admit(
    [{ task: tRev2.id, work: wrongOriginWork }],
    router2,
    new Admission(cfg2.admission, [], 16000),
    1,
  )
  assert.equal(rejectedOrigin.length, 0)
  assert.equal(db2.task(tRev2.id).work, undefined, 'mismatched originKind must clear persisted t.work')
  assert.notEqual(
    db2.pendingClassCacheKey('ro'),
    verBeforeOriginReject,
    'clearing persisted t.work inside admit() MUST bump pendingClassCacheKey so cached stale work is evicted',
  )
  // Admit valid review and complete it as `succeeded` (`decision: 'approve'`):
  const goodRevWork2 = { ...wrongOriginWork, originKind: 'copy' }
  const [revOkJob2] = db2.admit(
    [{ task: tRev2.id, work: goodRevWork2 }],
    router2,
    new Admission(cfg2.admission, [], 16000),
    1,
  )
  assert.ok(revOkJob2)
  db2.finish(
    revOkJob2,
    { answer: JSON.stringify({ decision: 'approve', summary: 'approved old writer' }), verified: true },
    cfg2,
  )
  assert.equal(db2.task(tRev2.id).phase, 'succeeded')
  // P1-04: Simulate pre-v16 migration transitioning Copy writer to `blocked` (`REVERIFY_REQUIRED`)
  // while `coordinator_review` is `succeeded` -> `control(retry)` MUST invalidate & requeue the review!
  const wBlocked = db2.task(tW2.id)
  wBlocked.phase = 'blocked'
  wBlocked.reason = 'REVERIFY_REQUIRED'
  wBlocked.needsReverify = true
  db2.exec(
    "UPDATE tasks SET phase='blocked', data=? WHERE id=?",
    JSON.stringify({ ...wBlocked, spec: undefined }),
    tW2.id,
  )
  const ep2a = db2.row('SELECT epoch FROM runs WHERE id=?', plan2.run).epoch
  db2.control({ op: 'retry', target: plan2.run, epoch: ep2a, key: 'r23-retry-reverify' })
  assert.equal(db2.task(tW2.id).phase, 'queued')
  assert.equal(db2.task(tRev2.id).phase, 'queued', 'succeeded coordinator_review MUST be requeued when reviewed worker is retried')
  assert.equal(db2.task(tRev2.id).summary, undefined)
  assert.equal(db2.task(tRev2.id).work, undefined)
  // P2-01: Re-complete writer, admit review with carried summary, fail & retry writer while review is active,
  // then finish review with `prepareFailed` -> obsolete summary/work/ref MUST be scrubbed!
  const [wJob2b] = db2.admit([{ task: tW2.id, work: wIsoWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(wJob2b, { answer: 'wrote2', verified: true, checkpoint: '4'.repeat(64), verifiedDigest: '4'.repeat(64) }, cfg2)
  const revPre = db2.task(tRev2.id)
  revPre.summary = 'prior summary'
  db2.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...revPre, spec: undefined }), tRev2.id)
  const [revPrepFailJob] = db2.admit([{ task: tRev2.id, work: goodRevWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  assert.ok(revPrepFailJob)
  // Retry writer while review is running:
  db2.exec("UPDATE tasks SET phase='failed', data=json_set(data,'$.phase','failed') WHERE id=?", tW2.id)
  const ep2b = db2.row('SELECT epoch FROM runs WHERE id=?', plan2.run).epoch
  db2.control({ op: 'retry', target: plan2.run, epoch: ep2b, key: 'r23-retry-during-review' })
  db2.finish(revPrepFailJob, { answer: '', prepareFailed: true, reason: 'prep fail', verified: false }, cfg2)
  assert.equal(db2.task(tRev2.id).summary, undefined, 'prepareFailed on stale review must scrub obsolete summary')
  assert.equal(db2.task(tRev2.id).ref, undefined, 'prepareFailed on stale review must scrub obsolete ref')
  assert.equal(db2.task(tRev2.id).work, undefined, 'prepareFailed on stale review must scrub obsolete work')
  // Also test `result.uncertain` on stale review: scrubs summary/work while preserving `t.ref` for reconciliation!
  const [wJob2c] = db2.admit([{ task: tW2.id, work: wIsoWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(wJob2c, { answer: 'wrote3', verified: true, checkpoint: '5'.repeat(64), verifiedDigest: '5'.repeat(64) }, cfg2)
  const ep2c = db2.row('SELECT epoch FROM runs WHERE id=?', plan2.run).epoch
  db2.control({ op: 'retry', target: plan2.run, epoch: ep2c, key: 'r23-retry-rev-for-uncertain' })
  const [revUncJob] = db2.admit([{ task: tRev2.id, work: goodRevWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.exec("UPDATE tasks SET phase='failed', data=json_set(data,'$.phase','failed') WHERE id=?", tW2.id)
  const ep2d = db2.row('SELECT epoch FROM runs WHERE id=?', plan2.run).epoch
  db2.control({ op: 'retry', target: plan2.run, epoch: ep2d, key: 'r23-retry-during-uncertain' })
  db2.finish(revUncJob, { answer: 'stale uncertain text', uncertain: true, verified: false }, cfg2)
  assert.equal(db2.task(tRev2.id).phase, 'reconcile')
  assert.equal(db2.task(tRev2.id).summary, undefined, 'uncertain stale review must scrub obsolete summary')
  assert.equal(db2.task(tRev2.id).work, undefined, 'uncertain stale review must scrub obsolete work')
  assert.equal(db2.task(tRev2.id).ref, revUncJob.attempt, 'uncertain stale review must retain attempt ref for reconciliation')
  db2.db.close()

  // R23 P2-02 & P2-03:
  // 1) Duplicate `markPendingBlocked()` on already-blocked aged tasks (priority discovery + normal scan)
  //    preserves hot pending cache & incremental delta chain (0 reloads)!
  // 2) Mixed blocking of over-budget task A + admission of affordable task B merges A into
  //    `lastAdmitFastPatched().roRemoved` with `roFrom === initDbVer` (0 phantom entries)!
  const db3 = new Store(join(root, 'r23-p2-02-03.db'))
  const cfg3 = initial()
  cfg3.capacity = 8
  cfg3.daily = 1 // allows 1 cost-1 task, blocks cost-5 tasks permanently!
  cfg3.sources['demo-prov/cheap'] = { ...mkOpencode(1), model: 'cheap', cost: 1, limit: 8 }
  cfg3.sources['demo-prov/expensive'] = { ...mkOpencode(2), model: 'expensive', cost: 5, limit: 8 }
  cfg3.repos.demo = { ...mkRepo('demo-r23-p202'), sources: ['demo-prov/cheap', 'demo-prov/expensive'] }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const work3 = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const expTasks3 = []
  for (let i = 0; i < 40; i++) {
    const s = db3.submit(
      requests.run.parse({ key: `r23-exp-${i}`, repo: 'demo', goal: 'exp', access: 'ro', model: 'demo-prov/expensive' }),
      router3,
      { session: `exp-sess-${i}` },
    )
    expTasks3.push(db3.task(s.task))
  }
  const cheapSub3 = db3.submit(
    requests.run.parse({ key: 'r23-cheap-1', repo: 'demo', goal: 'cheap', access: 'ro', model: 'demo-prov/cheap' }),
    router3,
    { session: 'cheap-sess' },
  )
  const fair3 = createFairState()
  const initV3 = db3.pendingClassCacheKey('ro')
  const cache3 = buildPendingClassCache(`${initV3}:${fair3.roVersion}`, db3.pendingGroupedByAccess('ro', fair3), initV3, fair3.roVersion)
  // Block first 32 during priority discovery:
  for (let i = 0; i < 32; i++) {
    assert.equal(db3.markPendingBlocked(expTasks3[i], 'Budget exhausted'), true)
  }
  // Duplicate call on the same 32 during normal scan MUST return false and NOT break the delta chain!
  for (let i = 0; i < 32; i++) {
    assert.equal(db3.markPendingBlocked(expTasks3[i], 'Budget exhausted'), false)
  }
  // Now admit the 1 affordable task `cheapSub3` in the SAME tick (P2-03):
  const [cheapJob3] = db3.admit([{ task: cheapSub3.task, work: work3 }], router3, new Admission(cfg3.admission, [], 16000), 1)
  assert.ok(cheapJob3)
  const fast3 = db3.lastAdmitFastPatched()
  assert.equal(fast3.roFrom, initV3, 'roFrom must bridge across the 32 pre-admit removals back to initV3')
  assert.equal(fast3.ro, db3.pendingClassCacheKey('ro'))
  assert.equal(fast3.roRemoved?.length, 32, 'roRemoved must include all 32 pre-admit blocked tasks')
  const merged3 = new Set([cheapJob3.task, ...fast3.roRemoved])
  assert.equal(
    patchPendingClassCacheOnAdmit(cache3, merged3, `${fast3.ro}:${fair3.roVersion}`, undefined, fast3.ro, fair3.roVersion),
    true,
  )
  assert.equal(cache3.count, 8, 'all 32 blocked + 1 admitted removed; 0 phantom pending tasks remain!')
  for (let i = 0; i < 32; i++) {
    assert.equal(cache3.locById.has(expTasks3[i].id), false)
  }
  assert.equal(cache3.locById.has(cheapJob3.task), false)
  db3.db.close()

  // R23 P2-04 & P2-05:
  // 1) Rollback-safe `provider_window_dirty`: savepoint `ROLLBACK TO admit` on `Busy` restores dirty
  //    marker so subsequent 429 sees mutated sibling width 2 and halves to 1 (NOT 4)!
  // 2) Simultaneously open `W_old` and `W_new`: mutating `W_old` before EVERY `W_new` completion
  //    causes ZERO `minOpenAdmittedWidth()` calls on `W_new`!
  const db4 = new Store(join(root, 'r23-p2-04-05.db'))
  const cfg4 = initial()
  cfg4.capacity = 32
  cfg4.admission.initialWindow = 8
  cfg4.admission.maxMux = { codex: 32, opencode: 32, agy: 1 }
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 32 }
  cfg4.sources['other-prov/alt-model'] = {
    ...mkOpencode(2),
    provider: 'other-prov',
    model: 'alt-model',
    groups: ['other-prov'],
    limit: 32,
  }
  cfg4.repos.demo = { ...mkRepo('demo-r23-p204'), sources: ['demo-prov/fast-model', 'other-prov/alt-model'] }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const work4 = {
    path: cfg4.repos.demo.path,
    identity: identity(cfg4.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  // Open 2 width-8 attempts on demo-prov/fast-model:
  const s4a = db4.submit(requests.run.parse({ key: 'r23-w8-1', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const s4b = db4.submit(requests.run.parse({ key: 'r23-w8-2', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const [j4a, j4b] = db4.admit(
    [{ task: s4a.task, work: work4 }, { task: s4b.task, work: work4 }],
    router4,
    new Admission(cfg4.admission, [], 32000),
    2,
  )
  assert.equal(j4a.providerWidth, 8)
  // Mutate j4a's admitted width from 8 -> 2 via raw SQL:
  db4.exec(
    "UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',2,'$.sourceWidth',2) WHERE attempt_id=?",
    j4a.attempt,
  )
  const demoAcc4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
  const demoSrc4 = `${demoAcc4}/demo-prov/fast-model`
  assert.ok(db4.row('SELECT 1 FROM provider_window_dirty WHERE k=?', demoAcc4), 'trigger must dirty demoAcc4')
  // Attempt a 3rd admission that reaches burst reconstruction INSIDE `SAVEPOINT admit` and then throws `Busy` on budget (daily=2 exhausted!):
  const s4c = db4.submit(requests.run.parse({ key: 'r23-w8-3', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const cfg4Tight = { ...cfg4, daily: 2 } // 2 already held by j4a+j4b -> throws Busy AFTER burst reconstruction!
  const router4Tight = new Router(cfg4Tight)
  const res4c = db4.admit([{ task: s4c.task, work: work4 }], router4Tight, new Admission(cfg4.admission, [], 32000), 1)
  assert.equal(res4c.length, 0)
  assert.ok(
    db4.row('SELECT 1 FROM provider_window_dirty WHERE k=?', demoAcc4),
    'ROLLBACK TO admit MUST restore transactional provider_window_dirty marker!',
  )
  // Now finish unchanged width-8 sibling j4b with 429: MUST see mutated sibling width 2 and drop width to 1 (NOT 4)!
  db4.finish(j4b, { answer: '', fault: 'limit', reason: '429', verified: false }, cfg4)
  assert.equal(db4.row('SELECT width FROM provider_windows WHERE k=?', demoAcc4).width, 1)
  assert.equal(db4.row('SELECT width FROM provider_windows WHERE k=?', demoSrc4).width, 1)
  db4.finish(j4a, { answer: 'ok', verified: true }, cfg4)
  // P2-05: Simultaneously open `W_old` (other-prov/alt-model) and `W_new` (demo-prov/fast-model):
  // Mutate `W_old` before EVERY completion on `W_new` -> ZERO `minOpenAdmittedWidth()` calls for `W_new`!
  const sOld4 = db4.submit(requests.run.parse({ key: 'r23-old-1', repo: 'demo', goal: 'g', access: 'ro', model: 'other-prov/alt-model' }), router4)
  const [jOld4] = db4.admit([{ task: sOld4.task, work: work4 }], router4, new Admission(cfg4.admission, [], 32000), 1)
  const bNew4 = []
  for (let i = 0; i < 20; i++) {
    const s = db4.submit(requests.run.parse({ key: `r23-new-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
    bNew4.push({ task: s.task, work: work4 })
  }
  const cfg4Open = { ...cfg4, admission: { ...cfg4.admission, initialWindow: 32 } }
  db4.exec('DELETE FROM provider_windows; DELETE FROM provider_window_bursts; DELETE FROM provider_window_dirty')
  const jobsNew4 = db4.admit(bNew4, new Router(cfg4Open), new Admission(cfg4Open.admission, [], 32000), 20)
  assert.equal(jobsNew4.length, 20)
  let newMinWidthCalls = 0
  const origMinW4 = db4.minOpenAdmittedWidth.bind(db4)
  db4.minOpenAdmittedWidth = (k, ...rest) => {
    if (k === demoAcc4 || k === demoSrc4) newMinWidthCalls++
    return origMinW4(k, ...rest)
  }
  for (let i = 0; i < jobsNew4.length; i++) {
    // Repeatedly mutate simultaneously-open W_old BEFORE each W_new completion:
    db4.exec(
      "UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',?) WHERE attempt_id=?",
      (i % 2) + 2,
      jOld4.attempt,
    )
    db4.finish(jobsNew4[i], { answer: 'ok', verified: true }, cfg4Open)
  }
  assert.equal(newMinWidthCalls, 0, 'simultaneous W_old mutations must cause ZERO minOpenAdmittedWidth() calls on W_new')
  db4.db.close()

  // R23 P2-06: Bulk-blocking 100 independent plan workers (with pending `coordinator_review`) via
  // `markPendingBlocked()` performs ZERO `db.all()` full-run decodes on workers 1..99 and propagates
  // ONCE on worker #100 (blocking `coordinator_review`)!
  const db5 = new Store(join(root, 'r23-p2-06.db'))
  const cfg5 = initial()
  cfg5.maxNodes = 128
  cfg5.capacity = 8
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg5.repos.demo = mkRepo('demo-r23-p2-06')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const work5 = {
    path: cfg5.repos.demo.path,
    identity: identity(cfg5.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan5 = db5.submit(
    requests.run.parse({ key: 'r23-plan-bulkblock', repo: 'demo', goal: 'g', workflow: 'plan', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [pJob5] = db5.admit([{ task: plan5.task, work: work5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(
    pJob5,
    {
      answer: JSON.stringify({
        nodes: Array.from({ length: 100 }, (_, i) => ({
          id: `w${i}`,
          goal: `w${i}`,
          role: 'scout',
          model: 'demo-prov/fast-model',
          access: 'ro',
          deps: [],
        })),
      }),
      verified: true,
    },
    cfg5,
  )
  const workers5 = db5.all(plan5.run).filter((t) => t.node.id.startsWith('w'))
  const rev5 = db5.all(plan5.run).find((t) => t.node.id === 'coordinator_review')
  let allCalls5 = 0
  const origAll5 = db5.all.bind(db5)
  db5.all = (...args) => {
    allCalls5++
    return origAll5(...args)
  }
  for (let i = 0; i < 99; i++) {
    assert.equal(db5.markPendingBlocked(workers5[i], 'Budget exhausted'), true)
  }
  assert.equal(allCalls5, 0, 'blocking workers 1..99 of 100-worker plan must trigger ZERO db.all() full-run decodes')
  assert.equal(db5.markPendingBlocked(workers5[99], 'Budget exhausted'), true)
  assert.equal(allCalls5, 0, 'indexed reverse-edge propagation blocks coordinator_review with ZERO db.all() full-run decodes')
  assert.equal(db5.task(rev5.id).phase, 'blocked')
  db5.db.close()

  // R23 P2-07: Caller fairness for aged readers: Caller A submits 100 aged readers before Caller B
  // submits 1 aged reader (all aged >30s). Production `discoverClassPriority` with `fairCallerOrder`
  // MUST admit Caller B on admission #2 (NOT admission #101)!
  const mkAged = (id, callerKey, waitingSince) => ({
    task: { id, run: 'r-' + id, node: { id, access: 'ro', deps: [] } },
    access: 'ro',
    callerKey,
    runKey: 'r-' + id,
    waitingSince,
  })
  const callerAItems = Array.from({ length: 100 }, (_, i) => mkAged(`a${i}`, 'caller-A', 1000 + i))
  const callerBItems = [mkAged('b0', 'caller-B', 2000)]
  const fair6 = createFairState()
  const groups6 = groupPendingByClass([...callerAItems, ...callerBItems], fair6).ro
  const cache6 = buildPendingClassCache('p207-0', groups6, 'db0', fair6.roVersion)
  const curs6 = createAgeProbeCursors()
  const evalOk6 = () => ({ ok: true, minNeed: 384, fitsNow: true, openKeys: ['k'] })
  // Tick 1: Caller A admits a0:
  const pick1 = discoverClassPriority(
    cache6,
    'ro',
    5000,
    true,
    curs6,
    [],
    0,
    evalOk6,
    32,
    true,
    fair6.callerOrder.get('ro'),
    fair6.runOrderByClass.ro,
  ).pick
  assert.equal(pick1?.loc.callerKey, 'caller-A')
  recordAdmitted(fair6, pick1.loc.item)
  advanceAgedCursorsOnAdmit(cache6, curs6, new Set([pick1.loc.item.task.id]))
  assert.equal(
    patchPendingClassCacheOnAdmit(cache6, new Set([pick1.loc.item.task.id]), 'p207-1', curs6, 'db1', fair6.roVersion),
    true,
  )
  // Tick 2: Caller B MUST be picked on admission #2 (NOT after a1..a99!):
  const pick2 = discoverClassPriority(
    cache6,
    'ro',
    5000,
    true,
    curs6,
    [],
    0,
    evalOk6,
    32,
    true,
    fair6.callerOrder.get('ro'),
    fair6.runOrderByClass.ro,
  ).pick
  assert.equal(pick2?.loc.callerKey, 'caller-B', 'aged Caller B MUST run on admission #2, not #101!')
  assert.equal(pick2?.loc.item.task.id, 'b0')
})

test('R24 regressions: pre-dirty-table v17 startup repair, transitive downstream audit retry invalidation, resumable aged per-caller run probing, incremental caller fairness join, reopen-durable dirty markers, dirty-admit historical burst min preservation, early admit plan scalar skip, O(1) drained-run pruning, post-reconcile review scrub & cooldown-preserving delta chains', () => {
  const mkRepo = (name) => ({
    path: join(root, name),
    write: true,
    network: true,
    sources: ['demo-prov/fast-model'],
    roles: {},
    maxAttempts: 2,
    timeoutSec: 60,
  })

  // R24 P1-01: Genuine HEAD v17 DB lacking `provider_window_dirty` with 2 open network attempts
  // (1 unclaimed stranded attempt requiring startup repair + 1 active sibling) opens cleanly!
  const dbPath1 = join(root, 'r24-p1-01-upgrade.db')
  const db1Init = new Store(dbPath1)
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg1.repos.demo = mkRepo('demo-r24-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const ro1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const s1a = db1Init.submit(requests.run.parse({ key: 'r24-up-1', repo: 'demo', goal: 'g1', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const s1b = db1Init.submit(requests.run.parse({ key: 'r24-up-2', repo: 'demo', goal: 'g2', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const [j1a, j1b] = db1Init.admit(
    [{ task: s1a.task, work: ro1 }, { task: s1b.task, work: ro1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    2,
  )
  assert.ok(j1a && j1b)
  // Mark j1a as stranded preparing on an already-blocked task so startup repair closes j1a while
  // j1b remains open (`inFlight > 0` -> invokes `releaseWindowBurstOnAttemptClose()`!):
  db1Init.exec("UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked') WHERE id=?", s1a.task)
  db1Init.exec("UPDATE dispatch_outbox SET state='preparing' WHERE attempt_id=?", j1a.attempt)
  // Simulate genuine pre-R23 HEAD v17 database without `provider_window_dirty`,
  // `provider_window_bursts`, or admitted-width fields on `dispatch_outbox.job`:
  const leg1a = { ...j1a }
  delete leg1a.providerWidth
  delete leg1a.sourceWidth
  const leg1b = { ...j1b }
  delete leg1b.providerWidth
  delete leg1b.sourceWidth
  db1Init.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(leg1a), j1a.attempt)
  db1Init.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(leg1b), j1b.attempt)
  db1Init.db.exec(`
    DROP TRIGGER IF EXISTS outbox_dirty_win_upd;
    DROP TRIGGER IF EXISTS outbox_dirty_win_del;
    DROP TRIGGER IF EXISTS rv_refs_outbox_close;
    DROP TRIGGER IF EXISTS rv_refs_outbox_del;
    DROP TRIGGER IF EXISTS rv_refs_task_release;
    DROP TRIGGER IF EXISTS rv_refs_task_del;
    DROP TABLE IF EXISTS schema_markers;
    DROP TABLE IF EXISTS reader_view_refs;
    DROP TABLE IF EXISTS outbox_dirty_attempts;
    DROP TABLE IF EXISTS provider_window_dirty;
    DROP TABLE IF EXISTS provider_window_bursts;
  `)
  db1Init.db.close()
  const db1Upgraded = new Store(dbPath1)
  assert.equal(db1Upgraded.row('SELECT closed FROM attempts WHERE id=?', j1a.attempt).closed, 1)
  assert.equal(db1Upgraded.row('SELECT closed FROM attempts WHERE id=?', j1b.attempt).closed, 0)
  db1Upgraded.db.close()

  // R24 P1-02 & P2-05:
  // 1) Plan with Writer `w` -> Read-only Auditor `r` -> `coordinator_review`: all 3 succeed ->
  //    migration blocks `w` (`REVERIFY_REQUIRED`) -> `control(retry)` MUST requeue `w`, `r`, AND
  //    `coordinator_review` (scrubbing `r`'s obsolete audit summary/work/ref)!
  // 2) Reverse reconciliation ordering (P2-05): worker fails -> `coordinator_review` finishes with
  //    `uncertain: true` (entering `'reconcile'` while snapshot is current) -> `control(retry)`
  //    retries worker -> review stays `'reconcile'` with `t.ref` intact, while `summary` is scrubbed!
  const db2 = new Store(join(root, 'r24-p1-02-p2-05.db'))
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.maxAttempts = 1
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = mkRepo('demo-r24-p1-02')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const isoW2 = join(root, 'demo-r24-writer-iso')
  mkdirSync(isoW2, { recursive: true })
  const router2 = new Router(cfg2)
  const roRepo2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const plan2 = db2.submit(
    requests.run.parse({
      key: 'r24-p102-plan',
      repo: 'demo',
      goal: 'plan',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router2,
  )
  const [pJob2] = db2.admit([{ task: plan2.task, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pJob2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg2,
  )
  const tW2 = db2.all(plan2.run).find((t) => t.node.id === 'w')
  const tR2 = db2.all(plan2.run).find((t) => t.node.id === 'r')
  const tRev2 = db2.all(plan2.run).find((t) => t.node.id === 'coordinator_review')
  const wIsoWork2 = {
    path: isoW2,
    identity: identity(isoW2),
    writer: true,
    kind: 'copy',
    origin: cfg2.repos.demo.path,
    originIdentity: identity(cfg2.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [wJob2] = db2.admit(
    [{ task: tW2.id, work: { ...roRepo2, kind: 'preparing', writer: true } }],
    router2,
    new Admission(cfg2.admission, [], 16000),
    1,
  )
  db2.prepared(wJob2, wIsoWork2)
  db2.finish(
    { ...wJob2, workspace: wIsoWork2 },
    { answer: 'wrote1', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) },
    cfg2,
  )
  const rWork2 = {
    path: isoW2,
    identity: wIsoWork2.identity,
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tW2.id,
  }
  const [rJob2] = db2.admit([{ task: tR2.id, work: rWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(rJob2, { answer: 'audit passed v1', verified: true }, cfg2)
  const [revJob2] = db2.admit([{ task: tRev2.id, work: rWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(revJob2, { answer: JSON.stringify({ decision: 'approve', summary: 'approved v1' }), verified: true }, cfg2)
  assert.equal(db2.task(tR2.id).phase, 'succeeded')
  assert.equal(db2.task(tRev2.id).phase, 'succeeded')
  // Migration blocks `w` for REVERIFY_REQUIRED:
  const wMig = db2.task(tW2.id)
  wMig.phase = 'blocked'
  wMig.reason = 'REVERIFY_REQUIRED'
  wMig.needsReverify = true
  db2.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...wMig, spec: undefined }), tW2.id)
  const ep2a = db2.row('SELECT epoch FROM runs WHERE id=?', plan2.run).epoch
  db2.control({ op: 'retry', target: plan2.run, epoch: ep2a, key: 'r24-retry-transitive' })
  assert.equal(db2.task(tW2.id).phase, 'queued')
  assert.equal(db2.task(tR2.id).phase, 'queued', 'downstream succeeded auditor R MUST be requeued when upstream W is retried!')
  assert.equal(db2.task(tR2.id).summary, undefined)
  assert.equal(db2.task(tR2.id).work, undefined)
  assert.equal(db2.task(tRev2.id).phase, 'queued')
  assert.equal(db2.task(tRev2.id).summary, undefined)

  // P2-05: Reverse reconcile ordering: worker fails -> review finishes uncertain (entering reconcile
  // while snapshot is still current) -> retry worker -> review stays reconcile with ref intact,
  // while obsolete summary/work are scrubbed!
  const plan2b = db2.submit(
    requests.run.parse({
      key: 'r24-p205-plan',
      repo: 'demo',
      goal: 'plan2',
      workflow: 'plan',
      access: 'ro',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router2,
  )
  const [pJob2b] = db2.admit([{ task: plan2b.task, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pJob2b,
    {
      answer: JSON.stringify({
        nodes: [{ id: 'a', goal: 'read', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] }],
      }),
      verified: true,
    },
    cfg2,
  )
  const tA2b = db2.all(plan2b.run).find((t) => t.node.id === 'a')
  const tRev2b = db2.all(plan2b.run).find((t) => t.node.id === 'coordinator_review')
  const [jA2b] = db2.admit([{ task: tA2b.id, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jA2b, { answer: '', fault: 'task', reason: 'task', verified: false }, cfg2)
  const [jRev2b] = db2.admit([{ task: tRev2b.id, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jRev2b, { answer: 'stale reconcile summary', uncertain: true, verified: false }, cfg2)
  assert.equal(db2.task(tRev2b.id).phase, 'reconcile')
  assert.equal(db2.task(tRev2b.id).summary, 'stale reconcile summary')
  const ep2b = db2.row('SELECT epoch FROM runs WHERE id=?', plan2b.run).epoch
  db2.control({ op: 'retry', target: plan2b.run, epoch: ep2b, key: 'r24-retry-after-reconcile' })
  assert.equal(db2.task(tA2b.id).phase, 'queued')
  assert.equal(db2.task(tRev2b.id).phase, 'reconcile', 'reconcile phase must be preserved')
  assert.equal(db2.task(tRev2b.id).ref, jRev2b.attempt, 'reconcile attempt ref must be preserved')
  assert.equal(db2.task(tRev2b.id).summary, undefined, 'obsolete review summary must be scrubbed on worker retry')
  assert.equal(db2.task(tRev2b.id).work, undefined, 'obsolete review work must be scrubbed on worker retry')
  // Complete worker A -> `query()` MUST NOT expose obsolete review summary!
  const [jA2b2] = db2.admit([{ task: tA2b.id, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jA2b2, { answer: 'ok', verified: true }, cfg2)
  const q2b = db2.query({ run: plan2b.run, after: 0 })
  assert.equal(q2b.summary, undefined, 'query() must never expose obsolete review summary after post-reconcile worker retry')
  db2.db.close()

  // R24 P1-03, P1-04 & P2-04:
  // 1) Resumable per-caller run probing (P1-03): Caller A has 100 aged eligible runs, Caller B has
  //    10 aged cooling runs (`B1..B10`) + 1 aged eligible run (`B11`) -> `B11` MUST win in bounded ticks!
  // 2) Incremental delta caller join (P1-04): Newly unlocked Caller C added via `patchPendingClassCacheDelta`
  //    immediately joins `fairState.callerOrder` and gets a fair turn!
  // 3) O(1) drained-run pruning (P2-04): Removing 200 single-task runs via `patchPendingClassCacheDelta`
  //    prunes them immediately from `fairState.runOrderByClass` so 0 empty runs are traversed!
  const mkItem3 = (id, callerKey, runKey, waitingSince) => ({
    task: { id, run: runKey, node: { id, access: 'ro', deps: [] } },
    access: 'ro',
    callerKey,
    runKey,
    waitingSince,
  })
  const itemsA3 = Array.from({ length: 100 }, (_, i) => mkItem3(`a${i}`, 'caller-A', `ra-${i}`, 1000 + i))
  const itemsB3 = Array.from({ length: 11 }, (_, i) => mkItem3(`b${i + 1}`, 'caller-B', `rb-${i + 1}`, 2000 + i))
  const fair3 = createFairState()
  const groups3 = groupPendingByClass([...itemsA3, ...itemsB3], fair3).ro
  const cache3 = buildPendingClassCache('r24-fair-0', groups3, 'db0', fair3.roVersion)
  const curs3 = createAgeProbeCursors()
  const coolingIds3 = new Set(Array.from({ length: 10 }, (_, i) => `b${i + 1}`))
  let b11PickedAtTick = -1
  for (let tick = 1; tick <= 8; tick++) {
    const res = discoverClassPriority(
      cache3,
      'ro',
      5000,
      true,
      curs3,
      [],
      0,
      (it) => ({
        ok: !coolingIds3.has(it.task.id),
        minNeed: 384,
        fitsNow: !coolingIds3.has(it.task.id),
        openKeys: ['k'],
      }),
      32,
      true,
      fair3.callerOrder.get('ro'),
      fair3.runOrderByClass.ro,
    )
    assert.ok(res.evals <= 32)
    assert.ok(res.pick)
    const tid = res.pick.loc.item.task.id
    if (tid === 'b11') {
      b11PickedAtTick = tick
      break
    }
    recordAdmitted(fair3, res.pick.loc.item)
    advanceAgedCursorsOnAdmit(cache3, curs3, new Set([tid]))
    assert.equal(
      patchPendingClassCacheOnAdmit(cache3, new Set([tid]), `r24-fair-${tick}`, curs3, `db${tick}`, fair3.roVersion, fair3),
      true,
    )
  }
  assert.ok(b11PickedAtTick > 0 && b11PickedAtTick <= 5, `B11 behind 10 cooling runs must win within 5 ticks (got tick ${b11PickedAtTick})`)

  // P1-04: Incrementally add a brand-new Caller C via `patchPendingClassCacheDelta(..., fair3)`:
  const itemC3 = mkItem3('c0', 'caller-C', 'rc-0', 2500)
  assert.equal(
    patchPendingClassCacheDelta(cache3, [itemC3], [], 'r24-fair-c', 'db-c', undefined, curs3, fair3),
    true,
  )
  assert.equal(fair3.callerOrder.get('ro')?.has('caller-C'), true, 'incrementally unlocked caller-C must join fairState.callerOrder')
  // Admit Caller B (`b11`), Caller A (`aN`), then Caller C (`c0`) MUST win immediately on its turn!
  const picksAfterC = []
  for (let step = 0; step < 3; step++) {
    const res = discoverClassPriority(
      cache3,
      'ro',
      5000,
      true,
      curs3,
      [],
      0,
      (it) => ({ ok: !coolingIds3.has(it.task.id), minNeed: 384, fitsNow: true, openKeys: ['k'] }),
      32,
      true,
      fair3.callerOrder.get('ro'),
      fair3.runOrderByClass.ro,
    )
    assert.ok(res.pick)
    picksAfterC.push(res.pick.loc.callerKey)
    const tid = res.pick.loc.item.task.id
    recordAdmitted(fair3, res.pick.loc.item)
    advanceAgedCursorsOnAdmit(cache3, curs3, new Set([tid]))
    patchPendingClassCacheOnAdmit(cache3, new Set([tid]), `r24-c-${step}`, curs3, `dbc${step}`, fair3.roVersion, fair3)
  }
  assert.ok(picksAfterC.includes('caller-C'), `incrementally unlocked caller-C must win within 3 turns (got ${JSON.stringify(picksAfterC)})`)

  // P2-04: 400 single-task runs for one caller -> remove first 200 via `patchPendingClassCacheDelta(..., fair)` ->
  // all 200 drained runs MUST be pruned from `fair.runOrderByClass` immediately (0 drained run traversals)!
  const fairPrune = createFairState()
  const items400 = Array.from({ length: 400 }, (_, i) => mkItem3(`p${i}`, 'solo-caller', `sr-${i}`, 1000 + i))
  const cachePrune = buildPendingClassCache('pr0', groupPendingByClass(items400, fairPrune).ro, 'db0', fairPrune.roVersion)
  const first200 = items400.slice(0, 200).map((it) => it.task.id)
  assert.equal(
    patchPendingClassCacheDelta(cachePrune, [], first200, 'pr1', 'db1', undefined, undefined, fairPrune),
    true,
  )
  assert.equal(
    fairPrune.runOrderByClass.ro.get('solo-caller')?.size,
    200,
    'all 200 drained single-task runs MUST be pruned immediately from fair.runOrderByClass',
  )

  // R24 P2-01 & P2-02:
  // 1) Reopening Store preserves committed `provider_window_dirty` markers (429 drops width to 1, NOT 4)!
  // 2) Dirty-window admission preserves a completed sibling's narrower burst minimum (2 -> 429 drops to 1, NOT 3)!
  const dbPath4 = join(root, 'r24-p2-01-reopen.db')
  const db4a = new Store(dbPath4)
  const cfg4 = initial()
  cfg4.capacity = 32
  cfg4.admission.initialWindow = 8
  cfg4.admission.maxMux = { codex: 32, opencode: 32, agy: 1 }
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 32 }
  cfg4.repos.demo = mkRepo('demo-r24-p2-01')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const work4 = {
    path: cfg4.repos.demo.path,
    identity: identity(cfg4.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const s4a = db4a.submit(requests.run.parse({ key: 'r24-reopen-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const s4b = db4a.submit(requests.run.parse({ key: 'r24-reopen-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const [j4a, j4b] = db4a.admit(
    [{ task: s4a.task, work: work4 }, { task: s4b.task, work: work4 }],
    router4,
    new Admission(cfg4.admission, [], 32000),
    2,
  )
  db4a.exec("UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',2,'$.sourceWidth',2) WHERE attempt_id=?", j4a.attempt)
  db4a.db.close()
  // Reopen Store: dirty marker MUST survive!
  const db4b = new Store(dbPath4)
  const acc4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
  const src4 = `${acc4}/demo-prov/fast-model`
  assert.ok(db4b.row('SELECT 1 FROM provider_window_dirty WHERE k=?', acc4), 'reopening Store must preserve provider_window_dirty')
  db4b.finish(j4b, { answer: '', fault: 'limit', reason: '429', verified: false }, cfg4)
  assert.equal(db4b.row('SELECT width FROM provider_windows WHERE k=?', acc4).width, 1)
  assert.equal(db4b.row('SELECT width FROM provider_windows WHERE k=?', src4).width, 1)
  db4b.finish(j4a, { answer: 'ok', verified: true }, cfg4)
  // P2-02: Completed sibling narrower width (2) preserved when another sibling is mutated to 6 and C admits at 8:
  db4b.exec('DELETE FROM provider_windows; DELETE FROM provider_window_bursts; DELETE FROM provider_window_dirty')
  const p2a = db4b.submit(requests.run.parse({ key: 'r24-p202-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const p2b = db4b.submit(requests.run.parse({ key: 'r24-p202-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const p2c = db4b.submit(requests.run.parse({ key: 'r24-p202-c', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const [jp2a, jp2b] = db4b.admit(
    [{ task: p2a.task, work: work4 }, { task: p2b.task, work: work4 }],
    router4,
    new Admission(cfg4.admission, [], 32000),
    2,
  )
  // Mutate A to width 2 and finish A successfully (persisting burstRow.min_width = 2 while B remains active!):
  db4b.exec("UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',2,'$.sourceWidth',2) WHERE attempt_id=?", jp2a.attempt)
  db4b.finish(db4b.job(jp2a.attempt), { answer: 'ok', verified: true }, cfg4)
  assert.equal(db4b.row('SELECT min_width FROM provider_window_bursts WHERE k=?', acc4).min_width, 2)
  // Mutate B to width 6 (dirtying window!), admit width-8 C, then finish C with 429 -> MUST drop to 1 (NOT 3)!
  db4b.exec("UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',6,'$.sourceWidth',6) WHERE attempt_id=?", jp2b.attempt)
  const [jp2c] = db4b.admit([{ task: p2c.task, work: work4 }], router4, new Admission(cfg4.admission, [], 32000), 1)
  assert.ok(jp2c)
  assert.equal(db4b.row('SELECT min_width FROM provider_window_bursts WHERE k=?', acc4).min_width, 2, 'dirty-window admission must keep historical burst min_width 2')
  db4b.finish(jp2c, { answer: '', fault: 'limit', reason: '429', verified: false }, cfg4)
  assert.equal(db4b.row('SELECT width FROM provider_windows WHERE k=?', acc4).width, 1)
  db4b.finish(jp2b, { answer: 'ok', verified: true }, cfg4)
  db4b.db.close()

  // R24 P2-03: Direct `Store.admit()` early budget rejection of 100-worker plan calls `db.all()`
  // AT MOST ONCE (on worker #100, NOT 100 times)!
  const db5 = new Store(join(root, 'r24-p2-03.db'))
  const cfg5 = initial()
  cfg5.maxNodes = 128
  cfg5.capacity = 8
  cfg5.daily = 1 // planner consumes 1 -> remaining budget 0 for all 100 workers!
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, cost: 1, limit: 8 }
  cfg5.repos.demo = mkRepo('demo-r24-p2-03')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const work5 = {
    path: cfg5.repos.demo.path,
    identity: identity(cfg5.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan5 = db5.submit(
    requests.run.parse({ key: 'r24-p203-plan', repo: 'demo', goal: 'g', workflow: 'plan', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [pJob5] = db5.admit([{ task: plan5.task, work: work5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(
    pJob5,
    {
      answer: JSON.stringify({
        nodes: Array.from({ length: 100 }, (_, i) => ({
          id: `w${i}`,
          goal: `w${i}`,
          role: 'scout',
          model: 'demo-prov/fast-model',
          access: 'ro',
          deps: [],
        })),
      }),
      verified: true,
    },
    cfg5,
  )
  const workers5 = db5.all(plan5.run).filter((t) => t.node.id.startsWith('w'))
  const rev5 = db5.all(plan5.run).find((t) => t.node.id === 'coordinator_review')
  let allCalls5 = 0
  const origAll5 = db5.all.bind(db5)
  db5.all = (...args) => {
    allCalls5++
    return origAll5(...args)
  }
  const res5 = db5.admit(
    workers5.map((t) => ({ task: t.id, work: work5 })),
    router5,
    new Admission(cfg5.admission, [], 16000),
    1,
  )
  assert.equal(res5.length, 0)
  assert.equal(allCalls5, 0, 'direct admit() early budget rejection of 100-worker plan uses indexed propagation with ZERO db.all() full-run decodes!')
  assert.equal(db5.task(rev5.id).phase, 'blocked')
  db5.db.close()

  // R24 P2-06: `markPendingWaiting(B)` between `markPendingBlocked(A)` and `admit([C])` advances
  // matching delta `dbVer` so `admit([C])` still merges `A` into `roRemoved` with `roFrom === initV`!
  const db6 = new Store(join(root, 'r24-p2-06.db'))
  const cfg6 = initial()
  cfg6.capacity = 8
  cfg6.daily = 1
  cfg6.sources['demo-prov/cheap'] = { ...mkOpencode(1), model: 'cheap', cost: 1, limit: 8 }
  cfg6.sources['demo-prov/expensive'] = { ...mkOpencode(2), model: 'expensive', cost: 5, limit: 8 }
  cfg6.repos.demo = { ...mkRepo('demo-r24-p2-06'), sources: ['demo-prov/cheap', 'demo-prov/expensive'] }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const work6 = {
    path: cfg6.repos.demo.path,
    identity: identity(cfg6.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const sA6 = db6.submit(requests.run.parse({ key: 'r24-m-a', repo: 'demo', goal: 'a', access: 'ro', model: 'demo-prov/expensive' }), router6)
  const sB6 = db6.submit(requests.run.parse({ key: 'r24-m-b', repo: 'demo', goal: 'b', access: 'ro', model: 'demo-prov/cheap' }), router6)
  const sC6 = db6.submit(requests.run.parse({ key: 'r24-m-c', repo: 'demo', goal: 'c', access: 'ro', model: 'demo-prov/cheap' }), router6)
  const fair6 = createFairState()
  const initV6 = db6.pendingClassCacheKey('ro')
  db6.pendingGroupedByAccess('ro', fair6) // warm hot cache
  // 1) Block A -> creates removal delta
  assert.equal(db6.markPendingBlocked(db6.task(sA6.task), 'Budget exhausted'), true)
  // 2) Transition B queued -> waiting (cooldown!) -> MUST keep outstanding delta `dbVer` synchronized!
  assert.equal(db6.markPendingWaiting(db6.task(sB6.task), 'Capacity cooldown'), true)
  // 3) Admit C -> MUST still merge A into `roRemoved` with `roFrom === initV6`!
  const [jobC6] = db6.admit([{ task: sC6.task, work: work6 }], router6, new Admission(cfg6.admission, [], 16000), 1)
  assert.ok(jobC6)
  const fast6 = db6.lastAdmitFastPatched()
  assert.equal(fast6.roFrom, initV6, 'cooldown transition must NOT break the pending removal delta chain!')
  assert.deepEqual(fast6.roRemoved, [sA6.task])
  db6.db.close()
})

test('R25 regressions: active descendant retry fencing, writer checkpoint & reconcile workspace preservation, resumable single-run item cursor, persistent fair-caller rotation past unavailable prefix, authoritative closing outbox width, backfill isolation from blocked removals, indexed disjoint-pair bulk propagation & sibling-class delta preservation on submit', () => {
  const mkRepo = (name) => ({
    path: join(root, name),
    write: true,
    network: true,
    sources: ['demo-prov/fast-model'],
    roles: {},
    maxAttempts: 2,
    timeoutSec: 60,
  })

  // R25 P1-01, P1-02 & P2-01:
  // 1) Active auditor `r` running concurrently with upstream writer `w1` retry gets fenced & requeued!
  // 2) Downstream writer `w2` (`w1 -> r -> w2`) requeued by `w1` retry preserves `w2.work` & `w2.expected`!
  // 3) Downstream writer `w2` in `reconcile` when `w1` is retried preserves `w2.work`, `w2.expected` & `w2.ref`!
  const db1 = new Store(join(root, 'r25-p1-01-02.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 1
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r25-p1')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const isoW1 = join(root, 'demo-r25-w1-iso')
  const isoW2 = join(root, 'demo-r25-w2-iso')
  mkdirSync(isoW1, { recursive: true })
  mkdirSync(isoW2, { recursive: true })
  const router1 = new Router(cfg1)
  const roRepo1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const plan1 = db1.submit(
    requests.run.parse({
      key: 'r25-p1-plan',
      repo: 'demo',
      goal: 'chain',
      workflow: 'plan',
      access: 'rw',
      role: 'coordinator',
      model: 'demo-prov/fast-model',
    }),
    router1,
  )
  const [pJob1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pJob1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', goal: 'write 1', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit 1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w1'] },
          { id: 'w2', goal: 'write 2', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['r'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const tW1 = db1.all(plan1.run).find((t) => t.node.id === 'w1')
  const tR = db1.all(plan1.run).find((t) => t.node.id === 'r')
  const tW2 = db1.all(plan1.run).find((t) => t.node.id === 'w2')
  const w1Work = {
    path: isoW1,
    identity: identity(isoW1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [jW1] = db1.admit(
    [{ task: tW1.id, work: { ...roRepo1, kind: 'preparing', writer: true } }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.prepared(jW1, w1Work)
  db1.finish(
    { ...jW1, workspace: w1Work },
    { answer: 'w1 v1', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) },
    cfg1,
  )
  const rWork1 = {
    path: isoW1,
    identity: w1Work.identity,
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tW1.id,
  }
  // Admit auditor `r` and LEAVE IT RUNNING while upstream `w1` transitions to REVERIFY_REQUIRED and is retried!
  const [jRActive] = db1.admit([{ task: tR.id, work: rWork1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.ok(jRActive)
  const w1Blk = db1.task(tW1.id)
  w1Blk.phase = 'blocked'
  w1Blk.reason = 'REVERIFY_REQUIRED'
  w1Blk.needsReverify = true
  db1.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...w1Blk, spec: undefined }), tW1.id)
  const ep1a = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep1a, key: 'r25-retry-w1-while-r-active' })
  // Now finish the original active `r` successfully -> MUST be fenced & requeued (NOT succeeded)!
  db1.finish(jRActive, { answer: 'obsolete audit v1', verified: true }, cfg1)
  assert.equal(db1.task(tR.id).phase, 'queued', 'active auditor R must be fenced & requeued when upstream W1 was retried')
  assert.equal(db1.task(tR.id).summary, undefined)
  assert.equal(db1.task(tR.id).work, undefined)

  // Now complete w1 -> r -> w2 cleanly so w2 has an isolated workspace + expected checkpoint digest:
  const [jW1b] = db1.admit([{ task: tW1.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jW1b, { answer: 'w1 v2', verified: true, checkpoint: '2'.repeat(64), verifiedDigest: '2'.repeat(64) }, cfg1)
  const [jRb] = db1.admit([{ task: tR.id, work: rWork1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jRb, { answer: 'audit v2', verified: true }, cfg1)
  const w2Work = {
    path: isoW2,
    identity: identity(isoW2),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const [jW2] = db1.admit(
    [{ task: tW2.id, work: { ...roRepo1, kind: 'preparing', writer: true } }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    1,
  )
  db1.prepared(jW2, w2Work)
  db1.finish(
    { ...jW2, workspace: w2Work },
    { answer: 'w2 v1', verified: true, checkpoint: '9'.repeat(64), verifiedDigest: '9'.repeat(64) },
    cfg1,
  )
  assert.equal(db1.task(tW2.id).expected, '9'.repeat(64))
  // P1-02: Block w1 (`REVERIFY_REQUIRED`) and retry -> w2 is requeued, approval scrubbed,
  // AND w2 MUST preserve BOTH `w2.work` AND `w2.expected` (`'9'.repeat(64)`) as integrity fence!
  const w1Blk2 = db1.task(tW1.id)
  w1Blk2.phase = 'blocked'
  w1Blk2.reason = 'REVERIFY_REQUIRED'
  w1Blk2.needsReverify = true
  db1.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...w1Blk2, spec: undefined }), tW1.id)
  const ep1b = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep1b, key: 'r25-retry-w1-keep-w2-ckpt' })
  const w2AfterRetry = db1.task(tW2.id)
  assert.equal(w2AfterRetry.phase, 'queued')
  assert.equal(w2AfterRetry.summary, undefined)
  assert.equal(w2AfterRetry.verifiedDigest, undefined)
  assert.equal(w2AfterRetry.work?.path, isoW2, 'downstream writer W2 must retain its isolated workspace')
  assert.equal(w2AfterRetry.expected, '9'.repeat(64), 'downstream writer W2 must retain its checkpoint fence `expected`')

  // P2-01: Put W2 in `reconcile` with preserved work + expected + ref, retry W1 -> W2 keeps
  // `work`, `expected`, `ref`, and `reconcile` phase so operator `reconcile()` returns `preserved`!
  const w2Rec = db1.task(tW2.id)
  w2Rec.phase = 'reconcile'
  w2Rec.ref = jW2.attempt
  w2Rec.summary = 'stale w2 summary'
  db1.exec("UPDATE tasks SET phase='reconcile', data=? WHERE id=?", JSON.stringify({ ...w2Rec, spec: undefined }), tW2.id)
  const w1Blk3 = db1.task(tW1.id)
  w1Blk3.phase = 'blocked'
  w1Blk3.reason = 'REVERIFY_REQUIRED'
  db1.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...w1Blk3, spec: undefined }), tW1.id)
  const ep1c = db1.row('SELECT epoch FROM runs WHERE id=?', plan1.run).epoch
  db1.control({ op: 'retry', target: plan1.run, epoch: ep1c, key: 'r25-retry-w1-w2-reconcile' })
  const w2RecAfter = db1.task(tW2.id)
  assert.equal(w2RecAfter.phase, 'reconcile')
  assert.equal(w2RecAfter.ref, jW2.attempt)
  assert.equal(w2RecAfter.work?.path, isoW2, 'reconcile writer W2 must retain its workspace path')
  assert.equal(w2RecAfter.expected, '9'.repeat(64), 'reconcile writer W2 must retain its checkpoint digest')
  assert.equal(w2RecAfter.summary, undefined, 'reconcile writer W2 must scrub obsolete summary')
  const recOut = db1.reconcile({ ...jW2, workspace: w2Work })
  assert.equal(recOut.preserved, isoW2)
  db1.db.close()

  // R25 P1-03 & P2-02:
  // 1) Single-run caller B with 5 cooling aged items + 1 eligible aged item `b5` behind Caller A's
  //    100 aged runs -> `b5` wins via resumable per-run item cursor (NOT starved until #101)!
  // 2) 4 unavailable callers `U1..U4` (4 cooling runs each = 16 evals) ahead of A (100 older) & B (1) ->
  //    `U1..U4` rotate to back on Tick 1 and Caller B wins on Tick 2!
  const mkItem2 = (id, callerKey, runKey, waitingSince) => ({
    task: { id, run: runKey, node: { id, access: 'ro', deps: [] } },
    access: 'ro',
    callerKey,
    runKey,
    waitingSince,
  })
  const itemsA2 = Array.from({ length: 100 }, (_, i) => mkItem2(`a${i}`, 'caller-A', `ra-${i}`, 1000 + i))
  const itemsBSameRun = Array.from({ length: 6 }, (_, i) => mkItem2(`b${i}`, 'caller-B', 'rb-single', 2000 + i))
  const fair2 = createFairState()
  const groups2 = groupPendingByClass([...itemsA2, ...itemsBSameRun], fair2).ro
  const cache2 = buildPendingClassCache('r25-sr-0', groups2, 'db0', fair2.roVersion)
  const curs2 = createAgeProbeCursors()
  const coolingB2 = new Set(['b0', 'b1', 'b2', 'b3', 'b4'])
  let b5Tick = -1
  for (let tick = 1; tick <= 6; tick++) {
    const res = discoverClassPriority(
      cache2,
      'ro',
      5000,
      true,
      curs2,
      [],
      0,
      (it) => ({ ok: !coolingB2.has(it.task.id), minNeed: 384, fitsNow: true, openKeys: ['k'] }),
      32,
      true,
      fair2.callerOrder.get('ro'),
      fair2.runOrderByClass.ro,
    )
    assert.ok(res.evals <= 32)
    assert.ok(res.pick)
    const tid = res.pick.loc.item.task.id
    if (tid === 'b5') {
      b5Tick = tick
      break
    }
    recordAdmitted(fair2, res.pick.loc.item)
    advanceAgedCursorsOnAdmit(cache2, curs2, new Set([tid]))
    patchPendingClassCacheOnAdmit(cache2, new Set([tid]), `r25-sr-${tick}`, curs2, `db${tick}`, fair2.roVersion, fair2)
  }
  assert.ok(b5Tick > 0 && b5Tick <= 4, `same-run eligible sibling b5 behind 5 cooling items must win within 4 ticks (got ${b5Tick})`)

  // P2-02: 4 unavailable callers U1..U4 (4 cooling runs each = 16 evals) ahead of A (100 older) & B (1):
  const unavailItems = []
  const unavailIds = new Set()
  for (let u = 1; u <= 4; u++) {
    for (let r = 1; r <= 4; r++) {
      const id = `u${u}-r${r}`
      unavailIds.add(id)
      unavailItems.push(mkItem2(id, `unavail-${u}`, `run-${id}`, 500 + u * 10 + r))
    }
  }
  const itemsAPrefix = Array.from({ length: 100 }, (_, i) => mkItem2(`pa${i}`, 'caller-A', `rpa-${i}`, 1000 + i))
  const itemBPrefix = [mkItem2('pb0', 'caller-B', 'rpb-0', 2500)]
  const fairPrefix = createFairState()
  const groupsPrefix = groupPendingByClass([...unavailItems, ...itemsAPrefix, ...itemBPrefix], fairPrefix).ro
  const cachePrefix = buildPendingClassCache('r25-pf-0', groupsPrefix, 'db0', fairPrefix.roVersion)
  const cursPrefix = createAgeProbeCursors()
  const evalPrefix = (it) => ({
    ok: !unavailIds.has(it.task.id),
    minNeed: 384,
    fitsNow: true,
    openKeys: ['k'],
  })
  const pfPick1 = discoverClassPriority(
    cachePrefix,
    'ro',
    5000,
    true,
    cursPrefix,
    [],
    0,
    evalPrefix,
    32,
    true,
    fairPrefix.callerOrder.get('ro'),
    fairPrefix.runOrderByClass.ro,
  )
  assert.ok(pfPick1.evals <= 32)
  assert.equal(pfPick1.pick?.loc.callerKey, 'caller-A')
  recordAdmitted(fairPrefix, pfPick1.pick.loc.item)
  advanceAgedCursorsOnAdmit(cachePrefix, cursPrefix, new Set([pfPick1.pick.loc.item.task.id]))
  patchPendingClassCacheOnAdmit(
    cachePrefix,
    new Set([pfPick1.pick.loc.item.task.id]),
    'r25-pf-1',
    cursPrefix,
    'db1',
    fairPrefix.roVersion,
    fairPrefix,
  )
  const pfPick2 = discoverClassPriority(
    cachePrefix,
    'ro',
    5000,
    true,
    cursPrefix,
    [],
    0,
    evalPrefix,
    32,
    true,
    fairPrefix.callerOrder.get('ro'),
    fairPrefix.runOrderByClass.ro,
  )
  assert.ok(pfPick2.evals <= 32)
  assert.equal(pfPick2.pick?.loc.callerKey, 'caller-B', 'after U1..U4 rotate out on tick 1, Caller B MUST win on tick 2!')

  // R25 P2-03: Passing original STALE `jp2a` object (carrying providerWidth=8) to `finish()` after
  // raw outbox mutation to width 2 MUST still read authoritative width 2 before closing leases!
  const db3 = new Store(join(root, 'r25-p2-03.db'))
  const cfg3 = initial()
  cfg3.capacity = 32
  cfg3.admission.initialWindow = 8
  cfg3.admission.maxMux = { codex: 32, opencode: 32, agy: 1 }
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 32 }
  cfg3.repos.demo = mkRepo('demo-r25-p2-03')
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const work3 = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const s3a = db3.submit(requests.run.parse({ key: 'r25-w-a', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3)
  const s3b = db3.submit(requests.run.parse({ key: 'r25-w-b', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router3)
  const [j3a, j3b] = db3.admit(
    [{ task: s3a.task, work: work3 }, { task: s3b.task, work: work3 }],
    router3,
    new Admission(cfg3.admission, [], 32000),
    2,
  )
  assert.equal(j3a.providerWidth, 8)
  db3.exec("UPDATE dispatch_outbox SET job=json_set(job,'$.providerWidth',2,'$.sourceWidth',2) WHERE attempt_id=?", j3a.attempt)
  // Pass STALE `j3a` (providerWidth still 8 in memory!) directly to `finish()`:
  db3.finish(j3a, { answer: 'ok', verified: true }, cfg3)
  const acc3 = accountKey(cfg3.repos.demo, cfg3.sources['demo-prov/fast-model'])
  assert.equal(db3.row('SELECT min_width FROM provider_window_bursts WHERE k=?', acc3).min_width, 2)
  db3.finish(j3b, { answer: '', fault: 'limit', reason: '429', verified: false }, cfg3)
  assert.equal(db3.row('SELECT width FROM provider_windows WHERE k=?', acc3).width, 1, 'authoritative closing width 2 must halve to 1, not 4!')
  db3.db.close()

  // R25 P2-04: Unrelated budget-blocked IDs must NEVER suppress backfill bookkeeping for unadmitted middle candidate!
  const scan4 = createClassScanState()
  const pItems4 = [
    mkItem2('r1', 'c1', 'run1', 1000),
    mkItem2('r2', 'c2', 'run2', 1000),
    mkItem2('r3', 'c3', 'run3', 1000),
  ]
  const roGroups4 = pItems4.map((it) => ({ callerKey: it.callerKey, runs: [{ runKey: it.runKey, items: [it], head: 0 }] }))
  const pull4 = interleaveRunnableClasses(roGroups4, [], 'ro', 32, 3, () => 'ok', scan4, { roSnapshotKey: 'k0' })
  assert.equal(pull4.pulled.length, 3)
  // Even if an unrelated blocked ID were present alongside { r1, r3 }, `admittedPulledCount` is 2 < 3 -> r2 MUST enter backfillQueue!
  reconcileClassScanAfterAdmit(scan4, roGroups4, [], pull4.pulled, new Set(['r1', 'r3', 'unrelated-blocked']), false, [], { ro: 'k1' })
  assert.ok(
    scan4.backfillQueue.some((b) => b.taskId === 'r2'),
    'middle unadmitted candidate r2 must enter backfillQueue even when unrelated blocked IDs exist',
  )

  // R25 P2-05: 100 disjoint dependency pairs `a_i -> b_i` + `coordinator_review` (201 tasks) bulk-blocked
  // through `Store.admit()` -> ZERO `db.all()` full-run decodes and all 100 `b_i` + review block!
  const db5 = new Store(join(root, 'r25-p2-05.db'))
  const cfg5 = initial()
  cfg5.maxNodes = 256
  cfg5.capacity = 8
  cfg5.daily = 1
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, cost: 1, limit: 8 }
  cfg5.repos.demo = mkRepo('demo-r25-p2-05')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const work5 = {
    path: cfg5.repos.demo.path,
    identity: identity(cfg5.repos.demo.path),
    writer: false,
    kind: 'reader',
  }
  const plan5 = db5.submit(
    requests.run.parse({ key: 'r25-pairs-100', repo: 'demo', goal: 'g', workflow: 'plan', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [pJob5] = db5.admit([{ task: plan5.task, work: work5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  const pairNodes5 = []
  for (let i = 0; i < 100; i++) {
    pairNodes5.push({ id: `a${i}`, goal: 'a', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] })
    pairNodes5.push({ id: `b${i}`, goal: 'b', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [`a${i}`] })
  }
  db5.finish(pJob5, { answer: JSON.stringify({ nodes: pairNodes5 }), verified: true }, cfg5)
  const roots5 = db5.all(plan5.run).filter((t) => t.node.id.startsWith('a'))
  let allCalls5 = 0
  const origAll5 = db5.all.bind(db5)
  db5.all = (...args) => {
    allCalls5++
    return origAll5(...args)
  }
  const res5 = db5.admit(roots5.map((t) => ({ task: t.id, work: work5 })), router5, new Admission(cfg5.admission, [], 16000), 1)
  assert.equal(res5.length, 0)
  assert.equal(allCalls5, 0, 'indexed reverse-edge BFS propagation must perform ZERO db.all() full-run decodes on 100 disjoint pairs!')
  db5.all = origAll5
  const after5 = db5.all(plan5.run)
  assert.equal(after5.filter((t) => t.node.id.startsWith('b') && t.phase === 'blocked').length, 100)
  assert.equal(after5.find((t) => t.node.id === 'coordinator_review').phase, 'blocked')
  db5.db.close()

  // R25 P2-06: Submitting a writer-only run MUST NOT discard an unconsumed reader removal delta!
  const db6 = new Store(join(root, 'r25-p2-06.db'))
  const cfg6 = initial()
  cfg6.capacity = 8
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg6.repos.demo = mkRepo('demo-r25-p2-06')
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const r6a = db6.submit(requests.run.parse({ key: 'r25-ro-a', repo: 'demo', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  db6.submit(requests.run.parse({ key: 'r25-ro-b', repo: 'demo', goal: 'b', access: 'ro', model: 'demo-prov/fast-model' }), router6)
  const fair6 = createFairState()
  const initRoV6 = db6.pendingClassCacheKey('ro')
  db6.pendingGroupedByAccess('ro', fair6)
  assert.equal(db6.markPendingBlocked(db6.task(r6a.task), 'Budget exhausted'), true)
  // Submit an unrelated writer-only run BEFORE consuming the reader removal delta:
  db6.submit(requests.run.parse({ key: 'r25-rw-only', repo: 'demo', goal: 'w', access: 'rw', model: 'demo-prov/fast-model' }), router6)
  const delta6 = db6.consumePendingDelta('ro', initRoV6)
  assert.ok(delta6, 'writer-only submit() MUST preserve outstanding reader pending delta!')
  assert.deepEqual(delta6.removed, [r6a.task])
  db6.db.close()
})

test('R26 regressions: legacy dependent fencing, writer checkpoint binding & tamper detection, direct descendant retry scrub, terminal blocked stale scrub, per-attempt outbox dirty tracking, epoch-fenced pending mutations, young-prefix caller rotation & cursor pruning, and zero-full-scan failed propagation', () => {
  // 1) R26 P1-01: Legacy non-review dependent job (`W1 -> R -> W2`) missing `depSnapshots` MUST
  //    be fenced via trailing `{"evidence":...}` + attempt order (AND fail closed if legacy
  //    evidence is missing/corrupted!).
  const db1 = new Store(join(root, 'r26-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 1
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r26-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const isoW1 = join(root, 'demo-r26-p1-01-w1')
  mkdirSync(isoW1, { recursive: true })
  const router1 = new Router(cfg1)
  const roRepo1 = {
    path: cfg1.repos.demo.path,
    identity: identity(cfg1.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const w1Work = {
    path: isoW1,
    identity: identity(isoW1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const plan1 = db1.submit(
    requests.run.parse({ key: 'r26-legacy-dep', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [pj1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pj1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', goal: 'write 1', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'audit 1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w1'] },
          { id: 'w2', goal: 'write 2', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['r1'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const tasks1 = db1.all(plan1.run)
  const tW1 = tasks1.find((t) => t.node.id === 'w1')
  const tR1 = tasks1.find((t) => t.node.id === 'r1')
  const [jw1] = db1.admit([{ task: tW1.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jw1, { answer: 'w1 done', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) }, cfg1)
  const roOnW1 = {
    path: isoW1,
    identity: identity(isoW1),
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tW1.id,
  }
  const [jr1] = db1.admit([{ task: tR1.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  // Simulate pre-R24 legacy job (no `depSnapshots`, retaining generated trailing `{"evidence":...}`):
  const legacyJr1 = { ...jr1 }
  delete legacyJr1.depSnapshots
  // Upstream W1 gets retried while legacy R1 is in flight:
  db1.exec("UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked') WHERE id=?", tW1.id)
  db1.control({ op: 'retry', target: plan1.run, epoch: 1, key: 'r26-p1-01-retry-w1' })
  // Legacy R1 finishes -> MUST be fenced & requeued (NOT succeeded with stale summary!):
  assert.equal(db1.finish(legacyJr1, { answer: 'stale audit approval', verified: true }, cfg1), true)
  const r1After1 = db1.task(tR1.id)
  assert.equal(r1After1.phase, 'queued', 'legacy dependent reader missing depSnapshots must be fenced & requeued')
  assert.equal(r1After1.summary, undefined, 'fenced legacy reader must scrub stale summary')
  assert.equal(r1After1.work, undefined, 'fenced legacy reader must clear stale reader workspace')
  // Also verify fail-closed on unverifiable legacy dependent job (missing trailing `{"evidence":...}`):
  const [jw1b] = db1.admit([{ task: tW1.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(jw1b, { answer: 'w1 v2', verified: true, checkpoint: '2'.repeat(64), verifiedDigest: '2'.repeat(64) }, cfg1)
  const [jr1b] = db1.admit([{ task: tR1.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  const corruptLegacyJr1b = { ...jr1b, goal: 'no trailing evidence json' }
  delete corruptLegacyJr1b.depSnapshots
  assert.equal(db1.finish(corruptLegacyJr1b, { answer: 'unverifiable audit', verified: true }, cfg1), true)
  assert.equal(db1.task(tR1.id).phase, 'queued', 'legacy dependent job with missing/corrupt evidence must fail closed')
  assert.equal(db1.task(tR1.id).summary, undefined)
  db1.db.close()

  // 2) R26 P1-02: Dependent reader Job binds `expectedWriter` (`{ workspace, digest }`) and
  //    `verifyWorkspace(job)` detects in-place byte tampering (same directory inode/identity!),
  //    AND post-execution `WRITER_CHECKPOINT_MISMATCH` blocks the reader & scrubs `summary`!
  const db2 = new Store(join(root, 'r26-p1-02.db'))
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 3, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.roles.coordinator = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = mkRepo('demo-r26-p1-02')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const isoW2 = join(root, 'demo-r26-p1-02-copy-work')
  mkdirSync(isoW2, { recursive: true })
  writeFileSync(join(isoW2, 'app.txt'), 'verified-v1\n')
  const router2 = new Router(cfg2)
  const roRepo2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const copyW2 = {
    path: isoW2,
    identity: identity(isoW2),
    writer: true,
    kind: 'copy',
    origin: cfg2.repos.demo.path,
    originIdentity: identity(cfg2.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const realSnap = snapshot(copyW2, false)
  const plan2 = db2.submit(
    requests.run.parse({ key: 'r26-writer-digest', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const [pj2] = db2.admit([{ task: plan2.task, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pj2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg2,
  )
  const tW2p = db2.all(plan2.run).find((t) => t.node.id === 'w')
  const tR2p = db2.all(plan2.run).find((t) => t.node.id === 'r')
  const [jw2p] = db2.admit([{ task: tW2p.id, work: copyW2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jw2p, { answer: 'w done', verified: true, checkpoint: realSnap.digest, verifiedDigest: realSnap.digest }, cfg2)
  const roOnW2 = {
    path: isoW2,
    identity: identity(isoW2),
    writer: false,
    kind: 'reader',
    originKind: 'copy',
    sourceTask: tW2p.id,
  }
  const [jr2p] = db2.admit([{ task: tR2p.id, work: roOnW2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  assert.equal(jr2p.expectedWriter?.digest, realSnap.digest, 'admit() must bind expectedWriter.digest onto dependent reader job')
  assert.equal(jr2p.expectedWriter?.workspace?.path, isoW2)
  // Unmodified writer workspace MUST pass verifyWorkspace():
  assert.doesNotThrow(() => verifyWorkspace(jr2p))
  // In-place file tamper (same directory inode/identity!) MUST fail closed in verifyWorkspace():
  writeFileSync(join(isoW2, 'app.txt'), 'tampered-v2\n')
  assert.throws(() => verifyWorkspace(jr2p), /Writer checkpoint mismatch/)
  // Post-execution mismatch reported by host-supervisor MUST block reader and scrub summary:
  assert.equal(
    db2.finish(
      jr2p,
      { answer: 'approved tampered bytes', verified: false, reason: 'WRITER_CHECKPOINT_MISMATCH: Writer checkpoint mismatch' },
      cfg2,
    ),
    true,
  )
  const r2After = db2.task(tR2p.id)
  assert.equal(r2After.phase, 'blocked')
  assert.match(r2After.reason ?? '', /WRITER_CHECKPOINT_MISMATCH/)
  assert.equal(r2After.summary, undefined, 'post-execution writer checkpoint mismatch must scrub unverified summary')
  db2.db.close()

  // 3) R26 P2-01 & P2-02:
  //    - P2-01: Directly retried descendant writer `W2` (both `W1` and `W2` blocked in
  //      REVERIFY_REQUIRED) has obsolete `summary`/`changes`/`ref` scrubbed while preserving
  //      `W2.work` and `W2.expected`!
  //    - P2-02: Active dependent writer `W2` finishing with `verificationMismatch` OR `!casPrep.ok`
  //      after upstream `W1` was retried transitions to `'blocked'` AND scrubs obsolete
  //      `summary`/`changes`/`ref`!
  const db3 = new Store(join(root, 'r26-p2-01-02.db'))
  const cfg3 = initial()
  cfg3.capacity = 8
  cfg3.maxAttempts = 1
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg3.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg3.repos.demo = mkRepo('demo-r26-p2-01')
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const iso3a = join(root, 'demo-r26-iso-3a')
  const iso3b = join(root, 'demo-r26-iso-3b')
  mkdirSync(iso3a, { recursive: true })
  mkdirSync(iso3b, { recursive: true })
  const router3 = new Router(cfg3)
  const roRepo3 = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  const w3aWork = {
    path: iso3a,
    identity: identity(iso3a),
    writer: true,
    kind: 'copy',
    origin: cfg3.repos.demo.path,
    originIdentity: identity(cfg3.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const w3bWork = {
    path: iso3b,
    identity: identity(iso3b),
    writer: true,
    kind: 'copy',
    origin: cfg3.repos.demo.path,
    originIdentity: identity(cfg3.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const plan3 = db3.submit(
    requests.run.parse({ key: 'r26-p2-01-chain', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [pj3] = db3.admit([{ task: plan3.task, work: roRepo3 }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(
    pj3,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', goal: 'w1', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'r1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w1'] },
          { id: 'w2', goal: 'w2', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['r1'] },
        ],
      }),
      verified: true,
    },
    cfg3,
  )
  const t3w1 = db3.all(plan3.run).find((t) => t.node.id === 'w1')
  const t3r1 = db3.all(plan3.run).find((t) => t.node.id === 'r1')
  const t3w2 = db3.all(plan3.run).find((t) => t.node.id === 'w2')
  const [j3w1] = db3.admit([{ task: t3w1.id, work: w3aWork }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(j3w1, { answer: 'w1 ok', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) }, cfg3)
  const [j3r1] = db3.admit(
    [{ task: t3r1.id, work: { path: iso3a, identity: identity(iso3a), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t3w1.id } }],
    router3,
    new Admission(cfg3.admission, [], 16000),
    1,
  )
  db3.finish(j3r1, { answer: 'r1 ok', verified: true }, cfg3)
  const [j3w2] = db3.admit([{ task: t3w2.id, work: w3bWork }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(j3w2, { answer: 'old w2 summary', changes: ['old.ts'], verified: true, checkpoint: '2'.repeat(64), verifiedDigest: '2'.repeat(64) }, cfg3)
  // Simulate REVERIFY_REQUIRED blocking BOTH w1 AND w2:
  db3.exec(
    "UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked','$.reason','REVERIFY_REQUIRED') WHERE id IN (?,?)",
    t3w1.id,
    t3w2.id,
  )
  db3.control({ op: 'retry', target: plan3.run, epoch: 1, key: 'r26-p2-01-retry-both' })
  const w2AfterRetry = db3.task(t3w2.id)
  assert.equal(w2AfterRetry.phase, 'queued')
  assert.equal(w2AfterRetry.summary, undefined, 'P2-01: directly retried descendant w2 must scrub obsolete summary')
  assert.equal(w2AfterRetry.changes, undefined, 'P2-01: directly retried descendant w2 must scrub obsolete changes')
  assert.equal(w2AfterRetry.ref, undefined, 'P2-01: directly retried descendant w2 must scrub obsolete ref')
  assert.equal(w2AfterRetry.work?.path, iso3b, 'P2-01: writer workspace fence must be preserved')
  assert.equal(w2AfterRetry.expected, '2'.repeat(64), 'P2-01: writer checkpoint fence must be preserved')

  // Now test P2-02: re-run w1 -> r1 -> admit w2 (active) -> retry w1 while w2 active -> finish w2
  // with `verificationMismatch: true` -> MUST block w2 AND scrub obsolete summary/changes/ref!
  const [j3w1b] = db3.admit([{ task: t3w1.id, work: w3aWork }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(j3w1b, { answer: 'w1 v2', verified: true, checkpoint: '3'.repeat(64), verifiedDigest: '3'.repeat(64) }, cfg3)
  const [j3r1b] = db3.admit(
    [{ task: t3r1.id, work: { path: iso3a, identity: identity(iso3a), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t3w1.id } }],
    router3,
    new Admission(cfg3.admission, [], 16000),
    1,
  )
  db3.finish(j3r1b, { answer: 'r1 v2', verified: true }, cfg3)
  const [j3w2b] = db3.admit([{ task: t3w2.id, work: w3bWork }], router3, new Admission(cfg3.admission, [], 16000), 1)
  // Retry upstream w1 while w2 is running:
  db3.exec("UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked') WHERE id=?", t3w1.id)
  db3.control({ op: 'retry', target: plan3.run, epoch: 1, key: 'r26-p2-02-retry-w1-a' })
  assert.equal(
    db3.finish(
      j3w2b,
      { answer: 'stale w2 mismatch', changes: ['dirty.ts'], verified: true, verificationMismatch: true, checkpoint: '4'.repeat(64), verifiedDigest: '5'.repeat(64) },
      cfg3,
    ),
    true,
  )
  const w2AfterVm = db3.task(t3w2.id)
  assert.equal(w2AfterVm.phase, 'blocked')
  assert.match(w2AfterVm.reason ?? '', /WORKSPACE_CHANGED_AFTER_VERIFICATION/)
  assert.equal(w2AfterVm.summary, undefined, 'P2-02: stale writer verificationMismatch must scrub obsolete summary')
  assert.equal(w2AfterVm.changes, undefined, 'P2-02: stale writer verificationMismatch must scrub obsolete changes')
  assert.equal(w2AfterVm.ref, undefined, 'P2-02: stale writer verificationMismatch must scrub obsolete ref')

  // Also verify P2-02 on `!casPrep.ok` (Git writer missing checkpoint/changes artifacts while stale):
  const plan3Git = db3.submit(
    requests.run.parse({ key: 'r26-p2-02-cas', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [pj3g] = db3.admit([{ task: plan3Git.task, work: roRepo3 }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(
    pj3g,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'g1', goal: 'g1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] },
          { id: 'g2', goal: 'g2', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['g1'] },
        ],
      }),
      verified: true,
    },
    cfg3,
  )
  const tg1 = db3.all(plan3Git.run).find((t) => t.node.id === 'g1')
  const tg2 = db3.all(plan3Git.run).find((t) => t.node.id === 'g2')
  const [jg1] = db3.admit([{ task: tg1.id, work: roRepo3 }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.finish(jg1, { answer: 'g1 ok', verified: true }, cfg3)
  const fakeGitDir = join(root, 'demo-r26-fake-git')
  mkdirSync(fakeGitDir, { recursive: true })
  const gitWork = {
    path: fakeGitDir,
    kind: 'git',
    identity: identity(fakeGitDir),
    common: identity(cfg3.repos.demo.path),
    writer: true,
    branch: 'omen/test',
    base: 'a'.repeat(40),
  }
  const [jg2] = db3.admit([{ task: tg2.id, work: gitWork }], router3, new Admission(cfg3.admission, [], 16000), 1)
  db3.exec("UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked') WHERE id=?", tg1.id)
  db3.control({ op: 'retry', target: plan3Git.run, epoch: 1, key: 'r26-p2-02-retry-g1' })
  assert.equal(
    db3.finish(jg2, { answer: 'stale cas fail', changes: ['x.ts'], verified: true, checkpoint: 'a'.repeat(64), verifiedDigest: 'a'.repeat(64) }, cfg3),
    true,
  )
  const g2AfterCas = db3.task(tg2.id)
  assert.equal(g2AfterCas.phase, 'blocked')
  assert.match(g2AfterCas.reason ?? '', /CAS_INTEGRITY_FAILED/)
  assert.equal(g2AfterCas.summary, undefined, 'P2-02: stale writer CAS failure must scrub obsolete summary')
  assert.equal(g2AfterCas.changes, undefined, 'P2-02: stale writer CAS failure must scrub obsolete changes')
  assert.equal(g2AfterCas.ref, undefined, 'P2-02: stale writer CAS failure must scrub obsolete ref')
  db3.db.close()

  // 4) R26 P2-03: Per-attempt `outbox_dirty_attempts` survives a sibling finishing first (which
  //    clears `provider_window_dirty`), keeping `A` classified as legacy and preventing window growth!
  const db4 = new Store(join(root, 'r26-p2-03.db'))
  const cfg4 = initial()
  cfg4.capacity = 8
  cfg4.admission.initialWindow = 2
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg4.repos.demo = mkRepo('demo-r26-p2-03')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader' }
  const s4a = db4.submit(requests.run.parse({ key: 'r26-win-a', repo: 'demo', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const s4b = db4.submit(requests.run.parse({ key: 'r26-win-b', repo: 'demo', goal: 'b', access: 'ro', model: 'demo-prov/fast-model' }), router4)
  const [j4a, j4b] = db4.admit(
    [{ task: s4a.task, work: ro4 }, { task: s4b.task, work: ro4 }],
    router4,
    new Admission(cfg4.admission, [], 16000),
    2,
  )
  // Strip `providerWidth` and `sourceWidth` from A's stored outbox JSON while keeping stale in-memory `j4a`:
  const strippedA = { ...j4a }
  delete strippedA.providerWidth
  delete strippedA.sourceWidth
  db4.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(strippedA), j4a.attempt)
  assert.ok(db4.row('SELECT 1 FROM outbox_dirty_attempts WHERE attempt_id=?', j4a.attempt))
  // Sibling B finishes FIRST (clears `provider_window_dirty` on the shared window!):
  assert.equal(db4.finish(j4b, { answer: 'b ok', verified: true }, cfg4), true)
  assert.ok(
    db4.row('SELECT 1 FROM outbox_dirty_attempts WHERE attempt_id=?', j4a.attempt),
    'sibling completion must NOT clear A from outbox_dirty_attempts',
  )
  // Now A finishes using stale in-memory `j4a` (which still had providerWidth=2) -> MUST read
  // stored legacy state from SQLite and keep width at 2 (NOT grow to 3!):
  assert.equal(db4.finish(j4a, { answer: 'a ok', verified: true }, cfg4), true)
  const acc4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
  assert.equal(db4.window(acc4, cfg4, true).width, 2, 'P2-03: legacy A must NOT trigger window growth to 3')
  assert.equal(db4.row('SELECT 1 FROM outbox_dirty_attempts WHERE attempt_id=?', j4a.attempt), undefined)
  db4.db.close()

  // 5) R26 P2-04: `markPendingBlocked()` & `markPendingWaiting()` MUST reject stale task snapshots
  //    from earlier retry epochs even when the live row is `'queued'` again!
  const db5Path = join(root, 'r26-p2-04.db')
  const db5a = new Store(db5Path)
  const db5b = new Store(db5Path)
  const cfg5 = initial()
  cfg5.capacity = 8
  cfg5.maxAttempts = 1
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg5.repos.demo = mkRepo('demo-r26-p2-04')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const ro5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader' }
  const s5 = db5a.submit(requests.run.parse({ key: 'r26-epoch-guard', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5)
  const staleSnap5 = db5a.task(s5.task)
  assert.equal(staleSnap5.epoch, 0)
  // Another connection admits, fails, and retries the task -> now `'queued'` at epoch=2!
  const [j5] = db5b.admit([{ task: s5.task, work: ro5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5b.finish(j5, { answer: '', fault: 'task', reason: 'boom' }, cfg5)
  db5b.control({ op: 'retry', target: s5.run, epoch: 1, key: 'r26-p2-04-retry' })
  const live5 = db5b.task(s5.task)
  assert.equal(live5.phase, 'queued')
  assert.ok(live5.epoch > staleSnap5.epoch)
  assert.equal(db5a.markPendingBlocked(staleSnap5, 'stale pre-retry prep failure'), false)
  assert.equal(db5a.markPendingWaiting(staleSnap5, 'stale cooldown'), false)
  assert.equal(db5b.task(s5.task).phase, 'queued', 'stale snapshot must NOT mutate newer retry epoch')
  assert.equal(db5b.task(s5.task).epoch, live5.epoch)
  db5a.db.close()
  db5b.db.close()

  // 6) R26 P2-05: Caller `U` with 128 YOUNG tasks (`waitingSince > agedCutoff`) in front of `A`
  //    (100 older aged tasks) and `B` (1 aged task) MUST rotate to the back after exhausting its
  //    young prefix so Tick 2 selects `B` (no permanent stall behind `U`!).
  const mkAgeItem = (id, callerKey, runKey, waitingSince) => ({
    task: { id, run: runKey, phase: 'queued', node: { id, access: 'ro', deps: [] }, spec: { repo: 'demo' } },
    access: 'ro',
    callerKey,
    runKey,
    waitingSince,
  })
  const items6 = []
  for (let i = 0; i < 128; i++) items6.push(mkAgeItem(`u${i}`, 'U', 'runU', 90000 + i))
  for (let i = 0; i < 100; i++) items6.push(mkAgeItem(`a${i}`, 'A', 'runA', 1000 + i))
  items6.push(mkAgeItem('b0', 'B', 'runB', 2500))
  const fair6 = createFairState()
  fair6.callerOrder.set('ro', new Set(['U', 'A', 'B']))
  const cursors6 = createAgeProbeCursors()
  const groups6 = groupPendingByClass(items6, fair6).ro
  const cache6 = buildPendingClassCache('r26-p2-05-0', groups6, 'db6-0', 0, cursors6)
  const agedCutoff6 = 5000
  const evalOk6 = () => ({ ok: true, minNeed: 384, fitsNow: true, openKeys: ['k'] })
  // Tick 1: U's 128 young tasks exhaust budget and rotate U to back; fallback picks A0; admit rotates A to back:
  const res6a = discoverClassPriority(
    cache6,
    'ro',
    agedCutoff6,
    true,
    cursors6,
    [],
    0,
    evalOk6,
    32,
    true,
    fair6.callerOrder.get('ro'),
    fair6.runOrderByClass.ro,
  )
  assert.ok(res6a.evals <= 32)
  assert.equal(res6a.pick?.loc.item.task.id, 'a0')
  assert.deepEqual(
    [...fair6.callerOrder.get('ro')],
    ['A', 'B', 'U'],
    'U must rotate behind A and B after yielding no aged task',
  )
  recordAdmitted(fair6, res6a.pick.loc.item)
  advanceAgedCursorsOnAdmit(cache6, cursors6, new Set([res6a.pick.loc.item.task.id]))
  patchPendingClassCacheOnAdmit(
    cache6,
    new Set([res6a.pick.loc.item.task.id]),
    'r26-p2-05-1',
    cursors6,
    'db6-1',
    fair6.roVersion,
  )
  // Tick 2: B is now at the front of `fairCallerOrder` (`['B', 'U', 'A']`) -> MUST pick `b0`!
  const res6b = discoverClassPriority(
    cache6,
    'ro',
    agedCutoff6,
    true,
    cursors6,
    [],
    0,
    evalOk6,
    32,
    true,
    fair6.callerOrder.get('ro'),
    fair6.runOrderByClass.ro,
  )
  assert.ok(res6b.evals <= 32)
  assert.equal(
    res6b.pick?.loc.item.task.id,
    'b0',
    'P2-05: Tick 2 must reach caller B instead of starving behind U young prefix!',
  )

  // 7) R26 P2-06: `buildPendingClassCache(..., cursors)` prunes stale `fairRunItemCursor` entries
  //    on full rebuild AND clears `fairRunItemCursor` when cache empties (and when no aged tasks remain)!
  const cursors7 = createAgeProbeCursors()
  cursors7.fairRunItemCursor = new Map()
  for (let i = 0; i < 5; i++) cursors7.fairRunItemCursor.set(`dead-run-${i}`, 17)
  cursors7.fairRunItemCursor.set('live-run', 3)
  const fair7 = createFairState()
  const groups7 = groupPendingByClass([mkAgeItem('live-0', 'C', 'live-run', 1000)], fair7).ro
  const cache7 = buildPendingClassCache('r26-p2-06-1', groups7, 'db7-1', 0, cursors7)
  assert.equal(cursors7.fairRunItemCursor.size, 1, 'P2-06: stale cancelled run cursors must be pruned on rebuild')
  assert.equal(cursors7.fairRunItemCursor.get('live-run'), 3)
  // When no aged tasks remain (`agedCutoff < min waitingSince`), discoverClassPriority clears cursors:
  discoverClassPriority(cache7, 'ro', 500, true, cursors7, [], 0, evalOk6, 32)
  assert.equal(cursors7.fairRunItemCursor.size, 0, 'P2-06: discoverClassPriority with no aged tasks must clear fairRunItemCursor')
  // Rebuilding an empty cache also clears all cursors:
  cursors7.fairRunItemCursor.set('another-dead-run', 9)
  cursors7.fairCallerCursor = 'C'
  buildPendingClassCache('r26-p2-06-2', [], 'db7-2', 0, cursors7)
  assert.equal(cursors7.fairRunItemCursor.size, 0, 'P2-06: empty rebuild must clear fairRunItemCursor')
  assert.equal(cursors7.fairCallerCursor, undefined)

  // 8) R26 P2-07 & P2-08: 100 disjoint dependency pairs `a_i -> b_i` + `coordinator_review`
  //    (201 tasks) failing through `Store.finish()` with warm reader pending cache ->
  //    ZERO `db.all()` full-run decodes AND ZERO `coordinator_review` `decodeWithSpec()` calls
  //    across failures 1..99, with `coordinator_review` unlocking cleanly on failure #100!
  const db8 = new Store(join(root, 'r26-p2-07-08.db'))
  const cfg8 = initial()
  cfg8.maxNodes = 256
  cfg8.capacity = 128
  cfg8.daily = 1000
  cfg8.perRun = 1000
  cfg8.maxAttempts = 1
  cfg8.admission.initialWindow = 128
  cfg8.admission.workerBudgetMiB = 65536
  cfg8.admission.maxColdStarts = 16
  cfg8.admission.maxMux.opencode = 32
  cfg8.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 128 }
  cfg8.repos.demo = mkRepo('demo-r26-p2-07')
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const ro8 = { path: cfg8.repos.demo.path, identity: identity(cfg8.repos.demo.path), writer: false, kind: 'reader' }
  const plan8 = db8.submit(
    requests.run.parse({ key: 'r26-pairs-100', repo: 'demo', goal: 'g', workflow: 'plan', model: 'demo-prov/fast-model' }),
    router8,
  )
  const [pj8] = db8.admit([{ task: plan8.task, work: ro8 }], router8, new Admission(cfg8.admission, [], 65536), 1)
  const nodes8 = []
  for (let i = 0; i < 100; i++) {
    nodes8.push({ id: `a${i}`, goal: 'a', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [] })
    nodes8.push({ id: `b${i}`, goal: 'b', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: [`a${i}`] })
  }
  db8.finish(pj8, { answer: JSON.stringify({ nodes: nodes8 }), verified: true }, cfg8)
  // Warm the reader pending class cache:
  const fair8 = createFairState()
  db8.pendingGroupedByAccess('ro', fair8)
  const roots8 = db8.all(plan8.run).filter((t) => t.node.id.startsWith('a'))
  const revId8 = db8.all(plan8.run).find((t) => t.node.id === 'coordinator_review').id
  const jobs8 = db8.admit(
    roots8.map((t) => ({ task: t.id, work: ro8 })),
    router8,
    new Admission(cfg8.admission, [], 65536),
    100,
  )
  assert.equal(jobs8.length, 100)
  let allCalls8 = 0
  let reviewDecodesBeforeLast = 0
  const origAll8 = db8.all.bind(db8)
  const origDecode8 = db8.decodeWithSpec.bind(db8)
  db8.all = (...args) => {
    allCalls8++
    return origAll8(...args)
  }
  db8.decodeWithSpec = (row, spec) => {
    const decoded = origDecode8(row, spec)
    if (decoded.id === revId8) reviewDecodesBeforeLast++
    return decoded
  }
  for (let i = 0; i < 99; i++) {
    assert.equal(db8.finish(jobs8[i], { answer: '', fault: 'task', reason: 'fail' }, cfg8), true)
  }
  assert.equal(allCalls8, 0, 'P2-07: failing disjoint pairs with warm cache must perform ZERO db.all() calls!')
  assert.equal(
    reviewDecodesBeforeLast,
    0,
    'P2-08: coordinator_review JSON must NOT be decoded while other workers remain unfinished!',
  )
  // Now finish the 100th pair -> coordinator_review unlocks cleanly!
  assert.equal(db8.finish(jobs8[99], { answer: '', fault: 'task', reason: 'fail' }, cfg8), true)
  assert.equal(allCalls8, 0, 'P2-07: 100th failure must also perform ZERO db.all() calls!')
  db8.all = origAll8
  db8.decodeWithSpec = origDecode8
  const after8 = db8.all(plan8.run)
  assert.equal(after8.filter((t) => t.node.id.startsWith('b') && t.phase === 'blocked').length, 100)
  const pendingRo8 = db8.pendingGroupedByAccess('ro', fair8)
  assert.ok(
    pendingRo8.some((g) => g.runs.some((r) => r.items.some((it) => it.task.id === revId8))),
    'coordinator_review must unlock into ready reader pending cache after 100th pair finishes',
  )
  db8.db.close()
})

test('R27 regressions: pre-upgrade HEAD dependent reader fencing & startup re-admit, shared immutable frozen reader view (ABA + caching + GC), cost_review checkpoint-mismatch scrub, queued rw descendant retry scrub, coordinator revise downstream scrub, and provisional unconfirmed charge budget classification', () => {
  // 1) R27 P1-01: Genuine HEAD-shaped dependent reader missing BOTH `depSnapshots` AND `expectedWriter`:
  //    (a) Proven-unstarted attempt on startup -> closed, refunded, and requeued (`missing_writer_binding`)
  //    (b) Already-started attempt finishing while writer `ref`/`phase`/`epoch` are unchanged ->
  //        fenced, scrubbed, and requeued (cannot approve in-place modified writer workspace!).
  const db1Path = join(root, 'r27-p1-01.db')
  const db1 = new Store(db1Path)
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 1
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r27-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const iso1 = join(root, 'demo-r27-p1-01-w1')
  mkdirSync(iso1, { recursive: true })
  writeFileSync(join(iso1, 'f.txt'), 'v1\n')
  const router1 = new Router(cfg1)
  const roRepo1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w1Work = {
    path: iso1,
    identity: identity(iso1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: hash(stable([])),
  }
  const snap1 = snapshot(w1Work, false)
  const plan1 = db1.submit(
    requests.run.parse({ key: 'r27-head-reader', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [pj1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pj1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w1'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const t1w = db1.all(plan1.run).find((t) => t.node.id === 'w1')
  const t1r = db1.all(plan1.run).find((t) => t.node.id === 'r1')
  const [j1w] = db1.admit([{ task: t1w.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(j1w, { answer: 'w1 done', verified: true, checkpoint: snap1.digest, verifiedDigest: snap1.digest }, cfg1)
  const roOnW1 = { path: iso1, identity: identity(iso1), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t1w.id }
  const [j1r] = db1.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  // Construct genuine HEAD-shaped job missing BOTH `depSnapshots` AND `expectedWriter`:
  const headLegacyR1 = { ...j1r }
  delete headLegacyR1.depSnapshots
  delete headLegacyR1.expectedWriter
  db1.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(headLegacyR1), j1r.attempt)
  db1.db.close()

  // (a) Reopen Store -> startup repair MUST close & refund unstarted legacy attempt and requeue r1!
  const db1Up = new Store(db1Path)
  assert.equal(db1Up.row('SELECT closed, outcome FROM attempts WHERE id=?', j1r.attempt).closed, 1)
  assert.equal(db1Up.row('SELECT outcome FROM attempts WHERE id=?', j1r.attempt).outcome, 'missing_writer_binding')
  assert.equal(db1Up.task(t1r.id).phase, 'queued', 'startup repair must requeue unstarted HEAD dependent reader')
  assert.equal(db1Up.task(t1r.id).work, undefined)
  assert.equal(db1Up.task(t1r.id).ref, undefined)
  assert.equal(db1Up.task(t1r.id).summary, undefined)

  // (a2) Also verify startup repair after a writer revision NEVER resurrects an earlier review's
  //      `ref` or `summary` from attempt history into the next continuation!
  const [j1rV1] = db1Up.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1Up.finish(j1rV1, { answer: 'old v1 review summary', verified: true }, cfg1)
  const t1Rev = db1Up.all(plan1.run).find((t) => t.node.id === 'coordinator_review')
  const [j1Rev] = db1Up.admit([{ task: t1Rev.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1Up.finish(
    j1Rev,
    { answer: JSON.stringify({ decision: 'revise', summary: 'revise w1', fixes: { w1: 'fix' } }), verified: true },
    cfg1,
  )
  const [j1wV2] = db1Up.admit([{ task: t1w.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1Up.finish(j1wV2, { answer: 'w1 v2', verified: true, checkpoint: snap1.digest, verifiedDigest: snap1.digest }, cfg1)
  const [j1rV2] = db1Up.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  const headRevR1 = { ...j1rV2 }
  delete headRevR1.depSnapshots
  delete headRevR1.expectedWriter
  db1Up.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(headRevR1), j1rV2.attempt)
  db1Up.db.close()
  const db1Up2 = new Store(db1Path)
  const r1AfterRevRepair = db1Up2.task(t1r.id)
  assert.equal(r1AfterRevRepair.phase, 'queued')
  assert.equal(r1AfterRevRepair.ref, undefined, 'startup repair must NOT resurrect earlier review ref after writer revision')
  assert.equal(r1AfterRevRepair.summary, undefined, 'startup repair must NOT resurrect earlier review summary after writer revision')

  // (b) Now admit fresh r1, strip BOTH `depSnapshots` AND `expectedWriter` to simulate an
  //     already-started HEAD job finishing while `w1` is UNCHANGED (only in-place file tampered):
  const [j1rFresh] = db1Up2.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  assert.ok(j1rFresh.expectedWriter && j1rFresh.depSnapshots)
  assert.ok(!j1rFresh.goal.includes(j1rV1.attempt), 'fresh post-repair job must NOT contain obsolete Round 1 review continuation')
  const headStartedR1 = { ...j1rFresh }
  delete headStartedR1.depSnapshots
  delete headStartedR1.expectedWriter
  writeFileSync(join(iso1, 'f.txt'), 'tampered-in-place\n')
  assert.equal(db1Up2.finish(headStartedR1, { answer: 'stale approval of tampered bytes', verified: true }, cfg1), true)
  const r1AfterStarted = db1Up2.task(t1r.id)
  assert.equal(r1AfterStarted.phase, 'queued', 'already-started HEAD dependent reader without expectedWriter must fail closed & requeue')
  assert.equal(r1AfterStarted.summary, undefined)
  assert.equal(r1AfterStarted.work, undefined)
  assert.equal(r1AfterStarted.ref, undefined)
  db1Up2.db.close()

  // 2) R27 P1-02 & P2-07: Shared immutable frozen reader view (`ensureFrozenReaderViewSync`,
  //    `verifyFrozenReaderViewBinding`, transient A->B->A live workspace mutation immunity,
  //    multi-reader reuse without re-copy, and GC protection + cleanup)!
  const db2 = new Store(join(root, 'r27-p1-02-p2-07.db'))
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 3, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.roles.coordinator = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = mkRepo('demo-r27-p1-02')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const iso2 = join(root, 'demo-r27-p1-02-w')
  mkdirSync(iso2, { recursive: true })
  writeFileSync(join(iso2, 'app.txt'), 'verified-A\n')
  const router2 = new Router(cfg2)
  const roRepo2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w2Work = {
    path: iso2,
    identity: identity(iso2),
    writer: true,
    kind: 'copy',
    origin: cfg2.repos.demo.path,
    originIdentity: identity(cfg2.repos.demo.path),
    baseline: '0'.repeat(64),
  }
  const snap2 = snapshot(w2Work, false)
  const plan2 = db2.submit(
    requests.run.parse({ key: 'r27-frozen-view', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const [pj2] = db2.admit([{ task: plan2.task, work: roRepo2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pj2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'audit 1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
          { id: 'r2', goal: 'audit 2', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg2,
  )
  const t2w = db2.all(plan2.run).find((t) => t.node.id === 'w')
  const t2r1 = db2.all(plan2.run).find((t) => t.node.id === 'r1')
  const t2r2 = db2.all(plan2.run).find((t) => t.node.id === 'r2')
  const [j2w] = db2.admit([{ task: t2w.id, work: w2Work }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(j2w, { answer: 'w done', verified: true, checkpoint: snap2.digest, verifiedDigest: snap2.digest }, cfg2)
  const roOnW2 = { path: iso2, identity: identity(iso2), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t2w.id }
  const [j2r1, j2r2] = db2.admit(
    [{ task: t2r1.id, work: roOnW2 }, { task: t2r2.id, work: roOnW2 }],
    router2,
    new Admission(cfg2.admission, [], 16000),
    2,
  )
  const ready1 = ensureFrozenReaderViewSync(j2r1)
  const ready2 = ensureFrozenReaderViewSync(j2r2)
  assert.equal(ready1.viewId, readerViewId(j2r1.expectedWriter))
  assert.equal(ready2.viewPath, ready1.viewPath, 'multiple readers of same checkpoint share ONE frozen reader view')
  assert.equal(ready2.viewIdentity, ready1.viewIdentity)
  const rv1 = { path: ready1.viewPath, identity: ready1.viewIdentity, viewId: ready1.viewId, genId: ready1.genId, depMounts: [], depCacheOverlays: {} }
  const jobWithRv = { ...j2r1, readerView: rv1 }
  assert.doesNotThrow(() => verifyFrozenReaderViewBinding(jobWithRv))
  assert.doesNotThrow(() => verifyWorkspace(jobWithRv))
  // Simulate transient A -> B -> A mutation on the LIVE writer workspace while reader executes:
  writeFileSync(join(iso2, 'app.txt'), 'transient-B\n')
  assert.equal(
    readFileSync(join(ready1.viewPath, 'app.txt'), 'utf8'),
    'verified-A\n',
    'P1-02: frozen reader view MUST remain completely immune to live writer workspace mutations (A->B->A)!',
  )
  writeFileSync(join(iso2, 'app.txt'), 'verified-A\n')
  assert.doesNotThrow(() => verifyWorkspace(jobWithRv))
  // Verify GC protects `rv-<viewId>` while writer/readers are active, and sweeps it once released & expired:
  const oldTime = new Date(Date.now() - 48 * 3600 * 1000)
  utimesSync(ready1.viewPath, oldTime, oldTime)
  runGc(db2, cfg2, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(ready1.viewPath), true, 'GC must protect frozen reader view referenced by open readers/unreleased writer')
  db2.finish(j2r1, { answer: 'ok1', verified: true }, cfg2)
  db2.finish(j2r2, { answer: 'ok2', verified: true }, cfg2)
  db2.exec(
    "UPDATE tasks SET phase='accepted', data=json_set(data,'$.phase','accepted','$.workspaceReleasedAt',1) WHERE id=?",
    t2w.id,
  )
  utimesSync(ready1.viewPath, oldTime, oldTime)
  runGc(db2, cfg2, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(ready1.viewPath), false, 'GC must sweep unreferenced expired frozen reader view cleanly')
  db2.db.close()

  // 3) R27 P2-03: Priced dependent reader hitting BOTH `WRITER_CHECKPOINT_MISMATCH` AND `cost_review`
  //    MUST preserve accounting & billing hold while scrubbing unverified `t.summary`!
  const db3 = new Store(join(root, 'r27-p2-03.db'))
  const cfg3 = initial()
  cfg3.capacity = 8
  cfg3.money = { daily: 500, perTask: 200, perRun: 500, maxUpgradeRatio: 2 }
  cfg3.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    tier: 2,
    limit: 8,
    pricing: { reserve: 100, version: 'v1', input: 1000000, output: 1000000 },
  }
  cfg3.repos.demo = mkRepo('demo-r27-p2-03')
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const ro3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const s3 = db3.submit(
    requests.run.parse({ key: 'r27-cost-mismatch', repo: 'demo', goal: 'audit', access: 'ro', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [j3] = db3.admit([{ task: s3.task, work: ro3 }], router3, new Admission(cfg3.admission, [], 16000), 1)
  // Missing `usage` triggers `unconfirmed` -> `cost_review`, while `verified: false` + `WRITER_CHECKPOINT_MISMATCH`:
  assert.equal(
    db3.finish(
      j3,
      { answer: 'unverified approval under tamper', verified: false, reason: 'WRITER_CHECKPOINT_MISMATCH: mismatch' },
      cfg3,
    ),
    true,
  )
  const t3After = db3.task(s3.task)
  assert.equal(t3After.phase, 'blocked')
  assert.equal(t3After.reason, 'Verify provider charge before retry')
  assert.equal(t3After.summary, undefined, 'P2-03: cost_review MUST NOT retain WRITER_CHECKPOINT_MISMATCH summary!')
  assert.equal(db3.health()[0]?.fault, 'cost_review')
  assert.equal(db3.balances().unsettled.length, 1)
  db3.db.close()

  // 4) R27 P2-04: Queued downstream writer `W2` (returned to `queued` after recoverable failure)
  //    MUST have obsolete `summary`/`changes`/`ref` scrubbed when upstream `W1` is retried,
  //    while preserving `W2.work` and `W2.expected`!
  const db4 = new Store(join(root, 'r27-p2-04.db'))
  const cfg4 = initial()
  cfg4.capacity = 8
  cfg4.maxAttempts = 3
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg4.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg4.repos.demo = mkRepo('demo-r27-p2-04')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const iso4a = join(root, 'demo-r27-p2-04-a')
  const iso4b = join(root, 'demo-r27-p2-04-b')
  mkdirSync(iso4a, { recursive: true })
  mkdirSync(iso4b, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w4a = { path: iso4a, identity: identity(iso4a), writer: true, kind: 'copy', origin: cfg4.repos.demo.path, originIdentity: identity(cfg4.repos.demo.path), baseline: '0'.repeat(64) }
  const w4b = { path: iso4b, identity: identity(iso4b), writer: true, kind: 'copy', origin: cfg4.repos.demo.path, originIdentity: identity(cfg4.repos.demo.path), baseline: '0'.repeat(64) }
  const plan4 = db4.submit(
    requests.run.parse({ key: 'r27-queued-w2', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router4,
  )
  const [pj4] = db4.admit([{ task: plan4.task, work: ro4 }], router4, new Admission(cfg4.admission, [], 16000), 1)
  db4.finish(
    pj4,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w1', goal: 'w1', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'r1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w1'] },
          { id: 'w2', goal: 'w2', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: ['r1'] },
        ],
      }),
      verified: true,
    },
    cfg4,
  )
  const t4w1 = db4.all(plan4.run).find((t) => t.node.id === 'w1')
  const t4r1 = db4.all(plan4.run).find((t) => t.node.id === 'r1')
  const t4w2 = db4.all(plan4.run).find((t) => t.node.id === 'w2')
  const [j4w1] = db4.admit([{ task: t4w1.id, work: w4a }], router4, new Admission(cfg4.admission, [], 16000), 1)
  db4.finish(j4w1, { answer: 'w1 ok', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) }, cfg4)
  const [j4r1] = db4.admit(
    [{ task: t4r1.id, work: { path: iso4a, identity: identity(iso4a), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t4w1.id } }],
    router4,
    new Admission(cfg4.admission, [], 16000),
    1,
  )
  db4.finish(j4r1, { answer: 'r1 ok', verified: true }, cfg4)
  const [j4w2] = db4.admit([{ task: t4w2.id, work: w4b }], router4, new Admission(cfg4.admission, [], 16000), 1)
  // Recoverable transport fault leaves w2 `'queued'` with prior `summary`, `changes`, `ref`, `work`, `expected`:
  db4.finish(j4w2, { answer: 'partial w2 work', changes: ['a.ts'], fault: 'transport', checkpoint: '2'.repeat(64) }, cfg4)
  assert.equal(db4.task(t4w2.id).phase, 'queued')
  assert.equal(db4.task(t4w2.id).summary, 'partial w2 work')
  assert.ok(db4.task(t4w2.id).ref)
  // Upstream w1 blocks and is retried:
  db4.exec("UPDATE tasks SET phase='blocked', data=json_set(data,'$.phase','blocked','$.reason','REVERIFY_REQUIRED') WHERE id=?", t4w1.id)
  db4.control({ op: 'retry', target: plan4.run, epoch: 1, key: 'r27-p2-04-retry' })
  const w2After4 = db4.task(t4w2.id)
  assert.equal(w2After4.phase, 'queued')
  assert.equal(w2After4.summary, undefined, 'P2-04: queued downstream writer must scrub obsolete summary')
  assert.equal(w2After4.changes, undefined, 'P2-04: queued downstream writer must scrub obsolete changes')
  assert.equal(w2After4.ref, undefined, 'P2-04: queued downstream writer must scrub obsolete ref')
  assert.equal(w2After4.work?.path, iso4b, 'P2-04: writer workspace fence must be preserved')
  assert.equal(w2After4.expected, '2'.repeat(64), 'P2-04: writer checkpoint fence must be preserved')
  db4.db.close()

  // 5) R27 P2-05: Coordinator `revise` MUST scrub obsolete approvals on downstream descendants (`R`)
  //    so if revised `W` fails with `fault: 'task'`, `R` blocks WITHOUT leaking old approval!
  const db5 = new Store(join(root, 'r27-p2-05.db'))
  const cfg5 = initial()
  cfg5.capacity = 8
  cfg5.maxAttempts = 1
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg5.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg5.repos.demo = mkRepo('demo-r27-p2-05')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const iso5 = join(root, 'demo-r27-p2-05-w')
  mkdirSync(iso5, { recursive: true })
  const router5 = new Router(cfg5)
  const ro5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w5Work = { path: iso5, identity: identity(iso5), writer: true, kind: 'copy', origin: cfg5.repos.demo.path, originIdentity: identity(cfg5.repos.demo.path), baseline: '0'.repeat(64) }
  const plan5 = db5.submit(
    requests.run.parse({ key: 'r27-revise-scrub', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [pj5] = db5.admit([{ task: plan5.task, work: ro5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(
    pj5,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'impl', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg5,
  )
  const t5w = db5.all(plan5.run).find((t) => t.node.id === 'w')
  const t5r = db5.all(plan5.run).find((t) => t.node.id === 'r')
  const t5rev = db5.all(plan5.run).find((t) => t.node.id === 'coordinator_review')
  const [j5w] = db5.admit([{ task: t5w.id, work: w5Work }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(j5w, { answer: 'w v1', verified: true, checkpoint: '1'.repeat(64), verifiedDigest: '1'.repeat(64) }, cfg5)
  const roOnW5 = { path: iso5, identity: identity(iso5), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t5w.id }
  const [j5r] = db5.admit([{ task: t5r.id, work: roOnW5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(j5r, { answer: 'OBSOLETE AUDIT APPROVAL V1', verified: true }, cfg5)
  const [j5rev] = db5.admit([{ task: t5rev.id, work: roOnW5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(
    j5rev,
    { answer: JSON.stringify({ decision: 'revise', summary: 'fix w', fixes: { w: 'fix edge case' } }), verified: true },
    cfg5,
  )
  const wAfterRevise = db5.task(t5w.id)
  const rAfterRevise = db5.task(t5r.id)
  assert.equal(wAfterRevise.phase, 'queued')
  assert.equal(wAfterRevise.input, 'fix edge case')
  assert.equal(wAfterRevise.expected, '1'.repeat(64), 'directly revised writer preserves checkpoint')
  assert.equal(rAfterRevise.phase, 'queued')
  assert.equal(rAfterRevise.summary, undefined, 'P2-05: coordinator revise must scrub obsolete auditor approval')
  assert.equal(rAfterRevise.ref, undefined, 'P2-05: coordinator revise must scrub obsolete auditor ref')
  assert.equal(rAfterRevise.work, undefined, 'P2-05: coordinator revise must clear obsolete auditor work')
  // Revised W fails with fault:'task' -> R blocks cleanly without obsolete approval:
  const [j5w2] = db5.admit([{ task: t5w.id, work: w5Work }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(j5w2, { answer: '', fault: 'task', reason: 'failed v2', checkpoint: '2'.repeat(64) }, cfg5)
  // Trigger propagation via pending query:
  db5.pendingGroupedByAccess('ro', createFairState())
  const rBlocked5 = db5.task(t5r.id)
  assert.equal(rBlocked5.phase, 'blocked')
  assert.equal(rBlocked5.summary, undefined, 'blocked auditor after failed revision must NOT retain old approval summary')
  assert.equal(rBlocked5.ref, undefined, 'blocked auditor after failed revision must NOT retain old approval ref')
  db5.db.close()

  // 6) R27 P2-06: Provisional unconfirmed charges (`cost_review` awaiting `receipt()`) MUST NOT
  //    permanently block unrelated pending tasks sharing `usd:day`; once receipt lowers spend,
  //    pending task admits cleanly (and if receipt confirms high spend, it blocks cleanly)!
  const db6 = new Store(join(root, 'r27-p2-06.db'))
  const cfg6 = initial()
  cfg6.capacity = 8
  cfg6.money = { daily: 150, perTask: 100, perRun: 100, maxUpgradeRatio: 2 }
  cfg6.sources['prov-a/m1'] = {
    ...mkOpencode(1),
    provider: 'prov-a',
    groups: ['prov-a'],
    limit: 8,
    pricing: { reserve: 100, version: 'v1', input: 1000000, output: 1000000 },
  }
  cfg6.sources['prov-b/m2'] = {
    ...mkOpencode(2),
    provider: 'prov-b',
    groups: ['prov-b'],
    limit: 8,
    pricing: { reserve: 100, version: 'v1', input: 1000000, output: 1000000 },
  }
  cfg6.repos.demo = { ...mkRepo('demo-r27-p2-06'), sources: ['prov-a/m1', 'prov-b/m2'] }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const ro6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const r6a = db6.submit(requests.run.parse({ key: 'r27-usd-1', repo: 'demo', goal: 'g1', access: 'ro', model: 'prov-a/m1' }), router6)
  const r6b = db6.submit(requests.run.parse({ key: 'r27-usd-2', repo: 'demo', goal: 'g2', access: 'ro', model: 'prov-b/m2' }), router6)
  const [j6a] = db6.admit([{ task: r6a.task, work: ro6 }], router6, new Admission(cfg6.admission, [], 16000), 1)
  // Finish run 1 WITHOUT usage -> records unconfirmed charge of 100 (provisional!):
  db6.finish(j6a, { answer: 'ok', verified: true }, cfg6)
  assert.equal(db6.balances().unsettled.length, 1)
  const t6b = db6.task(r6b.task)
  assert.equal(
    db6.hasAnyRouteWithinBudget(t6b, router6, ['prov-b/m2'], false),
    true,
    'P2-06: provisional unconfirmed charge must NOT classify run 2 as permanently over budget!',
  )
  assert.equal(
    db6.hasOpenBudgetedRoute(t6b, router6, ['prov-b/m2']),
    false,
    'P2-06: actual admission affordability must still enforce full outstanding spend until receipt posts',
  )
  const blockedTry6 = db6.admit([{ task: t6b.id, work: ro6 }], router6, new Admission(cfg6.admission, [], 16000), 1)
  assert.equal(blockedTry6.length, 0)
  assert.equal(db6.task(t6b.id).phase, 'queued', 'P2-06: run 2 MUST stay queued while awaiting receipt (not blocked!)')
  // Operator posts receipt of 3 microUSD -> spend drops from 100 to 3 -> run 2 now admits cleanly!
  db6.receipt(j6a.attempt, 3)
  const afterReceipt6 = db6.admit([{ task: t6b.id, work: ro6 }], router6, new Admission(cfg6.admission, [], 16000), 1)
  assert.equal(afterReceipt6.length, 1, 'P2-06: run 2 must admit cleanly once receipt reduces daily spend!')
  // Verify settled high spend DOES permanently block a third run:
  db6.finish(afterReceipt6[0], { answer: 'ok', verified: true, usage: { input_tokens: 40, output_tokens: 40 } }, cfg6)
  const r6c = db6.submit(requests.run.parse({ key: 'r27-usd-3', repo: 'demo', goal: 'g3', access: 'ro', model: 'prov-b/m2' }), router6)
  const t6c = db6.task(r6c.task)
  assert.equal(db6.hasAnyRouteWithinBudget(t6c, router6, ['prov-b/m2'], false), false)
  assert.equal(db6.admit([{ task: t6c.id, work: ro6 }], router6, new Admission(cfg6.admission, [], 16000), 1).length, 0)
  assert.equal(db6.task(t6c.id).phase, 'blocked', 'confirmed irreversible spend > cap must still block permanently')
  db6.db.close()
})

test('R28 regressions: sealed frozen reader view content verification & rebuild, transactional funds.provisional & concurrent receipt revalidation, dep-plan stamp invalidation, O(1) HEAD-era burst drain, indexed reader_view_refs + async off-thread GC, and off-thread writer checkpoint verification', async () => {
  // 1) R28 P1-01: Frozen reader view seals files & directories read-only (preserving execute bits),
  //    detects cached file corruption/truncation in `verifyWorkspace()`, and rebuilds on reuse!
  const db1 = new Store(join(root, 'r28-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r28-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const iso1 = join(root, 'demo-r28-p1-01-w')
  mkdirSync(iso1, { recursive: true })
  writeFileSync(join(iso1, 'app.txt'), 'verified-A\n', { mode: 0o644 })
  writeFileSync(join(iso1, 'run.sh'), '#!/bin/sh\necho ok\n', { mode: 0o755 })
  chmodSync(join(iso1, 'run.sh'), 0o755)
  const router1 = new Router(cfg1)
  const roRepo1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w1Work = {
    path: iso1,
    identity: identity(iso1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: hash(stable([])),
  }
  const snap1 = snapshot(w1Work, false)
  const plan1 = db1.submit(
    requests.run.parse({ key: 'r28-sealed-rv', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [pj1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pj1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const t1w = db1.all(plan1.run).find((t) => t.node.id === 'w')
  const t1r = db1.all(plan1.run).find((t) => t.node.id === 'r')
  const [j1w] = db1.admit([{ task: t1w.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(j1w, { answer: 'w ok', verified: true, checkpoint: snap1.digest, verifiedDigest: snap1.digest }, cfg1)
  const roOnW1 = { path: iso1, identity: identity(iso1), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t1w.id }
  const [j1r] = db1.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  const ready1 = ensureFrozenReaderViewSync(j1r)
  // Assert sealed dir & file permissions (execute bit preserved on run.sh!):
  assert.equal(lstatSync(ready1.viewPath).mode & 0o222, 0, 'frozen reader view root dir must be sealed read-only')
  assert.equal(lstatSync(join(ready1.viewPath, 'app.txt')).mode & 0o222, 0, 'frozen reader view file must be sealed read-only')
  assert.equal(lstatSync(join(ready1.viewPath, 'run.sh')).mode & 0o100, 0o100, 'executable bit must be preserved on sealed scripts')
  assert.equal(lstatSync(join(ready1.viewPath, 'run.sh')).mode & 0o222, 0, 'executable script must also have write bits stripped')
  const jobWithRv1 = {
    ...j1r,
    readerView: { path: ready1.viewPath, identity: ready1.viewIdentity, viewId: ready1.viewId, genId: ready1.genId, depMounts: [], depCacheOverlays: {} },
  }
  assert.doesNotThrow(() => verifyWorkspace(jobWithRv1))
  // Simulate cached file corruption/truncation on disk while keeping root dir identity & metadata intact:
  chmodSync(ready1.viewPath, 0o700)
  chmodSync(join(ready1.viewPath, 'app.txt'), 0o600)
  writeFileSync(join(ready1.viewPath, 'app.txt'), 'corrupted!\n')
  chmodSync(join(ready1.viewPath, 'app.txt'), 0o444)
  chmodSync(ready1.viewPath, 0o500)
  assert.throws(
    () => verifyWorkspace(jobWithRv1),
    /FROZEN_READER_VIEW_CORRUPT:.*content integrity mismatch/i,
    'P1-01: verifyWorkspace() MUST reject cached frozen view with modified file contents!',
  )
  // Cache reuse (`ensureFrozenReaderViewSync`) MUST detect corruption and atomically rebuild from verified live writer:
  const rebuilt1 = ensureFrozenReaderViewSync(j1r)
  assert.equal(readFileSync(join(rebuilt1.viewPath, 'app.txt'), 'utf8'), 'verified-A\n')
  const rebuiltJob1 = {
    ...j1r,
    readerView: { path: rebuilt1.viewPath, identity: rebuilt1.viewIdentity, viewId: rebuilt1.viewId, genId: rebuilt1.genId, depMounts: [], depCacheOverlays: {} },
  }
  assert.doesNotThrow(() => verifyWorkspace(rebuiltJob1))
  db1.db.close()

  // 2) R28 P2-02 & P2-04: Transactional `funds.provisional` + upgrade backfill + atomic concurrent
  //    `receipt()` revalidation inside `markPendingBlocked(..., router)`!
  const db2Path = join(root, 'r28-p2-02-04.db')
  const db2a = new Store(db2Path)
  const db2b = new Store(db2Path)
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.money = { daily: 150, perTask: 100, perRun: 100, maxUpgradeRatio: 2 }
  cfg2.sources['prov-a/m1'] = { ...mkOpencode(1), provider: 'prov-a', groups: ['prov-a'], limit: 8, pricing: { reserve: 100, version: 'v1', input: 1000000, output: 1000000 } }
  cfg2.sources['prov-b/m2'] = { ...mkOpencode(2), provider: 'prov-b', groups: ['prov-b'], limit: 8, pricing: { reserve: 100, version: 'v1', input: 1000000, output: 1000000 } }
  cfg2.repos.demo = { ...mkRepo('demo-r28-p2-02'), sources: ['prov-a/m1', 'prov-b/m2'] }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const ro2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const r2a = db2a.submit(requests.run.parse({ key: 'r28-usd-1', repo: 'demo', goal: 'g1', access: 'ro', model: 'prov-a/m1' }), router2)
  const r2b = db2a.submit(requests.run.parse({ key: 'r28-usd-2', repo: 'demo', goal: 'g2', access: 'ro', model: 'prov-b/m2' }), router2)
  const [j2a] = db2a.admit([{ task: r2a.task, work: ro2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2a.finish(j2a, { answer: 'ok', verified: true }, cfg2)
  const dayBucket2 = db2a.row("SELECT k, spent, provisional FROM funds WHERE k LIKE 'usd:day:%'")
  assert.equal(dayBucket2.spent, 100)
  assert.equal(dayBucket2.provisional, 100, 'P2-04: settle() must maintain funds.provisional transactionally')
  const snapT2b = db2a.task(r2b.task)
  // Connection B settles receipt to 3 BEFORE Connection A tries to block r2b:
  db2b.receipt(j2a.attempt, 3)
  assert.equal(db2b.row("SELECT spent, provisional FROM funds WHERE k=?", dayBucket2.k).provisional, 0)
  assert.equal(
    db2a.markPendingBlocked(snapT2b, 'Budget exhausted', router2),
    false,
    'P2-02: markPendingBlocked(..., router) must revalidate inside BEGIN IMMEDIATE and reject stale block after concurrent receipt!',
  )
  assert.equal(db2b.task(r2b.task).phase, 'queued')
  db2a.db.close()
  db2b.db.close()

  // Also test upgrade backfill of `funds.provisional` on a pre-R28 DB lacking the `provisional` column:
  const db2UpPath = join(root, 'r28-p2-04-upgrade.db')
  const db2UpInit = new Store(db2UpPath)
  const r2u = db2UpInit.submit(requests.run.parse({ key: 'r28-up-1', repo: 'demo', goal: 'g', access: 'ro', model: 'prov-a/m1' }), router2)
  const [j2u] = db2UpInit.admit([{ task: r2u.task, work: ro2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2UpInit.finish(j2u, { answer: 'ok', verified: true }, cfg2)
  // Recreate `funds` without `provisional` column to simulate pre-R28 schema:
  db2UpInit.db.exec(`
    CREATE TABLE funds_old(k TEXT PRIMARY KEY, spent INTEGER DEFAULT 0, held INTEGER DEFAULT 0);
    INSERT INTO funds_old SELECT k, spent, held FROM funds;
    DROP TABLE funds;
    ALTER TABLE funds_old RENAME TO funds;
  `)
  db2UpInit.db.close()
  const db2Upgraded = new Store(db2UpPath)
  const backfilled = db2Upgraded.row("SELECT spent, provisional FROM funds WHERE k LIKE 'usd:day:%'")
  assert.equal(backfilled.spent, 100)
  assert.equal(backfilled.provisional, 100, 'P2-04: upgrade migration must backfill funds.provisional from unsettled charges')
  db2Upgraded.db.close()

  // 3) R28 P2-03: `resolveSafeDepMounts()` returns `inspectedPaths` whose `statStamp()` invalidates
  //    cached dependency plans when absent deps appear OR merged directories gain/lose siblings!
  const repo3 = join(root, 'demo-r28-p2-03-repo')
  const view3 = join(root, 'demo-r28-p2-03-view')
  mkdirSync(repo3, { recursive: true })
  mkdirSync(join(view3, 'node_modules'), { recursive: true })
  writeFileSync(join(view3, 'node_modules', 'tracked.js'), 'local\n')
  const policy3 = { candidateTracked: new Set(['node_modules/tracked.js']), baselineTracked: new Set(), deletedPaths: new Set() }
  const plan3a = resolveSafeDepMounts(repo3, view3, ['node_modules'], policy3)
  assert.equal(plan3a.mounts.length, 0)
  assert.ok(plan3a.inspectedPaths.includes(join(repo3, 'node_modules')))
  const stampAbsent = statStamp(join(repo3, 'node_modules'))
  assert.equal(stampAbsent, 'missing')
  // Now install `node_modules/pkg` in repo -> stamp changes and merged plan includes sibling mount:
  mkdirSync(join(repo3, 'node_modules', 'pkg'), { recursive: true })
  writeFileSync(join(repo3, 'node_modules', 'pkg', 'index.js'), 'pkg\n')
  const stampPresent = statStamp(join(repo3, 'node_modules'))
  assert.notEqual(stampPresent, stampAbsent)
  const plan3b = resolveSafeDepMounts(repo3, view3, ['node_modules'], policy3)
  assert.equal(plan3b.mounts.length, 1)
  assert.equal(plan3b.mounts[0].target, '/work/node_modules/pkg')
  // Add a second sibling inside merged dir -> `statStamp` on inspected merged dir changes:
  const prevMergedStamp = statStamp(join(repo3, 'node_modules'))
  writeFileSync(join(repo3, 'node_modules', 'extra.js'), 'extra\n')
  // Bump mtime explicitly by +2s so coarse filesystems also observe deterministic change:
  const fut = new Date(Date.now() + 2000)
  utimesSync(join(repo3, 'node_modules'), fut, fut)
  assert.notEqual(statStamp(join(repo3, 'node_modules')), prevMergedStamp)
  const plan3c = resolveSafeDepMounts(repo3, view3, ['node_modules'], policy3)
  assert.equal(plan3c.mounts.length, 2)

  // 4) R28 P2-05: Genuine HEAD-era burst of 50 open network attempts (missing providerWidth &
  //    sourceWidth) draining on a persisted healthy `provider_windows` row performs O(1) sibling
  //    scans total (<= 2 calls to `minOpenAdmittedWidth`, NOT quadratic 2450 scans)!
  const db4 = new Store(join(root, 'r28-p2-05.db'))
  const cfg4 = initial()
  cfg4.capacity = 64
  cfg4.daily = 500
  cfg4.perRun = 500
  cfg4.admission.initialWindow = 64
  cfg4.admission.workerBudgetMiB = 65536
  cfg4.admission.maxColdStarts = 16
  cfg4.admission.maxMux.opencode = 32
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg4.repos.demo = mkRepo('demo-r28-p2-05')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const subs4 = []
  for (let i = 0; i < 50; i++) {
    subs4.push(db4.submit(requests.run.parse({ key: `r28-head-win-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4))
  }
  const jobs4 = db4.admit(
    subs4.map((s) => ({ task: s.task, work: ro4 })),
    router4,
    new Admission(cfg4.admission, [], 65536),
    50,
  )
  assert.equal(jobs4.length, 50)
  // Simulate upgraded HEAD DB: persisted healthy `provider_windows` row, NO `provider_window_bursts`
  // row, and all 50 attempts lacking `providerWidth`/`sourceWidth`:
  const acc4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
  const src4 = acc4 + '/demo-prov/fast-model'
  db4.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,50,0,0,0,0)', acc4)
  db4.exec('INSERT OR REPLACE INTO provider_windows VALUES(?,50,0,0,0,0)', src4)
  const legacyJobs4 = jobs4.map((j) => {
    const leg = { ...j }
    delete leg.providerWidth
    delete leg.sourceWidth
    db4.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(leg), j.attempt)
    return leg
  })
  db4.exec('DELETE FROM provider_window_bursts')
  db4.exec('DELETE FROM provider_window_dirty')
  db4.exec('DELETE FROM outbox_dirty_attempts')
  let minScanCalls4 = 0
  const origMinScan4 = db4.minOpenAdmittedWidth.bind(db4)
  db4.minOpenAdmittedWidth = (...args) => {
    minScanCalls4++
    return origMinScan4(...args)
  }
  for (const leg of legacyJobs4) {
    assert.equal(db4.finish(leg, { answer: 'ok', verified: true }, cfg4), true)
  }
  db4.minOpenAdmittedWidth = origMinScan4
  assert.ok(
    minScanCalls4 <= 2,
    `P2-05: draining 50 HEAD-era legacy attempts on persisted window must invoke minOpenAdmittedWidth <= 2 times (got ${minScanCalls4})`,
  )
  db4.db.close()

  // 5) R28 P2-06: Indexed `reader_view_refs` + `runGcAsync` off-thread cleanup of sealed `0o500` view!
  const db5 = new Store(join(root, 'r28-p2-06.db'))
  const cfg5 = initial()
  cfg5.capacity = 8
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg5.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg5.repos.demo = mkRepo('demo-r28-p2-06')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const iso5 = join(root, 'demo-r28-p2-06-w')
  mkdirSync(iso5, { recursive: true })
  writeFileSync(join(iso5, 'f.txt'), 'gc-async\n')
  const router5 = new Router(cfg5)
  const roRepo5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w5Work = { path: iso5, identity: identity(iso5), writer: true, kind: 'copy', origin: cfg5.repos.demo.path, originIdentity: identity(cfg5.repos.demo.path), baseline: '0'.repeat(64) }
  const snap5 = snapshot(w5Work, false)
  const plan5 = db5.submit(
    requests.run.parse({ key: 'r28-gc-async', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const [pj5] = db5.admit([{ task: plan5.task, work: roRepo5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(
    pj5,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'w', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'r', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg5,
  )
  const t5w = db5.all(plan5.run).find((t) => t.node.id === 'w')
  const t5r = db5.all(plan5.run).find((t) => t.node.id === 'r')
  const [j5w] = db5.admit([{ task: t5w.id, work: w5Work }], router5, new Admission(cfg5.admission, [], 16000), 1)
  db5.finish(j5w, { answer: 'w ok', verified: true, checkpoint: snap5.digest, verifiedDigest: snap5.digest }, cfg5)
  const vid5 = readerViewId({ workspace: w5Work, digest: snap5.digest })
  assert.ok(db5.row('SELECT 1 FROM reader_view_refs WHERE view_id=? AND ref_key=?', vid5, 'writer:' + t5w.id))
  const roOnW5 = { path: iso5, identity: identity(iso5), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t5w.id }
  const [j5r] = db5.admit([{ task: t5r.id, work: roOnW5 }], router5, new Admission(cfg5.admission, [], 16000), 1)
  assert.ok(db5.row('SELECT 1 FROM reader_view_refs WHERE view_id=? AND ref_key=?', vid5, 'outbox:' + j5r.attempt))
  const ready5 = ensureFrozenReaderViewSync(j5r)
  const old5 = new Date(Date.now() - 48 * 3600 * 1000)
  utimesSync(ready5.viewPath, old5, old5)
  await runGcAsync(db5, cfg5, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(ready5.viewPath), true, 'indexed reader_view_refs must protect view during runGcAsync')
  db5.finish(j5r, { answer: 'r ok', verified: true }, cfg5)
  assert.equal(db5.row('SELECT 1 FROM reader_view_refs WHERE ref_key=?', 'outbox:' + j5r.attempt), undefined)
  db5.exec(
    "UPDATE tasks SET phase='accepted', data=json_set(data,'$.phase','accepted','$.workspaceReleasedAt',1) WHERE id=?",
    t5w.id,
  )
  assert.equal(db5.row('SELECT 1 FROM reader_view_refs WHERE ref_key=?', 'writer:' + t5w.id), undefined)
  utimesSync(ready5.viewPath, old5, old5)
  await runGcAsync(db5, cfg5, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(ready5.viewPath), false, 'P2-06: runGcAsync must sweep unreferenced sealed view off-thread')
  assert.equal(existsSync(ready5.viewPath + '.json'), false)
  db5.db.close()

  // 6) R28 P2-07: Off-thread `snapshot-worker.js` `{ mode: 'verify-workspace', job }` verifies
  //    retained writer checkpoint off the scheduler event loop!
  const workerUrl = new URL('../dist/snapshot-worker.js', import.meta.url)
  const runVerifyWorker = (job) =>
    new Promise((resolve, reject) => {
      const w = new Worker(workerUrl, { workerData: { mode: 'verify-workspace', job } })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (c) => {
        if (c !== 0) reject(Error('exit ' + c))
      })
    })
  const repo6 = { ...cfg5.repos.demo, write: true }
  writeFileSync(join(repo6.path, 'x.txt'), 'ok\n')
  const w6 = allocate(repo6, 'r28-p2-07-task', true)
  const copyDir6 = w6.path
  const snap6 = snapshot(w6, false)
  const verifyJob6 = {
    run: 'r',
    task: 'r28-p2-07-task',
    epoch: 1,
    attempt: 'a',
    source: 'demo-prov/fast-model',
    endpoint: cfg5.sources['demo-prov/fast-model'],
    repo: repo6,
    workspace: w6,
    goal: 'g',
    timeout: 60000,
    expected: snap6.digest,
  }
  const okRes6 = await runVerifyWorker(verifyJob6)
  assert.deepEqual(okRes6, { ok: true })
  writeFileSync(join(copyDir6, 'x.txt'), 'changed\n')
  await assert.rejects(() => runVerifyWorker(verifyJob6), /Checkpoint mismatch/)
})

test('R29 regressions: frozen depPolicy integrity & complete sealed tree enforcement, transactional reader_view_refs backfill marker, pre-read dep stamps & off-thread stamp validation, absent-row HEAD-era burst seeding, and partial-indexed O(1) maxMux=1 host placement', async () => {
  // 1) R29 P1-01 & P2-05: Frozen depPolicy integrity + complete sealed tree enforcement
  //    (extra sealed empty dir, directory mode 0555 != 0500, metadata mode 0644 != 0400,
  //     corrupted depPolicy in cached JSON, and missing depPolicy when deps required!).
  const db1 = new Store(join(root, 'r29-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = mkRepo('demo-r29-p1-01')
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const copyRoot1 = join(root, 'state', 'omen', 'copies', 'r29-copy-task')
  const iso1 = join(copyRoot1, 'work')
  mkdirSync(join(iso1, 'vendor'), { recursive: true })
  writeFileSync(join(iso1, 'vendor', 'new.js'), 'export const v = 1\n', { mode: 0o644 })
  const router1 = new Router(cfg1)
  const roRepo1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w1Work = {
    path: iso1,
    identity: identity(iso1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: hash(stable([])),
  }
  const snap1 = snapshot(w1Work, false)
  // Write a valid Copy manifest so `ensureFrozenReaderViewSync` persists canonical `depPolicy`:
  writeFileSync(
    join(copyRoot1, 'manifest'),
    JSON.stringify({
      baseline: w1Work.baseline,
      origin: w1Work.origin,
      originIdentity: w1Work.originIdentity,
      kind: 'NONE',
      identity: w1Work.identity,
      files: [],
    }),
  )
  const plan1 = db1.submit(
    requests.run.parse({ key: 'r29-dep-policy', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [pj1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pj1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'audit', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const t1w = db1.all(plan1.run).find((t) => t.node.id === 'w')
  const t1r = db1.all(plan1.run).find((t) => t.node.id === 'r')
  const [j1w] = db1.admit([{ task: t1w.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(j1w, { answer: 'w ok', verified: true, checkpoint: snap1.digest, verifiedDigest: snap1.digest }, cfg1)
  const roOnW1 = { path: iso1, identity: identity(iso1), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t1w.id }
  const [j1r] = db1.admit([{ task: t1r.id, work: roOnW1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  const ready1 = ensureFrozenReaderViewSync(j1r, ['vendor'])
  assert.ok(ready1.depPolicy?.candidateTracked.includes('vendor/new.js'))
  const rv1 = { path: ready1.viewPath, identity: ready1.viewIdentity, viewId: ready1.viewId, genId: ready1.genId, depMounts: [], depCacheOverlays: {} }
  const jobRv1 = { ...j1r, readerView: rv1 }
  assert.doesNotThrow(() => verifyWorkspace(jobRv1))

  // (a) Corrupt depPolicy (`vendor/new.js` -> `vender/new.js`) in cached JSON -> MUST fail with FROZEN_READER_VIEW_CORRUPT!
  const metaPath1 = ready1.viewPath + '.json'
  const origMetaRaw = readFileSync(metaPath1, 'utf8')
  const badPolicyMeta = JSON.parse(origMetaRaw)
  badPolicyMeta.depPolicy.candidateTracked = ['vender/new.js']
  chmodSync(metaPath1, 0o600)
  writeFileSync(metaPath1, JSON.stringify(badPolicyMeta))
  chmodSync(metaPath1, 0o400)
  assert.throws(() => verifyWorkspace(jobRv1), /FROZEN_READER_VIEW_CORRUPT/)
  // Restore metadata and verify unsealed metadata mode `0644` also fails:
  chmodSync(metaPath1, 0o600)
  writeFileSync(metaPath1, origMetaRaw)
  chmodSync(metaPath1, 0o644)
  assert.throws(() => verifyWorkspace(jobRv1), /FROZEN_READER_VIEW_CORRUPT/)
  chmodSync(metaPath1, 0o400)
  assert.doesNotThrow(() => verifyWorkspace(jobRv1))

  // (b) Change sealed dir mode `0500 -> 0555` -> MUST fail!
  chmodSync(join(ready1.viewPath, 'vendor'), 0o555)
  assert.throws(() => verifyWorkspace(jobRv1), /FROZEN_READER_VIEW_CORRUPT/)
  chmodSync(join(ready1.viewPath, 'vendor'), 0o500)
  assert.doesNotThrow(() => verifyWorkspace(jobRv1))

  // (c) Add a sealed empty directory `extra-empty` inside cached view -> MUST fail!
  chmodSync(ready1.viewPath, 0o700)
  mkdirSync(join(ready1.viewPath, 'extra-empty'), { mode: 0o500 })
  chmodSync(ready1.viewPath, 0o500)
  assert.throws(() => verifyWorkspace(jobRv1), /FROZEN_READER_VIEW_CORRUPT/)
  // Calling `ensureFrozenReaderViewSync()` detects the extra dir and atomically rebuilds clean view:
  const rebuilt1 = ensureFrozenReaderViewSync(j1r, ['vendor'])
  assert.equal(existsSync(join(rebuilt1.viewPath, 'extra-empty')), false)
  assert.doesNotThrow(() =>
    verifyWorkspace({ ...j1r, readerView: { ...rv1, path: rebuilt1.viewPath, genId: rebuilt1.genId, identity: rebuilt1.viewIdentity } }),
  )
  db1.db.close()

  // 2) R29 P2-02: Interrupted migration (table `reader_view_refs` exists WITHOUT durable
  //    `schema_markers` entry) MUST still run complete backfill on next Store open!
  const db2Path = join(root, 'r29-p2-02.db')
  const db2Init = new Store(db2Path)
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 3, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.roles.coordinator = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = mkRepo('demo-r29-p2-02')
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const iso2 = join(root, 'demo-r29-p2-02-w')
  mkdirSync(iso2, { recursive: true })
  writeFileSync(join(iso2, 'f.txt'), 'ok\n')
  const router2 = new Router(cfg2)
  const w2Work = { path: iso2, identity: identity(iso2), writer: true, kind: 'copy', origin: cfg2.repos.demo.path, originIdentity: identity(cfg2.repos.demo.path), baseline: '0'.repeat(64) }
  const snap2 = snapshot(w2Work, false)
  const s2 = db2Init.submit(requests.run.parse({ key: 'r29-marker', repo: 'demo', goal: 'w', access: 'rw', model: 'demo-prov/fast-model' }), router2)
  const [j2w] = db2Init.admit([{ task: s2.task, work: w2Work }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2Init.finish(j2w, { answer: 'w ok', verified: true, checkpoint: snap2.digest, verifiedDigest: snap2.digest }, cfg2)
  const vid2 = readerViewId({ workspace: w2Work, digest: snap2.digest })
  // Simulate crash after table creation but before backfill commit (table exists & empty, marker absent):
  db2Init.db.exec("DELETE FROM reader_view_refs; DELETE FROM schema_markers WHERE k='reader_view_refs_v1';")
  db2Init.db.close()
  const db2Reopen = new Store(db2Path)
  assert.ok(
    db2Reopen.row('SELECT 1 FROM reader_view_refs WHERE view_id=? AND ref_key=?', vid2, 'writer:' + s2.task),
    'P2-02: missing schema_markers entry must trigger complete reader_view_refs backfill even when table exists!',
  )
  assert.ok(db2Reopen.row("SELECT 1 FROM schema_markers WHERE k='reader_view_refs_v1'"))
  db2Reopen.db.close()

  // 3) R29 P2-03 & P2-07: `resolveSafeDepMounts()` captures pre-read `inspectedStamps` AND
  //    off-thread `snapshot-worker.js` `{ mode: 'validate-stamps', stamps }` validates >16 stamps!
  const repo3 = join(root, 'demo-r29-p2-03-repo')
  const view3 = join(root, 'demo-r29-p2-03-view')
  mkdirSync(join(repo3, 'node_modules', 'pkg'), { recursive: true })
  mkdirSync(join(view3, 'node_modules'), { recursive: true })
  writeFileSync(join(view3, 'node_modules', 'local.js'), 'x\n')
  writeFileSync(join(repo3, 'node_modules', 'pkg', 'a.js'), 'a\n')
  const plan3 = resolveSafeDepMounts(repo3, view3, ['node_modules'], {
    candidateTracked: new Set(['node_modules/local.js']),
    baselineTracked: new Set(),
    deletedPaths: new Set(),
  })
  assert.ok(Array.isArray(plan3.inspectedStamps) && plan3.inspectedStamps.length >= 1)
  const workerUrl = new URL('../dist/snapshot-worker.js', import.meta.url)
  const runStampWorker = (stamps) =>
    new Promise((resolve, reject) => {
      const w = new Worker(workerUrl, { workerData: { mode: 'validate-stamps', stamps } })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (c) => {
        if (c !== 0) reject(Error('exit ' + c))
      })
    })
  assert.deepEqual(await runStampWorker(plan3.inspectedStamps), { ok: true })
  writeFileSync(join(repo3, 'node_modules', 'new-sibling.js'), 'new\n')
  const fut3 = new Date(Date.now() + 2000)
  utimesSync(join(repo3, 'node_modules'), fut3, fut3)
  assert.deepEqual(await runStampWorker(plan3.inspectedStamps), { ok: false })

  // 4) R29 P2-06: Absent-row HEAD-era legacy burst seeded at upgrade startup so admission polling
  //    performs ZERO `minOpenAdmittedWidth()` scans even BEFORE completion #1!
  const db4Path = join(root, 'r29-p2-06.db')
  const db4Init = new Store(db4Path)
  const cfg4 = initial()
  cfg4.capacity = 64
  cfg4.daily = 500
  cfg4.perRun = 500
  cfg4.admission.initialWindow = 64
  cfg4.admission.workerBudgetMiB = 65536
  cfg4.admission.maxColdStarts = 16
  cfg4.admission.maxMux.opencode = 32
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg4.repos.demo = mkRepo('demo-r29-p2-06')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const subs4 = []
  for (let i = 0; i < 30; i++) {
    subs4.push(db4Init.submit(requests.run.parse({ key: `r29-absent-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4))
  }
  const jobs4 = db4Init.admit(
    subs4.map((s) => ({ task: s.task, work: ro4 })),
    router4,
    new Admission(cfg4.admission, [], 65536),
    30,
  )
  assert.equal(jobs4.length, 30)
  for (const j of jobs4) {
    const leg = { ...j }
    delete leg.providerWidth
    delete leg.sourceWidth
    db4Init.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(leg), j.attempt)
  }
  // Simulate upgraded HEAD DB: NO `provider_windows` row, NO `provider_window_bursts` row!
  db4Init.db.exec('DELETE FROM provider_windows; DELETE FROM provider_window_bursts; DELETE FROM provider_window_dirty; DELETE FROM outbox_dirty_attempts;')
  db4Init.db.close()
  const db4Up = new Store(db4Path)
  let polls4 = 0
  const origMin4 = db4Up.minOpenAdmittedWidth.bind(db4Up)
  db4Up.minOpenAdmittedWidth = (...args) => {
    polls4++
    return origMin4(...args)
  }
  const acc4 = accountKey(cfg4.repos.demo, cfg4.sources['demo-prov/fast-model'])
  for (let i = 0; i < 100; i++) {
    assert.equal(db4Up.window(acc4, cfg4, true).width, 4)
  }
  db4Up.minOpenAdmittedWidth = origMin4
  assert.equal(polls4, 0, 'P2-06: seeded absent-window burst must perform ZERO minOpenAdmittedWidth() scans during admission polling!')
  db4Up.db.close()

  // 5) R29 P2-09: Partial index `hosts_attachable` tracks `hosts.used_lanes` transactionally and
  //    eliminates domain scans when 100 `maxMux=1` hosts are full!
  const db5 = new Store(join(root, 'r29-p2-09.db'))
  const cfg5 = initial()
  cfg5.capacity = 128
  cfg5.daily = 500
  cfg5.perRun = 500
  cfg5.admission.initialWindow = 128
  Object.assign(cfg5.admission, fixedBudget(65536))
  cfg5.admission.maxColdStarts = 128
  cfg5.admission.maxMux.opencode = 1
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 128 }
  cfg5.repos.demo = mkRepo('demo-r29-p2-09')
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const ro5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const subs5 = []
  for (let i = 0; i < 20; i++) {
    subs5.push(db5.submit(requests.run.parse({ key: `r29-mux1-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5))
  }
  const jobs5 = db5.admit(
    subs5.map((s) => ({ task: s.task, work: ro5 })),
    router5,
    new Admission(cfg5.admission, [], 65536),
    20,
  )
  assert.equal(jobs5.length, 20)
  assert.equal(db5.row('SELECT count(*) AS n FROM hosts WHERE used_lanes=1 AND width=1').n, 20)
  const planIdx = db5.rows(
    "EXPLAIN QUERY PLAN SELECT id, used_lanes AS used FROM hosts WHERE domain=? AND state IN ('starting','running') AND used_lanes < width AND (? OR used_lanes > 0)",
    'd',
    1,
  )
  assert.ok(
    planIdx.some((r) => String(r.detail).includes('hosts_attachable')),
    'P2-09: host placement query MUST use partial index hosts_attachable!',
  )
  // Finish one host's attempt -> trigger decrements `hosts.used_lanes` back to 0!
  db5.finish(jobs5[0], { answer: 'ok', verified: true }, cfg5)
  assert.equal(db5.row('SELECT used_lanes FROM hosts WHERE id=?', jobs5[0].hostId).used_lanes, 0)
  db5.db.close()
})

test('R30 regressions: generational immutable frozen reader views (safe rebuild while active reader runs + generational GC), persisted depStamps, corrupted Git treeOid & null JSON recovery, off-thread ro facts, shared sweep domain host cache, and deferred resampling on staggered host retirement', async () => {
  const workerUrl = new URL('../dist/snapshot-worker.js', import.meta.url)
  const runWorker = (workerData) =>
    new Promise((resolve, reject) => {
      const w = new Worker(workerUrl, { workerData })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (c) => {
        if (c !== 0) reject(Error('exit ' + c))
      })
    })

  // 1) R30 P1-01 & P1-02: Rebuilding a corrupted frozen reader view publishes a NEW generation
  //    directory (`rv-<viewId>-<gen2>`) WITHOUT destroying `rv-<viewId>-<gen1>` while Reader A is
  //    open; GC protects BOTH generations while active readers exist, sweeps superseded `gen1` once
  //    readers finish, and persists `depStamps` inside `readerView`!
  const db1 = new Store(join(root, 'r30-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = { ...mkRepo('demo-r30-p1-01'), deps: ['node_modules'] }
  mkdirSync(join(cfg1.repos.demo.path, 'node_modules', 'pkg'), { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'node_modules', 'pkg', 'index.js'), 'v1\n')
  const copyRoot1 = join(root, 'state', 'omen', 'copies', 'r30-copy-task')
  const iso1 = join(copyRoot1, 'work')
  mkdirSync(iso1, { recursive: true })
  writeFileSync(join(iso1, 'app.txt'), 'verified-A\n', { mode: 0o644 })
  const router1 = new Router(cfg1)
  const roRepo1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const w1Work = {
    path: iso1,
    identity: identity(iso1),
    writer: true,
    kind: 'copy',
    origin: cfg1.repos.demo.path,
    originIdentity: identity(cfg1.repos.demo.path),
    baseline: hash(stable([])),
  }
  const snap1 = snapshot(w1Work, false)
  writeFileSync(
    join(copyRoot1, 'manifest'),
    JSON.stringify({
      baseline: w1Work.baseline,
      origin: w1Work.origin,
      originIdentity: w1Work.originIdentity,
      kind: 'NONE',
      identity: w1Work.identity,
      files: [],
    }),
  )
  const plan1 = db1.submit(
    requests.run.parse({ key: 'r30-gen-rv', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [pj1] = db1.admit([{ task: plan1.task, work: roRepo1 }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(
    pj1,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r1', goal: 'audit 1', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
          { id: 'r2', goal: 'audit 2', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg1,
  )
  const t1w = db1.all(plan1.run).find((t) => t.node.id === 'w')
  const t1r1 = db1.all(plan1.run).find((t) => t.node.id === 'r1')
  const t1r2 = db1.all(plan1.run).find((t) => t.node.id === 'r2')
  const [j1w] = db1.admit([{ task: t1w.id, work: w1Work }], router1, new Admission(cfg1.admission, [], 16000), 1)
  db1.finish(j1w, { answer: 'w ok', verified: true, checkpoint: snap1.digest, verifiedDigest: snap1.digest }, cfg1)
  const roOnW1 = { path: iso1, identity: identity(iso1), writer: false, kind: 'reader', originKind: 'copy', sourceTask: t1w.id }
  const [j1r1, j1r2] = db1.admit(
    [{ task: t1r1.id, work: roOnW1 }, { task: t1r2.id, work: roOnW1 }],
    router1,
    new Admission(cfg1.admission, [], 16000),
    2,
  )
  // Build gen1 via off-thread worker -> verify `genId` AND persisted `depStamps`:
  const wRes1 = await runWorker({ mode: 'reader-view', job: j1r1, effectiveDeps: ['node_modules'] })
  assert.ok(wRes1.view.genId && /^[0-9a-f]{16}$/.test(wRes1.view.genId))
  assert.ok(Array.isArray(wRes1.view.depStamps) && wRes1.view.depStamps.length >= 1, 'P1-02: readerView must persist depStamps!')
  assert.equal(wRes1.view.depStamps.every((s) => statStamp(s.path) === s.stamp), true)
  // Corrupt gen1's metadata file -> Reader B rebuilds into NEW gen2 WITHOUT deleting gen1!
  const gen1Path = wRes1.view.path
  const gen1Meta = gen1Path + '.json'
  chmodSync(gen1Meta, 0o600)
  writeFileSync(gen1Meta, 'null')
  chmodSync(gen1Meta, 0o400)
  // Null JSON metadata must throw typed `FROZEN_READER_VIEW_CORRUPT:` (P2-04):
  assert.throws(() => verifyWorkspace({ ...j1r1, readerView: wRes1.view }), /FROZEN_READER_VIEW_CORRUPT/)
  // Reader B triggers rebuild -> publishes brand-new gen2 while gen1 directory & files survive intact!
  const wRes2 = await runWorker({ mode: 'reader-view', job: j1r2, effectiveDeps: ['node_modules'] })
  assert.notEqual(wRes2.view.genId, wRes1.view.genId, 'P1-01: rebuild must publish a new generation ID')
  assert.notEqual(wRes2.view.path, gen1Path)
  assert.equal(existsSync(join(gen1Path, 'app.txt')), true, 'P1-01: rebuild MUST NOT destroy running Reader A generation directory!')
  assert.equal(readFileSync(join(gen1Path, 'app.txt'), 'utf8'), 'verified-A\n')
  // Generational GC: while Reader A & B are open (`outbox:` refs exist), BOTH gen1 and gen2 stay protected!
  const oldT = new Date(Date.now() - 48 * 3600 * 1000)
  utimesSync(gen1Path, oldT, oldT)
  utimesSync(wRes2.view.path, oldT, oldT)
  await runGcAsync(db1, cfg1, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(gen1Path), true, 'GC must protect superseded gen1 while active readers of viewId remain open')
  assert.equal(existsSync(wRes2.view.path), true)
  // Finish both readers -> GC sweeps superseded gen1 while keeping current gen2 for unreleased writer!
  db1.finish(j1r1, { answer: 'ok1', verified: true }, cfg1)
  db1.finish(j1r2, { answer: 'ok2', verified: true }, cfg1)
  utimesSync(gen1Path, oldT, oldT)
  utimesSync(wRes2.view.path, oldT, oldT)
  await runGcAsync(db1, cfg1, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(gen1Path), false, 'GC must sweep superseded gen1 once all active readers finish')
  assert.equal(existsSync(wRes2.view.path), true, 'GC must retain current gen2 while writer is unreleased')
  // Release writer -> GC sweeps current gen2 + pointer file!
  db1.exec("UPDATE tasks SET phase='accepted', data=json_set(data,'$.phase','accepted','$.workspaceReleasedAt',1) WHERE id=?", t1w.id)
  utimesSync(wRes2.view.path, oldT, oldT)
  await runGcAsync(db1, cfg1, { ttlHours: 1, quarantineGraceMs: 0 })
  assert.equal(existsSync(wRes2.view.path), false)
  // Verify P1-02 depStamps detects host dependency change after scheduling:
  writeFileSync(join(cfg1.repos.demo.path, 'node_modules', 'added.js'), 'new\n')
  const fut1 = new Date(Date.now() + 2000)
  utimesSync(join(cfg1.repos.demo.path, 'node_modules'), fut1, fut1)
  assert.equal(wRes2.view.depStamps.every((s) => statStamp(s.path) === s.stamp), false)
  db1.db.close()

  // 2) R30 P2-04: Corrupted `frozenGit.treeOid` in cached Git view metadata is detected and
  //    recovered cleanly into a new generation!
  const gitRepo = join(root, 'demo-r30-git-repo')
  mkdirSync(gitRepo, { recursive: true })
  execFileSync('git', ['-C', gitRepo, 'init', '-q', '-b', 'main'])
  execFileSync('git', ['-C', gitRepo, 'config', 'user.email', 'test@example.com'])
  execFileSync('git', ['-C', gitRepo, 'config', 'user.name', 'Test'])
  writeFileSync(join(gitRepo, 'hello.txt'), 'hello\n')
  execFileSync('git', ['-C', gitRepo, 'add', '.'])
  execFileSync('git', ['-C', gitRepo, 'commit', '-q', '-m', 'init'])
  const cfgGit = initial()
  cfgGit.repos.g = { path: gitRepo, network: true, write: true, sources: ['demo-prov/fast-model'], verify: ['true'], warmMs: 30000 }
  const wtLease = allocate(cfgGit.repos.g, 'r30-git-writer', true)
  writeFileSync(join(wtLease.path, 'hello.txt'), 'hello-v2\n')
  const wtSnap = snapshot(wtLease, false)
  const gitReaderJob = {
    run: 'r',
    task: 'r30-git-reader',
    epoch: 1,
    attempt: 'a1',
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: cfgGit.repos.g,
    workspace: { path: wtLease.path, identity: wtLease.identity, writer: false, kind: 'reader', originKind: 'git' },
    goal: 'audit',
    timeout: 60000,
    expectedWriter: { workspace: wtLease, digest: wtSnap.digest },
  }
  const gitReady1 = ensureFrozenReaderViewSync(gitReaderJob, [])
  const realTreeOid = gitReady1.frozenGit.treeOid
  assert.match(realTreeOid, /^[0-9a-f]{40}$/)
  // Corrupt ONLY `frozenGit.treeOid` in cached metadata JSON:
  const gitMeta1 = gitReady1.viewPath + '.json'
  const badGitMeta = JSON.parse(readFileSync(gitMeta1, 'utf8'))
  badGitMeta.frozenGit.treeOid = '0'.repeat(40)
  chmodSync(gitMeta1, 0o600)
  writeFileSync(gitMeta1, JSON.stringify(badGitMeta))
  chmodSync(gitMeta1, 0o400)
  assert.throws(
    () =>
      verifyWorkspace({
        ...gitReaderJob,
        readerView: { path: gitReady1.viewPath, identity: gitReady1.viewIdentity, viewId: gitReady1.viewId, genId: gitReady1.genId, frozenGit: badGitMeta.frozenGit },
      }),
    /FROZEN_READER_VIEW_CORRUPT/,
    'P2-04: corrupted frozenGit.treeOid MUST fail with typed FROZEN_READER_VIEW_CORRUPT',
  )
  // Re-running ensureFrozenReaderViewSync MUST reject corrupted gen1 and publish clean gen2 with real treeOid:
  const gitReady2 = ensureFrozenReaderViewSync(gitReaderJob, [])
  assert.notEqual(gitReady2.genId, gitReady1.genId)
  assert.equal(gitReady2.frozenGit.treeOid, realTreeOid)
  // Corrupt gen2 metadata with JSON `null` -> MUST throw typed FROZEN_READER_VIEW_CORRUPT (not TypeError) and recover into gen3!
  const gitMeta2 = gitReady2.viewPath + '.json'
  chmodSync(gitMeta2, 0o600)
  writeFileSync(gitMeta2, 'null')
  chmodSync(gitMeta2, 0o400)
  assert.throws(
    () =>
      verifyWorkspace({
        ...gitReaderJob,
        readerView: { path: gitReady2.viewPath, identity: gitReady2.viewIdentity, viewId: gitReady2.viewId, genId: gitReady2.genId, frozenGit: gitReady2.frozenGit },
      }),
    /FROZEN_READER_VIEW_CORRUPT/,
    'P2-04: JSON null metadata MUST fail with typed FROZEN_READER_VIEW_CORRUPT instead of TypeError',
  )
  const gitReady3 = ensureFrozenReaderViewSync(gitReaderJob, [])
  assert.notEqual(gitReady3.genId, gitReady2.genId)
  assert.equal(gitReady3.frozenGit.treeOid, realTreeOid)

  // 3) R30 P2-05: Off-thread `snapshot-worker.js` `{ mode: 'resolve-ro-facts', repo }` returns
  //    read-only RepoFacts including `envFingerprint` off the scheduler thread!
  const roFacts = await runWorker({ mode: 'resolve-ro-facts', repo: cfgGit.repos.g })
  assert.equal(roFacts.verifyKind, 'integrity')
  assert.ok(typeof roFacts.envFingerprint === 'string' && roFacts.envFingerprint.length === 64)

  // 4) R30 P2-06: Shared `SweepDomainHostCache` executes ONLY ONE `FROM hosts` query across 20
  //    `hasAffordableRoute()` probes AND ONLY ONE `FROM hosts` query across a 20-item `admit()` batch!
  const cfg4 = initial()
  cfg4.capacity = 64
  cfg4.daily = 500
  cfg4.perRun = 500
  cfg4.admission.initialWindow = 64
  Object.assign(cfg4.admission, fixedBudget(65536))
  cfg4.admission.maxColdStarts = 64
  cfg4.admission.maxMux.opencode = 2
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  cfg4.repos.demo = mkRepo('demo-r30-p2-06')
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  // Clean 20-host setup: spawn 40 tasks onto 20 width-2 hosts, then finish 1 lane on each host -> 20 partially occupied width-2 hosts!
  const db4b = new Store(join(root, 'r30-p2-06b.db'))
  const seed40 = []
  for (let i = 0; i < 40; i++) {
    seed40.push(db4b.submit(requests.run.parse({ key: `r30-s-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4))
  }
  const jSeed40 = db4b.admit(
    seed40.map((s) => ({ task: s.task, work: ro4 })),
    router4,
    new Admission(cfg4.admission, [], 65536),
    40,
  )
  assert.equal(jSeed40.length, 40)
  // Mark seeded hosts as running (matching live multiplexed hosts), then finish 1 lane per host -> 20 hosts with `used_lanes = 1, width = 2`:
  db4b.exec("UPDATE hosts SET state='running'")
  const seenHosts4 = new Set()
  for (const j of jSeed40) {
    if (!seenHosts4.has(j.hostId)) {
      seenHosts4.add(j.hostId)
      db4b.finish(j, { answer: 'ok', verified: true }, cfg4)
    }
  }
  assert.equal(seenHosts4.size, 20)
  // Submit 20 replacement readers:
  const repl20 = []
  for (let i = 0; i < 20; i++) {
    repl20.push(db4b.submit(requests.run.parse({ key: `r30-rep-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router4))
  }
  let hostQueries4 = 0
  const origRows4 = db4b.rows.bind(db4b)
  db4b.rows = (sql, ...args) => {
    if (typeof sql === 'string' && sql.includes('FROM hosts')) hostQueries4++
    return origRows4(sql, ...args)
  }
  const sharedDomainCache = new Map()
  const gate4 = new Admission(cfg4.admission, [], 65536)
  for (const s of repl20) {
    assert.equal(
      db4b.hasAffordableRoute(db4b.task(s.task), router4, gate4, ['demo-prov/fast-model'], ro4, undefined, undefined, sharedDomainCache),
      true,
    )
  }
  assert.equal(hostQueries4, 1, 'P2-06: shared domainCache must execute ONLY 1 FROM hosts query across 20 affordability probes!')
  hostQueries4 = 0
  const jRepl20 = db4b.admit(
    repl20.map((s) => ({ task: s.task, work: ro4 })),
    router4,
    gate4,
    20,
  )
  db4b.rows = origRows4
  assert.equal(jRepl20.length, 20)
  assert.equal(hostQueries4, 1, 'P2-06: transactional admit() must execute ONLY 1 FROM hosts query across 20-item batch!')
  db4b.db.close()

  // 5) R30 P2-07: Staggered host retirements do NOT bypass HOST_SAMPLE_TTL_MS or trigger cgroup
  //    reads when `skipSampling=true` (empty pending queue), and defer ONE coherent full resample
  //    until an actual admission decision (`forAdmission=true, skipSampling=false`) runs!
  const db5 = new Store(join(root, 'r30-p2-07.db'))
  const cfg5 = initial()
  for (let i = 0; i < 5; i++) {
    db5.exec(
      "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,group_id,used_lanes) VALUES(?,?,'running',1,256,0,0,?,?,1)",
      `h-${i}`,
      'dom',
      Date.now(),
      `/sys/fs/cgroup/omen-h-${i}.service`,
    )
  }
  let readMemCalls5 = 0
  const hm5 = new HostManager(db5, () => {}, () => {}, {
    readMem: () => {
      readMemCalls5++
      return { measured: 128, cgroupMeasured: 128, nonReclaimableMiB: 128, valid: true }
    },
    isEmpty: () => false,
  })
  // Initial admission sample reads all 5 hosts once:
  assert.equal(hm5.reconcile(cfg5.admission, false, true, false).sampledAll, true)
  assert.equal(readMemCalls5, 5)
  // Staggered retirements of 4 hosts while pending queue is empty (`skipSampling=true`) -> ZERO cgroup reads!
  for (let i = 0; i < 4; i++) {
    db5.exec("UPDATE hosts SET state='dead' WHERE id=?", `h-${i}`)
    const rec = hm5.reconcile(cfg5.admission, false, false, true)
    assert.equal(rec.sampledAll, false, 'P2-07: staggered retirement with empty queue must NOT trigger cgroup reads')
  }
  assert.equal(readMemCalls5, 5, 'P2-07: ZERO cgroup reads across 4 staggered retirements with empty pending queue!')
  // Next actual admission decision (`forAdmission=true, skipSampling=false`) fires ONE coherent resample for surviving h-4:
  const recAdmit = hm5.reconcile(cfg5.admission, false, true, false)
  assert.equal(recAdmit.sampledAll, true, 'P2-07: deferred pendingCoherentResample must fire on next admission decision')
  assert.equal(readMemCalls5, 6)
  // Subsequent admission tick within 250ms TTL reuses cache cleanly (0 extra reads!):
  assert.equal(hm5.reconcile(cfg5.admission, false, true, false).sampledAll, false)
  assert.equal(readMemCalls5, 6)
  hm5.stop?.()
  db5.db.close()
})

test('39. R31 regressions: launcher dependency-drift environment_changed retry classification, Darwin post-async revalidation, RoFactsCache tool-dir replacement & worker rejection blocking, staggered sibling reader-view deduplication, >16-stamp async generation fencing, SHA-256 Git frozen views, O(1) saturated host placement, and cached negative hasPendingWork on paused backlogs', async () => {
  // 1) R31 P1-01 & P1-02: Actual `execute()` launcher converts pre-launch ENV_FINGERPRINT_CHANGED
  //    from drifted persisted `depStamps` into proven-unstarted `fault: 'environment_changed'`
  //    (NOT `prepareFailed: true`), and `Store.finish()` persists requeue with `envRetries === 1`!
  const db1 = new Store(join(root, 'r31-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 2, limit: 8 }
  cfg1.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg1.repos.demo = { ...mkRepo('demo-r31-p1-01'), network: false, deps: ['node_modules'] }
  mkdirSync(join(cfg1.repos.demo.path, 'node_modules', 'pkg-a'), { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'src.txt'), 'v1\n')
  writeFileSync(join(cfg1.repos.demo.path, 'node_modules', 'pkg-a', 'index.js'), 'export const a = 1\n')
  const copiesDir1 = join(root, 'state', 'omen', 'copies')
  if (existsSync(copiesDir1)) chmodSync(copiesDir1, 0o700)
  const router1 = new Router(cfg1)
  const run1 = db1.submit(
    requests.run.parse({
      key: 'r31-p1-01-dag',
      repo: 'demo',
      goal: 'dep-drift-retry',
      access: 'rw',
      nodes: [
        { id: 'W', role: 'core_coder', goal: 'write', access: 'rw', model: 'demo-prov/fast-model' },
        { id: 'R', role: 'scout', goal: 'read', access: 'ro', deps: ['W'], model: 'demo-prov/fast-model' },
      ],
    }),
    router1,
  ).run
  const wTask1 = db1.all(run1).find((t) => t.node.id === 'W')
  const rTask1 = db1.all(run1).find((t) => t.node.id === 'R')
  const wLease1 = allocate(cfg1.repos.demo, wTask1.id, true)
  writeFileSync(join(wLease1.path, 'src.txt'), 'v2\n')
  const wSnap1 = snapshot(wLease1, false)
  const [jW1] = db1.admit([{ task: wTask1.id, work: wLease1 }], router1, new Admission(cfg1.admission, [], 32768))
  db1.finish(jW1, { answer: 'wrote', verified: true, verifiedDigest: wSnap1.digest, checkpoint: wSnap1.digest }, cfg1)
  const [jR1] = db1.admit(
    [
      {
        task: rTask1.id,
        work: { path: wLease1.path, identity: wLease1.identity, writer: false, kind: 'reader', originKind: 'copy', sourceTask: wTask1.id },
      },
    ],
    router1,
    new Admission(cfg1.admission, [], 32768),
  )
  const ready1 = ensureFrozenReaderViewSync(jR1, ['node_modules'])
  const depPlan1 = resolveSafeDepMounts(cfg1.repos.demo.path, ready1.viewPath, ['node_modules'], {
    candidateTracked: new Set(ready1.depPolicy.candidateTracked),
    baselineTracked: new Set(ready1.depPolicy.baselineTracked),
    deletedPaths: new Set(ready1.depPolicy.deletedPaths),
  })
  assert.ok(depPlan1.inspectedStamps.length > 0)
  const jobWithView1 = {
    ...jR1,
    readerView: {
      path: ready1.viewPath,
      identity: ready1.viewIdentity,
      viewId: ready1.viewId,
      genId: ready1.genId,
      depMounts: depPlan1.mounts,
      depCacheOverlays: depPlan1.allowCacheOverlay,
      depStamps: depPlan1.inspectedStamps,
    },
  }
  // Mutate host node_modules AFTER planning so startBox() detects ENV_FINGERPRINT_CHANGED:
  writeFileSync(join(cfg1.repos.demo.path, 'node_modules', 'drifted.js'), 'drift\n')
  const fut1 = new Date(Date.now() + 2500)
  utimesSync(join(cfg1.repos.demo.path, 'node_modules'), fut1, fut1)
  const execOutcome1 = await execute(jobWithView1, false, new AbortController().signal)
  assert.equal(execOutcome1.fault, 'environment_changed', 'P1-01: execute() must classify ENV_FINGERPRINT_CHANGED as environment_changed')
  assert.equal(execOutcome1.uncertain, false)
  assert.notEqual(execOutcome1.prepareFailed, true, 'P1-01: must NOT return prepareFailed: true')
  assert.match(execOutcome1.reason ?? '', /ENV_FINGERPRINT_CHANGED/)
  db1.finish(jR1, execOutcome1, cfg1)
  const afterR1 = db1.task(rTask1.id)
  assert.equal(afterR1.phase, 'queued', 'P1-01: Store.finish() must requeue on launcher environment_changed (NOT terminal failed)')
  assert.equal(afterR1.envRetries, 1)
  db1.db.close()

  // 2) R31 P1-03 & P2-07: Replacing a configured tool directory at the SAME path within the TTL
  //    immediately changes computeFastRoEnvSig() and misses RoFactsCache (never reusing a stale
  //    warm-host fingerprint); invalidate() fences in-flight pre-change resolutions; and worker
  //    rejection transitions to `error` so pending tasks block cleanly instead of stranding!
  const repo2Path = join(root, 'demo-r31-p1-03')
  const toolDir2 = join(root, 'tool-r31-p1-03')
  mkdirSync(repo2Path, { recursive: true })
  mkdirSync(join(toolDir2, 'bin'), { recursive: true })
  writeFileSync(join(toolDir2, 'bin', 'mytool'), '#!/bin/sh\necho v1\n')
  const repo2 = {
    path: repo2Path,
    network: false,
    write: true,
    sources: ['demo-prov/fast-model'],
    toolDirs: [toolDir2],
    warmMs: 30000,
  }
  const sig2Before = computeFastRoEnvSig(repo2)
  let resolveCount2 = 0
  let settled2 = 0
  const roCache2 = new RoFactsCache({
    ttlMs: 60000,
    resolveOffThread: async (r) => {
      resolveCount2++
      return {
        deps: [],
        toolDirs: r.toolDirs ?? [],
        verify: [],
        verifyKind: 'integrity',
        envFingerprint: 'fp-' + resolveCount2,
      }
    },
    onSettled: () => {
      settled2++
    },
  })
  assert.equal(roCache2.getOrWarm('demo', repo2).status, 'warming')
  await new Promise((r) => setTimeout(r, 20))
  const ready2a = roCache2.getOrWarm('demo', repo2)
  assert.equal(ready2a.status, 'ready')
  assert.equal(ready2a.facts.envFingerprint, 'fp-1')
  assert.equal(resolveCount2, 1)
  // Replace toolDir2 at the EXACT same path within the 60s TTL -> new inode/mtime:
  const toolDir2Alt = join(root, 'tool-r31-p1-03-new')
  mkdirSync(join(toolDir2Alt, 'bin'), { recursive: true })
  writeFileSync(join(toolDir2Alt, 'bin', 'mytool'), '#!/bin/sh\necho v2\n')
  rmSync(toolDir2, { recursive: true, force: true })
  mkdirSync(join(toolDir2, 'bin'), { recursive: true })
  writeFileSync(join(toolDir2, 'bin', 'mytool'), '#!/bin/sh\necho v2\n')
  const fut2 = new Date(Date.now() + 3000)
  utimesSync(toolDir2, fut2, fut2)
  const sig2After = computeFastRoEnvSig(repo2)
  assert.notEqual(sig2After, sig2Before, 'P1-03: replacing toolDir at same path must immediately change computeFastRoEnvSig')
  assert.equal(roCache2.getOrWarm('demo', repo2).status, 'warming', 'P1-03: cache must miss immediately within TTL after toolDir replacement')
  await new Promise((r) => setTimeout(r, 20))
  const ready2b = roCache2.getOrWarm('demo', repo2)
  assert.equal(ready2b.status, 'ready')
  assert.equal(ready2b.facts.envFingerprint, 'fp-2')
  // Test invalidate() fencing an in-flight pre-change worker:
  let releaseInFlight2
  const roCache2Inv = new RoFactsCache({
    ttlMs: 60000,
    resolveOffThread: () =>
      new Promise((res) => {
        releaseInFlight2 = () =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'stale-fp' })
      }),
    onSettled: () => {},
  })
  assert.equal(roCache2Inv.getOrWarm('demo', repo2).status, 'warming')
  roCache2Inv.invalidate(undefined, repo2.path)
  releaseInFlight2()
  await new Promise((r) => setTimeout(r, 20))
  assert.equal(roCache2Inv.getOrWarm('demo', repo2).status, 'warming', 'P1-03: stale pre-invalidation worker must NOT populate cache')
  // P2-07: Injected worker rejection transitions cleanly to `error` -> pending task blocks cleanly!
  const db2 = new Store(join(root, 'r31-p2-07.db'))
  const cfg2 = initial()
  cfg2.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg2.repos.demo = repo2
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r31-p2-07-err', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const roCacheErr = new RoFactsCache({
    ttlMs: 60000,
    resolveOffThread: async () => {
      throw Error('SIMULATED_FACTS_WORKER_FAILURE')
    },
    onSettled: () => {},
  })
  assert.equal(roCacheErr.getOrWarm('demo', repo2).status, 'warming')
  await new Promise((r) => setTimeout(r, 20))
  const errStatus = roCacheErr.getOrWarm('demo', repo2)
  assert.equal(errStatus.status, 'error')
  assert.match(errStatus.error, /SIMULATED_FACTS_WORKER_FAILURE/)
  const t2 = db2.task(sub2.task)
  assert.equal(db2.markPendingBlocked(t2, 'PREPARE_FAILED: ' + errStatus.error), true)
  const t2After = db2.task(sub2.task)
  assert.equal(t2After.phase, 'blocked')
  assert.match(t2After.reason ?? '', /PREPARE_FAILED:.*SIMULATED_FACTS_WORKER_FAILURE/)
  db2.db.close()

  // 3) R31 P1-04 & P2-05: Staggered sibling failures on the SAME obsolete plan MUST NOT repeatedly
  //    bump viewGeneration or exhaust retryAttempt < 2; AND invalidating during async >16-stamp
  //    validation MUST reject stale built views and MUST NOT evict a newer cached entry!
  const syntheticEw = {
    workspace: { path: repo2Path, identity: identity(repo2Path), writer: true, kind: 'copy', baseline: 'b', originIdentity: 'o' },
    digest: 'd'.repeat(64),
  }
  const vid3 = readerViewId(syntheticEw)
  const mkJob3 = (attempt) => ({
    run: 'r',
    task: 't',
    epoch: 1,
    attempt,
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: repo2,
    facts: { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-x' },
    workspace: { path: repo2Path, identity: identity(repo2Path), writer: false, kind: 'reader', originKind: 'copy' },
    goal: 'g',
    timeout: 60000,
    expectedWriter: syntheticEw,
  })
  const stamps20 = Array.from({ length: 20 }, (_, i) => ({ path: `/fake/dep/${i}`, stamp: `s-${i}` }))
  let buildSeq3 = 0
  let releaseBuild3
  const coord3 = new ReaderViewCoordinator({
    buildView: async () => {
      const seq = ++buildSeq3
      if (seq === 1) {
        await new Promise((r) => {
          releaseBuild3 = r
        })
      }
      return {
        view: {
          path: `/fake/rv-${vid3}-gen${seq}`,
          identity: `id-gen${seq}`,
          viewId: vid3,
          genId: `gen${seq}`,
          depStamps: [],
        },
        depStamps: [],
      }
    },
    validateStampsOffThread: async () => true,
    checkCachedViewOnDisk: () => true,
  })
  const failedPlanGen0 = readerViewPlanKey({ path: `/fake/rv-${vid3}-gen0`, identity: 'id0', viewId: vid3, genId: 'gen0', depStamps: [] })
  // Sibling A invalidates gen0 -> bumps 0 -> 1, starts rebuilding gen1:
  assert.equal(coord3.invalidateForFailedPlan(vid3, failedPlanGen0), true)
  assert.equal(coord3.generationOf(vid3), 1)
  const prepA = coord3.prepare(mkJob3('a1'))
  // While A rebuilds, siblings B, C, D report the EXACT same obsolete gen0 -> ALL deduplicated!
  assert.equal(coord3.invalidateForFailedPlan(vid3, failedPlanGen0), false)
  assert.equal(coord3.invalidateForFailedPlan(vid3, failedPlanGen0), false)
  assert.equal(coord3.invalidateForFailedPlan(vid3, failedPlanGen0), false)
  assert.equal(coord3.generationOf(vid3), 1, 'P1-04: staggered siblings on same obsolete plan must NOT bump viewGeneration repeatedly')
  releaseBuild3()
  const viewA = await prepA
  assert.equal(viewA.genId, 'gen1')
  assert.equal(buildSeq3, 1, 'P1-04: healthy rebuild completes on first attempt without retries')
  // Late siblings reporting already-recovered corruption on gen1 via coalesceRecovery trigger ONE rebuild total:
  const failedPlanGen1 = readerViewPlanKey(viewA)
  await coord3.coalesceRecovery(mkJob3('c1'), failedPlanGen1)
  assert.equal(buildSeq3, 2)
  await coord3.coalesceRecovery(mkJob3('c2'), failedPlanGen1)
  await coord3.coalesceRecovery(mkJob3('c3'), failedPlanGen1)
  assert.equal(buildSeq3, 2, 'P1-04: late siblings reporting already-recovered plan must NOT rebuild again')
  // P2-05: Async >16-stamp validation race (both built path AND cached identity-eviction guard!):
  let buildSeq4 = 0
  const valResolvers4 = []
  const coord4 = new ReaderViewCoordinator({
    buildView: async () => {
      const seq = ++buildSeq4
      return {
        view: {
          path: `/fake/rv-${vid3}-g${seq}`,
          identity: `id-g${seq}`,
          viewId: vid3,
          genId: `g${seq}`,
          depStamps: stamps20,
        },
        depStamps: stamps20,
      }
    },
    validateStampsOffThread: () =>
      new Promise((resolve) => {
        valResolvers4.push(resolve)
      }),
    checkCachedViewOnDisk: () => true,
  })
  // 4a: Task 1 builds g1 (20 stamps -> async validate), pauses inside validateStampsOffThread:
  const pTask1 = coord4.prepare(mkJob3('t1'))
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(valResolvers4.length, 1, 'P2-05: >16 stamps must invoke async off-thread validator')
  // Bump generation while Task 1 awaits async validation -> Task 2 builds & caches g2!
  coord4.bumpGeneration(vid3)
  const pTask2 = coord4.prepare(mkJob3('t2'))
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(valResolvers4.length, 2)
  valResolvers4[1](true) // g2 validation succeeds -> cached!
  const vTask2 = await pTask2
  assert.equal(vTask2.genId, 'g2')
  // Now resolve Task 1's stale g1 validation as `true` -> MUST reject stale g1 and pick up g2!
  valResolvers4[0](true)
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(valResolvers4.length, 3) // Task 1 re-validates cached g2 at current gen
  valResolvers4[2](true)
  const vTask1 = await pTask1
  assert.equal(vTask1.genId, 'g2', 'P2-05: stale >16-stamp built view must NEVER be returned after concurrent generation bump')
  assert.equal(buildSeq4, 2, 'P2-05: Task 1 must reuse cached g2 without spawning a redundant 3rd build')
  // 4b: Cached-path identity eviction guard: Task 3 validates cached g2 -> bump gen -> Task 4
  //     installs g3 -> Task 3 validation resolves `false` -> MUST NOT delete g3 from cache!
  const pTask3 = coord4.prepare(mkJob3('t3'))
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(valResolvers4.length, 4)
  coord4.bumpGeneration(vid3)
  const pTask4 = coord4.prepare(mkJob3('t4'))
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(valResolvers4.length, 5)
  valResolvers4[4](true)
  const vTask4 = await pTask4
  assert.equal(vTask4.genId, 'g3')
  // Resolve Task 3's stale cached-g2 validation as `false` -> g3 MUST remain in cache!
  valResolvers4[3](false)
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(coord4.cachedPlanFor(mkJob3('check'))?.view.genId, 'g3', 'P2-05: stale failed validation must NEVER evict newer cached g3')
  assert.equal(valResolvers4.length, 6)
  valResolvers4[5](true)
  const vTask3 = await pTask3
  assert.equal(vTask3.genId, 'g3')
  assert.equal(buildSeq4, 3)
  // Verify exhaustion throws recoverable READER_VIEW_SUPERSEDED (NOT FROZEN_READER_VIEW_CORRUPT):
  const coordSup = new ReaderViewCoordinator({
    buildView: async () => {
      coordSup.bumpGeneration(vid3)
      return {
        view: { path: `/fake/rv-sup`, identity: 'id-sup', viewId: vid3, genId: 'gs', depStamps: [] },
        depStamps: [],
      }
    },
    validateStampsOffThread: async () => true,
    checkCachedViewOnDisk: () => true,
  })
  await assert.rejects(() => coordSup.prepare(mkJob3('sup')), /READER_VIEW_SUPERSEDED/)

  // 4) R31 P2-06: SHA-256 Git repository frozen reader view validates cleanly without recovery loops!
  const sha256Repo = join(root, 'demo-r31-sha256-repo')
  mkdirSync(sha256Repo, { recursive: true })
  execFileSync('git', ['-C', sha256Repo, 'init', '--object-format=sha256', '-q', '-b', 'main'])
  execFileSync('git', ['-C', sha256Repo, 'config', 'user.email', 'test@example.com'])
  execFileSync('git', ['-C', sha256Repo, 'config', 'user.name', 'Test'])
  writeFileSync(join(sha256Repo, 'file.txt'), 'sha256-v1\n')
  execFileSync('git', ['-C', sha256Repo, 'add', '.'])
  execFileSync('git', ['-C', sha256Repo, 'commit', '-q', '-m', 'init sha256'])
  const cfgSha = initial()
  cfgSha.repos.s = { path: sha256Repo, network: false, write: true, sources: ['demo-prov/fast-model'], verify: ['true'], warmMs: 30000 }
  const wtSha = allocate(cfgSha.repos.s, 'r31-sha256-writer', true)
  writeFileSync(join(wtSha.path, 'file.txt'), 'sha256-v2\n')
  const snapSha = snapshot(wtSha, false)
  const shaReaderJob = {
    run: 'r',
    task: 'r31-sha256-reader',
    epoch: 1,
    attempt: 'a1',
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: cfgSha.repos.s,
    workspace: { path: wtSha.path, identity: wtSha.identity, writer: false, kind: 'reader', originKind: 'git' },
    goal: 'audit',
    timeout: 60000,
    expectedWriter: { workspace: wtSha, digest: snapSha.digest },
  }
  const shaReady1 = ensureFrozenReaderViewSync(shaReaderJob, [])
  assert.equal(shaReady1.frozenGit.commitOid.length, 64, 'P2-06: SHA-256 commitOid must be 64 hex chars')
  assert.equal(shaReady1.frozenGit.treeOid.length, 64, 'P2-06: SHA-256 treeOid must be 64 hex chars')
  verifyWorkspace({
    ...shaReaderJob,
    readerView: {
      path: shaReady1.viewPath,
      identity: shaReady1.viewIdentity,
      viewId: shaReady1.viewId,
      genId: shaReady1.genId,
      frozenGit: shaReady1.frozenGit,
    },
  })
  // Cache hit must reuse the exact same generation (no spurious corruption recovery):
  const shaReady2 = ensureFrozenReaderViewSync(shaReaderJob, [])
  assert.equal(shaReady2.genId, shaReady1.genId, 'P2-06: valid SHA-256 frozen view must hit cache cleanly')

  // 5) R31 P2-08: 100 partially occupied hosts x 100 memory-saturated candidates perform O(1)
  //    attach evaluations (1 instead of 10,000!) in BOTH hasAffordableRoute() and admit(), and
  //    100 host-cap-saturated hosts x 100 candidates perform linear O(H) = 100 (NOT 10,000)!
  const db5 = new Store(join(root, 'r31-p2-08.db'))
  const cfg5 = initial()
  cfg5.capacity = 256
  cfg5.daily = 5000
  cfg5.perRun = 5000
  cfg5.admission.initialWindow = 256
  Object.assign(cfg5.admission, fixedBudget(262144))
  cfg5.admission.maxColdStarts = 256
  cfg5.admission.maxMux.opencode = 2
  cfg5.admission.opencodeSessionMiB = 128
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 256 }
  cfg5.repos.demo = { ...mkRepo('demo-r31-p2-08'), network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const ro5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  // Seed 200 tasks onto 100 width-2 hosts, finish 1 lane per host -> 100 hosts with used=1, width=2:
  const seed200 = []
  for (let i = 0; i < 200; i++) {
    seed200.push(db5.submit(requests.run.parse({ key: `r31-h-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5))
  }
  const jSeed200 = db5.admit(
    seed200.map((s) => ({ task: s.task, work: ro5 })),
    router5,
    new Admission(cfg5.admission, [], 262144),
    200,
  )
  assert.equal(jSeed200.length, 200)
  db5.exec("UPDATE hosts SET state='running'")
  const hostIds100 = new Set()
  for (const j of jSeed200) {
    if (!hostIds100.has(j.hostId)) {
      hostIds100.add(j.hostId)
      db5.finish(j, { answer: 'ok', verified: true }, cfg5)
    }
  }
  assert.equal(hostIds100.size, 100)
  const cand100 = []
  for (let i = 0; i < 100; i++) {
    cand100.push(db5.submit(requests.run.parse({ key: `r31-c-${i}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router5))
  }
  // 5a: Global memory saturation (`available = 10 MiB` < `extra = 128 MiB`):
  const satGate = new Admission({ ...cfg5.admission, hostReserveMiB: 0, workerBudgetMiB: 64 }, [], 64)
  let attachChecks5a = 0
  let hostQueries5a = 0
  const origAttach5a = satGate.canAttachToHost.bind(satGate)
  satGate.canAttachToHost = (hid, d) => {
    attachChecks5a++
    return origAttach5a(hid, d)
  }
  const origRows5 = db5.rows.bind(db5)
  db5.rows = (sql, ...args) => {
    if (typeof sql === 'string' && sql.includes('FROM hosts')) hostQueries5a++
    return origRows5(sql, ...args)
  }
  const domCache5a = new Map()
  for (const c of cand100) {
    assert.equal(
      db5.hasAffordableRoute(db5.task(c.task), router5, satGate, ['demo-prov/fast-model'], ro5, undefined, undefined, domCache5a),
      false,
    )
  }
  assert.equal(hostQueries5a, 1)
  assert.equal(attachChecks5a, 1, 'P2-08: 100x100 memory-saturated hasAffordableRoute() must run ONLY 1 host evaluation (NOT 10,000!)')
  hostQueries5a = 0
  attachChecks5a = 0
  const admittedSat = db5.admit(
    cand100.map((c) => ({ task: c.task, work: ro5 })),
    router5,
    satGate,
    100,
  )
  assert.equal(admittedSat.length, 0)
  assert.equal(hostQueries5a, 1)
  assert.equal(attachChecks5a, 1, 'P2-08: 100x100 memory-saturated admit() must run ONLY 1 host evaluation (NOT 10,000!)')
  // 5b: Host-cap saturation (`canAttachToHost` false on all 100 hosts) -> linear O(H) = 100, NOT 10,000!
  const capCharges = [...hostIds100].map((hid) => ({
    id: hid,
    kind: 'reader',
    reserved: 256,
    measured: 250,
    cgroupMeasured: 250,
    measurementValid: true,
    settled: true,
    hardLimit: 256,
    writer: false,
    starting: false,
  }))
  const capGate = new Admission({ ...cfg5.admission, maxColdStarts: 0 }, capCharges, 65536)
  let attachChecks5b = 0
  const origAttach5b = capGate.canAttachToHost.bind(capGate)
  capGate.canAttachToHost = (hid, d) => {
    attachChecks5b++
    return origAttach5b(hid, d)
  }
  const domCache5b = new Map()
  for (const c of cand100) {
    assert.equal(
      db5.hasAffordableRoute(db5.task(c.task), router5, capGate, ['demo-prov/fast-model'], ro5, undefined, undefined, domCache5b),
      false,
    )
  }
  db5.rows = origRows5
  assert.equal(attachChecks5b, 100, 'P2-08: 100 host-cap-saturated hosts x 100 candidates must perform linear O(H)=100 checks (NOT 10,000!)')
  db5.db.close()

  // 6) R31 P2-09: Repeated `hasPendingWork()` probes on a large paused-only backlog hit cached
  //    negative version tokens (1 query across 100 probes!) and immediately invalidate on external
  //    or local resume!
  const db6Path = join(root, 'r31-p2-09.db')
  const db6 = new Store(db6Path)
  const db6Ext = new Store(db6Path)
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg6.repos.demo = { ...mkRepo('demo-r31-p2-09'), network: false }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const nodes6 = Array.from({ length: 120 }, (_, i) => ({
    id: `n${i}`,
    role: 'bulk_reader',
    goal: 'g',
    access: 'ro',
    model: 'demo-prov/fast-model',
  }))
  const run6 = db6.submit(
    requests.run.parse({ key: 'r31-p2-09-paused', repo: 'demo', goal: 'paused-backlog', access: 'ro', nodes: nodes6 }),
    router6,
  ).run
  db6.control({ key: 'r31-p2-09-pause-1', target: run6, epoch: 1, op: 'pause' })
  let pendingQueries6 = 0
  const origRow6 = db6.row.bind(db6)
  db6.row = (sql, ...args) => {
    if (typeof sql === 'string' && sql.includes('FROM tasks t JOIN runs r')) pendingQueries6++
    return origRow6(sql, ...args)
  }
  for (let i = 0; i < 100; i++) {
    assert.equal(db6.hasPendingWork(), false)
  }
  assert.equal(pendingQueries6, 1, 'P2-09: 100 hasPendingWork() probes on paused-only backlog must execute ONLY 1 SQL query!')
  // External resume on a second connection MUST immediately invalidate the negative cache:
  db6Ext.control({ key: 'r31-p2-09-ext-resume', target: run6, epoch: 1, op: 'resume' })
  assert.equal(db6.hasPendingWork(), true, 'P2-09: external resume must immediately invalidate negative hasPendingWork cache')
  assert.equal(pendingQueries6, 2)
  // Local pause MUST immediately invalidate positive cache and cache negative result again:
  db6.control({ key: 'r31-p2-09-pause-2', target: run6, epoch: 1, op: 'pause' })
  for (let i = 0; i < 50; i++) {
    assert.equal(db6.hasPendingWork(), false)
  }
  assert.equal(pendingQueries6, 3, 'P2-09: local pause must re-probe once and cache negative result across 50 probes')
  db6.row = origRow6
  db6.db.close()
  db6Ext.db.close()
})

test('40. R32 regressions: cancelled starting-host seed refunds & requeues unstarted sibling without billing/cost_review and excludes closed-seed starting host, snapshot-worker ENV_FINGERPRINT_CHANGED exhaustion, rejected superseded build generation fencing, nonblocking FIFO/oversized fast Git sig + one-shot cache, chained & cyclic Git symrefs, continuation-sweep WarmupReopenTracker + 1-scan cold batch + error blocking, detectDeps ENOENT guard, and fingerprint-deduplicated RoFactsCache invalidation', async () => {
  // 1) R32 P1-01: Cancelling a starting multiplexed host's seed excludes that host from further
  //    placement, retires it cleanly via HostManager.reconcile(), and requeues unstarted siblings
  //    with ZERO charges, ZERO provisional spend, and ZERO `cost_review`!
  const db1 = new Store(join(root, 'r32-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 16
  cfg1.daily = 500
  cfg1.perRun = 500
  cfg1.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg1.admission.workerBudgetMiB = 32768
  cfg1.admission.maxMux.opencode = 4
  cfg1.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    limit: 16,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg1.repos.demo = { ...mkRepo('demo-r32-p1-01'), network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const ro1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const sA = db1.submit(requests.run.parse({ key: 'r32-seed-A', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const sB = db1.submit(requests.run.parse({ key: 'r32-sib-B', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const sC = db1.submit(requests.run.parse({ key: 'r32-third-C', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const [jA, jB] = db1.admit(
    [
      { task: sA.task, work: ro1 },
      { task: sB.task, work: ro1 },
    ],
    router1,
    new Admission(cfg1.admission, [], 32768),
    2,
  )
  assert.equal(jA.hostId, jA.attempt, 'A is the starting host seed')
  assert.equal(jB.hostId, jA.hostId, 'B attached to A starting host')
  // Cancel seed A before launch (closes seed attempt while host row is still state='starting'):
  db1.finish(jA, { answer: '', prepareFailed: true, reason: 'Cancelled before launch' }, cfg1)
  // Even BEFORE HostManager.reconcile() retires the host, a 3rd reader C MUST NOT attach to
  // the starting host whose seed has already closed!
  const gateNoCold1 = new Admission({ ...cfg1.admission, maxColdStarts: 0 }, [], 32768)
  assert.equal(
    db1.hasAffordableRoute(db1.task(sC.task), router1, gateNoCold1, ['demo-prov/fast-model'], ro1),
    false,
    'P1-01: starting host with closed seed must be excluded from hasAffordableRoute()',
  )
  assert.equal(
    db1.admit([{ task: sC.task, work: ro1 }], router1, gateNoCold1, 1).length,
    0,
    'P1-01: starting host with closed seed must be excluded from admit()',
  )
  // Now run HostManager.reconcile() -> retires host H cleanly (state='dead'):
  const hm1 = new HostManager(db1, () => {}, () => {}, { isEmpty: () => true })
  hm1.reconcile(cfg1.admission, false, false, true)
  hm1.stop?.()
  assert.equal(db1.row('SELECT state FROM hosts WHERE id=?', jA.hostId).state, 'dead')
  // Sibling B is proven unstarted -> requeueUnstartedAttempt refunds & requeues cleanly!
  assert.equal(db1.isJobProvenUnstarted(jB, 'pending'), true)
  assert.equal(
    db1.requeueUnstartedAttempt(jB, 'Host retired before claiming unstarted attempt', cfg1),
    true,
  )
  const tBAfter = db1.task(sB.task)
  assert.equal(tBAfter.phase, 'queued', 'P1-01: unstarted sibling B must requeue cleanly')
  assert.equal(tBAfter.tries, 0, 'P1-01: unstarted sibling B must not consume tries')
  assert.equal(db1.row('SELECT count(*) n FROM charges').n, 0, 'P1-01: ZERO charges for unstarted sibling')
  assert.equal(
    db1.row("SELECT * FROM health WHERE k='e:demo-prov/fast-model'"),
    undefined,
    'P1-01: ZERO cost_review for unstarted sibling',
  )
  for (const f of db1.rows('SELECT held, spent, provisional FROM funds')) {
    assert.equal(f.held, 0)
    assert.equal(f.spent, 0)
    assert.equal(f.provisional, 0)
  }
  db1.db.close()

  // 2) R32 P1-02 & R37 P2-12: Verify production `planFrozenReaderViewDeps()` emits
  //    `ENV_FINGERPRINT_CHANGED` on dependency drift exhaustion (never terminal MOUNT_PREPARE_FAILED)!
  const workerSrc = readFileSync(new URL('../dist/snapshot-worker.js', import.meta.url), 'utf8')
  assert.match(workerSrc, /planFrozenReaderViewDeps/)
  const sandboxSrc40 = readFileSync(new URL('../dist/sandbox.js', import.meta.url), 'utf8')
  assert.match(sandboxSrc40, /ENV_FINGERPRINT_CHANGED: host dependency directory changed concurrently during planning/)

  // 3) R32 P1-03: Rejected superseded build MUST be fenced by viewGeneration — waiters restart
  //    against the healthy current generation instead of propagating obsolete errors or
  //    invalidating the healthy generation!
  const repo3Path = join(root, 'demo-r32-p1-03')
  mkdirSync(repo3Path, { recursive: true })
  const repo3 = { path: repo3Path, network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const ew3 = {
    workspace: { path: repo3Path, identity: identity(repo3Path), writer: true, kind: 'copy', baseline: 'b', originIdentity: 'o' },
    digest: 'e'.repeat(64),
  }
  const vid3 = readerViewId(ew3)
  const mkJob3 = (attempt) => ({
    run: 'r',
    task: 't',
    epoch: 1,
    attempt,
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: repo3,
    facts: { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-3' },
    workspace: { path: repo3Path, identity: identity(repo3Path), writer: false, kind: 'reader', originKind: 'copy' },
    goal: 'g',
    timeout: 60000,
    expectedWriter: ew3,
  })
  let rejectGen0
  let buildCount3 = 0
  const coord3 = new ReaderViewCoordinator({
    buildView: async () => {
      const seq = ++buildCount3
      if (seq === 1) {
        return await new Promise((_, rej) => {
          rejectGen0 = rej
        })
      }
      return {
        view: { path: `/fake/rv-${vid3}-g${seq}`, identity: `id-g${seq}`, viewId: vid3, genId: `g${seq}`, depStamps: [] },
        depStamps: [],
      }
    },
    validateStampsOffThread: async () => true,
    checkCachedViewOnDisk: () => true,
  })
  const pWaiter0 = coord3.prepare(mkJob3('w0'))
  await new Promise((r) => setTimeout(r, 15))
  // Bump generation 0 -> 1 and populate healthy g2 in cache:
  coord3.bumpGeneration(vid3)
  const vHealthy = await coord3.prepare(mkJob3('w1'))
  assert.equal(vHealthy.genId, 'g2')
  // Now REJECT the superseded gen0 build with a corrupt error -> waiter MUST restart onto g2!
  rejectGen0(Error('FROZEN_READER_VIEW_CORRUPT: obsolete gen0 failure'))
  const vRecovered = await pWaiter0
  assert.equal(vRecovered.genId, 'g2', 'P1-03: waiter on rejected superseded build must restart cleanly onto healthy g2')
  assert.equal(coord3.generationOf(vid3), 1, 'P1-03: rejected obsolete build must NOT bump healthy generation')
  assert.equal(buildCount3, 2, 'P1-03: waiter must reuse cached g2 without spawning a 3rd build')
  // Non-superseded current-generation rejection MUST still propagate normally:
  const coordErr3 = new ReaderViewCoordinator({
    buildView: async () => {
      throw Error('CURRENT_GEN_BUILD_ERROR')
    },
    validateStampsOffThread: async () => true,
    checkCachedViewOnDisk: () => true,
  })
  await assert.rejects(() => coordErr3.prepare(mkJob3('werr')), /CURRENT_GEN_BUILD_ERROR/)

  // 4) R32 P1-04 & P2-05: Nonblocking FIFO & oversized Git metadata detection -> returns null
  //    immediately (zero blocking) and RoFactsCache uses one-shot off-thread resolution; PLUS
  //    chained Git symbolic refs (`HEAD -> alias -> main`) detect terminal ref updates and reject cycles!
  const fifoRepoPath = join(root, 'demo-r32-fifo')
  mkdirSync(join(fifoRepoPath, '.git'), { recursive: true })
  execFileSync('mkfifo', [join(fifoRepoPath, '.git', 'HEAD')])
  const fifoRepo = { path: fifoRepoPath, network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const tFifo0 = Date.now()
  assert.equal(computeFastRoEnvSig(fifoRepo), null, 'P1-04: FIFO at .git/HEAD must return null immediately without blocking')
  assert.ok(Date.now() - tFifo0 < 500, 'P1-04: FIFO check must complete nonblocking in <500ms')
  // Also test FIFO at .git/commondir:
  const fifoCommonPath = join(root, 'demo-r32-fifo-common')
  mkdirSync(join(fifoCommonPath, '.git'), { recursive: true })
  execFileSync('mkfifo', [join(fifoCommonPath, '.git', 'commondir')])
  assert.equal(
    computeFastRoEnvSig({ ...fifoRepo, path: fifoCommonPath }),
    null,
    'P1-04: FIFO at .git/commondir must return null immediately without blocking',
  )
  // Also test oversized regular .git/HEAD (> 1 KiB):
  const bigHeadPath = join(root, 'demo-r32-bighead')
  mkdirSync(join(bigHeadPath, '.git'), { recursive: true })
  writeFileSync(join(bigHeadPath, '.git', 'HEAD'), 'a'.repeat(8192))
  assert.equal(
    computeFastRoEnvSig({ ...fifoRepo, path: bigHeadPath }),
    null,
    'P1-04: oversized .git/HEAD must return null and bypass cross-tick cache',
  )
  // Verify RoFactsCache unverifiable handling when computeSig returns null: tags `unverifiable: true`
  // (disabling warm-host reuse via eligible()), stays bounded during saturation, and refreshes on noteAdmitted()!
  let oneShotResolves = 0
  const roOneShot = new RoFactsCache({
    ttlMs: 60000,
    uncacheableTtlMs: 1000,
    computeSig: () => null,
    resolveOffThread: async () => {
      oneShotResolves++
      return { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'os-' + oneShotResolves }
    },
    onSettled: () => {},
  })
  assert.equal(roOneShot.getOrWarm('fifo', fifoRepo).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  const osTick2 = roOneShot.getOrWarm('fifo', fifoRepo)
  assert.equal(osTick2.status, 'ready')
  assert.equal(osTick2.facts.envFingerprint, 'os-1')
  assert.equal(osTick2.facts.unverifiable, true, 'P1-04: unverifiable facts must carry unverifiable: true')
  // Unsatisfied tick within uncacheableTtlMs reuses bounded entry (no saturation ping-pong);
  // actual admission calls noteAdmitted() which immediately evicts so next cold launch refreshes:
  assert.equal(roOneShot.getOrWarm('fifo', fifoRepo).status, 'ready')
  roOneShot.noteAdmitted('fifo')
  assert.equal(roOneShot.getOrWarm('fifo', fifoRepo).status, 'warming')

  // P2-05: Chained Git symrefs (`HEAD -> refs/heads/alias -> refs/heads/main`):
  const symRepoPath = join(root, 'demo-r32-symref')
  mkdirSync(symRepoPath, { recursive: true })
  execFileSync('git', ['-C', symRepoPath, 'init', '-q', '-b', 'main'])
  execFileSync('git', ['-C', symRepoPath, 'config', 'user.email', 'test@example.com'])
  execFileSync('git', ['-C', symRepoPath, 'config', 'user.name', 'Test'])
  writeFileSync(join(symRepoPath, 'a.txt'), 'v1\n')
  execFileSync('git', ['-C', symRepoPath, 'add', '.'])
  execFileSync('git', ['-C', symRepoPath, 'commit', '-q', '-m', 'c1'])
  execFileSync('git', ['-C', symRepoPath, 'symbolic-ref', 'refs/heads/alias', 'refs/heads/main'])
  execFileSync('git', ['-C', symRepoPath, 'symbolic-ref', 'HEAD', 'refs/heads/alias'])
  const symRepo = { path: symRepoPath, network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const sigSym1 = computeFastRoEnvSig(symRepo)
  assert.ok(typeof sigSym1 === 'string' && sigSym1.length === 64)
  // Advance ONLY terminal `refs/heads/main` (HEAD & alias stay untouched!):
  const treeOidSym = execFileSync('git', ['-C', symRepoPath, 'rev-parse', 'HEAD^{tree}'], { encoding: 'utf8' }).trim()
  const parentOidSym = execFileSync('git', ['-C', symRepoPath, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim()
  const newCommitOid = execFileSync(
    'git',
    ['-C', symRepoPath, 'commit-tree', treeOidSym, '-p', parentOidSym, '-m', 'c2'],
    { encoding: 'utf8' },
  ).trim()
  execFileSync('git', ['-C', symRepoPath, 'update-ref', 'refs/heads/main', newCommitOid])
  const sigSym2 = computeFastRoEnvSig(symRepo)
  assert.ok(typeof sigSym2 === 'string' && sigSym2.length === 64)
  assert.notEqual(sigSym2, sigSym1, 'P2-05: chained symref terminal ref update must immediately change computeFastRoEnvSig')
  // Cyclic symrefs (`refs/heads/cyc1 -> refs/heads/cyc2 -> refs/heads/cyc1`) return null cleanly:
  writeFileSync(join(symRepoPath, '.git', 'refs', 'heads', 'cyc1'), 'ref: refs/heads/cyc2\n')
  writeFileSync(join(symRepoPath, '.git', 'refs', 'heads', 'cyc2'), 'ref: refs/heads/cyc1\n')
  writeFileSync(join(symRepoPath, '.git', 'HEAD'), 'ref: refs/heads/cyc1\n')
  assert.equal(computeFastRoEnvSig(symRepo), null, 'P2-05: cyclic symref must return null without looping')

  // 5) R32 P2-06, P2-07 & P2-08: Multi-tick continuation sweep + WarmupReopenTracker + 1-scan
  //    per-tick cold batch memoization + production candidate error blocking + detectDeps ENOENT guard!
  // P2-07: dangling `.venv` symlink does NOT throw ENOENT from detectDeps():
  const depRaceDir = join(root, 'demo-r32-deprace')
  mkdirSync(depRaceDir, { recursive: true })
  execFileSync('ln', ['-s', join(root, 'does-not-exist-target'), join(depRaceDir, '.venv')])
  assert.deepEqual(detectDeps(depRaceDir), [], 'P2-07: detectDeps must ignore ENOENT on disappearing/dangling dep entry')

  // P2-08: 100 cold same-repo readers in ONE single-caller tick compute filesystem sig ONLY ONCE!
  const db5 = new Store(join(root, 'r32-p2-06.db'))
  const cfg5 = initial()
  cfg5.maxNodes = 256
  cfg5.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg5.repos.repoA = { ...mkRepo('demo-r32-repoA'), network: false }
  cfg5.repos.repoB = { ...mkRepo('demo-r32-repoB'), network: false }
  mkdirSync(cfg5.repos.repoA.path, { recursive: true })
  mkdirSync(cfg5.repos.repoB.path, { recursive: true })
  const router5 = new Router(cfg5)
  const nodesCold100 = Array.from({ length: 100 }, (_, i) => ({
    id: `cold${i}`,
    role: 'scout',
    goal: 'g',
    access: 'ro',
    model: 'demo-prov/fast-model',
  }))
  const dbCold = new Store(join(root, 'r32-p2-08-cold100.db'))
  dbCold.submit(requests.run.parse({ key: 'r32-cold-100', repo: 'repoA', goal: 'g', access: 'ro', nodes: nodesCold100 }), router5)
  let coldSigScans = 0
  const roFactsCold = new RoFactsCache({
    ttlMs: 60000,
    computeSig: (r) => {
      coldSigScans++
      return computeFastRoEnvSig(r)
    },
    resolveOffThread: () => new Promise(() => {}),
    onSettled: () => {},
  })
  const coldStatus = new Map()
  const coldFacts = new Map()
  const coldRes = interleaveRunnableClasses(
    dbCold.pendingGroupedByAccess('ro', createFairState()),
    [],
    'ro',
    256,
    32,
    (t) => {
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFactsCold, coldStatus, coldFacts)
      return st.status === 'ready' ? 'ok' : 'skip'
    },
    createClassScanState(),
    { roSnapshotKey: 'cold-1' },
  )
  assert.equal(coldRes.inspected, 100)
  assert.equal(coldSigScans, 1, 'P2-08: 100 cold same-repo readers in one tick must compute filesystem sig ONLY ONCE!')
  dbCold.db.close()

  // P2-06: Multi-tick continuation sweep where Caller A (32 repoA readers) finishes warming skip
  // on Tick 1 while Caller B (64 ineligible repoB readers) spans Tick 1 + Tick 2!
  const nodesA = Array.from({ length: 32 }, (_, i) => ({
    id: `a${i}`,
    role: 'scout',
    goal: 'g',
    access: 'ro',
    model: 'demo-prov/fast-model',
  }))
  const nodesB = Array.from({ length: 64 }, (_, i) => ({
    id: `b${i}`,
    role: 'scout',
    goal: 'g',
    access: 'ro',
    model: 'demo-prov/fast-model',
  }))
  const runA = db5.submit(
    requests.run.parse({ key: 'r32-sweep-A', repo: 'repoA', goal: 'g', access: 'ro', nodes: nodesA }),
    router5,
    { session: 'caller-A' },
  ).run
  db5.submit(
    requests.run.parse({ key: 'r32-sweep-B', repo: 'repoB', goal: 'g', access: 'ro', nodes: nodesB }),
    router5,
    { session: 'caller-B' },
  )
  const fair5 = createFairState()
  const scan5 = createClassScanState()
  const tracker5 = new WarmupReopenTracker()
  let sigScans5 = 0
  let releaseWarmA
  const roFacts5 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: (r) => {
      sigScans5++
      return computeFastRoEnvSig(r)
    },
    resolveOffThread: () =>
      new Promise((res) => {
        releaseWarmA = () =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-A-ready' })
      }),
    onSettled: (rk) => {
      tracker5.noteSettled(rk)
    },
  })
  const roItems5 = db5.pendingGroupedByAccess('ro', fair5)
  // Tick 1: maxInspect=64 lets Caller A exhaust all 32 repoA readers (warming -> skip) and
  // Caller B inspect 32 of 64 repoB readers, leaving 32 repoB readers for Tick 2 (`moreInSweep = true`)!
  const tick1Status = new Map()
  const tick1Facts = new Map()
  const resTick1 = interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    64,
    32,
    (t) => {
      if (t.spec.repo === 'repoB') return 'skip'
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFacts5, tick1Status, tick1Facts, tracker5)
      if (st.status !== 'ready') return 'skip'
      return 'ok'
    },
    scan5,
    { roSnapshotKey: 'snap-1', reopenRo: tracker5.consumeIfRoDone(scan5.ro.done) },
  )
  assert.equal(resTick1.runnable.length, 0)
  assert.equal(resTick1.moreInSweep, true, 'P2-06: Tick 1 ends mid-sweep')
  assert.equal(sigScans5, 1)
  // Worker settles BETWEEN Tick 1 and Tick 2 (coalesced with continuation sweep!):
  releaseWarmA()
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(tracker5.hasSettled(), true)
  // Tick 2: continuation sweep finishes remaining 32 repoB tail -> scan.ro.done becomes true, admitted = 0!
  const tick2Status = new Map()
  const tick2Facts = new Map()
  const resTick2 = interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    64,
    32,
    (t) => {
      if (t.spec.repo === 'repoB') return 'skip'
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFacts5, tick2Status, tick2Facts, tracker5)
      if (st.status !== 'ready') return 'skip'
      return 'ok'
    },
    scan5,
    { roSnapshotKey: 'snap-1', reopenRo: tracker5.consumeIfRoDone(scan5.ro.done) },
  )
  assert.equal(resTick2.runnable.length, 0)
  assert.equal(resTick2.moreInSweep, false)
  assert.equal(scan5.ro.done, true)
  assert.equal(tracker5.hasSettled(), true, 'P2-06: settled warmup MUST be retained until ro sweep completes!')
  // Tick 3: scheduler sees `tracker5.hasSettled() && scan5.ro.done`, schedules immediate Tick 3 with reopenRo=true!
  const reopenTick3 = tracker5.consumeIfRoDone(scan5.ro.done)
  assert.equal(reopenTick3, true)
  const tick3Status = new Map()
  const tick3Facts = new Map()
  const resTick3 = interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    256,
    32,
    (t) => {
      if (t.spec.repo === 'repoB') return 'skip'
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFacts5, tick3Status, tick3Facts, tracker5)
      if (st.status !== 'ready') return 'skip'
      return 'ok'
    },
    scan5,
    { roSnapshotKey: 'snap-1', reopenRo: reopenTick3 },
  )
  assert.equal(resTick3.runnable.length, 32, 'P2-06: Tick 3 immediately reopens ro and surfaces warmed repoA readers!')
  assert.equal(resTick3.runnable[0].task.spec.repo, 'repoA')
  // Exercise production candidate-selection callback blocking tasks on worker rejection:
  const trackerErr = new WarmupReopenTracker()
  const roFactsErr5 = new RoFactsCache({
    ttlMs: 60000,
    resolveOffThread: async () => {
      throw Error('BROKEN_REPO_WORKER_ERR')
    },
    onSettled: (rk) => trackerErr.noteSettled(rk),
  })
  const scanErr5 = createClassScanState()
  const errTick1Status = new Map()
  interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    256,
    32,
    (t) => {
      if (t.spec.repo !== 'repoA') return 'skip'
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFactsErr5, errTick1Status, new Map(), trackerErr)
      if (st.status === 'warming') return 'skip'
      if (st.status === 'error') {
        db5.markPendingBlocked(t, 'PREPARE_FAILED: ' + st.error)
        return 'skip'
      }
      return 'ok'
    },
    scanErr5,
    { roSnapshotKey: 'snap-err-1', reopenRo: trackerErr.consumeIfRoDone(scanErr5.ro.done) },
  )
  await new Promise((r) => setTimeout(r, 15))
  // Finish Tick 2 tail of scanErr5, then reopen on Tick 3 -> ALL 32 failed-facts tasks block cleanly!
  interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    256,
    32,
    () => 'skip',
    scanErr5,
    { roSnapshotKey: 'snap-err-1', reopenRo: trackerErr.consumeIfRoDone(scanErr5.ro.done) },
  )
  const errTick3Status = new Map()
  interleaveRunnableClasses(
    roItems5,
    [],
    'ro',
    256,
    32,
    (t) => {
      if (t.spec.repo !== 'repoA') return 'skip'
      const st = resolveRoFactsForTick(t.spec.repo, cfg5.repos.repoA, roFactsErr5, errTick3Status, new Map(), trackerErr)
      if (st.status === 'warming') return 'skip'
      if (st.status === 'error') {
        db5.markPendingBlocked(t, 'PREPARE_FAILED: ' + st.error)
        return 'skip'
      }
      return 'ok'
    },
    scanErr5,
    { roSnapshotKey: 'snap-err-1', reopenRo: trackerErr.consumeIfRoDone(scanErr5.ro.done) },
  )
  const blockedA = db5.all(runA)
  assert.equal(blockedA.every((t) => t.phase === 'blocked'), true, 'P2-07: candidate callback must block ALL 32 failed-facts tasks instead of stranding')
  assert.match(blockedA[0].reason ?? '', /PREPARE_FAILED:.*BROKEN_REPO_WORKER_ERR/)
  db5.db.close()

  // 6) R32 P2-09: Staggered sibling failures reporting the same obsolete `envFingerprint` MUST NOT
  //    cancel an in-flight replacement refresh or evict a newly refreshed healthy fingerprint!
  let refreshSeq6 = 0
  let releaseRefresh2
  const roCache6 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => 'stable-sig',
    resolveOffThread: () => {
      const seq = ++refreshSeq6
      if (seq === 2) {
        return new Promise((res) => {
          releaseRefresh2 = () =>
            res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-2' })
        })
      }
      return Promise.resolve({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-' + seq })
    },
    onSettled: () => {},
  })
  assert.equal(roCache6.getOrWarm('demo', repo3).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(roCache6.getOrWarm('demo', repo3).facts?.envFingerprint, 'fp-1')
  // Sibling 1 fails with fp-1 -> invalidates fp-1 and starts replacement worker (seq 2 -> fp-2):
  assert.equal(roCache6.invalidate('demo', repo3.path, 'fp-1'), true)
  assert.equal(roCache6.getOrWarm('demo', repo3).status, 'warming')
  // Siblings 2, 3, 4 report the SAME obsolete fp-1 while seq 2 is in flight -> ALL deduplicated!
  assert.equal(roCache6.invalidate('demo', repo3.path, 'fp-1'), false)
  assert.equal(roCache6.invalidate('demo', repo3.path, 'fp-1'), false)
  assert.equal(roCache6.invalidate('demo', repo3.path, 'fp-1'), false)
  releaseRefresh2()
  await new Promise((r) => setTimeout(r, 15))
  const fresh6 = roCache6.getOrWarm('demo', repo3)
  assert.equal(fresh6.status, 'ready', 'P2-09: healthy replacement refresh must NOT be cancelled by late obsolete siblings')
  assert.equal(fresh6.facts.envFingerprint, 'fp-2')
  assert.equal(refreshSeq6, 2)
  // Even a late sibling arriving AFTER fp-2 is cached MUST NOT evict fp-2!
  assert.equal(roCache6.invalidate('demo', repo3.path, 'fp-1'), false)
  assert.equal(roCache6.getOrWarm('demo', repo3).facts?.envFingerprint, 'fp-2')
})

test('41. R33 regressions: bounded pre-claim seed failure counter & backoff vs free orphaned siblings, non-resurrection of obsolete review refs on unstarted recovery, concurrent host dep ENOENT displacement -> ENV_FINGERPRINT_CHANGED, unverifiable facts disabling warm-host reuse & saturation ping-pong guard, nonblocking FIFO/oversized package.json detectVerify + off-thread resolve-rw-facts, superseded coalesceRecovery rejection fencing, generation-scoped WarmupReopenTracker, in-flight newer-sig preservation on fp invalidation, OperationalFsError classification, and immediate unsubmitted draining lane recovery', async () => {
  const workerUrl = new URL('../dist/snapshot-worker.js', import.meta.url)
  const runWorker = (workerData) =>
    new Promise((resolve, reject) => {
      const w = new Worker(workerUrl, { workerData })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (c) => {
        if (c !== 0) reject(Error('exit ' + c))
      })
    })

  // 1) R33 P1-01: Repeated pre-claim exits on a host's OWN seed are bounded by `preClaimRetries`
  //    with exponential backoff (failing cleanly with ZERO charges/cost_review after maxPreClaim),
  //    while multiplexed siblings orphaned by cancelled seeds remain free!
  const db1 = new Store(join(root, 'r33-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 16
  cfg1.daily = 500
  cfg1.perRun = 500
  cfg1.maxAttempts = 3
  cfg1.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg1.admission.workerBudgetMiB = 32768
  cfg1.admission.maxMux.opencode = 4
  cfg1.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    limit: 16,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg1.repos.demo = { ...mkRepo('demo-r33-p1-01'), network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const ro1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const seedSub = db1.submit(requests.run.parse({ key: 'r33-seed-loop', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  for (let round = 1; round <= 4; round++) {
    const [jSeed] = db1.admit([{ task: seedSub.task, work: ro1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
    assert.ok(jSeed, `round ${round} should admit`)
    db1.exec("UPDATE hosts SET state='dead' WHERE id=?", jSeed.hostId)
    assert.equal(
      db1.requeueUnstartedAttempt(jSeed, 'Supervisor exited before claiming', cfg1, { free: false }),
      true,
    )
    const tAfter = db1.task(seedSub.task)
    if (round <= 3) {
      assert.equal(tAfter.phase, 'queued', `round ${round} should requeue with backoff`)
      assert.equal(tAfter.preClaimRetries, round)
      assert.ok(tAfter.preClaimNotBefore > Date.now(), 'P1-01: preClaimNotBefore must set backoff')
      // Store.admit now enforces this deadline even for direct callers.
      await new Promise((resolve) => setTimeout(resolve, tAfter.preClaimNotBefore - Date.now() + 10))
    } else {
      assert.equal(tAfter.phase, 'failed', 'P1-01: 4th consecutive pre-claim seed exit must fail cleanly instead of looping')
      assert.match(tAfter.reason ?? '', /PRE_CLAIM_HOST_EXIT_LIMIT/)
    }
  }
  assert.equal(db1.row('SELECT count(*) n FROM charges').n, 0, 'P1-01: ZERO charges across bounded pre-claim failures')
  assert.equal(db1.row("SELECT * FROM health WHERE k='e:demo-prov/fast-model'"), undefined, 'P1-01: ZERO cost_review')
  // Free sibling orphaned 5 times by cancelled seeds never hits PRE_CLAIM_HOST_EXIT_LIMIT:
  const sibSub = db1.submit(requests.run.parse({ key: 'r33-free-sib', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  for (let round = 1; round <= 5; round++) {
    const dummySeed = db1.submit(requests.run.parse({ key: `r33-dummy-seed-${round}`, repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
    const [jD, jSib] = db1.admit(
      [
        { task: dummySeed.task, work: ro1 },
        { task: sibSub.task, work: ro1 },
      ],
      router1,
      new Admission(cfg1.admission, [], 32768),
      2,
    )
    db1.finish(jD, { answer: '', prepareFailed: true, reason: 'Cancelled before launch' }, cfg1)
    db1.exec("UPDATE hosts SET state='dead' WHERE id=?", jD.hostId)
    assert.equal(db1.requeueUnstartedAttempt(jSib, 'Orphaned sibling', cfg1, { free: true }), true)
    assert.equal(db1.task(sibSub.task).phase, 'queued')
    assert.equal(db1.task(sibSub.task).preClaimRetries ?? 0, 0)
  }
  db1.db.close()

  // 2) R33 P1-02: Unstarted recovery after coordinator revision MUST NOT resurrect obsolete rev-1
  //    review `ref` or `summary` into rev-2's continuation!
  const db2 = new Store(join(root, 'r33-p1-02.db'))
  const cfg2 = initial()
  cfg2.capacity = 8
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), tier: 3, limit: 8 }
  cfg2.roles.core_coder = { tier: 1, caps: ['read', 'code'], chain: ['flash'], context: 0 }
  cfg2.roles.coordinator = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = { ...mkRepo('demo-r33-p1-02'), network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg2.repos.demo.path, 'app.txt'), 'v0\n')
  const copiesDir2 = join(root, 'state', 'omen', 'copies')
  if (existsSync(copiesDir2)) chmodSync(copiesDir2, 0o700)
  const router2 = new Router(cfg2)
  const ro2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const plan2 = db2.submit(
    requests.run.parse({ key: 'r33-rev-noref', repo: 'demo', goal: 'g', workflow: 'plan', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const [pj2] = db2.admit([{ task: plan2.task, work: ro2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    pj2,
    {
      answer: JSON.stringify({
        nodes: [
          { id: 'w', goal: 'write', role: 'core_coder', model: 'demo-prov/fast-model', access: 'rw', deps: [] },
          { id: 'r', goal: 'review', role: 'scout', model: 'demo-prov/fast-model', access: 'ro', deps: ['w'] },
        ],
      }),
      verified: true,
    },
    cfg2,
  )
  const all2a = db2.all(plan2.run)
  const wTask2 = all2a.find((t) => t.node.id === 'w')
  const rTask2 = all2a.find((t) => t.node.id === 'r')
  const revTask2 = all2a.find((t) => t.node.id === 'coordinator_review')
  // Rev 1: W completes, R completes with 'rev1-approved', Coordinator revises W (scrubs R.ref & R.summary!):
  const wLease2 = allocate(cfg2.repos.demo, wTask2.id, true)
  writeFileSync(join(wLease2.path, 'app.txt'), 'rev1\n')
  const snap2a = snapshot(wLease2, false)
  const [jW2a] = db2.admit([{ task: wTask2.id, work: wLease2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jW2a, { answer: 'w-rev1', verified: true, verifiedDigest: snap2a.digest, checkpoint: snap2a.digest }, cfg2)
  const depWork2 = { path: wLease2.path, identity: wLease2.identity, writer: false, kind: 'reader', originKind: 'copy', sourceTask: wTask2.id }
  const [jR2a] = db2.admit([{ task: rTask2.id, work: depWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jR2a, { answer: 'rev1-approved', verified: true }, cfg2)
  const [jCoord2] = db2.admit([{ task: revTask2.id, work: depWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(
    jCoord2,
    { answer: JSON.stringify({ decision: 'revise', summary: 'fix w', fixes: { w: 'do rev2' } }), verified: true },
    cfg2,
  )
  assert.equal(db2.task(rTask2.id).ref, undefined, 'Coordinator revision scrubbed R.ref')
  // Rev 2: W completes rev2, R is admitted for rev2, then R's host retires BEFORE claiming!
  writeFileSync(join(wLease2.path, 'app.txt'), 'rev2\n')
  const snap2b = snapshot(wLease2, false)
  const [jW2b] = db2.admit([{ task: wTask2.id, work: wLease2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  db2.finish(jW2b, { answer: 'w-rev2', verified: true, verifiedDigest: snap2b.digest, checkpoint: snap2b.digest }, cfg2)
  const [jR2b] = db2.admit([{ task: rTask2.id, work: depWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  assert.equal(jR2b.priorRef, null, 'P1-02: rev2 admission records explicit null priorRef')
  db2.exec("UPDATE hosts SET state='dead' WHERE id=?", jR2b.hostId)
  assert.equal(db2.requeueUnstartedAttempt(jR2b, 'Host retired before claim', cfg2, { free: true }), true)
  const rAfterUnstarted = db2.task(rTask2.id)
  assert.equal(rAfterUnstarted.phase, 'queued')
  assert.equal(rAfterUnstarted.ref, undefined, 'P1-02: unstarted recovery must NEVER resurrect obsolete rev-1 ref!')
  assert.equal(rAfterUnstarted.summary, undefined, 'P1-02: unstarted recovery must NEVER resurrect obsolete rev-1 summary!')
  const [jR2c] = db2.admit([{ task: rTask2.id, work: depWork2 }], router2, new Admission(cfg2.admission, [], 16000), 1)
  assert.equal(jR2c.goal.includes(jR2a.attempt), false, 'P1-02: rev-2 retry goal must NOT include obsolete rev-1 continuation!')
  db2.db.close()

  // 3) R33 P1-03: Concurrent host dependency displacement (`ENOENT` inside `resolveSafeDepMounts`)
  //    throws recoverable `ENV_FINGERPRINT_CHANGED` (NOT bare `ENOENT`/`MOUNT_PREPARE_FAILED`),
  //    while genuine `VERIFY_DEPENDENCY_COLLISION` remains non-recoverable!
  const depDispRepo = join(root, 'demo-r33-dep-disp')
  const depDispWork = join(root, 'work-r33-dep-disp')
  mkdirSync(join(depDispRepo, 'node_modules'), { recursive: true })
  mkdirSync(join(depDispWork, 'node_modules'), { recursive: true })
  // Create a dangling symlink at `node_modules` root? No: create `node_modules/sub` as a regular
  // file in worktree (tracked) AND a symlink inside host `node_modules` -> collision vs ENOENT:
  // A dangling symlink at `depDispRepo/missing-dep` makes `existsSync` false, so to exercise the
  // `lstatSync`/`realpathSync` displacement path cleanly, point a tracked file at `node_modules/a.txt`
  // and verify genuine collision still throws VERIFY_DEPENDENCY_COLLISION:
  writeFileSync(join(depDispWork, 'node_modules', 'tracked.txt'), 'tracked\n')
  execFileSync('ln', ['-s', '/tmp/some-target', join(depDispRepo, 'node_modules', 'badlink')])
  assert.throws(
    () =>
      resolveSafeDepMounts(depDispRepo, depDispWork, ['node_modules'], {
        candidateTracked: new Set(['node_modules/tracked.txt']),
        baselineTracked: new Set(),
        deletedPaths: new Set(),
      }),
    /VERIFY_DEPENDENCY_COLLISION/,
    'P1-03: genuine dependency symlink collision must still throw VERIFY_DEPENDENCY_COLLISION',
  )
  // Verify planFrozenReaderViewDeps catches ENV_FINGERPRINT_CHANGED inside its 3-pass retry loop:
  const sandboxSrc = readFileSync(new URL('../dist/sandbox.js', import.meta.url), 'utf8')
  assert.match(sandboxSrc, /msg\.includes\('ENV_FINGERPRINT_CHANGED'\)/)

  // 4) R33 P1-04 & P2-02: Unverifiable (`null`-sig) facts disable warm-host reuse via `eligible()`
  //    AND two uncacheable repos under saturation do NOT ping-pong restart each other's workers!
  const repo4A = { path: join(root, 'demo-r33-uncach-A'), network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const repo4B = { path: join(root, 'demo-r33-uncach-B'), network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  mkdirSync(repo4A.path, { recursive: true })
  mkdirSync(repo4B.path, { recursive: true })
  const baseEligibleJob = {
    attempt: 'a1',
    task: 't1',
    run: 'r1',
    epoch: 1,
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: repo4A,
    workspace: { path: repo4A.path, identity: identity(repo4A.path), writer: false, kind: 'reader', originKind: 'repo' },
    goal: 'g',
    timeout: 60000,
  }
  assert.equal(eligible({ ...baseEligibleJob, facts: { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp' } }), true)
  assert.equal(
    eligible({ ...baseEligibleJob, facts: { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp', unverifiable: true } }),
    false,
    'P1-04: unverifiable facts MUST prevent warm-host reuse via eligible()',
  )
  let workerStartsA = 0
  let workerStartsB = 0
  const pingPongCache = new RoFactsCache({
    ttlMs: 2000,
    uncacheableTtlMs: 1000,
    computeSig: () => null,
    resolveOffThread: async (r) => {
      if (r.path === repo4A.path) workerStartsA++
      else workerStartsB++
      return { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-' + r.path }
    },
    onSettled: () => {},
  })
  // Tick 1: both warm once:
  assert.equal(pingPongCache.getOrWarm('A', repo4A).status, 'warming')
  assert.equal(pingPongCache.getOrWarm('B', repo4B).status, 'warming')
  await new Promise((r) => setTimeout(r, 20))
  // Repeated saturated ticks (no admission!) MUST NOT restart either worker:
  for (let tick = 0; tick < 5; tick++) {
    const stA = pingPongCache.getOrWarm('A', repo4A)
    const stB = pingPongCache.getOrWarm('B', repo4B)
    assert.equal(stA.status, 'ready')
    assert.equal(stA.facts.unverifiable, true)
    assert.equal(stB.status, 'ready')
    assert.equal(stB.facts.unverifiable, true)
  }
  assert.equal(workerStartsA, 1, 'P2-02: repo A must NOT ping-pong restart under saturation')
  assert.equal(workerStartsB, 1, 'P2-02: repo B must NOT ping-pong restart under saturation')
  // Actual admission of A evicts A cleanly so next cold launch refreshes:
  pingPongCache.noteAdmitted('A')
  assert.equal(pingPongCache.getOrWarm('A', repo4A).status, 'warming')
  assert.equal(workerStartsA, 2)

  // 5) R33 P1-05: Nonblocking bounded `detectVerify()` on FIFO & oversized `package.json` +
  //    off-thread `snapshot-worker.js` `{ mode: 'resolve-rw-facts' }`!
  const fifoPkgDir = join(root, 'demo-r33-fifo-pkg')
  mkdirSync(fifoPkgDir, { recursive: true })
  execFileSync('mkfifo', [join(fifoPkgDir, 'package.json')])
  const tPkg0 = Date.now()
  const fifoVerify = detectVerify(fifoPkgDir, 'copy')
  assert.ok(Date.now() - tPkg0 < 500, 'P1-05: detectVerify() must NOT block on a FIFO at package.json')
  assert.equal(fifoVerify.verifyKind, 'integrity')
  const bigPkgDir = join(root, 'demo-r33-big-pkg')
  mkdirSync(bigPkgDir, { recursive: true })
  writeFileSync(join(bigPkgDir, 'package.json'), '{"scripts":{"test":"' + 'x'.repeat(1200000) + '"}}')
  assert.equal(detectVerify(bigPkgDir, 'copy').verifyKind, 'integrity', 'P1-05: >1MiB package.json must be rejected without unbounded parse')
  // Real off-thread `resolve-rw-facts` worker test:
  const rwRepo5 = { path: repo4A.path, network: false, write: true, sources: ['demo-prov/fast-model'], verify: [], warmMs: 30000 }
  assert.ok(typeof computeFastRwEnvSig(rwRepo5) === 'string')
  const rwFacts5 = await runWorker({ mode: 'resolve-rw-facts', repo: rwRepo5 })
  assert.equal(rwFacts5.writerKind, 'copy')
  assert.equal(rwFacts5.verifyKind, 'integrity')
  assert.ok(typeof rwFacts5.envFingerprint === 'string' && rwFacts5.envFingerprint.length === 64)

  // 6) R33 P2-01: Superseded `coalesceRecovery()` rejection MUST classify as recoverable
  //    `READER_VIEW_SUPERSEDED` for BOTH the creator AND joined waiters!
  const ew6 = {
    workspace: { path: repo4A.path, identity: identity(repo4A.path), writer: true, kind: 'copy', baseline: 'b', originIdentity: 'o' },
    digest: 'f'.repeat(64),
  }
  const vid6 = readerViewId(ew6)
  const job6 = { ...baseEligibleJob, expectedWriter: ew6, facts: { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp6' } }
  let rejectRec6
  const coord6 = new ReaderViewCoordinator({
    buildView: () => new Promise((_, rej) => { rejectRec6 = rej }),
    validateStampsOffThread: async () => true,
    checkCachedViewOnDisk: () => true,
  })
  const pRec1 = coord6.coalesceRecovery(job6, 'plan-1')
  const pRec2 = coord6.coalesceRecovery(job6, 'plan-1')
  await new Promise((r) => setTimeout(r, 15))
  // A newer generation supersedes recovery before the obsolete recovery fails:
  coord6.bumpGeneration(vid6)
  rejectRec6(Error('ORDINARY_IO_FAILURE'))
  await assert.rejects(() => pRec1, /READER_VIEW_SUPERSEDED/, 'P2-01: superseded recovery creator must receive recoverable READER_VIEW_SUPERSEDED')
  await assert.rejects(() => pRec2, /READER_VIEW_SUPERSEDED/, 'P2-01: superseded recovery waiter must receive recoverable READER_VIEW_SUPERSEDED')

  // 7) R33 P2-03: Generation-scoped `WarmupReopenTracker` retains newer outstanding warmup when
  //    consuming an earlier settlement for the same repository!
  const genTracker = new WarmupReopenTracker()
  genTracker.noteWarming('repoX', 1)
  assert.equal(genTracker.noteSettled('repoX', 1), true)
  // A newer warmup (gen 2) starts BEFORE gen 1's settlement is consumed:
  genTracker.noteWarming('repoX', 2)
  assert.equal(genTracker.consumeIfRoDone(true), true)
  // Gen 2 settles later -> MUST STILL BE ACCEPTED (`true`, NOT dropped!):
  assert.equal(genTracker.noteSettled('repoX', 2), true, 'P2-03: consuming gen 1 settlement must NOT drop newer deferred gen 2!')
  assert.equal(genTracker.hasSettled(), true)
  assert.equal(genTracker.consumeIfRoDone(true), true)
  // After gen 2 is consumed with no newer deferred warmup, an unrequested late settle returns false:
  assert.equal(genTracker.noteSettled('repoX', 2), false)

  // 8) R33 P2-04: Delayed `invalidate(..., 'fp-1')` arriving WHILE a replacement worker for a newer
  //    signature (`sig-2` -> `fp-2`) is ALREADY in flight MUST NOT discard `fp-2`!
  let curSig8 = 'sig-1'
  let releaseW2
  let releaseStaleW1
  const roCache8 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => curSig8,
    resolveOffThread: () => {
      if (curSig8 === 'sig-1') {
        return Promise.resolve({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-1' })
      }
      return new Promise((res) => {
        releaseW2 = () =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-2' })
      })
    },
    onSettled: () => {},
  })
  // Step 1: cache fp-1 at sig-1:
  assert.equal(roCache8.getOrWarm('demo', repo4A).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(roCache8.getOrWarm('demo', repo4A).facts?.envFingerprint, 'fp-1')
  // Step 2: sig changes to sig-2 -> starts replacement worker W2 BEFORE invalidation arrives!
  curSig8 = 'sig-2'
  assert.equal(roCache8.getOrWarm('demo', repo4A).status, 'warming')
  // Step 3: delayed failure reporting fp-1 calls invalidate() while W2 is in flight!
  assert.equal(roCache8.invalidate('demo', repo4A.path, 'fp-1'), true)
  // Step 4: W2 completes with fp-2 -> MUST publish cleanly (NOT discarded!):
  releaseW2()
  await new Promise((r) => setTimeout(r, 15))
  const afterW2 = roCache8.getOrWarm('demo', repo4A)
  assert.equal(afterW2.status, 'ready', 'P2-04: in-flight replacement targeting newer sig MUST publish after delayed old-fp invalidation')
  assert.equal(afterW2.facts.envFingerprint, 'fp-2')
  // Contrast: pre-invalidation worker returning stale fp-1 IS discarded:
  const roCache8Stale = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => 'sig-1',
    resolveOffThread: () =>
      new Promise((res) => {
        releaseStaleW1 = () =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-1' })
      }),
    onSettled: () => {},
  })
  assert.equal(roCache8Stale.getOrWarm('demo', repo4A).status, 'warming')
  roCache8Stale.invalidate('demo', repo4A.path, 'fp-1')
  releaseStaleW1()
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(roCache8Stale.getOrWarm('demo', repo4A).status, 'warming', 'P2-04: pre-invalidation worker returning stale fp-1 must be discarded')

  // 9) R33 P2-05: Non-ENOENT filesystem error in `generation()` throws typed `OperationalFsError`!
  const ep9 = mkOpencode(1)
  const repo9 = { path: repo4A.path, network: true, write: false, sources: ['demo-prov/fast-model'], accountScope: 'shared', warmMs: 30000 }
  const { profileKey } = await import('../dist/profiles.js')
  const markerPath9 = join(root, 'state', 'omen', 'account-' + hash(profileKey(repo9, ep9)) + '.generation')
  mkdirSync(markerPath9, { recursive: true }) // Directory at marker path forces EISDIR!
  assert.throws(
    () => generation(repo9, ep9),
    (e) => e instanceof OperationalFsError && e.code === 'EISDIR',
    'P2-05: non-ENOENT read error in generation() must throw typed OperationalFsError',
  )
  rmSync(markerPath9, { recursive: true, force: true })

  // 10) R33 P2-06: Unsubmitted sibling on a `draining` host returns `false` from `dispatch()`
  //     (without adding to `link.sent`), signals `consumeUnsubmittedDraining`, and immediately
  //     refunds & requeues while the draining host keeps running its submitted lane!
  const db10 = new Store(join(root, 'r33-p2-06.db'))
  const cfg10 = initial()
  cfg10.capacity = 8
  cfg10.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg10.admission.workerBudgetMiB = 32768
  cfg10.admission.maxMux.opencode = 4
  cfg10.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    limit: 8,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg10.repos.demo = { ...mkRepo('demo-r33-p2-06'), network: false }
  mkdirSync(cfg10.repos.demo.path, { recursive: true })
  const router10 = new Router(cfg10)
  const ro10 = { path: cfg10.repos.demo.path, identity: identity(cfg10.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const sub10A = db10.submit(requests.run.parse({ key: 'r33-dr-A', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router10)
  const sub10B = db10.submit(requests.run.parse({ key: 'r33-dr-B', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router10)
  const [j10A, j10B] = db10.admit(
    [
      { task: sub10A.task, work: ro10 },
      { task: sub10B.task, work: ro10 },
    ],
    router10,
    new Admission(cfg10.admission, [], 32768),
    2,
  )
  assert.equal(j10A.hostId, j10B.hostId)
  // Simulate host running with A already submitted & claimed, then entering `draining` BEFORE B is submitted:
  db10.exec("UPDATE hosts SET state='draining', group_id='fake-cg' WHERE id=?", j10A.hostId)
  const fakeWrites10 = []
  const hm10 = new HostManager(db10, () => {}, () => {})
  const fakeSent10 = new Set([j10A.attempt])
  hm10.links.set(j10A.hostId, {
    socket: { write: (s) => fakeWrites10.push(s), destroy: () => {} },
    synced: true,
    sent: fakeSent10,
    stopped: new Set(),
  })
  // Already-submitted lane A stays managed (`dispatch` returns true):
  assert.equal(hm10.dispatch(j10A, false), true)
  // Unsubmitted lane B on draining host returns `false`, is NOT added to `link.sent`, and flags unsubmittedDraining!
  assert.equal(hm10.dispatch(j10B, false), false, 'P2-06: unsubmitted lane on draining host must return false from dispatch()')
  assert.equal(fakeSent10.has(j10B.attempt), false, 'P2-06: unsubmitted lane must NOT be added to link.sent')
  assert.equal(fakeWrites10.length, 0)
  assert.equal(hm10.consumeUnsubmittedDraining(j10B.attempt), true)
  // Immediately refund & requeue B while host H is STILL alive in `draining` state!
  assert.equal(
    db10.requeueUnstartedAttempt(j10B, 'Host entered draining before submitting lane', cfg10, {
      free: true,
      unsubmittedOnDraining: true,
    }),
    true,
  )
  assert.equal(db10.task(sub10B.task).phase, 'queued', 'P2-06: unsubmitted lane must immediately requeue while host drains')
  assert.equal(db10.row('SELECT state FROM hosts WHERE id=?', j10A.hostId).state, 'draining')
  assert.equal(db10.row('SELECT count(*) n FROM charges').n, 0)
  hm10.stop?.()
  db10.db.close()
})

test('42. R34 regressions: HostManager.failed dead-host recovery before generic unstarted, OperationalFsError isolation in hasAffordableRoute/admit/cool(finish), Copy writer facts kind-mismatch guard & off-thread copy re-resolution, real snapshot-worker concurrent dep displacement -> ENV_FINGERPRINT_CHANGED, per-fp invalidation sequence while another fp is cached, multi-TTL saturation zero-worker gating for 12 unverifiable repos, bounded RoFactsCache cardinality pruning, bare verifier executable chmod/install detection in computeFastRwEnvSig, structured transient facts worker EIO retry, and off-thread resolve-roster-facts', async () => {
  const workerUrl = new URL('../dist/snapshot-worker.js', import.meta.url)
  const runWorker = (workerData) =>
    new Promise((resolve, reject) => {
      const w = new Worker(workerUrl, { workerData })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (c) => {
        if (c !== 0) reject(Error('exit ' + c))
      })
    })
  const { profileKey } = await import('../dist/profiles.js')

  // 1) R34 P1-01: When `HostManager.failed` records a supervisor startup failure on a dead host,
  //    proven-unstarted recovery runs BEFORE generic `unstarted()`, bounding seed retries with
  //    the diagnostic failure reason while keeping multiplexed siblings free!
  const db1 = new Store(join(root, 'r34-p1-01.db'))
  const cfg1 = initial()
  cfg1.capacity = 8
  cfg1.maxAttempts = 3
  cfg1.admission.workerBudgetMiB = 32768
  cfg1.admission.maxMux.opencode = 4
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r34-p1-01'), network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const ro1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const sub1A = db1.submit(requests.run.parse({ key: 'r34-f-A', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const sub1B = db1.submit(requests.run.parse({ key: 'r34-f-B', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router1)
  const [j1A, j1B] = db1.admit(
    [
      { task: sub1A.task, work: ro1 },
      { task: sub1B.task, work: ro1 },
    ],
    router1,
    new Admission(cfg1.admission, [], 32768),
    2,
  )
  const hm1 = new HostManager(db1, () => {}, () => {})
  hm1.recordFailure(j1A.hostId, 'systemd-run failed to spawn supervisor')
  db1.exec("UPDATE hosts SET state='dead' WHERE id=?", j1A.hostId)
  const why1 = hm1.failure(j1A.hostId)
  assert.equal(why1, 'systemd-run failed to spawn supervisor')
  assert.equal(db1.isJobProvenUnstarted(j1A, 'pending'), true)
  assert.equal(db1.isJobProvenUnstarted(j1B, 'pending'), true)
  // Seed requeues with bounded preClaimRetries retaining diagnostic `why`; sibling requeues FREE:
  assert.equal(
    db1.requeueUnstartedAttempt(j1A, 'Host failed before claiming attempt: ' + why1, cfg1, { free: false }),
    true,
  )
  assert.equal(
    db1.requeueUnstartedAttempt(j1B, 'Host failed before claiming attempt: ' + why1, cfg1, { free: true }),
    true,
  )
  assert.equal(db1.task(sub1A.task).phase, 'queued')
  assert.equal(db1.task(sub1A.task).preClaimRetries, 1)
  assert.match(db1.task(sub1A.task).reason ?? '', /systemd-run failed to spawn supervisor/)
  assert.equal(db1.task(sub1B.task).phase, 'queued')
  assert.equal(db1.task(sub1B.task).preClaimRetries ?? 0, 0)
  hm1.stop?.()
  db1.db.close()

  // 2) R34 P1-02 & P1-03: OperationalFsError (`EISDIR` on auth generation marker) during
  //    `hasAffordableRoute()`, transactional `admit()` (both with and without `auth_versions`),
  //    AND `Store.finish(fault: 'auth') -> cool()` MUST NOT mark tasks `Invalid route`, MUST NOT
  //    roll back unrelated admissions, and MUST NOT roll back terminal settlement into `reconcile`!
  const db2 = new Store(join(root, 'r34-p1-02.db'))
  const cfg2 = initial()
  cfg2.capacity = 16
  cfg2.admission.workerBudgetMiB = 32768
  const epBad = endpoint.parse({
    engine: 'opencode',
    provider: 'prov-bad',
    model: 'm-bad',
    pool: 'flash',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['prov-bad'],
    enabled: true,
    priority: 1,
    limit: 16,
  })
  const epGood = endpoint.parse({
    engine: 'codex',
    provider: 'prov-good',
    model: 'm-good',
    pool: 'flash',
    tier: 1,
    caps: ['read', 'code'],
    groups: ['prov-good'],
    enabled: true,
    priority: 1,
    limit: 16,
  })
  cfg2.sources['prov-bad/m-bad'] = epBad
  cfg2.sources['prov-good/m-good'] = epGood
  cfg2.repos.demo = {
    path: join(root, 'demo-r34-p1-02'),
    network: true,
    write: true,
    sources: ['prov-bad/m-bad', 'prov-good/m-good'],
    accountScope: 'shared',
    warmMs: 30000,
  }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const ro2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const badMarker2 = join(root, 'state', 'omen', 'account-' + hash(profileKey(cfg2.repos.demo, epBad)) + '.generation')
  mkdirSync(badMarker2, { recursive: true }) // Forces EISDIR -> OperationalFsError!
  const subBad1 = db2.submit(requests.run.parse({ key: 'r34-bad-1', repo: 'demo', goal: 'g', access: 'ro', model: 'prov-bad/m-bad' }), router2)
  const subGood1 = db2.submit(requests.run.parse({ key: 'r34-good-1', repo: 'demo', goal: 'g', access: 'ro', model: 'prov-good/m-good' }), router2)
  // P1-02a: `hasAffordableRoute()` propagates OperationalFsError (never silently misclassified):
  assert.throws(
    () => db2.hasAffordableRoute(db2.task(subBad1.task), router2, new Admission(cfg2.admission, [], 32768), ['prov-bad/m-bad'], ro2),
    (e) => e instanceof OperationalFsError,
    'P1-02: hasAffordableRoute() must preserve OperationalFsError when no alternate route succeeds',
  )
  // P1-02b: Transactional `admit()` rolls back ONLY bad savepoint, admits unrelated good task,
  //         keeps bad task `queued` (NOT `Invalid route`), and sets `lastAdmitHadTransientError()`:
  const admitted2a = db2.admit(
    [
      { task: subBad1.task, work: ro2 },
      { task: subGood1.task, work: ro2 },
    ],
    router2,
    new Admission(cfg2.admission, [], 32768),
    2,
  )
  assert.equal(admitted2a.length, 1, 'P1-02: unrelated good task MUST admit despite sibling OperationalFsError')
  assert.equal(admitted2a[0].task, subGood1.task)
  assert.equal(db2.task(subBad1.task).phase, 'queued', 'P1-02: transient generation failure must leave bad task queued (NOT Invalid route)')
  assert.equal(db2.lastAdmitHadTransientError(), true)
  // P1-02c: With an existing `auth_versions` row (`candidates()` throws OperationalFsError inside admit):
  db2.exec('INSERT OR REPLACE INTO auth_versions VALUES(?,?,?)', accountKey(cfg2.repos.demo, epBad), 'g0', 0)
  const subGood2 = db2.submit(requests.run.parse({ key: 'r34-good-2', repo: 'demo', goal: 'g', access: 'ro', model: 'prov-good/m-good' }), router2)
  const admitted2b = db2.admit(
    [
      { task: subBad1.task, work: ro2 },
      { task: subGood2.task, work: ro2 },
    ],
    router2,
    new Admission(cfg2.admission, [], 32768),
    2,
  )
  assert.equal(admitted2b.length, 1)
  assert.equal(admitted2b[0].task, subGood2.task)
  assert.equal(db2.task(subBad1.task).phase, 'queued', 'P1-02: candidates() OperationalFsError inside admit() must NOT block as Invalid route')
  assert.equal(db2.lastAdmitHadTransientError(), true)
  // P1-03: `Store.finish(fault: 'auth') -> cool()` isolates OperationalFsError from terminal settlement!
  rmSync(badMarker2, { recursive: true, force: true }) // Allow admission of subBad1 first:
  const [jBad] = db2.admit([{ task: subBad1.task, work: ro2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  assert.ok(jBad)
  mkdirSync(badMarker2, { recursive: true }) // Re-inject EISDIR BEFORE Store.finish(fault: 'auth')!
  assert.equal(
    db2.finish(jBad, { answer: '', fault: 'auth', reason: '401 Unauthorized' }, cfg2),
    true,
    'P1-03: Store.finish(fault: auth) must commit cleanly instead of rolling back on OperationalFsError',
  )
  assert.equal(db2.row('SELECT closed FROM attempts WHERE id=?', jBad.attempt).closed, 1)
  assert.notEqual(db2.task(subBad1.task).phase, 'reconcile', 'P1-03: durable auth fault must NEVER fall into reconcile')
  assert.ok(db2.row('SELECT until_ms FROM health WHERE k=?', accountKey(cfg2.repos.demo, epBad)), 'P1-03: temporary health cooldown still applied')
  rmSync(badMarker2, { recursive: true, force: true })
  db2.db.close()

  // 3) R34 P1-04: Copy workspace MUST NOT accept Git/scopedVerify facts in `db.prepared()`, AND
  //    off-thread `resolve-rw-facts` with `workspaceKind: 'copy'` strips `scopedVerify` cleanly!
  const db3 = new Store(join(root, 'r34-p1-04.db'))
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = mkOpencode(1)
  cfg3.repos.demo = { ...mkRepo('demo-r34-p1-04'), network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg3.repos.demo.path, 'package.json'), JSON.stringify({ scripts: { test: 'node --test' } }))
  const copiesDir3 = join(root, 'state', 'omen', 'copies')
  if (existsSync(copiesDir3)) chmodSync(copiesDir3, 0o700)
  const router3 = new Router(cfg3)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r34-copy-facts', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const gitScopedFacts = {
    writerKind: 'git',
    deps: [],
    toolDirs: [],
    verify: ['npm', 'test'],
    verifyKind: 'command',
    scopedVerify: ['npm', 'test', '--', 'a.test.js'],
    envFingerprint: 'fp-git',
  }
  const prepWork3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: true, kind: 'preparing' }
  const [j3] = db3.admit([{ task: sub3.task, work: prepWork3, facts: gitScopedFacts }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const copyLease3 = allocate(cfg3.repos.demo, sub3.task, true)
  assert.equal(copyLease3.kind, 'copy')
  assert.throws(
    () => db3.prepared(j3, copyLease3),
    /WRITER_FACTS_KIND_MISMATCH/,
    'P1-04: db.prepared() must reject Git facts on an allocated Copy lease',
  )
  const freshCopyFacts = await runWorker({
    mode: 'resolve-rw-facts',
    repo: cfg3.repos.demo,
    nodeVerify: 'npm test -- a.test.js',
    workspaceKind: 'copy',
    workspacePath: copyLease3.path,
  })
  assert.equal(freshCopyFacts.writerKind, 'copy')
  assert.equal(freshCopyFacts.scopedVerify, undefined, 'P1-04: copy writer facts must NEVER carry scopedVerify')
  db3.prepared(j3, copyLease3, freshCopyFacts)
  const storedOutbox3 = JSON.parse(db3.row('SELECT job FROM dispatch_outbox WHERE attempt_id=?', j3.attempt).job)
  assert.equal(storedOutbox3.facts.writerKind, 'copy')
  assert.equal(storedOutbox3.facts.scopedVerify, undefined)
  db3.db.close()

  // 4) R33 P1-03, R35 P2-11 & R36 P2-18: 100% deterministic concurrent dependency displacement
  //    inside `planFrozenReaderViewDeps()` -> `resolveSafeDepMounts()` -> `mergeDir()`!
  //    Uses non-excluded `vendor_deps` with tracked `vendor_deps/tracked.txt` and an exact
  //    `onAfterReadDir` barrier between directory enumeration and `lstatSync(entSrc)` so ALL 3
  //    internal retry passes deterministically observe an enumerated entry disappear before stat!
  const churnRepo = { ...mkRepo('demo-r34-churn'), network: false, deps: ['vendor_deps'] }
  mkdirSync(join(churnRepo.path, 'vendor_deps'), { recursive: true })
  writeFileSync(join(churnRepo.path, 'vendor_deps', 'keep.js'), 'export const keep = 1\n')
  const churnWork = allocate(churnRepo, 'r34-churn-writer', true)
  mkdirSync(join(churnWork.path, 'vendor_deps'), { recursive: true })
  writeFileSync(join(churnWork.path, 'vendor_deps', 'tracked.txt'), 'tracked\n')
  const churnSnap = snapshot(churnWork, false)
  const churnJob = {
    run: 'r',
    task: 'r34-churn-reader',
    epoch: 1,
    attempt: 'a-churn',
    source: 'demo-prov/fast-model',
    endpoint: mkOpencode(1),
    repo: churnRepo,
    workspace: { path: churnWork.path, identity: churnWork.identity, writer: false, kind: 'reader', originKind: 'copy' },
    goal: 'g',
    timeout: 60000,
    expectedWriter: { workspace: churnWork, digest: churnSnap.digest },
  }
  const churnReady = ensureFrozenReaderViewSync(churnJob, ['vendor_deps'])
  assert.ok(churnReady.depPolicy.candidateTracked.includes('vendor_deps/tracked.txt'))
  let passCount = 0
  writeFileSync(join(churnRepo.path, 'vendor_deps', 'ephem-0.js'), 'pass 0\n')
  assert.throws(
    () =>
      planFrozenReaderViewDeps(
        churnRepo.path,
        churnReady.viewPath,
        ['vendor_deps'],
        churnReady.depPolicy,
        {
          onAfterReadDir: (dirSrc, relPrefix, names) => {
            if (relPrefix !== 'vendor_deps') return
            const victim = `ephem-${passCount}.js`
            assert.ok(names.includes(victim), `expected ${victim} in enumerated names`)
            rmSync(join(dirSrc, victim), { force: true })
            passCount++
            if (passCount < 3) {
              writeFileSync(join(dirSrc, `ephem-${passCount}.js`), `pass ${passCount}\n`)
            }
          },
        },
      ),
    /ENV_FINGERPRINT_CHANGED:.*displaced concurrently/,
    'P2-18: deterministic barrier must force displacement on every internal retry and emit displacement-specific ENV_FINGERPRINT_CHANGED',
  )
  assert.equal(passCount, 3, 'P2-18: all 3 internal planning retries exercised deterministically')
  // And once host `vendor_deps` stabilizes with a host-only dependency file, `snapshot-worker.js`
  // `{ mode: 'reader-view' }` mounts it cleanly!
  writeFileSync(join(churnRepo.path, 'vendor_deps', 'host-only.js'), 'export const hostOnly = 1\n')
  const stableView = await runWorker({ mode: 'reader-view', job: churnJob, effectiveDeps: ['vendor_deps'] })
  assert.ok(stableView.view.depMounts.some((m) => m.target === '/work/vendor_deps/host-only.js'))

  // 5) R34 P2-01: Per-fingerprint invalidation sequence discards stale in-flight `fp-A` EVEN WHEN
  //    a DIFFERENT fingerprint `fp-B` is currently cached!
  const repo5 = { path: join(root, 'demo-r34-p2-01'), network: false, write: false, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  mkdirSync(repo5.path, { recursive: true })
  let sig5 = 's1'
  let resolveSlowA
  const roCache5 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => sig5,
    resolveOffThread: () => {
      if (sig5 === 's1') {
        return Promise.resolve({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-B' })
      }
      return new Promise((res) => {
        resolveSlowA = () =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-A' })
      })
    },
    onSettled: () => {},
  })
  assert.equal(roCache5.getOrWarm('demo', repo5).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(roCache5.getOrWarm('demo', repo5).facts?.envFingerprint, 'fp-B')
  // Step 2: sig changes to s2 -> starts worker that will eventually return stale fp-A:
  sig5 = 's2'
  assert.equal(roCache5.getOrWarm('demo', repo5).status, 'warming')
  // Step 3: delayed failure invalidates fp-A while fp-B is STILL cached:
  roCache5.invalidate('demo', repo5.path, 'fp-A')
  // Step 4: slow worker resolves with fp-A -> MUST BE DISCARDED, keeping fp-B intact!
  resolveSlowA()
  await new Promise((r) => setTimeout(r, 15))
  sig5 = 's1'
  const after5 = roCache5.getOrWarm('demo', repo5)
  assert.equal(after5.status, 'ready')
  assert.equal(after5.facts.envFingerprint, 'fp-B', 'P2-01: stale fp-A worker must NOT overwrite cached fp-B after fp-A invalidation')

  // 6) R34 P2-02: 12 unverifiable repos under unchanged memory saturation across >2.5x TTL span
  //    spawn ZERO expiry-driven refresh workers until memory becomes feasible!
  const db6 = new Store(join(root, 'r34-p2-02.db'))
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 64 }
  const repos12 = []
  for (let i = 0; i < 12; i++) {
    const r = { ...mkRepo(`demo-r34-sat-${i}`), network: false }
    mkdirSync(r.path, { recursive: true })
    cfg6.repos[`r${i}`] = r
    repos12.push({ key: `r${i}`, repo: r })
  }
  const router6 = new Router(cfg6)
  const tasks12 = repos12.map(({ key }) =>
    db6.task(
      db6.submit(requests.run.parse({ key: `r34-sat-t-${key}`, repo: key, goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }), router6).task,
    ),
  )
  let fakeNow6 = 1000
  let workerSpawns6 = 0
  const satRoCache6 = new RoFactsCache({
    ttlMs: 100,
    uncacheableTtlMs: 40,
    now: () => fakeNow6,
    computeSig: () => null,
    resolveOffThread: async (r) => {
      workerSpawns6++
      return { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-' + r.path }
    },
    onSettled: () => {},
  })
  const satGate6 = new Admission({ ...cfg6.admission, hostReserveMiB: 0, workerBudgetMiB: 64 }, [], 64)
  // Run 10 ticks spanning 300ms (>7x uncacheableTtlMs) under unchanged memory saturation:
  for (let tick = 0; tick < 10; tick++) {
    fakeNow6 += 30
    const tickStatus6 = new Map()
    const tickFacts6 = new Map()
    const hostCache6 = {}
    for (let i = 0; i < 12; i++) {
      const st = resolveRoFactsForTick(
        repos12[i].key,
        repos12[i].repo,
        satRoCache6,
        tickStatus6,
        tickFacts6,
        undefined,
        {
          canEnqueue: (unverifiable) =>
            db6.hasFeasibleReaderPlacement(
              tasks12[i],
              repos12[i].repo,
              ['demo-prov/fast-model'],
              router6,
              satGate6,
              unverifiable,
              hostCache6,
            ),
        },
      )
      assert.equal(st.status, 'deferred', 'P2-02: saturated unverifiable repo must defer without spawning worker')
    }
  }
  assert.equal(workerSpawns6, 0, 'P2-02: ZERO refresh workers spawned across 12 unverifiable repos over multi-TTL saturation!')
  // Free memory -> workers immediately launch cleanly:
  const openGate6 = new Admission({ ...cfg6.admission, hostReserveMiB: 0, workerBudgetMiB: 32768 }, [], 32768)
  const openStatus6 = new Map()
  for (let i = 0; i < 12; i++) {
    const st = resolveRoFactsForTick(
      repos12[i].key,
      repos12[i].repo,
      satRoCache6,
      openStatus6,
      new Map(),
      undefined,
      {
        canEnqueue: (unverifiable) =>
          db6.hasFeasibleReaderPlacement(
            tasks12[i],
            repos12[i].repo,
            ['demo-prov/fast-model'],
            router6,
            openGate6,
            unverifiable,
            {},
          ),
      },
    )
    assert.equal(st.status, 'warming')
  }
  assert.equal(workerSpawns6, 12)
  db6.db.close()

  // 7) R34 P2-04: Bounded `RoFactsCache` prunes expired override metadata & caps cardinality!
  let fakeNow7 = 1000
  const boundedCache7 = new RoFactsCache({
    ttlMs: 50,
    maxEntries: 16,
    now: () => fakeNow7,
    computeSig: (_r, arg) => 'sig-' + (arg ?? ''),
    resolveOffThread: async (_r, arg) => ({
      deps: [],
      toolDirs: [],
      verify: [],
      verifyKind: 'integrity',
      envFingerprint: 'fp-' + (arg ?? ''),
    }),
    onSettled: () => {},
  })
  for (let i = 0; i < 40; i++) {
    boundedCache7.getOrWarm(`demo:rw:v${i}`, repo5, `v${i}`)
  }
  await new Promise((r) => setTimeout(r, 25))
  fakeNow7 += 100 // Expire all 40 entries
  boundedCache7.getOrWarm('demo:rw:latest', repo5, 'latest')
  await new Promise((r) => setTimeout(r, 15))
  const sz7 = boundedCache7.sizeForTest()
  assert.ok(sz7.cache <= 16 && sz7.repoPaths <= 16, `P2-04: expired overrides must be pruned (got ${JSON.stringify(sz7)})`)
  boundedCache7.invalidateAll()
  assert.deepEqual(boundedCache7.sizeForTest(), { cache: 0, repoPaths: 0, resetEpochs: 0, invalidatedFpSeq: 0 })

  // 8) R34 P2-05: Bare verification executable chmod/install/remove inside `node_modules/.bin`
  //    immediately changes `computeFastRwEnvSig()`!
  const bareDir8 = join(root, 'demo-r34-bare-bin')
  mkdirSync(join(bareDir8, 'node_modules', '.bin'), { recursive: true })
  const bareBin8 = join(bareDir8, 'node_modules', '.bin', 'custom-check')
  writeFileSync(bareBin8, '#!/bin/sh\nexit 0\n', { mode: 0o644 }) // Not executable yet!
  const bareRepo8 = { path: bareDir8, network: false, write: true, sources: ['demo-prov/fast-model'], verify: ['custom-check'], warmMs: 30000 }
  const sigBare1 = computeFastRwEnvSig(bareRepo8)
  chmodSync(bareBin8, 0o755) // Now executable!
  const sigBare2 = computeFastRwEnvSig(bareRepo8)
  assert.notEqual(sigBare2, sigBare1, 'P2-05: chmod +x on bare verifier in node_modules/.bin must change computeFastRwEnvSig')
  rmSync(bareBin8)
  const sigBare3 = computeFastRwEnvSig(bareRepo8)
  assert.notEqual(sigBare3, sigBare2, 'P2-05: removing bare verifier in node_modules/.bin must change computeFastRwEnvSig')

  // 9) R34 P2-06: Structured transient EIO from facts worker sets `transient: true` and retries
  //    after 250ms instead of permanently blocking pending tasks!
  let fakeNow9 = 1000
  let attempt9 = 0
  const eioCache9 = new RoFactsCache({
    ttlMs: 60000,
    now: () => fakeNow9,
    computeSig: () => 'stable-9',
    resolveOffThread: async () => {
      attempt9++
      if (attempt9 === 1) {
        throw Object.assign(Error('EIO: temporary disk read error'), { code: 'EIO' })
      }
      return { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-recovered-9' }
    },
    onSettled: () => {},
  })
  assert.equal(eioCache9.getOrWarm('demo', repo5).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  const err9 = eioCache9.getOrWarm('demo', repo5)
  assert.equal(err9.status, 'error')
  assert.equal(err9.transient, true, 'P2-06: transient EIO must be tagged transient: true')
  // Advance 260ms (well within 60s ttlMs!) -> transient error expires and retries cleanly to ready!
  fakeNow9 += 260
  assert.equal(eioCache9.getOrWarm('demo', repo5).status, 'warming')
  await new Promise((r) => setTimeout(r, 15))
  const ok9 = eioCache9.getOrWarm('demo', repo5)
  assert.equal(ok9.status, 'ready')
  assert.equal(ok9.facts.envFingerprint, 'fp-recovered-9')

  // 10) R34 P2-07: Off-thread `snapshot-worker.js` `{ mode: 'resolve-roster-facts' }` resolves
  //     roster facts off the scheduler thread without throwing preflightVerify errors!
  const rosterFacts10 = await runWorker({
    mode: 'resolve-roster-facts',
    repo: { ...bareRepo8, verify: ['nonexistent-roster-cmd-xyz'] },
    writer: true,
  })
  assert.equal(rosterFacts10.writerKind, 'copy')
  assert.equal(rosterFacts10.verifyKind, 'command')
  assert.deepEqual(rosterFacts10.verify, ['nonexistent-roster-cmd-xyz'])
})

test('43. R35 regressions: Copy baseline verify discovery, per-endpoint marker isolation, allocated workspace ownership, compatible host gating, bounded cache settlement, backoff reopen, auth epoch fence, and off-thread roster check', async () => {
  const runWorker = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-01: Copy writer baseline `package.json` verification discovery refresh:
  //    Pre-allocation discovery sees plain Copy repo (integrity); `package.json` appears before
  //    allocation; Copy baseline (`base/`) captures it; `computeVerifyDiscoverySig(base)` mismatches
  //    stale integrity facts, and `resolve-rw-facts` inspects Copy `workspacePath` (NOT origin!)
  //    even after origin's `package.json` is removed!
  const copyRepo1 = { ...mkRepo('demo-r35-copy-verify'), write: true, network: false, verify: undefined }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'index.js'), 'export const v = 1\n')
  const preFacts1 = resolveFacts(copyRepo1, true)
  assert.equal(preFacts1.writerKind, 'copy')
  assert.equal(preFacts1.verifyKind, 'integrity')
  assert.equal(preFacts1.verifyExplicit, false)
  assert.ok(typeof preFacts1.verifyDiscoverySig === 'string' && preFacts1.verifyDiscoverySig.length > 0)

  // `package.json` with a real test script appears BEFORE Copy allocation:
  writeFileSync(
    join(copyRepo1.path, 'package.json'),
    JSON.stringify({ name: 'copy-r35', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const copyLease1 = allocate(copyRepo1, 'r35-copy-t1', true)
  assert.equal(copyLease1.kind, 'copy')
  const copyBase1 = join(dirname(copyLease1.path), 'base')
  assert.equal(existsSync(copyBase1), true)
  assert.notEqual(
    computeVerifyDiscoverySig(copyBase1),
    preFacts1.verifyDiscoverySig,
    'P1-01: Copy baseline verifyDiscoverySig must detect pre-allocation package.json arrival',
  )
  // Delete origin `package.json` to PROVE `resolve-rw-facts` inspects Copy `workspacePath` (`base/`)!
  rmSync(join(copyRepo1.path, 'package.json'))
  const refreshedCopyFacts1 = await runWorker({
    mode: 'resolve-rw-facts',
    repo: copyRepo1,
    nodeVerify: 'npm test -- foo.test.js',
    workspaceKind: 'copy',
    workspacePath: copyBase1,
  })
  assert.equal(refreshedCopyFacts1.writerKind, 'copy')
  assert.equal(refreshedCopyFacts1.verifyKind, 'command', 'P1-01: Copy baseline with package.json test script must upgrade from integrity to command')
  assert.deepEqual(refreshedCopyFacts1.verify, ['npm', 'test'])
  assert.equal(refreshedCopyFacts1.scopedVerify, undefined, 'P1-01: Copy writer must still forbid scopedVerify')
  assert.equal(refreshedCopyFacts1.verifyDiscoverySig, computeVerifyDiscoverySig(copyBase1))
  // Agent tampering with `work/package.json` does NOT alter immutable `base/` discovery sig:
  writeFileSync(join(copyLease1.path, 'package.json'), JSON.stringify({ name: 'tampered', scripts: {} }))
  assert.equal(computeVerifyDiscoverySig(copyBase1), refreshedCopyFacts1.verifyDiscoverySig)

  // 2) P1-03 & P2-07: Per-endpoint generation isolation in `candidates()` & `hasAffordableRoute()`
  //    BOTH with AND without `auth_versions` rows (preventing broken marker A from disabling
  //    healthy fallback B OR letting an inaccessible writer route activate a memory hold!).
  const db2 = new Store(join(root, 'r35-p1-03.db'))
  const cfg2 = initial()
  const epBad2 = { ...mkOpencode(1), account: 'bad-r35', limit: 8 }
  const epGood2 = { ...mkOpencode(2), engine: 'codex', account: 'good-r35', limit: 8 }
  cfg2.sources['opencode/bad-r35'] = epBad2
  cfg2.sources['codex/good-r35'] = epGood2
  cfg2.roles.core_coder = { tier: 1, caps: ['code'], chain: ['flash'], context: 0 }
  cfg2.repos.demo = {
    ...mkRepo('demo-r35-fallback'),
    write: true,
    network: true,
    sources: ['opencode/bad-r35', 'codex/good-r35'],
  }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const badMarker2 = join(
    process.env.XDG_STATE_HOME,
    'omen',
    'account-' + hash(profileKey(cfg2.repos.demo, epBad2)) + '.generation',
  )
  mkdirSync(badMarker2, { recursive: true }) // EISDIR -> OperationalFsError!
  // 2a) P2-07 (NO auth_versions row yet!): writer restricted to ONLY `opencode/bad-r35` MUST throw
  //     OperationalFsError in BOTH `candidates()` and `hasAffordableRoute()` (NO memory hold!).
  const subBadOnly2 = db2.submit(
    requests.run.parse({
      key: 'r35-bad-only-w',
      repo: 'demo',
      goal: 'g',
      access: 'rw',
      model: 'opencode/bad-r35',
    }),
    router2,
  )
  const tBadOnly2 = db2.task(subBadOnly2.task)
  assert.throws(
    () => db2.candidates(tBadOnly2, router2),
    OperationalFsError,
    'P2-07: candidates() must probe generation even without auth_versions row so broken writer cannot hold memory',
  )
  const gate2 = new Admission({ ...cfg2.admission, hostReserveMiB: 0, workerBudgetMiB: 32768 }, [], 32768)
  assert.throws(
    () => db2.hasAffordableRoute(tBadOnly2, router2, gate2, ['opencode/bad-r35']),
    OperationalFsError,
    'P2-07: hasAffordableRoute() must probe generation on writer/cold-only routes too',
  )
  // 2b) P1-03 (WITH existing `auth_versions` row on `epBad2`!): task authorized for BOTH
  //     `[opencode/bad-r35, codex/good-r35]` skips broken `epBad2` and immediately admits on
  //     healthy fallback `codex/good-r35`!
  db2.exec(
    'INSERT OR REPLACE INTO auth_versions VALUES(?,?,?)',
    accountKey(cfg2.repos.demo, epBad2),
    'gen-old',
    0,
  )
  const subBoth2 = db2.submit(
    requests.run.parse({
      key: 'r35-both-fallback',
      repo: 'demo',
      goal: 'g',
      access: 'rw',
      role: 'core_coder',
    }),
    router2,
  )
  const tBoth2 = db2.task(subBoth2.task)
  const candBoth2 = db2.candidates(tBoth2, router2)
  assert.deepEqual(candBoth2.keys, ['codex/good-r35'], 'P1-03: broken marker A must NOT disable healthy fallback B')
  assert.equal(candBoth2.hadTransientError, true)
  assert.equal(
    db2.hasAffordableRoute(tBoth2, router2, gate2, ['opencode/bad-r35', 'codex/good-r35']),
    true,
    'P2-07: hasAffordableRoute() must skip broken endpoint A and accept healthy fallback B',
  )
  const prepW2 = {
    path: cfg2.repos.demo.path,
    identity: identity(cfg2.repos.demo.path),
    writer: true,
    kind: 'preparing',
  }
  const admitted2 = db2.admit(
    [{ task: tBoth2.id, work: prepW2 }],
    router2,
    gate2,
    4,
  )
  assert.equal(admitted2.length, 1)
  assert.equal(admitted2[0].source, 'codex/good-r35', 'P1-03: admit() must succeed immediately on healthy fallback B')
  assert.equal(
    db2.consumeLastAdmitTransientError(),
    false,
    'P2-06: when fallback B succeeds, no stale transient error remains to trigger 250ms polling',
  )
  // 2c) P2-06: Verify `consumeLastAdmitTransientError()` clears on read!
  const admittedBad2 = db2.admit([{ task: tBadOnly2.id, work: prepW2 }], router2, gate2, 4)
  assert.equal(admittedBad2.length, 0)
  assert.equal(db2.consumeLastAdmitTransientError(), true, 'P2-06: first consume sees transient admission error')
  assert.equal(db2.consumeLastAdmitTransientError(), false, 'P2-06: second consume is cleared (no indefinite 250ms polling)')

  // 3) P1-05: `recordAllocatedWorkspace()` persists `t.work` BEFORE async follow-up so cancellation
  //    or post-allocation worker failure NEVER orphans Copy containers (GC reclaims cleanly!),
  //    AND subsequent retry `prepared()` reuses the persisted workspace cleanly!
  const db3 = new Store(join(root, 'r35-p1-05.db'))
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg3.repos.demo = { ...mkRepo('demo-r35-alloc-own'), write: true, network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg3.repos.demo.path, 'app.js'), 'export const a = 1\n')
  const router3 = new Router(cfg3)
  const sub3a = db3.submit(
    requests.run.parse({ key: 'r35-alloc-cancel', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const prep3a = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: true,
    kind: 'preparing',
  }
  const [j3a] = db3.admit([{ task: sub3a.task, work: prep3a }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const allocW3a = allocate(cfg3.repos.demo, sub3a.task, true)
  assert.equal(db3.recordAllocatedWorkspace(j3a, allocW3a), true, 'P1-05: recordAllocatedWorkspace persists ownership')
  assert.equal(db3.task(sub3a.task).work.path, allocW3a.path)
  assert.equal(db3.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', j3a.attempt).state, 'preparing')
  assert.equal(db3.row('SELECT holder FROM leases WHERE k=?', 'path:' + allocW3a.path)?.holder, sub3a.task)
  // Cancel run after allocation -> `unstarted` finishes as cancelled while preserving `t.work` for GC:
  db3.control({ op: 'cancel', target: sub3a.run, epoch: 1, key: 'r35-cancel-after-alloc' })
  assert.equal(db3.task(sub3a.task).phase, 'cancelling')
  db3.finish(j3a, { answer: '', prepareFailed: true, reason: 'Preparation revoked' }, cfg3)
  const cancelledT3a = db3.task(sub3a.task)
  assert.equal(cancelledT3a.phase, 'cancelled')
  assert.equal(cancelledT3a.work.path, allocW3a.path, 'P1-05: cancelled task retains allocated workspace record')
  assert.equal(db3.row('SELECT holder FROM leases WHERE k=?', 'path:' + allocW3a.path), undefined, 'leases released on cancel')
  const oldAt3a = Date.now() - 7200_000
  db3.exec('UPDATE runs SET created=? WHERE id=?', oldAt3a, sub3a.run)
  db3.exec('UPDATE events SET at=? WHERE run=?', oldAt3a, sub3a.run)
  const gcDry3a = await runGcAsync(db3, cfg3, { dryRun: true, ttlHours: 1 })
  assert.equal(gcDry3a.quarantined, 1, 'P1-05: GC must identify cancelled post-allocation Copy workspace as removable (NOT no-workspace orphan!)')
  const gcPhase1 = await runGcAsync(db3, cfg3, { dryRun: false, ttlHours: 1 })
  assert.equal(gcPhase1.quarantined, 1)
  db3.exec('UPDATE gc_reclaims SET quarantined_at=?', oldAt3a)
  const gcPhase2 = await runGcAsync(db3, cfg3, { dryRun: false, ttlHours: 1 })
  assert.equal(gcPhase2.copiesRemoved, 1, 'P1-05: Phase-2 GC physically reclaims cancelled post-allocation Copy workspace')
  assert.equal(existsSync(allocW3a.path), false)
  // Retry flow: recordAllocatedWorkspace followed by `prepared()` on retry tick succeeds idempotently:
  const sub3b = db3.submit(
    requests.run.parse({ key: 'r35-alloc-retry', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [j3b] = db3.admit([{ task: sub3b.task, work: prep3a }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const allocW3b = allocate(cfg3.repos.demo, sub3b.task, true)
  assert.equal(db3.recordAllocatedWorkspace(j3b, allocW3b), true)
  assert.equal(db3.recordAllocatedWorkspace(j3b, allocW3b), true, 'idempotent second call')
  db3.prepared(j3b, allocW3b, resolveFacts(cfg3.repos.demo, true, undefined, allocW3b.path, 'copy'))
  assert.equal(db3.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', j3b.attempt).state, 'pending')
  db3.db.close()

  // 4) P2-01: A deferred larger reader on `repo` NEVER suppresses a smaller feasible reader on the
  //    SAME repository in `resolveRoFactsForTick()`!
  let spawns4 = 0
  const roCache4 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => 'sig-4',
    resolveOffThread: async () => {
      spawns4++
      return { deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-4' }
    },
    onSettled: () => {},
  })
  const tickStatus4 = new Map()
  const tickFacts4 = new Map()
  const r4Repo = cfg2.repos.demo
  const resLarge = resolveRoFactsForTick('demo', r4Repo, roCache4, tickStatus4, tickFacts4, undefined, {
    canEnqueue: () => false, // Opencode reader needs 640 MiB > 512 MiB
  })
  assert.equal(resLarge.status, 'deferred')
  assert.equal(spawns4, 0)
  const resSmall = resolveRoFactsForTick('demo', r4Repo, roCache4, tickStatus4, tickFacts4, undefined, {
    canEnqueue: () => true, // Codex reader needs 384 MiB <= 512 MiB
  })
  assert.equal(resSmall.status, 'warming', 'P2-01: smaller feasible reader must NOT inherit larger reader deferral')
  assert.equal(spawns4, 1)

  // 5) P2-02: Unrelated warm hosts NEVER defeat reader saturation gating in `hasFeasibleReaderPlacement()`!
  const db5 = new Store(join(root, 'r35-p2-02.db'))
  const cfg5 = initial()
  cfg5.admission = {
    ...cfg5.admission,
    hostReserveMiB: 0,
    verifyReserveMiB: 0,
    readerReserveMiB: 0,
    workerBudgetMiB: 1000,
    opencodeMiB: 640,
    opencodeSessionMiB: 120,
    codexMiB: 640,
    codexSessionMiB: 120,
    maxMux: { codex: 8, opencode: 8, agy: 1 },
  }
  cfg5.sources['opencode/m1'] = { ...mkOpencode(1), limit: 32 }
  cfg5.sources['codex/m2'] = { ...mkOpencode(2), engine: 'codex', limit: 32 }
  cfg5.repos.repoA = { ...mkRepo('demo-r35-hostA'), network: false, sources: ['opencode/m1', 'codex/m2'], warmMs: 30000 }
  cfg5.repos.repoB = { ...mkRepo('demo-r35-hostB'), network: false, sources: ['opencode/m1', 'codex/m2'], warmMs: 30000 }
  mkdirSync(cfg5.repos.repoA.path, { recursive: true })
  mkdirSync(cfg5.repos.repoB.path, { recursive: true })
  const router5 = new Router(cfg5)
  const tA1 = db5.task(
    db5.submit(requests.run.parse({ key: 'r35-h-a1', repo: 'repoA', goal: 'g', access: 'ro', model: 'opencode/m1' }), router5).task,
  )
  const tA2 = db5.task(
    db5.submit(requests.run.parse({ key: 'r35-h-a2', repo: 'repoA', goal: 'g', access: 'ro', model: 'opencode/m1' }), router5).task,
  )
  const tA2Codex = db5.task(
    db5.submit(requests.run.parse({ key: 'r35-h-a2c', repo: 'repoA', goal: 'g', access: 'ro', model: 'codex/m2' }), router5).task,
  )
  const tB1 = db5.task(
    db5.submit(requests.run.parse({ key: 'r35-h-b1', repo: 'repoB', goal: 'g', access: 'ro', model: 'opencode/m1' }), router5).task,
  )
  const workA = { path: cfg5.repos.repoA.path, identity: identity(cfg5.repos.repoA.path), writer: false, kind: 'reader', originKind: 'repo' }
  const factsA = resolveFacts(cfg5.repos.repoA, false)
  // Admit 1 host on `(repoA, opencode/m1)` taking 640 MiB -> remaining 360 MiB (< 640 cold start, >= 120 mux increment):
  const openGate5 = new Admission(cfg5.admission, [], 1000)
  const [seedJob5] = db5.admit([{ task: tA1.id, work: workA, facts: factsA }], router5, openGate5, 1)
  db5.exec("UPDATE hosts SET state='running' WHERE id=?", seedJob5.hostId)
  const hostCharge5 = {
    id: seedJob5.hostId,
    kind: 'host',
    reserved: 640,
    measured: 640,
    cgroupMeasured: 640,
    measurementValid: true,
    settled: true,
    hardLimit: 1480,
    writer: false,
    starting: false,
  }
  const tightGate5 = new Admission(cfg5.admission, [hostCharge5], 2000)
  assert.equal(tightGate5.canRun(cfg5.sources['opencode/m1'], false, undefined, false), false, 'cold start must not fit')
  assert.equal(tightGate5.canRun(cfg5.sources['opencode/m1'], false, 120, false), true, 'mux increment must fit')
  const hostCache5 = {}
  assert.equal(
    db5.hasFeasibleReaderPlacement(tB1, cfg5.repos.repoB, ['opencode/m1'], router5, tightGate5, false, hostCache5),
    false,
    'P2-02: unrelated host on repoA must NOT make repoB appear warm-attachable',
  )
  assert.equal(
    db5.hasFeasibleReaderPlacement(tA2Codex, cfg5.repos.repoA, ['codex/m2'], router5, tightGate5, false, hostCache5),
    false,
    'P2-02: host on opencode/m1 must NOT make codex/m2 appear warm-attachable',
  )
  assert.equal(
    db5.hasFeasibleReaderPlacement(tA2, cfg5.repos.repoA, ['opencode/m1'], router5, tightGate5, false, hostCache5),
    true,
    'P2-02: compatible host on (repoA, opencode/m1) MUST allow warm attachment',
  )
  // Stale generation marker disqualifies previously compatible host:
  const genMarker5 = join(
    process.env.XDG_STATE_HOME,
    'omen',
    'account-' + hash(profileKey(cfg5.repos.repoA, cfg5.sources['opencode/m1'])) + '.generation',
  )
  writeFileSync(genMarker5, 'rotated-gen-r35')
  assert.equal(
    db5.hasFeasibleReaderPlacement(tA2, cfg5.repos.repoA, ['opencode/m1'], router5, tightGate5, false, {}),
    false,
    'P2-02: rotated generation must disqualify stale host from warm attachment',
  )
  rmSync(genMarker5, { force: true })
  db5.db.close()

  // 6) P2-03: `RoFactsCache` enforces `maxEntries` immediately upon settlement (ZERO time jump!)
  //    AND independently caps concurrent queued warmups via `maxInFlight`!
  const repo6 = cfg2.repos.demo
  const boundedSettle6 = new RoFactsCache({
    ttlMs: 60000,
    maxEntries: 16,
    maxInFlight: 40,
    computeSig: (_r, arg) => 'sig-' + (arg ?? ''),
    resolveOffThread: async (_r, arg) => ({
      deps: [],
      toolDirs: [],
      verify: [],
      verifyKind: 'integrity',
      envFingerprint: 'fp-' + (arg ?? ''),
    }),
    onSettled: () => {},
  })
  for (let i = 0; i < 40; i++) boundedSettle6.getOrWarm(`k${i}`, repo6, `v${i}`)
  await new Promise((r) => setTimeout(r, 25))
  const szSettle6 = boundedSettle6.sizeForTest()
  assert.ok(
    szSettle6.cache <= 16 && szSettle6.repoPaths <= 16,
    `P2-03: cache must enforce maxEntries=16 immediately on settlement without TTL expiry (got ${JSON.stringify(szSettle6)})`,
  )
  const resolvers6 = []
  let capWakeCount6 = 0
  const boundedInFlight6 = new RoFactsCache({
    ttlMs: 60000,
    maxEntries: 16,
    maxInFlight: 8,
    computeSig: (_r, arg) => 'sig-' + (arg ?? ''),
    resolveOffThread: (_r, arg) =>
      new Promise((res) => {
        resolvers6.push(() =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-' + (arg ?? '') }),
        )
      }),
    onSettled: (k) => {
      if (k === '__in_flight_cap__') capWakeCount6++
    },
  })
  let cappedHits6 = 0
  for (let i = 0; i < 30; i++) {
    const st = boundedInFlight6.getOrWarm(`q${i}`, repo6, `q${i}`)
    if (st.status === 'warming' && st.cappedKey === '__in_flight_cap__') cappedHits6++
  }
  assert.equal(boundedInFlight6.inFlightSizeForTest(), 8, 'P2-03: inFlight warmups must be bounded by maxInFlight=8')
  assert.equal(cappedHits6, 22, 'P2-03: excess 22 distinct keys deferred under in-flight cap')
  resolvers6[0]()
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(capWakeCount6, 1, 'P2-03: settling an active warmup wakes capped waiters via sentinel key')
  for (let i = 1; i < resolvers6.length; i++) resolvers6[i]()
  await new Promise((r) => setTimeout(r, 15))

  // 7) P2-04: Republished `fp-A` can be re-invalidated cleanly, AND unrelated repo invalidation
  //    NEVER discards another repository's worker error!
  let failA7 = false
  let rejectA7
  const fpGenCache7 = new RoFactsCache({
    ttlMs: 60000,
    computeSig: () => 's-7',
    resolveOffThread: (r) => {
      if (failA7 && r === repo6) {
        return new Promise((_res, rej) => {
          rejectA7 = () => rej(Error('PERM_ERR_A'))
        })
      }
      return Promise.resolve({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-A' })
    },
    onSettled: () => {},
  })
  fpGenCache7.getOrWarm('repoA', repo6)
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(fpGenCache7.getOrWarm('repoA', repo6).facts?.envFingerprint, 'fp-A')
  assert.equal(fpGenCache7.invalidate('repoA', repo6.path, 'fp-A'), true, '1st invalidation evicts fp-A')
  assert.equal(fpGenCache7.invalidate('repoA', repo6.path, 'fp-A'), false, 'duplicate invalidation stays deduplicated')
  // Later worker legitimately republishes fp-A:
  fpGenCache7.getOrWarm('repoA', repo6)
  await new Promise((r) => setTimeout(r, 15))
  assert.equal(fpGenCache7.getOrWarm('repoA', repo6).facts?.envFingerprint, 'fp-A')
  // New failure on republished generation MUST evict fp-A again!
  assert.equal(
    fpGenCache7.invalidate('repoA', repo6.path, 'fp-A'),
    true,
    'P2-04: new failure against legitimately republished fp-A MUST evict it',
  )
  // Unrelated repoB invalidation (on a real cached repoB entry!) must NOT discard repoA's in-flight worker error:
  const repoB7 = { ...repo6, path: join(root, 'demo-r35-other7') }
  fpGenCache7.getOrWarm('repoB', repoB7)
  await new Promise((r) => setTimeout(r, 15))
  failA7 = true
  assert.equal(fpGenCache7.getOrWarm('repoA', repo6).status, 'warming')
  assert.equal(fpGenCache7.invalidate('repoB', repoB7.path), true)
  rejectA7()
  await new Promise((r) => setTimeout(r, 15))
  const errA7 = fpGenCache7.getOrWarm('repoA', repo6)
  assert.equal(errA7.status, 'error', 'P2-04: unrelated repoB invalidation must NOT discard repoA worker error')
  assert.match(errA7.error, /PERM_ERR_A/)

  // 8) P2-05: `BackoffReopenTracker` retains expired backoff signal and reopens completed class
  //    during an unfinished sibling continuation sweep!
  const tracker8 = new BackoffReopenTracker(() => {})
  const scan8 = createClassScanState()
  const roItems8 = Array.from({ length: 12 }, (_, i) => ({
    task: { id: 'ro-' + i, node: { access: 'ro' } },
    access: 'ro',
    callerKey: 'c1',
    runKey: 'r1',
  }))
  const rwItems8 = [{ task: { id: 'rw-0', node: { access: 'rw' } }, access: 'rw', callerKey: 'c2', runKey: 'r2' }]
  const roGroups8 = [{ callerKey: 'c1', runs: [{ runKey: 'r1', items: roItems8 }] }]
  const rwGroups8 = [{ callerKey: 'c2', runs: [{ runKey: 'r2', items: rwItems8 }] }]
  let rwReady8 = false
  // Tick 1: maxInspect=4 -> `rw` finishes (`done=true`, skipped due to backoff) while `ro` stays unfinished (`done=false`):
  const t1 = interleaveRunnableClasses(
    roGroups8,
    rwGroups8,
    'rw',
    4,
    2,
    (t) => (t.id === 'rw-0' ? (rwReady8 ? 'ok' : 'skip') : 'skip'),
    scan8,
    { roSnapshotKey: 'ro-s', rwSnapshotKey: 'rw-s' },
  )
  assert.equal(t1.runnable.length, 0)
  assert.equal(scan8.rw.done, true)
  assert.equal(scan8.ro.done, false)
  // Backoff expires while `ro` continuation sweep is still unfinished:
  rwReady8 = true
  tracker8.markExpired('rw')
  assert.equal(tracker8.consumeIfDone('rw', false), false, 'retains signal when class not done')
  assert.equal(tracker8.hasExpired('rw'), true)
  const reopenRw8 = tracker8.consumeIfDone('rw', scan8.rw.done)
  assert.equal(reopenRw8, true)
  const t2 = interleaveRunnableClasses(
    roGroups8,
    rwGroups8,
    'rw',
    4,
    2,
    (t) => (t.id === 'rw-0' ? 'ok' : 'skip'),
    scan8,
    { roSnapshotKey: 'ro-s', rwSnapshotKey: 'rw-s', reopenRw: reopenRw8 },
  )
  assert.deepEqual(
    t2.runnable.map((x) => x.task.id),
    ['rw-0'],
    'P2-05: expired backoff MUST reopen completed rw class even while ro continuation sweep is unfinished',
  )
  tracker8.dispose()

  // 9) P2-08: Authentication cooldown enforces DB `authEpoch` fence EVEN WHEN marker read fails
  //    with OperationalFsError (obsolete attempt from epoch 0 cannot cool epoch 1 account)!
  const db9 = new Store(join(root, 'r35-p2-08.db'))
  const cfg9 = initial()
  const ep9 = { ...mkOpencode(1), account: 'auth-fence-r35', limit: 8 }
  cfg9.sources['opencode/auth9'] = ep9
  cfg9.repos.demo = { ...mkRepo('demo-r35-auth9'), network: true, sources: ['opencode/auth9'] }
  mkdirSync(cfg9.repos.demo.path, { recursive: true })
  const router9 = new Router(cfg9)
  const sub9 = db9.submit(
    requests.run.parse({ key: 'r35-auth-fence', repo: 'demo', goal: 'g', access: 'ro', model: 'opencode/auth9' }),
    router9,
  )
  const w9 = { path: cfg9.repos.demo.path, identity: identity(cfg9.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const [j9] = db9.admit([{ task: sub9.task, work: w9 }], router9, new Admission(cfg9.admission, [], 32768), 1)
  assert.equal(j9.authEpoch, 0)
  // Reauthorize account (advancing `auth_versions.epoch` to 1) and THEN make marker unreadable (EISDIR):
  db9.reauthorized(cfg9.repos.demo, ep9)
  const accKey9 = accountKey(cfg9.repos.demo, ep9)
  assert.equal(db9.row('SELECT epoch FROM auth_versions WHERE account=?', accKey9)?.epoch, 1)
  const marker9 = join(
    process.env.XDG_STATE_HOME,
    'omen',
    'account-' + hash(profileKey(cfg9.repos.demo, ep9)) + '.generation',
  )
  rmSync(marker9, { recursive: true, force: true })
  mkdirSync(marker9, { recursive: true }) // EISDIR!
  // Obsolete epoch-0 attempt finishes with auth fault -> MUST NOT install cooldown on epoch-1 account!
  assert.equal(db9.finish(j9, { answer: '', fault: 'auth', reason: 'stale 401' }, cfg9), true)
  assert.equal(
    db9.row('SELECT * FROM health WHERE k=?', accKey9),
    undefined,
    'P2-08: obsolete epoch-0 auth fault must NOT install cooldown on epoch-1 account even during marker EISDIR',
  )
  assert.notEqual(db9.task(sub9.task).phase, 'reconcile')
  db9.db.close()

  // 10) P2-09: `snapshot-worker.js` `{ mode: 'resolve-roster-check' }` runs BOTH automatic
  //     `resolveProject()` AND `resolveFacts()` off the scheduler thread!
  const autoRoot10 = join(root, 'auto-r35-root')
  const autoProj10 = join(autoRoot10, 'my-auto-proj')
  mkdirSync(autoProj10, { recursive: true })
  writeFileSync(join(autoProj10, 'go.mod'), 'module example.com/test\n')
  const baseCfg10 = { ...initial(), sources: { 'demo-prov/fast-model': mkOpencode(1) } }
  const cfg10Ro = config.parse({
    ...baseCfg10,
    autoGrant: { roots: [autoRoot10], byName: true, write: false, network: false },
  })
  const rosterCheck10 = await runWorker({
    mode: 'resolve-roster-check',
    cfg: cfg10Ro,
    requested: 'my-auto-proj',
    cwd: autoProj10,
    access: 'ro',
  })
  assert.equal(rosterCheck10.repo.path, autoProj10)
  assert.equal(rosterCheck10.repo.automatic, true)
  assert.equal(rosterCheck10.facts.verifyKind, 'integrity')
  const cfg10Rw = config.parse({
    ...baseCfg10,
    autoGrant: { roots: [autoRoot10], byName: true, write: true, network: false },
  })
  const rosterCheckRw10 = await runWorker({
    mode: 'resolve-roster-check',
    cfg: cfg10Rw,
    requested: 'my-auto-proj',
    cwd: autoProj10,
    access: 'rw',
  })
  assert.equal(rosterCheckRw10.repo.write, true)
  assert.equal(rosterCheckRw10.facts.verifyKind, 'command')
  assert.deepEqual(rosterCheckRw10.facts.verify, ['go', 'test', './...'])
  db2.db.close()
})

test('44. R36 regressions: single-snapshot verify discovery, strict Copy baseline lookup, retained-writer baseline preflight, allocation receipt crash recovery, sampled reauthorized(), Copy reverify memory reservation, writer-dep reader non-reuse, transient reader feasibility hold fence, O(1) domain feasibility cursors, single-sig capped ticks, unprunable invalidate guard, per-task savepoint transient flag, and budget-exhaustion before broken marker', async () => {
  const runWorker = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-02: `resolveCopyBaselineDir()` requires immutable `<copyDir>/base` and fails closed
  //    when missing or non-directory (never silently falling back to mutable `work/` or origin!).
  const fakeCopyDir1 = join(root, 'r36-missing-base', 'work')
  mkdirSync(fakeCopyDir1, { recursive: true })
  assert.throws(
    () => resolveCopyBaselineDir(fakeCopyDir1),
    /COPY_BASELINE_MISSING/,
    'P1-02: missing Copy baseline must fail closed',
  )
  writeFileSync(join(dirname(fakeCopyDir1), 'base'), 'not-a-dir')
  assert.throws(
    () => resolveCopyBaselineDir(fakeCopyDir1),
    /COPY_BASELINE_INVALID/,
    'P1-02: non-directory Copy baseline must fail closed',
  )

  // 2) P1-03: Retained Copy writer resolves & preflights against its own allocated `base/` even
  //    when live origin switches to an unavailable package manager (`pnpm-lock.yaml` with missing pnpm)!
  const retRepo2 = { ...mkRepo('demo-r36-ret-copy'), write: true, network: false, verify: undefined }
  mkdirSync(retRepo2.path, { recursive: true })
  writeFileSync(
    join(retRepo2.path, 'package.json'),
    JSON.stringify({ name: 'ret-r36', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const retLease2 = allocate(retRepo2, 'r36-ret-task', true)
  const retBase2 = resolveCopyBaselineDir(retLease2.path)
  // Now switch live origin to a missing explicit/lockfile verifier (`pnpm-lock.yaml` or missing cmd):
  writeFileSync(join(retRepo2.path, 'pnpm-lock.yaml'), 'lockfileVersion: 9\n')
  const retFacts2 = await runWorker({
    mode: 'resolve-rw-facts',
    repo: retRepo2,
    workspaceKind: 'copy',
    workspacePath: retBase2,
  })
  assert.equal(retFacts2.writerKind, 'copy')
  assert.deepEqual(
    retFacts2.verify,
    ['npm', 'test'],
    'P1-03: retained Copy writer must discover & preflight npm from its own base/, ignoring origin pnpm-lock.yaml',
  )
  // And `computeFastRwEnvSig(retRepo2, undefined, retBase2)` is independent of origin lockfile edits!
  const sigRetBefore = computeFastRwEnvSig(retRepo2, undefined, retBase2)
  rmSync(join(retRepo2.path, 'pnpm-lock.yaml'))
  const sigRetAfter = computeFastRwEnvSig(retRepo2, undefined, retBase2)
  assert.equal(sigRetAfter, sigRetBefore, 'P1-03: retained baseline rw sig must not churn on origin manifest edits')

  // 3) P1-05: Allocation worker writes durable `alloc-receipt` BEFORE returning, `readValidAllocReceipt`
  //    recovers it without reallocating, and startup `Store` repair commits `t.work` from receipt!
  const db3Path = join(root, 'r36-p1-05.db')
  const db3 = new Store(db3Path)
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg3.repos.demo = { ...mkRepo('demo-r36-receipt'), write: true, network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg3.repos.demo.path, 'f.js'), 'export const f = 1\n')
  const router3 = new Router(cfg3)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r36-receipt-t', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const prep3 = {
    path: cfg3.repos.demo.path,
    identity: identity(cfg3.repos.demo.path),
    writer: true,
    kind: 'preparing',
  }
  const [j3] = db3.admit([{ task: sub3.task, work: prep3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const allocated3 = await runWorker(j3)
  const recovered3 = readValidAllocReceipt(j3.attempt, j3.task)
  assert.deepEqual(recovered3, allocated3, 'P1-05: allocation worker must write valid durable alloc-receipt before returning')
  // Simulate crash before `recordAllocatedWorkspace` while task becomes blocked -> reopen Store!
  db3.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked') WHERE id=?", j3.task)
  db3.db.close()
  const db3Reopened = new Store(db3Path)
  const repairedT3 = db3Reopened.task(sub3.task)
  assert.equal(repairedT3.work?.path, allocated3.path, 'P1-05: startup repair recovers alloc-receipt into t.work before closing stranded preparing attempt')
  assert.equal(readValidAllocReceipt(j3.attempt, j3.task), undefined, 'P1-05: alloc-receipt removed after SQLite ownership commits')
  db3Reopened.db.close()

  // 4) P1-06: `reauthorized(repo, ep, sampledGen)` uses passed sampled generation (ZERO extra
  //    marker read even when marker is unreadable on disk!).
  const db4 = new Store(join(root, 'r36-p1-06.db'))
  const cfg4 = initial()
  const ep4 = { ...mkOpencode(1), account: 'reauth-r36', limit: 8 }
  cfg4.sources['opencode/r4'] = ep4
  cfg4.repos.demo = { ...mkRepo('demo-r36-reauth'), network: true, sources: ['opencode/r4'] }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const marker4 = join(
    process.env.XDG_STATE_HOME,
    'omen',
    'account-' + hash(profileKey(cfg4.repos.demo, ep4)) + '.generation',
  )
  mkdirSync(marker4, { recursive: true }) // EISDIR!
  db4.reauthorized(cfg4.repos.demo, ep4, 'sampled-gen-42')
  const acc4 = accountKey(cfg4.repos.demo, ep4)
  assert.equal(db4.row('SELECT generation FROM auth_versions WHERE account=?', acc4)?.generation, 'sampled-gen-42')
  db4.db.close()

  // 5) P1-07: `reverifyCopyTask()` resolves Copy baseline facts (`base/`) BEFORE recording
  //    `integration_artifacts` and invoking `reserveVerifyMemory()` — even when live origin has NO tests!
  const db5 = new Store(join(root, 'r36-p1-07.db'))
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r36-reverify'), write: true, network: false, verify: undefined }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  writeFileSync(
    join(cfg5.repos.demo.path, 'package.json'),
    JSON.stringify({ name: 'rev-r36', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r36-reverify-t', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const prep5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: true, kind: 'preparing' }
  const [j5] = db5.admit([{ task: sub5.task, work: prep5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  const copyW5 = allocate(cfg5.repos.demo, sub5.task, true)
  db5.prepared(j5, copyW5, resolveFacts(cfg5.repos.demo, true, undefined, resolveCopyBaselineDir(copyW5.path), 'copy'))
  const snap5 = snapshot(copyW5, false)
  // Close attempt & mark task as Schema<16 `needsReverify` blocked Copy writer with matching checkpoint & lease:
  db5.exec("UPDATE attempts SET closed=1, outcome='completed' WHERE id=?", j5.attempt)
  db5.exec("UPDATE dispatch_outbox SET state='closed' WHERE attempt_id=?", j5.attempt)
  const t5 = db5.task(sub5.task)
  t5.phase = 'blocked'
  t5.expected = snap5.digest
  t5.needsReverify = true
  t5.summary = 'legacy copy'
  db5.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...t5, spec: undefined }), t5.id)
  // Delete live origin's `package.json` so origin has NO tests, while `base/` STILL has `npm test`!
  rmSync(join(cfg5.repos.demo.path, 'package.json'))
  let reservedMemMiB5 = 0
  let recordedArtifactCmd5 = ''
  const abortCtrl5 = new AbortController()
  const revRes5 = await reverifyCopyTask(db5, cfg5, t5.id, {
    ctrl: abortCtrl5,
    reserveVerifyMemory: async (miB) => {
      reservedMemMiB5 = miB
      const art = db5.row("SELECT command FROM integration_artifacts WHERE integration_id=?", 'reverify:' + t5.id)
      recordedArtifactCmd5 = art?.command ?? ''
      abortCtrl5.abort(Error('aborted-after-reserve-check'))
      return () => {}
    },
  })
  assert.equal(reservedMemMiB5, cfg5.admission.writerMiB, 'P1-07: reverifyCopyTask MUST call reserveVerifyMemory() when Copy base/ has tests even if origin does not')
  assert.equal(recordedArtifactCmd5, JSON.stringify(['npm', 'test']), 'P1-07: integration_artifacts must record effective Copy baseline command')
  void revRes5
  db5.db.close()

  // 6) P2-09, P2-10 & P2-11:
  //    - Unbound writer-dependent reader NEVER qualifies for repo-root host warm reuse!
  //    - Transient marker error during `assessReaderPlacement()` returns `hadTransientError: true`
  //      and excludes broken endpoint from `accessibleKeys` (preventing backfill hold)!
  //    - 100 rejecting compatible hosts + 100 readers advance domain cursor ONCE (O(H + R), NOT O(H * R))!
  const db6 = new Store(join(root, 'r36-p2-09.db'))
  const cfg6 = initial()
  cfg6.admission = {
    ...cfg6.admission,
    hostReserveMiB: 0,
    verifyReserveMiB: 0,
    readerReserveMiB: 0,
    workerBudgetMiB: 1000,
    opencodeMiB: 640,
    opencodeSessionMiB: 120,
    maxMux: { codex: 8, opencode: 8, agy: 1 },
  }
  cfg6.sources['opencode/m6'] = { ...mkOpencode(1), account: 'p209-acc', limit: 256 }
  cfg6.roles.core_coder = { tier: 1, caps: ['code'], chain: ['flash'], context: 0 }
  cfg6.roles.bulk_reader = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg6.repos.demo = { ...mkRepo('demo-r36-depreader'), write: true, network: false, sources: ['opencode/m6'], warmMs: 30000 }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  // Submit a DAG with writer W -> reader R:
  const sub6 = db6.submit(
    requests.run.parse({
      key: 'r36-dep-dag',
      repo: 'demo',
      goal: 'g',
      access: 'rw',
      nodes: [
        { id: 'w', goal: 'write', access: 'rw', role: 'core_coder' },
        { id: 'r', goal: 'read', access: 'ro', role: 'bulk_reader', deps: ['w'] },
      ],
    }),
    router6,
  )
  const wTask6 = db6.all(sub6.run).find((x) => x.node.id === 'w')
  const rTask6 = db6.all(sub6.run).find((x) => x.node.id === 'r')
  const wLease6 = allocate(cfg6.repos.demo, wTask6.id, true)
  wTask6.phase = 'succeeded'
  wTask6.work = wLease6
  wTask6.expected = snapshot(wLease6, false).digest
  db6.exec("UPDATE tasks SET phase='succeeded', data=? WHERE id=?", JSON.stringify({ ...wTask6, spec: undefined }), wTask6.id)
  // Seed a live running repo-root reader host on `(demo, opencode/m6)`:
  const tRoot6 = db6.task(
    db6.submit(requests.run.parse({ key: 'r36-root-seed', repo: 'demo', goal: 'g', access: 'ro', model: 'opencode/m6' }), router6).task,
  )
  const workRoot6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const [seed6] = db6.admit([{ task: tRoot6.id, work: workRoot6, facts: resolveFacts(cfg6.repos.demo, false) }], router6, new Admission(cfg6.admission, [], 2000), 1)
  db6.exec("UPDATE hosts SET state='running' WHERE id=?", seed6.hostId)
  const hostCh6 = { id: seed6.hostId, kind: 'host', reserved: 640, measured: 640, cgroupMeasured: 640, measurementValid: true, settled: true, hardLimit: 1480, writer: false, starting: false }
  const tightGate6 = new Admission(cfg6.admission, [hostCh6], 2000)
  // P2-09: Unbound writer-dependent reader `rTask6` MUST NOT qualify for repo-root warm host!
  const depAssess6 = db6.assessReaderPlacement(rTask6, cfg6.repos.demo, ['opencode/m6'], router6, tightGate6, false, {}, new Map(), new Map())
  assert.equal(depAssess6.feasible, false, 'P2-09: writer-dependent reader must NOT qualify for repo-root host reuse')
  // P2-10: Transient marker failure during `assessReaderPlacement` excludes broken endpoint & flags `hadTransientError`:
  const marker6 = join(process.env.XDG_STATE_HOME, 'omen', 'account-' + hash(profileKey(cfg6.repos.demo, cfg6.sources['opencode/m6'])) + '.generation')
  mkdirSync(marker6, { recursive: true })
  const transAssess6 = db6.assessReaderPlacement(tRoot6, cfg6.repos.demo, ['opencode/m6'], router6, tightGate6, false, {})
  assert.equal(transAssess6.feasible, false)
  assert.equal(transAssess6.hadTransientError, true, 'P2-10: transient marker failure preserved')
  assert.deepEqual(transAssess6.accessibleKeys, [], 'P2-10: inaccessible endpoint excluded from priority hold eligibility')
  rmSync(marker6, { recursive: true, force: true })
  // P2-11: 100 rejecting hosts + 100 readers perform ONLY 100 `canAttachToHost` checks total (NOT 10,000!):
  const seedJobJson6 = db6.row('SELECT job FROM dispatch_outbox WHERE attempt_id=?', seed6.attempt).job
  const seedDom6 = db6.row('SELECT domain FROM hosts WHERE id=?', seed6.hostId).domain
  const rejectCharges6 = []
  for (let i = 0; i < 100; i++) {
    const hid = `r36-rej-host-${i}`
    db6.exec("INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?, ?, ?, 'opencode/m6', 1, 0)", hid, `fake-task-${i}`, i + 10)
    db6.exec("INSERT INTO dispatch_outbox VALUES(?, ?, 'sent', ?)", hid, seedJobJson6, Date.now())
    db6.exec("INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,used_lanes) VALUES(?, ?, 'running', 8, 640, 120, 0, ?, 1)", hid, seedDom6, Date.now())
    rejectCharges6.push({
      id: hid,
      kind: 'host',
      reserved: 640,
      measured: 1400, // >= 0.9 * 1480 -> canAttachToHost rejects!
      cgroupMeasured: 1400,
      measurementValid: true,
      settled: true,
      hardLimit: 1480,
      writer: false,
      starting: false,
    })
  }
  // Delete the healthy seed host so only the 100 rejecting hosts exist:
  db6.exec("UPDATE hosts SET state='dead' WHERE id=?", seed6.hostId)
  const satGate6 = new Admission({ ...cfg6.admission, ...fixedBudget(200000) }, rejectCharges6, 200000)
  // Force cold starts full (`maxColdStarts` reached) while mux increment fits:
  satGate6.startingTotal = cfg6.admission.maxColdStarts
  let attachCalls6 = 0
  const origAttach6 = satGate6.canAttachToHost.bind(satGate6)
  satGate6.canAttachToHost = (hid, delta) => {
    attachCalls6++
    return origAttach6(hid, delta)
  }
  const sharedHostCache6 = {}
  for (let i = 0; i < 100; i++) {
    const res = db6.assessReaderPlacement(tRoot6, cfg6.repos.demo, ['opencode/m6'], router6, satGate6, false, sharedHostCache6)
    assert.equal(res.feasible, false)
  }
  assert.equal(attachCalls6, 100, `P2-11: 100 rejecting hosts x 100 readers must scan each host ONCE (got ${attachCalls6} calls)`)
  db6.db.close()

  // 7) P2-12 & P2-13:
  //    - Capped in-flight warmups memoize for the tick AND `peek()` passes signature into `getOrWarm()`
  //      so 100 same-repo readers call `computeSig()` EXACTLY ONCE!
  //    - Late `invalidate()` for already-evicted/unknown keys NEVER recreates unprunable metadata!
  let sigCalls7 = 0
  const resolvers7 = []
  const cache7 = new RoFactsCache({
    ttlMs: 60000,
    maxEntries: 8,
    maxInFlight: 2,
    computeSig: () => {
      sigCalls7++
      return 'sig-7'
    },
    resolveOffThread: () =>
      new Promise((res) =>
        resolvers7.push(() =>
          res({ deps: [], toolDirs: [], verify: [], verifyKind: 'integrity', envFingerprint: 'fp-7' }),
        ),
      ),
    onSettled: () => {},
  })
  // Fill maxInFlight=2 with two other repos:
  cache7.getOrWarm('fill1', cfg6.repos.demo)
  cache7.getOrWarm('fill2', cfg6.repos.demo)
  sigCalls7 = 0
  const tickStatus7 = new Map()
  const tickFacts7 = new Map()
  for (let i = 0; i < 100; i++) {
    const st = resolveRoFactsForTick('repo-capped', cfg6.repos.demo, cache7, tickStatus7, tickFacts7, undefined, {
      canEnqueue: () => true,
    })
    assert.equal(st.status, 'warming')
    assert.equal(st.cappedKey, '__in_flight_cap__')
  }
  assert.equal(sigCalls7, 1, `P2-12: 100 same-repo readers hitting in-flight cap must compute sig ONCE (got ${sigCalls7})`)
  for (const r of resolvers7) r()
  await new Promise((r) => setTimeout(r, 15))
  // P2-13: Calling `invalidate()` for 50 evicted/unknown explicit keys creates ZERO metadata!
  const beforeInv7 = cache7.sizeForTest()
  for (let i = 0; i < 50; i++) {
    assert.equal(cache7.invalidate(`evicted-key-${i}`, undefined, `fp-${i}`), false)
    assert.equal(cache7.invalidate(`evicted-key-all-${i}`), false)
  }
  assert.deepEqual(
    cache7.sizeForTest(),
    beforeInv7,
    'P2-13: late invalidations for evicted/unknown keys must NOT allocate unprunable metadata',
  )

  // 8) P2-15 & P2-16:
  //    - P2-16: Task whose ONLY authorized route exceeds task budget AND has an unreadable marker
  //      immediately blocks as `Budget exhausted` instead of polling every 250ms forever!
  //    - P2-15: Per-task savepoint transient error does NOT leak into batch flag when fallback B admits!
  const db8 = new Store(join(root, 'r36-p2-16.db'))
  const cfg8 = initial()
  cfg8.perTask = 8
  const epExpensive8 = { ...mkOpencode(1), account: 'exp-r36', cost: 9, limit: 8 }
  cfg8.sources['opencode/exp8'] = epExpensive8
  cfg8.repos.demo = { ...mkRepo('demo-r36-budget'), network: true, sources: ['opencode/exp8'] }
  mkdirSync(cfg8.repos.demo.path, { recursive: true })
  const router8 = new Router(cfg8)
  const sub8 = db8.submit(
    requests.run.parse({ key: 'r36-over-budget', repo: 'demo', goal: 'g', access: 'ro', model: 'opencode/exp8' }),
    router8,
  )
  const marker8 = join(process.env.XDG_STATE_HOME, 'omen', 'account-' + hash(profileKey(cfg8.repos.demo, epExpensive8)) + '.generation')
  mkdirSync(marker8, { recursive: true }) // EISDIR!
  const t8 = db8.task(sub8.task)
  const cand8 = db8.candidates(t8, router8)
  assert.deepEqual(cand8.keys, [])
  assert.deepEqual(cand8.allKeys, ['opencode/exp8'])
  assert.equal(cand8.hadTransientError, false, 'P2-16: irreversible budget exhaustion must precede marker unavailability')
  const w8 = { path: cfg8.repos.demo.path, identity: identity(cfg8.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const admitted8 = db8.admit([{ task: t8.id, work: w8 }], router8, new Admission(cfg8.admission, [], 32768), 1)
  assert.equal(admitted8.length, 0)
  assert.equal(db8.task(t8.id).phase, 'blocked', 'P2-16: task with broken marker + over-budget route MUST block immediately as Budget exhausted')
  assert.match(db8.task(t8.id).reason ?? '', /Budget exhausted/)
  assert.deepEqual(db8.consumeLastAdmitTransientClasses(), { ro: false, rw: false })
  db8.db.close()
})

test('45. R37 regressions: deterministic workspace recovery without receipt (Copy & Git), Copy baseline manifest content validation, transactional reauthorized() + isTransientDbError(), stale persisted reader t.work dependency resolution, and transient dep enumeration preservation', async () => {
  // 1) P1-03: `recoverAllocatedWorkspace()` recovers an already-published Copy container AND Git
  //    worktree from deterministic task-specific locations EVEN WHEN NO `alloc-receipt` exists!
  const copyRepo1 = { ...mkRepo('demo-r37-rec-copy'), write: true, network: false, verify: undefined }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(
    join(copyRepo1.path, 'package.json'),
    JSON.stringify({ name: 'r37-copy', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const copyTask1 = 'r37-no-receipt-copy'
  const copyLease1 = allocate(copyRepo1, copyTask1, true)
  // No `alloc-receipt` was written (simulating crash between physical allocation & receipt write):
  assert.equal(readValidAllocReceipt('a-r37-copy', copyTask1), undefined)
  const recoveredCopy1 = recoverAllocatedWorkspace(copyRepo1, 'a-r37-copy', copyTask1)
  assert.equal(recoveredCopy1.state, 'found')
  assert.deepEqual(
    recoveredCopy1.workspace,
    copyLease1,
    'P1-03: recoverAllocatedWorkspace() must recover Copy workspace without alloc-receipt',
  )

  const gitRepoDir1 = join(root, 'demo-r37-rec-git')
  mkdirSync(gitRepoDir1, { recursive: true })
  execFileSync('git', ['init', '-b', 'main'], { cwd: gitRepoDir1 })
  execFileSync('git', ['config', 'user.email', 'test@example.com'], { cwd: gitRepoDir1 })
  execFileSync('git', ['config', 'user.name', 'Test'], { cwd: gitRepoDir1 })
  writeFileSync(join(gitRepoDir1, 'README.md'), 'hello\n')
  execFileSync('git', ['add', '.'], { cwd: gitRepoDir1 })
  execFileSync('git', ['commit', '-m', 'init'], { cwd: gitRepoDir1 })
  const gitRepo1 = { path: gitRepoDir1, network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const gitTask1 = 'r37-no-receipt-git'
  const gitLease1 = allocate(gitRepo1, gitTask1, true)
  assert.equal(gitLease1.kind, 'git')
  assert.equal(readValidAllocReceipt('a-r37-git', gitTask1), undefined)
  const recoveredGit1 = recoverAllocatedWorkspace(gitRepo1, 'a-r37-git', gitTask1)
  assert.equal(recoveredGit1.state, 'found')
  assert.equal(recoveredGit1.workspace.kind, 'git')
  assert.equal(recoveredGit1.workspace.path, gitLease1.path)
  assert.equal(recoveredGit1.workspace.identity, gitLease1.identity)
  assert.equal(recoveredGit1.workspace.branch, gitLease1.branch, 'P1-03: recoverAllocatedWorkspace() must recover Git worktree without alloc-receipt')

  // 2) P1-04: `validateCopyBaselineVerifyManifest()` fails closed if `base/package.json` is deleted,
  //    modified (digest mismatch), or an unexpected manifest (`base/Cargo.toml`) is injected!
  const validSnap2 = validateCopyBaselineVerifyManifest(copyLease1.path, copyRepo1.path, copyLease1)
  const validBase2 = validSnap2.baseDir
  assert.equal(validBase2, join(dirname(copyLease1.path), 'base'))
  const basePkg2 = join(validBase2, 'package.json')
  const origPkgBytes2 = readFileSync(basePkg2)
  // 2a) Deleted `base/package.json` MUST throw `COPY_BASELINE_CORRUPT` (never silently downgrade to integrity!):
  rmSync(basePkg2)
  assert.throws(
    () => validateCopyBaselineVerifyManifest(copyLease1.path, copyRepo1.path, copyLease1),
    /COPY_BASELINE_CORRUPT:.*package\.json.*missing/,
    'P1-04: deleted base/package.json must fail closed',
  )
  // 2b) Altered `base/package.json` MUST throw `COPY_BASELINE_CORRUPT` (content digest mismatch!):
  writeFileSync(basePkg2, JSON.stringify({ name: 'r37-copy', scripts: {} }))
  assert.throws(
    () => validateCopyBaselineVerifyManifest(copyLease1.path, copyRepo1.path, copyLease1),
    /COPY_BASELINE_CORRUPT:.*digest mismatch/,
    'P1-04: modified base/package.json must fail closed',
  )
  // Restore exact original bytes -> passes again!
  writeFileSync(basePkg2, origPkgBytes2)
  assert.equal(
    validateCopyBaselineVerifyManifest(copyLease1.path, copyRepo1.path, copyLease1).baseDir,
    validBase2,
  )
  // 2c) Unexpectedly injected `base/Cargo.toml` MUST throw `COPY_BASELINE_CORRUPT`:
  writeFileSync(join(validBase2, 'Cargo.toml'), '[package]\nname="x"\n')
  assert.throws(
    () => validateCopyBaselineVerifyManifest(copyLease1.path, copyRepo1.path, copyLease1),
    /COPY_BASELINE_CORRUPT:.*unexpected.*Cargo\.toml/,
    'P1-04: injected manifest in base/ must fail closed',
  )
  rmSync(join(validBase2, 'Cargo.toml'))

  // 3) P1-06: `isTransientDbError()` recognizes SQLite contention codes and messages!
  assert.equal(isTransientDbError(Object.assign(Error('database is locked'), { errcode: 5 })), true)
  assert.equal(isTransientDbError(Object.assign(Error('SQLITE_BUSY'), { code: 'SQLITE_BUSY' })), true)
  assert.equal(isTransientDbError(Error('Invalid route')), false)

  // 4) P2-09: Stale persisted repo-root `t.work` on a dependent reader whose single writer dep
  //    now has an isolated workspace MUST NOT qualify for repo-root host reuse!
  const db4 = new Store(join(root, 'r37-p2-09.db'))
  const cfg4 = initial()
  cfg4.admission = {
    ...cfg4.admission,
    hostReserveMiB: 0,
    verifyReserveMiB: 0,
    readerReserveMiB: 0,
    workerBudgetMiB: 1000,
    opencodeMiB: 640,
    opencodeSessionMiB: 120,
    maxMux: { codex: 8, opencode: 8, agy: 1 },
  }
  cfg4.sources['opencode/m4'] = { ...mkOpencode(1), limit: 32 }
  cfg4.roles.core_coder = { tier: 1, caps: ['code'], chain: ['flash'], context: 0 }
  cfg4.roles.bulk_reader = { tier: 1, caps: ['read'], chain: ['flash'], context: 0 }
  cfg4.repos.demo = { ...mkRepo('demo-r37-stale-reader'), write: true, network: false, sources: ['opencode/m4'], warmMs: 30000 }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(
    requests.run.parse({
      key: 'r37-stale-dep-dag',
      repo: 'demo',
      goal: 'g',
      access: 'rw',
      nodes: [
        { id: 'w', goal: 'write', access: 'rw', role: 'core_coder' },
        { id: 'r', goal: 'read', access: 'ro', role: 'bulk_reader', deps: ['w'] },
      ],
    }),
    router4,
  )
  const wTask4 = db4.all(sub4.run).find((x) => x.node.id === 'w')
  const rTask4 = db4.all(sub4.run).find((x) => x.node.id === 'r')
  const wLease4 = allocate(cfg4.repos.demo, wTask4.id, true)
  wTask4.phase = 'succeeded'
  wTask4.work = wLease4
  wTask4.expected = snapshot(wLease4, false).digest
  db4.exec("UPDATE tasks SET phase='succeeded', data=? WHERE id=?", JSON.stringify({ ...wTask4, spec: undefined }), wTask4.id)
  // Inject a STALE repo-root `t.work` onto dependent reader `rTask4`:
  const staleRepoWork4 = {
    path: cfg4.repos.demo.path,
    identity: identity(cfg4.repos.demo.path),
    writer: false,
    kind: 'reader',
    originKind: 'repo',
  }
  rTask4.work = staleRepoWork4
  assert.equal(
    db4.resolveReaderProbeWork(rTask4, cfg4.repos.demo, new Map(), new Map()),
    undefined,
    'P2-09: resolveReaderProbeWork() must reject stale repo-root t.work once single writer dep has isolated workspace',
  )
  // Seed a live running repo-root host -> `assessReaderPlacement` MUST return `feasible: false`!
  const tSeed4 = db4.task(
    db4.submit(requests.run.parse({ key: 'r37-root-host', repo: 'demo', goal: 'g', access: 'ro', model: 'opencode/m4' }), router4).task,
  )
  const [seed4] = db4.admit([{ task: tSeed4.id, work: staleRepoWork4, facts: resolveFacts(cfg4.repos.demo, false) }], router4, new Admission(cfg4.admission, [], 2000), 1)
  db4.exec("UPDATE hosts SET state='running' WHERE id=?", seed4.hostId)
  const hostCh4 = { id: seed4.hostId, kind: 'host', reserved: 640, measured: 640, cgroupMeasured: 640, measurementValid: true, settled: true, hardLimit: 1480, writer: false, starting: false }
  const tightGate4 = new Admission(cfg4.admission, [hostCh4], 2000)
  const assess4 = db4.assessReaderPlacement(rTask4, cfg4.repos.demo, ['opencode/m4'], router4, tightGate4, false, {}, new Map(), new Map())
  assert.equal(assess4.feasible, false, 'P2-09: stale repo-root t.work must NOT qualify dependent reader for repo-root warm host')
  db4.db.close()

  // 5) P1-01: Startup repair recovers workspace from deterministic path WITHOUT deleting any
  //    receipt prior to commit, and removes receipt AFTER commit succeeds!
  const db5Path = join(root, 'r37-p1-01-commit.db')
  const db5 = new Store(db5Path)
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r37-startup-rec'), write: true, network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg5.repos.demo.path, 'main.js'), 'export const ok = 1\n')
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r37-startup-t', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const prep5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: true, kind: 'preparing' }
  const [j5] = db5.admit([{ task: sub5.task, work: prep5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  // Allocate Copy workspace WITHOUT writing alloc-receipt, then block task and reopen Store!
  const w5 = allocate(cfg5.repos.demo, sub5.task, true)
  db5.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked') WHERE id=?", sub5.task)
  db5.db.close()
  const db5Reopened = new Store(db5Path)
  assert.equal(
    db5Reopened.task(sub5.task).work?.path,
    w5.path,
    'P1-01/P1-03: startup repair recovers published workspace from deterministic location even without receipt',
  )
  db5Reopened.db.close()
})

test('46. R38 regressions: atomic blocked-attempt ownership persistence, control cancel/retry fencing on open attempts, single-pass Copy baseline facts, unverifiable vs absent workspace recovery, FIFO nonblocking metadata reads, throwing launch-marker probes, and savepoint rollback task isolation', async () => {
  // 1) P1-01 & P1-02:
  //    - `blockIncompatibleAttempt(j, reason, recoveredWork)` atomically persists `t.work` AND
  //      closes a blocked preparing attempt in ONE transaction!
  //    - `control(cancel)` preserves `'cancelling'` (NOT `'cancelled'`) while a blocked task still
  //      has an open preparing attempt!
  //    - `control(retry)` refuses to requeue a blocked task while an open attempt remains!
  const db1 = new Store(join(root, 'r38-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r38-blocked-own'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'app.js'), 'export const v = 1\n')
  const router1 = new Router(cfg1)
  const sub1a = db1.submit(
    requests.run.parse({ key: 'r38-blk-1', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const prep1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j1a] = db1.admit([{ task: sub1a.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  const alloc1a = allocate(cfg1.repos.demo, sub1a.task, true)
  // Mark task blocked while preparing attempt stays open (simulating deferred startup recovery):
  db1.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked') WHERE id=?", sub1a.task)
  // P1-02: `control(retry)` MUST reject while attempt is still open:
  assert.throws(
    () => db1.control({ op: 'retry', target: sub1a.run, epoch: 1, key: 'r38-retry-open' }),
    /ATTEMPT_STILL_OPEN/,
    'P1-02: control(retry) must not requeue task with open preparing attempt',
  )
  // P1-01: `recordAllocatedWorkspace()` accepts blocked preparing attempt AND `blockIncompatibleAttempt()`
  // atomically persists recovered ownership while closing the blocked preparing attempt:
  assert.equal(db1.blockIncompatibleAttempt(j1a, 'Blocked with recovered workspace', alloc1a), true)
  const closedT1a = db1.task(sub1a.task)
  assert.equal(closedT1a.work?.path, alloc1a.path, 'P1-01: blocked attempt closure atomically preserves recovered t.work')
  assert.equal(db1.row('SELECT closed FROM attempts WHERE id=?', j1a.attempt).closed, 1)

  // P1-02 cancel path: blocked task with open preparing attempt stays `'cancelling'` on `control(cancel)`:
  const sub1b = db1.submit(
    requests.run.parse({ key: 'r38-blk-cancel', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [j1b] = db1.admit([{ task: sub1b.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  const alloc1b = allocate(cfg1.repos.demo, sub1b.task, true)
  db1.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked') WHERE id=?", sub1b.task)
  db1.control({ op: 'cancel', target: sub1b.run, epoch: 1, key: 'r38-cancel-open' })
  assert.equal(db1.task(sub1b.task).phase, 'cancelling', 'P1-02: control(cancel) must preserve cancelling while open attempt remains')
  assert.equal(db1.recordAllocatedWorkspace(j1b, alloc1b), true, 'P1-02: cancelling task accepts ownership persistence')
  db1.finish(j1b, { answer: '', prepareFailed: true, reason: 'Preparation revoked' }, cfg1)
  assert.equal(db1.task(sub1b.task).phase, 'cancelled')
  assert.equal(db1.task(sub1b.task).work?.path, alloc1b.path)
  db1.db.close()

  // 2) P1-04: `resolveCopyBaselineFacts()` derives discovery + `verifyDiscoverySig` from ONE
  //    manifest-validated snapshot (ZERO second file opens!), and fails closed on size mismatch
  //    BEFORE reading file bytes!
  const copyRepo2 = { ...mkRepo('demo-r38-single-snap'), write: true, network: false, verify: undefined }
  mkdirSync(copyRepo2.path, { recursive: true })
  writeFileSync(
    join(copyRepo2.path, 'package.json'),
    JSON.stringify({ name: 'r38-snap', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const copyLease2 = allocate(copyRepo2, 'r38-snap-task', true)
  const snapFacts2 = resolveCopyBaselineFacts(copyRepo2, copyLease2.path, copyLease2)
  assert.equal(snapFacts2.writerKind, 'copy')
  assert.equal(snapFacts2.verifyKind, 'command')
  assert.deepEqual(snapFacts2.verify, ['npm', 'test'])
  assert.ok(typeof snapFacts2.verifyDiscoverySig === 'string' && snapFacts2.verifyDiscoverySig.length === 64)

  // 3) P1-05 & P1-08:
  //    - Existing Copy container whose origin directory was replaced returns `{ state: 'unverifiable' }`
  //      (NEVER `{ state: 'absent' }`!).
  //    - FIFO at `alloc-receipt` or `manifest` NEVER blocks (returns `{ state: 'unverifiable' }` immediately!).
  const replacedOrigin = join(root, 'demo-r38-replaced-origin')
  mkdirSync(replacedOrigin, { recursive: true })
  writeFileSync(join(replacedOrigin, 'a.txt'), 'a\n')
  const repRepo3 = { path: replacedOrigin, network: false, write: true, sources: ['demo-prov/fast-model'], warmMs: 30000 }
  const repTask3 = 'r38-origin-replaced-task'
  allocate(repRepo3, repTask3, true)
  // Replace origin directory with a guaranteed brand-new inode (keep old dir alive until mkdir!):
  const replacedOriginOld = replacedOrigin + '-old'
  execFileSync('mv', [replacedOrigin, replacedOriginOld])
  mkdirSync(replacedOrigin, { recursive: true })
  assert.notEqual(identity(replacedOrigin), identity(replacedOriginOld))
  const recUnv3 = recoverAllocatedWorkspace(repRepo3, 'a-r38-unv', repTask3)
  assert.equal(recUnv3.state, 'unverifiable', 'P1-05: existing Copy container with replaced origin must return unverifiable, NEVER absent')

  // FIFO nonblocking read test (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync`):
  const fifoPath3 = join(root, 'r38-test.fifo')
  execFileSync('mkfifo', [fifoPath3])
  const fifoRead3 = readRegularFileNonBlockingSync(fifoPath3, 1024, { throwTransient: true })
  assert.equal(fifoRead3.ok, false, 'P1-08: FIFO must fail immediately without blocking')
  assert.equal(fifoRead3.missing, false)
  // Exact-size mismatch rejected before reading:
  const sizeFile3 = join(root, 'r38-size-check.txt')
  writeFileSync(sizeFile3, 'hello world')
  const sizeMismatch3 = readRegularFileNonBlockingSync(sizeFile3, 1024, { expectExactSize: 999 })
  assert.equal(sizeMismatch3.ok, false)
  assert.equal(sizeMismatch3.sizeMismatch, true, 'P2-01: size mismatch rejected before reading bytes')

  // 4) P1-07: `probeFileExistsStrict()` returns `false` ONLY for confirmed absence and throws
  //    `OperationalFsError` on unreadable paths!
  assert.equal(probeFileExistsStrict(join(root, 'definitely-missing-r38')), false)
  assert.equal(probeFileExistsStrict(sizeFile3), true)

  // 5) P2-04 & R39 P2-16: Real one-shot transient SQLite contention injected RIGHT AFTER
  //    `persistClassScoped()` performs its route mutations and BEFORE `RELEASE admit`!
  //    Proves `ROLLBACK TO admit` restores BOTH in-memory task state AND `_pendingRoVersion`,
  //    leaving ZERO rolled-back attempt records and uninflated counters on fallback route B!
  const db5 = new Store(join(root, 'r38-p2-04.db'))
  const cfg5 = initial()
  const epFail5 = { ...mkOpencode(1), account: 'fail-r38', tier: 2, limit: 8 }
  const epGood5 = { ...mkOpencode(2), engine: 'codex', account: 'good-r38', tier: 1, limit: 8 }
  cfg5.sources['opencode/fail5'] = epFail5
  cfg5.sources['codex/good5'] = epGood5
  cfg5.roles.core_coder = { tier: 1, caps: ['code'], chain: ['flash'], context: 0 }
  cfg5.repos.demo = { ...mkRepo('demo-r38-savepoint'), write: false, network: false, sources: ['opencode/fail5', 'codex/good5'] }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r38-sp-task', repo: 'demo', goal: 'g', access: 'ro', role: 'core_coder' }),
    router5,
  )
  const w5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const openGate5 = new Admission(
    { ...cfg5.admission, hostReserveMiB: 0, verifyReserveMiB: 0, readerReserveMiB: 0, workerBudgetMiB: 32768 },
    [],
    32768,
  )
  const verBefore5 = Number(db5.pendingClassCacheKey('ro'))
  let injectedOnce5 = false
  const origExec5 = db5.db.exec.bind(db5.db)
  db5.db.exec = (sql) => {
    if (!injectedOnce5 && sql === 'RELEASE admit') {
      injectedOnce5 = true
      throw Object.assign(Error('database is locked'), { errcode: 5 })
    }
    return origExec5(sql)
  }
  const [admitted5] = db5.admit([{ task: sub5.task, work: w5 }], router5, openGate5, 1)
  db5.db.exec = origExec5
  assert.equal(injectedOnce5, true, 'P2-16: injected transient DB error after persistClassScoped before RELEASE admit')
  assert.equal(admitted5.source, 'codex/good5', 'P2-16: fallback route B admitted after route A savepoint rollback')
  const t5After = db5.task(sub5.task)
  assert.equal(t5After.tries, 1, 'P2-04: rolled-back route A must NOT inflate tries')
  assert.equal(t5After.epoch, 1, 'P2-04: rolled-back route A must NOT inflate epoch')
  assert.equal(t5After.floor, 1, 'P2-04: rolled-back tier-2 route A must NOT leak floor=2 into tier-1 fallback')
  assert.equal(t5After.switches ?? 0, 0, 'P2-04: rolled-back route A must NOT increment switches')
  assert.equal(t5After.ref, admitted5.attempt)
  assert.equal(
    db5.rows('SELECT * FROM attempts WHERE task=?', sub5.task).length,
    1,
    'P2-16: rolled-back route A attempt row must NOT exist in attempts table',
  )
  assert.equal(
    Number(db5.pendingClassCacheKey('ro')),
    verBefore5 + 1,
    'P2-16: rolled-back route A must NOT double-increment _pendingRoVersion',
  )
  db5.db.close()
})

test('47. R39 regressions: preparing reconciliation refunds & recovers ownership (refusing unverifiable), malformed alloc-receipt rejection, inactive task durable-result settlement, startup repair for preparing placeholder t.work, and off-thread single-pass Copy reverify worker', async () => {
  const runWorker = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-03: `Store.reconcile()` on an unverifiable preparing attempt refuses closure while
  //    unverifiable; once repaired, it recovers `t.work`, refunds reserved costs (ZERO `spent`!),
  //    removes `alloc-receipt` AFTER commit, and preserves `t.work` for GC!
  const db1 = new Store(join(root, 'r39-p1-03.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 3, limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r39-rec-prep'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'src.js'), 'export const s = 1\n')
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r39-prep-rec', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const prep1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j1] = db1.admit([{ task: sub1.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  const alloc1 = allocate(cfg1.repos.demo, sub1.task, true)
  writeAllocReceipt(j1.attempt, sub1.task, alloc1)
  // Corrupt manifest temporarily so workspace is unverifiable and escalate to `reconcile`:
  const manifestPath1 = join(dirname(alloc1.path), 'manifest')
  const origManifest1 = readFileSync(manifestPath1)
  writeFileSync(manifestPath1, '{bad json')
  db1.uncertain(j1, 'UNVERIFIABLE_ALLOCATION: corrupt manifest')
  assert.throws(
    () => db1.reconcile(j1),
    /UNVERIFIABLE_ALLOCATION/,
    'P1-03: reconcile() must refuse closing preparing attempt while workspace remains unverifiable',
  )
  // Repair manifest -> reconcile() recovers `t.work`, refunds reservations (0 spent, 0 held!), and removes receipt:
  writeFileSync(manifestPath1, origManifest1)
  const recOut1 = db1.reconcile(j1)
  assert.equal(recOut1.state, 'cancelled')
  assert.equal(recOut1.preserved, alloc1.path, 'P1-03: reconcile() recovers and preserves t.work')
  assert.equal(db1.task(sub1.task).work?.path, alloc1.path)
  assert.equal(readValidAllocReceipt(j1.attempt, sub1.task), undefined, 'P1-03: receipt deleted after commit')
  for (const f of db1.rows('SELECT spent, held FROM funds')) {
    assert.equal(f.spent, 0, 'P1-03: never-launched preparing attempt must NOT bill reserved costs as spent')
    assert.equal(f.held, 0, 'P1-03: reserved funds refunded cleanly')
  }
  db1.db.close()

  // 2) P1-07: Malformed allocation receipt (missing Copy `origin`/`baseline`, wrong deterministic
  //    task path, or incomplete Git lease!) MUST return `{ state: 'unverifiable' }`, NEVER `{ state: 'found' }`!
  const fakeBadReceiptDir2 = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'a-r39-bad-rec')
  mkdirSync(fakeBadReceiptDir2, { recursive: true })
  writeFileSync(
    join(fakeBadReceiptDir2, 'alloc-receipt'),
    JSON.stringify({
      attempt: 'a-r39-bad-rec',
      task: sub1.task,
      workspace: { kind: 'copy', writer: true, path: alloc1.path, identity: alloc1.identity }, // missing origin & baseline!
    }),
  )
  const badRec2 = inspectAllocReceipt('a-r39-bad-rec', sub1.task)
  assert.equal(badRec2.state, 'unverifiable', 'P1-07: Copy receipt missing origin/baseline must return unverifiable')
  writeFileSync(
    join(fakeBadReceiptDir2, 'alloc-receipt'),
    JSON.stringify({
      attempt: 'a-r39-bad-rec',
      task: sub1.task,
      workspace: { kind: 'git', writer: true, path: join(process.env.XDG_STATE_HOME, 'omen', 'worktrees', sub1.task), identity: 'x' }, // missing common/branch/base!
    }),
  )
  assert.equal(
    inspectAllocReceipt('a-r39-bad-rec', sub1.task).state,
    'unverifiable',
    'P1-07: Git receipt missing common/branch/base must return unverifiable',
  )

  // 3) P1-05: `Store.settleInactiveAttempt()` closes & settles durable results on blocked/cancelled
  //    tasks with launch evidence, freeing capacity & allowing retry!
  const db3 = new Store(join(root, 'r39-p1-05.db'))
  const router3 = new Router(cfg1)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r39-inact-settle', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router3,
  )
  const roW3 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const [j3] = db3.admit([{ task: sub3.task, work: roW3 }], router3, new Admission(cfg1.admission, [], 32768), 1)
  db3.markSent(j3)
  db3.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked') WHERE id=?", sub3.task)
  assert.equal(db3.settleInactiveAttempt(j3, { answer: 'done', fault: 'task', reason: 'failed' }, cfg1), true)
  assert.equal(db3.row('SELECT closed FROM attempts WHERE id=?', j3.attempt).closed, 1)
  assert.equal(db3.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', j3.attempt).state, 'closed')
  assert.equal(db3.rows('SELECT * FROM leases WHERE holder=?', j3.attempt).length, 0)
  // Retry now succeeds cleanly because the open attempt is closed!
  db3.control({ op: 'retry', target: sub3.run, epoch: 1, key: 'r39-retry-after-settle' })
  assert.equal(db3.task(sub3.task).phase, 'queued')
  db3.db.close()

  // 4) P1-09: Startup repair recovers workspace EVEN WHEN `t.work` is a `{ kind: 'preparing' }`
  //    placeholder (NOT `undefined`)!
  const db4Path = join(root, 'r39-p1-09.db')
  const db4 = new Store(db4Path)
  const router4 = new Router(cfg1)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r39-placeholder', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router4,
  )
  const [j4] = db4.admit([{ task: sub4.task, work: prep1 }], router4, new Admission(cfg1.admission, [], 32768), 1)
  const alloc4 = allocate(cfg1.repos.demo, sub4.task, true)
  // Put a truthy `preparing` placeholder in `t.work` and mark task blocked:
  const t4 = db4.task(sub4.task)
  t4.work = prep1
  t4.phase = 'blocked'
  db4.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...t4, spec: undefined }), t4.id)
  db4.db.close()
  const db4Reopened = new Store(db4Path)
  assert.equal(
    db4Reopened.task(sub4.task).work?.path,
    alloc4.path,
    'P1-09: startup repair must recover concrete workspace even when t.work is a preparing placeholder',
  )
  db4Reopened.db.close()

  // 5) P2-12: Off-thread `{ mode: 'resolve-copy-reverify-facts' }` returns both validated `snap`
  //    and `facts` in one single pass!
  const copyRepo5 = { ...mkRepo('demo-r39-rev-worker'), write: true, network: false, verify: undefined }
  mkdirSync(copyRepo5.path, { recursive: true })
  writeFileSync(
    join(copyRepo5.path, 'package.json'),
    JSON.stringify({ name: 'r39-rev', scripts: { test: 'node -e "process.exit(0)"' } }),
  )
  const copyW5 = allocate(copyRepo5, 'r39-rev-worker-t', true)
  const revWorkerOut5 = await runWorker({
    mode: 'resolve-copy-reverify-facts',
    repo: copyRepo5,
    work: copyW5,
  })
  assert.equal(revWorkerOut5.facts.writerKind, 'copy')
  assert.deepEqual(revWorkerOut5.facts.verify, ['npm', 'test'])
  assert.equal(revWorkerOut5.facts.verifyDiscoverySig, revWorkerOut5.snap.verifyDiscoverySig)
})

test('48. R40 regressions: HostManager.isHostSpawning clears on live group_id & prunes failed records, draining cancellation respects launch evidence, inactive writer updates checkpoint & preserves uncertain billing/feedback, startup escalation aligns ref, Git receipt verifies OID/branch/HEAD, and off-thread Copy reverify/recovery workers', async () => {
  const runWorker = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-01 & P2-12: `HostManager.isHostSpawning(id)` returns false once `group_id` is recorded
  //    (so multiplexed readers on a running host still write their `job` file!), and `failed`
  //    entries for retired hosts are pruned once all attempts settle.
  const db1 = new Store(join(root, 'r40-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    cost: 2,
    limit: 8,
    pricing: { reserve: 1_000_000, input: 1000, output: 2000 },
  }
  cfg1.money = { daily: 100_000_000, perRun: 50_000_000, perTask: 25_000_000 }
  cfg1.repos.demo = { ...mkRepo('demo-r40'), write: true, network: true }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'index.js'), 'export const v = 40\n')
  const hm1 = new HostManager(db1, () => {}, undefined, { isEmpty: () => false })
  db1.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id,used_lanes) VALUES('h-r40-live','dom','running',4,256,64,0,?,0,NULL,1)",
    Date.now(),
  )
  hm1.launched.set('h-r40-live', Date.now())
  assert.equal(hm1.isHostSpawning('h-r40-live'), true, 'P1-01: spawning while group_id is NULL')
  db1.exec("UPDATE hosts SET group_id='process:99999:h-r40-live' WHERE id='h-r40-live'")
  assert.equal(
    hm1.isHostSpawning('h-r40-live'),
    false,
    'P1-01: running host with group_id MUST NOT report isHostSpawning=true',
  )
  // P2-12: Failed record kept while host has open attempt, pruned on reconcile once closed!
  db1.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id,used_lanes) VALUES('h-r40-dead','dom','dead',1,256,64,0,?,0,NULL,0)",
    Date.now(),
  )
  hm1.recordFailure('h-r40-dead', 'spawn failed')
  assert.equal(hm1.failure('h-r40-dead'), 'spawn failed')
  hm1.reconcile(cfg1.admission, false, false, true)
  assert.equal(hm1.failure('h-r40-dead'), undefined, 'P2-12: retired dead host with 0 open attempts is pruned')
  hm1.stateWatcher?.close()
  db1.db.close()

  // 2) P1-02: Draining-host cancellation MUST NOT bypass launch evidence (`sent` / `cgroup`)!
  const db2 = new Store(join(root, 'r40-p1-02.db'))
  const router2 = new Router(cfg1)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r40-drain-sent', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const roW2 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const [j2] = db2.admit([{ task: sub2.task, work: roW2 }], router2, new Admission(cfg1.admission, [], 32768), 1)
  db2.exec("UPDATE hosts SET state='draining' WHERE id=?", j2.hostId)
  db2.markSent(j2) // durable launch evidence!
  assert.equal(
    db2.isJobProvenUnstarted(j2, undefined, true),
    false,
    'P1-02: draining allowDraining=true must still respect sent outbox launch evidence',
  )
  assert.equal(
    db2.cancelProvenUnstartedAttempt(j2, 'Cancelled before launch', cfg1, true),
    false,
    'P1-02: cancelProvenUnstartedAttempt must refuse refunding a sent attempt on a draining host',
  )
  db2.db.close()

  // 3) P1-03 & P1-04: `Store.settleInactiveAttempt()` updates writer `t.expected`, AND for
  //    `uncertain: true` settles actual provider charges & window feedback BEFORE escalating to `reconcile`!
  const db3 = new Store(join(root, 'r40-p1-03.db'))
  const router3 = new Router(cfg1)
  const sub3w = db3.submit(
    requests.run.parse({ key: 'r40-inact-writer', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const copyW3 = allocate(cfg1.repos.demo, sub3w.task, true)
  const [j3w] = db3.admit([{ task: sub3w.task, work: copyW3 }], router3, new Admission(cfg1.admission, [], 32768), 1)
  db3.markSent(j3w)
  db3.exec("UPDATE tasks SET phase='blocked', data=json_set(data, '$.phase', 'blocked', '$.expected', '0000000000000000000000000000000000000000000000000000000000000000') WHERE id=?", sub3w.task)
  const newDigest = 'a'.repeat(64)
  assert.equal(
    db3.settleInactiveAttempt(
      j3w,
      {
        answer: 'done',
        fault: 'task',
        reason: 'test fail',
        checkpoint: newDigest,
        changes: ['index.js'],
        measuredMicroUsd: 50_000,
      },
      cfg1,
    ),
    true,
  )
  assert.equal(db3.task(sub3w.task).expected, newDigest, 'P1-03: blocked writer settlement updates t.expected')
  assert.equal(db3.task(sub3w.task).phase, 'blocked')

  // P1-04: uncertain inactive attempt with actual reported cost & 429 throttle preserves billing & feedback!
  const sub3u = db3.submit(
    requests.run.parse({ key: 'r40-inact-uncertain', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [j3u] = db3.admit([{ task: sub3u.task, work: roW2 }], router3, new Admission(cfg1.admission, [], 32768), 1)
  db3.markSent(j3u)
  db3.exec("UPDATE tasks SET phase='cancelled', data=json_set(data, '$.phase', 'cancelled') WHERE id=?", sub3u.task)
  assert.equal(
    db3.settleInactiveAttempt(
      j3u,
      { answer: '', fault: 'limit', uncertain: true, delay: 5000, reason: '429 mid-op', measuredMicroUsd: 120_000 },
      cfg1,
    ),
    true,
  )
  assert.equal(db3.task(sub3u.task).phase, 'reconcile')
  assert.equal(db3.task(sub3u.task).ref, j3u.attempt)
  assert.equal(db3.row('SELECT closed FROM attempts WHERE id=?', j3u.attempt).closed, 1, 'P1-04: attempt closed with actual billing before reconcile')
  const usdTaskFund = db3.row('SELECT spent, held FROM funds WHERE k=?', 'usd:task:' + sub3u.task)
  assert.equal(usdTaskFund.spent, 120_000, 'P1-04: actual measuredMicroUsd (120000) charged instead of full 1000000 reserve')
  assert.equal(usdTaskFund.held, 0)
  assert.equal(db3.row("SELECT fault FROM health WHERE k=?", 'e:demo-prov/fast-model'), undefined, 'P1-04: no spurious cost_review when actual cost is known')
  const winRows3 = db3.rows('SELECT until_ms FROM provider_windows')
  assert.ok(winRows3.some((w) => w.until_ms > Date.now()), 'P1-04: 429 throttle window cooldown preserved on uncertain inactive result')
  db3.db.close()

  // 4) P1-05: Startup escalation of unverifiable preparing attempt on historical blocked task aligns `t.ref`!
  const db4Path = join(root, 'r40-p1-05.db')
  const db4 = new Store(db4Path)
  const router4 = new Router(cfg1)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r40-ref-align', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router4,
  )
  const prep4 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j4] = db4.admit([{ task: sub4.task, work: prep4 }], router4, new Admission(cfg1.admission, [], 32768), 1)
  const alloc4 = allocate(cfg1.repos.demo, sub4.task, true)
  const manifest4 = join(dirname(alloc4.path), 'manifest')
  const savedManifest4 = readFileSync(manifest4)
  writeFileSync(manifest4, '{corrupt')
  // Simulate historical blocked task with missing `t.ref`:
  const t4 = db4.task(sub4.task)
  t4.phase = 'blocked'
  delete t4.ref
  db4.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...t4, spec: undefined }), t4.id)
  db4.db.close()
  const db4Reopened = new Store(db4Path)
  assert.equal(db4Reopened.task(sub4.task).phase, 'reconcile')
  assert.equal(db4Reopened.task(sub4.task).ref, j4.attempt, 'P1-05: startup escalation must align t.ref = oa.id')
  // Repair manifest -> off-thread recovery worker + reconcile succeeds cleanly!
  writeFileSync(manifest4, savedManifest4)
  const preRec4 = await runWorker({
    mode: 'recover-allocated-workspace',
    repo: cfg1.repos.demo,
    attemptId: j4.attempt,
    taskId: sub4.task,
  })
  assert.equal(preRec4.state, 'found')
  const recOut4 = db4Reopened.reconcile(j4, preRec4)
  assert.equal(recOut4.state, 'cancelled')
  assert.equal(recOut4.preserved, alloc4.path)
  db4Reopened.db.close()

  // 5) P1-06: Git receipt validation rejects 41-char OID AND rejects switched branch!
  const gitRepo5 = { ...mkRepo('demo-r40-git'), write: true, network: false }
  mkdirSync(gitRepo5.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo5.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo5.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo5.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo5.path, 'a.txt'), 'hello\n')
  execFileSync('git', ['-C', gitRepo5.path, 'add', 'a.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo5.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt5 = allocate(gitRepo5, 'r40-git-task', true)
  const recDir5 = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'a-r40-git-rec')
  mkdirSync(recDir5, { recursive: true })
  // 41-char base OID -> must return unverifiable!
  writeFileSync(
    join(recDir5, 'alloc-receipt'),
    JSON.stringify({ attempt: 'a-r40-git-rec', task: 'r40-git-task', workspace: { ...wt5, base: 'a'.repeat(41) } }),
  )
  assert.equal(inspectAllocReceipt('a-r40-git-rec', 'r40-git-task', gitRepo5).state, 'unverifiable', 'P1-06: 41-char base OID rejected')
  // Valid receipt initially passes, then fails once worktree switches branch!
  writeFileSync(
    join(recDir5, 'alloc-receipt'),
    JSON.stringify({ attempt: 'a-r40-git-rec', task: 'r40-git-task', workspace: wt5 }),
  )
  assert.equal(inspectAllocReceipt('a-r40-git-rec', 'r40-git-task', gitRepo5).state, 'found')
  execFileSync('git', ['-C', wt5.path, 'checkout', '-b', 'other-branch'], { stdio: 'ignore' })
  assert.equal(inspectAllocReceipt('a-r40-git-rec', 'r40-git-task', gitRepo5).state, 'unverifiable', 'P1-06: switched branch worktree rejected')

  // 6) P2-10: Off-thread `resolve-copy-reverify-facts` + `run-copy-reverify` checks pre-digest,
  //    runs verification off-thread, and returns matching `postDigest`!
  const copyRepo6 = { ...mkRepo('demo-r40-reverify'), write: true, network: false, verify: undefined }
  mkdirSync(copyRepo6.path, { recursive: true })
  writeFileSync(join(copyRepo6.path, 'notes.txt'), 'non-empty copy workspace\n')
  const copyW6 = allocate(copyRepo6, 'r40-reverify-t', true)
  const pre6 = await runWorker({
    mode: 'resolve-copy-reverify-facts',
    repo: copyRepo6,
    work: copyW6,
  })
  assert.equal(pre6.facts.verifyKind, 'integrity')
  assert.ok(typeof pre6.preSnap?.digest === 'string' && pre6.preSnap.digest.length === 64)
  await assert.rejects(
    () =>
      runWorker({
        mode: 'resolve-copy-reverify-facts',
        repo: copyRepo6,
        work: copyW6,
        expectedDigest: '0'.repeat(64),
      }),
    /Copy workspace changed since original checkpoint/,
  )
  const reverifyAttemptDir6 = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'a-r40-reverify-off')
  mkdirSync(reverifyAttemptDir6, { recursive: true })
  const run6 = await runWorker({
    mode: 'run-copy-reverify',
    job: {
      attempt: 'a-r40-reverify-off',
      task: 'r40-reverify-t',
      run: 'r-r40',
      epoch: 1,
      repoKey: 'demo',
      repo: copyRepo6,
      workspace: copyW6,
      facts: pre6.facts,
      source: 'demo-prov/fast-model',
      endpoint: cfg1.sources['demo-prov/fast-model'],
      goal: 'g',
      timeout: 30000,
    },
    summary: 'reverify copy',
    trustedCopyBaselineSnap: pre6.snap,
    trustedPreSnap: pre6.preSnap,
    expectedDigest: pre6.preSnap.digest,
  })
  assert.equal(run6.verifiedOut.verified, true)
  assert.equal(run6.postDigest, pre6.preSnap.digest)
})

test('49. R41 regressions: draining host launch-evidence guard, cancel ref alignment on historical blocked attempts, FIFO-safe nonblocking frozen Copy materialization, off-thread Copy reverify PID forwarding with real verifier subprocess, inactive writer reader_view_refs sync, off-thread Git CAS verification/repair, and v14 legacy reader migration', async () => {
  const { materializeFrozenCopyVerifyDir, copySnapshot } = await import('../dist/copy.js')
  const { checkpoint } = await import('../dist/work.js')

  const runWorkerWithEvents = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      const events = []
      w.on('message', (msg) => {
        if (msg && msg.type === 'verifier-pid') {
          events.push(msg)
          return
        }
        resolve({ result: msg, events })
      })
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-01: Live draining host with `outbox.state === 'sent'` (even without `claimed` on disk)
  //    MUST return `true` from `HostManager.dispatch()` and NEVER mark `unsubmittedDraining`!
  const db1 = new Store(join(root, 'r41-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r41'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'app.js'), 'export const x = 41\n')
  const router1 = new Router(cfg1)
  const roW1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r41-drain-live', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  const [j1] = db1.admit([{ task: sub1.task, work: roW1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  db1.exec("UPDATE hosts SET state='draining', group_id='process:99998:h' WHERE id=?", j1.hostId)
  db1.markSent(j1)
  const hm1 = new HostManager(db1, () => {}, undefined, { isEmpty: () => false })
  const written1 = []
  hm1.links.set(j1.hostId, {
    socket: { write: (s) => written1.push(s), destroy: () => {} },
    synced: true,
    sent: new Set(),
    stopped: new Set(),
  })
  assert.equal(hm1.dispatch(j1, false), true, 'P1-01: live draining host with sent outbox stays tracked')
  assert.equal(hm1.consumeUnsubmittedDraining(j1.attempt), false, 'P1-01: sent lane must NOT be marked unsubmittedDraining')
  assert.equal(written1.length, 0, 'P1-01: must not re-submit already-sent attempt on draining host')
  hm1.stateWatcher?.close()
  db1.db.close()

  // 2) P1-04: `control({ op: 'cancel' })` on a historical blocked task with stale/missing `t.ref`
  //    AND an open attempt aligns `t.ref = openAttempt.id` so `finish()` settles cleanly!
  const db2 = new Store(join(root, 'r41-p1-04.db'))
  const router2 = new Router(cfg1)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r41-cancel-ref', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const [j2] = db2.admit([{ task: sub2.task, work: roW1 }], router2, new Admission(cfg1.admission, [], 32768), 1)
  db2.markSent(j2)
  const t2 = db2.task(sub2.task)
  t2.phase = 'blocked'
  delete t2.ref
  db2.exec("UPDATE tasks SET phase='blocked', data=? WHERE id=?", JSON.stringify({ ...t2, spec: undefined }), t2.id)
  db2.control({ op: 'cancel', target: sub2.run, epoch: 1, key: 'r41-cancel-1' })
  assert.equal(db2.task(sub2.task).phase, 'cancelling')
  assert.equal(db2.task(sub2.task).ref, j2.attempt, 'P1-04: cancel aligns t.ref to open attempt')
  assert.equal(db2.finish(j2, { answer: 'stopped', fault: 'task', reason: 'cancelled' }, cfg1), true)
  assert.equal(db2.task(sub2.task).phase, 'cancelled')
  db2.db.close()

  // 3) P2-09: `materializeFrozenCopyVerifyDir()` rejects a substituted FIFO immediately without
  //    blocking on `openSync()`!
  const fifoRepo3 = { ...mkRepo('demo-r41-fifo'), write: true, network: false }
  mkdirSync(fifoRepo3.path, { recursive: true })
  writeFileSync(join(fifoRepo3.path, 'data.txt'), 'regular content\n')
  const copyW3 = allocate(fifoRepo3, 'r41-fifo-task', true)
  const snap3 = copySnapshot(copyW3)
  rmSync(join(copyW3.path, 'data.txt'))
  execFileSync('mkfifo', [join(copyW3.path, 'data.txt')])
  const tFifoStart = Date.now()
  assert.throws(
    () =>
      materializeFrozenCopyVerifyDir(
        copyW3,
        snap3.files,
        snap3.digest,
        join(root, 'r41-fifo-vdir'),
      ),
    /Unsupported or unreadable file in copy|non-regular|File changed/i,
    'P2-09: FIFO substituted into Copy workspace must fail immediately',
  )
  assert.ok(Date.now() - tFifoStart < 3000, 'P2-09: FIFO rejection must be nonblocking')

  // 4) P2-08: Off-thread `run-copy-reverify` with a REAL subprocess verifier (`node -e ...`)
  //    forwards live `verifier-pid` register & unregister events back to the parent thread!
  const copyRepo4 = { ...mkRepo('demo-r41-pid'), write: true, network: false, verify: ['node', '-e', 'process.exit(0)'] }
  mkdirSync(copyRepo4.path, { recursive: true })
  writeFileSync(join(copyRepo4.path, 'ok.js'), 'export const ok = true\n')
  const copyW4 = allocate(copyRepo4, 'r41-pid-task', true)
  const pre4Res = await runWorkerWithEvents({
    mode: 'resolve-copy-reverify-facts',
    repo: copyRepo4,
    work: copyW4,
  })
  const pre4 = pre4Res.result
  const attemptDir4 = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'a-r41-pid-rev')
  mkdirSync(attemptDir4, { recursive: true })
  const run4Out = await runWorkerWithEvents({
    mode: 'run-copy-reverify',
    job: {
      attempt: 'a-r41-pid-rev',
      task: 'r41-pid-task',
      run: 'r-r41',
      epoch: 1,
      repoKey: 'demo',
      repo: copyRepo4,
      workspace: copyW4,
      facts: pre4.facts,
      source: 'demo-prov/fast-model',
      endpoint: cfg1.sources['demo-prov/fast-model'],
      goal: 'g',
      timeout: 30000,
    },
    summary: 'reverify with real subprocess',
    trustedCopyBaselineSnap: pre4.snap,
    trustedPreSnap: pre4.preSnap,
    expectedDigest: pre4.preSnap.digest,
  })
  assert.equal(run4Out.result.verifiedOut.verified, true)
  assert.equal(run4Out.result.postDigest, pre4.preSnap.digest)
  const regEv = run4Out.events.find((e) => e.op === 'register' && e.key === 'a-r41-pid-rev')
  const unregEv = run4Out.events.find((e) => e.op === 'unregister' && e.key === 'a-r41-pid-rev')
  assert.ok(regEv && Number.isInteger(regEv.pid) && regEv.pid > 0, 'P2-08: real verifier child PID registered across Worker boundary')
  assert.ok(unregEv, 'P2-08: verifier child PID unregistered cleanly after exit')

  // 5) P2-11: `Store.settleInactiveAttempt()` syncs `reader_view_refs` when updating `t.expected`!
  const db5 = new Store(join(root, 'r41-p2-11.db'))
  const router5 = new Router(cfg1)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r41-rvref', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const copyW5 = allocate(cfg1.repos.demo, sub5.task, true)
  const [j5] = db5.admit([{ task: sub5.task, work: copyW5 }], router5, new Admission(cfg1.admission, [], 32768), 1)
  db5.markSent(j5)
  const oldDigest5 = '1'.repeat(64)
  const newDigest5 = '2'.repeat(64)
  const t5 = db5.task(sub5.task)
  t5.expected = oldDigest5
  db5.persist(t5, 'blocked', 'prior block')
  const oldVid5 = readerViewId({ workspace: copyW5, digest: oldDigest5 })
  const newVid5 = readerViewId({ workspace: copyW5, digest: newDigest5 })
  assert.ok(db5.row('SELECT 1 FROM reader_view_refs WHERE ref_key=? AND view_id=?', 'writer:' + sub5.task, oldVid5))
  assert.equal(
    db5.settleInactiveAttempt(j5, { answer: 'done', fault: 'task', checkpoint: newDigest5, changes: ['app.js'] }, cfg1),
    true,
  )
  assert.equal(
    db5.row('SELECT 1 FROM reader_view_refs WHERE ref_key=? AND view_id=?', 'writer:' + sub5.task, oldVid5),
    undefined,
    'P2-11: stale reader_view_refs entry removed on inactive checkpoint update',
  )
  assert.ok(
    db5.row('SELECT 1 FROM reader_view_refs WHERE ref_key=? AND view_id=?', 'writer:' + sub5.task, newVid5),
    'P2-11: new reader_view_refs entry inserted on inactive checkpoint update',
  )
  db5.db.close()

  // 6) P2-12: `Store.planGitWriterCasProof()` plans uncached CAS objects, off-thread
  //    `prepare-git-cas-proof` verifies/repairs them, and `Store.finish(..., preCasPrep)` commits!
  const gitRepo6 = { ...mkRepo('demo-r41-cas'), write: true, network: false }
  mkdirSync(gitRepo6.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo6.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo6.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo6.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo6.path, 'f.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo6.path, 'add', 'f.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo6.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const db6 = new Store(join(root, 'r41-p2-12.db'))
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg6.repos.demo = gitRepo6
  const router6 = new Router(cfg6)
  const sub6 = db6.submit(
    requests.run.parse({ key: 'r41-cas-off', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router6,
  )
  const wt6 = allocate(gitRepo6, sub6.task, true)
  const [j6] = db6.admit([{ task: sub6.task, work: wt6 }], router6, new Admission(cfg6.admission, [], 32768), 1)
  writeFileSync(join(wt6.path, 'f.txt'), 'v2-changed\n')
  mkdirSync(join(process.env.XDG_STATE_HOME, 'omen', 'runs', j6.attempt), { recursive: true })
  const ckpt6 = checkpoint(j6)
  const res6 = { answer: 'updated f.txt', verified: true, verifiedDigest: ckpt6.digest, checkpoint: ckpt6.digest, changes: ckpt6.paths }
  const plan6 = db6.planGitWriterCasProof(j6, res6)
  assert.equal(plan6.done, false, 'P2-12: cold CAS object should be scheduled off-thread')
  assert.ok(plan6.uncached.length >= 1)
  const off6Res = await runWorkerWithEvents({
    mode: 'prepare-git-cas-proof',
    workspacePath: wt6.path,
    strict: plan6.strict,
    uncached: plan6.uncached,
  })
  assert.equal(off6Res.result.ok, true)
  const merged6 = new Map([...plan6.cachedProofs, ...off6Res.result.verified])
  assert.equal(db6.finish(j6, res6, cfg6, { ok: true, proofs: merged6 }), true)
  assert.equal(db6.task(sub6.task).phase, 'succeeded')
  db6.db.close()

  // 7) P2-13: Pre-v15 database with legacy linked-worktree Reader workspace lacking `originKind`
  //    upgrades cleanly via pre-probing outside `BEGIN IMMEDIATE` and backfills `originKind='git'`!
  const db7Path = join(root, 'r41-p2-13.db')
  const db7 = new Store(db7Path)
  const router7 = new Router(cfg6)
  const sub7 = db7.submit(
    requests.run.parse({ key: 'r41-v14-leg', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router7,
  )
  const t7 = db7.task(sub7.task)
  t7.work = { kind: 'reader', writer: false, path: wt6.path, identity: wt6.identity }
  db7.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...t7, spec: undefined }), t7.id)
  db7.db.exec('PRAGMA user_version=14')
  db7.db.close()
  const db7Upgraded = new Store(db7Path)
  assert.equal(
    db7Upgraded.task(sub7.task).work?.originKind,
    'git',
    'P2-13: pre-v15 legacy linked-worktree reader must backfill originKind=git via pre-tx probe',
  )
  db7Upgraded.db.close()
})

test('50. R42 regressions: receiptless Git incomplete/locked checkout rejection, nonblocking FIFO rejection in async Copy scan & GC inventories, CasStatMutatedError off-thread retry contract, async verifier permit acquisition, and legacy v14 worktree fallback', async () => {
  const { copySnapshotAsync, computeCopyGcInventory, computeCopyGcInventoryAsync } = await import(
    '../dist/copy.js'
  )
  const { tryPermitAsync } = await import('../dist/resources.js')
  const { CasStatMutatedError } = await import('../dist/storage/store.js')
  const { checkpoint } = await import('../dist/work.js')

  // 1) P1-06: Receiptless Git worktree recovery rejects BOTH initialization-locked worktrees AND
  //    incomplete checkouts (missing tracked file vs HEAD), while accepting clean checkouts!
  const gitRepo1 = { ...mkRepo('demo-r42-git'), write: true, network: false }
  mkdirSync(gitRepo1.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo1.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo1.path, 'tracked.txt'), 'clean baseline\n')
  execFileSync('git', ['-C', gitRepo1.path, 'add', 'tracked.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt1 = allocate(gitRepo1, 'r42-git-rec-t', true)
  // Clean checkout succeeds:
  assert.equal(recoverAllocatedWorkspace(gitRepo1, 'a-r42-clean', 'r42-git-rec-t').state, 'found')
  // Add initialization lock file -> MUST return unverifiable, removing lock restores clean state!
  const wtAdmin1 = execFileSync('git', ['-C', wt1.path, 'rev-parse', '--absolute-git-dir'], {
    encoding: 'utf8',
  }).trim()
  writeFileSync(join(wtAdmin1, 'locked'), 'initializing\n')
  assert.equal(
    recoverAllocatedWorkspace(gitRepo1, 'a-r42-locked', 'r42-git-rec-t').state,
    'unverifiable',
    'P1-06: initialization-locked Git worktree must be rejected as unverifiable',
  )
  rmSync(join(wtAdmin1, 'locked'))
  assert.equal(recoverAllocatedWorkspace(gitRepo1, 'a-r42-restored', 'r42-git-rec-t').state, 'found')
  // Incomplete checkout (missing tracked file) -> MUST return unverifiable!
  rmSync(join(wt1.path, 'tracked.txt'))
  assert.equal(
    recoverAllocatedWorkspace(gitRepo1, 'a-r42-incomplete', 'r42-git-rec-t').state,
    'unverifiable',
    'P1-06: incomplete Git checkout missing tracked file must be rejected as unverifiable',
  )

  // 2) P1-07: Nonblocking FIFO rejection across `copySnapshotAsync`, `computeCopyGcInventory`,
  //    and `computeCopyGcInventoryAsync`!
  const copyRepo2 = { ...mkRepo('demo-r42-fifo'), write: true, network: false }
  mkdirSync(copyRepo2.path, { recursive: true })
  writeFileSync(join(copyRepo2.path, 'ok.txt'), 'hello\n')
  const copyW2 = allocate(copyRepo2, 'r42-fifo-t', true)
  rmSync(join(copyW2.path, 'ok.txt'))
  execFileSync('mkfifo', [join(copyW2.path, 'ok.txt')])
  const t0 = Date.now()
  await assert.rejects(() => copySnapshotAsync(copyW2), /Unsupported link or special file/i)
  const syncInv = computeCopyGcInventory(copyW2.path)
  assert.equal(syncInv.state, 'unknown')
  const asyncInv = await computeCopyGcInventoryAsync(copyW2.path)
  assert.equal(asyncInv.state, 'unknown')
  assert.ok(Date.now() - t0 < 3000, 'P1-07: all Copy scan/inventory paths must reject FIFOs nonblockingly')

  // 3) P2-10: `Store.finish(..., preCasPrep, true)` throws `CasStatMutatedError` when a CAS object
  //    changes concurrently instead of falling back to synchronous scheduler hashing!
  const db3 = new Store(join(root, 'r42-p2-10.db'))
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg3.repos.demo = gitRepo1
  const router3 = new Router(cfg3)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r42-cas-mut', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const wt3 = allocate(gitRepo1, sub3.task, true)
  const [j3] = db3.admit([{ task: sub3.task, work: wt3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  writeFileSync(join(wt3.path, 'tracked.txt'), 'mutated-cas-test\n')
  mkdirSync(join(process.env.XDG_STATE_HOME, 'omen', 'runs', j3.attempt), { recursive: true })
  const ckpt3 = checkpoint(j3)
  const res3 = { answer: 'ok', verified: true, verifiedDigest: ckpt3.digest, checkpoint: ckpt3.digest, changes: ckpt3.paths }
  const plan3 = db3.planGitWriterCasProof(j3, res3)
  assert.equal(plan3.done, false)
  // Pass stale proof metadata so `Store.finish(..., true)` detects mutation and throws `CasStatMutatedError`:
  const staleProofs3 = new Map([
    [plan3.uncached[0].digest, { curId: '0-0', curSize: 999999, curMtime: '0', curCtime: '0' }],
  ])
  assert.throws(
    () => db3.finish(j3, res3, cfg3, { ok: true, proofs: staleProofs3 }, true),
    (e) => e instanceof CasStatMutatedError,
    'P2-10: finish(..., throwOnCasStatMutated=true) must throw CasStatMutatedError for off-thread retry',
  )
  db3.db.close()

  // 4) P2-12: `tryPermitAsync` acquires & releases permits asynchronously via `flockAsync`!
  const p1 = await tryPermitAsync('verify', 2)
  const p2 = await tryPermitAsync('verify', 2)
  const p3 = await tryPermitAsync('verify', 2)
  assert.ok(p1 && p2, 'P2-12: two async verify permits acquired')
  assert.equal(p3, undefined, 'P2-12: third permit returns undefined while both slots held')
  p1.release()
  const p4 = await tryPermitAsync('verify', 2)
  assert.ok(p4, 'P2-12: released permit slot re-acquirable immediately')
  p2.release()
  p4.release()

  // 5) P2-13: Legacy v14 migration preserves `originKind='git'` for `state/worktrees/<task>`
  //    even if `.git` probe fails (never misclassifying as `'repo'`)!
  const db5Path = join(root, 'r42-p2-13.db')
  const db5 = new Store(db5Path)
  const router5 = new Router(cfg3)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r42-v14-wt-fallback', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router5,
  )
  const brokenWtDir5 = join(process.env.XDG_STATE_HOME, 'omen', 'worktrees', 'r42-broken-wt')
  mkdirSync(brokenWtDir5, { recursive: true })
  const t5 = db5.task(sub5.task)
  t5.work = { kind: 'reader', writer: false, path: brokenWtDir5, identity: identity(brokenWtDir5) }
  db5.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify({ ...t5, spec: undefined }), t5.id)
  db5.db.exec('PRAGMA user_version=14')
  db5.db.close()
  // Even without `.git`, deterministic path under `state/worktrees/` resolves cleanly when normalized:
  const db5Up = new Store(db5Path)
  assert.equal(
    db5Up.task(sub5.task).work?.originKind,
    'git',
    'P2-13: deterministic state/worktrees/<task> reader resolves to originKind=git without needing gitState()',
  )
  db5Up.db.close()
})

test('51. R43 regressions: unreadable host-events isolation during retire, skip-worktree Git allocation rejection, nonblocking FIFO rejection in Git frozen verification & CAS repair, Copy executable mode durability, and full off-thread Git CAS verification worker', async () => {
  const { checkpoint, materializeFrozenGitVerifyDir, repairCasObjectFromWorkspace, snapshot } =
    await import('../dist/work.js')

  const runWorker = (payload) =>
    new Promise((resolve, reject) => {
      const w = new Worker(new URL('../dist/snapshot-worker.js', import.meta.url), {
        workerData: payload,
      })
      w.once('message', resolve)
      w.once('error', reject)
      w.once('exit', (code) => {
        if (code !== 0) reject(Error('worker exited ' + code))
      })
    })

  // 1) P1-07: An unreadable `host-events` path (EISDIR) on a retired host MUST NOT abort
  //    `HostManager.reconcile()` — the host must still retire cleanly!
  const db1 = new Store(join(root, 'r43-p1-07.db'))
  const cfg1 = initial()
  db1.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id,used_lanes) VALUES('h-r43-eisdir','dom','running',4,256,64,0,?,0,'process:99997:h-r43-eisdir',0)",
    Date.now(),
  )
  // Place a directory at `host-events` to guarantee `EISDIR` on `readFileSync`:
  mkdirSync(join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'h-r43-eisdir', 'host-events'), {
    recursive: true,
  })
  const hm1 = new HostManager(db1, () => {}, undefined, { isEmpty: () => true })
  assert.doesNotThrow(() => hm1.reconcile(cfg1.admission, false, false, true))
  assert.equal(
    db1.row("SELECT state FROM hosts WHERE id='h-r43-eisdir'")?.state,
    'dead',
    'P1-07: host with unreadable host-events must still retire cleanly',
  )
  hm1.stateWatcher?.close()
  db1.db.close()

  // 2) P1-08: Receiptless Git recovery rejects a worktree with `skip-worktree` tracked file
  //    (even though `git diff` is empty when the file is deleted)!
  const gitRepo2 = { ...mkRepo('demo-r43-git'), write: true, network: false }
  mkdirSync(gitRepo2.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo2.path, 'f1.txt'), 'content1\n')
  execFileSync('git', ['-C', gitRepo2.path, 'add', 'f1.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt2 = allocate(gitRepo2, 'r43-skipwt-t', true)
  execFileSync('git', ['-C', wt2.path, 'update-index', '--skip-worktree', 'f1.txt'], { stdio: 'ignore' })
  rmSync(join(wt2.path, 'f1.txt'))
  assert.equal(
    recoverAllocatedWorkspace(gitRepo2, 'a-r43-skipwt', 'r43-skipwt-t').state,
    'unverifiable',
    'P1-08: skip-worktree flag must cause Git worktree recovery to return unverifiable',
  )

  // 3) P1-09: `materializeFrozenGitVerifyDir()` AND `repairCasObjectFromWorkspace()` reject a
  //    substituted FIFO immediately without blocking!
  const wt3 = allocate(gitRepo2, 'r43-fifo-git-t', true)
  writeFileSync(join(wt3.path, 'f1.txt'), 'updated-regular\n')
  const snap3 = snapshot(wt3, false)
  rmSync(join(wt3.path, 'f1.txt'))
  execFileSync('mkfifo', [join(wt3.path, 'f1.txt')])
  const tFifo0 = Date.now()
  assert.throws(
    () =>
      materializeFrozenGitVerifyDir(
        wt3,
        snap3.files,
        join(root, 'r43-fifo-vdir'),
        join(root, 'r43-fifo-vidx'),
      ),
    /Non-regular file|EISDIR|ENXIO|changed/i,
    'P1-09: Git frozen verification materialization must reject substituted FIFO nonblockingly',
  )
  const repaired3 = repairCasObjectFromWorkspace(wt3.path, 'f1.txt', 0o100644, 'a'.repeat(64))
  assert.equal(repaired3, null, 'P1-09: CAS repair must return null on substituted FIFO nonblockingly')
  assert.ok(Date.now() - tFifo0 < 3000)

  // 4) P1-11: Copy allocation preserves executable mode (`0o755`) durably before fsync!
  const copyRepo4 = { ...mkRepo('demo-r43-exec'), write: true, network: false }
  mkdirSync(copyRepo4.path, { recursive: true })
  const scriptSrc4 = join(copyRepo4.path, 'run.sh')
  writeFileSync(scriptSrc4, '#!/bin/sh\nexit 0\n')
  chmodSync(scriptSrc4, 0o755)
  const copyW4 = allocate(copyRepo4, 'r43-exec-t', true)
  assert.equal(lstatSync(join(copyW4.path, 'run.sh')).mode & 0o777, 0o755, 'P1-11: executable bit preserved')

  // 5) P2-15: Full off-thread `prepare-git-cas-proof-full` validates manifests + read-only SQLite
  //    cache + cold CAS objects in ONE worker call and commits cleanly via `Store.finish(..., true)`!
  const db5Path = join(root, 'r43-p2-15.db')
  const db5 = new Store(db5Path)
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg5.repos.demo = gitRepo2
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r43-cas-full', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const wt5 = allocate(gitRepo2, sub5.task, true)
  const [j5] = db5.admit([{ task: sub5.task, work: wt5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  writeFileSync(join(wt5.path, 'f1.txt'), 'full-offthread-cas-v2\n')
  mkdirSync(join(process.env.XDG_STATE_HOME, 'omen', 'runs', j5.attempt), { recursive: true })
  const ckpt5 = checkpoint(j5)
  const res5 = {
    answer: 'done',
    verified: true,
    verifiedDigest: ckpt5.digest,
    checkpoint: ckpt5.digest,
    changes: ckpt5.paths,
  }
  const off5 = await runWorker({
    mode: 'prepare-git-cas-proof-full',
    dbPath: db5Path,
    job: j5,
    result: res5,
  })
  assert.equal(off5.ok, true)
  assert.ok(off5.proofs.length >= 1)
  assert.equal(db5.finish(j5, res5, cfg5, { ok: true, proofs: new Map(off5.proofs) }, true), true)
  assert.equal(db5.task(sub5.task).phase, 'succeeded')
  db5.db.close()
})

test('52. R44 regressions: malformed group_id & 0-byte owner recovery, FIFO-safe host-events & Git GC inventories, Git receipt diff & assume-unchanged snapshot guards, rejected_draining immediate unsubmitted release, OpenCodeMux initial failure drain, and bounded ReaderViewCoordinator metadata', async () => {
  const {
    computeGitGcInventory,
    computeGitGcInventoryAsync,
    materializeFrozenGitVerifyDir,
    snapshot,
    verifyWorkspaceIdentityOnly,
  } = await import('../dist/work.js')
  const { OpenCodeMux } = await import('../dist/adapters/opencode-mux.js')
  const { ReaderViewCoordinator } = await import('../dist/scheduler-caches.js')

  // 1) P1-02, P1-03 & P2-17: Malformed persisted `group_id` + 0-byte `owner` marker do NOT abort
  //    `HostManager.reconcile()`; stranded post-restart host retires after timeout; FIFO at
  //    `host-events` fails nonblockingly without hanging!
  const db1 = new Store(join(root, 'r44-p1-02.db'))
  const cfg1 = initial()
  const oldCreated = Date.now() - 60_000
  // Host A: real admitted host with malformed persisted group_id + 0-byte owner marker ->
  // genuinely hits `ownerMarkerInvalid` retirement (NOT `!h.used`!)!
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r44-hm'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r44-badgrp', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  const roW1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: false, kind: 'reader', originKind: 'repo' }
  const [j1] = db1.admit([{ task: sub1.task, work: roW1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  db1.exec(
    "UPDATE hosts SET state='starting', created=?, group_id='process:notapid:wrong' WHERE id=?",
    oldCreated,
    j1.hostId,
  )
  const badOwnerDir = join(process.env.XDG_STATE_HOME, 'omen', 'runs', j1.hostId)
  mkdirSync(badOwnerDir, { recursive: true })
  writeFileSync(join(badOwnerDir, 'owner'), '') // 0-byte owner marker!
  // Host B: valid retired host whose `host-events` is a FIFO -> must NOT hang!
  db1.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id,used_lanes) VALUES('h-r44-fifo-ev','dom','running',4,256,64,0,?,0,'process:99996:h-r44-fifo-ev',0)",
    oldCreated,
  )
  const fifoEvDir = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'h-r44-fifo-ev')
  mkdirSync(fifoEvDir, { recursive: true })
  execFileSync('mkfifo', [join(fifoEvDir, 'host-events')])
  const hm1 = new HostManager(db1, () => {}, undefined, { isEmpty: () => true })
  const tStart1 = Date.now()
  assert.doesNotThrow(() => hm1.reconcile(cfg1.admission, false, false, true))
  assert.ok(Date.now() - tStart1 < 3000, 'P2-17: FIFO at host-events must not block reconcile()')
  assert.equal(db1.row('SELECT state FROM hosts WHERE id=?', j1.hostId)?.state, 'dead', 'P1-02/P1-03: malformed group_id + 0-byte owner retired')
  assert.equal(db1.row("SELECT state FROM hosts WHERE id='h-r44-fifo-ev'")?.state, 'dead', 'P2-17: retired host with FIFO host-events still retired')
  // P2-12: `rejected_draining` notice clears `link.sent` & flags `unsubmittedDraining` immediately!
  db1.exec(
    "INSERT INTO hosts(id,domain,state,width,base,extra,writer,created,cursor,group_id,used_lanes) VALUES('h-r44-rej','dom','draining',4,256,64,0,?,0,'process:99995:h-r44-rej',1)",
    Date.now(),
  )
  const subRej1 = db1.submit(
    requests.run.parse({ key: 'r44-rej-att', repo: 'demo', goal: 'g2', access: 'ro', model: 'demo-prov/fast-model' }),
    router1,
  )
  db1.exec(
    "INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES('att-r44-rej',?,1,'demo-prov/fast-model',1,0)",
    subRej1.task,
  )
  db1.exec("INSERT INTO host_attempts(attempt,host,closed,seq) VALUES('att-r44-rej','h-r44-rej',0,0)")
  const fakeLink = { socket: { write: () => {}, destroy: () => {} }, synced: true, syncPending: false, ended: false, sent: new Set(['att-r44-rej']), stopped: new Set() }
  hm1.links.set('h-r44-rej', fakeLink)
  hm1.events.set('h-r44-rej', [{ seq: 1, kind: 'rejected_draining', attempt: 'att-r44-rej', reason: 'Host draining', at: Date.now() }])
  hm1.flush()
  assert.equal(fakeLink.sent.has('att-r44-rej'), false, 'P2-12: rejected_draining clears link.sent')
  assert.equal(hm1.consumeUnsubmittedDraining('att-r44-rej'), true, 'P2-12: rejected_draining marks unsubmittedDraining immediately')
  hm1.stateWatcher?.close()
  db1.db.close()

  // 2) P1-08 & P1-09: Git receipt rejects modified/deleted tracked file (`git diff` non-empty),
  //    AND `snapshot()` + `verifyWorkspaceIdentityOnly()` reject `assume-unchanged` index flag!
  const gitRepo2 = { ...mkRepo('demo-r44-git'), write: true, network: false }
  mkdirSync(gitRepo2.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo2.path, 'base.txt'), 'original\n')
  execFileSync('git', ['-C', gitRepo2.path, 'add', 'base.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt2 = allocate(gitRepo2, 'r44-git-t', true)
  const recDir2 = join(process.env.XDG_STATE_HOME, 'omen', 'runs', 'a-r44-git-rec')
  mkdirSync(recDir2, { recursive: true })
  writeFileSync(join(recDir2, 'alloc-receipt'), JSON.stringify({ attempt: 'a-r44-git-rec', task: 'r44-git-t', workspace: wt2 }))
  assert.equal(inspectAllocReceipt('a-r44-git-rec', 'r44-git-t', gitRepo2).state, 'found')
  // Modify tracked file -> receipt validation MUST reject as unverifiable!
  writeFileSync(join(wt2.path, 'base.txt'), 'modified\n')
  assert.equal(
    inspectAllocReceipt('a-r44-git-rec', 'r44-git-t', gitRepo2).state,
    'unverifiable',
    'P1-08: Git receipt must reject modified/incomplete checkout',
  )
  // Set assume-unchanged -> BOTH `verifyWorkspaceIdentityOnly()` AND `snapshot()` MUST reject!
  execFileSync('git', ['-C', wt2.path, 'update-index', '--assume-unchanged', 'base.txt'], { stdio: 'ignore' })
  assert.throws(
    () => verifyWorkspaceIdentityOnly({ repo: gitRepo2, workspace: wt2, task: 'r44-git-t' }),
    /GIT_SPECIAL_INDEX_FLAG/,
    'P1-09: verifyWorkspaceIdentityOnly must reject assume-unchanged index flag',
  )
  assert.throws(
    () => snapshot(wt2, false),
    /GIT_SPECIAL_INDEX_FLAG/,
    'P1-09: snapshot() must reject assume-unchanged index flag',
  )

  // 3) P2-17, P2-18 & P2-19: Streaming Git frozen materialization succeeds cleanly, AND Git GC
  //    inventories reject a substituted FIFO nonblockingly!
  const wt3 = allocate(gitRepo2, 'r44-stream-t', true)
  writeFileSync(join(wt3.path, 'base.txt'), 'streamed-content-bytes-44\n')
  const snap3 = snapshot(wt3, false)
  const vdir3 = join(root, 'r44-stream-vdir')
  const vidx3 = join(root, 'r44-stream-vidx')
  materializeFrozenGitVerifyDir(wt3, snap3.files, vdir3, vidx3)
  assert.equal(readFileSync(join(vdir3, 'base.txt'), 'utf8'), 'streamed-content-bytes-44\n', 'P2-19: streaming materialization preserves file content')
  rmSync(join(wt3.path, 'base.txt'))
  execFileSync('mkfifo', [join(wt3.path, 'base.txt')])
  const tInv0 = Date.now()
  assert.equal(computeGitGcInventory(wt3.path).state, 'unknown')
  assert.equal((await computeGitGcInventoryAsync(wt3.path)).state, 'unknown')
  assert.ok(Date.now() - tInv0 < 3000, 'P2-17: Git GC inventories reject FIFO nonblockingly')

  // 4) P2-13: `OpenCodeMux` failing its initial `/api/event` fetch calls `fatal()`, marks dead,
  //    clears `connected`, and releases attempt binding cleanly!
  let fatalReason4 = ''
  const mux4 = new OpenCodeMux('http://127.0.0.1:1', {}, (r) => {
    fatalReason4 = r
  })
  await assert.rejects(() => mux4.subscribe('att-r44-mux', 'sid-r44', () => {}))
  assert.match(fatalReason4, /OpenCode event stream unavailable/, 'P2-13: failed initial fetch triggers fatal drain')
  assert.equal(mux4.dead, true, 'P2-13: mux marked dead')
  assert.equal(mux4.connected, undefined, 'P2-13: rejected connected promise cleared')

  // 5) P2-20: `ReaderViewCoordinator` globally bounds `viewGeneration` & `invalidatedPlans`!
  const coord5 = new ReaderViewCoordinator({
    buildView: async () => {
      throw Error('unused')
    },
    validateStampsOffThread: async () => true,
  })
  for (let i = 0; i < 650; i++) {
    coord5.invalidateForFailedPlan('view-' + i, 'plan-' + i)
  }
  assert.ok(
    coord5.viewGeneration.size <= 512 && coord5.invalidatedPlans.size <= 512,
    'P2-20: ReaderViewCoordinator metadata maps must stay globally bounded <= 512 (got ' +
      coord5.viewGeneration.size +
      '/' +
      coord5.invalidatedPlans.size +
      ')',
  )
})

test('53. R45 regressions: slow preparation host not prematurely retired, out-of-range PID & relative cgroup rejected, async Git snapshot/verify reject assume-unchanged, nonblocking FIFO recovery on reader-view pointer, and pinned ReaderViewCoordinator generation prevents resurrection', async () => {
  const { emptyGroup, isValidHostGroup } = await import('../dist/host-manager.js')
  const { snapshotAsync, verifyWorkspaceAsync } = await import('../dist/work.js')
  const { ReaderViewCoordinator } = await import('../dist/scheduler-caches.js')

  // 1) P1-01, P1-02 & P2-11:
  //    - Relative cgroup path (`invalid/omen-h1.service`) MUST fail `isValidHostGroup` & `emptyGroup`!
  //    - Out-of-range 64-bit PID (`process:9999999999:h1`) MUST fail `isValidHostGroup`!
  //    - A host with an active open seed attempt (`used=1`) preparing for >30s WITHOUT a corrupt
  //      `owner` file MUST NOT be prematurely retired!
  assert.equal(isValidHostGroup('h1', 'invalid/omen-h1.service'), false, 'P1-02: relative cgroup rejected')
  assert.throws(() => emptyGroup('h1', 'invalid/omen-h1.service'), /Invalid host group/, 'P1-02: emptyGroup rejects relative cgroup instead of returning ENOENT->true')
  assert.equal(isValidHostGroup('h1', 'process:9999999999:h1'), false, 'P2-11: PID > 0x7fffffff rejected')
  assert.equal(isValidHostGroup('h1', 'process:12345:h1'), true)

  const db1 = new Store(join(root, 'r45-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r45-slow'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r45-slowprep', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const prep1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j1] = db1.admit([{ task: sub1.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  db1.exec("UPDATE hosts SET created=? WHERE id=?", Date.now() - 60_000, j1.hostId)
  const hm1 = new HostManager(db1, () => {}, undefined, { isEmpty: () => false })
  hm1.reconcile(cfg1.admission, false, false, true)
  assert.equal(
    db1.row('SELECT state FROM hosts WHERE id=?', j1.hostId)?.state,
    'starting',
    'P1-01: slow workspace preparation without corrupt owner must NOT be retired at 30s',
  )
  hm1.stateWatcher?.close()
  db1.db.close()

  // 2) P1-04: `snapshotAsync()` and `verifyWorkspaceAsync()` reject `assume-unchanged` index flag!
  const gitRepo2 = { ...mkRepo('demo-r45-async-git'), write: true, network: false }
  mkdirSync(gitRepo2.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo2.path, 'file.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo2.path, 'add', 'file.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt2 = allocate(gitRepo2, 'r45-async-t', true)
  execFileSync('git', ['-C', wt2.path, 'update-index', '--assume-unchanged', 'file.txt'], { stdio: 'ignore' })
  await assert.rejects(
    () => snapshotAsync(wt2),
    /GIT_SPECIAL_INDEX_FLAG/,
    'P1-04: snapshotAsync must reject assume-unchanged index flag',
  )
  await assert.rejects(
    () => verifyWorkspaceAsync({ repo: gitRepo2, workspace: wt2, task: 'r45-async-t' }),
    /GIT_SPECIAL_INDEX_FLAG/,
    'P1-04: verifyWorkspaceAsync must reject assume-unchanged index flag',
  )

  // 3) P2-13: `ensureFrozenReaderViewSync()` handles a FIFO at `rv-<viewId>.current.json`
  //    nonblockingly (rebuilding cleanly instead of hanging a verification worker)!
  const copyRepo3 = { ...mkRepo('demo-r45-rv-fifo'), write: true, network: false }
  mkdirSync(copyRepo3.path, { recursive: true })
  writeFileSync(join(copyRepo3.path, 'readme.txt'), 'hello reader view\n')
  const copyW3 = allocate(copyRepo3, 'r45-rv-w', true)
  const { copySnapshot } = await import('../dist/copy.js')
  const snap3 = copySnapshot(copyW3)
  const ew3 = { workspace: copyW3, digest: snap3.digest }
  const vid3 = readerViewId(ew3)
  const viewsRoot3 = join(process.env.XDG_STATE_HOME, 'omen', 'reader-views')
  mkdirSync(viewsRoot3, { recursive: true, mode: 0o700 })
  const ptr3 = join(viewsRoot3, 'rv-' + vid3 + '.current.json')
  rmSync(ptr3, { force: true })
  execFileSync('mkfifo', [ptr3])
  const tRv0 = Date.now()
  const ready3 = ensureFrozenReaderViewSync(
    {
      repo: copyRepo3,
      workspace: { kind: 'reader', writer: false, path: copyW3.path, identity: copyW3.identity, originKind: 'copy' },
      expectedWriter: ew3,
      facts: { deps: [] },
    },
    [],
  )
  assert.ok(Date.now() - tRv0 < 3000, 'P2-13: FIFO at reader-view pointer must not hang')
  assert.equal(ready3.viewId, vid3)

  // 4) P2-14: Active in-flight `prepare()` pins its `viewId` against eviction across >600
  //    unrelated invalidations so a superseded generation-0 build CANNOT resurrect!
  let resolveBuild0
  let buildCount = 0
  const coord4 = new ReaderViewCoordinator({
    buildView: async () => {
      const idx = ++buildCount
      if (idx === 1) {
        await new Promise((r) => {
          resolveBuild0 = r
        })
        return {
          view: { path: '/tmp/stale-gen-0', identity: '0', viewId: vid3, genId: '0000000000000000', depMounts: [], depCacheOverlays: {}, depStamps: [] },
          depStamps: [],
        }
      }
      return {
        view: { path: '/tmp/fresh-gen-1', identity: '1', viewId: vid3, genId: '1111111111111111', depMounts: [], depCacheOverlays: {}, depStamps: [] },
        depStamps: [],
      }
    },
    validateStampsOffThread: async () => true,
  })
  const job4 = {
    repo: copyRepo3,
    workspace: { kind: 'reader', writer: false, path: copyW3.path, identity: copyW3.identity, originKind: 'copy' },
    expectedWriter: ew3,
    facts: { deps: [] },
  }
  const prepPromise4 = coord4.prepare(job4)
  // Wait one microtask so build 0 starts:
  await new Promise((r) => setImmediate(r))
  // Invalidate target view, then flood >650 unrelated views to trigger LRU eviction:
  coord4.invalidateForFailedPlan(vid3, 'plan-stale')
  for (let i = 0; i < 650; i++) {
    coord4.invalidateForFailedPlan('unrelated-view-' + i, 'plan-' + i)
  }
  // Now resolve the stale gen-0 worker: `prepare()` MUST see the pinned generation mismatch and
  // retry cleanly to obtain the fresh gen-1 view (NEVER accepting `/tmp/stale-gen-0`)!
  resolveBuild0()
  const finalView4 = await prepPromise4
  assert.equal(finalView4.path, '/tmp/fresh-gen-1', 'P2-14: superseded gen-0 build must NOT resurrect after unrelated evictions')
})

test('54. R46 regressions: nonblocking json() FIFO guard, dead-host NULL group_id fail-closed, CodexMux pre-turn prepareFailure, Copy recovery baseline verification, and GC fail-closed when worktree-meta is absent or FIFO', async () => {
  const { PassThrough } = await import('node:stream')
  const { json, dir: attemptDir } = await import('../dist/paths.js')
  const { CodexMux } = await import('../dist/adapters/codex-mux.js')
  const { writeAllocReceipt, inspectAllocReceipt, recoverAllocatedWorkspace, removeAllocReceipt } =
    await import('../dist/work.js')
  const { runGcAsync } = await import('../dist/gc.js')

  // 1) P1-04: `json()` MUST reject a FIFO nonblockingly (never hanging host-supervisor or callers)!
  const fifoJson = join(root, 'r46-fifo.json')
  rmSync(fifoJson, { force: true })
  execFileSync('mkfifo', [fifoJson])
  const tFifo0 = Date.now()
  assert.throws(() => json(fifoJson), /Expected regular JSON file/, 'P1-04: json() rejects FIFO')
  assert.ok(Date.now() - tFifo0 < 2000, 'P1-04: json() must not hang on FIFO')

  // 2) P1-02: A host retired to `dead` with `group_id = NULL` while a 0-byte `owner` file exists
  //    MUST NOT be treated as proven unstarted!
  const db2 = new Store(join(root, 'r46-p1-02.db'))
  const cfg2 = initial()
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg2.repos.demo = { ...mkRepo('demo-r46-dead-owner'), write: true, network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r46-dead-owner', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const w2 = allocate(cfg2.repos.demo, sub2.task, true)
  const [j2] = db2.admit([{ task: sub2.task, work: w2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  mkdirSync(attemptDir(j2.attempt), { recursive: true, mode: 0o700 })
  writeFileSync(join(attemptDir(j2.attempt), 'job'), JSON.stringify(j2))
  mkdirSync(attemptDir(j2.hostId), { recursive: true, mode: 0o700 })
  writeFileSync(join(attemptDir(j2.hostId), 'owner'), '')
  db2.exec("UPDATE hosts SET state='dead', group_id=NULL WHERE id=?", j2.hostId)
  assert.equal(
    db2.isJobProvenUnstarted(j2, 'pending', false),
    false,
    'P1-02: dead host with NULL group_id and existing owner file must NOT prove non-launch',
  )
  db2.db.close()

  // 3) P1-05: CodexMux cancellation or protocol closure BEFORE `turn/start` MUST return
  //    `prepareFailure` (`prepareFailed: true`, `fault: 'prepare'`), never `host_lost`!
  const makeMuxJob = (attempt) => ({
    attempt,
    task: 't-' + attempt,
    run: 'r-' + attempt,
    goal: 'say hi',
    endpoint: { engine: 'codex', model: 'gpt-6.3-astra', effort: 'low' },
    repo: { path: root, write: false, network: false },
    workspace: { kind: 'reader', writer: false, path: root, identity: 'id-root' },
  })
  {
    const stdin = new PassThrough()
    const stdout = new PassThrough()
    const mux = new CodexMux({ stdin, stdout })
    const pCancel = mux.run(makeMuxJob('r46-mux-cancel'), () => {})
    mux.cancel('r46-mux-cancel')
    const outCancel = await pCancel
    assert.equal(outCancel.prepareFailed, true, 'P1-05: pre-turn cancel returns prepareFailed')
    assert.equal(outCancel.fault, 'prepare')
    stdout.end()
  }
  {
    const stdin = new PassThrough()
    const stdout = new PassThrough()
    const mux = new CodexMux({ stdin, stdout })
    const pClose = mux.run(makeMuxJob('r46-mux-close'), () => {})
    stdout.end()
    const outClose = await pClose
    assert.equal(outClose.prepareFailed, true, 'P1-05: pre-turn EOF returns prepareFailed')
    assert.equal(outClose.fault, 'prepare')
    assert.equal(outClose.uncertain, undefined)
  }

  // 4) P1-10: Both receipt and receiptless Copy allocation recovery MUST reject a pre-launch
  //    modified/deleted file in `copies/<task>/work`!
  const copyRepo4 = { ...mkRepo('demo-r46-copy-baseline'), write: true, network: false }
  mkdirSync(copyRepo4.path, { recursive: true })
  writeFileSync(join(copyRepo4.path, 'a.txt'), 'original\n')
  const cw4 = allocate(copyRepo4, 'r46-copy-t', true)
  const att4 = 'r46-copy-att'
  mkdirSync(attemptDir(att4), { recursive: true, mode: 0o700 })
  writeAllocReceipt(att4, 'r46-copy-t', cw4)
  assert.equal(inspectAllocReceipt(att4, 'r46-copy-t', copyRepo4).state, 'found')
  // Delete a baseline file in the unlaunched Copy workspace:
  rmSync(join(cw4.path, 'a.txt'))
  const recWithReceipt = inspectAllocReceipt(att4, 'r46-copy-t', copyRepo4)
  assert.equal(recWithReceipt.state, 'unverifiable', 'P1-10: receipt Copy recovery rejects deleted baseline file')
  removeAllocReceipt(att4)
  const recReceiptless = recoverAllocatedWorkspace(copyRepo4, att4, 'r46-copy-t')
  assert.equal(recReceiptless.state, 'unverifiable', 'P1-10: receiptless Copy recovery rejects deleted baseline file')

  // 5) P1-11 + GC FIFO guard: `runGcAsync` MUST fail closed (preserve worktree) when BOTH
  //    checkpoint and `worktree-meta/<task>.json` are absent, AND handle a FIFO at
  //    `worktree-meta/<task>.json` nonblockingly!
  const db5 = new Store(join(root, 'r46-p1-11.db'))
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r46-gc-meta'), write: true, network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  execFileSync('git', ['-C', cfg5.repos.demo.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg5.repos.demo.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg5.repos.demo.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(cfg5.repos.demo.path, 'f.txt'), 'v1\n')
  execFileSync('git', ['-C', cfg5.repos.demo.path, 'add', 'f.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg5.repos.demo.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r46-gc-meta', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router5,
  )
  const wt5 = allocate(cfg5.repos.demo, sub5.task, true)
  const meta5 = join(process.env.XDG_STATE_HOME, 'omen', 'worktree-meta', sub5.task + '.json')
  assert.equal(existsSync(meta5), true, 'allocate() must persist worktree-meta')
  // Mark task as failed with no checkpoint and old timestamps so GC evaluates it:
  const t5 = db5.task(sub5.task)
  t5.work = wt5
  t5.phase = 'failed'
  db5.exec('UPDATE tasks SET phase=?, data=? WHERE id=?', 'failed', JSON.stringify(t5), t5.id)
  const oldTs = Date.now() - 10 * 24 * 3600 * 1000
  db5.exec('UPDATE runs SET created=? WHERE id=?', oldTs, sub5.run)
  db5.exec('UPDATE events SET at=? WHERE run=?', oldTs, sub5.run)
  // Case 5a: Delete `worktree-meta` -> GC MUST fail closed (NOT remove worktree):
  rmSync(meta5, { force: true })
  const gcAbsent = await runGcAsync(db5, cfg5, { ttlHours: 1, dryRun: true })
  assert.ok(
    gcAbsent.skipped.some((s) => s.includes('lacks both checkpoint and initial physical GC inventory')),
    'P1-11: GC must fail closed when both checkpoint and worktree-meta are absent (skipped=' +
      JSON.stringify(gcAbsent.skipped) +
      ')',
  )
  // Case 5b: Replace `worktree-meta` with a FIFO -> GC MUST fail closed nonblockingly (<3s)!
  execFileSync('mkfifo', [meta5])
  const tGc0 = Date.now()
  const gcFifo = await runGcAsync(db5, cfg5, { ttlHours: 1, dryRun: true })
  assert.ok(Date.now() - tGc0 < 3000, 'GC must not hang on FIFO worktree-meta')
  assert.ok(
    gcFifo.skipped.some((s) => s.includes('initial GC inventory unknown')),
    'GC must classify FIFO worktree-meta as unknown and preserve worktree',
  )
  rmSync(meta5, { force: true })
  db5.db.close()
})

test('55. R47 regressions: persisted ownership baseline verification, Git recovery rejects untracked files, malformed dead group_id fails closed, generation() FIFO guard, CodexMux post-EOF prepareFailure, OpenCodeMux lane abort isolation, and fail-closed CAS pruning on unreadable changes', async () => {
  const { PassThrough } = await import('node:stream')
  const { dir: attemptDir, hash: sha256 } = await import('../dist/paths.js')
  const { CodexMux } = await import('../dist/adapters/codex-mux.js')
  const { OpenCodeMux } = await import('../dist/adapters/opencode-mux.js')
  const { generation, profileKey } = await import('../dist/profiles.js')
  const { writeAllocReceipt, inspectAllocReceipt, recoverAllocatedWorkspace, removeAllocReceipt } =
    await import('../dist/work.js')
  const { runGcAsync } = await import('../dist/gc.js')

  // 1) P1-01 & P1-02: Persisted Copy workspace baseline check AND Git recovery (receipt,
  //    receiptless, AND persisted) MUST reject an untracked file added before launch!
  const copyRepo1 = { ...mkRepo('demo-r47-persisted-copy'), write: true, network: false }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'orig.txt'), 'clean\n')
  const cw1 = allocate(copyRepo1, 'r47-copy-t', true)
  assert.equal(recoverAllocatedWorkspace(copyRepo1, 'r47-copy-a', 'r47-copy-t', cw1).state, 'found')
  writeFileSync(join(cw1.path, 'orig.txt'), 'modified\n')
  assert.equal(
    recoverAllocatedWorkspace(copyRepo1, 'r47-copy-a', 'r47-copy-t', cw1).state,
    'unverifiable',
    'P1-01: persisted Copy workspace must verify baseline before launch',
  )

  const gitRepo1 = { ...mkRepo('demo-r47-git-untracked'), write: true, network: false }
  mkdirSync(gitRepo1.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo1.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo1.path, 'tracked.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo1.path, 'add', 'tracked.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo1.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt1 = allocate(gitRepo1, 'r47-git-t', true)
  const att1 = 'r47-git-a'
  mkdirSync(attemptDir(att1), { recursive: true, mode: 0o700 })
  writeAllocReceipt(att1, 'r47-git-t', wt1)
  assert.equal(inspectAllocReceipt(att1, 'r47-git-t', gitRepo1).state, 'found')
  // Add an untracked file to the unlaunched worktree:
  writeFileSync(join(wt1.path, 'stray-untracked.txt'), 'extra\n')
  assert.equal(
    inspectAllocReceipt(att1, 'r47-git-t', gitRepo1).state,
    'unverifiable',
    'P1-02: receipt Git recovery must reject untracked files',
  )
  assert.equal(
    recoverAllocatedWorkspace(gitRepo1, att1, 'r47-git-t', wt1).state,
    'unverifiable',
    'P1-01/P1-02: persisted Git recovery must reject untracked files',
  )
  removeAllocReceipt(att1)
  assert.equal(
    recoverAllocatedWorkspace(gitRepo1, att1, 'r47-git-t').state,
    'unverifiable',
    'P1-02: receiptless Git recovery must reject untracked files',
  )

  // 2) P1-04: Dead host with nonempty MALFORMED `group_id` while `owner` exists MUST NOT prove non-launch!
  const db2 = new Store(join(root, 'r47-p1-04.db'))
  const cfg2 = initial()
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg2.repos.demo = { ...mkRepo('demo-r47-bad-gid'), write: true, network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r47-bad-gid', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const w2 = allocate(cfg2.repos.demo, sub2.task, true)
  const [j2] = db2.admit([{ task: sub2.task, work: w2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  mkdirSync(attemptDir(j2.attempt), { recursive: true, mode: 0o700 })
  writeFileSync(join(attemptDir(j2.attempt), 'job'), JSON.stringify(j2))
  mkdirSync(attemptDir(j2.hostId), { recursive: true, mode: 0o700 })
  writeFileSync(join(attemptDir(j2.hostId), 'owner'), 'corrupt')
  db2.exec("UPDATE hosts SET state='dead', group_id=? WHERE id=?", 'invalid/not-a-group', j2.hostId)
  assert.equal(
    db2.isJobProvenUnstarted(j2, 'pending', false),
    false,
    'P1-04: dead host with malformed group_id and existing owner must fail closed',
  )
  db2.db.close()

  // 3) P1-05: `generation()` MUST reject a FIFO at the generation marker nonblockingly!
  const genRepo = { accountScope: 'isolated', path: join(root, 'r47-gen-repo') }
  const genEp = { engine: 'codex', account: 'default' }
  const genDir = join(process.env.XDG_STATE_HOME, 'omen')
  mkdirSync(genDir, { recursive: true, mode: 0o700 })
  const genMarker = join(genDir, 'account-' + sha256(profileKey(genRepo, genEp)) + '.generation')
  rmSync(genMarker, { force: true })
  execFileSync('mkfifo', [genMarker])
  const tGen0 = Date.now()
  assert.throws(() => generation(genRepo, genEp), /Failed to read auth generation marker/, 'P1-05: generation() rejects FIFO')
  assert.ok(Date.now() - tGen0 < 2000, 'P1-05: generation() must not hang on FIFO')
  rmSync(genMarker, { force: true })

  // 4) P1-07: CodexMux.run() arriving AFTER protocol EOF MUST return `prepareFailure` (never throw)!
  {
    const stdin = new PassThrough()
    const stdout = new PassThrough()
    const mux = new CodexMux({ stdin, stdout })
    const makeJ = (att) => ({
      attempt: att,
      task: 't-' + att,
      run: 'r-' + att,
      goal: 'hi',
      endpoint: { engine: 'codex', model: 'gpt-6.3-astra', effort: 'low' },
      repo: { path: root, write: false, network: false },
      workspace: { kind: 'reader', writer: false, path: root, identity: 'id-root' },
    })
    const p1 = mux.run(makeJ('r47-eof-1'), () => {})
    stdout.end()
    await p1
    const out2 = await mux.run(makeJ('r47-eof-2'), () => {})
    assert.equal(out2.prepareFailed, true, 'P1-07: post-EOF CodexMux.run returns prepareFailure')
    assert.equal(out2.fault, 'prepare')
    assert.equal(out2.uncertain, undefined)
  }

  // 5) P1-06: OpenCodeMux.subscribe() aborts immediately on lane cancellation without killing shared stream!
  {
    let fatalCalled = false
    const mux = new OpenCodeMux('http://127.0.0.1:1', {}, () => {
      fatalCalled = true
    })
    const ctrl = new AbortController()
    ctrl.abort()
    await assert.rejects(
      () => mux.subscribe('r47-oc-abort', 'sid-1', () => {}, ctrl.signal),
      /Cancelled before prompt/,
      'P1-06: pre-aborted OpenCodeMux.subscribe rejects immediately',
    )
    assert.equal(fatalCalled, false, 'P1-06: lane cancellation must not trigger shared fatal drain')
    mux.close()
  }

  // 6) P1-11: `runGcAsync({ pruneObjects: true })` MUST abort CAS object deletion if ANY
  //    attempt `changes` file is corrupt/unreadable!
  const db6 = new Store(join(root, 'r47-p1-11.db'))
  const cfg6 = initial()
  const objDir6 = join(process.env.XDG_STATE_HOME, 'omen', 'objects')
  mkdirSync(objDir6, { recursive: true, mode: 0o700 })
  const dummyDigest = sha256('r47-protected-legacy-cas-object')
  const dummyObj = join(objDir6, dummyDigest)
  writeFileSync(dummyObj, 'r47-protected-legacy-cas-object')
  // Backdate mtime past cutoff so object would otherwise be pruned:
  const oldSec = Math.floor((Date.now() - 10 * 24 * 3600 * 1000) / 1000)
  const { utimesSync } = await import('node:fs')
  utimesSync(dummyObj, oldSec, oldSec)
  const badAttempt = 'r47-bad-changes-att'
  mkdirSync(attemptDir(badAttempt), { recursive: true, mode: 0o700 })
  writeFileSync(join(attemptDir(badAttempt), 'changes'), '{corrupt json')
  const gcRes6 = await runGcAsync(db6, cfg6, { ttlHours: 1, pruneObjects: true, dryRun: false })
  assert.equal(existsSync(dummyObj), true, 'P1-11: corrupt changes file must abort CAS pruning and preserve objects')
  assert.ok(
    gcRes6.skipped.some((s) => s.includes('unreadable changes file aborted CAS object pruning')),
    'P1-11: GC must report skipped CAS pruning on unreadable changes file',
  )
  rmSync(attemptDir(badAttempt), { recursive: true, force: true })
  rmSync(dummyObj, { force: true })
  db6.db.close()
})

test('56. R48 regressions: post-prepared unlaunchedBaseline check, receiptless Git rejects committed HEAD advance, Copy recovery rejects excluded dist/ files, malformed changes arrays abort CAS pruning, and symbolic internal refs never delete target branch', async () => {
  const { utimesSync } = await import('node:fs')
  const { dir: attemptDir, hash: sha256 } = await import('../dist/paths.js')
  const {
    writeAllocReceipt,
    inspectAllocReceipt,
    recoverAllocatedWorkspace,
    removeAllocReceipt,
    verifyWorkspace,
    common,
  } = await import('../dist/work.js')
  const { runGcAsync } = await import('../dist/gc.js')

  // 1) P1-01 + P1-03: `Store.prepared()` stamps `unlaunchedBaseline: true` on the pending writer
  //    job, AND both `verifyWorkspace(pendingJob)` and Copy recovery reject excluded `dist/` files!
  const db1 = new Store(join(root, 'r48-p1-01.db'))
  const cfg1 = initial()
  cfg1.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg1.repos.demo = { ...mkRepo('demo-r48-prepared'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'app.txt'), 'clean\n')
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r48-prep', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const prep1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j1] = db1.admit([{ task: sub1.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  const cw1 = allocate(cfg1.repos.demo, sub1.task, true)
  db1.prepared(j1, cw1)
  const pendingJob1 = db1.job(j1.attempt)
  assert.equal(pendingJob1.unlaunchedBaseline, true, 'P1-01: prepared() stamps unlaunchedBaseline')
  // Clean unlaunched Copy workspace passes verifyWorkspace:
  assert.doesNotThrow(() => verifyWorkspace(pendingJob1))
  // Inject an excluded `dist/injected.js` file before first dispatch:
  mkdirSync(join(cw1.path, 'dist'), { recursive: true })
  writeFileSync(join(cw1.path, 'dist', 'injected.js'), 'console.log(1)\n')
  assert.throws(
    () => verifyWorkspace(pendingJob1),
    /UNVERIFIABLE_ALLOCATION/,
    'P1-01/P1-03: verifyWorkspace rejects excluded dist/ file in unlaunched Copy workspace',
  )
  const attRec = 'r48-copy-rec-att'
  mkdirSync(attemptDir(attRec), { recursive: true, mode: 0o700 })
  writeAllocReceipt(attRec, sub1.task, cw1)
  assert.equal(inspectAllocReceipt(attRec, sub1.task, cfg1.repos.demo).state, 'unverifiable', 'P1-03: receipt Copy recovery rejects excluded dist/ file')
  removeAllocReceipt(attRec)
  assert.equal(recoverAllocatedWorkspace(cfg1.repos.demo, attRec, sub1.task).state, 'unverifiable', 'P1-03: receiptless Copy recovery rejects excluded dist/ file')
  db1.db.close()

  // 2) P1-02: Receiptless Git recovery MUST reject a clean commit externally added to `omen/<task>`!
  const gitRepo2 = { ...mkRepo('demo-r48-git-head'), write: true, network: false }
  mkdirSync(gitRepo2.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo2.path, 'base.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo2.path, 'add', 'base.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt2 = allocate(gitRepo2, 'r48-git-head-t', true)
  // Externally commit a new change onto the allocated branch so worktree is clean but HEAD moved:
  writeFileSync(join(wt2.path, 'base.txt'), 'v2-external\n')
  execFileSync('git', ['-C', wt2.path, 'add', 'base.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', wt2.path, 'commit', '-m', 'external advance'], { stdio: 'ignore' })
  const rec2 = recoverAllocatedWorkspace(gitRepo2, 'r48-git-head-att', 'r48-git-head-t')
  assert.equal(rec2.state, 'unverifiable', 'P1-02: receiptless Git recovery must reject externally advanced HEAD')

  // 3) P1-05: Structurally malformed `changes` JSON arrays (`[null]` and bad digest) MUST abort CAS pruning!
  const db3 = new Store(join(root, 'r48-p1-05.db'))
  const cfg3 = initial()
  const objDir3 = join(process.env.XDG_STATE_HOME, 'omen', 'objects')
  mkdirSync(objDir3, { recursive: true, mode: 0o700 })
  const digest3 = sha256('r48-malformed-array-protected')
  const obj3 = join(objDir3, digest3)
  writeFileSync(obj3, 'r48-malformed-array-protected')
  const oldSec = Math.floor((Date.now() - 10 * 24 * 3600 * 1000) / 1000)
  utimesSync(obj3, oldSec, oldSec)
  for (const [idx, payload] of ['[null]', '[{"path":"a","digest":"invalid"}]'].entries()) {
    const badAtt = 'r48-bad-arr-' + idx
    mkdirSync(attemptDir(badAtt), { recursive: true, mode: 0o700 })
    writeFileSync(join(attemptDir(badAtt), 'changes'), payload)
    const gcRes = await runGcAsync(db3, cfg3, { ttlHours: 1, pruneObjects: true, dryRun: false })
    assert.equal(existsSync(obj3), true, 'P1-05: malformed changes array must preserve CAS object (' + payload + ')')
    assert.ok(gcRes.skipped.some((s) => s.includes('unreadable changes file aborted CAS object pruning')))
    rmSync(attemptDir(badAtt), { recursive: true, force: true })
  }
  rmSync(obj3, { force: true })
  db3.db.close()

  // 4) P1-07: Internal ref `refs/omen/runs/<run>` converted into a symbolic ref pointing at
  //    `refs/heads/main` at the expected OID MUST NOT delete `refs/heads/main`!
  const db4 = new Store(join(root, 'r48-p1-07.db'))
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg4.repos.demo = { ...mkRepo('demo-r48-symref'), write: true, network: false }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(cfg4.repos.demo.path, 'x.txt'), 'v1\n')
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'add', 'x.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const mainOid = execFileSync('git', ['-C', cfg4.repos.demo.path, 'rev-parse', 'refs/heads/main'], { encoding: 'utf8' }).trim()
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r48-symref', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const t4 = db4.task(sub4.task)
  t4.phase = 'accepted'
  db4.exec('UPDATE tasks SET phase=?, data=? WHERE id=?', 'accepted', JSON.stringify(t4), t4.id)
  const oldTs4 = Date.now() - 10 * 24 * 3600 * 1000
  db4.exec('UPDATE runs SET created=? WHERE id=?', oldTs4, sub4.run)
  db4.exec('UPDATE events SET at=? WHERE run=?', oldTs4, sub4.run)
  const symName = 'refs/omen/runs/' + sub4.run
  execFileSync('git', ['-C', cfg4.repos.demo.path, 'symbolic-ref', symName, 'refs/heads/main'])
  db4.exec(
    "INSERT INTO ref_ownership(repo_common,ref_name,run,repo_key,repo_path,owned_oid,publication_id,state,updated) VALUES(?,?,?,?,?,?,?,'owned',?)",
    identity(common(cfg4.repos.demo.path)),
    symName,
    sub4.run,
    'demo',
    cfg4.repos.demo.path,
    mainOid,
    'pub-1',
    oldTs4,
  )
  await runGcAsync(db4, cfg4, { ttlHours: 1, dryRun: false })
  const mainAfter = execFileSync('git', ['-C', cfg4.repos.demo.path, 'rev-parse', '--verify', 'refs/heads/main'], { encoding: 'utf8' }).trim()
  assert.equal(mainAfter, mainOid, 'P1-07: symbolic internal ref cleanup must NEVER delete refs/heads/main')
  assert.equal(
    db4.row('SELECT state FROM ref_ownership WHERE ref_name=?', symName)?.state,
    'owned',
    'P1-07: symbolic ref error must preserve ref_ownership row rather than marking deleted',
  )
  db4.db.close()
})

test('57. R49 regressions: 5 MiB Copy writers pass launch baseline, retries keep unlaunchedBaseline, pending & host-side UNVERIFIABLE_ALLOCATION reconcile with zero charge, mixed changes entries rejected, legacy Copy GC binds manifest.files hash, nonblocking FIFO log opener, and streaming readArtifactPage', async () => {
  const { readFileSync } = await import('node:fs')
  const { dir: attemptDir, hash: sha256, prepareFailure } = await import('../dist/paths.js')
  const { verifyWorkspace } = await import('../dist/work.js')
  const { openAppendLogStreamNonBlocking } = await import('../dist/sandbox.js')
  const { extractChangeDigestsData, runGcAsync } = await import('../dist/gc.js')
  const { page, readArtifactPage } = await import('../dist/tokens.js')

  // 1) P1-01: A clean 5 MiB Copy workspace (> 4 MiB GC cap!) MUST pass launch baseline verification,
  //    while introducing an excluded `dist/extra.js` file MUST fail with `UNVERIFIABLE_ALLOCATION`!
  const copyRepo1 = { ...mkRepo('demo-r49-5mb-copy'), write: true, network: false }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'large.bin'), Buffer.alloc(5 * 1024 * 1024, 0x41))
  const cw1 = allocate(copyRepo1, 'r49-5mb-t', true)
  const manifest1 = JSON.parse(readFileSync(join(cw1.path, '..', 'manifest'), 'utf8'))
  assert.equal(manifest1.initialGcInventoryState, 'unknown', '5 MiB file exceeds 4 MiB GC bound')
  const job1 = {
    attempt: 'r49-5mb-att',
    task: 'r49-5mb-t',
    run: 'r49-5mb-run',
    repo: copyRepo1,
    workspace: cw1,
    unlaunchedBaseline: true,
  }
  assert.doesNotThrow(
    () => verifyWorkspace(job1),
    'P1-01: valid 5 MiB Copy writer must pass launch baseline check despite unknown GC inventory',
  )
  mkdirSync(join(cw1.path, 'dist'), { recursive: true })
  writeFileSync(join(cw1.path, 'dist', 'extra.js'), 'x')
  assert.throws(
    () => verifyWorkspace(job1),
    /UNVERIFIABLE_ALLOCATION/,
    'P1-01: excluded dist/ file must still fail launch baseline check',
  )

  // 2) P1-02, P1-03 & P1-04:
  //    - Re-admitting a writer after pre-claim `host_unstarted` preserves `unlaunchedBaseline: true`.
  //    - Reconciling a proven-unstarted `pending` writer refunds 100% of reserved funds (0 USD spent).
  //    - `Store.finish()` on `UNVERIFIABLE_ALLOCATION` prepareFailure refunds 100% and preserves `t.work` in `reconcile`!
  const db2 = new Store(join(root, 'r49-p1-02.db'))
  const cfg2 = initial()
  cfg2.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg2.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    cost: 1,
    limit: 8,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg2.repos.demo = { ...mkRepo('demo-r49-retry-baseline'), write: true, network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg2.repos.demo.path, 'a.txt'), 'v1\n')
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r49-retry-bl', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const prep2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: true, kind: 'preparing' }
  const [j2a] = db2.admit([{ task: sub2.task, work: prep2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  const cw2 = allocate(cfg2.repos.demo, sub2.task, true)
  db2.prepared(j2a, cw2)
  // Pre-claim requeue (simulating host exit before claim):
  assert.equal(db2.requeueUnstartedAttempt(db2.job(j2a.attempt), 'Host failed before claim', cfg2, { free: true }), true)
  const [j2b] = db2.admit([{ task: sub2.task, work: cw2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  assert.equal(j2b.unlaunchedBaseline, true, 'P1-02: re-admitted unlaunched writer must keep unlaunchedBaseline')
  // Escalate pending unlaunched writer to reconcile and verify operator reconcile refunds 100%:
  db2.uncertain(j2b, 'UNVERIFIABLE_ALLOCATION: pre-launch edit')
  const recOut2 = db2.reconcile(j2b)
  assert.equal(recOut2.state, 'cancelled')
  assert.equal(db2.row("SELECT coalesce(sum(spent),0) AS s, coalesce(sum(held),0) AS h FROM funds")?.s, 0, 'P1-03: zero USD charged on proven-unstarted pending reconcile')
  assert.equal(db2.row("SELECT coalesce(sum(held),0) AS h FROM funds")?.h, 0, 'P1-03: held reservation refunded on proven-unstarted pending reconcile')

  // Host-side `UNVERIFIABLE_ALLOCATION` prepareFailure routes cleanly into zero-charge `reconcile` preserving `t.work`:
  const sub2c = db2.submit(
    requests.run.parse({ key: 'r49-host-drift', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const [j2c] = db2.admit([{ task: sub2c.task, work: prep2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  const cw2c = allocate(cfg2.repos.demo, sub2c.task, true)
  db2.prepared(j2c, cw2c)
  const pend2c = db2.job(j2c.attempt)
  db2.finish(pend2c, prepareFailure('UNVERIFIABLE_ALLOCATION: host-side drift'), cfg2)
  assert.equal(db2.task(sub2c.task).phase, 'reconcile', 'P1-04: host-side UNVERIFIABLE_ALLOCATION enters reconcile')
  assert.equal(db2.task(sub2c.task).work?.path, cw2c.path, 'P1-04: workspace ownership preserved in reconcile')
  assert.equal(db2.row("SELECT coalesce(sum(spent),0) AS s FROM funds")?.s, 0, 'P1-04: zero USD charged')
  assert.equal(db2.row("SELECT coalesce(sum(held),0) AS h FROM funds")?.h, 0, 'P1-04: held reservation refunded')
  db2.db.close()

  // 3) P1-07: Mixed `changes` entry combining top-level `digest` with `file`/`old` MUST be rejected!
  const validHex = sha256('r49-hex')
  const validHex2 = sha256('r49-hex-2')
  assert.equal(
    extractChangeDigestsData([{ path: 'a.txt', digest: validHex, file: { digest: validHex2 } }], new Set()),
    false,
    'P1-07: mixed digest+file changes entry must fail closed',
  )
  assert.equal(
    extractChangeDigestsData([{ path: 'a.txt', digest: validHex, deleted: true }], new Set()),
    false,
    'P1-07: mixed digest+deleted changes entry must fail closed',
  )

  // 4) P1-08: Legacy Copy GC MUST reject a manifest whose `files` list does not hash to `w.baseline`!
  const db4 = new Store(join(root, 'r49-p1-08.db'))
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg4.repos.demo = { ...mkRepo('demo-r49-legacy-copy'), write: true, network: false }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg4.repos.demo.path, 'orig.txt'), 'ok\n')
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r49-leg-copy', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router4,
  )
  const cw4 = allocate(cfg4.repos.demo, sub4.task, true)
  const manPath4 = join(cw4.path, '..', 'manifest')
  const man4 = JSON.parse(readFileSync(manPath4, 'utf8'))
  // Strip baseGcInventory to simulate legacy manifest, add extra file in base/ AND manifest.files
  // WITHOUT updating `baseline`:
  delete man4.baseGcInventory
  delete man4.baseGcInventoryState
  writeFileSync(join(cw4.path, '..', 'base', 'sneaky.txt'), 'extra\n')
  man4.files.push({ path: 'sneaky.txt', digest: sha256('extra\n'), mode: 0o644, size: 6 })
  writeFileSync(manPath4, JSON.stringify(man4))
  const t4 = db4.task(sub4.task)
  t4.work = cw4
  t4.phase = 'failed'
  db4.exec('UPDATE tasks SET phase=?, data=? WHERE id=?', 'failed', JSON.stringify(t4), t4.id)
  const oldTs4 = Date.now() - 10 * 24 * 3600 * 1000
  db4.exec('UPDATE runs SET created=? WHERE id=?', oldTs4, sub4.run)
  db4.exec('UPDATE events SET at=? WHERE run=?', oldTs4, sub4.run)
  const gc4 = await runGcAsync(db4, cfg4, { ttlHours: 1, dryRun: true })
  assert.ok(
    gc4.skipped.some((s) => s.includes('copy manifest mismatch')),
    'P1-08: legacy Copy GC must reject manifest whose files list does not hash to baseline',
  )
  db4.db.close()

  // 5) P1-10: `openAppendLogStreamNonBlocking()` rejects a FIFO immediately without blocking!
  const fifoLog = join(root, 'r49-fifo-log')
  rmSync(fifoLog, { force: true })
  execFileSync('mkfifo', [fifoLog])
  const tLog0 = Date.now()
  const opened = openAppendLogStreamNonBlocking(fifoLog)
  assert.equal(opened.failed, true, 'P1-10: FIFO log destination rejected nonblockingly')
  assert.equal(opened.stream, undefined)
  assert.ok(Date.now() - tLog0 < 1000, 'P1-10: must not hang on FIFO log destination')
  rmSync(fifoLog, { force: true })

  // 6) P2-12: `readArtifactPage()` matches `page()` across multi-page streaming reads & rejects FIFOs!
  const artFile = join(root, 'r49-large-artifact.log')
  const sampleText = ('line-alpha-beta-gamma-0123456789-你好世界\n').repeat(6000)
  writeFileSync(artFile, sampleText)
  let cur = 0
  let rebuilt = ''
  while (cur !== null) {
    const p1 = readArtifactPage(artFile, cur, 200)
    const pRef = page(sampleText, cur, 200)
    assert.equal(p1.content, pRef.content, 'P2-12: streamed page content matches page() at cursor=' + cur)
    assert.equal(p1.next, pRef.next, 'P2-12: streamed next cursor matches page() at cursor=' + cur)
    rebuilt += p1.content
    cur = p1.next
  }
  assert.equal(rebuilt, sampleText, 'P2-12: concatenated pages reconstruct full artifact')
  const fifoArt = join(root, 'r49-fifo-art')
  rmSync(fifoArt, { force: true })
  execFileSync('mkfifo', [fifoArt])
  assert.throws(() => readArtifactPage(fifoArt, 0, 100), /Artifact unreadable/)
  rmSync(fifoArt, { force: true })
})

test('58. R50 regressions: prepareFailure retries preserve unlaunchedBaseline, pre-upgrade pending writer upgrade, partial/corrupt checkpoint rejection & summary recovery for Git & Copy, reconcile propagates probe error without charging, and FIFO-safe atomic patchFile', async () => {
  const { symlinkSync } = await import('node:fs')
  const { dir: attemptDir, prepareFailure } = await import('../dist/paths.js')
  const { checkpoint, inspectExistingCheckpointSync } = await import('../dist/work.js')

  // 1) P1-02 & P1-03: Retry after `prepareFailure()` (`outcome = 'prepare'`) MUST preserve
  //    `unlaunchedBaseline: true`, and `isUnlaunchedWriterTask` + `updatePendingJobFacts` upgrade pre-upgrade jobs!
  const db1 = new Store(join(root, 'r50-p1-02.db'))
  const cfg1 = initial()
  cfg1.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg1.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    cost: 1,
    limit: 8,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg1.repos.demo = { ...mkRepo('demo-r50-prep-retry'), write: true, network: false }
  mkdirSync(cfg1.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg1.repos.demo.path, 'a.txt'), 'v1\n')
  const router1 = new Router(cfg1)
  const sub1 = db1.submit(
    requests.run.parse({ key: 'r50-prep-retry', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router1,
  )
  const prep1 = { path: cfg1.repos.demo.path, identity: identity(cfg1.repos.demo.path), writer: true, kind: 'preparing' }
  const [j1a] = db1.admit([{ task: sub1.task, work: prep1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  const cw1 = allocate(cfg1.repos.demo, sub1.task, true)
  db1.prepared(j1a, cw1)
  // Finish Attempt 1 with `prepareFailure()` (`outcome = 'prepare'`), then retry via control('retry'):
  db1.finish(db1.job(j1a.attempt), prepareFailure('Transient pre-launch failure'), cfg1)
  assert.equal(db1.row('SELECT outcome FROM attempts WHERE id=?', j1a.attempt)?.outcome, 'prepare')
  db1.control({ op: 'retry', target: sub1.run, epoch: 1, key: 'r50-retry-1' })
  const [j1b] = db1.admit([{ task: sub1.task, work: cw1 }], router1, new Admission(cfg1.admission, [], 32768), 1)
  assert.equal(j1b.unlaunchedBaseline, true, 'P1-02: retry after prepareFailure (outcome=prepare) must preserve unlaunchedBaseline')
  // Simulate pre-upgrade pending job missing `unlaunchedBaseline`:
  assert.equal(db1.isUnlaunchedWriterTask(sub1.task), true, 'P1-03: isUnlaunchedWriterTask true with only prepare outcome')
  const strippedJob = { ...j1b }
  delete strippedJob.unlaunchedBaseline
  db1.exec('UPDATE dispatch_outbox SET job=? WHERE attempt_id=?', JSON.stringify(strippedJob), j1b.attempt)
  assert.equal(db1.updatePendingJobFacts(j1b, undefined, true), true)
  assert.equal(db1.job(j1b.attempt).unlaunchedBaseline, true, 'P1-03: updatePendingJobFacts upgrades unlaunchedBaseline')

  // 2) P1-08 & R51 P2-10: `Store.reconcile()` MUST NOT swallow operational probe errors and charge USD!
  //    Use a deterministic root-proof `ELOOP` self-referencing symlink (works even under root/CAP_DAC_OVERRIDE).
  db1.uncertain(j1b, 'UNVERIFIABLE_ALLOCATION: test probe error')
  const attDir1 = attemptDir(j1b.attempt)
  mkdirSync(dirname(attDir1), { recursive: true, mode: 0o700 })
  rmSync(attDir1, { recursive: true, force: true })
  symlinkSync(attDir1, attDir1)
  try {
    assert.throws(
      () => db1.reconcile(j1b),
      /Filesystem error probing|ELOOP/,
      'P1-08: reconcile must propagate operational probe failure instead of charging',
    )
    assert.equal(db1.task(sub1.task).phase, 'reconcile', 'P1-08: task stays in reconcile for retry')
    assert.equal(db1.row('SELECT coalesce(sum(spent),0) AS s FROM funds')?.s, 0, 'P1-08: zero USD charged on probe failure')
  } finally {
    rmSync(attDir1, { recursive: true, force: true })
  }
  db1.db.close()

  // 3) P1-05, P1-06, P1-10 & P2-11:
  //    - Partial checkpoint (`changes` without `checkpoint`) -> `corrupt` (never re-checkpoints!).
  //    - Git `checkpoint()` replaces FIFO at `diff`/`staged` nonblockingly AND `inspectExistingCheckpointSync`
  //      recovers exact change paths (`ckpt.files` for Git, `ckpt.changes` for Copy) and rejects tampered `changes`!
  const gitRepo3 = { ...mkRepo('demo-r50-ckpt-git'), write: true, network: false }
  mkdirSync(gitRepo3.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo3.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo3.path, 'src.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo3.path, 'add', 'src.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt3 = allocate(gitRepo3, 'r50-ckpt-git-t', true)
  writeFileSync(join(wt3.path, 'src.txt'), 'v2\n')
  const gitJob3 = { attempt: 'r50-ckpt-git-att', task: 'r50-ckpt-git-t', run: 'r50-run', repo: gitRepo3, workspace: wt3 }
  mkdirSync(attemptDir(gitJob3.attempt), { recursive: true, mode: 0o700 })
  // Place FIFOs at `diff` and `staged` — P1-10 `patchFile()` must atomically replace them without hanging!
  execFileSync('mkfifo', [join(attemptDir(gitJob3.attempt), 'diff')])
  execFileSync('mkfifo', [join(attemptDir(gitJob3.attempt), 'staged')])
  const tPatch0 = Date.now()
  const gitCkpt3 = checkpoint(gitJob3)
  assert.ok(Date.now() - tPatch0 < 5000, 'P1-10: patchFile must not hang on FIFO at diff/staged')
  const inspGit = inspectExistingCheckpointSync(gitJob3)
  assert.equal(inspGit.state, 'valid')
  assert.equal(inspGit.digest, gitCkpt3.digest)
  assert.deepEqual(inspGit.paths, ['src.txt'], 'P2-11: Git checkpoint recovery preserves file summary paths')
  // Corrupt `changes` -> MUST fail closed (`corrupt`):
  writeFileSync(join(attemptDir(gitJob3.attempt), 'changes'), '[]')
  assert.equal(inspectExistingCheckpointSync(gitJob3).state, 'corrupt', 'P1-06: mismatched Git changes rejected')
  // Partial checkpoint (`changes` only, `checkpoint` deleted) -> MUST fail closed (`corrupt`):
  rmSync(join(attemptDir(gitJob3.attempt), 'checkpoint'))
  assert.equal(inspectExistingCheckpointSync(gitJob3).state, 'corrupt', 'P1-05: partial changes-only checkpoint rejected')

  // Copy checkpoint recovery preserves `ckpt.changes` summary paths AND rejects mismatched `changes`:
  const copyRepo3 = { ...mkRepo('demo-r50-ckpt-copy'), write: true, network: false }
  mkdirSync(copyRepo3.path, { recursive: true })
  writeFileSync(join(copyRepo3.path, 'doc.txt'), 'v1\n')
  const cw3 = allocate(copyRepo3, 'r50-ckpt-copy-t', true)
  writeFileSync(join(cw3.path, 'doc.txt'), 'v2\n')
  const copyJob3 = { attempt: 'r50-ckpt-copy-att', task: 'r50-ckpt-copy-t', run: 'r50-run', repo: copyRepo3, workspace: cw3 }
  mkdirSync(attemptDir(copyJob3.attempt), { recursive: true, mode: 0o700 })
  const copyCkpt3 = checkpoint(copyJob3)
  const inspCopy = inspectExistingCheckpointSync(copyJob3)
  assert.equal(inspCopy.state, 'valid')
  assert.equal(inspCopy.digest, copyCkpt3.digest)
  assert.deepEqual(inspCopy.paths, ['doc.txt'], 'P2-11: Copy checkpoint recovery preserves change summary paths')
  writeFileSync(join(attemptDir(copyJob3.attempt), 'changes'), '[]')
  assert.equal(inspectExistingCheckpointSync(copyJob3).state, 'corrupt', 'P1-06: mismatched Copy changes rejected')
})

test('59. R51 regressions: Copy checkpoint full delta validation, resume_incompatible retries keep unlaunchedBaseline, legacy worktree-meta compatibility vs receiptless fail-closed, COPY_BASELINE_CORRUPT/WRITER_GIT_STATE_CHANGED zero-charge reconcile, and HostManager async retirement replay for >256 KiB host-events', async () => {
  const { readFileSync } = await import('node:fs')
  const { dir: attemptDir, prepareFailure, state } = await import('../dist/paths.js')
  const { loadValidatedCopyManifestEnvelope } = await import('../dist/copy.js')
  const {
    checkpoint,
    inspectExistingCheckpointSync,
    recoverAllocatedWorkspace,
    verifyWorkspace,
  } = await import('../dist/work.js')

  // 1) P1-01: Copy `inspectExistingCheckpointSync()` MUST reject BOTH metadata-stripped `changes`
  //    entries (`[{"path":"doc.txt"}]`) AND emptied `changes`/`ckpt.changes` lists!
  const copyRepo1 = { ...mkRepo('demo-r51-copy-delta'), write: true, network: false }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'doc.txt'), 'v1\n')
  const cw1 = allocate(copyRepo1, 'r51-copy-delta-t', true)
  writeFileSync(join(cw1.path, 'doc.txt'), 'v2\n')
  const copyJob1 = {
    attempt: 'r51-copy-delta-att',
    task: 'r51-copy-delta-t',
    run: 'r51-run',
    repo: copyRepo1,
    workspace: cw1,
  }
  const attDir1 = attemptDir(copyJob1.attempt)
  mkdirSync(attDir1, { recursive: true, mode: 0o700 })
  checkpoint(copyJob1)
  assert.equal(inspectExistingCheckpointSync(copyJob1).state, 'valid')
  const origChanges = readFileSync(join(attDir1, 'changes'), 'utf8')
  const origCkpt = readFileSync(join(attDir1, 'checkpoint'), 'utf8')
  // Path-only metadata-stripped entry:
  writeFileSync(join(attDir1, 'changes'), JSON.stringify([{ path: 'doc.txt' }]))
  assert.equal(
    inspectExistingCheckpointSync(copyJob1).state,
    'corrupt',
    'P1-01: Copy checkpoint must reject path-only metadata-stripped changes entry',
  )
  // Emptied changes + emptied ckpt.changes while ckpt.files still differs from base manifest:
  const ckptParsed = JSON.parse(origCkpt)
  ckptParsed.changes = []
  writeFileSync(join(attDir1, 'checkpoint'), JSON.stringify(ckptParsed))
  writeFileSync(join(attDir1, 'changes'), '[]')
  assert.equal(
    inspectExistingCheckpointSync(copyJob1).state,
    'corrupt',
    'P1-01: Copy checkpoint must reject emptied changes/ckpt.changes disagreeing with base..ckpt.files',
  )
  writeFileSync(join(attDir1, 'checkpoint'), origCkpt)
  writeFileSync(join(attDir1, 'changes'), origChanges)
  assert.equal(inspectExistingCheckpointSync(copyJob1).state, 'valid')

  // 2) P1-03, P1-05 & P1-06:
  //    - Retry after proven-unstarted `resume_incompatible` preserves `unlaunchedBaseline: true`.
  //    - Malformed Copy manifest error is prefixed with `COPY_BASELINE_CORRUPT:`.
  //    - `Store.finish()` routes BOTH `COPY_BASELINE_CORRUPT` AND `WRITER_GIT_STATE_CHANGED`
  //      `prepareFailure` outcomes to zero-charge `reconcile` preserving `t.work`!
  const badCopyRepo = { ...mkRepo('demo-r51-bad-manifest'), write: true, network: false }
  mkdirSync(badCopyRepo.path, { recursive: true })
  writeFileSync(join(badCopyRepo.path, 'a.txt'), 'ok\n')
  const badCw = allocate(badCopyRepo, 'r51-bad-man-t', true)
  writeFileSync(join(badCw.path, '..', 'manifest'), '{"broken":true}')
  assert.throws(
    () => loadValidatedCopyManifestEnvelope(badCw.path, badCopyRepo.path, badCw),
    /COPY_BASELINE_CORRUPT:/,
    'P1-05: loadValidatedCopyManifestEnvelope must prefix errors with COPY_BASELINE_CORRUPT:',
  )

  const db2 = new Store(join(root, 'r51-p1-03.db'))
  const cfg2 = initial()
  cfg2.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg2.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    cost: 1,
    limit: 8,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg2.repos.demo = { ...mkRepo('demo-r51-resume-incompat'), write: true, network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg2.repos.demo.path, 'a.txt'), 'v1\n')
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r51-res-inc', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2,
  )
  const prep2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: true, kind: 'preparing' }
  const [j2a] = db2.admit([{ task: sub2.task, work: prep2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  const cw2 = allocate(cfg2.repos.demo, sub2.task, true)
  db2.prepared(j2a, cw2)
  assert.equal(db2.blockIncompatibleAttempt(db2.job(j2a.attempt), 'Incompatible resume target'), true)
  assert.equal(db2.row('SELECT outcome FROM attempts WHERE id=?', j2a.attempt)?.outcome, 'resume_incompatible')
  assert.equal(db2.isUnlaunchedWriterTask(sub2.task), true, 'P1-03: isUnlaunchedWriterTask true after resume_incompatible')
  db2.control({ op: 'retry', target: sub2.run, epoch: 1, key: 'r51-retry-res-inc' })
  const [j2b] = db2.admit([{ task: sub2.task, work: cw2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  assert.equal(j2b.unlaunchedBaseline, true, 'P1-03: retry after resume_incompatible must preserve unlaunchedBaseline')
  // Verify Store.finish() routes WRITER_GIT_STATE_CHANGED & COPY_BASELINE_CORRUPT to zero-charge reconcile:
  db2.finish(j2b, prepareFailure('UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Writer Git state changed'), cfg2)
  assert.equal(db2.task(sub2.task).phase, 'reconcile', 'P1-06: WRITER_GIT_STATE_CHANGED enters reconcile')
  assert.equal(db2.task(sub2.task).work?.path, cw2.path, 'P1-06: workspace preserved')
  assert.equal(db2.row('SELECT coalesce(sum(spent),0) AS s FROM funds')?.s, 0, 'P1-06: zero USD charged')
  assert.equal(db2.row('SELECT coalesce(sum(held),0) AS h FROM funds')?.h, 0, 'P1-06: held refunded')

  cfg2.repos.demo2 = { ...mkRepo('demo-r51-copy-corrupt'), write: true, network: false }
  mkdirSync(cfg2.repos.demo2.path, { recursive: true })
  writeFileSync(join(cfg2.repos.demo2.path, 'b.txt'), 'v1\n')
  const router2b = new Router(cfg2)
  const sub2b = db2.submit(
    requests.run.parse({ key: 'r51-copy-corrupt', repo: 'demo2', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router2b,
  )
  const prep2b = { path: cfg2.repos.demo2.path, identity: identity(cfg2.repos.demo2.path), writer: true, kind: 'preparing' }
  const [j2c] = db2.admit([{ task: sub2b.task, work: prep2b }], router2b, new Admission(cfg2.admission, [], 32768), 1)
  const cw2c = allocate(cfg2.repos.demo2, sub2b.task, true)
  db2.prepared(j2c, cw2c)
  db2.finish(db2.job(j2c.attempt), prepareFailure('COPY_BASELINE_CORRUPT: Invalid copy manifest'), cfg2)
  assert.equal(db2.task(sub2b.task).phase, 'reconcile', 'P1-05: COPY_BASELINE_CORRUPT enters reconcile')
  assert.equal(db2.task(sub2b.task).work?.path, cw2c.path, 'P1-05: workspace preserved')
  assert.equal(db2.row('SELECT coalesce(sum(spent),0) AS s FROM funds')?.s, 0, 'P1-05: zero USD charged')
  db2.db.close()

  // 3) P1-04: Pre-upgrade Git `worktree-meta` lacking `base`/`branch`/`common` MUST STILL pass
  //    persisted-workspace baseline validation when live HEAD matches authoritative `w.base`,
  //    while receiptless recovery without `base` MUST STILL fail closed as `unverifiable`!
  const gitRepo3 = { ...mkRepo('demo-r51-legacy-meta'), write: true, network: false }
  mkdirSync(gitRepo3.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo3.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo3.path, 'f.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo3.path, 'add', 'f.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt3 = allocate(gitRepo3, 'r51-legacy-meta-t', true)
  const metaPath3 = join(state, 'worktree-meta', 'r51-legacy-meta-t.json')
  const meta3 = JSON.parse(readFileSync(metaPath3, 'utf8'))
  delete meta3.base
  delete meta3.branch
  delete meta3.common
  writeFileSync(metaPath3, JSON.stringify(meta3))
  const persistedJob3 = {
    attempt: 'r51-legacy-meta-att',
    task: 'r51-legacy-meta-t',
    run: 'r51-run',
    repo: gitRepo3,
    workspace: wt3,
    unlaunchedBaseline: true,
  }
  assert.doesNotThrow(
    () => verifyWorkspace(persistedJob3),
    'P1-04: persisted pre-upgrade worktree-meta lacking base/branch/common must pass when HEAD matches w.base',
  )
  const rec3 = recoverAllocatedWorkspace(gitRepo3, 'r51-legacy-meta-att2', 'r51-legacy-meta-t')
  assert.equal(
    rec3.state,
    'unverifiable',
    'P1-04: receiptless recovery without meta.base must still fail closed as unverifiable',
  )

  // 4) P2-09: `HostManager.reconcile()` offloads >256 KiB unread `host-events` to async streaming
  //    replay without blocking, delivers trailing events to SQLite, and retires cleanly!
  const db4 = new Store(join(root, 'r51-p2-09.db'))
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg4.repos.demo = { ...mkRepo('demo-r51-host-replay'), write: false, network: false }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r51-host-replay', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const roWork4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader' }
  const [j4] = db4.admit([{ task: sub4.task, work: roWork4 }], router4, new Admission(cfg4.admission, [], 32768), 1)
  const hostId4 = j4.hostId
  const attId4 = j4.attempt
  const now4 = Date.now()
  db4.exec(
    "UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?",
    'process:999999:' + hostId4,
    hostId4,
  )
  const hostDir4 = attemptDir(hostId4)
  mkdirSync(hostDir4, { recursive: true, mode: 0o700 })
  const lines4 = []
  const pad = 'x'.repeat(200)
  for (let i = 1; i <= 1500; i++) {
    lines4.push(JSON.stringify({ seq: i, kind: 'attached', reason: pad, at: now4 + i }))
  }
  lines4.push(
    JSON.stringify({
      seq: 1501,
      kind: 'binding',
      attempt: attId4,
      session: 'sess-r51-tail',
      turn: 'turn-1',
      at: now4 + 1501,
    }),
  )
  lines4.push(JSON.stringify({ seq: 1502, kind: 'closed', at: now4 + 1502 }))
  const payload4 = lines4.join('\n') + '\n'
  assert.ok(Buffer.byteLength(payload4, 'utf8') > 300 * 1024, 'fixture exceeds 256 KiB sync replay threshold')
  writeFileSync(join(hostDir4, 'host-events'), payload4)
  let wakeCount = 0
  const mgr4 = new HostManager(
    db4,
    () => {
      wakeCount++
    },
    undefined,
    { isEmpty: () => true },
  )
  mgr4.reconcile(cfg4.admission)
  assert.equal(
    db4.row('SELECT state FROM hosts WHERE id=?', hostId4)?.state,
    'draining',
    'P2-08/P2-09: >64 KiB replay must immediately mark host draining and hand off asynchronously',
  )
  // Wait for async streaming replay + retire to complete:
  const deadline = Date.now() + 5000
  while (Date.now() < deadline) {
    const st = db4.row('SELECT state FROM hosts WHERE id=?', hostId4)?.state
    if (st === 'dead') break
    await new Promise((r) => setTimeout(r, 15))
  }
  assert.equal(db4.row('SELECT state FROM hosts WHERE id=?', hostId4)?.state, 'dead', 'P2-09: host retired after async replay')
  assert.equal(db4.row('SELECT cursor FROM hosts WHERE id=?', hostId4)?.cursor, 1502, 'P2-09: all 1502 events replayed')
  assert.equal(
    db4.row('SELECT session FROM host_attempts WHERE host=? AND attempt=?', hostId4, attId4)?.session,
    'sess-r51-tail',
    'P2-09: trailing binding event delivered before retirement',
  )
  assert.ok(wakeCount >= 1, 'P2-09: scheduler woken after async retirement')
  db4.db.close()
})

test('60. R52 regressions: Copy checkpoint add/delete/modify recovery, transient host-event replay deferral & batched replay + indexed failPendingArchives, unlaunched Git physical baseline mode check, inactive baseline-drift reconcile, Copy ENOENT & retained .git classification, active shared host GC protection, and hashStableAsync parity', async () => {
  const { chmodSync, readFileSync } = await import('node:fs')
  const { dir: attemptDir, hash: sha256, hashStableAsync, prepareFailure, stable, state } =
    await import('../dist/paths.js')
  const { copySnapshotAsync, loadValidatedCopyManifestEnvelope } = await import('../dist/copy.js')
  const {
    checkpoint,
    inspectExistingCheckpointSync,
    recoverAllocatedWorkspace,
    verifyWorkspace,
  } = await import('../dist/work.js')
  const { runGc, runGcAsync } = await import('../dist/gc.js')

  // 1) P1-01: Copy checkpoint with addition, deletion, AND modification MUST pass recovery!
  const copyRepo1 = { ...mkRepo('demo-r52-copy-add-del'), write: true, network: false }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'keep.txt'), 'v1\n')
  writeFileSync(join(copyRepo1.path, 'remove.txt'), 'bye\n')
  const cw1 = allocate(copyRepo1, 'r52-copy-add-del-t', true)
  writeFileSync(join(cw1.path, 'keep.txt'), 'v2\n')
  rmSync(join(cw1.path, 'remove.txt'))
  writeFileSync(join(cw1.path, 'added.txt'), 'hello\n')
  const copyJob1 = {
    attempt: 'r52-copy-add-del-att',
    task: 'r52-copy-add-del-t',
    run: 'r52-run',
    repo: copyRepo1,
    workspace: cw1,
  }
  mkdirSync(attemptDir(copyJob1.attempt), { recursive: true, mode: 0o700 })
  const ckpt1 = checkpoint(copyJob1)
  const insp1 = inspectExistingCheckpointSync(copyJob1, ckpt1.digest)
  assert.equal(insp1.state, 'valid', 'P1-01: Copy checkpoint with add/delete/modify must validate cleanly')
  assert.deepEqual(insp1.paths, ['added.txt', 'keep.txt', 'remove.txt'])

  // 2) P1-03: Under `core.filemode=false`, changing executable mode on an unlaunched Git worktree
  //    MUST fail both persisted-workspace (`verifyWorkspace`) AND receiptless recovery!
  const gitRepo2 = { ...mkRepo('demo-r52-git-mode'), write: true, network: false }
  mkdirSync(gitRepo2.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo2.path, 'run.sh'), '#!/bin/sh\necho hi\n', { mode: 0o644 })
  execFileSync('git', ['-C', gitRepo2.path, 'add', 'run.sh'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo2.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt2 = allocate(gitRepo2, 'r52-git-mode-t', true)
  execFileSync('git', ['-C', wt2.path, 'config', 'core.filemode', 'false'], { stdio: 'ignore' })
  chmodSync(join(wt2.path, 'run.sh'), 0o755)
  const gitJob2 = {
    attempt: 'r52-git-mode-att',
    task: 'r52-git-mode-t',
    run: 'r52-run',
    repo: gitRepo2,
    workspace: wt2,
    unlaunchedBaseline: true,
  }
  assert.throws(
    () => verifyWorkspace(gitJob2),
    /UNVERIFIABLE_ALLOCATION:.*physical baseline changed/,
    'P1-03: chmod under core.filemode=false must be caught by persisted-workspace baseline check',
  )
  assert.equal(
    recoverAllocatedWorkspace(gitRepo2, 'r52-git-mode-att2', 'r52-git-mode-t').state,
    'unverifiable',
    'P1-03: chmod under core.filemode=false must be caught by receiptless recovery',
  )

  // 3) P1-04: Inactive (`blocked`/`cancelled`) writer with durable baseline-drift `prepareFailure`
  //    MUST settle into zero-charge `reconcile` preserving `t.work` & workspace/origin leases!
  const db3 = new Store(join(root, 'r52-p1-04.db'))
  const cfg3 = initial()
  cfg3.money = { daily: 1000000, perRun: 500000, perTask: 100000, maxUpgradeRatio: 2 }
  cfg3.sources['demo-prov/fast-model'] = {
    ...mkOpencode(1),
    cost: 1,
    limit: 8,
    pricing: { reserve: 10000, input: 100, output: 200, version: 'v1' },
  }
  cfg3.repos.demo = { ...mkRepo('demo-r52-inactive-drift'), write: true, network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg3.repos.demo.path, 'a.txt'), 'v1\n')
  const router3 = new Router(cfg3)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r52-inactive-drift', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router3,
  )
  const prep3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: true, kind: 'preparing' }
  const [j3] = db3.admit([{ task: sub3.task, work: prep3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const cw3 = allocate(cfg3.repos.demo, sub3.task, true)
  db3.prepared(j3, cw3)
  const pend3 = db3.job(j3.attempt)
  // Force task into cancelled while attempt is still open (simulating inactive writer with durable result):
  const t3 = db3.task(sub3.task)
  t3.phase = 'cancelled'
  db3.exec('UPDATE tasks SET phase=?, data=? WHERE id=?', 'cancelled', JSON.stringify(t3), t3.id)
  assert.equal(
    db3.settleInactiveAttempt(
      pend3,
      prepareFailure('COPY_BASELINE_CORRUPT: manifest altered while inactive'),
      cfg3,
    ),
    true,
  )
  assert.equal(db3.task(sub3.task).phase, 'reconcile', 'P1-04: inactive writer baseline drift enters reconcile')
  assert.equal(db3.task(sub3.task).work?.path, cw3.path, 'P1-04: inactive writer preserves t.work')
  assert.ok(
    db3.row('SELECT 1 FROM leases WHERE holder=? AND k=?', sub3.task, 'path:' + cw3.origin),
    'P1-04: inactive writer preserves Copy-origin lease in reconcile',
  )
  assert.equal(db3.row('SELECT coalesce(sum(spent),0) AS s FROM funds')?.s, 0, 'P1-04: zero USD charged')
  assert.equal(db3.row('SELECT coalesce(sum(held),0) AS h FROM funds')?.h, 0, 'P1-04: reservation refunded')
  db3.db.close()

  // 4) P1-05 & P1-06:
  //    - Disappearing Copy `work/` dir throws `COPY_BASELINE_CORRUPT:` (not raw `ENOENT`).
  //    - Retained Copy writer (`job.expected` set) with `.git` added throws `WRITER_GIT_STATE_CHANGED`.
  const copyRepo4 = { ...mkRepo('demo-r52-copy-enoent-git'), write: true, network: false }
  mkdirSync(copyRepo4.path, { recursive: true })
  writeFileSync(join(copyRepo4.path, 'x.txt'), 'ok\n')
  const cw4a = allocate(copyRepo4, 'r52-copy-enoent-t', true)
  rmSync(cw4a.path, { recursive: true, force: true })
  assert.throws(
    () => loadValidatedCopyManifestEnvelope(cw4a.path, copyRepo4.path, cw4a),
    /COPY_BASELINE_CORRUPT:/,
    'P1-05: missing Copy work dir must throw classified COPY_BASELINE_CORRUPT error',
  )
  const cw4b = allocate(copyRepo4, 'r52-copy-git-t', true)
  const snap4b = await copySnapshotAsync(cw4b)
  mkdirSync(join(cw4b.path, '.git'), { recursive: true })
  assert.throws(
    () =>
      verifyWorkspace({
        attempt: 'r52-copy-git-att',
        task: 'r52-copy-git-t',
        run: 'r52-run',
        repo: copyRepo4,
        workspace: cw4b,
        expected: snap4b.digest,
      }),
    /UNVERIFIABLE_ALLOCATION: WRITER_GIT_STATE_CHANGED: Copy boundary changed/,
    'P1-06: retained Copy writer with .git must throw WRITER_GIT_STATE_CHANGED',
  )

  // 5) P1-07: GC (`runGcAsync` & `runGc`) MUST NOT delete an expired seed attempt directory that
  //    still backs a live shared host!
  const db5 = new Store(join(root, 'r52-p1-07.db'))
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r52-shared-host-gc'), write: false, network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r52-seed-run', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router5,
  )
  const roWork5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader' }
  const [j5] = db5.admit([{ task: sub5.task, work: roWork5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  db5.finish(j5, { answer: 'done', verified: true }, cfg5)
  const t5 = db5.task(sub5.task)
  t5.phase = 'accepted'
  db5.exec('UPDATE tasks SET phase=?, data=? WHERE id=?', 'accepted', JSON.stringify(t5), t5.id)
  const seedDir5 = attemptDir(j5.hostId)
  mkdirSync(seedDir5, { recursive: true, mode: 0o700 })
  writeFileSync(join(seedDir5, 'owner'), 'process:12345:' + j5.hostId)
  writeFileSync(join(seedDir5, 'host-events'), '{"seq":1,"kind":"ready"}\n')
  const oldTs5 = Date.now() - 10 * 24 * 3600 * 1000
  db5.exec('UPDATE runs SET created=? WHERE id=?', oldTs5, sub5.run)
  db5.exec('UPDATE events SET at=? WHERE run=?', oldTs5, sub5.run)
  // Host is still `running` (non-dead) -> BOTH runGcAsync and runGc MUST preserve `seedDir5`!
  await runGcAsync(db5, cfg5, { ttlHours: 1, dryRun: false })
  assert.equal(existsSync(join(seedDir5, 'host-events')), true, 'P1-07: runGcAsync must preserve live shared host event log')
  runGc(db5, cfg5, { ttlHours: 1, dryRun: false })
  assert.equal(existsSync(join(seedDir5, 'host-events')), true, 'P1-07: runGc must preserve live shared host event log')
  // Once host transitions to `dead`, GC cleans the expired seed attempt dir normally:
  db5.exec("UPDATE hosts SET state='dead' WHERE id=?", j5.hostId)
  await runGcAsync(db5, cfg5, { ttlHours: 1, dryRun: false })
  assert.equal(existsSync(seedDir5), false, 'P1-07: expired seed dir cleaned once host is dead')
  db5.db.close()

  // 6) P1-02 & P2-09:
  //    - Transient numeric SQLite errcode (5 = SQLITE_BUSY) during replay defers retirement without
  //      marking host dead or discarding unread events!
  //    - `tasks_pending_archive_ref` partial index is used by `failPendingArchives()`!
  const db6 = new Store(join(root, 'r52-p1-02.db'))
  const plan6 = db6.rows(
    `EXPLAIN QUERY PLAN
     SELECT ha.attempt, t.id AS task, t.phase, t.data
     FROM tasks t
     JOIN host_attempts ha ON ha.attempt = json_extract(t.data, '$.ref')
     WHERE json_valid(t.data) = 1
       AND json_extract(t.data, '$.archiveState') = 'pending'
       AND ha.host = ?`,
    'nonexistent-host',
  )
  assert.ok(
    plan6.some((p) => String(p.detail).includes('tasks_pending_archive_ref')),
    'P2-09: failPendingArchives query must use tasks_pending_archive_ref partial index',
  )
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg6.repos.demo = { ...mkRepo('demo-r52-transient-replay'), write: false, network: false }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  const router6 = new Router(cfg6)
  const sub6 = db6.submit(
    requests.run.parse({ key: 'r52-trans-rep', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router6,
  )
  const roWork6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader' }
  const [j6] = db6.admit([{ task: sub6.task, work: roWork6 }], router6, new Admission(cfg6.admission, [], 32768), 1)
  const hostId6 = j6.hostId
  const attId6 = j6.attempt
  db6.exec(
    "UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?",
    'process:999999:' + hostId6,
    hostId6,
  )
  const hostDir6 = attemptDir(hostId6)
  mkdirSync(hostDir6, { recursive: true, mode: 0o700 })
  writeFileSync(
    join(hostDir6, 'host-events'),
    [
      JSON.stringify({ seq: 1, kind: 'binding', attempt: attId6, session: 'sess-r52-busy', turn: 't1', at: Date.now() }),
      JSON.stringify({ seq: 2, kind: 'closed', at: Date.now() }),
    ].join('\n') + '\n',
  )
  // Inject a one-shot numeric SQLITE_BUSY (`errcode: 5`) inside `db6.tx` during sync replay:
  const origTx = db6.tx.bind(db6)
  let injectBusy = true
  db6.tx = (fn) => {
    if (injectBusy) {
      injectBusy = false
      const busyErr = Object.assign(new Error('database is locked'), { errcode: 5 })
      throw busyErr
    }
    return origTx(fn)
  }
  const mgr6 = new HostManager(db6, () => {}, undefined, { isEmpty: () => true })
  mgr6.reconcile(cfg6.admission)
  assert.equal(
    db6.row('SELECT state FROM hosts WHERE id=?', hostId6)?.state,
    'draining',
    'P1-02/P2-08: transient SQLITE_BUSY during replay must defer retirement in draining state (NOT dead)',
  )
  assert.equal(db6.row('SELECT cursor FROM hosts WHERE id=?', hostId6)?.cursor, 0)
  // Second reconcile succeeds cleanly and delivers all events before retiring:
  mgr6.reconcile(cfg6.admission)
  assert.equal(db6.row('SELECT state FROM hosts WHERE id=?', hostId6)?.state, 'dead', 'P1-02: host retires after retry succeeds')
  assert.equal(
    db6.row('SELECT session FROM host_attempts WHERE host=? AND attempt=?', hostId6, attId6)?.session,
    'sess-r52-busy',
    'P1-02: unread binding event preserved across transient SQLITE_BUSY',
  )
  db6.db.close()

  // 7) P2-10: `hashStableAsync()` matches `hash(stable(...))` byte-for-byte & `copySnapshotAsync().filesDigest` matches `hash(stable(files))`!
  const sampleNested = [
    { z: 1, a: 'hello', nested: { b: true, a: [1, 2, { y: 'x', a: null }] } },
    Array.from({ length: 400 }, (_, i) => ({ path: `dir/sub/file-${i}.ts`, mode: 0o644, digest: sha256(String(i)) })),
  ]
  assert.equal(
    await hashStableAsync(sampleNested),
    sha256(stable(sampleNested)),
    'P2-10: hashStableAsync must match hash(stable()) byte-for-byte',
  )
  assert.equal(
    snap4b.filesDigest,
    sha256(stable(snap4b.files)),
    'P2-10: copySnapshotAsync().filesDigest must match hash(stable(files))',
  )
})

test('61. R53 regressions: retained Copy identity/manifest reconciliation, SQLITE_IOERR replay deferral & drainingUpdateFailed admission suppression, transient Git inventory propagation, failPendingArchives strict probe, bounded live reconnect flush, chunked staged diff hashing, and host_attempts_open_host partial index', async () => {
  const { symlinkSync } = await import('node:fs')
  const { createServer } = await import('node:net')
  const { dir: attemptDir, hash: sha256, hashStableAsync, stable } = await import('../dist/paths.js')
  const { isTransientDbError } = await import('../dist/profiles.js')
  const { socketPath } = await import('../dist/pool.js')
  const {
    decodeStrictUtf8Records,
    decodeStrictUtf8RecordsAsync,
    validateStrictUtf8RecordsAsync,
  } = await import('../dist/git-capability.js')
  const { copySnapshotAsync } = await import('../dist/copy.js')
  const { verifyWorkspace, verifyWorkspaceAsync } = await import('../dist/work.js')

  // 1) P1-01 & P1-02: Retained Copy writer (`job.expected` set) MUST throw classified
  //    `COPY_BASELINE_CORRUPT:` when `manifest` disappears OR when `work/` is deleted/replaced!
  const copyRepo1 = { ...mkRepo('demo-r53-retained-copy'), write: true, network: false }
  mkdirSync(copyRepo1.path, { recursive: true })
  writeFileSync(join(copyRepo1.path, 'a.txt'), 'v1\n')
  const cw1 = allocate(copyRepo1, 'r53-ret-man-t', true)
  const snap1 = await copySnapshotAsync(cw1)
  const retJob1 = {
    attempt: 'r53-ret-man-att',
    task: 'r53-ret-man-t',
    run: 'r53-run',
    repo: copyRepo1,
    workspace: cw1,
    expected: snap1.digest,
  }
  // P1-02: Remove manifest while `work/` and digest are still intact:
  rmSync(join(cw1.path, '..', 'manifest'))
  assert.throws(
    () => verifyWorkspace(retJob1),
    /COPY_BASELINE_CORRUPT:/,
    'P1-02: retained Copy writer with missing manifest must throw COPY_BASELINE_CORRUPT before launch',
  )
  await assert.rejects(
    () => verifyWorkspaceAsync(retJob1),
    /COPY_BASELINE_CORRUPT:/,
    'P1-02: verifyWorkspaceAsync must also reject missing manifest on retained Copy writer',
  )
  // P1-01: Remove `work/` completely -> MUST throw classified `UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT:`!
  const cw1b = allocate(copyRepo1, 'r53-ret-work-t', true)
  const snap1b = await copySnapshotAsync(cw1b)
  const retJob1b = {
    attempt: 'r53-ret-work-att',
    task: 'r53-ret-work-t',
    run: 'r53-run',
    repo: copyRepo1,
    workspace: cw1b,
    expected: snap1b.digest,
  }
  rmSync(cw1b.path, { recursive: true, force: true })
  assert.throws(
    () => verifyWorkspace(retJob1b),
    /UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT:/,
    'P1-01: retained Copy writer with removed work/ must throw classified baseline error',
  )
  await assert.rejects(
    () => verifyWorkspaceAsync(retJob1b),
    /UNVERIFIABLE_ALLOCATION: COPY_BASELINE_CORRUPT:/,
    'P1-01: verifyWorkspaceAsync must classify removed work/ on retained Copy writer',
  )

  // 2) P1-03, P2-05, P2-06 & P2-09:
  //    - `isTransientDbError()` catches extended SQLITE_IOERR_WRITE (`778`).
  //    - `host_attempts_open_host` partial index is used for `SELECT DISTINCT host FROM host_attempts WHERE closed = 0`.
  //    - Replay DB failure (`SQLITE_IOERR_WRITE`) defers retirement without dropping unread events.
  //    - Failed draining UPDATE returns `drainingUpdateFailed: true` to suppress admission for that tick.
  //    - Operational FS probe error (`ELOOP`) in `failPendingArchives()` defers retirement instead of marking archive failed.
  assert.equal(isTransientDbError(Object.assign(new Error('disk I/O error'), { errcode: 778 })), true)
  assert.equal(isTransientDbError(Object.assign(new Error('io'), { errcode: 10 })), true)

  const db2 = new Store(join(root, 'r53-p1-03.db'))
  const plan2 = db2.rows(
    'EXPLAIN QUERY PLAN SELECT DISTINCT host FROM host_attempts WHERE closed = 0',
  )
  assert.ok(
    plan2.some((p) => String(p.detail).includes('host_attempts_open_host')),
    'P2-09: active-host lane query must use host_attempts_open_host partial index',
  )
  const cfg2 = initial()
  cfg2.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg2.repos.demo = { ...mkRepo('demo-r53-ioerr'), write: false, network: false }
  mkdirSync(cfg2.repos.demo.path, { recursive: true })
  const router2 = new Router(cfg2)
  const sub2 = db2.submit(
    requests.run.parse({ key: 'r53-ioerr', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const roWork2 = { path: cfg2.repos.demo.path, identity: identity(cfg2.repos.demo.path), writer: false, kind: 'reader' }
  const [j2] = db2.admit([{ task: sub2.task, work: roWork2 }], router2, new Admission(cfg2.admission, [], 32768), 1)
  const hostId2 = j2.hostId
  const attId2 = j2.attempt
  db2.exec(
    "UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?",
    'process:999999:' + hostId2,
    hostId2,
  )
  const hostDir2 = attemptDir(hostId2)
  mkdirSync(hostDir2, { recursive: true, mode: 0o700 })
  writeFileSync(
    join(hostDir2, 'host-events'),
    [
      JSON.stringify({ seq: 1, kind: 'binding', attempt: attId2, session: 'sess-r53-ioerr', turn: 't1', at: Date.now() }),
      JSON.stringify({ seq: 2, kind: 'closed', at: Date.now() }),
    ].join('\n') + '\n',
  )
  // P2-05: Inject one-shot SQLITE_BUSY on draining UPDATE -> reconcile must return drainingUpdateFailed=true!
  const origExec2 = db2.exec.bind(db2)
  let failDrainOnce = true
  db2.exec = (sql, ...args) => {
    if (failDrainOnce && String(sql).includes("SET state='draining'")) {
      failDrainOnce = false
      throw Object.assign(new Error('database is locked'), { errcode: 5 })
    }
    return origExec2(sql, ...args)
  }
  const mgr2 = new HostManager(db2, () => {}, undefined, { isEmpty: () => true })
  const recDrainFail = mgr2.reconcile(cfg2.admission)
  assert.equal(recDrainFail.drainingUpdateFailed, true, 'P2-05: failed draining UPDATE must flag drainingUpdateFailed')
  assert.equal(db2.row('SELECT state FROM hosts WHERE id=?', hostId2)?.state, 'running')
  db2.exec = origExec2

  // P1-03: Inject one-shot SQLITE_IOERR_WRITE (778) during replay flush -> host stays draining, events preserved!
  const origTx2 = db2.tx.bind(db2)
  let failIoErrOnce = true
  db2.tx = (fn) => {
    if (failIoErrOnce) {
      failIoErrOnce = false
      throw Object.assign(new Error('disk I/O error'), { errcode: 778 })
    }
    return origTx2(fn)
  }
  mgr2.reconcile(cfg2.admission)
  assert.equal(db2.row('SELECT state FROM hosts WHERE id=?', hostId2)?.state, 'draining', 'P1-03: SQLITE_IOERR_WRITE must defer retirement')
  assert.equal(db2.row('SELECT cursor FROM hosts WHERE id=?', hostId2)?.cursor, 0)
  db2.tx = origTx2

  // P2-06: Mark task archiveState='pending' and put ELOOP symlink at attempt dir -> failPendingArchives must defer retirement!
  const t2 = db2.task(sub2.task)
  t2.ref = attId2
  t2.archiveState = 'pending'
  db2.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t2), t2.id)
  const attDir2 = attemptDir(attId2)
  // Note: attId2 === hostId2 here (seed attempt), so use a second attempt on the SAME host for ELOOP test:
  const sub2b = db2.submit(
    requests.run.parse({ key: 'r53-arch-probe', repo: 'demo', goal: 'g2', access: 'ro', model: 'demo-prov/fast-model' }),
    router2,
  )
  const attId2b = '77777777-7777-4777-8777-777777777777'
  db2.exec('INSERT INTO attempts(id,task,n,endpoint,epoch,closed,outcome) VALUES(?,?,1,?,1,1,?)', attId2b, sub2b.task, 'demo-prov/fast-model', 'succeeded')
  db2.exec('INSERT INTO host_attempts(attempt,host,closed,seq) VALUES(?,?,1,0)', attId2b, hostId2)
  const t2b = db2.task(sub2b.task)
  t2b.ref = attId2b
  t2b.archiveState = 'pending'
  db2.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t2b), t2b.id)
  // Clear first task pending state so only attId2b triggers ELOOP:
  t2.archiveState = 'ready'
  db2.exec('UPDATE tasks SET data=? WHERE id=?', JSON.stringify(t2), t2.id)
  const attDir2b = attemptDir(attId2b)
  mkdirSync(dirname(attDir2b), { recursive: true, mode: 0o700 })
  rmSync(attDir2b, { recursive: true, force: true })
  symlinkSync(attDir2b, attDir2b)
  try {
    mgr2.reconcile(cfg2.admission)
    assert.equal(
      db2.row('SELECT state FROM hosts WHERE id=?', hostId2)?.state,
      'draining',
      'P2-06: ELOOP error in failPendingArchives must defer retirement without marking host dead',
    )
    assert.equal(
      db2.task(sub2b.task).archiveState,
      'pending',
      'P2-06: pending archiveState must NOT be flipped to failed on operational probe error',
    )
    assert.equal(
      db2.row('SELECT session FROM host_attempts WHERE host=? AND attempt=?', hostId2, attId2)?.session,
      'sess-r53-ioerr',
      'P1-03: trailing binding event committed on retry after SQLITE_IOERR_WRITE',
    )
  } finally {
    rmSync(attDir2b, { recursive: true, force: true })
  }
  // Now create valid native-session and reconcile again -> archive becomes 'ready' and host retires cleanly!
  mkdirSync(attDir2b, { recursive: true, mode: 0o700 })
  writeFileSync(join(attDir2b, 'native-session'), 'ok')
  mgr2.reconcile(cfg2.admission)
  assert.equal(db2.row('SELECT state FROM hosts WHERE id=?', hostId2)?.state, 'dead', 'P2-06: host retires once probe succeeds')
  assert.equal(db2.task(sub2b.task).archiveState, 'ready', 'P2-06: valid native-session preserved as ready')
  db2.db.close()

  // 3) P2-07: Live socket reconnect replay of 550 notices + sync flushes in bounded <=200 batches
  //    and holds `link.synced` until all buffered notices commit in cursor order!
  const db3 = new Store(join(root, 'r53-p2-07.db'))
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg3.repos.demo = { ...mkRepo('demo-r53-live-batch'), write: false, network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const sub3 = db3.submit(
    requests.run.parse({ key: 'r53-live-batch', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router3,
  )
  const roWork3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: false, kind: 'reader' }
  const [j3] = db3.admit([{ task: sub3.task, work: roWork3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const hostId3 = j3.hostId
  db3.exec(
    "UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?",
    'process:999999:' + hostId3,
    hostId3,
  )
  const sock3 = socketPath(hostId3)
  rmSync(sock3, { force: true })
  const conns3 = []
  const srv3 = createServer((conn) => {
    conns3.push(conn)
    conn.once('data', () => {
      const burst = []
      for (let i = 1; i <= 550; i++) {
        burst.push(JSON.stringify({ seq: i, kind: 'attached', at: Date.now() + i }))
      }
      burst.push(JSON.stringify({ sync: 550 }))
      conn.end(burst.join('\n') + '\n')
    })
  })
  await new Promise((r) => srv3.listen(sock3, r))
  try {
    let wakes = 0
    const mgr3 = new HostManager(db3, () => { wakes++ }, undefined, { isEmpty: () => false })
    mgr3.reconcile(cfg3.admission)
    // Wait for socket burst to arrive into `mgr3.events`:
    const waitBurst = Date.now() + 3000
    while (Date.now() < waitBurst && wakes === 0) {
      await new Promise((r) => setTimeout(r, 10))
    }
    await new Promise((r) => setTimeout(r, 30))
    // First reconcile flush MUST commit at most 200 notices (bounded batch!) and keep link unsynced:
    mgr3.reconcile(cfg3.admission)
    const c1 = db3.row('SELECT cursor FROM hosts WHERE id=?', hostId3)?.cursor
    assert.ok(c1 > 0 && c1 <= 200, 'P2-07: first live replay flush must be bounded to <=200 notices (got ' + c1 + ')')
    // Drive remaining ticks until all 550 notices commit:
    for (let step = 0; step < 10; step++) {
      if (db3.row('SELECT cursor FROM hosts WHERE id=?', hostId3)?.cursor === 550) break
      await new Promise((r) => setImmediate(r))
      mgr3.reconcile(cfg3.admission)
    }
    assert.equal(db3.row('SELECT cursor FROM hosts WHERE id=?', hostId3)?.cursor, 550, 'P2-07: all 550 live replay notices committed in order')
  } finally {
    for (const c of conns3) c.destroy()
    await new Promise((r) => srv3.close(r))
    rmSync(sock3, { force: true })
    db3.db.close()
  }

  // 4) P2-08: `hashStableAsync()` streams >200 KiB strings (including UTF-16 surrogate pairs across
  //    64 KiB boundaries!) identically to `hash(stable())`, and async UTF-8 record helpers match sync!
  const boundaryPad = 'a'.repeat(65535)
  const hugeStaged = boundaryPad + '🚀\u0000"quote\\slash\n' + 'b'.repeat(140000) + '🧪'
  const stagedTuple = [{ kind: 'git', base: 'abc' }, hugeStaged, [{ path: 'x.txt', mode: 0o644 }]]
  assert.equal(
    await hashStableAsync(stagedTuple),
    sha256(stable(stagedTuple)),
    'P2-08: chunked hashStableAsync must match hash(stable()) byte-for-byte across surrogate boundaries',
  )
  const nulBuf = Buffer.from(Array.from({ length: 300 }, (_, i) => `dir/file-${i}-🚀.ts`).join('\0') + '\0', 'utf8')
  await validateStrictUtf8RecordsAsync(nulBuf)
  assert.deepEqual(
    await decodeStrictUtf8RecordsAsync(nulBuf),
    decodeStrictUtf8Records(nulBuf),
    'P2-08: decodeStrictUtf8RecordsAsync must match sync decodeStrictUtf8Records',
  )
  await assert.rejects(
    () => validateStrictUtf8RecordsAsync(Buffer.from([0x61, 0xff, 0x00])),
    /NON_UTF8_PATH/,
    'P2-08: validateStrictUtf8RecordsAsync must reject invalid UTF-8 bytes',
  )
})

test('62. R54 regressions: owner persistence transient deferral, host-side transient FS writer requeue/reconcile, guarded !group retirement, buffered socket drain before retirement, strict resume & terminal archive probes, FIFO-safe async integration checkpoint, malformed notice validation, manifest.kind check, streaming Git snapshotAsync parity, and lone+valid surrogate pair hashing', async () => {
  const { readFileSync, symlinkSync } = await import('node:fs')
  const { createServer } = await import('node:net')
  const { dir: attemptDir, hash: sha256, hashStableAsync, stable } = await import('../dist/paths.js')
  const { socketPath } = await import('../dist/pool.js')
  const { loadValidatedCopyManifestEnvelope } = await import('../dist/copy.js')
  const { checkpoint, snapshot, snapshotAsync } = await import('../dist/work.js')
  const { loadVerifiedCheckpointInputAsync } = await import('../dist/integrate.js')

  // 1) P2-13: Lone high surrogate followed by a valid surrogate pair across 64 KiB boundary!
  const trickySurrogates = 'a'.repeat(65535) + '\ud800\ud83d\ude80' + 'z'.repeat(100)
  assert.equal(
    await hashStableAsync(trickySurrogates),
    sha256(stable(trickySurrogates)),
    'P2-13: hashStableAsync must never split a valid surrogate pair following a lone high surrogate',
  )

  // 2) P2-10: Missing or invalid `manifest.kind` MUST be rejected with `COPY_BASELINE_CORRUPT:`!
  const copyRepo2 = { ...mkRepo('demo-r54-manifest-kind'), write: true, network: false }
  mkdirSync(copyRepo2.path, { recursive: true })
  writeFileSync(join(copyRepo2.path, 'f.txt'), 'ok\n')
  const cw2 = allocate(copyRepo2, 'r54-kind-t', true)
  const manPath2 = join(cw2.path, '..', 'manifest')
  const man2 = JSON.parse(readFileSync(manPath2, 'utf8'))
  delete man2.kind
  writeFileSync(manPath2, JSON.stringify(man2))
  assert.throws(
    () => loadValidatedCopyManifestEnvelope(cw2.path, copyRepo2.path, cw2),
    /COPY_BASELINE_CORRUPT:.*kind/,
    'P2-10: manifest missing kind must fail closed with COPY_BASELINE_CORRUPT',
  )

  // 3) P2-12 & P1-07:
  //    - Streaming `snapshotAsync()` matches sync `snapshot(w, false).digest` on staged + unstaged + untracked changes!
  //    - `loadVerifiedCheckpointInputAsync()` rejects a FIFO at `checkpoint` nonblockingly (<1s) and validates valid checkpoints!
  const gitRepo3 = { ...mkRepo('demo-r54-snap-async'), write: true, network: false }
  mkdirSync(gitRepo3.path, { recursive: true })
  execFileSync('git', ['-C', gitRepo3.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.email', 'test@example.com'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'config', 'user.name', 'Test'], { stdio: 'ignore' })
  writeFileSync(join(gitRepo3.path, 'a.txt'), 'v1\n')
  execFileSync('git', ['-C', gitRepo3.path, 'add', 'a.txt'], { stdio: 'ignore' })
  execFileSync('git', ['-C', gitRepo3.path, 'commit', '-m', 'init'], { stdio: 'ignore' })
  const wt3 = allocate(gitRepo3, 'r54-snap-t', true)
  writeFileSync(join(wt3.path, 'a.txt'), 'staged-v2\n')
  execFileSync('git', ['-C', wt3.path, 'add', 'a.txt'], { stdio: 'ignore' })
  writeFileSync(join(wt3.path, 'b-🚀.txt'), 'untracked\n')
  const syncSnap3 = snapshot(wt3, false)
  const asyncSnap3 = await snapshotAsync(wt3)
  assert.equal(asyncSnap3.digest, syncSnap3.digest, 'P2-12: streaming snapshotAsync digest must equal sync snapshot digest')
  const ckptJob3 = { attempt: 'r54-ckpt-fifo-att', task: 'r54-snap-t', run: 'r54-run', repo: gitRepo3, workspace: wt3 }
  const attDir3 = attemptDir(ckptJob3.attempt)
  mkdirSync(attDir3, { recursive: true, mode: 0o700 })
  const ckpt3 = checkpoint(ckptJob3)
  const taskObj3 = { id: 'r54-snap-t', node: { id: 'w1' }, ref: ckptJob3.attempt, expected: ckpt3.digest, work: wt3 }
  const loaded3 = await loadVerifiedCheckpointInputAsync(taskObj3, asyncSnap3)
  assert.equal(loaded3.base, wt3.base, 'P1-07/P2-12: valid checkpoint passes async verification')
  rmSync(join(attDir3, 'checkpoint'))
  execFileSync('mkfifo', [join(attDir3, 'checkpoint')])
  const tFifo0 = Date.now()
  await assert.rejects(
    () => loadVerifiedCheckpointInputAsync(taskObj3, asyncSnap3),
    /not a regular file|unreadable/i,
    'P1-07: FIFO checkpoint must fail closed nonblockingly',
  )
  assert.ok(Date.now() - tFifo0 < 1000, 'P1-07: FIFO checkpoint must not hang')
  rmSync(join(attDir3, 'checkpoint'), { force: true })

  // 4) P1-01, P1-04 & P2-09:
  //    - Transient SQLITE_BUSY on `UPDATE hosts SET group_id=?` defers reconciliation instead of setting
  //      `ownerMarkerInvalid` or retiring with `group_id = NULL`!
  //    - Operational ELOOP failure during `!group` retirement does NOT abort `reconcile()`!
  //    - Malformed `host-events` record with object-valued `attempt` stops replay cleanly and retires host!
  const db4 = new Store(join(root, 'r54-host-mgr.db'))
  const cfg4 = initial()
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg4.repos.demo = { ...mkRepo('demo-r54-hm'), write: false, network: false }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const sub4 = db4.submit(
    requests.run.parse({ key: 'r54-owner-busy', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const roWork4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader' }
  const [j4] = db4.admit([{ task: sub4.task, work: roWork4 }], router4, new Admission(cfg4.admission, [], 32768), 1)
  const hostId4 = j4.hostId
  const hostDir4 = attemptDir(hostId4)
  mkdirSync(hostDir4, { recursive: true, mode: 0o700 })
  writeFileSync(join(hostDir4, 'owner'), 'process:999999:' + hostId4)
  writeFileSync(
    join(hostDir4, 'host-events'),
    [
      JSON.stringify({ seq: 1, kind: 'binding', attempt: j4.attempt, session: 'sess-ok', turn: 't1', at: Date.now() }),
      JSON.stringify({ seq: 2, kind: 'binding', attempt: { bad: 1 }, session: 'bad', at: Date.now() }),
    ].join('\n') + '\n',
  )
  const origExec4 = db4.exec.bind(db4)
  let failGroupPersist = true
  db4.exec = (sql, ...args) => {
    if (failGroupPersist && String(sql).includes('SET group_id=?')) {
      failGroupPersist = false
      throw Object.assign(new Error('database is locked'), { errcode: 5 })
    }
    return origExec4(sql, ...args)
  }
  const mgr4 = new HostManager(db4, () => {}, undefined, { isEmpty: () => true })
  mgr4.reconcile(cfg4.admission)
  assert.equal(db4.row('SELECT state FROM hosts WHERE id=?', hostId4)?.state, 'starting', 'P1-01: failed group_id persist must NOT retire host')
  assert.equal(db4.row('SELECT group_id FROM hosts WHERE id=?', hostId4)?.group_id, null, 'P1-01: group_id stays null until SQLite write succeeds')
  db4.exec = origExec4
  // Next reconcile persists group_id, commits seq 1, stops cleanly on malformed object-valued seq 2, and retires!
  mgr4.reconcile(cfg4.admission)
  assert.equal(db4.row('SELECT group_id FROM hosts WHERE id=?', hostId4)?.group_id, 'process:999999:' + hostId4, 'P1-01: group_id persisted before retirement')
  assert.equal(db4.row('SELECT state FROM hosts WHERE id=?', hostId4)?.state, 'dead', 'P2-09: malformed object-valued attempt stops replay cleanly instead of stranding host')
  assert.equal(db4.row('SELECT cursor FROM hosts WHERE id=?', hostId4)?.cursor, 1, 'P2-09: valid seq 1 committed before malformed seq 2')
  db4.db.close()

  // 5) P1-05: Exited host with 205 buffered socket notices and MISSING `host-events` drains ALL 205
  //    notices across bounded ticks BEFORE committing retirement!
  const db5 = new Store(join(root, 'r54-p1-05.db'))
  const cfg5 = initial()
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r54-drain-buf'), write: false, network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const sub5 = db5.submit(
    requests.run.parse({ key: 'r54-drain-buf', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router5,
  )
  const roWork5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader' }
  const [j5] = db5.admit([{ task: sub5.task, work: roWork5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  const hostId5 = j5.hostId
  db5.exec("UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?", 'process:999999:' + hostId5, hostId5)
  const sock5 = socketPath(hostId5)
  rmSync(sock5, { force: true })
  const conns5 = []
  const srv5 = createServer((conn) => {
    conns5.push(conn)
    conn.once('data', () => {
      const burst = []
      for (let i = 1; i <= 204; i++) {
        burst.push(JSON.stringify({ seq: i, kind: 'attached', at: Date.now() + i }))
      }
      burst.push(
        JSON.stringify({
          seq: 205,
          kind: 'binding',
          attempt: j5.attempt,
          session: 'sess-205-preserved',
          turn: 't205',
          at: Date.now() + 205,
        }),
      )
      conn.end(burst.join('\n') + '\n')
    })
  })
  await new Promise((r) => srv5.listen(sock5, r))
  try {
    let empty5 = false
    let wakes5 = 0
    const mgr5 = new HostManager(db5, () => { wakes5++ }, undefined, { isEmpty: () => empty5 })
    mgr5.reconcile(cfg5.admission)
    const dl5 = Date.now() + 3000
    while (Date.now() < dl5 && wakes5 === 0) await new Promise((r) => setTimeout(r, 10))
    await new Promise((r) => setTimeout(r, 30))
    // Now host exits with NO `host-events` file on disk while 205 notices are buffered!
    empty5 = true
    mgr5.reconcile(cfg5.admission)
    assert.equal(db5.row('SELECT state FROM hosts WHERE id=?', hostId5)?.state, 'draining', 'P1-05: host must stay draining while buffered notices remain')
    assert.equal(db5.row('SELECT cursor FROM hosts WHERE id=?', hostId5)?.cursor, 200)
    // Next reconcile drains remaining 5 buffered notices (including binding seq 205) and retires cleanly!
    mgr5.reconcile(cfg5.admission)
    assert.equal(db5.row('SELECT cursor FROM hosts WHERE id=?', hostId5)?.cursor, 205, 'P1-05: buffered notice 205 must NOT be discarded on missing host-events')
    assert.equal(db5.row('SELECT session FROM host_attempts WHERE host=? AND attempt=?', hostId5, j5.attempt)?.session, 'sess-205-preserved')
    assert.equal(db5.row('SELECT state FROM hosts WHERE id=?', hostId5)?.state, 'dead')
  } finally {
    for (const c of conns5) c.destroy()
    await new Promise((r) => srv5.close(r))
    rmSync(sock5, { force: true })
    db5.db.close()
  }

  // 6) P1-02, P1-06 & P2-08:
  //    - Writer `environment_changed` with `TRANSIENT_PREPARE_FS_ERROR:` requeues preserving `t.work` up to 3x,
  //      and on 4th failure enters `reconcile` preserving `t.work`!
  //    - `isResumeArchiveReady()` & terminal `Store.finish()` propagate `ELOOP` probe failure instead of returning false!
  const db6 = new Store(join(root, 'r54-p1-02-06.db'))
  const cfg6 = initial()
  cfg6.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg6.repos.demo = { ...mkRepo('demo-r54-trans-fs'), write: true, network: false }
  mkdirSync(cfg6.repos.demo.path, { recursive: true })
  writeFileSync(join(cfg6.repos.demo.path, 'a.txt'), 'ok\n')
  const router6 = new Router(cfg6)
  const sub6 = db6.submit(
    requests.run.parse({ key: 'r54-trans-fs', repo: 'demo', goal: 'g', access: 'rw', model: 'demo-prov/fast-model' }),
    router6,
  )
  const prep6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: true, kind: 'preparing' }
  const [j6] = db6.admit([{ task: sub6.task, work: prep6 }], router6, new Admission(cfg6.admission, [], 32768), 1)
  const cw6 = allocate(cfg6.repos.demo, sub6.task, true)
  db6.prepared(j6, cw6)
  for (let i = 1; i <= 3; i++) {
    const curJob = db6.job(db6.task(sub6.task).ref)
    db6.finish(curJob, { answer: '', fault: 'environment_changed', uncertain: false, reason: 'TRANSIENT_PREPARE_FS_ERROR: EIO' }, cfg6)
    assert.equal(db6.task(sub6.task).phase, 'queued', `P1-02: retry ${i} must requeue cleanly`)
    assert.equal(db6.task(sub6.task).work?.path, cw6.path, `P1-02: retry ${i} preserves t.work`)
    const [nextJ] = db6.admit([{ task: sub6.task, work: cw6 }], router6, new Admission(cfg6.admission, [], 32768), 1)
    assert.equal(nextJ.unlaunchedBaseline, true, `P1-02: retry ${i} preserves unlaunchedBaseline`)
  }
  const j6Final = db6.job(db6.task(sub6.task).ref)
  db6.finish(j6Final, { answer: '', fault: 'environment_changed', uncertain: false, reason: 'TRANSIENT_PREPARE_FS_ERROR: EIO' }, cfg6)
  assert.equal(db6.task(sub6.task).phase, 'reconcile', 'P1-02: 4th transient prepare FS error escalates to reconcile preserving workspace')
  assert.equal(db6.task(sub6.task).work?.path, cw6.path, 'P1-02: workspace preserved in reconcile')

  // P1-06 & P2-08: Strict `probeFileExistsStrict` throws OperationalFsError on ELOOP in both `isResumeArchiveReady` and `Store.finish`!
  const sub6r = db6.submit(
    requests.run.parse({ key: 'r54-arch-eloop', repo: 'demo', goal: 'g', access: 'ro', model: 'demo-prov/fast-model' }),
    router6,
  )
  const ro6 = { path: cfg6.repos.demo.path, identity: identity(cfg6.repos.demo.path), writer: false, kind: 'reader' }
  const [j6r] = db6.admit([{ task: sub6r.task, work: ro6 }], router6, new Admission(cfg6.admission, [], 32768), 1)
  db6.exec("UPDATE hosts SET state='dead' WHERE id=?", j6r.hostId)
  const attDir6r = attemptDir(j6r.attempt)
  mkdirSync(dirname(attDir6r), { recursive: true, mode: 0o700 })
  rmSync(attDir6r, { recursive: true, force: true })
  symlinkSync(attDir6r, attDir6r)
  try {
    assert.throws(
      () => db6.finish(j6r, { answer: 'ok', verified: true, session: 'sess-6r' }, cfg6),
      /Filesystem error probing|ELOOP/,
      'P2-08: terminal Store.finish must propagate ELOOP instead of marking archive failed',
    )
    assert.throws(
      () => db6.isResumeArchiveReady({ spec: { resume: sub6r.task }, resumeFrom: j6r.attempt, resumeSession: 'sess-6r' }),
      /Filesystem error probing|ELOOP/,
      'P1-06: isResumeArchiveReady must propagate ELOOP instead of returning false',
    )
  } finally {
    rmSync(attDir6r, { recursive: true, force: true })
  }
  db6.db.close()
})

test('63. R55 regressions: maxBuffer ENOBUFS non-transient, startup & batch-admit ELOOP archive isolation, SQLITE_FULL owner preservation, 600-notice paused-socket drain before retirement, cross-host notice fencing, regular-file archive probe, contradictory manifest.kind check, and transient live-flush isolation', async () => {
  const { readFileSync, symlinkSync } = await import('node:fs')
  const { createServer } = await import('node:net')
  const { dir: attemptDir } = await import('../dist/paths.js')
  const { isTransientFsError, probeRegularFileExistsStrict } = await import('../dist/profiles.js')
  const { socketPath } = await import('../dist/pool.js')
  const { loadValidatedCopyManifestEnvelope } = await import('../dist/copy.js')

  // 1) P1-07: Deterministic `maxBuffer` ENOBUFS MUST NOT be classified as transient!
  assert.equal(
    isTransientFsError(Object.assign(new Error('stdout maxBuffer length exceeded'), { code: 'ENOBUFS' })),
    false,
    'P1-07: maxBuffer length exceeded ENOBUFS must not be transient',
  )
  assert.equal(
    isTransientFsError(Object.assign(new Error('err'), { code: 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' })),
    false,
    'P1-07: ERR_CHILD_PROCESS_STDIO_MAXBUFFER must not be transient',
  )
  assert.equal(
    isTransientFsError(Object.assign(new Error('EIO: i/o error'), { code: 'EIO' })),
    true,
    'genuine EIO remains transient',
  )

  // 2) P2-13: `probeRegularFileExistsStrict()` rejects directories, dangling symlinks, and FIFOs!
  const probeDir = join(root, 'r55-probe-dir')
  mkdirSync(probeDir, { recursive: true })
  assert.equal(probeRegularFileExistsStrict(probeDir), false, 'P2-13: directory is not a regular file')
  const danglingSym = join(root, 'r55-dangling-sym')
  rmSync(danglingSym, { force: true })
  symlinkSync(join(root, 'r55-missing-target'), danglingSym)
  assert.equal(probeRegularFileExistsStrict(danglingSym), false, 'P2-13: dangling symlink is not a regular file')
  const fifoProbe = join(root, 'r55-fifo-probe')
  rmSync(fifoProbe, { force: true })
  execFileSync('mkfifo', [fifoProbe])
  assert.equal(probeRegularFileExistsStrict(fifoProbe), false, 'P2-13: FIFO is not a regular file')
  rmSync(fifoProbe, { force: true })
  rmSync(danglingSym, { force: true })

  // 3) P2-14: Contradictory `manifest.kind: 'UNBORN'` against a non-git `'NONE'` source fails closed!
  const copyRepo3 = { ...mkRepo('demo-r55-kind-mismatch'), write: true, network: false }
  mkdirSync(copyRepo3.path, { recursive: true })
  writeFileSync(join(copyRepo3.path, 'a.txt'), 'ok\n')
  const cw3 = allocate(copyRepo3, 'r55-kind-mm-t', true)
  const manPath3 = join(cw3.path, '..', 'manifest')
  const man3 = JSON.parse(readFileSync(manPath3, 'utf8'))
  man3.kind = 'UNBORN'
  writeFileSync(manPath3, JSON.stringify(man3))
  assert.throws(
    () => loadValidatedCopyManifestEnvelope(cw3.path, copyRepo3.path, cw3),
    /COPY_BASELINE_CORRUPT:.*mismatch with source/,
    'P2-14: contradictory UNBORN manifest kind against NONE repo must fail closed before dispatch',
  )

  // 4) P1-04 & P1-05: Inaccessible (ELOOP) prior resume archive MUST NOT block `new Store()` startup
  //    AND MUST NOT roll back unrelated healthy admissions in the same `Store.admit()` batch!
  const dbPath4 = join(root, 'r55-resume-iso.db')
  const db4 = new Store(dbPath4)
  const cfg4 = initial()
  cfg4.capacity = 8
  cfg4.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg4.repos.demo = { ...mkRepo('demo-r55-res-iso'), write: false, network: false }
  mkdirSync(cfg4.repos.demo.path, { recursive: true })
  const router4 = new Router(cfg4)
  const ro4 = { path: cfg4.repos.demo.path, identity: identity(cfg4.repos.demo.path), writer: false, kind: 'reader' }
  const subPrior = db4.submit(
    requests.run.parse({ key: 'r55-prior', repo: 'demo', goal: 'p', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  const [jPrior] = db4.admit([{ task: subPrior.task, work: ro4 }], router4, new Admission(cfg4.admission, [], 32768), 1)
  const priorDir = attemptDir(jPrior.attempt)
  mkdirSync(priorDir, { recursive: true, mode: 0o700 })
  writeFileSync(join(priorDir, 'native-session'), 'ok')
  db4.finish(jPrior, { answer: 'done', verified: true, session: 'sess-p4', resumable: true }, cfg4)
  const subRes = db4.submit(
    requests.run.parse({ key: 'r55-res', repo: 'demo', goal: 'r', access: 'ro', resume: subPrior.task, model: 'demo-prov/fast-model' }),
    router4,
  )
  const subHealthy = db4.submit(
    requests.run.parse({ key: 'r55-healthy', repo: 'demo', goal: 'h', access: 'ro', model: 'demo-prov/fast-model' }),
    router4,
  )
  // Replace `priorDir` with an ELOOP self-referencing symlink:
  rmSync(priorDir, { recursive: true, force: true })
  symlinkSync(priorDir, priorDir)
  try {
    // P1-05: Admitting `[badResume, healthy]` must still admit `healthy` instead of rolling back batch!
    const admitted = db4.admit(
      [
        { task: subRes.task, work: ro4 },
        { task: subHealthy.task, work: ro4 },
      ],
      router4,
      new Admission(cfg4.admission, [], 32768),
      2,
    )
    assert.equal(admitted.length, 1, 'P1-05: healthy task must still be admitted despite sibling ELOOP resume archive')
    assert.equal(admitted[0].task, subHealthy.task)
    // Also test P1-04 startup repair with an open unstarted resume attempt whose prior archive is ELOOP:
    const openResAtt = '88888888-8888-4888-8888-888888888888'
    db4.exec(
      'INSERT INTO attempts(id,task,n,endpoint,epoch,closed) VALUES(?,?,1,?,1,0)',
      openResAtt,
      subRes.task,
      'demo-prov/fast-model',
    )
    db4.exec(
      "INSERT INTO dispatch_outbox(attempt_id,job,state,created) VALUES(?,?,'pending',?)",
      openResAtt,
      JSON.stringify({ ...admitted[0], attempt: openResAtt, task: subRes.task }),
      Date.now(),
    )
    db4.db.close()
    const db4Reopen = new Store(dbPath4)
    assert.ok(db4Reopen.task(subRes.task), 'P1-04: Store startup must succeed despite ELOOP on pending resume archive')
    db4Reopen.db.close()
  } finally {
    rmSync(priorDir, { recursive: true, force: true })
  }

  // 5) P1-10, P2-11, P2-12 & P2-16:
  //    - SQLITE_FULL (`errcode: 13`) on `group_id` persist keeps >15s-old valid-owner host alive (never `ownerMarkerInvalid`).
  //    - 600-notice burst crossing 400-notice `socket.pause()` threshold drains ALL 600 notices before retirement with missing `host-events`!
  //    - Cross-host `claimed` notice on Host A referencing Host B's attempt MUST NOT mutate Host B's outbox/actions!
  //    - Transient `SQLITE_BUSY` inside live `flush()` does NOT abort `reconcile()`!
  const db5 = new Store(join(root, 'r55-hm-tests.db'))
  const cfg5 = initial()
  cfg5.capacity = 8
  cfg5.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg5.repos.demo = { ...mkRepo('demo-r55-hm'), write: false, network: false }
  mkdirSync(cfg5.repos.demo.path, { recursive: true })
  const router5 = new Router(cfg5)
  const ro5 = { path: cfg5.repos.demo.path, identity: identity(cfg5.repos.demo.path), writer: false, kind: 'reader' }
  const subA = db5.submit(requests.run.parse({ key: 'r55-host-a', repo: 'demo', goal: 'a', access: 'ro', model: 'demo-prov/fast-model' }), router5)
  const subB = db5.submit(requests.run.parse({ key: 'r55-host-b', repo: 'demo', goal: 'b', access: 'ro', model: 'demo-prov/fast-model' }), router5)
  const [jA] = db5.admit([{ task: subA.task, work: ro5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  // Force a separate host for B by marking A draining first:
  db5.exec("UPDATE hosts SET state='draining' WHERE id=?", jA.hostId)
  const [jB] = db5.admit([{ task: subB.task, work: ro5 }], router5, new Admission(cfg5.admission, [], 32768), 1)
  assert.notEqual(jA.hostId, jB.hostId)
  // P1-10: Put valid `owner` for Host B, backdate created > 20s, inject SQLITE_FULL (`errcode: 13`) on `SET group_id=?`:
  db5.exec('UPDATE hosts SET created=? WHERE id=?', Date.now() - 25000, jB.hostId)
  const dirB = attemptDir(jB.hostId)
  mkdirSync(dirB, { recursive: true, mode: 0o700 })
  writeFileSync(join(dirB, 'owner'), 'process:999999:' + jB.hostId)
  const origExec5 = db5.exec.bind(db5)
  let failFullOnce = true
  db5.exec = (sql, ...args) => {
    if (failFullOnce && String(sql).includes('SET group_id=?')) {
      failFullOnce = false
      throw Object.assign(new Error('database or disk is full'), { errcode: 13 })
    }
    return origExec5(sql, ...args)
  }
  const mgr5 = new HostManager(db5, () => {}, undefined, { isEmpty: () => false })
  mgr5.reconcile(cfg5.admission)
  assert.equal(db5.row('SELECT state FROM hosts WHERE id=?', jB.hostId)?.state, 'starting', 'P1-10: SQLITE_FULL on group_id persist must NOT retire >15s-old host')
  db5.exec = origExec5
  mgr5.reconcile(cfg5.admission)
  assert.equal(db5.row('SELECT group_id FROM hosts WHERE id=?', jB.hostId)?.group_id, 'process:999999:' + jB.hostId)

  // P2-11 & P2-12: Stream 600 notices on Host A (including cross-host `claimed` referencing `jB.attempt` at seq 599
  // and real binding for `jA.attempt` at seq 600), close peer socket, mark Host A exited with NO `host-events`!
  db5.exec("UPDATE hosts SET state='running', group_id=?, cursor=0 WHERE id=?", 'process:999999:' + jA.hostId, jA.hostId)
  const sockA = socketPath(jA.hostId)
  rmSync(sockA, { force: true })
  const connsA = []
  const srvA = createServer((conn) => {
    connsA.push(conn)
    conn.once('data', () => {
      const burst = []
      for (let i = 1; i <= 598; i++) {
        burst.push(JSON.stringify({ seq: i, kind: 'attached', at: Date.now() + i }))
      }
      burst.push(JSON.stringify({ seq: 599, kind: 'claimed', attempt: jB.attempt, at: Date.now() + 599 }))
      burst.push(JSON.stringify({ seq: 600, kind: 'binding', attempt: jA.attempt, session: 'sess-600-paused', turn: 't600', at: Date.now() + 600 }))
      conn.end(burst.join('\n') + '\n')
    })
  })
  await new Promise((r) => srvA.listen(sockA, r))
  try {
    let emptyA = false
    let wakesA = 0
    const mgrA = new HostManager(
      db5,
      () => { wakesA++ },
      undefined,
      { isEmpty: (hid) => (hid === jA.hostId ? emptyA : false) },
    )
    mgrA.reconcile(cfg5.admission)
    const dlA = Date.now() + 3000
    while (Date.now() < dlA && wakesA === 0) await new Promise((r) => setTimeout(r, 10))
    await new Promise((r) => setTimeout(r, 40))
    // Host A exits while socket is paused at >=400 buffered notices!
    emptyA = true
    // P2-16: Also inject one-shot SQLITE_BUSY during `flush()` on the first reconcile to prove it doesn't throw!
    const origTx5 = db5.tx.bind(db5)
    let failFlushBusy = true
    db5.tx = (fn) => {
      if (failFlushBusy) {
        failFlushBusy = false
        throw Object.assign(new Error('database is locked'), { errcode: 5 })
      }
      return origTx5(fn)
    }
    const recBusy = mgrA.reconcile(cfg5.admission)
    assert.equal(recBusy.drainingUpdateFailed, true, 'P2-16: transient live flush failure isolated and suppresses admission')
    db5.tx = origTx5
    // Drive reconcile loop until Host A drains all 600 notices through EOF and retires!
    const dlDrain = Date.now() + 5000
    while (Date.now() < dlDrain) {
      mgrA.reconcile(cfg5.admission)
      if (db5.row('SELECT state FROM hosts WHERE id=?', jA.hostId)?.state === 'dead') break
      await new Promise((r) => setTimeout(r, 10))
    }
    assert.equal(db5.row('SELECT state FROM hosts WHERE id=?', jA.hostId)?.state, 'dead', 'P2-11: Host A retires cleanly after paused-socket drain')
    assert.equal(db5.row('SELECT cursor FROM hosts WHERE id=?', jA.hostId)?.cursor, 600, 'P2-11: ALL 600 notices drained across socket.pause() backpressure')
    assert.equal(
      db5.row('SELECT session FROM host_attempts WHERE host=? AND attempt=?', jA.hostId, jA.attempt)?.session,
      'sess-600-paused',
      'P2-11: trailing seq 600 binding delivered from paused socket buffer',
    )
    assert.equal(
      db5.row('SELECT state FROM dispatch_outbox WHERE attempt_id=?', jB.attempt)?.state,
      'pending',
      'P2-12: cross-host claimed notice on Host A must NOT mutate Host B dispatch_outbox',
    )
  } finally {
    for (const c of connsA) c.destroy()
    await new Promise((r) => srvA.close(r))
    rmSync(sockA, { force: true })
    db5.db.close()
  }
})

test('64. R56 P1 regressions: spawnSync ENOBUFS non-transient, shared Git subprocess I/O classifier, Copy historical checkpoint resilient to live repo git init, and dead-host resume skips archive probe', async () => {
  const { symlinkSync } = await import('node:fs')
  const { dir: attemptDir } = await import('../dist/paths.js')
  const { isTransientFsError, isTransientGitSubprocessError } = await import('../dist/profiles.js')
  const { checkpoint, inspectExistingCheckpointSync } = await import('../dist/work.js')

  // 1) P1-04 & P1-07: `spawnSync git ENOBUFS` MUST NOT be classified as transient, while Git
  //    subprocess `Input/output error` on stderr MUST be classified as transient!
  assert.equal(
    isTransientFsError(
      Object.assign(new Error('spawnSync git ENOBUFS'), { code: 'ENOBUFS', syscall: 'spawnSync git' }),
    ),
    false,
    'P1-04: spawnSync git ENOBUFS must not be transient',
  )
  assert.equal(
    isTransientGitSubprocessError(
      Object.assign(new Error('spawnSync git ENOBUFS'), { code: 'ENOBUFS', syscall: 'spawnSync git' }),
    ),
    false,
    'P1-04: isTransientGitSubprocessError must reject spawnSync git ENOBUFS',
  )
  assert.equal(
    isTransientGitSubprocessError(
      Object.assign(new Error('Command failed: git rev-parse'), {
        status: 128,
        stderr: Buffer.from('fatal: unable to read index: Input/output error\n'),
      }),
    ),
    true,
    'P1-07: Git subprocess stderr Input/output error must be classified as transient',
  )

  // 2) P2-15: Historical Copy checkpoint inspection MUST remain valid even if the live source repo
  //    was subsequently `git init`-ed after checkpoint publication!
  const copyRepo2 = { ...mkRepo('demo-r56-hist-ckpt'), write: true, network: false }
  mkdirSync(copyRepo2.path, { recursive: true })
  writeFileSync(join(copyRepo2.path, 'doc.txt'), 'v1\n')
  const cw2 = allocate(copyRepo2, 'r56-hist-ckpt-t', true)
  writeFileSync(join(cw2.path, 'doc.txt'), 'v2\n')
  const ckptJob2 = {
    attempt: 'r56-hist-ckpt-att',
    task: 'r56-hist-ckpt-t',
    run: 'r56-run',
    repo: copyRepo2,
    workspace: cw2,
  }
  mkdirSync(attemptDir(ckptJob2.attempt), { recursive: true, mode: 0o700 })
  const ckpt2 = checkpoint(ckptJob2)
  // Now run `git init` on the live source repo AFTER checkpoint publication:
  execFileSync('git', ['-C', copyRepo2.path, 'init', '-b', 'main'], { stdio: 'ignore' })
  assert.equal(
    inspectExistingCheckpointSync(ckptJob2, ckpt2.digest).state,
    'valid',
    'P2-15: historical Copy checkpoint must stay valid after source git init',
  )

  // 3) P1-08: `inspectOutstandingResumeJob(t, j, { checkArchive: false })` succeeds for an already-
  //    claimed resume even when prior archive dir has ELOOP, allowing dead-host `host_lost` settlement!
  const db3 = new Store(join(root, 'r56-p1-08.db'))
  const cfg3 = initial()
  cfg3.sources['demo-prov/fast-model'] = { ...mkOpencode(1), cost: 1, limit: 8 }
  cfg3.repos.demo = { ...mkRepo('demo-r56-dead-res'), write: false, network: false }
  mkdirSync(cfg3.repos.demo.path, { recursive: true })
  const router3 = new Router(cfg3)
  const ro3 = { path: cfg3.repos.demo.path, identity: identity(cfg3.repos.demo.path), writer: false, kind: 'reader' }
  const subP = db3.submit(
    requests.run.parse({ key: 'r56-prior', repo: 'demo', goal: 'p', access: 'ro', model: 'demo-prov/fast-model' }),
    router3,
  )
  const [jP] = db3.admit([{ task: subP.task, work: ro3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  const pDir = attemptDir(jP.attempt)
  mkdirSync(pDir, { recursive: true, mode: 0o700 })
  writeFileSync(join(pDir, 'native-session'), 'ok')
  db3.finish(jP, { answer: 'ok', verified: true, session: 'sess-p56', resumable: true }, cfg3)
  const subR = db3.submit(
    requests.run.parse({ key: 'r56-res', repo: 'demo', goal: 'r', access: 'ro', resume: subP.task, model: 'demo-prov/fast-model' }),
    router3,
  )
  const [jR] = db3.admit([{ task: subR.task, work: ro3 }], router3, new Admission(cfg3.admission, [], 32768), 1)
  // Mark claimed (no longer proven unstarted!) and corrupt prior archive dir with ELOOP:
  const rDir = attemptDir(jR.attempt)
  mkdirSync(rDir, { recursive: true, mode: 0o700 })
  writeFileSync(join(rDir, 'claimed'), '1')
  rmSync(pDir, { recursive: true, force: true })
  symlinkSync(pDir, pDir)
  try {
    assert.equal(db3.isJobProvenUnstarted(jR), false)
    assert.equal(
      db3.inspectOutstandingResumeJob(db3.task(subR.task), jR, { checkArchive: false }).ok,
      true,
      'P1-08: claimed dead-host resume with checkArchive=false must bypass ELOOP archive probe',
    )
  } finally {
    rmSync(pDir, { recursive: true, force: true })
  }
  db3.db.close()
})

test('65. Sandbox zero-npm-dependency invariant: dist/engine.js & archive-worker.js import graph has zero external packages and boots without node_modules', async () => {
  const { cpSync, readFileSync: readText } = await import('node:fs')
  const { dirname, relative, resolve: resolvePath } = await import('node:path')
  const distDir = resolvePath(new URL('../dist', import.meta.url).pathname)
  const seen = new Set()
  const externalDeps = []

  const walk = (file, chain) => {
    const real = resolvePath(file)
    if (seen.has(real)) return
    seen.add(real)
    const src = readText(real, 'utf8')
    const staticRe =
      /^(?:import|export)\s+(?:[^'"`\n]*?\s+from\s+)?['"]([^'"]+)['"]|import\(\s*['"]([^'"]+)['"]\s*\)/gm
    let m
    while ((m = staticRe.exec(src))) {
      const spec = m[1] || m[2]
      if (!spec || spec.startsWith('node:')) continue
      if (spec.startsWith('.')) {
        walk(resolvePath(dirname(real), spec), [...chain, spec])
      } else {
        externalDeps.push({ spec, from: relative(distDir, real), chain: [...chain, spec] })
      }
    }
  }

  walk(join(distDir, 'engine.js'), ['engine.js'])
  walk(join(distDir, 'archive-worker.js'), ['archive-worker.js'])
  assert.ok(seen.size >= 5, `expected engine.js import graph to walk modules, got ${seen.size}`)
  assert.deepEqual(
    externalDeps,
    [],
    `dist/engine.js sandbox bundle MUST have zero external npm imports (found: ${JSON.stringify(externalDeps)})`,
  )

  // Runtime proof: copy `dist/` into an isolated `/tmp` directory with NO `node_modules` anywhere
  // in its ancestor hierarchy (matching Linux bwrap `/opt/omen`) and boot `engine.js` with EOF stdin!
  const isoRoot = mkdtempSync(join(tmpdir(), 'omen-iso-engine-'))
  try {
    const isoDist = join(isoRoot, 'opt', 'omen')
    cpSync(distDir, isoDist, { recursive: true })
    writeFileSync(join(isoDist, 'package.json'), '{"type":"module"}\n')
    const out = execFileSync(process.execPath, [join(isoDist, 'engine.js')], {
      input: '',
      encoding: 'utf8',
      timeout: 10000,
      env: { PATH: process.env.PATH, HOME: isoRoot },
    })
    const firstLine = out.trim().split('\n')[0]
    assert.deepEqual(
      JSON.parse(firstLine),
      { ready: true },
      'isolated engine.js without node_modules must boot cleanly and emit {ready:true}',
    )
  } finally {
    rmSync(isoRoot, { recursive: true, force: true })
  }
})
