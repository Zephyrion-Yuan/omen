import type { Config, Limits, Endpoint, RepoFacts, WorkspaceLease } from './types.js'
import {
  committedMiB,
  estimate,
  isAdaptiveMemory,
  memoryAvailable,
  type Charge,
  type PressureLevel,
} from './resources.js'
import type { Task } from './storage/store.js'

// Auto leaves writer concurrency to the shared slots, memory and launch gates.
function configuredWriterCap(limits: Limits) {
  return limits.maxWriters === 'auto' ? Infinity : limits.maxWriters
}

// The scheduling probe and the durable lease reservation must agree even on reload.
export function writerSlotLimit({ capacity, admission }: Config) {
  return Math.min(
    configuredWriterCap(admission),
    Math.max(0, capacity - admission.readerReserveSlots),
  )
}

export type MemoryHeadroom = {
  adaptive: boolean
  policyCap: number
  committedTotal: number
  committedReaders: number
  committedWriters: number
  committedVerify: number
  writerHardExposure: number
  writerHardOutstanding: number
  nonWriterOutstanding: number
  verifyOutstanding: number
  workerOutstanding: number
  outstanding: number
  physicalFree: number
  policyFree: number
  cgroupFree: number
  workerOnlyCgroupFree: number
  daemonPrivateFree: number
  sharedRemaining: number
  workerOnlyRemaining: number
  remaining: number
  writerHardRemaining: number
  effectiveRemaining: number
}

// Single authoritative memory headroom calculation shared by Admission, scheduler verification
// reservation, and integration verification fallback.
// - Never credits unproven inter-sample child residency against MemAvailable or ancestor cgroup
//   headroom (immune to file-cache reclamation, anonymous shrinkage, and inverted-V dip races!).
// - Enforces BOTH live sampled headroom (`cgroupAvail`, `available - hostReserveMiB`) AND static
//   cgroup `memory.max` limits (`sharedLimitMiB`, `workerOnlyLimitMiB`, `daemonPrivateLimitMiB`).
// - `daemonPrivateCgroupAvail`: daemon-only cgroup headroom (subtracts ONLY verify charges).
// - `workerOnlyCgroupAvail`: worker-only slice headroom (subtracts ONLY worker charges, kept
//   separate from verifier reserves when daemon runs outside app.slice).
export function effectiveMemoryHeadroom(
  limits: Limits,
  active: Charge[],
  available = memoryAvailable(),
  cgroupAvail = Infinity,
  daemonPrivateCgroupAvail = Infinity,
  workerOnlyCgroupAvail = Infinity,
  cgroupLimits: {
    sharedLimitMiB?: number
    daemonPrivateLimitMiB?: number
    workerOnlyLimitMiB?: number
  } = {},
): MemoryHeadroom {
  const adaptive = isAdaptiveMemory(limits)
  let committedTotal = 0
  let committedReaders = 0
  let committedWriters = 0
  let committedVerify = 0
  let writerHardExposure = 0
  let writerHardPhysOutstanding = 0
  let writerHardCgOutstanding = 0
  let nonWriterPhysOutstanding = 0
  let nonWriterCgOutstanding = 0
  let readerCgOutstanding = 0
  let verifyCgOutstanding = 0
  let physOutstanding = 0
  let cgOutstanding = 0

  for (const c of active) {
    const comm = committedMiB(c, adaptive)
    const rawMeas = Math.max(0, c.measured, c.recentPeak ?? 0)
    // Credit ZERO unproven inter-sample child residency against non-atomic kernel snapshots
    // (MemAvailable / ancestor cgroup memory.current): eliminates file-cache reclaim, anonymous
    // shrinkage, and arbitrary T0->T1->T2 dip-and-regrowth over-admission races unconditionally!
    const physOut = comm
    const cgOut = comm
    committedTotal += comm
    physOutstanding += physOut
    cgOutstanding += cgOut
    if (c.kind === 'verify') {
      committedVerify += comm
      nonWriterPhysOutstanding += physOut
      nonWriterCgOutstanding += cgOut
      verifyCgOutstanding += cgOut
    } else if (c.writer) {
      committedWriters += comm
      const hard = Math.max(c.hardLimit ?? c.reserved, c.reserved, rawMeas)
      writerHardExposure += hard
      writerHardPhysOutstanding += hard
      writerHardCgOutstanding += hard
    } else {
      committedReaders += comm
      nonWriterPhysOutstanding += physOut
      nonWriterCgOutstanding += cgOut
      readerCgOutstanding += cgOut
    }
  }
  const workerOutstanding = Math.max(0, cgOutstanding - verifyCgOutstanding)

  const policyCap =
    limits.workerBudgetMiB === 'auto'
      ? (limits.workerMaxMiB ?? Infinity)
      : limits.workerMaxMiB !== undefined
        ? Math.min(limits.workerBudgetMiB, limits.workerMaxMiB)
        : limits.workerBudgetMiB

  const sharedLimit = cgroupLimits.sharedLimitMiB ?? Infinity
  const workerOnlyLimit = cgroupLimits.workerOnlyLimitMiB ?? Infinity
  const daemonPrivateLimit = cgroupLimits.daemonPrivateLimitMiB ?? Infinity

  const policyFree = Number.isFinite(policyCap) ? policyCap - committedTotal : Infinity
  const physicalFree = available - limits.hostReserveMiB - physOutstanding
  const cgroupFree = Math.min(
    Number.isFinite(cgroupAvail) ? cgroupAvail - cgOutstanding : Infinity,
    Number.isFinite(sharedLimit) ? sharedLimit - committedTotal : Infinity,
  )
  const workerOnlyCgroupFree = Math.min(
    Number.isFinite(workerOnlyCgroupAvail) ? workerOnlyCgroupAvail - workerOutstanding : Infinity,
    Number.isFinite(workerOnlyLimit)
      ? workerOnlyLimit - (committedReaders + committedWriters)
      : Infinity,
  )
  const daemonPrivateFree = Math.min(
    Number.isFinite(daemonPrivateCgroupAvail)
      ? daemonPrivateCgroupAvail - verifyCgOutstanding
      : Infinity,
    Number.isFinite(daemonPrivateLimit) ? daemonPrivateLimit - committedVerify : Infinity,
  )
  const remaining = Math.min(
    policyFree,
    physicalFree,
    cgroupFree,
    workerOnlyCgroupFree,
    daemonPrivateFree,
  )

  // Separate aggregate writer hard-limit exposure bound (prevents OOM when multiple settled
  // writers simultaneously burst toward their hard cgroup ceiling). Enforces BOTH live sampled
  // headroom (sandwiched non-reclaimable credits) AND race-free static cgroup memory.max ceilings!
  const overcommit = Math.max(1, limits.writerOvercommitRatio ?? 1)
  const nonWriterCommitted = committedReaders + committedVerify
  const writerPolicyFree = Number.isFinite(policyCap)
    ? Math.floor(policyCap * overcommit) - writerHardExposure - nonWriterCommitted
    : Infinity
  const writerPhysicalFree =
    Math.floor((available - limits.hostReserveMiB) * overcommit) -
    writerHardPhysOutstanding -
    nonWriterPhysOutstanding
  const writerCgroupFree = Math.min(
    Number.isFinite(cgroupAvail)
      ? Math.floor(cgroupAvail * overcommit) - writerHardCgOutstanding - nonWriterCgOutstanding
      : Infinity,
    Number.isFinite(sharedLimit)
      ? Math.floor(sharedLimit * overcommit) - writerHardExposure - nonWriterCommitted
      : Infinity,
  )
  const writerWorkerOnlyCgroupFree = Math.min(
    Number.isFinite(workerOnlyCgroupAvail)
      ? Math.floor(workerOnlyCgroupAvail * overcommit) - writerHardCgOutstanding - readerCgOutstanding
      : Infinity,
    Number.isFinite(workerOnlyLimit)
      ? Math.floor(workerOnlyLimit * overcommit) - writerHardExposure - committedReaders
      : Infinity,
  )
  const sharedRemaining = Math.min(
    policyFree,
    physicalFree,
    cgroupFree,
    daemonPrivateFree,
    writerPolicyFree,
    writerPhysicalFree,
    writerCgroupFree,
  )
  const workerOnlyRemaining = Math.min(workerOnlyCgroupFree, writerWorkerOnlyCgroupFree)
  const writerHardRemaining = Math.min(
    writerPolicyFree,
    writerPhysicalFree,
    writerCgroupFree,
    writerWorkerOnlyCgroupFree,
  )
  const effectiveRemaining = Math.min(sharedRemaining, workerOnlyRemaining)

  return {
    adaptive,
    policyCap,
    committedTotal,
    committedReaders,
    committedWriters,
    committedVerify,
    writerHardExposure,
    writerHardOutstanding: Math.max(writerHardPhysOutstanding, writerHardCgOutstanding),
    nonWriterOutstanding: Math.max(nonWriterPhysOutstanding, nonWriterCgOutstanding),
    verifyOutstanding: verifyCgOutstanding,
    workerOutstanding,
    outstanding: Math.max(physOutstanding, cgOutstanding),
    physicalFree,
    policyFree,
    cgroupFree,
    workerOnlyCgroupFree,
    daemonPrivateFree,
    sharedRemaining,
    workerOnlyRemaining,
    remaining,
    writerHardRemaining,
    effectiveRemaining,
  }
}

// One ledger per scheduler tick. Durable outbox reservations are reloaded after
// restart. Account for committed but not yet resident memory exactly once.
export class Admission {
  private sharedRemaining: number
  private workerOnlyRemaining: number
  private committedReaders: number
  private committedVerify: number
  private readonly hostCharges = new Map<string, Charge>()
  readonly adaptive: boolean
  readonly pressure: PressureLevel
  readonly rawPressure: PressureLevel
  readonly hasReclaimableWorkers: boolean
  private _agedWriterNeedMiB: number
  readonly backfillHoldMiB: number
  readonly backfillHoldClass?: AccessClass
  readonly maxAchievableWriterBudget: number
  readonly maxAchievableReaderBudget: number
  memoryBlocked = false
  private startingTotal = 0
  private startingWriters = 0
  private writers = 0

  get agedWriterNeedMiB(): number {
    return this._agedWriterNeedMiB
  }

  constructor(
    readonly limits: Limits,
    active: Charge[],
    available = memoryAvailable(),
    opts: {
      pressure?: PressureLevel
      rawPressure?: PressureLevel
      cgroupAvail?: number
      cgroupLimitMiB?: number
      workerOnlyCgroupAvail?: number
      workerOnlyCgroupLimitMiB?: number
      agedWriterNeedMiB?: number
      backfillHoldMiB?: number
      backfillHoldClass?: AccessClass
    } = {},
  ) {
    const h = effectiveMemoryHeadroom(
      limits,
      active,
      available,
      opts.cgroupAvail ?? Infinity,
      Infinity,
      opts.workerOnlyCgroupAvail ?? Infinity,
      {
        sharedLimitMiB: opts.cgroupLimitMiB,
        workerOnlyLimitMiB: opts.workerOnlyCgroupLimitMiB,
      },
    )
    this.adaptive = h.adaptive
    this.sharedRemaining = h.sharedRemaining
    this.workerOnlyRemaining = h.workerOnlyRemaining
    this.committedReaders = h.committedReaders
    this.committedVerify = h.committedVerify
    this.pressure = opts.pressure ?? 'green'
    this.rawPressure = opts.rawPressure ?? this.pressure
    this.hasReclaimableWorkers = active.some((c) => c.kind !== 'verify')
    this._agedWriterNeedMiB = Math.max(0, opts.agedWriterNeedMiB ?? 0)
    this.backfillHoldMiB =
      this._agedWriterNeedMiB > 0 ? 0 : Math.max(0, opts.backfillHoldMiB ?? 0)
    this.backfillHoldClass = this.backfillHoldMiB > 0 ? opts.backfillHoldClass : undefined
    const overcommit = Math.max(1, limits.writerOvercommitRatio ?? 1)
    // Bound maxAchievableWriterBudget by BOTH the unscaled soft policy ceiling (which always caps
    // effectiveRemaining) and reclaimable physical/cgroup worker occupancy.
    const reclaimablePhysical = active.reduce((s, c) => {
      if (c.kind === 'verify') return s
      if (c.measurementValid === true) {
        return s + Math.max(0, c.physicalMeasured ?? c.cgroupMeasured ?? c.measured)
      }
      if (!c.starting) return s + Math.max(0, c.reserved)
      return s
    }, 0)
    const reclaimableCgroup = active.reduce((s, c) => {
      if (c.kind === 'verify') return s
      if (c.measurementValid === true) {
        const cg = Math.max(0, c.cgroupMeasured ?? c.measured)
        const phys = Math.max(0, c.physicalMeasured ?? cg)
        return s + Math.min(cg, phys)
      }
      if (!c.starting) return s + Math.max(0, c.reserved)
      return s
    }, 0)
    const cgAvail = opts.cgroupAvail ?? Infinity
    const cgLimit = opts.cgroupLimitMiB ?? Infinity
    const workerOnlyCgAvail = opts.workerOnlyCgroupAvail ?? Infinity
    const workerOnlyCgLimit = opts.workerOnlyCgroupLimitMiB ?? Infinity
    const sharedCap = Math.min(
      h.policyCap,
      cgLimit,
      Math.max(0, available - limits.hostReserveMiB) + reclaimablePhysical,
      Number.isFinite(cgAvail) ? Math.max(0, cgAvail) + reclaimableCgroup : Infinity,
      Number.isFinite(h.policyCap) ? Math.floor(h.policyCap * overcommit) : Infinity,
    )
    const workerOnlyCap = Math.min(
      workerOnlyCgLimit,
      Number.isFinite(workerOnlyCgAvail)
        ? Math.max(0, workerOnlyCgAvail) + reclaimableCgroup
        : Infinity,
    )
    this.maxAchievableWriterBudget = Math.max(
      0,
      Math.min(
        sharedCap - (limits.readerReserveMiB ?? 0) - (limits.verifyReserveMiB ?? 0),
        workerOnlyCap - (limits.readerReserveMiB ?? 0),
      ),
    )
    this.maxAchievableReaderBudget = Math.max(
      0,
      Math.min(sharedCap - (limits.verifyReserveMiB ?? 0), workerOnlyCap),
    )
    for (const c of active) {
      if (c.starting) {
        this.startingTotal++
        if (c.writer) this.startingWriters++
      }
      if (c.writer) this.writers++
      if (c.id) this.hostCharges.set(c.id, c)
    }
  }

  // Reject attaching an additional multiplexed lane (`extraMiB > 0`) to a host approaching its
  // cgroup hard ceiling. Zero-increment reuse of a warm idle host never adds concurrent load.
  canAttachToHost(hostId: string, extraMiB: number): boolean {
    if (extraMiB <= 0) return true
    const c = this.hostCharges.get(hostId)
    if (!c) return true
    // Honor ANY known measured/peak consumption even if one half of a sandwich read failed
    // (`measurementValid === false`), matching `committedMiB()`.
    const base = Math.max(0, c.measured, c.lastKnownMeasured ?? 0, c.recentPeak ?? 0)
    const hasMeasurement = c.measurementValid === true || base > 0
    if (!hasMeasurement) return true
    const hardLimit = Math.max(c.reserved, c.hardLimit ?? c.reserved)
    if (hardLimit <= 0) return true
    const projected = base + (c.pendingLaneMiB ?? 0) + extraMiB
    return projected < hardLimit * 0.9
  }

  get protectedReaderDeficit(): number {
    return Math.max(0, (this.limits.readerReserveMiB ?? 0) - this.committedReaders)
  }

  private protectedVerifyDeficit(): number {
    return Math.max(0, (this.limits.verifyReserveMiB ?? 0) - this.committedVerify)
  }

  totalColdStartCap(): number {
    const base = this.limits.maxColdStarts
    return this.pressure === 'amber' ? Math.max(1, Math.floor(base / 2)) : base
  }

  writerColdStartCap(): number {
    const total = this.totalColdStartCap()
    const reserved = Math.max(0, this.limits.readerReserveColdStarts ?? 0)
    if (reserved === 0) return total
    return Math.max(0, total - Math.min(total, reserved))
  }

  // Projected writer cold-start capacity once recoverable amber pressure returns to green.
  greenWriterColdStartCap(): number {
    const total = this.limits.maxColdStarts
    const reserved = Math.max(0, this.limits.readerReserveColdStarts ?? 0)
    if (reserved === 0) return total
    return Math.max(0, total - Math.min(total, reserved))
  }

  canRun(e: Endpoint, writer: boolean, increment?: number, reusingIdleHost = false): boolean {
    if (this.pressure === 'red') {
      this.memoryBlocked = true
      return false
    }
    if (this.pressure === 'amber' && writer) {
      this.memoryBlocked = true
      return false
    }
    if (increment === undefined) {
      if (this.startingTotal >= this.totalColdStartCap()) return false
      if (writer && this.startingWriters >= this.writerColdStartCap()) return false
    }
    if (writer && this.writerCapacityFull) return false

    const need = increment ?? estimate(this.limits, e, writer)
    const verifyReserve = this.protectedVerifyDeficit()
    // Keep worker-only slice capacity separate from daemon verifier reserves: verifiers running
    // outside app.slice never consume app.slice capacity, while shared/physical/policy bounds do.
    const availableForReader = Math.min(
      this.sharedRemaining - verifyReserve,
      this.workerOnlyRemaining,
    )
    if (writer) {
      const readerReserve = this.protectedReaderDeficit
      const effectiveAvail = availableForReader - readerReserve
      if (need > effectiveAvail) {
        this.memoryBlocked = true
        return false
      }
      if (this.backfillHoldMiB > 0) {
        if (effectiveAvail < this.backfillHoldMiB || effectiveAvail - need < this.backfillHoldMiB) {
          this.memoryBlocked = true
          return false
        }
      }
      return true
    }

    if (need > availableForReader) {
      this.memoryBlocked = true
      return false
    }
    if (this.backfillHoldMiB > 0) {
      const reserveFloor = this.limits.readerReserveMiB ?? 0
      const backfillWriterFits =
        availableForReader - this.protectedReaderDeficit >= this.backfillHoldMiB
      const exemptProtectedReader =
        this.backfillHoldClass === 'rw' &&
        backfillWriterFits &&
        !reusingIdleHost &&
        this.committedReaders + need <= reserveFloor
      if (
        !exemptProtectedReader &&
        (availableForReader < this.backfillHoldMiB ||
          availableForReader - need < this.backfillHoldMiB ||
          (this.backfillHoldClass === 'rw' &&
            !this.writerCapacityFull &&
            !backfillWriterFits &&
            reusingIdleHost))
      ) {
        this.memoryBlocked = true
        return false
      }
    }
    if (this.agedWriterNeedMiB > 0 && !this.writerCapacityFull) {
      const reserveFloor = this.limits.readerReserveMiB ?? 0
      // Require green pressure AND sufficient memory above readerReserveMiB before letting readers
      // proceed: during recoverable amber pressure, blocking replacement readers prevents them from
      // continually dipping availability and resetting the 5s amber->green recovery window!
      const writerCanFitNow =
        this.pressure === 'green' &&
        availableForReader - this.protectedReaderDeficit >= this.agedWriterNeedMiB
      // While the aged writer still cannot fit (waiting for live/idle reader hosts to drain or
      // recoverable amber pressure to clear), block BOTH idle-host reuse AND cold-start
      // replacement readers so physical residency & slots actually disappear and the writer admits!
      if (!writerCanFitNow) {
        this.memoryBlocked = true
        return false
      }
      if (need > 0 && this.committedReaders + need > reserveFloor) {
        if (availableForReader - need < this.agedWriterNeedMiB) {
          this.memoryBlocked = true
          return false
        }
      }
    }
    return true
  }

  reserve(e: Endpoint, writer: boolean, increment?: number, hostId?: string) {
    const delta = increment ?? estimate(this.limits, e, writer)
    if (increment === undefined) {
      this.startingTotal++
      if (writer) this.startingWriters++
    }
    if (writer) {
      this.writers++
      // Once the protected aged writer itself is reserved, its memory is ALREADY subtracted from
      // `sharedRemaining`/`workerOnlyRemaining` — clear the hold so subsequent readers in the
      // same batch are NOT double-charged another `agedWriterNeedMiB`!
      if (this._agedWriterNeedMiB > 0) this._agedWriterNeedMiB = 0
    } else {
      this.committedReaders += delta
    }
    this.sharedRemaining -= delta
    this.workerOnlyRemaining -= delta
    if (hostId && delta > 0) {
      const existing = this.hostCharges.get(hostId)
      if (existing) {
        this.hostCharges.set(hostId, {
          ...existing,
          pendingLaneMiB: (existing.pendingLaneMiB ?? 0) + delta,
        })
      }
    }
  }

  get starved() {
    return (
      this.memoryBlocked ||
      this.pressure !== 'green' ||
      Math.min(this.sharedRemaining, this.workerOnlyRemaining) < 256 ||
      this.agedWriterNeedMiB > 0 ||
      this.backfillHoldMiB > 0
    )
  }

  get writerCapacityFull() {
    return this.writers >= configuredWriterCap(this.limits)
  }

  get writersFull() {
    return this.pressure !== 'green' || this.writerCapacityFull
  }
}

// Production writer-priority discovery gate shared between `scheduler.ts` and tests:
// - Uses projected green cold-start capacity (`greenWriterColdStartCap()`) so amber's halved cold
//   cap (e.g. maxColdStarts=2, readerReserveColdStarts=1 -> amber cap 0) cannot disable drain
//   protection for an achievable aged writer!
// - Distinguishes recoverable amber (`rawPressure === 'green'` during the recovery hold, OR
//   `hasReclaimableWorkers` where draining/pausing readers can restore headroom) from sustained
//   external amber with zero reclaimable workers (`rawPressure !== 'green' && !hasReclaimableWorkers`),
//   preventing indefinite idle deadlock when external PSI keeps amber active!
export function canDiscoverWriterPriority(
  gate: Admission,
  writerSlotsOpen: boolean,
): { discover: boolean; allowBackfill: boolean } {
  if (
    gate.pressure === 'red' ||
    gate.writerCapacityFull ||
    !writerSlotsOpen ||
    gate.greenWriterColdStartCap() <= 0
  ) {
    return { discover: false, allowBackfill: false }
  }
  if (gate.pressure === 'amber') {
    const recoverableByDrain = gate.rawPressure === 'green' || gate.hasReclaimableWorkers
    return { discover: recoverableByDrain, allowBackfill: false }
  }
  return { discover: gate.writerColdStartCap() > 0, allowBackfill: true }
}

export type AccessClass = 'ro' | 'rw'

export type FairPendingItem = {
  task: Task
  access: AccessClass
  callerKey: string
  runKey: string
  waitingSince: number
}

export type FairState = {
  version: number
  roVersion: number
  rwVersion: number
  nextClass: AccessClass
  // Per-contention-key (`ep:<source>`, `acc:<account>`, `mem`, `slot`) symmetric aging/priority
  // alternation between contested `rw` and `ro` candidates; updated ONLY on the specific
  // contested resource / admitted endpoint so activity on endpoint E2 can NEVER flip E1's turn!
  nextAgedClassByKey: Map<string, AccessClass>
  agedWriterStreak: number
  // True FIFO rotation sets of currently active callers & per-class runs (O(1) rotateToBack via
  // Set delete+add, preserving insertion order):
  // - Separate per-class runOrder maps (`ro` / `rw`) ensure writer regroups NEVER iterate
  //   reader caller entries (and vice versa).
  callerOrder: Map<AccessClass, Set<string>>
  runOrderByClass: Record<AccessClass, Map<string, Set<string>>>
}

export function createFairState(): FairState {
  return {
    version: 0,
    roVersion: 0,
    rwVersion: 0,
    nextClass: 'ro',
    nextAgedClassByKey: new Map(),
    agedWriterStreak: 0,
    callerOrder: new Map(),
    runOrderByClass: { ro: new Map(), rw: new Map() },
  }
}

export function setNextAgedClass(state: FairState, key: string, next: AccessClass) {
  if (state.nextAgedClassByKey.has(key)) state.nextAgedClassByKey.delete(key)
  state.nextAgedClassByKey.set(key, next)
  if (state.nextAgedClassByKey.size > 256) {
    const oldest = state.nextAgedClassByKey.keys().next().value
    if (oldest !== undefined) state.nextAgedClassByKey.delete(oldest)
  }
}

function rotateToBack(set: Set<string>, key: string) {
  set.delete(key)
  set.add(key)
}

export function recordAdmitted(
  state: FairState,
  item: Pick<FairPendingItem, 'access' | 'callerKey' | 'runKey'>,
  opts: { deferAgedReset?: boolean } = {},
) {
  let cSet = state.callerOrder.get(item.access)
  if (!cSet) {
    cSet = new Set()
    state.callerOrder.set(item.access, cSet)
  }
  rotateToBack(cSet, item.callerKey)

  const classRunOrder = state.runOrderByClass[item.access]
  let rSet = classRunOrder.get(item.callerKey)
  if (!rSet) {
    rSet = new Set()
    classRunOrder.set(item.callerKey, rSet)
  }
  rotateToBack(rSet, item.runKey)

  state.nextClass = item.access === 'ro' ? 'rw' : 'ro'
  if (item.access === 'rw') {
    state.agedWriterStreak++
  } else if (!opts.deferAgedReset) {
    state.agedWriterStreak = 0
  }
  state.version++
  if (item.access === 'ro') state.roVersion++
  else state.rwVersion++
}

// Reconcile a persistent FIFO rotation set against currently active keys (preserving relative
// rotation order of surviving participants, dropping gone entries, and appending new arrivals
// to the back in chronological arrival order).
function reconcileRotation(
  orderMap: Map<string, Set<string>>,
  mapKey: string,
  activeKeys: string[],
): string[] {
  if (!activeKeys.length) {
    orderMap.delete(mapKey)
    return []
  }
  const activeSet = new Set(activeKeys)
  const prev = orderMap.get(mapKey)
  const next = new Set<string>()
  if (prev) {
    for (const k of prev) {
      if (activeSet.has(k)) next.add(k)
    }
  }
  for (const k of activeKeys) {
    next.add(k)
  }
  orderMap.set(mapKey, next)
  return [...next]
}

export type FairRunGroup = {
  runKey: string
  items: FairPendingItem[]
  head?: number
}

function runStart(r: FairRunGroup): number {
  return r.head ?? 0
}

function runLen(r: FairRunGroup): number {
  return Math.max(0, r.items.length - (r.head ?? 0))
}

function runFirst(r: FairRunGroup): FairPendingItem | undefined {
  return r.items[r.head ?? 0]
}

export type FairCallerGroup = {
  callerKey: string
  runs: FairRunGroup[]
}

// Group pending items for ONE access class ('ro' or 'rw') by FIFO-rotated caller -> FIFO-rotated
// run -> FIFO tasks, pruning inactive run-rotation entries ONLY within that class so independent
// per-class refreshes never disturb the sibling class's rotation state.
export function groupSingleClass(
  cls: AccessClass,
  items: FairPendingItem[],
  fair: FairState,
): FairCallerGroup[] {
  const callerMap = new Map<string, Map<string, FairPendingItem[]>>()
  for (const item of items) {
    if (item.access !== cls) continue
    let runs = callerMap.get(item.callerKey)
    if (!runs) {
      runs = new Map()
      callerMap.set(item.callerKey, runs)
    }
    let q = runs.get(item.runKey)
    if (!q) {
      q = []
      runs.set(item.runKey, q)
    }
    q.push(item)
  }
  const orderedCallers = reconcileRotation(
    fair.callerOrder as unknown as Map<string, Set<string>>,
    cls,
    [...callerMap.keys()],
  )
  const classRunOrder = fair.runOrderByClass[cls]
  const activeCallers = new Set<string>()
  const groups = orderedCallers.map((callerKey) => {
    const runMap = callerMap.get(callerKey)!
    activeCallers.add(callerKey)
    const orderedRuns = reconcileRotation(classRunOrder, callerKey, [...runMap.keys()])
    return {
      callerKey,
      runs: orderedRuns.map((runKey) => ({ runKey, items: runMap.get(runKey)! })),
    }
  })
  // Prune inactive caller entries strictly within this class's own map (ZERO sibling traversal!).
  for (const k of classRunOrder.keys()) {
    if (!activeCallers.has(k)) classRunOrder.delete(k)
  }
  return groups
}

// Group pending items hierarchically by class -> FIFO-rotated caller -> FIFO-rotated run -> FIFO tasks.
export function groupPendingByClass(
  items: FairPendingItem[],
  fair: FairState,
): { ro: FairCallerGroup[]; rw: FairCallerGroup[] } {
  return {
    ro: groupSingleClass('ro', items, fair),
    rw: groupSingleClass('rw', items, fair),
  }
}

function flattenCallerGroups(groups: FairCallerGroup[]): FairPendingItem[] {
  if (!groups.length) return []
  type RunCursor = { items: FairPendingItem[]; head: number }
  type CallerCursor = { runs: RunCursor[]; rHead: number }
  let activeCallers: CallerCursor[] = groups.map((g) => ({
    runs: g.runs
      .filter((r) => runLen(r) > 0)
      .map((r) => ({ items: r.items, head: runStart(r) })),
    rHead: 0,
  })).filter((c) => c.runs.length > 0)
  const out: FairPendingItem[] = []
  while (activeCallers.length) {
    const nextActive: CallerCursor[] = []
    for (const cc of activeCallers) {
      const r = cc.runs[cc.rHead++]
      out.push(r.items[r.head++])
      if (r.head < r.items.length) cc.runs.push(r)
      if (cc.rHead < cc.runs.length) {
        if (cc.rHead > 64 && cc.rHead * 2 >= cc.runs.length) {
          cc.runs = cc.runs.slice(cc.rHead)
          cc.rHead = 0
        }
        nextActive.push(cc)
      }
    }
    activeCallers = nextActive
  }
  return out
}

// Build per-class O(N) FIFO-rotated fair queues (caller round-robin -> run round-robin -> FIFO).
export function orderPendingByClass(
  items: FairPendingItem[],
  fair: FairState,
): { ro: FairPendingItem[]; rw: FairPendingItem[] } {
  const { ro, rw } = groupPendingByClass(items, fair)
  return { ro: flattenCallerGroups(ro), rw: flattenCallerGroups(rw) }
}

export function orderPendingFair(
  items: FairPendingItem[],
  fair: FairState,
  opts: { preferReadersFirst?: boolean; now?: number; writerStarveMs?: number } = {},
): FairPendingItem[] {
  const { ro, rw } = orderPendingByClass(items, fair)
  if (!ro.length) return rw
  if (!rw.length) return ro

  const now = opts.now ?? Date.now()
  const writerStarveMs = opts.writerStarveMs ?? 30000
  let oldestWriterTs = Infinity
  for (const x of rw) if (x.waitingSince < oldestWriterTs) oldestWriterTs = x.waitingSince
  // Bound consecutive aging overrides to at most 1 so aged writers can never starve readers.
  const writerStarving = now - oldestWriterTs >= writerStarveMs && fair.agedWriterStreak === 0

  const out: FairPendingItem[] = []
  let iRo = 0
  let iRw = 0

  let turn: AccessClass =
    opts.preferReadersFirst && !writerStarving
      ? 'ro'
      : writerStarving && !opts.preferReadersFirst
        ? 'rw'
        : fair.nextClass

  while (iRo < ro.length || iRw < rw.length) {
    if (turn === 'ro') {
      if (iRo < ro.length) out.push(ro[iRo++])
      turn = 'rw'
    } else {
      if (iRw < rw.length) out.push(rw[iRw++])
      turn = 'ro'
    }
  }
  return out
}

export type RunScanProgress = {
  offset: number
  done: boolean
  headId?: string
  lastLen: number
  inRunQueue: boolean
  inFrontRun: boolean
}

export type CallerScanProgress = {
  frontRunQueue: number[]
  frontRunHead: number
  runQueue: number[]
  runHead: number
  skipRuns?: Map<number, number>
  staleRunCount: number
  lastRunKeys: string[]
  runIdxByKey: Map<string, number>
  doneRunList: number[]
  prioritizedRuns?: string[]
  done: boolean
  doneRuns: number
  inActive: boolean
  inFront: boolean
  runs: Map<string, RunScanProgress>
}

export type BackfillPriority = {
  cls: AccessClass
  callerKey: string
  runKey: string
  taskId: string
  itemIndex: number
}

export type SingleClassScan = {
  frontQueue: number[]
  frontHead: number
  activeQueue: number[]
  activeHead: number
  skipActive?: Map<number, number>
  staleActiveCount: number
  lastCallerKeys: string[]
  callerIdxByKey: Map<string, number>
  doneCallerList: number[]
  backfilledCallers?: string[]
  prioritizedCallers?: string[]
  demotedCallers?: Set<string>
  done: boolean
  doneCallers: number
  reconciledKey?: string
  callers: Map<string, CallerScanProgress>
}

export type ClassScanState = {
  ro: SingleClassScan
  rw: SingleClassScan
  sweepMemoryBlocked: boolean
  backfillQueue: BackfillPriority[]
  backfillProbeCursor: number
}

export type PulledCandidate = {
  item: FairPendingItem
  callerKey: string
  runKey: string
  itemIndex: number
}

const MAX_BACKFILL_QUEUE = 64

function createSingleClassScan(): SingleClassScan {
  return {
    frontQueue: [],
    frontHead: 0,
    activeQueue: [],
    activeHead: 0,
    staleActiveCount: 0,
    lastCallerKeys: [],
    callerIdxByKey: new Map(),
    doneCallerList: [],
    done: false,
    doneCallers: 0,
    callers: new Map(),
  }
}

export function createClassScanState(): ClassScanState {
  return {
    ro: createSingleClassScan(),
    rw: createSingleClassScan(),
    sweepMemoryBlocked: false,
    backfillQueue: [],
    backfillProbeCursor: 0,
  }
}

function toCallerGroups(
  input: FairCallerGroup[] | FairPendingItem[],
): FairCallerGroup[] {
  if (!input.length) return []
  const first = input[0] as any
  if ('runs' in first && Array.isArray(first.runs)) return input as FairCallerGroup[]
  const items = input as FairPendingItem[]
  const callerMap = new Map<string, Map<string, FairPendingItem[]>>()
  for (const item of items) {
    let runs = callerMap.get(item.callerKey)
    if (!runs) {
      runs = new Map()
      callerMap.set(item.callerKey, runs)
    }
    let q = runs.get(item.runKey)
    if (!q) {
      q = []
      runs.set(item.runKey, q)
    }
    q.push(item)
  }
  return [...callerMap.entries()].map(([callerKey, runMap]) => ({
    callerKey,
    runs: [...runMap.entries()].map(([runKey, runItems]) => ({ runKey, items: runItems })),
  }))
}

function compactQueue(queue: number[], head: number): { queue: number[]; head: number } {
  if (head >= queue.length) return { queue: [], head: 0 }
  if (head > 64 && head * 2 >= queue.length) {
    return { queue: queue.slice(head), head: 0 }
  }
  return { queue, head }
}

function liveCallerCount(sc: SingleClassScan): number {
  return (
    sc.frontQueue.length -
    sc.frontHead +
    Math.max(0, sc.activeQueue.length - sc.activeHead - sc.staleActiveCount)
  )
}

function liveRunCount(cp: CallerScanProgress): number {
  return (
    cp.frontRunQueue.length -
    cp.frontRunHead +
    Math.max(0, cp.runQueue.length - cp.runHead - cp.staleRunCount)
  )
}

function popNextCallerIdx(
  sc: SingleClassScan,
  callers: FairCallerGroup[],
): { cIdx: number; cp: CallerScanProgress } | undefined {
  while (sc.frontHead < sc.frontQueue.length) {
    const cIdx = sc.frontQueue[sc.frontHead++]
    if (sc.frontHead >= sc.frontQueue.length) {
      sc.frontQueue = []
      sc.frontHead = 0
    }
    const caller = callers[cIdx]
    const cp = caller ? sc.callers.get(caller.callerKey) : undefined
    if (!cp) continue
    cp.inFront = false
    return { cIdx, cp }
  }
  while (sc.activeHead < sc.activeQueue.length) {
    const cIdx = sc.activeQueue[sc.activeHead++]
    const stale = sc.skipActive?.get(cIdx) ?? 0
    if (stale > 0) {
      if (stale === 1) sc.skipActive!.delete(cIdx)
      else sc.skipActive!.set(cIdx, stale - 1)
      sc.staleActiveCount = Math.max(0, sc.staleActiveCount - 1)
      continue
    }
    const caller = callers[cIdx]
    const cp = caller ? sc.callers.get(caller.callerKey) : undefined
    if (!cp) continue
    cp.inActive = false
    return { cIdx, cp }
  }
  return undefined
}

function popNextRunIdx(
  cp: CallerScanProgress,
  runs: FairRunGroup[],
): { rIdx: number; rp: RunScanProgress } | undefined {
  while (cp.frontRunHead < cp.frontRunQueue.length) {
    const rIdx = cp.frontRunQueue[cp.frontRunHead++]
    if (cp.frontRunHead >= cp.frontRunQueue.length) {
      cp.frontRunQueue = []
      cp.frontRunHead = 0
    }
    const run = runs[rIdx]
    const rp = run ? cp.runs.get(run.runKey) : undefined
    if (!rp) continue
    rp.inFrontRun = false
    return { rIdx, rp }
  }
  while (cp.runHead < cp.runQueue.length) {
    const rIdx = cp.runQueue[cp.runHead++]
    const stale = cp.skipRuns?.get(rIdx) ?? 0
    if (stale > 0) {
      if (stale === 1) cp.skipRuns!.delete(rIdx)
      else cp.skipRuns!.set(rIdx, stale - 1)
      cp.staleRunCount = Math.max(0, cp.staleRunCount - 1)
      continue
    }
    const run = runs[rIdx]
    const rp = run ? cp.runs.get(run.runKey) : undefined
    if (!rp) continue
    rp.inRunQueue = false
    return { rIdx, rp }
  }
  return undefined
}

function compactStaleActiveQueue(sc: SingleClassScan) {
  if (sc.staleActiveCount <= 32 || sc.staleActiveCount * 2 < sc.activeQueue.length - sc.activeHead) {
    return
  }
  const skipLeft = sc.skipActive ? new Map(sc.skipActive) : undefined
  const live: number[] = []
  for (let i = sc.activeHead; i < sc.activeQueue.length; i++) {
    const idx = sc.activeQueue[i]
    const sk = skipLeft?.get(idx) ?? 0
    if (sk > 0) {
      if (sk === 1) skipLeft!.delete(idx)
      else skipLeft!.set(idx, sk - 1)
      continue
    }
    live.push(idx)
  }
  sc.activeQueue = live
  sc.activeHead = 0
  sc.skipActive = undefined
  sc.staleActiveCount = 0
}

function compactStaleRunQueue(cp: CallerScanProgress) {
  if (cp.staleRunCount <= 32 || cp.staleRunCount * 2 < cp.runQueue.length - cp.runHead) {
    return
  }
  const skipLeft = cp.skipRuns ? new Map(cp.skipRuns) : undefined
  const live: number[] = []
  for (let i = cp.runHead; i < cp.runQueue.length; i++) {
    const idx = cp.runQueue[i]
    const sk = skipLeft?.get(idx) ?? 0
    if (sk > 0) {
      if (sk === 1) skipLeft!.delete(idx)
      else skipLeft!.set(idx, sk - 1)
      continue
    }
    live.push(idx)
  }
  cp.runQueue = live
  cp.runHead = 0
  cp.skipRuns = undefined
  cp.staleRunCount = 0
}

function removeRunFromQueues(cp: CallerScanProgress, rIdx: number, rp: RunScanProgress) {
  if (rp.inFrontRun) {
    const remainingFront: number[] = []
    for (let i = cp.frontRunHead; i < cp.frontRunQueue.length; i++) {
      if (cp.frontRunQueue[i] !== rIdx) remainingFront.push(cp.frontRunQueue[i])
    }
    cp.frontRunQueue = remainingFront
    cp.frontRunHead = 0
    rp.inFrontRun = false
  }
  if (rp.inRunQueue) {
    if (!cp.skipRuns) cp.skipRuns = new Map()
    cp.skipRuns.set(rIdx, (cp.skipRuns.get(rIdx) ?? 0) + 1)
    cp.staleRunCount++
    rp.inRunQueue = false
    compactStaleRunQueue(cp)
  }
}

function removeCallerFromQueues(sc: SingleClassScan, cIdx: number, cp: CallerScanProgress) {
  if (cp.inFront) {
    const remainingFront: number[] = []
    for (let i = sc.frontHead; i < sc.frontQueue.length; i++) {
      if (sc.frontQueue[i] !== cIdx) remainingFront.push(sc.frontQueue[i])
    }
    sc.frontQueue = remainingFront
    sc.frontHead = 0
    cp.inFront = false
  }
  if (cp.inActive) {
    if (!sc.skipActive) sc.skipActive = new Map()
    sc.skipActive.set(cIdx, (sc.skipActive.get(cIdx) ?? 0) + 1)
    sc.staleActiveCount++
    cp.inActive = false
    compactStaleActiveQueue(sc)
  }
}

function demoteCallerInPlace(
  sc: SingleClassScan,
  cIdx: number,
  cp: CallerScanProgress,
  removeFromFront = false,
) {
  if (cp.done || liveRunCount(cp) <= 0) return
  if (cp.inFront) {
    if (!removeFromFront) return
    const remainingFront: number[] = []
    for (let i = sc.frontHead; i < sc.frontQueue.length; i++) {
      if (sc.frontQueue[i] !== cIdx) remainingFront.push(sc.frontQueue[i])
    }
    sc.frontQueue = remainingFront
    sc.frontHead = 0
    cp.inFront = false
  }
  if (cp.inActive) {
    if (!sc.skipActive) sc.skipActive = new Map()
    sc.skipActive.set(cIdx, (sc.skipActive.get(cIdx) ?? 0) + 1)
    sc.staleActiveCount++
    cp.inActive = false
  }
  sc.activeQueue.push(cIdx)
  cp.inActive = true
  compactStaleActiveQueue(sc)
}

function demoteRunInPlace(
  cp: CallerScanProgress,
  rIdx: number,
  rp: RunScanProgress,
  removeFromFront = false,
) {
  if (rp.done) return
  if (rp.inFrontRun) {
    if (!removeFromFront) return
    const remainingFront: number[] = []
    for (let i = cp.frontRunHead; i < cp.frontRunQueue.length; i++) {
      if (cp.frontRunQueue[i] !== rIdx) remainingFront.push(cp.frontRunQueue[i])
    }
    cp.frontRunQueue = remainingFront
    cp.frontRunHead = 0
    rp.inFrontRun = false
  }
  if (rp.inRunQueue) {
    if (!cp.skipRuns) cp.skipRuns = new Map()
    cp.skipRuns.set(rIdx, (cp.skipRuns.get(rIdx) ?? 0) + 1)
    cp.staleRunCount++
    rp.inRunQueue = false
  }
  cp.runQueue.push(rIdx)
  rp.inRunQueue = true
  compactStaleRunQueue(cp)
}

function consumeDirectCandidateInPlace(
  sc: SingleClassScan,
  callers: FairCallerGroup[],
  cIdx: number,
  rIdx: number,
  callerKey: string,
  runKey: string,
  itemIndex: number,
) {
  const cp = sc.callers.get(callerKey)
  if (!cp) return
  const rp = cp.runs.get(runKey)
  const run = callers[cIdx]?.runs[rIdx]
  if (rp && run && rp.offset === itemIndex) {
    rp.offset++
    if (rp.offset >= run.items.length && !rp.done) {
      rp.done = true
      cp.doneRuns++
      if (runLen(run) > 0) cp.doneRunList.push(rIdx)
      removeRunFromQueues(cp, rIdx, rp)
    }
  }
  if (rp && !rp.done) demoteRunInPlace(cp, rIdx, rp, true)
  if (liveRunCount(cp) <= 0) {
    if (!cp.done) {
      cp.done = true
      sc.doneCallers++
      if (callers[cIdx]?.runs.length) sc.doneCallerList.push(cIdx)
    }
    removeCallerFromQueues(sc, cIdx, cp)
  } else if (!cp.done) {
    demoteCallerInPlace(sc, cIdx, cp, true)
  }
  if (liveCallerCount(sc) <= 0) sc.done = true
}

function prependFrontCallers(
  sc: SingleClassScan,
  newIndices: number[],
  callers: FairCallerGroup[],
) {
  if (!newIndices.length) return
  const nextFront: number[] = []
  const seen = new Set<number>()
  for (const cIdx of newIndices) {
    if (seen.has(cIdx)) continue
    const caller = callers[cIdx]
    const cp = caller ? sc.callers.get(caller.callerKey) : undefined
    if (!cp || cp.done) continue
    seen.add(cIdx)
    if (cp.inActive) {
      if (!sc.skipActive) sc.skipActive = new Map()
      sc.skipActive.set(cIdx, (sc.skipActive.get(cIdx) ?? 0) + 1)
      sc.staleActiveCount++
      cp.inActive = false
    }
    cp.inFront = true
    nextFront.push(cIdx)
  }
  for (let i = sc.frontHead; i < sc.frontQueue.length; i++) {
    const cIdx = sc.frontQueue[i]
    if (seen.has(cIdx)) continue
    const caller = callers[cIdx]
    const cp = caller ? sc.callers.get(caller.callerKey) : undefined
    if (!cp || cp.done) {
      if (cp) cp.inFront = false
      continue
    }
    seen.add(cIdx)
    cp.inFront = true
    nextFront.push(cIdx)
  }
  sc.frontQueue = nextFront
  sc.frontHead = 0
}

function prependFrontRuns(cp: CallerScanProgress, newIndices: number[], runs: FairRunGroup[]) {
  if (!newIndices.length) return
  const nextFront: number[] = []
  const seen = new Set<number>()
  for (const rIdx of newIndices) {
    if (seen.has(rIdx)) continue
    const run = runs[rIdx]
    const rp = run ? cp.runs.get(run.runKey) : undefined
    if (!rp || rp.done) continue
    seen.add(rIdx)
    if (rp.inRunQueue) {
      if (!cp.skipRuns) cp.skipRuns = new Map()
      cp.skipRuns.set(rIdx, (cp.skipRuns.get(rIdx) ?? 0) + 1)
      cp.staleRunCount++
      rp.inRunQueue = false
    }
    rp.inFrontRun = true
    nextFront.push(rIdx)
  }
  for (let i = cp.frontRunHead; i < cp.frontRunQueue.length; i++) {
    const rIdx = cp.frontRunQueue[i]
    if (seen.has(rIdx)) continue
    const run = runs[rIdx]
    const rp = run ? cp.runs.get(run.runKey) : undefined
    if (!rp || rp.done) {
      if (rp) rp.inFrontRun = false
      continue
    }
    seen.add(rIdx)
    rp.inFrontRun = true
    nextFront.push(rIdx)
  }
  cp.frontRunQueue = nextFront
  cp.frontRunHead = 0
}

function lookupBackfillCandidate(
  bp: BackfillPriority,
  callers: FairCallerGroup[],
  sc: SingleClassScan,
): { cand: PulledCandidate; cIdx: number; rIdx: number } | undefined {
  const cIdx = sc.callerIdxByKey.get(bp.callerKey)
  if (cIdx === undefined) return undefined
  const caller = callers[cIdx]
  if (!caller || caller.callerKey !== bp.callerKey) return undefined
  const cp = sc.callers.get(bp.callerKey)
  if (!cp) return undefined
  const rIdx = cp.runIdxByKey.get(bp.runKey)
  if (rIdx === undefined) return undefined
  const run = caller.runs[rIdx]
  if (!run || run.runKey !== bp.runKey) return undefined
  const rStart = runStart(run)
  let itemIndex = -1
  if (
    bp.itemIndex >= rStart &&
    bp.itemIndex < run.items.length &&
    run.items[bp.itemIndex].task.id === bp.taskId
  ) {
    itemIndex = bp.itemIndex
  } else {
    for (let i = rStart; i < run.items.length; i++) {
      if (run.items[i].task.id === bp.taskId) {
        itemIndex = i
        break
      }
    }
  }
  if (itemIndex < 0) return undefined
  bp.itemIndex = itemIndex
  return {
    cand: { item: run.items[itemIndex], callerKey: bp.callerKey, runKey: bp.runKey, itemIndex },
    cIdx,
    rIdx,
  }
}

function reconcileSingleClassScan(
  sc: SingleClassScan,
  callers: FairCallerGroup[],
  snapshotKey?: string,
): { doneCallers: number; replenished: boolean } {
  // O(1) fast path across continuation ticks when this class's grouped snapshot is unchanged.
  if (snapshotKey !== undefined && sc.reconciledKey === snapshotKey) {
    return { doneCallers: sc.doneCallers, replenished: false }
  }
  // Preserve surviving mid-sweep active-caller rotation order (frontQueue FIRST, then live
  // activeQueue entries skipping stale slots) across snapshot rebuilds so replenishing blocked
  // callers/runs or sibling-class updates never reset rotation back to 0!
  const prevActiveCallerKeys: string[] = []
  const seenPrevCallers = new Set<string>()
  for (let i = sc.frontHead; i < sc.frontQueue.length; i++) {
    const k = sc.lastCallerKeys[sc.frontQueue[i]]
    if (k !== undefined && !seenPrevCallers.has(k)) {
      prevActiveCallerKeys.push(k)
      seenPrevCallers.add(k)
    }
  }
  const skipCallerLeft = sc.skipActive ? new Map(sc.skipActive) : undefined
  for (let i = sc.activeHead; i < sc.activeQueue.length; i++) {
    const idx = sc.activeQueue[i]
    const sk = skipCallerLeft?.get(idx) ?? 0
    if (sk > 0) {
      if (sk === 1) skipCallerLeft!.delete(idx)
      else skipCallerLeft!.set(idx, sk - 1)
      continue
    }
    const k = sc.lastCallerKeys[idx]
    if (k !== undefined && !seenPrevCallers.has(k)) {
      prevActiveCallerKeys.push(k)
      seenPrevCallers.add(k)
    }
  }
  const backfilledCallers = sc.backfilledCallers
  sc.backfilledCallers = undefined
  const prioritizedCallers = sc.prioritizedCallers
  sc.prioritizedCallers = undefined
  const demoted = sc.demotedCallers
  sc.demotedCallers = undefined

  const activeCallers = new Set(callers.map((c) => c.callerKey))
  for (const k of sc.callers.keys()) {
    if (!activeCallers.has(k)) sc.callers.delete(k)
  }
  let doneCallers = 0
  let anyReplenished = false
  const unfinishedIdxByCaller = new Map<string, number>()
  const newCallerKeys: string[] = []
  const newCallerIdxByKey = new Map<string, number>()
  for (let cIdx = 0; cIdx < callers.length; cIdx++) {
    const caller = callers[cIdx]
    newCallerKeys.push(caller.callerKey)
    newCallerIdxByKey.set(caller.callerKey, cIdx)
    let cp = sc.callers.get(caller.callerKey)
    if (!cp) {
      if (sc.lastCallerKeys.length > 0) anyReplenished = true
      cp = {
        frontRunQueue: [],
        frontRunHead: 0,
        runQueue: [],
        runHead: 0,
        staleRunCount: 0,
        lastRunKeys: [],
        runIdxByKey: new Map(),
        doneRunList: [],
        done: false,
        doneRuns: 0,
        inActive: false,
        inFront: false,
        runs: new Map(),
      }
      sc.callers.set(caller.callerKey, cp)
    }
    const prevActiveRunKeys: string[] = []
    const seenPrevRuns = new Set<string>()
    for (let i = cp.frontRunHead; i < cp.frontRunQueue.length; i++) {
      const rk = cp.lastRunKeys[cp.frontRunQueue[i]]
      if (rk !== undefined && !seenPrevRuns.has(rk)) {
        prevActiveRunKeys.push(rk)
        seenPrevRuns.add(rk)
      }
    }
    const skipRunLeft = cp.skipRuns ? new Map(cp.skipRuns) : undefined
    for (let i = cp.runHead; i < cp.runQueue.length; i++) {
      const idx = cp.runQueue[i]
      const sk = skipRunLeft?.get(idx) ?? 0
      if (sk > 0) {
        if (sk === 1) skipRunLeft!.delete(idx)
        else skipRunLeft!.set(idx, sk - 1)
        continue
      }
      const rk = cp.lastRunKeys[idx]
      if (rk !== undefined && !seenPrevRuns.has(rk)) {
        prevActiveRunKeys.push(rk)
        seenPrevRuns.add(rk)
      }
    }
    const prioritizedRuns = cp.prioritizedRuns
    cp.prioritizedRuns = undefined
    const activeRuns = new Set(caller.runs.map((r) => r.runKey))
    for (const rk of cp.runs.keys()) {
      if (!activeRuns.has(rk)) cp.runs.delete(rk)
    }
    let doneRuns = 0
    const unfinishedIdxByRun = new Map<string, number>()
    const newRunKeys: string[] = []
    const newRunIdxByKey = new Map<string, number>()
    for (let rIdx = 0; rIdx < caller.runs.length; rIdx++) {
      const run = caller.runs[rIdx]
      newRunKeys.push(run.runKey)
      newRunIdxByKey.set(run.runKey, rIdx)
      const rStart = runStart(run)
      const rLen = runLen(run)
      const headId = runFirst(run)?.task.id
      let rp = cp.runs.get(run.runKey)
      if (!rp) {
        if (cp.lastRunKeys.length > 0) anyReplenished = true
        rp = {
          offset: rStart,
          done: rLen === 0,
          headId,
          lastLen: rLen,
          inRunQueue: false,
          inFrontRun: false,
        }
        cp.runs.set(run.runKey, rp)
      } else if (rp.headId !== headId || rp.offset < rStart || rp.offset > run.items.length) {
        if (rp.headId !== headId && rLen > 0) anyReplenished = true
        rp = {
          offset: rStart,
          done: rLen === 0,
          headId,
          lastLen: rLen,
          inRunQueue: false,
          inFrontRun: false,
        }
        cp.runs.set(run.runKey, rp)
      } else {
        if (rLen > rp.lastLen) {
          anyReplenished = true
          rp.done = false
        }
        rp.lastLen = rLen
        if (rLen === 0) rp.done = true
        rp.inRunQueue = false
        rp.inFrontRun = false
      }
      if (rp.done) doneRuns++
      else unfinishedIdxByRun.set(run.runKey, rIdx)
    }
    const nextActiveRuns: number[] = []
    const addedRuns = new Set<string>()
    // 1. Untried rolled-back runs FIRST (preserving strict FIFO order ahead of later runs).
    if (prioritizedRuns?.length) {
      for (const rk of prioritizedRuns) {
        const rIdx = unfinishedIdxByRun.get(rk)
        if (rIdx !== undefined && !addedRuns.has(rk)) {
          nextActiveRuns.push(rIdx)
          addedRuns.add(rk)
        }
      }
    }
    // 2. Surviving unfinished runs in preserved rotation order.
    for (const rk of prevActiveRunKeys) {
      const rIdx = unfinishedIdxByRun.get(rk)
      if (rIdx !== undefined && !addedRuns.has(rk)) {
        nextActiveRuns.push(rIdx)
        addedRuns.add(rk)
      }
    }
    // 3. Newly active / reopened runs.
    for (const [rk, rIdx] of unfinishedIdxByRun) {
      if (!addedRuns.has(rk)) {
        nextActiveRuns.push(rIdx)
        addedRuns.add(rk)
      }
    }
    for (const rIdx of nextActiveRuns) {
      const rp = cp.runs.get(newRunKeys[rIdx])
      if (rp) rp.inRunQueue = true
    }
    const doneRunList: number[] = []
    for (let rIdx = 0; rIdx < caller.runs.length; rIdx++) {
      const rp = cp.runs.get(newRunKeys[rIdx])
      if (rp?.done && runLen(caller.runs[rIdx]) > 0) doneRunList.push(rIdx)
    }
    cp.doneRuns = doneRuns
    cp.doneRunList = doneRunList
    cp.frontRunQueue = []
    cp.frontRunHead = 0
    cp.runQueue = nextActiveRuns
    cp.runHead = 0
    cp.skipRuns = undefined
    cp.staleRunCount = 0
    cp.lastRunKeys = newRunKeys
    cp.runIdxByKey = newRunIdxByKey
    cp.inActive = false
    cp.inFront = false
    cp.done = caller.runs.length === 0 || nextActiveRuns.length === 0
    if (cp.done) doneCallers++
    else unfinishedIdxByCaller.set(caller.callerKey, cIdx)
  }

  // If callers/runs in this class replenished new tasks while this sweep remained unfinished,
  // reopen BOTH:
  // - previously completed (`cp.done`) callers into Tier 3 (behind surviving unfinished callers), AND
  // - previously completed (`rp.done`) runs inside UNFINISHED (`!cp.done`) callers into Tier 3 of
  //   that caller's `runQueue` (behind surviving active runs), so a cooled run inside an unfinished
  //   caller can NEVER starve while sibling runs keep replenishing!
  if (anyReplenished) {
    for (let cIdx = 0; cIdx < callers.length; cIdx++) {
      const caller = callers[cIdx]
      const cp = sc.callers.get(caller.callerKey)
      if (!cp || caller.runs.length === 0) continue
      if (cp.done) {
        cp.done = false
        cp.doneRuns = 0
        const reopenedRuns: number[] = []
        for (let rIdx = 0; rIdx < caller.runs.length; rIdx++) {
          const run = caller.runs[rIdx]
          const rp = cp.runs.get(run.runKey)
          if (!rp) continue
          const rLen = runLen(run)
          rp.offset = runStart(run)
          rp.done = rLen === 0
          rp.headId = runFirst(run)?.task.id
          rp.lastLen = rLen
          rp.inFrontRun = false
          if (rp.done) {
            rp.inRunQueue = false
            cp.doneRuns++
          } else {
            rp.inRunQueue = true
            reopenedRuns.push(rIdx)
          }
        }
        cp.frontRunQueue = []
        cp.frontRunHead = 0
        cp.runQueue = reopenedRuns
        cp.runHead = 0
        cp.skipRuns = undefined
        cp.staleRunCount = 0
        cp.doneRunList = []
        if (reopenedRuns.length > 0) {
          doneCallers = Math.max(0, doneCallers - 1)
          unfinishedIdxByCaller.set(caller.callerKey, cIdx)
        } else {
          cp.done = true
        }
      } else if (cp.doneRuns > 0) {
        cp.doneRunList = []
        for (let rIdx = 0; rIdx < caller.runs.length; rIdx++) {
          const run = caller.runs[rIdx]
          const rp = cp.runs.get(run.runKey)
          const rLen = runLen(run)
          if (!rp || !rp.done || rLen === 0) continue
          rp.offset = runStart(run)
          rp.done = false
          rp.headId = runFirst(run)?.task.id
          rp.lastLen = rLen
          cp.doneRuns = Math.max(0, cp.doneRuns - 1)
          if (!rp.inRunQueue && !rp.inFrontRun) {
            cp.runQueue.push(rIdx)
            rp.inRunQueue = true
          }
        }
      }
    }
  }

  // Order nextActiveCallers:
  // 0. Backfilled-around callers FIRST.
  // 1. Untried rolled-back non-demoted callers (preserving strict FIFO order for R2..R32).
  // 2. Surviving unvisited/unfinished non-demoted callers in their preserved rotation order.
  // 3. Newly active or reopened non-demoted callers (e.g. previously cooled callers).
  // 4a. Demoted callers that also had an unadmitted rolled-back candidate in `prioritizedCallers`.
  // 4b. Remaining demoted (just-served / pre-batch-failed) callers at the back.
  const nextActiveCallers: number[] = []
  const addedCallers = new Set<string>()
  if (backfilledCallers?.length) {
    for (const ck of backfilledCallers) {
      const cIdx = unfinishedIdxByCaller.get(ck)
      if (cIdx !== undefined && !addedCallers.has(ck)) {
        nextActiveCallers.push(cIdx)
        addedCallers.add(ck)
      }
    }
  }
  if (prioritizedCallers?.length) {
    for (const ck of prioritizedCallers) {
      if (demoted?.has(ck)) continue
      const cIdx = unfinishedIdxByCaller.get(ck)
      if (cIdx !== undefined && !addedCallers.has(ck)) {
        nextActiveCallers.push(cIdx)
        addedCallers.add(ck)
      }
    }
  }
  for (const ck of prevActiveCallerKeys) {
    if (demoted?.has(ck)) continue
    const cIdx = unfinishedIdxByCaller.get(ck)
    if (cIdx !== undefined && !addedCallers.has(ck)) {
      nextActiveCallers.push(cIdx)
      addedCallers.add(ck)
    }
  }
  for (const [ck, cIdx] of unfinishedIdxByCaller) {
    if (demoted?.has(ck) || addedCallers.has(ck)) continue
    nextActiveCallers.push(cIdx)
    addedCallers.add(ck)
  }
  if (demoted?.size) {
    if (prioritizedCallers?.length) {
      for (const ck of prioritizedCallers) {
        if (!demoted.has(ck)) continue
        const cIdx = unfinishedIdxByCaller.get(ck)
        if (cIdx !== undefined && !addedCallers.has(ck)) {
          nextActiveCallers.push(cIdx)
          addedCallers.add(ck)
        }
      }
    }
    for (const [ck, cIdx] of unfinishedIdxByCaller) {
      if (!addedCallers.has(ck)) {
        nextActiveCallers.push(cIdx)
        addedCallers.add(ck)
      }
    }
  }

  for (const cIdx of nextActiveCallers) {
    const cp = sc.callers.get(newCallerKeys[cIdx])
    if (cp) cp.inActive = true
  }
  const doneCallerList: number[] = []
  for (let cIdx = 0; cIdx < callers.length; cIdx++) {
    const cp = sc.callers.get(callers[cIdx].callerKey)
    if (cp?.done && callers[cIdx].runs.length > 0) doneCallerList.push(cIdx)
  }
  sc.doneCallers = doneCallers
  sc.doneCallerList = doneCallerList
  sc.frontQueue = []
  sc.frontHead = 0
  sc.activeQueue = nextActiveCallers
  sc.activeHead = 0
  sc.skipActive = undefined
  sc.staleActiveCount = 0
  sc.lastCallerKeys = newCallerKeys
  sc.callerIdxByKey = newCallerIdxByKey
  sc.done = callers.length === 0 || nextActiveCallers.length === 0
  sc.reconciledKey = snapshotKey
  return { doneCallers, replenished: anyReplenished }
}

function reopenSingleClassScan(sc: SingleClassScan, callers: FairCallerGroup[]) {
  sc.doneCallers = 0
  sc.doneCallerList = []
  sc.demotedCallers = undefined
  const nextActiveCallers: number[] = []
  const newCallerKeys: string[] = []
  const newCallerIdxByKey = new Map<string, number>()
  for (let cIdx = 0; cIdx < callers.length; cIdx++) {
    const caller = callers[cIdx]
    newCallerKeys.push(caller.callerKey)
    newCallerIdxByKey.set(caller.callerKey, cIdx)
    const cp = sc.callers.get(caller.callerKey)
    if (!cp) continue
    cp.doneRuns = 0
    const nextActiveRuns: number[] = []
    const newRunKeys: string[] = []
    const newRunIdxByKey = new Map<string, number>()
    for (let rIdx = 0; rIdx < caller.runs.length; rIdx++) {
      const run = caller.runs[rIdx]
      newRunKeys.push(run.runKey)
      newRunIdxByKey.set(run.runKey, rIdx)
      const rp = cp.runs.get(run.runKey)
      if (!rp) continue
      const rLen = runLen(run)
      rp.offset = runStart(run)
      rp.done = rLen === 0
      rp.headId = runFirst(run)?.task.id
      rp.lastLen = rLen
      rp.inFrontRun = false
      if (rp.done) {
        rp.inRunQueue = false
        cp.doneRuns++
      } else {
        rp.inRunQueue = true
        nextActiveRuns.push(rIdx)
      }
    }
    cp.frontRunQueue = []
    cp.frontRunHead = 0
    cp.runQueue = nextActiveRuns
    cp.runHead = 0
    cp.skipRuns = undefined
    cp.staleRunCount = 0
    cp.lastRunKeys = newRunKeys
    cp.runIdxByKey = newRunIdxByKey
    cp.doneRunList = []
    cp.inFront = false
    cp.done = caller.runs.length === 0 || nextActiveRuns.length === 0
    if (cp.done) {
      cp.inActive = false
      sc.doneCallers++
    } else {
      cp.inActive = true
      nextActiveCallers.push(cIdx)
    }
  }
  sc.frontQueue = []
  sc.frontHead = 0
  sc.activeQueue = nextActiveCallers
  sc.activeHead = 0
  sc.skipActive = undefined
  sc.staleActiveCount = 0
  sc.lastCallerKeys = newCallerKeys
  sc.callerIdxByKey = newCallerIdxByKey
  sc.done = callers.length === 0 || nextActiveCallers.length === 0
}

// Lazily pull bounded runnable candidates alternating between ro and rw classes strictly on
// eligible work while allocating caller and run turns based on ELIGIBLE tasks:
// - Accepts independent per-class snapshot keys (`roSnapshotKey`, `rwSnapshotKey`) so admissions
//   in one class NEVER trigger O(N) reconciliation in the unchanged sibling class.
// - Preserves mid-sweep rotation order across snapshot rebuilds so replenishing blocked prefixes
//   never resets rotation back to index 0.
// - Retains persistent `scan.backfillQueue` across intervening 0-memory / partial sweeps until a
//   backfilled candidate is actually pulled runnable, admitted, or disappears.
// - Strictly enforces total `inspRo + inspRw <= maxInspect` across primary, fallback, and borrow.
function gcd(a: number, b: number): number {
  let x = Math.abs(a)
  let y = Math.abs(b)
  while (y !== 0) {
    const t = x % y
    x = y
    y = t
  }
  return x
}

export function interleaveRunnableClasses(
  roInput: FairCallerGroup[] | FairPendingItem[],
  rwInput: FairCallerGroup[] | FairPendingItem[],
  firstTurn: AccessClass,
  maxInspect: number,
  maxBatch: number,
  canConsider: (t: Task) => 'ok' | 'skip',
  scan: ClassScanState = createClassScanState(),
  opts: {
    snapshotKey?: string
    roSnapshotKey?: string
    rwSnapshotKey?: string
    priorityRo?: PulledCandidate
    priorityRw?: PulledCandidate
    reopenRo?: boolean
    reopenRw?: boolean
  } = {},
): {
  runnable: FairPendingItem[]
  pulled: PulledCandidate[]
  inspected: number
  moreInSweep: boolean
} {
  const ro = toCallerGroups(roInput)
  const rw = toCallerGroups(rwInput)

  const roHadDone = scan.ro.done
  const rwHadDone = scan.rw.done
  const roRec = reconcileSingleClassScan(scan.ro, ro, opts.roSnapshotKey ?? opts.snapshotKey)
  const rwRec = reconcileSingleClassScan(scan.rw, rw, opts.rwSnapshotKey ?? opts.snapshotKey)
  if (scan.ro.done && scan.rw.done) {
    reopenSingleClassScan(scan.ro, ro)
    reopenSingleClassScan(scan.rw, rw)
  } else {
    // Reopen ONLY a COMPLETED sibling class (`sc.done === true`) when the other class replenished
    // or reopened, OR when a deferred read-only facts warmup settled (`opts.reopenRo`) — strictly
    // O(1) amortized (never traverses an unchanged unfinished 65k backlog!).
    if (
      scan.ro.done &&
      ro.length > 0 &&
      (opts.reopenRo || rwRec.replenished || (rwHadDone && !scan.rw.done))
    ) {
      reopenSingleClassScan(scan.ro, ro)
    }
    if (
      scan.rw.done &&
      rw.length > 0 &&
      (opts.reopenRw || roRec.replenished || (roHadDone && !scan.ro.done))
    ) {
      reopenSingleClassScan(scan.rw, rw)
    }
  }

  let inspRo = 0
  let inspRw = 0
  const pulled: PulledCandidate[] = []
  const pulledPriorityTaskIds = new Set<string>()
  const skippedBackfillTaskIds = new Set<string>()
  let effectiveFirstTurn: AccessClass = firstTurn
  let pendingBackfillCursor: { start: number; probed: number; len: number; foundReady: boolean } | undefined

  // Probe persistent cross-class backfill priority BEFORE normal pulls (unless an explicit
  // `opts.priorityRw` or `opts.priorityRo` override already governs this tick). Since
  // `backfillQueue.length <= MAX_BACKFILL_QUEUE (64)`, probing up to `maxInspect / 4` (all 64
  // entries on normal `maxInspect >= 256` ticks, or a coprime stride on tiny `maxInspect` ticks)
  // and committing cursor advancement ONLY when the sweep wasn't a total 0-runnable stall
  // prevents alternating-headroom phase lock while keeping strictly O(1) bounded cost!
  if (
    !opts.priorityRw &&
    !opts.priorityRo &&
    scan.backfillQueue.length > 0 &&
    maxBatch > 0 &&
    maxInspect > 0
  ) {
    const surviving: {
      bp: BackfillPriority
      found: { cand: PulledCandidate; cIdx: number; rIdx: number }
    }[] = []
    const prevCursor = scan.backfillProbeCursor
    let adjustedCursor = 0
    for (let idx = 0; idx < scan.backfillQueue.length; idx++) {
      const bp = scan.backfillQueue[idx]
      const clsCallers = bp.cls === 'ro' ? ro : rw
      const clsScan = bp.cls === 'ro' ? scan.ro : scan.rw
      const found = lookupBackfillCandidate(bp, clsCallers, clsScan)
      if (!found) continue // task disappeared (admitted, cancelled, or blocked)
      if (idx < prevCursor) adjustedCursor++
      surviving.push({ bp, found })
    }
    scan.backfillQueue = surviving.map((s) => s.bp)
    if (surviving.length === 0) {
      scan.backfillProbeCursor = 0
    } else {
      const start = adjustedCursor % surviving.length
      let probeLimit = Math.min(
        surviving.length,
        Math.min(MAX_BACKFILL_QUEUE, Math.max(1, Math.floor(maxInspect / 4))),
      )
      if (probeLimit < surviving.length && surviving.length > 1) {
        while (probeLimit > 1 && gcd(probeLimit, surviving.length) !== 1) probeLimit--
      }
      let probed = 0
      let ready:
        | { bp: BackfillPriority; cand: PulledCandidate; cIdx: number; rIdx: number }
        | undefined
      for (let k = 0; k < probeLimit && inspRo + inspRw < maxInspect; k++) {
        const entry = surviving[(start + k) % surviving.length]
        probed++
        if (entry.bp.cls === 'ro') inspRo++
        else inspRw++
        if (canConsider(entry.found.cand.item.task) === 'ok') {
          ready = { bp: entry.bp, ...entry.found }
          break
        }
        skippedBackfillTaskIds.add(entry.bp.taskId)
      }
      pendingBackfillCursor = { start, probed, len: surviving.length, foundReady: Boolean(ready) }
      if (ready) {
        effectiveFirstTurn = ready.bp.cls
        pulled.push(ready.cand)
        pulledPriorityTaskIds.add(ready.bp.taskId)
        const sc = ready.bp.cls === 'ro' ? scan.ro : scan.rw
        const clsCallers = ready.bp.cls === 'ro' ? ro : rw
        consumeDirectCandidateInPlace(
          sc,
          clsCallers,
          ready.cIdx,
          ready.rIdx,
          ready.bp.callerKey,
          ready.bp.runKey,
          ready.cand.itemIndex,
        )
      }
    }
  }

  const hasBoth = !scan.ro.done && !scan.rw.done
  const firstCap = hasBoth ? Math.max(1, Math.ceil(maxInspect / 2)) : maxInspect
  const secondCap = hasBoth ? Math.max(1, maxInspect - firstCap) : maxInspect
  const roCap = effectiveFirstTurn === 'ro' ? firstCap : secondCap
  const rwCap = effectiveFirstTurn === 'rw' ? firstCap : secondCap
  let turn: AccessClass =
    pulled.length > 0 ? (effectiveFirstTurn === 'ro' ? 'rw' : 'ro') : effectiveFirstTurn
  let priorityRoConsumed = false
  let priorityRwConsumed = false

  const pullOne = (cls: AccessClass, allowBorrow: boolean): PulledCandidate | undefined => {
    const callers = cls === 'ro' ? ro : rw
    const sc = cls === 'ro' ? scan.ro : scan.rw
    const cap = allowBorrow ? maxInspect : cls === 'ro' ? roCap : rwCap
    const remaining = () => {
      const totalLeft = maxInspect - (inspRo + inspRw)
      if (allowBorrow) return totalLeft
      const clsUsed = cls === 'ro' ? inspRo : inspRw
      return Math.min(totalLeft, cap - clsUsed)
    }

    // Symmetric direct priority pull for pinned aged/backfilled readers (`opts.priorityRo`) AND
    // pinned aged/backfilled writers (`opts.priorityRw`), advancing scan state in O(1)!
    if (cls === 'ro' && opts.priorityRo && !priorityRoConsumed && remaining() > 0) {
      priorityRoConsumed = true
      inspRo++
      if (canConsider(opts.priorityRo.item.task) === 'ok') {
        pulledPriorityTaskIds.add(opts.priorityRo.item.task.id)
        const pIdx = sc.callerIdxByKey.get(opts.priorityRo.callerKey)
        if (pIdx !== undefined) {
          const cp = sc.callers.get(opts.priorityRo.callerKey)
          const rIdx = cp?.runIdxByKey.get(opts.priorityRo.runKey)
          if (rIdx !== undefined) {
            consumeDirectCandidateInPlace(
              sc,
              callers,
              pIdx,
              rIdx,
              opts.priorityRo.callerKey,
              opts.priorityRo.runKey,
              opts.priorityRo.itemIndex,
            )
          }
        }
        return opts.priorityRo
      }
    }
    if (cls === 'rw' && opts.priorityRw && !priorityRwConsumed && remaining() > 0) {
      priorityRwConsumed = true
      inspRw++
      if (canConsider(opts.priorityRw.item.task) === 'ok') {
        pulledPriorityTaskIds.add(opts.priorityRw.item.task.id)
        const pIdx = sc.callerIdxByKey.get(opts.priorityRw.callerKey)
        if (pIdx !== undefined) {
          const cp = sc.callers.get(opts.priorityRw.callerKey)
          const rIdx = cp?.runIdxByKey.get(opts.priorityRw.runKey)
          if (rIdx !== undefined) {
            consumeDirectCandidateInPlace(
              sc,
              callers,
              pIdx,
              rIdx,
              opts.priorityRw.callerKey,
              opts.priorityRw.runKey,
              opts.priorityRw.itemIndex,
            )
          }
        }
        return opts.priorityRw
      }
    }

    const activeCount = liveCallerCount(sc)
    if (sc.done || activeCount <= 0) {
      sc.done = true
      return undefined
    }
    const perCallerBudget =
      activeCount <= 1 ? maxInspect : Math.max(8, Math.min(32, Math.ceil(cap / activeCount)))

    let callersVisited = 0
    while (callersVisited < activeCount && remaining() > 0) {
      const nextCaller = popNextCallerIdx(sc, callers)
      if (!nextCaller) break
      const { cIdx, cp } = nextCaller
      const caller = callers[cIdx]
      callersVisited++
      const activeRunCount = liveRunCount(cp)
      if (cp.done || activeRunCount <= 0) {
        cp.done = true
        continue
      }

      const callerCap = Math.min(perCallerBudget, remaining())
      const perRunBudget =
        activeRunCount <= 1
          ? callerCap
          : Math.max(4, Math.min(8, Math.ceil(callerCap / activeRunCount)))
      let callerInsp = 0
      let runsVisited = 0
      let found: PulledCandidate | undefined

      while (runsVisited < activeRunCount && callerInsp < callerCap && remaining() > 0) {
        const nextRun = popNextRunIdx(cp, caller.runs)
        if (!nextRun) break
        const { rIdx, rp } = nextRun
        const run = caller.runs[rIdx]
        runsVisited++
        if (rp.done) continue

        let runInsp = 0
        if (rp.offset < runStart(run)) rp.offset = runStart(run)
        while (
          rp.offset < run.items.length &&
          runInsp < perRunBudget &&
          callerInsp < callerCap &&
          remaining() > 0
        ) {
          const itemIndex = rp.offset++
          const item = run.items[itemIndex]
          if (
            pulledPriorityTaskIds.has(item.task.id) ||
            skippedBackfillTaskIds.has(item.task.id)
          ) {
            if (rp.offset >= run.items.length && !rp.done) {
              rp.done = true
              cp.doneRuns++
              if (runLen(run) > 0) cp.doneRunList.push(rIdx)
            }
            continue
          }
          if (cls === 'ro') inspRo++
          else inspRw++
          callerInsp++
          runInsp++
          if (canConsider(item.task) === 'ok') {
            if (rp.offset >= run.items.length && !rp.done) {
              rp.done = true
              cp.doneRuns++
              if (runLen(run) > 0) cp.doneRunList.push(rIdx)
            } else if (!rp.done && !rp.inRunQueue && !rp.inFrontRun) {
              cp.runQueue.push(rIdx)
              rp.inRunQueue = true
            }
            found = { item, callerKey: caller.callerKey, runKey: run.runKey, itemIndex }
            break
          }
        }
        if (!found) {
          if (rp.offset >= run.items.length) {
            if (!rp.done) {
              rp.done = true
              cp.doneRuns++
              if (runLen(run) > 0) cp.doneRunList.push(rIdx)
            }
          } else if (!rp.inRunQueue && !rp.inFrontRun) {
            // Still has unread tasks: push back to end of this caller's active run queue.
            cp.runQueue.push(rIdx)
            rp.inRunQueue = true
          }
        }
        const compactedRun = compactQueue(cp.runQueue, cp.runHead)
        cp.runQueue = compactedRun.queue
        cp.runHead = compactedRun.head
        if (found) break
      }

      if (liveRunCount(cp) <= 0) {
        if (!cp.done) {
          cp.done = true
          sc.doneCallers++
          if (caller.runs.length > 0) sc.doneCallerList.push(cIdx)
        }
      } else if (!cp.inActive && !cp.inFront) {
        // Caller still has active runs: rotate to back of active caller queue.
        sc.activeQueue.push(cIdx)
        cp.inActive = true
      }
      const compactedCaller = compactQueue(sc.activeQueue, sc.activeHead)
      sc.activeQueue = compactedCaller.queue
      sc.activeHead = compactedCaller.head
      if (liveCallerCount(sc) <= 0) sc.done = true
      if (found) return found
    }

    if (liveCallerCount(sc) <= 0) sc.done = true
    return undefined
  }

  while (pulled.length < maxBatch && inspRo + inspRw < maxInspect) {
    const primary = pullOne(turn, false)
    if (primary) {
      pulled.push(primary)
      turn = turn === 'ro' ? 'rw' : 'ro'
      continue
    }
    const other: AccessClass = turn === 'ro' ? 'rw' : 'ro'
    const fallback = pullOne(other, true)
    if (fallback) {
      pulled.push(fallback)
      turn = other === 'ro' ? 'rw' : 'ro'
      continue
    }
    const borrow = pullOne(turn, true)
    if (borrow) {
      pulled.push(borrow)
      continue
    }
    break
  }

  const moreInSweep = !scan.ro.done || !scan.rw.done
  if (pendingBackfillCursor) {
    // Advance backfillProbeCursor on runnable sweeps or unfinished sweeps; do NOT waste cursor
    // advancement on total 0-runnable (e.g. 0-memory) sweeps so alternating headroom can NEVER
    // synchronize against a runnable backfill entry!
    if (pendingBackfillCursor.foundReady || pulled.length > 0 || moreInSweep) {
      scan.backfillProbeCursor =
        (pendingBackfillCursor.start + pendingBackfillCursor.probed) % pendingBackfillCursor.len
    } else {
      scan.backfillProbeCursor = pendingBackfillCursor.start % pendingBackfillCursor.len
    }
  }
  return {
    runnable: pulled.map((p) => p.item),
    pulled,
    inspected: inspRo + inspRw,
    moreInSweep,
  }
}

// Reconcile hierarchical scan cursors after `db.admit()`:
// 1. Roll back any untried runnable candidates skipped only because capacity filled up.
// 2. If a class sweep was COMPLETED (`sc.done`), reopen that entire class cleanly after ANY
//    admission changes resource availability (prevents starving a completed class).
// 3. If a class sweep was UNFINISHED (`!sc.done`):
//    - If that class itself admitted, reset ONLY the admitted caller(s) and rebuild active queues
//      in fresh rotated callerOrder while keeping already-completed blocked callers done and
//      unfinished per-participant cursors intact!
//    - If ONLY the OTHER class admitted, update rolled-back / pre-batch-failed entries in-place
//      in strict O(|rolledBack| + |preBatchFailed|) WITHOUT clearing `sc.reconciledKey` so an
//      unchanged 10k-caller sibling backlog stays O(1) on the next tick!
export function reconcileClassScanAfterAdmit(
  scan: ClassScanState,
  ro: FairCallerGroup[],
  rw: FairCallerGroup[],
  pulled: PulledCandidate[],
  admittedTaskIds: Set<string>,
  hitCapacityLimit: boolean,
  memorySkipped: BackfillPriority[] = [],
  nextSnapshotKeys?: { ro?: string; rw?: string },
) {
  if (!admittedTaskIds.size) return

  let firstAdmittedIdx = -1
  let lastAdmittedIdx = -1
  const admittedCallers: Record<AccessClass, Set<string>> = { ro: new Set(), rw: new Set() }
  const admittedRuns = new Set<string>()
  const admittedRunsByCaller = new Map<string, Set<string>>()
  for (let i = 0; i < pulled.length; i++) {
    const p = pulled[i]
    if (admittedTaskIds.has(p.item.task.id)) {
      if (firstAdmittedIdx < 0) firstAdmittedIdx = i
      lastAdmittedIdx = i
      admittedCallers[p.item.access].add(p.callerKey)
      const cKey = `${p.item.access}:${p.callerKey}`
      admittedRuns.add(`${cKey}:${p.runKey}`)
      let rSet = admittedRunsByCaller.get(cKey)
      if (!rSet) {
        rSet = new Set()
        admittedRunsByCaller.set(cKey, rSet)
      }
      rSet.add(p.runKey)
    }
  }

  const rolledBackClass: Record<AccessClass, boolean> = { ro: false, rw: false }
  const preBatchFailedCallers: Record<AccessClass, Set<string>> = { ro: new Set(), rw: new Set() }
  const preBatchFailedTaskIds = new Set<string>()
  const backfilledCallers: Record<AccessClass, string[]> = { ro: [], rw: [] }
  const backfilledSeen: Record<AccessClass, Set<string>> = { ro: new Set(), rw: new Set() }
  const prioCallers: Record<AccessClass, string[]> = { ro: [], rw: [] }
  const prioCallerSeen: Record<AccessClass, Set<string>> = { ro: new Set(), rw: new Set() }
  const prioRunsByCaller = new Map<string, string[]>()
  const prioRunSeen = new Set<string>()
  const newlyBackfilled: BackfillPriority[] = []
  const newlyBackfilledIds = new Set<string>()

  // Roll back ONLY post-first-admit unadmitted candidates (`i > firstAdmittedIdx`):
  // - Candidates at `firstAdmittedIdx < i < lastAdmittedIdx` were BACKFILLED AROUND by a smaller
  //   later job -> elevate to persistent `scan.backfillQueue` AND Tier 0 (`backfilledCallers`) so
  //   they survive any intervening 0-memory/partial sweeps and get index 0 at full batch headroom!
  // - Candidates at `i > lastAdmittedIdx` were untried after capacity filled -> Tier 1
  //   (`prioritizedCallers` / `prioritizedRuns`) in exact pulled FIFO order.
  // - Candidates at `i < firstAdmittedIdx` ALREADY failed at full batch start before ANY admission
  //   occurred -> NEVER roll back their run cursor `rp.offset`, remove them from `backfillQueue`
  //   (preventing livelock), and demote their caller behind unvisited/reopened callers!
  let admittedPulledCount = 0
  for (let i = 0; i < pulled.length; i++) {
    if (admittedTaskIds.has(pulled[i].item.task.id)) admittedPulledCount++
  }
  const hasUnadmitted = lastAdmittedIdx >= 0 && admittedPulledCount < pulled.length
  if (hasUnadmitted || (hitCapacityLimit && lastAdmittedIdx >= 0)) {
    for (let i = 0; i < pulled.length; i++) {
      const p = pulled[i]
      if (admittedTaskIds.has(p.item.task.id)) continue
      if (i < firstAdmittedIdx) {
        preBatchFailedTaskIds.add(p.item.task.id)
        if (!admittedCallers[p.item.access].has(p.callerKey)) {
          preBatchFailedCallers[p.item.access].add(p.callerKey)
        }
        continue
      }
      if (i < lastAdmittedIdx) {
        if (!newlyBackfilledIds.has(p.item.task.id)) {
          newlyBackfilledIds.add(p.item.task.id)
          newlyBackfilled.push({
            cls: p.item.access,
            callerKey: p.callerKey,
            runKey: p.runKey,
            taskId: p.item.task.id,
            itemIndex: p.itemIndex,
          })
        }
        if (!backfilledSeen[p.item.access].has(p.callerKey)) {
          backfilledSeen[p.item.access].add(p.callerKey)
          backfilledCallers[p.item.access].push(p.callerKey)
        }
      }
      if (!prioCallerSeen[p.item.access].has(p.callerKey)) {
        prioCallerSeen[p.item.access].add(p.callerKey)
        prioCallers[p.item.access].push(p.callerKey)
      }
      const cKey = `${p.item.access}:${p.callerKey}`
      const rKey = `${cKey}:${p.runKey}`
      if (!prioRunSeen.has(rKey)) {
        prioRunSeen.add(rKey)
        let list = prioRunsByCaller.get(cKey)
        if (!list) {
          list = []
          prioRunsByCaller.set(cKey, list)
        }
        list.push(p.runKey)
      }
    }
    for (let i = pulled.length - 1; i > firstAdmittedIdx; i--) {
      const p = pulled[i]
      if (admittedTaskIds.has(p.item.task.id)) continue
      const sc = scan[p.item.access]
      const cp = sc.callers.get(p.callerKey)
      if (!cp) continue
      const rp = cp.runs.get(p.runKey)
      if (rp) {
        rp.offset = Math.min(rp.offset, p.itemIndex)
        if (rp.done) {
          rp.done = false
          cp.doneRuns = Math.max(0, cp.doneRuns - 1)
        }
      }
      if (cp.done) {
        cp.done = false
        sc.doneCallers = Math.max(0, sc.doneCallers - 1)
      }
      sc.done = false
      rolledBackClass[p.item.access] = true
    }
  }

  // Update persistent `scan.backfillQueue`: drop admitted or pre-batch-failed tasks, preserve
  // existing live backfills FIRST (oldest-first so a burst of 64 newly skipped candidates can
  // NEVER evict an older live candidate!), append newly backfilled and memory-bypassed
  // candidates (e.g. a large reader that arrived after memory saturation and was bypassed by
  // smaller tasks!), and strictly bound length to `MAX_BACKFILL_QUEUE` (64).
  if (scan.backfillQueue.length > 0 || newlyBackfilled.length > 0 || memorySkipped.length > 0) {
    const nextBackfill: BackfillPriority[] = []
    const seenIds = new Set<string>()
    for (const bp of scan.backfillQueue) {
      if (admittedTaskIds.has(bp.taskId) || preBatchFailedTaskIds.has(bp.taskId)) continue
      if (seenIds.has(bp.taskId)) continue
      seenIds.add(bp.taskId)
      nextBackfill.push(bp)
      if (nextBackfill.length >= MAX_BACKFILL_QUEUE) break
    }
    for (const bp of [...memorySkipped, ...newlyBackfilled]) {
      if (nextBackfill.length >= MAX_BACKFILL_QUEUE) break
      if (admittedTaskIds.has(bp.taskId) || preBatchFailedTaskIds.has(bp.taskId)) continue
      if (seenIds.has(bp.taskId)) continue
      seenIds.add(bp.taskId)
      nextBackfill.push(bp)
    }
    scan.backfillQueue = nextBackfill
    if (scan.backfillQueue.length === 0) scan.backfillProbeCursor = 0
    else scan.backfillProbeCursor = scan.backfillProbeCursor % scan.backfillQueue.length
  }

  for (const cls of ['ro', 'rw'] as const) {
    const sc = scan[cls]
    const callers = cls === 'ro' ? ro : rw
    if (sc.done) {
      // Class had completed its full sweep (with no post-first-admit rollback): reopen ALL
      // callers/runs, demoting any caller that just failed at full batch start (`i < firstAdmittedIdx`).
      sc.done = false
      sc.doneCallers = 0
      sc.doneCallerList = []
      sc.reconciledKey = undefined
      if (preBatchFailedCallers[cls].size > 0) {
        sc.demotedCallers = new Set(preBatchFailedCallers[cls])
      }
      for (const cp of sc.callers.values()) {
        cp.done = false
        cp.doneRuns = 0
        cp.doneRunList = []
        for (const rp of cp.runs.values()) {
          rp.offset = 0
          rp.done = false
        }
      }
      continue
    }
    if (admittedCallers[cls].size > 0) {
      // Fast O(|admitted| + |doneCallerList| + |rolledBack|) in-place patch when caller indices
      // stayed stable (`nextSnapshotKeys[cls]` provided), avoiding O(10k) full rebuilds on every
      // single same-class admission!
      const nextKey = nextSnapshotKeys?.[cls]
      let patchedInPlace =
        nextKey !== undefined && sc.callerIdxByKey.size === callers.length
      const promoteCallerIndices: number[] = []
      const promotedKeys = new Set<string>()
      const orderedPromoteKeys = [...backfilledCallers[cls], ...prioCallers[cls]]
      if (patchedInPlace) {
        for (const ck of admittedCallers[cls]) {
          const cIdx = sc.callerIdxByKey.get(ck)
          if (cIdx === undefined || callers[cIdx]?.callerKey !== ck || !sc.callers.has(ck)) {
            patchedInPlace = false
            break
          }
        }
      }
      if (patchedInPlace) {
        for (const ck of orderedPromoteKeys) {
          if (promotedKeys.has(ck)) continue
          const cIdx = sc.callerIdxByKey.get(ck)
          const caller = cIdx !== undefined ? callers[cIdx] : undefined
          const cp = sc.callers.get(ck)
          if (cIdx === undefined || !caller || caller.callerKey !== ck || !cp) {
            patchedInPlace = false
            break
          }
          promotedKeys.add(ck)
          promoteCallerIndices.push(cIdx)
        }
      }
      if (patchedInPlace) {
        // 1. Reopen ONLY previously completed callers visited during this sweep (`doneCallerList`)
        // using ONLY their `doneRunList` (O(|doneRunList|), NEVER iterating drained empty run
        // shells!), placing reopened callers behind unvisited callers and ahead of demoted callers!
        const prevDone = sc.doneCallerList
        sc.doneCallerList = []
        const seenReopened = new Set<number>()
        for (const cIdx of prevDone) {
          if (seenReopened.has(cIdx)) continue
          seenReopened.add(cIdx)
          const caller = callers[cIdx]
          if (!caller || admittedCallers[cls].has(caller.callerKey)) continue
          const cp = sc.callers.get(caller.callerKey)
          if (!cp) continue
          const prevRuns = cp.doneRunList
          cp.doneRunList = []
          const seenRuns = new Set<number>()
          for (const rIdx of prevRuns) {
            if (seenRuns.has(rIdx)) continue
            seenRuns.add(rIdx)
            const run = caller.runs[rIdx]
            const rp = run ? cp.runs.get(run.runKey) : undefined
            const rLen = run ? runLen(run) : 0
            if (!run || !rp || !rp.done || rLen === 0) continue
            rp.offset = runStart(run)
            rp.done = false
            rp.headId = runFirst(run)?.task.id
            rp.lastLen = rLen
            rp.inFrontRun = false
            cp.doneRuns = Math.max(0, cp.doneRuns - 1)
            if (!rp.inRunQueue && !rp.inFrontRun) {
              cp.runQueue.push(rIdx)
              rp.inRunQueue = true
            }
          }
          if (cp.done && liveRunCount(cp) > 0) {
            cp.done = false
            sc.doneCallers = Math.max(0, sc.doneCallers - 1)
            if (!cp.inActive && !cp.inFront) {
              sc.activeQueue.push(cIdx)
              cp.inActive = true
            }
          }
        }
        // 2. Reset ONLY the admitted callers' touched runs (`doneRunList` + `admittedRunsByCaller`,
        // NEVER iterating all `caller.runs.length` runs!) and restore any rolled-back runs for the
        // caller BEFORE evaluating `liveRunCount(cp) <= 0` so a caller with remaining rolled-back
        // runs (e.g. `[A1, A2]` after admitting `A1`) is NEVER mistakenly marked `cp.done = true`!
        for (const ck of admittedCallers[cls]) {
          const cIdx = sc.callerIdxByKey.get(ck)!
          const caller = callers[cIdx]
          const cp = sc.callers.get(ck)!
          const cKey = `${cls}:${ck}`
          const admRuns = admittedRunsByCaller.get(cKey)
          const prevDoneRuns = cp.doneRunList
          cp.doneRunList = []
          const seenRunIndices = new Set<number>()
          const touchRun = (rIdx: number, wasAdmittedRun: boolean) => {
            if (seenRunIndices.has(rIdx)) return
            seenRunIndices.add(rIdx)
            const run = caller.runs[rIdx]
            if (!run) return
            const rp = cp.runs.get(run.runKey)
            if (!rp) return
            const rLen = runLen(run)
            if (rLen === 0) {
              if (!rp.done) {
                rp.done = true
                cp.doneRuns++
              }
              rp.offset = 0
              rp.headId = undefined
              rp.lastLen = 0
              removeRunFromQueues(cp, rIdx, rp)
            } else if (wasAdmittedRun || rp.done) {
              if (rp.done) {
                rp.done = false
                cp.doneRuns = Math.max(0, cp.doneRuns - 1)
              }
              rp.offset = runStart(run)
              rp.headId = runFirst(run)?.task.id
              rp.lastLen = rLen
              demoteRunInPlace(cp, rIdx, rp, true)
            }
          }
          if (admRuns) {
            for (const rk of admRuns) {
              const rIdx = cp.runIdxByKey.get(rk)
              if (rIdx !== undefined && caller.runs[rIdx]?.runKey === rk) touchRun(rIdx, true)
            }
          }
          for (const rIdx of prevDoneRuns) {
            const run = caller.runs[rIdx]
            if (!run) continue
            touchRun(rIdx, Boolean(admRuns?.has(run.runKey)))
          }
          // Restore unserved rolled-back runs for this caller BEFORE checking `liveRunCount(cp)`.
          const prioRuns = prioRunsByCaller.get(cKey)
          if (prioRuns?.length) {
            const runIndices: number[] = []
            for (const rk of prioRuns) {
              if (admRuns?.has(rk)) continue
              const rIdx = cp.runIdxByKey.get(rk)
              if (rIdx !== undefined && caller.runs[rIdx]?.runKey === rk) runIndices.push(rIdx)
            }
            prependFrontRuns(cp, runIndices, caller.runs)
          }
          if (liveRunCount(cp) <= 0) {
            if (!cp.done) {
              cp.done = true
              sc.doneCallers++
            }
            removeCallerFromQueues(sc, cIdx, cp)
          } else {
            if (cp.done) {
              cp.done = false
              sc.doneCallers = Math.max(0, sc.doneCallers - 1)
            }
            demoteCallerInPlace(sc, cIdx, cp, true)
          }
        }
        // 3. Promote any backfilled / rolled-back callers & runs in O(|rolledBack|):
        const nonDemotedPromote: number[] = []
        const demotedPromote: number[] = []
        for (const ck of orderedPromoteKeys) {
          const cIdx = sc.callerIdxByKey.get(ck)!
          const caller = callers[cIdx]
          const cp = sc.callers.get(ck)!
          if (!admittedCallers[cls].has(ck)) {
            const prioRuns = prioRunsByCaller.get(`${cls}:${ck}`)
            if (prioRuns?.length) {
              const runIndices: number[] = []
              for (const rk of prioRuns) {
                const rIdx = cp.runIdxByKey.get(rk)
                if (rIdx !== undefined && caller.runs[rIdx]?.runKey === rk) runIndices.push(rIdx)
              }
              prependFrontRuns(cp, runIndices, caller.runs)
            }
          }
          if (liveRunCount(cp) > 0 && cp.done) {
            cp.done = false
            sc.doneCallers = Math.max(0, sc.doneCallers - 1)
          }
          const isBackfilled = backfilledSeen[cls].has(ck)
          const isDemoted = admittedCallers[cls].has(ck) || preBatchFailedCallers[cls].has(ck)
          if (isBackfilled || !isDemoted) nonDemotedPromote.push(cIdx)
          else demotedPromote.push(cIdx)
        }
        prependFrontCallers(sc, nonDemotedPromote, callers)
        for (const cIdx of demotedPromote) {
          const cp = sc.callers.get(callers[cIdx].callerKey)
          if (cp && !cp.done && liveRunCount(cp) > 0) demoteCallerInPlace(sc, cIdx, cp, false)
        }
        for (const ck of preBatchFailedCallers[cls]) {
          if (promotedKeys.has(ck) || admittedCallers[cls].has(ck)) continue
          const cIdx = sc.callerIdxByKey.get(ck)
          const cp = sc.callers.get(ck)
          if (cIdx !== undefined && cp && !cp.done) demoteCallerInPlace(sc, cIdx, cp, true)
        }
        sc.done = liveCallerCount(sc) <= 0
        sc.reconciledKey = nextKey
        continue
      }
      // Fallback full rebuild path (when snapshot structure changed externally or no nextKey given):
      if (backfilledCallers[cls].length) sc.backfilledCallers = backfilledCallers[cls]
      if (prioCallers[cls].length) sc.prioritizedCallers = prioCallers[cls]
      for (const [cKey, runs] of prioRunsByCaller) {
        if (!cKey.startsWith(cls + ':')) continue
        const cp = sc.callers.get(cKey.slice(cls.length + 1))
        if (cp) cp.prioritizedRuns = runs
      }
      sc.reconciledKey = undefined
      sc.demotedCallers = new Set([...admittedCallers[cls], ...preBatchFailedCallers[cls]])
      for (const [callerKey, cp] of sc.callers) {
        if (admittedCallers[cls].has(callerKey)) {
          if (cp.done) {
            cp.done = false
            sc.doneCallers = Math.max(0, sc.doneCallers - 1)
          }
          for (const [runKey, rp] of cp.runs) {
            if (rp.done || admittedRuns.has(`${cls}:${callerKey}:${runKey}`)) {
              rp.offset = 0
              if (rp.done) {
                rp.done = false
                cp.doneRuns = Math.max(0, cp.doneRuns - 1)
              }
            }
          }
        } else if (cp.done) {
          cp.done = false
          sc.doneCallers = Math.max(0, sc.doneCallers - 1)
          cp.doneRuns = 0
          for (const rp of cp.runs.values()) {
            rp.offset = 0
            rp.done = false
          }
        } else if (cp.doneRuns > 0) {
          cp.doneRuns = 0
          for (const rp of cp.runs.values()) {
            if (rp.done) {
              rp.offset = 0
              rp.done = false
            }
          }
        }
      }
    } else if (rolledBackClass[cls] || preBatchFailedCallers[cls].size > 0) {
      // Sibling-only admission on an unfinished sweep: update rolled-back & pre-batch-failed
      // callers/runs IN-PLACE in strict O(|rolledBack| + |preBatchFailed|) and KEEP
      // `sc.reconciledKey` intact so an unchanged 10k-caller backlog hits the O(1) fast path!
      let canPatchInPlace = sc.callerIdxByKey.size === callers.length
      const promoteCallerIndices: number[] = []
      const promotedKeys = new Set<string>()
      const orderedPromoteKeys = [...backfilledCallers[cls], ...prioCallers[cls]]
      if (canPatchInPlace) {
        for (const ck of orderedPromoteKeys) {
          if (promotedKeys.has(ck)) continue
          const cIdx = sc.callerIdxByKey.get(ck)
          const caller = cIdx !== undefined ? callers[cIdx] : undefined
          const cp = sc.callers.get(ck)
          if (cIdx === undefined || !caller || caller.callerKey !== ck || !cp) {
            canPatchInPlace = false
            break
          }
          promotedKeys.add(ck)
          promoteCallerIndices.push(cIdx)
          const prioRuns = prioRunsByCaller.get(`${cls}:${ck}`)
          if (prioRuns?.length) {
            const runIndices: number[] = []
            for (const rk of prioRuns) {
              const rIdx = cp.runIdxByKey.get(rk)
              if (rIdx === undefined || caller.runs[rIdx]?.runKey !== rk) {
                canPatchInPlace = false
                break
              }
              runIndices.push(rIdx)
            }
            if (!canPatchInPlace) break
            prependFrontRuns(cp, runIndices, caller.runs)
          }
        }
      }
      if (canPatchInPlace) {
        prependFrontCallers(sc, promoteCallerIndices, callers)
        for (const ck of preBatchFailedCallers[cls]) {
          if (promotedKeys.has(ck)) continue
          const cIdx = sc.callerIdxByKey.get(ck)
          const cp = sc.callers.get(ck)
          if (cIdx === undefined || callers[cIdx]?.callerKey !== ck || !cp) {
            canPatchInPlace = false
            break
          }
          demoteCallerInPlace(sc, cIdx, cp)
        }
      }
      if (!canPatchInPlace) {
        if (backfilledCallers[cls].length) sc.backfilledCallers = backfilledCallers[cls]
        if (prioCallers[cls].length) sc.prioritizedCallers = prioCallers[cls]
        for (const [cKey, runs] of prioRunsByCaller) {
          if (!cKey.startsWith(cls + ':')) continue
          const cp = sc.callers.get(cKey.slice(cls.length + 1))
          if (cp) cp.prioritizedRuns = runs
        }
        sc.reconciledKey = undefined
        if (preBatchFailedCallers[cls].size > 0) {
          sc.demotedCallers = new Set(preBatchFailedCallers[cls])
        }
      }
    }
  }
}

export type ScanState = {
  cursor: number
  sweepScanned: number
  headId?: string
}

// Bounded fair sliding scan (P1-06): resets cursor after successful admission (so fair reordering
// starts cleanly at index 0 next tick) and when the queue head changes, while preserving sweep
// continuation across unsuccessful scans on a stable backlog.
export function admitWithSlidingScan(
  pending: Task[],
  count: number,
  state: ScanState,
  canConsider: (t: Task) => 'ok' | 'skip',
  prepare: (t: Task) => { task: string; work: WorkspaceLease; facts?: RepoFacts } | undefined,
  admitBatch: (
    batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[],
    remaining: number,
  ) => number,
): { admitted: number; continueSweep: boolean } {
  const n = pending.length
  if (n === 0 || count <= 0) {
    state.cursor = 0
    state.sweepScanned = 0
    state.headId = undefined
    return { admitted: 0, continueSweep: false }
  }
  if (state.headId !== pending[0].id) {
    state.cursor = 0
    state.sweepScanned = 0
    state.headId = pending[0].id
  }
  const chunkCandidates = Math.min(n, Math.max(32, count * 4))
  const tickInspectBudget = Math.min(n, Math.max(256, count * 8))
  let totalAdmitted = 0
  let totalInspected = 0

  while (totalAdmitted < count && totalInspected < tickInspectBudget) {
    const start = state.cursor % n
    const batch: { task: string; work: WorkspaceLease; facts?: RepoFacts }[] = []
    let inspectedThisChunk = 0
    const remainingBudget = tickInspectBudget - totalInspected
    while (inspectedThisChunk < remainingBudget && batch.length < chunkCandidates) {
      const t = pending[(start + inspectedThisChunk) % n]
      inspectedThisChunk++
      if (canConsider(t) === 'skip') continue
      const item = prepare(t)
      if (item) batch.push(item)
    }
    totalInspected += inspectedThisChunk
    state.sweepScanned += inspectedThisChunk
    state.cursor = state.sweepScanned >= n ? 0 : (start + inspectedThisChunk) % n
    if (batch.length) {
      const got = admitBatch(batch, count - totalAdmitted)
      totalAdmitted += got
      if (got > 0) state.sweepScanned = 0
    }
    if (state.sweepScanned >= n) {
      state.cursor = 0
      state.sweepScanned = 0
      return { admitted: totalAdmitted, continueSweep: false }
    }
  }
  if (totalAdmitted > 0) {
    state.cursor = 0
    state.sweepScanned = 0
    state.headId = undefined
  }
  return {
    admitted: totalAdmitted,
    continueSweep: totalAdmitted === 0 && state.sweepScanned > 0 && state.sweepScanned < n,
  }
}

export type AgeNode = {
  item: FairPendingItem
  seq: number
  height: number
  left?: AgeNode
  right?: AgeNode
  parent?: AgeNode
  prev?: AgeNode
  next?: AgeNode
}

export type PendingClassCache = {
  key: string
  dbVer: string
  fairVer: number
  groups: FairCallerGroup[]
  callerIdxByKey: Map<string, number>
  runIdxByCaller: Map<string, Map<string, number>>
  totalRunShells: number
  count: number
  ageRoot?: AgeNode
  ageSeq: number
  ageHead?: AgeNode
  ageTail?: AgeNode
  ageNodeById: Map<string, AgeNode>
  locById: Map<string, PulledCandidate>
}

export type AgeProbeCursors = {
  cursorTaskId?: string
  recheckTaskId?: string
  pinnedId?: string
  pinnedInHead: boolean
  fairCallerCursor?: string
  fairRunItemCursor?: Map<string, number>
}

export function createAgeProbeCursors(): AgeProbeCursors {
  return { pinnedInHead: false }
}

function cmpAgeKeys(aWaiting: number, aSeq: number, bWaiting: number, bSeq: number): number {
  return aWaiting !== bWaiting ? aWaiting - bWaiting : aSeq - bSeq
}

function cmpAgeNodes(a: AgeNode, b: AgeNode): number {
  return cmpAgeKeys(a.item.waitingSince, a.seq, b.item.waitingSince, b.seq)
}

function nodeHeight(n?: AgeNode): number {
  return n ? n.height : 0
}

function updateHeight(n: AgeNode) {
  n.height = 1 + Math.max(nodeHeight(n.left), nodeHeight(n.right))
}

function replaceChild(
  cache: PendingClassCache,
  parent: AgeNode | undefined,
  oldChild: AgeNode,
  newChild: AgeNode | undefined,
) {
  if (!parent) cache.ageRoot = newChild
  else if (parent.left === oldChild) parent.left = newChild
  else parent.right = newChild
  if (newChild) newChild.parent = parent
}

function rotateLeft(cache: PendingClassCache, x: AgeNode): AgeNode {
  const y = x.right!
  const yLeft = y.left
  replaceChild(cache, x.parent, x, y)
  y.left = x
  x.parent = y
  x.right = yLeft
  if (yLeft) yLeft.parent = x
  updateHeight(x)
  updateHeight(y)
  return y
}

function rotateRight(cache: PendingClassCache, y: AgeNode): AgeNode {
  const x = y.left!
  const xRight = x.right
  replaceChild(cache, y.parent, y, x)
  x.right = y
  y.parent = x
  y.left = xRight
  if (xRight) xRight.parent = y
  updateHeight(y)
  updateHeight(x)
  return x
}

function rebalanceUp(cache: PendingClassCache, start?: AgeNode) {
  let cur = start
  while (cur) {
    updateHeight(cur)
    const bf = nodeHeight(cur.left) - nodeHeight(cur.right)
    if (bf > 1) {
      if (nodeHeight(cur.left?.right) > nodeHeight(cur.left?.left)) {
        rotateLeft(cache, cur.left!)
      }
      cur = rotateRight(cache, cur)
    } else if (bf < -1) {
      if (nodeHeight(cur.right?.left) > nodeHeight(cur.right?.right)) {
        rotateRight(cache, cur.right!)
      }
      cur = rotateLeft(cache, cur)
    }
    cur = cur.parent
  }
}

export function ageTreeHeight(cache: PendingClassCache): number {
  return nodeHeight(cache.ageRoot)
}

// Strict worst-case O(log N) insertion into the threaded AVL age index (keeping doubly-linked
// `prev`/`next`/`ageHead`/`ageTail` pointers exact in O(1) without touching them during rotations).
export function insertAgeNode(cache: PendingClassCache, item: FairPendingItem): AgeNode {
  const existing = cache.ageNodeById.get(item.task.id)
  if (existing) return existing
  const seq = cache.ageSeq++
  const node: AgeNode = { item, seq, height: 1 }
  if (!cache.ageRoot) {
    cache.ageRoot = node
    cache.ageHead = node
    cache.ageTail = node
    cache.ageNodeById.set(item.task.id, node)
    return node
  }
  let cur = cache.ageRoot
  let parent = cur
  let goLeft = false
  while (cur) {
    parent = cur
    if (cmpAgeKeys(item.waitingSince, seq, cur.item.waitingSince, cur.seq) < 0) {
      goLeft = true
      if (!cur.left) break
      cur = cur.left
    } else {
      goLeft = false
      if (!cur.right) break
      cur = cur.right
    }
  }
  node.parent = parent
  if (goLeft) {
    parent.left = node
    const pred = parent.prev
    node.prev = pred
    node.next = parent
    parent.prev = node
    if (pred) pred.next = node
    else cache.ageHead = node
  } else {
    parent.right = node
    const succ = parent.next
    node.prev = parent
    node.next = succ
    parent.next = node
    if (succ) succ.prev = node
    else cache.ageTail = node
  }
  cache.ageNodeById.set(item.task.id, node)
  rebalanceUp(cache, parent)
  return node
}

// Build a per-class pending cache with O(1) caller/run lookup, O(1) FIFO run-head advancement,
// AND a threaded AVL age index (sorting `flat` is O(N log N); constructing the balanced AVL tree
// and doubly-linked `prev`/`next` list from the sorted array is strict O(N); subsequent
// `insertAgeNode` and `unlinkAgeNode` operations are strict worst-case O(log N)!).
export function buildPendingClassCache(
  key: string,
  groups: FairCallerGroup[],
  dbVer = '',
  fairVer = 0,
  cursors?: AgeProbeCursors,
): PendingClassCache {
  const flat: FairPendingItem[] = []
  const locById = new Map<string, PulledCandidate>()
  const callerIdxByKey = new Map<string, number>()
  const runIdxByCaller = new Map<string, Map<string, number>>()
  const liveRunKeys = cursors?.fairRunItemCursor?.size ? new Set<string>() : undefined
  let totalRunShells = 0
  for (let cIdx = 0; cIdx < groups.length; cIdx++) {
    const c = groups[cIdx]
    callerIdxByKey.set(c.callerKey, cIdx)
    const rMap = new Map<string, number>()
    runIdxByCaller.set(c.callerKey, rMap)
    totalRunShells += c.runs.length
    for (let rIdx = 0; rIdx < c.runs.length; rIdx++) {
      const r = c.runs[rIdx]
      rMap.set(r.runKey, rIdx)
      const rStart = runStart(r)
      if (liveRunKeys && rStart < r.items.length) liveRunKeys.add(r.runKey)
      for (let idx = rStart; idx < r.items.length; idx++) {
        const item = r.items[idx]
        flat.push(item)
        locById.set(item.task.id, {
          item,
          callerKey: c.callerKey,
          runKey: r.runKey,
          itemIndex: idx,
        })
      }
    }
  }
  if (cursors) {
    if (flat.length === 0) {
      cursors.fairRunItemCursor?.clear()
      cursors.fairCallerCursor = undefined
    } else if (cursors.fairRunItemCursor?.size && liveRunKeys) {
      for (const rk of [...cursors.fairRunItemCursor.keys()]) {
        if (!liveRunKeys.has(rk)) cursors.fairRunItemCursor.delete(rk)
      }
    }
  }
  flat.sort((a, b) => a.waitingSince - b.waitingSince)
  const nodes: AgeNode[] = new Array(flat.length)
  const ageNodeById = new Map<string, AgeNode>()
  for (let i = 0; i < flat.length; i++) {
    const node: AgeNode = { item: flat[i], seq: i, height: 1 }
    if (i > 0) {
      node.prev = nodes[i - 1]
      nodes[i - 1].next = node
    }
    nodes[i] = node
    ageNodeById.set(flat[i].task.id, node)
  }
  const buildBalanced = (lo: number, hi: number, parent?: AgeNode): AgeNode | undefined => {
    if (lo > hi) return undefined
    const mid = (lo + hi) >>> 1
    const node = nodes[mid]
    node.parent = parent
    node.left = buildBalanced(lo, mid - 1, node)
    node.right = buildBalanced(mid + 1, hi, node)
    updateHeight(node)
    return node
  }
  const ageRoot = buildBalanced(0, nodes.length - 1)
  return {
    key,
    dbVer,
    fairVer,
    groups,
    callerIdxByKey,
    runIdxByCaller,
    totalRunShells,
    count: flat.length,
    ageRoot,
    ageSeq: flat.length,
    ageHead: nodes[0],
    ageTail: nodes.length ? nodes[nodes.length - 1] : undefined,
    ageNodeById,
    locById,
  }
}

// Strict worst-case O(log N) deletion from the threaded AVL age index (O(1) lookup via Map +
// O(1) doubly-linked unlink + O(1) structural swap with `node.next` when 2 children + O(log N)
// AVL rebalance).
export function unlinkAgeNode(
  cache: PendingClassCache,
  taskId: string,
  cursors?: AgeProbeCursors,
) {
  const node = cache.ageNodeById.get(taskId)
  if (!node) return
  if (cursors) {
    if (cursors.cursorTaskId === taskId) cursors.cursorTaskId = node.next?.item.task.id
    if (cursors.recheckTaskId === taskId) cursors.recheckTaskId = node.next?.item.task.id
  }
  // If `node` has two children, swap its structural AVL position with its in-order successor
  // `succ = node.next` (which sits in `node.right` and has `succ.left === undefined`), leaving
  // all `prev`/`next` pointers and `ageNodeById` object identities intact!
  if (node.left && node.right) {
    const succ = node.next!
    const nodeParent = node.parent
    const nodeLeft = node.left
    const nodeRight = node.right
    const nodeH = node.height
    const succParent = succ.parent
    const succRight = succ.right
    const succH = succ.height
    if (succParent === node) {
      replaceChild(cache, nodeParent, node, succ)
      succ.left = nodeLeft
      nodeLeft.parent = succ
      succ.right = node
      node.parent = succ
      node.left = undefined
      node.right = succRight
      if (succRight) succRight.parent = node
      succ.height = nodeH
      node.height = succH
    } else {
      replaceChild(cache, nodeParent, node, succ)
      succ.left = nodeLeft
      nodeLeft.parent = succ
      succ.right = nodeRight
      nodeRight.parent = succ
      succParent!.left = node
      node.parent = succParent
      node.left = undefined
      node.right = succRight
      if (succRight) succRight.parent = node
      succ.height = nodeH
      node.height = succH
    }
  }
  const child = node.left ?? node.right
  const rebalStart = node.parent
  replaceChild(cache, rebalStart, node, child)
  node.left = undefined
  node.right = undefined
  node.parent = undefined
  if (node.prev) node.prev.next = node.next
  else cache.ageHead = node.next
  if (node.next) node.next.prev = node.prev
  else cache.ageTail = node.prev
  node.prev = undefined
  node.next = undefined
  cache.ageNodeById.delete(taskId)
  rebalanceUp(cache, rebalStart)
}

export function advanceAgedCursorsOnAdmit(
  cache: PendingClassCache,
  cursors: AgeProbeCursors,
  admittedTaskIds: Set<string>,
) {
  if (cursors.pinnedId && admittedTaskIds.has(cursors.pinnedId)) {
    cursors.pinnedId = undefined
    cursors.pinnedInHead = false
  }
  if (cursors.cursorTaskId && admittedTaskIds.has(cursors.cursorTaskId)) {
    let cur = cache.ageNodeById.get(cursors.cursorTaskId)?.next
    while (cur && admittedTaskIds.has(cur.item.task.id)) cur = cur.next
    cursors.cursorTaskId = cur?.item.task.id
  }
  if (cursors.recheckTaskId && admittedTaskIds.has(cursors.recheckTaskId)) {
    let cur = cache.ageNodeById.get(cursors.recheckTaskId)?.next
    while (cur && admittedTaskIds.has(cur.item.task.id)) cur = cur.next
    cursors.recheckTaskId = cur?.item.task.id
  }
}

export function unpinFailedAgedCandidate(
  cache: PendingClassCache,
  cursors: AgeProbeCursors,
  taskId: string,
) {
  if (cursors.pinnedId !== taskId) return
  const wasHead = cursors.pinnedInHead
  cursors.pinnedId = undefined
  cursors.pinnedInHead = false
  const node = cache.ageNodeById.get(taskId)
  const nextId = node?.next?.item.task.id
  if (wasHead) {
    const cursorNode = cursors.cursorTaskId ? cache.ageNodeById.get(cursors.cursorTaskId) : undefined
    if (node?.next && cursorNode && cmpAgeNodes(node.next, cursorNode) < 0) {
      cursors.recheckTaskId = node.next.item.task.id
    } else {
      cursors.recheckTaskId = cache.ageHead?.item.task.id
    }
  } else {
    cursors.cursorTaskId = nextId ?? cache.ageHead?.item.task.id
  }
}

export function hasAgedPending(cache: PendingClassCache, agedCutoff: number): boolean {
  return Boolean(cache.ageHead && cache.ageHead.item.waitingSince <= agedCutoff)
}

type RunRemovalResult =
  | { ok: false }
  | {
      ok: true
      access: AccessClass
      callerKey: string
      runKey: string
      pos: number
      mode: 'head' | 'shiftRight' | 'spliceLeft'
      run: FairRunGroup
    }

function removeTaskFromRunCache(
  cache: PendingClassCache,
  tid: string,
  cursors?: AgeProbeCursors,
): RunRemovalResult {
  const loc = cache.locById.get(tid)
  if (!loc) return { ok: false }
  const cIdx = cache.callerIdxByKey.get(loc.callerKey)
  if (cIdx === undefined) return { ok: false }
  const rIdx = cache.runIdxByCaller.get(loc.callerKey)?.get(loc.runKey)
  if (rIdx === undefined) return { ok: false }
  const caller = cache.groups[cIdx]
  const run = caller?.runs[rIdx]
  if (!run) return { ok: false }
  const head = runStart(run)
  let pos = -1
  if (loc.itemIndex >= head && loc.itemIndex < run.items.length && run.items[loc.itemIndex]?.task.id === tid) {
    pos = loc.itemIndex
  } else {
    for (let i = head; i < run.items.length; i++) {
      if (run.items[i].task.id === tid) {
        pos = i
        break
      }
    }
  }
  if (pos < 0) return { ok: false }
  let mode: 'head' | 'shiftRight' | 'spliceLeft'
  // O(1) FIFO head removal: ZERO array shifts and ZERO `locById` index rewrites!
  if (pos === head) {
    mode = 'head'
    const nextHead = head + 1
    if (nextHead >= run.items.length) {
      run.items.length = 0
      run.head = 0
    } else {
      run.head = nextHead
    }
  } else if (pos - head <= 64) {
    mode = 'shiftRight'
    for (let i = pos; i > head; i--) {
      const shifted = run.items[i - 1]
      run.items[i] = shifted
      const sLoc = cache.locById.get(shifted.task.id)
      if (sLoc) sLoc.itemIndex = i
    }
    run.head = head + 1
  } else {
    // Bounded to a single run (`maxNodes <= 256`): splice ONLY this run in place rather than
    // returning `false` and triggering an O(N) global cache rebuild across unrelated runs!
    mode = 'spliceLeft'
    run.items.splice(pos, 1)
    for (let i = pos; i < run.items.length; i++) {
      const remLoc = cache.locById.get(run.items[i].task.id)
      if (remLoc) remLoc.itemIndex = i
    }
    if (head >= run.items.length) {
      run.items.length = 0
      run.head = 0
    }
  }
  unlinkAgeNode(cache, tid, cursors)
  cache.locById.delete(tid)
  cache.count = Math.max(0, cache.count - 1)
  if (runLen(run) === 0) cursors?.fairRunItemCursor?.delete(loc.runKey)
  return { ok: true, access: loc.item.access, callerKey: loc.callerKey, runKey: loc.runKey, pos, mode, run }
}

function pruneDrainedFairEntry(
  fair: FairState | undefined,
  access: AccessClass,
  callerKey: string,
  runKey: string,
  run: FairRunGroup,
) {
  if (!fair || runLen(run) > 0) return
  const classRunOrder = fair.runOrderByClass[access]
  const rSet = classRunOrder.get(callerKey)
  if (rSet) {
    rSet.delete(runKey)
    if (rSet.size === 0) {
      classRunOrder.delete(callerKey)
      fair.callerOrder.get(access)?.delete(callerKey)
    }
  }
}

function addFairEntryIfMissing(
  fair: FairState | undefined,
  access: AccessClass,
  callerKey: string,
  runKey: string,
) {
  if (!fair) return
  let cSet = fair.callerOrder.get(access)
  if (!cSet) {
    cSet = new Set()
    fair.callerOrder.set(access, cSet)
  }
  if (!cSet.has(callerKey)) cSet.add(callerKey)
  const classRunOrder = fair.runOrderByClass[access]
  let rSet = classRunOrder.get(callerKey)
  if (!rSet) {
    rSet = new Set()
    classRunOrder.set(callerKey, rSet)
  }
  if (!rSet.has(runKey)) rSet.add(runKey)
}

// O(|admitted| * log N) amortized in-place removal from `PendingClassCache` with O(1) FIFO head
// advancement, ZERO tombstones, AND O(1) pruning of drained runs/callers from `FairState`!
export function patchPendingClassCacheOnAdmit(
  cache: PendingClassCache,
  admittedIds: Set<string>,
  nextKey: string,
  cursors?: AgeProbeCursors,
  nextDbVer?: string,
  nextFairVer?: number,
  fair?: FairState,
): boolean {
  for (const tid of admittedIds) {
    const rem = removeTaskFromRunCache(cache, tid, cursors)
    if (!rem.ok) return false
    pruneDrainedFairEntry(fair, rem.access, rem.callerKey, rem.runKey, rem.run)
  }
  // Trigger clean amortized rebuild once >50% of caller shells OR >50% of run shells have drained:
  if (
    cache.groups.length > Math.max(256, cache.count * 2) ||
    cache.totalRunShells > Math.max(256, cache.count * 2)
  ) {
    return false
  }
  cache.key = nextKey
  if (nextDbVer !== undefined) cache.dbVer = nextDbVer
  if (nextFairVer !== undefined) cache.fairVer = nextFairVer
  return true
}

// O((|added| + |removed|) * log N) incremental delta patch when a completed root unlocks direct
// dependents OR bulk budget rejection removes blocked independent tasks in place:
// - Preserves `SingleClassScan.reconciledKey` for BOTH additions and removals.
// - Synchronizes `FairState` caller & run rotation membership in O(1) per addition/removal so
//   newly unlocked callers join aged fairness immediately and drained runs NEVER accumulate!
export function patchPendingClassCacheDelta(
  cache: PendingClassCache,
  added: FairPendingItem[],
  removed: string[],
  nextKey: string,
  nextDbVer: string,
  sc?: SingleClassScan,
  cursors?: AgeProbeCursors,
  fair?: FairState,
): boolean {
  const prevKey = cache.key
  const canPatchScan = Boolean(sc && sc.reconciledKey === prevKey && !sc.done)
  for (const tid of removed) {
    if (cache.locById.has(tid)) {
      const rem = removeTaskFromRunCache(cache, tid, cursors)
      if (!rem.ok) return false
      pruneDrainedFairEntry(fair, rem.access, rem.callerKey, rem.runKey, rem.run)
      if (canPatchScan && sc) {
        const cIdx = sc.callerIdxByKey.get(rem.callerKey)
        const cp = sc.callers.get(rem.callerKey)
        const rIdx = cp?.runIdxByKey.get(rem.runKey)
        const rp = cp?.runs.get(rem.runKey)
        if (cIdx !== undefined && cp && rIdx !== undefined && rp) {
          const rLen = runLen(rem.run)
          if (rLen === 0) {
            rp.offset = 0
            rp.headId = undefined
            rp.lastLen = 0
            if (!rp.done) {
              rp.done = true
              cp.doneRuns++
              removeRunFromQueues(cp, rIdx, rp)
            }
          } else {
            if (rem.mode === 'head') {
              rp.offset = Math.max(runStart(rem.run), rp.offset)
            } else if (rem.mode === 'shiftRight') {
              if (rp.offset <= rem.pos) rp.offset++
              rp.offset = Math.max(runStart(rem.run), Math.min(rp.offset, rem.run.items.length))
            } else {
              if (rp.offset > rem.pos) rp.offset--
              rp.offset = Math.max(runStart(rem.run), Math.min(rp.offset, rem.run.items.length))
            }
            rp.headId = runFirst(rem.run)?.task.id
            rp.lastLen = rLen
            if (rp.offset >= rem.run.items.length && !rp.done) {
              rp.done = true
              cp.doneRuns++
              cp.doneRunList.push(rIdx)
              removeRunFromQueues(cp, rIdx, rp)
            }
          }
          if (liveRunCount(cp) <= 0 && !cp.done) {
            cp.done = true
            sc.doneCallers++
            if (cache.groups[cIdx]?.runs.some((r) => runLen(r) > 0)) sc.doneCallerList.push(cIdx)
            removeCallerFromQueues(sc, cIdx, cp)
          }
        }
      }
    }
  }
  for (const item of added) {
    if (cache.locById.has(item.task.id)) continue
    let cIdx = cache.callerIdxByKey.get(item.callerKey)
    let caller: FairCallerGroup
    if (cIdx === undefined) {
      cIdx = cache.groups.length
      caller = { callerKey: item.callerKey, runs: [] }
      cache.groups.push(caller)
      cache.callerIdxByKey.set(item.callerKey, cIdx)
      cache.runIdxByCaller.set(item.callerKey, new Map())
      if (canPatchScan && sc) {
        const cp: CallerScanProgress = {
          frontRunQueue: [],
          frontRunHead: 0,
          runQueue: [],
          runHead: 0,
          staleRunCount: 0,
          lastRunKeys: [],
          runIdxByKey: new Map(),
          doneRunList: [],
          done: true,
          doneRuns: 0,
          inActive: false,
          inFront: false,
          runs: new Map(),
        }
        sc.callers.set(item.callerKey, cp)
        sc.callerIdxByKey.set(item.callerKey, cIdx)
        sc.lastCallerKeys.push(item.callerKey)
        sc.doneCallers++
      }
    } else {
      caller = cache.groups[cIdx]
    }
    const rMap = cache.runIdxByCaller.get(item.callerKey)!
    let rIdx = rMap.get(item.runKey)
    let run: FairRunGroup
    if (rIdx === undefined) {
      rIdx = caller.runs.length
      run = { runKey: item.runKey, items: [], head: 0 }
      caller.runs.push(run)
      rMap.set(item.runKey, rIdx)
      cache.totalRunShells++
      if (canPatchScan && sc) {
        const cp = sc.callers.get(item.callerKey)
        if (cp) {
          cp.runs.set(item.runKey, {
            offset: 0,
            done: true,
            headId: undefined,
            lastLen: 0,
            inRunQueue: false,
            inFrontRun: false,
          })
          cp.runIdxByKey.set(item.runKey, rIdx)
          cp.lastRunKeys.push(item.runKey)
          cp.doneRuns++
        }
      }
    } else {
      run = caller.runs[rIdx]
      if (runLen(run) === 0) {
        run.items.length = 0
        run.head = 0
      }
    }
    const itemIndex = run.items.length
    run.items.push(item)
    cache.locById.set(item.task.id, {
      item,
      callerKey: item.callerKey,
      runKey: item.runKey,
      itemIndex,
    })
    insertAgeNode(cache, item)
    cache.count++
    addFairEntryIfMissing(fair, item.access, item.callerKey, item.runKey)
    if (canPatchScan && sc) {
      const cp = sc.callers.get(item.callerKey)
      const rp = cp?.runs.get(item.runKey)
      if (cp && rp) {
        const rLen = runLen(run)
        if (rp.done) {
          rp.done = false
          rp.offset = runStart(run)
          rp.headId = runFirst(run)?.task.id
          rp.lastLen = rLen
          cp.doneRuns = Math.max(0, cp.doneRuns - 1)
          if (!rp.inRunQueue && !rp.inFrontRun) {
            cp.runQueue.push(rIdx)
            rp.inRunQueue = true
          }
        } else {
          rp.lastLen = rLen
        }
        if (cp.done && liveRunCount(cp) > 0) {
          cp.done = false
          sc.doneCallers = Math.max(0, sc.doneCallers - 1)
          if (!cp.inActive && !cp.inFront) {
            sc.activeQueue.push(cIdx)
            cp.inActive = true
          }
        }
      }
    }
  }
  if (
    cache.groups.length > Math.max(256, cache.count * 2) ||
    cache.totalRunShells > Math.max(256, cache.count * 2)
  ) {
    if (sc && sc.reconciledKey === prevKey) sc.reconciledKey = undefined
    return false
  }
  cache.key = nextKey
  cache.dbVer = nextDbVer
  if (sc) {
    if (canPatchScan) {
      sc.done = liveCallerCount(sc) <= 0
      sc.reconciledKey = nextKey
    } else if (sc.reconciledKey === prevKey) {
      sc.reconciledKey = undefined
    }
  }
  return true
}

export type AgedPriorityEval = {
  ok: boolean
  minNeed: number
  fitsNow: boolean
  openKeys: string[]
  prefKey?: string
  prefAcc?: string
}

export type AgedPriorityPick = {
  loc: PulledCandidate
  minNeed: number
  fitsNow: boolean
  fromAging: boolean
  openKeys: string[]
  prefKey?: string
  prefAcc?: string
}

// Strict O(1)-step two-range aging probe over the live doubly-linked `ageHead` skip list:
// - Range 1: rotating head recheck over `[ageHead, cursorNode)` (up to `min(16, floor(maxProbes/2))`
//   live probes) so uncooled older entries NEVER starve behind `cursorNode`.
// - Range 2: tail probe over `[cursorNode, agedCutoff]` with remaining `maxProbes - totalProbed`.
// - Guarantees STRICTLY `<= maxProbes` live `evalFn()` calls per tick and ZERO tombstone scans!
export function probeAgedPriority(
  cache: PendingClassCache,
  agedCutoff: number,
  evalFn: (it: FairPendingItem) => AgedPriorityEval,
  cursors: AgeProbeCursors,
  maxProbes = 32,
  skipIds?: { has(id: string): boolean },
): { pick?: AgedPriorityPick; probed: number } {
  if (maxProbes <= 0) return { pick: undefined, probed: 0 }
  const head = cache.ageHead
  if (!head || head.item.waitingSince > agedCutoff) {
    cursors.cursorTaskId = undefined
    cursors.recheckTaskId = undefined
    cursors.pinnedId = undefined
    cursors.pinnedInHead = false
    return { pick: undefined, probed: 0 }
  }
  let cursorNode = cursors.cursorTaskId ? cache.ageNodeById.get(cursors.cursorTaskId) : undefined
  if (!cursorNode || cursorNode.item.waitingSince > agedCutoff) {
    cursorNode = head
    cursors.cursorTaskId = head.item.task.id
    cursors.recheckTaskId = undefined
  }
  let totalProbed = 0
  let skippedMemo = 0
  const maxMemoSkips = Math.max(32, maxProbes * 2)
  const headCap = Math.min(16, Math.max(1, Math.floor(maxProbes / 2)))

  // Range 1: Head recheck over `[head, cursorNode)` strictly ordered by `cmpAgeNodes(cur, cursorNode) < 0`.
  if (cmpAgeNodes(head, cursorNode) < 0) {
    let recheckNode = cursors.recheckTaskId
      ? cache.ageNodeById.get(cursors.recheckTaskId)
      : undefined
    if (
      !recheckNode ||
      cmpAgeNodes(recheckNode, cursorNode) >= 0 ||
      recheckNode.item.waitingSince > agedCutoff
    ) {
      recheckNode = head
    }
    let headProbed = 0
    let cur: AgeNode | undefined = recheckNode
    while (
      cur &&
      cmpAgeNodes(cur, cursorNode) < 0 &&
      cur.item.waitingSince <= agedCutoff &&
      headProbed < headCap &&
      totalProbed < maxProbes
    ) {
      if (skipIds?.has(cur.item.task.id) && skippedMemo < maxMemoSkips) {
        skippedMemo++
        cur = cur.next
        continue
      }
      headProbed++
      totalProbed++
      const ev = evalFn(cur.item)
      if (ev.ok) {
        const loc = cache.locById.get(cur.item.task.id)
        if (loc) {
          cursors.recheckTaskId = cur.item.task.id
          cursors.pinnedId = cur.item.task.id
          cursors.pinnedInHead = true
          return {
            pick: {
              loc,
              minNeed: ev.minNeed,
              fitsNow: ev.fitsNow,
              fromAging: true,
              openKeys: ev.openKeys,
              prefKey: ev.prefKey,
              prefAcc: ev.prefAcc,
            },
            probed: totalProbed,
          }
        }
      }
      cur = cur.next
    }
    cursors.recheckTaskId =
      cur && cmpAgeNodes(cur, cursorNode) < 0 && cur.item.waitingSince <= agedCutoff
        ? cur.item.task.id
        : head.item.task.id
  }

  // Range 2: Tail probe over `[cursorNode, agedCutoff]` using ONLY the remaining `maxProbes - totalProbed` budget.
  let cur: AgeNode | undefined = cursorNode
  while (cur && cur.item.waitingSince <= agedCutoff && totalProbed < maxProbes) {
    if (skipIds?.has(cur.item.task.id) && skippedMemo < maxMemoSkips) {
      skippedMemo++
      cur = cur.next
      continue
    }
    totalProbed++
    const ev = evalFn(cur.item)
    if (ev.ok) {
      const loc = cache.locById.get(cur.item.task.id)
      if (loc) {
        cursors.cursorTaskId = cur.item.task.id
        cursors.pinnedId = cur.item.task.id
        cursors.pinnedInHead = false
        return {
          pick: {
            loc,
            minNeed: ev.minNeed,
            fitsNow: ev.fitsNow,
            fromAging: true,
            openKeys: ev.openKeys,
            prefKey: ev.prefKey,
            prefAcc: ev.prefAcc,
          },
          probed: totalProbed,
        }
      }
    }
    cur = cur.next
  }
  if (cur && cur.item.waitingSince <= agedCutoff) {
    cursors.cursorTaskId = cur.item.task.id
  } else {
    cursors.cursorTaskId = head.item.task.id
    cursors.recheckTaskId = head.item.task.id
  }
  return { pick: undefined, probed: totalProbed }
}

// Per-resource arbitration between contested priority writer (`prioRw`) and priority reader
// (`prioRo`) using `fairState.nextAgedClassByKey`:
// - Compares preferred currently-affordable endpoints (`prefKey`) & accounts (`prefAcc`) ONLY.
// - When disjoint and `count >= 2`, calls `probeCombined()` (which simulates writer memory,
//   cold-start, endpoint, window, probe-group, AND shared budget reservations!) to detect
//   whether both can actually run together; classifies contention strictly as `ep:`, `acc:`,
//   `slot`, `budget`, `cold`, or `mem`!
export function arbitrateAgedPriorities(
  prioRw: AgedPriorityPick | undefined,
  prioRo: AgedPriorityPick | undefined,
  fairState: FairState,
  count: number,
  probeCombined: () => 'both' | 'cold' | 'budget' | 'mem',
): {
  activePrioRw?: AgedPriorityPick
  activePrioRo?: AgedPriorityPick
  contentionKey?: string
} {
  if (prioRw && prioRo) {
    const sharedEp =
      prioRw.prefKey && prioRw.prefKey === prioRo.prefKey ? prioRw.prefKey : undefined
    const sharedAcc =
      prioRw.prefAcc && prioRw.prefAcc === prioRo.prefAcc ? prioRw.prefAcc : undefined
    let contentionKey: string | undefined
    if (sharedEp) {
      contentionKey = 'ep:' + sharedEp
    } else if (sharedAcc) {
      contentionKey = 'acc:' + sharedAcc
    } else if (count < 2) {
      contentionKey = 'slot'
    } else {
      const combined = probeCombined()
      if (combined !== 'both') contentionKey = combined
    }
    if (contentionKey) {
      const turnCls = fairState.nextAgedClassByKey.get(contentionKey) ?? 'rw'
      return turnCls === 'rw'
        ? { activePrioRw: prioRw, activePrioRo: undefined, contentionKey }
        : { activePrioRw: undefined, activePrioRo: prioRo, contentionKey }
    }
    return { activePrioRw: prioRw, activePrioRo: prioRo, contentionKey: undefined }
  }
  if (prioRw) {
    return !prioRw.fromAging || fairState.agedWriterStreak === 0
      ? { activePrioRw: prioRw }
      : {}
  }
  if (prioRo) return { activePrioRo: prioRo }
  return {}
}

// Unified per-class priority discovery (fair-rotation aged check + sticky pin + two-range aging
// probe + backfill fallback) sharing ONE strict `maxProbes` (default 32) callback budget AND
// per-tick memoization so aged backfill entries are never redundantly re-evaluated, total `evalFn`
// callbacks per class per tick can NEVER exceed `maxProbes`, AND aged callers alternate 1:1 via
// `fairCallerOrder` instead of letting one caller's aged burst monopolize all admissions!
export function discoverClassPriority(
  cache: PendingClassCache,
  cls: AccessClass,
  agedCutoff: number,
  classFeasible: boolean,
  cursors: AgeProbeCursors,
  backfillQueue: BackfillPriority[],
  backfillProbeCursor: number,
  evalFn: (it: FairPendingItem) => AgedPriorityEval,
  maxProbes = 32,
  allowBackfill = true,
  fairCallerOrder?: Iterable<string>,
  fairRunOrder?: Map<string, Set<string>>,
): { pick?: AgedPriorityPick; evals: number } {
  const evalMemo = new Map<string, AgedPriorityEval>()
  let evals = 0
  const trackedEval = (it: FairPendingItem): AgedPriorityEval => {
    const cached = evalMemo.get(it.task.id)
    if (cached) return cached
    evals++
    const res = evalFn(it)
    evalMemo.set(it.task.id, res)
    return res
  }

  let pick: AgedPriorityPick | undefined
  if (hasAgedPending(cache, agedCutoff)) {
    // 1. Fair-caller-rotation aged check (strictly O(1) bounded in BOTH traversal steps AND evals):
    //    - Inspects live callers in `fairCallerOrder` rotation order, probing up to 4 aged items
    //      across runs (with a persistent per-run item cursor `cursors.fairRunItemCursor` that
    //      advances on BOTH evaluated AND young-skipped items!).
    //    - Rotates unavailable/cooling runs AND callers whose inspected prefix yielded no eligible
    //      aged task (including young-only prefixes that exhaust traversal steps!) to the back of
    //      `fairCallerOrder` so neither unavailable nor young prefixes can ever stall downstream
    //      aged callers A & B!
    if (classFeasible && fairCallerOrder && evals < maxProbes) {
      let inspectedCallers = 0
      let traversalSteps = 0
      const maxFairCallerCheck = Math.min(32, maxProbes)
      const fairEvalBudget = Math.min(16, Math.max(1, Math.floor(maxProbes / 2)))
      const maxTraversalSteps = maxProbes * 4
      const rotatedCallers: string[] = []
      const probeRunItems = (
        run: FairRunGroup,
        maxItemProbes: number,
      ): { found?: AgedPriorityPick; tried: number; checked: number } => {
        const start = runStart(run)
        const len = run.items.length - start
        if (len <= 0) return { tried: 0, checked: 0 }
        let idx = cursors.fairRunItemCursor?.get(run.runKey) ?? start
        if (idx < start || idx >= run.items.length) idx = start
        let tried = 0
        let checked = 0
        while (
          checked < len &&
          tried < maxItemProbes &&
          evals < fairEvalBudget &&
          traversalSteps < maxTraversalSteps
        ) {
          traversalSteps++
          checked++
          const item = run.items[idx]
          idx = idx + 1 >= run.items.length ? start : idx + 1
          if (!item || item.waitingSince > agedCutoff) continue
          tried++
          const ev = trackedEval(item)
          if (ev.ok) {
            const loc = cache.locById.get(item.task.id)
            if (loc) {
              if (cursors.fairRunItemCursor) {
                if (idx === start) cursors.fairRunItemCursor.delete(run.runKey)
                else cursors.fairRunItemCursor.set(run.runKey, idx)
              }
              return {
                found: {
                  loc,
                  minNeed: ev.minNeed,
                  fitsNow: ev.fitsNow,
                  fromAging: true,
                  openKeys: ev.openKeys,
                  prefKey: ev.prefKey,
                  prefAcc: ev.prefAcc,
                },
                tried,
                checked,
              }
            }
          }
        }
        if (checked > 0) {
          if (!cursors.fairRunItemCursor) cursors.fairRunItemCursor = new Map()
          if (idx === start) cursors.fairRunItemCursor.delete(run.runKey)
          else cursors.fairRunItemCursor.set(run.runKey, idx)
        }
        return { tried, checked }
      }
      for (const ck of fairCallerOrder) {
        if (
          inspectedCallers >= maxFairCallerCheck ||
          evals >= fairEvalBudget ||
          traversalSteps >= maxTraversalSteps
        ) {
          break
        }
        traversalSteps++
        const cIdx = cache.callerIdxByKey.get(ck)
        if (cIdx === undefined) continue
        const caller = cache.groups[cIdx]
        if (!caller) continue
        inspectedCallers++
        const rOrder = fairRunOrder?.get(ck)
        const rMap = cache.runIdxByCaller.get(ck)
        let callerRunEvals = 0
        let callerRunChecked = 0
        const maxPerCallerRunProbes = Math.min(4, fairEvalBudget - evals)
        if (rOrder && rMap) {
          const drainedKeys: string[] = []
          const rotatedRunKeys: string[] = []
          for (const rk of rOrder) {
            if (
              callerRunEvals >= maxPerCallerRunProbes ||
              evals >= fairEvalBudget ||
              traversalSteps >= maxTraversalSteps
            ) {
              break
            }
            traversalSteps++
            const rIdx = rMap.get(rk)
            const run = rIdx !== undefined ? caller.runs[rIdx] : undefined
            if (!run || runLen(run) === 0) {
              drainedKeys.push(rk)
              continue
            }
            const remainingForCaller = maxPerCallerRunProbes - callerRunEvals
            const probe = probeRunItems(run, remainingForCaller)
            callerRunEvals += probe.tried
            callerRunChecked += probe.checked
            if (probe.found) {
              pick = probe.found
              break
            }
            if (probe.checked > 0) rotatedRunKeys.push(rk)
          }
          for (const dk of drainedKeys) rOrder.delete(dk)
          for (const uk of rotatedRunKeys) rotateToBack(rOrder, uk)
          if (rOrder.size === 0) fairRunOrder?.delete(ck)
        } else {
          for (const run of caller.runs) {
            if (
              callerRunEvals >= maxPerCallerRunProbes ||
              evals >= fairEvalBudget ||
              traversalSteps >= maxTraversalSteps
            ) {
              break
            }
            traversalSteps++
            if (runLen(run) === 0) continue
            const remainingForCaller = maxPerCallerRunProbes - callerRunEvals
            const probe = probeRunItems(run, remainingForCaller)
            callerRunEvals += probe.tried
            callerRunChecked += probe.checked
            if (probe.found) {
              pick = probe.found
              break
            }
          }
        }
        if (pick) break
        if (callerRunChecked > 0) rotatedCallers.push(ck)
      }
      if (rotatedCallers.length > 0) {
        if (fairCallerOrder instanceof Set) {
          for (const uck of rotatedCallers) rotateToBack(fairCallerOrder, uck)
        }
        cursors.fairCallerCursor = rotatedCallers[rotatedCallers.length - 1]
      }
    }
    if (!pick && cursors.pinnedId) {
      const loc = cache.locById.get(cursors.pinnedId)
      if (!loc || loc.item.waitingSince > agedCutoff) {
        cursors.pinnedId = undefined
        cursors.pinnedInHead = false
      } else if (classFeasible && evals < maxProbes) {
        const ev = trackedEval(loc.item)
        if (ev.ok) {
          pick = {
            loc,
            minNeed: ev.minNeed,
            fitsNow: ev.fitsNow,
            fromAging: true,
            openKeys: ev.openKeys,
            prefKey: ev.prefKey,
            prefAcc: ev.prefAcc,
          }
        } else {
          cursors.pinnedId = undefined
          cursors.pinnedInHead = false
        }
      }
    }
    if (!pick && classFeasible && evals < maxProbes) {
      pick = probeAgedPriority(
        cache,
        agedCutoff,
        trackedEval,
        cursors,
        maxProbes - evals,
        evalMemo,
      ).pick
    }
  } else {
    cursors.cursorTaskId = undefined
    cursors.recheckTaskId = undefined
    cursors.pinnedId = undefined
    cursors.pinnedInHead = false
    cursors.fairCallerCursor = undefined
    cursors.fairRunItemCursor?.clear()
  }

  if (!pick && classFeasible && allowBackfill && backfillQueue.length > 0 && evals < maxProbes) {
    const bLen = backfillQueue.length
    const bStart = backfillProbeCursor % bLen
    for (let k = 0; k < bLen && evals < maxProbes; k++) {
      const bp = backfillQueue[(bStart + k) % bLen]
      if (bp.cls !== cls) continue
      if (evalMemo.has(bp.taskId)) continue // already probed ineligible during aging phase
      const loc = cache.locById.get(bp.taskId)
      if (!loc) continue
      const ev = trackedEval(loc.item)
      if (ev.ok) {
        pick = {
          loc,
          minNeed: ev.minNeed,
          fitsNow: ev.fitsNow,
          fromAging: false,
          openKeys: ev.openKeys,
          prefKey: ev.prefKey,
          prefAcc: ev.prefAcc,
        }
        break
      }
    }
  }
  return { pick, evals }
}

// Production first-turn selector shared between `scheduler.ts` and regression tests:
// whenever `pinnedLoc` fits above `readerReserveMiB` (`activePrioRw.fitsNow`) — including when
// BOTH `pinnedLoc` AND `pinnedRoLoc` survived combined affordability (which simulated writer
// FIRST, then reader!) — preserve writer-first order!
export function selectFirstTurn(opts: {
  pinnedLoc?: PulledCandidate
  pinnedRoLoc?: PulledCandidate
  activePrioRw?: AgedPriorityPick
  preferReadersFirst: boolean
  hasAgedEligibleWriter: boolean
  fairState: FairState
}): AccessClass {
  if (opts.pinnedRoLoc && !opts.pinnedLoc) return 'ro'
  if (opts.pinnedLoc && opts.activePrioRw?.fitsNow) return 'rw'
  if (opts.preferReadersFirst && !opts.hasAgedEligibleWriter) return 'ro'
  if (opts.hasAgedEligibleWriter && !opts.preferReadersFirst) return 'rw'
  return opts.fairState.nextClass
}
