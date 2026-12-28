import { lstatSync, realpathSync } from 'node:fs'
import { join } from 'node:path'
import { computeFastRoEnvSig, resolveFacts } from './facts.js'
import { isTransientFsError } from './profiles.js'
import { check, err, hash, stable } from './paths.js'
import { identity } from './copy.js'
import { readerViewId, statStamp } from './work.js'
import type { Job, Repo, RepoFacts } from './types.js'

export type CachedReaderViewPlan = {
  view: NonNullable<Job['readerView']>
  depStamps: { path: string; stamp: string }[]
}

export type RoFactsStatus =
  | { status: 'ready'; facts: RepoFacts }
  | { status: 'warming'; warmupGen: number; cappedKey?: string }
  | { status: 'error'; error: string; transient?: boolean }

export type RoFactsPeekResult =
  | RoFactsStatus
  | { status: 'miss'; unverifiable: boolean; sig: string | null }

export type RoFactsTickCacheEntry =
  | RoFactsStatus
  | { status: 'miss'; unverifiable: boolean; sig: string | null }
export type RoFactsTickResult = RoFactsStatus | { status: 'deferred' }

// R32 P2-06/P2-07/P2-08, R33 P2-03, R34 P2-02, R35 P2-01 & R36 P2-12: Shared per-tick facts
// evaluator used by BOTH `evalPriority*` and `interleaveRunnableClasses` in `scheduler.ts`.
// - Memoizes repo-level state (`ready`, `warming` including capped warming, `error`, or `miss` +
//   precomputed `sig`) so signature discovery runs EXACTLY ONCE per repo per tick (zero duplicate
//   scans on gated miss or in-flight cap!), while task-specific `canEnqueue` decisions are never
//   memoized across tasks!
export function resolveRoFactsForTick(
  repoKey: string,
  repo: Repo,
  roFacts: RoFactsCache,
  tickStatusCache: Map<string, RoFactsTickCacheEntry>,
  factsCache: Map<string, RepoFacts>,
  warmupTracker?: WarmupReopenTracker,
  opts?: { factsCacheKey?: string; arg?: string; canEnqueue?: (unverifiable: boolean) => boolean },
): RoFactsTickResult {
  const statusKey = opts?.factsCacheKey ?? repoKey
  let st = tickStatusCache.get(statusKey)
  if (!st) {
    if (opts?.canEnqueue) {
      st = roFacts.peek(statusKey, repo, opts?.arg)
    } else {
      st = roFacts.getOrWarm(statusKey, repo, opts?.arg)
    }
    tickStatusCache.set(statusKey, st)
    if (st.status === 'ready') factsCache.set(opts?.factsCacheKey ?? repoKey + ':ro', st.facts)
    else if (st.status === 'warming')
      warmupTracker?.noteWarming(st.cappedKey ?? statusKey, st.warmupGen)
  }
  if (st.status === 'miss') {
    if (opts?.canEnqueue && !opts.canEnqueue(st.unverifiable)) {
      return { status: 'deferred' }
    }
    const started = roFacts.getOrWarm(statusKey, repo, opts?.arg, { sig: st.sig })
    // R36 P2-12: Memoize `started` (including capped warming!) for the rest of this synchronous
    // tick so sibling same-repo tasks NEVER recompute signatures or re-hit the full cap!
    tickStatusCache.set(statusKey, started)
    if (started.status === 'ready') {
      factsCache.set(opts?.factsCacheKey ?? repoKey + ':ro', started.facts)
    } else if (started.status === 'warming') {
      warmupTracker?.noteWarming(started.cappedKey ?? statusKey, started.warmupGen)
    }
    return started
  }
  return st
}

// R35 P2-05: Per-class backoff timer + expired-signal tracker so a backoff expiry reopens a
// completed class sweep even while the sibling class has an unfinished continuation sweep!
export class BackoffReopenTracker {
  private readonly onFire: () => void
  private readonly now: () => number
  private readonly state: Record<
    'ro' | 'rw',
    { timer?: NodeJS.Timeout; at: number; expired: boolean }
  > = {
    ro: { at: 0, expired: false },
    rw: { at: 0, expired: false },
  }

  constructor(onFire: () => void, now: () => number = Date.now) {
    this.onFire = onFire
    this.now = now
  }

  schedule(ms: number, cls?: 'ro' | 'rw'): void {
    const classes: ('ro' | 'rw')[] = cls ? [cls] : ['ro', 'rw']
    const delay = Math.max(50, Math.min(15000, Math.ceil(ms)))
    const target = this.now() + delay
    for (const c of classes) {
      const st = this.state[c]
      if (st.timer && st.at <= target) continue
      clearTimeout(st.timer)
      st.at = target
      st.timer = setTimeout(() => {
        st.timer = undefined
        st.at = 0
        st.expired = true
        this.onFire()
      }, delay)
      st.timer.unref?.()
    }
  }

  // For deterministic unit testing of expiry transitions without real timers:
  markExpired(cls: 'ro' | 'rw'): void {
    const st = this.state[cls]
    if (st.timer) {
      clearTimeout(st.timer)
      st.timer = undefined
      st.at = 0
    }
    st.expired = true
  }

  hasExpired(cls: 'ro' | 'rw'): boolean {
    return this.state[cls].expired
  }

  consumeIfDone(cls: 'ro' | 'rw', done: boolean): boolean {
    if (!done || !this.state[cls].expired) return false
    this.state[cls].expired = false
    return true
  }

  clearExpired(cls: 'ro' | 'rw'): void {
    this.state[cls].expired = false
  }

  dispose(): void {
    for (const c of ['ro', 'rw'] as const) {
      clearTimeout(this.state[c].timer)
      this.state[c].timer = undefined
      this.state[c].at = 0
      this.state[c].expired = false
    }
  }
}

// R32 P2-06 & R33 P2-03: Generation-scoped warmup reopen tracker so consuming an earlier
// settlement NEVER drops a newer outstanding warmup for the same repository!
export class WarmupReopenTracker {
  private deferredGen = new Map<string, number>()
  private settledGen = new Map<string, number>()

  noteWarming(key: string, gen = 1): void {
    const prev = this.deferredGen.get(key) ?? 0
    if (gen >= prev) this.deferredGen.set(key, gen)
  }

  noteSettled(key: string, gen = 1): boolean {
    if (!this.deferredGen.has(key)) return false
    const prev = this.settledGen.get(key) ?? 0
    if (gen >= prev) this.settledGen.set(key, gen)
    return true
  }

  hasSettled(): boolean {
    return this.settledGen.size > 0
  }

  // Consume settled warmup completions ONLY when the class sweep finishes (`done === true`).
  // Retain `deferredGen` for any key whose latest deferred generation exceeds the settled
  // generation so a newer in-flight warmup for the same repo can never be lost!
  consumeIfRoDone(done: boolean): boolean {
    if (!done || this.settledGen.size === 0) return false
    for (const [k, sGen] of this.settledGen) {
      if ((this.deferredGen.get(k) ?? 0) <= sGen) {
        this.deferredGen.delete(k)
      }
    }
    this.settledGen.clear()
    return true
  }

  clear(): void {
    this.deferredGen.clear()
    this.settledGen.clear()
  }
}

export class RoFactsCache {
  private readonly ttlMs: number
  private readonly uncacheableTtlMs: number
  private readonly maxEntries: number
  private readonly maxInFlight: number
  private readonly resolveOffThread: (repo: Repo, arg?: string) => Promise<RepoFacts>
  private readonly onSettled: (key: string, warmupGen: number) => void
  private readonly computeSig: (repo: Repo, arg?: string) => string | null
  private readonly now: () => number
  private nextWarmupGen = 0
  private capWarmupGen = 0
  private nextInvSeq = 0
  private cache = new Map<
    string,
    {
      facts?: RepoFacts
      error?: string
      transient?: boolean
      repoSig: string | null
      refreshedAt: number
      resetEpoch: number
      unverifiable?: boolean
    }
  >()
  private inFlight = new Map<string, { gen: number; promise: Promise<void> }>()
  private activeInFlightByKey = new Map<string, number>()
  private resetEpochs = new Map<string, number>()
  private keyInvSeq = new Map<string, number>()
  private repoPaths = new Map<string, string>()
  private invalidatedFpSeq = new Map<string, Map<string, number>>()

  constructor(opts: {
    ttlMs?: number
    uncacheableTtlMs?: number
    maxEntries?: number
    maxInFlight?: number
    resolveOffThread: (repo: Repo, arg?: string) => Promise<RepoFacts>
    onSettled: (key: string, warmupGen: number) => void
    computeSig?: (repo: Repo, arg?: string) => string | null
    now?: () => number
  }) {
    this.ttlMs = opts.ttlMs ?? 2000
    this.uncacheableTtlMs = opts.uncacheableTtlMs ?? 1000
    this.maxEntries = opts.maxEntries ?? 256
    this.maxInFlight = Math.max(1, opts.maxInFlight ?? Math.min(64, this.maxEntries))
    this.resolveOffThread = opts.resolveOffThread
    this.onSettled = opts.onSettled
    this.computeSig = opts.computeSig ?? ((repo) => computeFastRoEnvSig(repo))
    this.now = opts.now ?? Date.now
  }

  private recordBoundedFpSeq(key: string, fp: string, seq: number): void {
    let map = this.invalidatedFpSeq.get(key)
    if (!map) {
      map = new Map()
      this.invalidatedFpSeq.set(key, map)
    }
    if (map.size >= 32 && !map.has(fp)) {
      const oldest = map.keys().next().value
      if (oldest !== undefined) map.delete(oldest)
    }
    map.set(fp, seq)
  }

  // R34 P2-04 & R35 P2-03: Enforce maxEntries on BOTH lookup AND settlement, and skip idle-key
  // scans when all excess keys are currently active in flight (preventing O(N^2) queued scans)!
  private evictIdleOverflow(): void {
    while (this.cache.size > this.maxEntries) {
      let evicted = false
      for (const k of this.cache.keys()) {
        if ((this.activeInFlightByKey.get(k) ?? 0) > 0) continue
        this.cache.delete(k)
        this.repoPaths.delete(k)
        this.resetEpochs.delete(k)
        this.keyInvSeq.delete(k)
        this.invalidatedFpSeq.delete(k)
        evicted = true
        break
      }
      if (!evicted) break
    }
  }

  private pruneIfNeeded(): void {
    const idlePaths = this.repoPaths.size - this.activeInFlightByKey.size
    if (this.cache.size < this.maxEntries && idlePaths < this.maxEntries) return
    const now = this.now()
    for (const k of [...this.repoPaths.keys()]) {
      if ((this.activeInFlightByKey.get(k) ?? 0) > 0) continue
      const c = this.cache.get(k)
      const ttl = c?.transient
        ? Math.min(this.ttlMs, 250)
        : c?.unverifiable
          ? this.uncacheableTtlMs
          : this.ttlMs
      if (!c || now - c.refreshedAt >= ttl) {
        this.cache.delete(k)
        this.repoPaths.delete(k)
        this.resetEpochs.delete(k)
        this.keyInvSeq.delete(k)
        this.invalidatedFpSeq.delete(k)
      }
    }
    this.evictIdleOverflow()
  }

  sizeForTest(): { cache: number; repoPaths: number; resetEpochs: number; invalidatedFpSeq: number } {
    return {
      cache: this.cache.size,
      repoPaths: this.repoPaths.size,
      resetEpochs: this.resetEpochs.size,
      invalidatedFpSeq: this.invalidatedFpSeq.size,
    }
  }

  inFlightSizeForTest(): number {
    return this.inFlight.size
  }

  // R34 P2-02: Non-enqueuing lookup allowing the scheduler to reuse fresh cached/in-flight facts
  // immediately while gating NEW worker creation on admission feasibility under saturation!
  peek(cacheKey: string, repo: Repo, arg?: string): RoFactsPeekResult {
    const sig = this.computeSig(repo, arg)
    const resetEpoch = this.resetEpochs.get(cacheKey) ?? 0
    const cached = this.cache.get(cacheKey)
    if (cached && cached.resetEpoch === resetEpoch) {
      const age = this.now() - cached.refreshedAt
      const effTtl = cached.transient
        ? Math.min(this.ttlMs, 250)
        : cached.unverifiable
          ? this.uncacheableTtlMs
          : this.ttlMs
      if (age < effTtl && ((cached.unverifiable && sig === null) || (!cached.unverifiable && sig !== null && cached.repoSig === sig))) {
        if (cached.facts) return { status: 'ready', facts: cached.facts }
        if (cached.error) {
          return {
            status: 'error',
            error: cached.error,
            ...(cached.transient ? { transient: true } : {}),
          }
        }
      }
    }
    const flightKey = cacheKey + ':' + resetEpoch + ':' + (sig ?? '__uncacheable__')
    const existing = this.inFlight.get(flightKey)
    if (existing) return { status: 'warming', warmupGen: existing.gen }
    return { status: 'miss', unverifiable: sig === null, sig }
  }

  getOrWarm(
    cacheKey: string,
    repo: Repo,
    arg?: string,
    precomputedSig?: { sig: string | null },
  ): RoFactsStatus {
    this.pruneIfNeeded()
    const sig = precomputedSig !== undefined ? precomputedSig.sig : this.computeSig(repo, arg)
    const resetEpoch = this.resetEpochs.get(cacheKey) ?? 0
    const cached = this.cache.get(cacheKey)
    if (cached && cached.resetEpoch === resetEpoch) {
      const age = this.now() - cached.refreshedAt
      const effTtl = cached.transient
        ? Math.min(this.ttlMs, 250)
        : cached.unverifiable
          ? this.uncacheableTtlMs
          : this.ttlMs
      if (
        age < effTtl &&
        ((cached.unverifiable && sig === null) ||
          (!cached.unverifiable && sig !== null && cached.repoSig === sig))
      ) {
        if (cached.facts) return { status: 'ready', facts: cached.facts }
        if (cached.error) {
          return {
            status: 'error',
            error: cached.error,
            ...(cached.transient ? { transient: true } : {}),
          }
        }
      }
    }
    const flightKey = cacheKey + ':' + resetEpoch + ':' + (sig ?? '__uncacheable__')
    let existing = this.inFlight.get(flightKey)
    if (!existing) {
      // R35 P2-03: Independently bound queued/in-flight warmups so bursts of distinct keys never
      // grow `inFlight`/`repoPaths` without limit or cause quadratic scans; wake via sentinel key
      // as soon as any active warmup finishes!
      if (this.inFlight.size >= this.maxInFlight) {
        if (this.capWarmupGen === 0) this.capWarmupGen = ++this.nextWarmupGen
        return { status: 'warming', warmupGen: this.capWarmupGen, cappedKey: '__in_flight_cap__' }
      }
      this.repoPaths.set(cacheKey, repo.path)
      const unverifiable = sig === null
      const warmupGen = ++this.nextWarmupGen
      const startInvSeq = this.nextInvSeq
      const startKeyInvSeq = this.keyInvSeq.get(cacheKey) ?? 0
      this.activeInFlightByKey.set(cacheKey, (this.activeInFlightByKey.get(cacheKey) ?? 0) + 1)
      const p = this.resolveOffThread(repo, arg)
        .then((rawFacts) => {
          const facts = unverifiable ? { ...rawFacts, unverifiable: true } : rawFacts
          const curReset = this.resetEpochs.get(cacheKey) ?? 0
          const fpSeq = facts.envFingerprint
            ? this.invalidatedFpSeq.get(cacheKey)?.get(facts.envFingerprint)
            : undefined
          const staleInvalidatedFp = fpSeq !== undefined && fpSeq > startInvSeq
          if (curReset === resetEpoch && !staleInvalidatedFp) {
            this.cache.delete(cacheKey)
            this.cache.set(cacheKey, {
              facts,
              repoSig: sig,
              refreshedAt: this.now(),
              resetEpoch,
              ...(unverifiable ? { unverifiable: true } : {}),
            })
            this.evictIdleOverflow()
          }
          this.onSettled(cacheKey, warmupGen)
        })
        .catch((e) => {
          const curReset = this.resetEpochs.get(cacheKey) ?? 0
          const curKeyInvSeq = this.keyInvSeq.get(cacheKey) ?? 0
          const transient = isTransientFsError(e)
          // R35 P2-04: Scope error rejection fencing strictly to `cacheKey` (never discarding a
          // valid worker error because an unrelated repository was invalidated!).
          if (curReset === resetEpoch && curKeyInvSeq === startKeyInvSeq) {
            this.cache.delete(cacheKey)
            this.cache.set(cacheKey, {
              error: err(e),
              ...(transient ? { transient: true } : {}),
              repoSig: sig,
              refreshedAt: this.now(),
              resetEpoch,
              ...(unverifiable ? { unverifiable: true } : {}),
            })
            this.evictIdleOverflow()
          }
          this.onSettled(cacheKey, warmupGen)
        })
        .finally(() => {
          if (this.inFlight.get(flightKey)?.promise === p) this.inFlight.delete(flightKey)
          const rem = (this.activeInFlightByKey.get(cacheKey) ?? 1) - 1
          if (rem <= 0) {
            this.activeInFlightByKey.delete(cacheKey)
            this.evictIdleOverflow()
          } else {
            this.activeInFlightByKey.set(cacheKey, rem)
          }
          if (this.capWarmupGen > 0 && this.inFlight.size < this.maxInFlight) {
            const g = this.capWarmupGen
            this.capWarmupGen = 0
            this.onSettled('__in_flight_cap__', g)
          }
        })
      existing = { gen: warmupGen, promise: p }
      this.inFlight.set(flightKey, existing)
    }
    return { status: 'warming', warmupGen: existing.gen }
  }

  noteAdmitted(cacheKey: string): void {
    const cached = this.cache.get(cacheKey)
    if (cached?.unverifiable) {
      this.cache.delete(cacheKey)
    }
  }

  // R31 P1-03, R32 P2-09, R33 P2-04, R34 P2-01 & R35 P2-04: Track per-fingerprint invalidation
  // sequence per generation: if a later worker legitimately republished `failedEnvFingerprint`, a
  // new failure on that republished entry evicts it and advances its sequence, while duplicate late
  // reports for an already-evicted fingerprint stay deduplicated!
  invalidate(repoKey?: string, repoPath?: string, failedEnvFingerprint?: string): boolean {
    const keys = new Set<string>()
    if (repoKey) keys.add(repoKey)
    if (repoPath) {
      for (const [k, p] of this.repoPaths) {
        if (p === repoPath) keys.add(k)
      }
    }
    let invalidatedAny = false
    for (const k of keys) {
      // R36 P2-13: Never recreate unprunable metadata for already-evicted/unknown keys with
      // neither cached facts nor active in-flight warmups!
      const hasCached = this.cache.has(k)
      const hasActive = (this.activeInFlightByKey.get(k) ?? 0) > 0
      if (!hasCached && !hasActive) continue
      if (failedEnvFingerprint) {
        const cached = this.cache.get(k)
        const cachedMatchesFailed = Boolean(
          cached?.facts && cached.facts.envFingerprint === failedEnvFingerprint,
        )
        const existingSeq = this.invalidatedFpSeq.get(k)?.get(failedEnvFingerprint)
        if (!cachedMatchesFailed && existingSeq !== undefined) continue
        const seq = ++this.nextInvSeq
        this.recordBoundedFpSeq(k, failedEnvFingerprint, seq)
        this.keyInvSeq.set(k, (this.keyInvSeq.get(k) ?? 0) + 1)
        if (!cached || !cached.facts || cachedMatchesFailed) {
          this.cache.delete(k)
          invalidatedAny = true
        }
      } else {
        this.resetEpochs.set(k, (this.resetEpochs.get(k) ?? 0) + 1)
        this.keyInvSeq.set(k, (this.keyInvSeq.get(k) ?? 0) + 1)
        this.cache.delete(k)
        invalidatedAny = true
      }
    }
    return invalidatedAny
  }

  invalidateAll(): void {
    const keys = new Set<string>([
      ...this.cache.keys(),
      ...this.resetEpochs.keys(),
      ...this.keyInvSeq.keys(),
      ...this.repoPaths.keys(),
      ...this.activeInFlightByKey.keys(),
    ])
    for (const k of keys) {
      if ((this.activeInFlightByKey.get(k) ?? 0) > 0) {
        this.resetEpochs.set(k, (this.resetEpochs.get(k) ?? 0) + 1)
        this.keyInvSeq.set(k, (this.keyInvSeq.get(k) ?? 0) + 1)
      } else {
        this.resetEpochs.delete(k)
        this.keyInvSeq.delete(k)
        this.repoPaths.delete(k)
      }
    }
    this.cache.clear()
    this.invalidatedFpSeq.clear()
    this.capWarmupGen = 0
  }
}

export function readerViewPlanKey(rv?: Job['readerView']): string | undefined {
  if (!rv?.genId) return undefined
  return rv.genId + ':' + hash(stable(rv.depStamps ?? []))
}

function defaultCheckCachedViewOnDisk(view: NonNullable<Job['readerView']>): boolean {
  const st = lstatSync(view.path, { throwIfNoEntry: false })
  const metaPath = view.path + '.json'
  const metaSt = lstatSync(metaPath, { throwIfNoEntry: false })
  return Boolean(
    st &&
      st.isDirectory() &&
      !st.isSymbolicLink() &&
      (st.mode & 0o777) === 0o500 &&
      realpathSync(view.path) === view.path &&
      identity(view.path) === view.identity &&
      metaSt &&
      metaSt.isFile() &&
      !metaSt.isSymbolicLink() &&
      (metaSt.mode & 0o777) === 0o400,
  )
}

export class ReaderViewCoordinator {
  private readonly buildView: (j: Job, effectiveDeps: string[]) => Promise<CachedReaderViewPlan>
  private readonly validateStampsOffThread: (
    stamps: { path: string; stamp: string }[],
  ) => Promise<boolean>
  private readonly statStampFn: (p: string) => string
  private readonly checkCachedViewOnDisk: (view: NonNullable<Job['readerView']>) => boolean
  private viewGeneration = new Map<string, number>()
  private nextGenSeq = 1
  private activeViewBuilds = new Map<string, number>()
  private invalidatedPlans = new Map<string, Set<string>>()
  private recoveredPlans = new Map<string, Set<string>>()
  private inFlightRebuilds = new Map<string, { gen: number; promise: Promise<boolean> }>()
  private inFlightViews = new Map<string, { gen: number; promise: Promise<CachedReaderViewPlan> }>()
  private inFlightValidations = new Map<string, Promise<boolean>>()
  private cache = new Map<string, CachedReaderViewPlan>()

  constructor(opts: {
    buildView: (j: Job, effectiveDeps: string[]) => Promise<CachedReaderViewPlan>
    validateStampsOffThread: (stamps: { path: string; stamp: string }[]) => Promise<boolean>
    statStampFn?: (p: string) => string
    checkCachedViewOnDisk?: (view: NonNullable<Job['readerView']>) => boolean
  }) {
    this.buildView = opts.buildView
    this.validateStampsOffThread = opts.validateStampsOffThread
    this.statStampFn = opts.statStampFn ?? statStamp
    this.checkCachedViewOnDisk = opts.checkCachedViewOnDisk ?? defaultCheckCachedViewOnDisk
  }

  private static readonly MAX_VIEW_META_ENTRIES = 512

  private touchBoundedViewMeta(viewId: string): void {
    const evictMap = <V>(m: Map<string, V>) => {
      if (m.has(viewId)) {
        const v = m.get(viewId)!
        m.delete(viewId)
        m.set(viewId, v)
      }
      if (m.size <= ReaderViewCoordinator.MAX_VIEW_META_ENTRIES) return
      for (const k of [...m.keys()]) {
        if (m.size <= ReaderViewCoordinator.MAX_VIEW_META_ENTRIES) break
        if (k === viewId) continue
        if (this.inFlightRebuilds.has(k) || (this.activeViewBuilds.get(k) ?? 0) > 0) continue
        const prefix = k + ':'
        let active = false
        for (const ck of this.cache.keys()) {
          if (ck.startsWith(prefix)) {
            active = true
            break
          }
        }
        if (!active) {
          for (const fk of this.inFlightViews.keys()) {
            if (fk.startsWith(prefix)) {
              active = true
              break
            }
          }
        }
        if (!active) m.delete(k)
      }
      while (m.size > ReaderViewCoordinator.MAX_VIEW_META_ENTRIES * 2) {
        let evicted = false
        for (const oldest of m.keys()) {
          if (
            oldest === viewId ||
            this.inFlightRebuilds.has(oldest) ||
            (this.activeViewBuilds.get(oldest) ?? 0) > 0
          ) {
            continue
          }
          m.delete(oldest)
          evicted = true
          break
        }
        if (!evicted) break
      }
    }
    evictMap(this.viewGeneration)
    evictMap(this.invalidatedPlans)
    evictMap(this.recoveredPlans)
  }

  private recordBounded(map: Map<string, Set<string>>, viewId: string, planKey: string): void {
    let set = map.get(viewId)
    if (!set) {
      set = new Set()
      map.set(viewId, set)
    } else {
      map.delete(viewId)
      map.set(viewId, set)
    }
    if (set.size >= 32) {
      const oldest = set.values().next().value
      if (oldest !== undefined) set.delete(oldest)
    }
    set.add(planKey)
    this.touchBoundedViewMeta(viewId)
  }

  private computeCacheKey(viewId: string, j: Job, effectiveDeps: string[]): string {
    const rootDepStamps = effectiveDeps.map((d) => {
      const clean = d.replace(/\/+$/, '')
      return clean ? this.statStampFn(join(j.repo.path, clean)) : ''
    })
    return (
      viewId +
      ':' +
      hash(stable([j.repo.path, effectiveDeps, j.facts?.envFingerprint ?? '', rootDepStamps]))
    )
  }

  generationOf(viewId: string): number {
    return this.viewGeneration.get(viewId) ?? 0
  }

  cachedPlanFor(j: Job): CachedReaderViewPlan | undefined {
    const viewId = readerViewId(j.expectedWriter!)
    const effectiveDeps = (j.facts ?? resolveFacts(j.repo, false)).deps
    return this.cache.get(this.computeCacheKey(viewId, j, effectiveDeps))
  }

  bumpGeneration(viewId: string): number {
    // R45 P2-14: Use a global strictly monotonic sequence (`nextGenSeq++`) so even after an idle
    // view's metadata is evicted, subsequent generations NEVER reset to 0 or collide with a prior
    // generation!
    const next = this.nextGenSeq++
    this.viewGeneration.delete(viewId)
    this.viewGeneration.set(viewId, next)
    this.touchBoundedViewMeta(viewId)
    const prefix = viewId + ':'
    for (const k of [...this.cache.keys()]) {
      if (k.startsWith(prefix)) this.cache.delete(k)
    }
    for (const k of [...this.inFlightValidations.keys()]) {
      if (k.startsWith(prefix)) this.inFlightValidations.delete(k)
    }
    for (const [k, entry] of [...this.inFlightViews.entries()]) {
      if (k.startsWith(prefix) && entry.gen < next) this.inFlightViews.delete(k)
    }
    return next
  }

  // R31 P1-04: Deduplicate invalidations by failed plan identity (genId + depStamps digest) so
  // staggered sibling failures from the SAME obsolete dependency plan bump viewGeneration ONCE
  // instead of repeatedly superseding an active healthy rebuild!
  invalidateForFailedPlan(viewId: string, failedPlanKey?: string): boolean {
    if (failedPlanKey) {
      if (this.invalidatedPlans.get(viewId)?.has(failedPlanKey)) return false
      this.recordBounded(this.invalidatedPlans, viewId, failedPlanKey)
      this.bumpGeneration(viewId)
      return true
    }
    if (this.inFlightRebuilds.has(viewId)) return false
    this.bumpGeneration(viewId)
    return true
  }

  // R30 P2-03 & R31 P1-04: Coalesce concurrent corruption recoveries per `viewId` AND deduplicate
  // late siblings reporting an already-recovered generation so healthy rebuilt views stay intact.
  async coalesceRecovery(j: Job, failedPlanKey?: string): Promise<void> {
    const ew = j.expectedWriter!
    const viewId = readerViewId(ew)
    if (failedPlanKey && this.recoveredPlans.get(viewId)?.has(failedPlanKey)) {
      return
    }
    const existing = this.inFlightRebuilds.get(viewId)
    if (existing) {
      if (failedPlanKey) this.recordBounded(this.invalidatedPlans, viewId, failedPlanKey)
      try {
        const published = await existing.promise
        if (published && failedPlanKey) this.recordBounded(this.recoveredPlans, viewId, failedPlanKey)
        return
      } catch (e) {
        // R33 P2-01: Fence superseded corruption-recovery rejection as recoverable!
        if ((this.viewGeneration.get(viewId) ?? 0) !== existing.gen) {
          throw Error('READER_VIEW_SUPERSEDED: corruption recovery superseded by newer generation')
        }
        throw e
      }
    }
    if (failedPlanKey) this.recordBounded(this.invalidatedPlans, viewId, failedPlanKey)
    const gen = this.bumpGeneration(viewId)
    const effectiveDeps = (j.facts ?? resolveFacts(j.repo, false)).deps
    const promise = this.buildView(j, effectiveDeps)
      .then((res) => {
        if ((this.viewGeneration.get(viewId) ?? 0) === gen) {
          const cacheKey = this.computeCacheKey(viewId, j, effectiveDeps)
          if (this.cache.size >= 128) {
            const oldest = this.cache.keys().next().value
            if (oldest !== undefined) this.cache.delete(oldest)
          }
          this.cache.set(cacheKey, res)
          if (failedPlanKey) this.recordBounded(this.recoveredPlans, viewId, failedPlanKey)
          return true
        }
        return false
      })
      .finally(() => {
        if (this.inFlightRebuilds.get(viewId)?.promise === promise) {
          this.inFlightRebuilds.delete(viewId)
        }
      })
    this.inFlightRebuilds.set(viewId, { gen, promise })
    try {
      await promise
    } catch (e) {
      if ((this.viewGeneration.get(viewId) ?? 0) !== gen) {
        throw Error('READER_VIEW_SUPERSEDED: corruption recovery superseded by newer generation')
      }
      throw e
    }
  }

  private async validateDepStamps(
    viewId: string,
    gen: number,
    cacheKey: string,
    depStamps: { path: string; stamp: string }[],
  ): Promise<boolean> {
    if (depStamps.length <= 16) {
      return depStamps.every((s) => this.statStampFn(s.path) === s.stamp)
    }
    const valKey = viewId + ':' + gen + ':' + cacheKey + ':' + hash(stable(depStamps))
    let pending = this.inFlightValidations.get(valKey)
    if (!pending) {
      pending = this.validateStampsOffThread(depStamps)
        .then((ok) => Boolean(ok))
        .catch(() => false)
        .finally(() => {
          if (this.inFlightValidations.get(valKey) === pending) {
            this.inFlightValidations.delete(valKey)
          }
        })
      this.inFlightValidations.set(valKey, pending)
    }
    return await pending
  }

  // R31 P1-04 & P2-05: Recheck viewGeneration after EVERY async validation (including >16 stamps),
  // condition cache eviction strictly on entry identity, restart against the current generation
  // before spawning a new worker, and classify superseded/concurrent-drift exhaustion as
  // recoverable (`READER_VIEW_SUPERSEDED:` / `ENV_FINGERPRINT_CHANGED:`).
  async prepare(j: Job, retryAttempt = 0): Promise<NonNullable<Job['readerView']>> {
    const ew = j.expectedWriter!
    check(
      j.workspace.path === ew.workspace.path && j.workspace.identity === ew.workspace.identity,
      'Dependent reader workspace does not match expected writer',
    )
    const viewId = readerViewId(ew)
    // R45 P2-14: Pin `viewId` against metadata eviction while ANY `prepare()` or worker build for
    // `viewId` is outstanding so a superseded worker can NEVER observe a reset generation!
    this.activeViewBuilds.set(viewId, (this.activeViewBuilds.get(viewId) ?? 0) + 1)
    try {
      const activeRecovery = this.inFlightRebuilds.get(viewId)
      if (activeRecovery) {
        try {
          await activeRecovery.promise
        } catch {}
      }
      const startGen = this.viewGeneration.get(viewId) ?? 0
      const effectiveDeps = (j.facts ?? resolveFacts(j.repo, false)).deps
      const cacheKey = this.computeCacheKey(viewId, j, effectiveDeps)
      const cached = this.cache.get(cacheKey)
      if (cached) {
        let metaOk = false
        try {
          metaOk = this.checkCachedViewOnDisk(cached.view)
        } catch {}
        if (metaOk) {
          const depsFresh = await this.validateDepStamps(viewId, startGen, cacheKey, cached.depStamps)
          if ((this.viewGeneration.get(viewId) ?? 0) !== startGen) {
            check(
              retryAttempt < 2,
              'READER_VIEW_SUPERSEDED: reader view generation superseded during cached validation',
            )
            return await this.prepare(j, retryAttempt + 1)
          }
          if (depsFresh && this.cache.get(cacheKey) === cached) {
            this.cache.delete(cacheKey)
            this.cache.set(cacheKey, cached)
            return cached.view
          }
        }
        if (this.cache.get(cacheKey) === cached) {
          this.cache.delete(cacheKey)
        }
        if ((this.viewGeneration.get(viewId) ?? 0) !== startGen) {
          check(
            retryAttempt < 2,
            'READER_VIEW_SUPERSEDED: reader view generation superseded during cached validation',
          )
          return await this.prepare(j, retryAttempt + 1)
        }
      }
      let entry = this.inFlightViews.get(cacheKey)
      if (!entry || entry.gen !== startGen) {
        this.activeViewBuilds.set(viewId, (this.activeViewBuilds.get(viewId) ?? 0) + 1)
        const created = this.buildView(j, effectiveDeps)
          .then((res) => {
            if (
              this.inFlightViews.get(cacheKey)?.promise === created &&
              (this.viewGeneration.get(viewId) ?? 0) === startGen
            ) {
              if (this.cache.size >= 128) {
                const oldest = this.cache.keys().next().value
                if (oldest !== undefined) this.cache.delete(oldest)
              }
              this.cache.set(cacheKey, res)
            }
            return res
          })
          .finally(() => {
            if (this.inFlightViews.get(cacheKey)?.promise === created) {
              this.inFlightViews.delete(cacheKey)
            }
            const rem = (this.activeViewBuilds.get(viewId) ?? 1) - 1
            if (rem <= 0) this.activeViewBuilds.delete(viewId)
            else this.activeViewBuilds.set(viewId, rem)
          })
        entry = { gen: startGen, promise: created }
        this.inFlightViews.set(cacheKey, entry)
      }
      // R32 P1-03: Apply generation fencing to BOTH fulfillment AND rejection so a late error from
      // a superseded worker restarts waiters against the current healthy generation instead of
      // propagating obsolete failures or invalidating the newer generation!
      let built: CachedReaderViewPlan
      try {
        built = await entry.promise
      } catch (e) {
        if ((this.viewGeneration.get(viewId) ?? 0) !== startGen) {
          check(
            retryAttempt < 2,
            'READER_VIEW_SUPERSEDED: reader view generation superseded during build',
          )
          return await this.prepare(j, retryAttempt + 1)
        }
        throw e
      }
      if ((this.viewGeneration.get(viewId) ?? 0) !== startGen) {
        check(
          retryAttempt < 2,
          'READER_VIEW_SUPERSEDED: reader view generation superseded during build',
        )
        return await this.prepare(j, retryAttempt + 1)
      }
      if (built.depStamps.length > 0) {
        const stillFresh = await this.validateDepStamps(viewId, startGen, cacheKey, built.depStamps)
        if ((this.viewGeneration.get(viewId) ?? 0) !== startGen) {
          check(
            retryAttempt < 2,
            'READER_VIEW_SUPERSEDED: reader view generation superseded during validation',
          )
          return await this.prepare(j, retryAttempt + 1)
        }
        if (!stillFresh) {
          if (this.cache.get(cacheKey) === built) {
            this.cache.delete(cacheKey)
          }
          check(
            retryAttempt < 2,
            'ENV_FINGERPRINT_CHANGED: host dependency directory changed concurrently during planning',
          )
          return await this.prepare(j, retryAttempt + 1)
        }
      }
      return built.view
    } finally {
      const rem = (this.activeViewBuilds.get(viewId) ?? 1) - 1
      if (rem <= 0) this.activeViewBuilds.delete(viewId)
      else this.activeViewBuilds.set(viewId, rem)
    }
  }
}
