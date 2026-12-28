import { readFileSync, openSync, closeSync, existsSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { execFile, execFileSync } from 'node:child_process'
import { freemem } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import { check, dir, portable, state } from './paths.js'
import { flockAsync, flockSync } from './flock.js'
import type { Job, Limits, Endpoint } from './types.js'

export function parseDarwinVmStat(raw: string): number {
  const pageMatch = /page size of (\d+) bytes/i.exec(raw)
  const pageSize = pageMatch ? Number(pageMatch[1]) : 4096
  const pages = (label: string) => {
    const m = new RegExp('^' + label + ':\\s+(\\d+)\\.', 'm').exec(raw)
    return m ? Number(m[1]) : 0
  }
  const availPages =
    pages('Pages free') +
    pages('Pages inactive') +
    pages('Pages speculative') +
    pages('Pages purgeable')
  return Math.floor((availPages * pageSize) / 1048576)
}

export function memoryAvailable(data?: string) {
  if (data === undefined && process.platform === 'darwin') {
    try {
      const mib = parseDarwinVmStat(execFileSync('/usr/bin/vm_stat', { encoding: 'utf8', timeout: 2000 }))
      if (mib > 0) return mib
    } catch {}
    return Math.floor(freemem() / 1048576)
  }
  const text = data ?? readFileSync('/proc/meminfo', 'utf8')
  const match = /^MemAvailable:\s+(\d+)\s+kB/m.exec(text)
  return match ? Math.floor(Number(match[1]) / 1024) : 0
}

export type PsiMemory = {
  someAvg10: number
  someAvg60: number
  someTotalUs: number
  fullAvg10: number
  fullAvg60: number
  fullTotalUs: number
}

export function parsePsiMemory(raw: string): PsiMemory | undefined {
  const some =
    /^some\s+avg10=([\d.]+)\s+avg60=([\d.]+)\s+avg300=[\d.]+\s+total=(\d+)/m.exec(raw)
  const full =
    /^full\s+avg10=([\d.]+)\s+avg60=([\d.]+)\s+avg300=[\d.]+\s+total=(\d+)/m.exec(raw)
  if (!some) return undefined
  const someAvg10 = Number(some[1]),
    someAvg60 = Number(some[2]),
    someTotalUs = Number(some[3])
  const fullAvg10 = full ? Number(full[1]) : 0,
    fullAvg60 = full ? Number(full[2]) : 0,
    fullTotalUs = full ? Number(full[3]) : 0
  if (![someAvg10, someAvg60, someTotalUs, fullAvg10, fullAvg60, fullTotalUs].every(Number.isFinite))
    return undefined
  return { someAvg10, someAvg60, someTotalUs, fullAvg10, fullAvg60, fullTotalUs }
}

export function readPsiMemory(): PsiMemory | undefined {
  if (process.platform !== 'linux') return undefined
  try {
    return parsePsiMemory(readFileSync('/proc/pressure/memory', 'utf8'))
  } catch {
    return undefined
  }
}

export function inspectCgroupLevels(
  rel: string,
  minDepth = 0,
  cgroupRoot = '/sys/fs/cgroup',
): { headroomMiB: number; limitMiB: number } {
  if (!rel.startsWith('/') || rel.includes('..')) {
    return { headroomMiB: Infinity, limitMiB: Infinity }
  }
  const parts = rel.split('/').filter(Boolean)
  let minHeadroom = Infinity
  let minLimit = Infinity
  for (let i = parts.length; i >= minDepth; i--) {
    try {
      const cgDir = i === 0 ? cgroupRoot : join(cgroupRoot, ...parts.slice(0, i))
      const maxPath = join(cgDir, 'memory.max')
      const curPath = join(cgDir, 'memory.current')
      if (!existsSync(maxPath) || !existsSync(curPath)) continue
      const maxRaw = readFileSync(maxPath, 'utf8').trim()
      if (maxRaw === 'max') continue
      const maxBytes = Number(maxRaw)
      const curBytes = Number(readFileSync(curPath, 'utf8').trim())
      if (
        Number.isFinite(maxBytes) &&
        maxBytes >= 0 &&
        Number.isFinite(curBytes) &&
        curBytes >= 0
      ) {
        const limitMiB = Math.floor(maxBytes / 1048576)
        const freeMiB = Math.max(0, Math.floor((maxBytes - curBytes) / 1048576))
        if (limitMiB < minLimit) minLimit = limitMiB
        if (freeMiB < minHeadroom) minHeadroom = freeMiB
      }
    } catch {
      // Preserve any already-discovered finite limit if a single level is unreadable.
    }
  }
  return { headroomMiB: minHeadroom, limitMiB: minLimit }
}

export type CgroupTopologyBounds = {
  sharedHeadroomMiB: number
  sharedLimitMiB: number
  workerOnlyHeadroomMiB: number
  workerOnlyLimitMiB: number
  daemonPrivateHeadroomMiB: number
  daemonPrivateLimitMiB: number
}

// Symmetric Linux cgroup v2 topology inspection:
// - Portable mode: workers and verifiers run inside omend's cgroup (`sharedHeadroomMiB` covers all).
// - Systemd mode: splits cgroup levels into:
//   * `sharedHeadroomMiB` / `sharedLimitMiB`: common ancestor chain shared by BOTH workers and daemon verifiers.
//   * `workerOnlyHeadroomMiB` / `workerOnlyLimitMiB`: levels containing ONLY sibling worker services (e.g. app.slice when
//     omend runs in session-*.scope) — never penalized by daemon verifier growth.
//   * `daemonPrivateHeadroomMiB` / `daemonPrivateLimitMiB`: levels containing ONLY omend + verifiers (e.g. omend.service or
//     session-*.scope) — never penalized by sibling worker growth.
export function cgroupTopologyBounds(): CgroupTopologyBounds {
  const inf: CgroupTopologyBounds = {
    sharedHeadroomMiB: Infinity,
    sharedLimitMiB: Infinity,
    workerOnlyHeadroomMiB: Infinity,
    workerOnlyLimitMiB: Infinity,
    daemonPrivateHeadroomMiB: Infinity,
    daemonPrivateLimitMiB: Infinity,
  }
  if (process.platform !== 'linux') return inf
  try {
    const lines = readFileSync('/proc/self/cgroup', 'utf8').trim().split('\n')
    const v2 = lines.find((ln) => ln.startsWith('0::'))
    if (!v2) return inf
    const selfRel = v2.slice(3).trim()
    if (!selfRel.startsWith('/')) return inf
    if (portable) {
      const shared = inspectCgroupLevels(selfRel, 0)
      return {
        ...inf,
        sharedHeadroomMiB: shared.headroomMiB,
        sharedLimitMiB: shared.limitMiB,
      }
    }
    const selfParts = selfRel.split('/').filter(Boolean)
    const uid = typeof process.getuid === 'function' ? process.getuid() : -1
    const userAppSlice =
      uid >= 0 ? `/user.slice/user-${uid}.slice/user@${uid}.service/app.slice` : ''
    const leaf = selfParts.length ? selfParts[selfParts.length - 1] : ''
    const workerParts =
      userAppSlice && existsSync(join('/sys/fs/cgroup', userAppSlice.slice(1)))
        ? userAppSlice.split('/').filter(Boolean)
        : leaf.endsWith('.service') || leaf.endsWith('.scope')
          ? selfParts.slice(0, -1)
          : selfParts
    const workerRel = workerParts.length ? '/' + workerParts.join('/') : '/'
    let commonLen = 0
    while (
      commonLen < selfParts.length &&
      commonLen < workerParts.length &&
      selfParts[commonLen] === workerParts[commonLen]
    ) {
      commonLen++
    }
    const commonRel = commonLen === 0 ? '/' : '/' + selfParts.slice(0, commonLen).join('/')
    const shared = inspectCgroupLevels(commonRel, 0)
    const workerOnly =
      commonLen < workerParts.length
        ? inspectCgroupLevels(workerRel, commonLen + 1)
        : { headroomMiB: Infinity, limitMiB: Infinity }
    const daemonPrivate =
      commonLen < selfParts.length
        ? inspectCgroupLevels(selfRel, commonLen + 1)
        : { headroomMiB: Infinity, limitMiB: Infinity }
    return {
      sharedHeadroomMiB: shared.headroomMiB,
      sharedLimitMiB: shared.limitMiB,
      workerOnlyHeadroomMiB: workerOnly.headroomMiB,
      workerOnlyLimitMiB: workerOnly.limitMiB,
      daemonPrivateHeadroomMiB: daemonPrivate.headroomMiB,
      daemonPrivateLimitMiB: daemonPrivate.limitMiB,
    }
  } catch {
    return inf
  }
}

export function workerCgroupBounds(): {
  sharedHeadroomMiB: number
  sharedLimitMiB: number
  workerOnlyHeadroomMiB: number
  workerOnlyLimitMiB: number
} {
  const b = cgroupTopologyBounds()
  return {
    sharedHeadroomMiB: b.sharedHeadroomMiB,
    sharedLimitMiB: b.sharedLimitMiB,
    workerOnlyHeadroomMiB: b.workerOnlyHeadroomMiB,
    workerOnlyLimitMiB: b.workerOnlyLimitMiB,
  }
}

export function cgroupHeadroomMiB(): number {
  const b = cgroupTopologyBounds()
  return Math.min(b.sharedHeadroomMiB, b.workerOnlyHeadroomMiB)
}

export function verifierCgroupBounds(): {
  sharedHeadroomMiB: number
  sharedLimitMiB: number
  privateHeadroomMiB: number
  privateLimitMiB: number
} {
  const b = cgroupTopologyBounds()
  return {
    sharedHeadroomMiB: b.sharedHeadroomMiB,
    sharedLimitMiB: b.sharedLimitMiB,
    privateHeadroomMiB: b.daemonPrivateHeadroomMiB,
    privateLimitMiB: b.daemonPrivateLimitMiB,
  }
}

export function verifierCgroupHeadroomMiB(): number {
  const b = verifierCgroupBounds()
  return Math.min(b.sharedHeadroomMiB, b.privateHeadroomMiB)
}

const activeVerifierPids = new Map<string, number>()
let verifierPidObserver:
  | ((op: 'register' | 'unregister', key: string, pid?: number) => void)
  | undefined

// R41 P2-08: Allow off-thread verifier workers to forward live child PID registrations back to
// the scheduler thread's `activeVerifierPids` map so admission memory accounting never misses them.
export function setVerifierPidObserver(
  fn?: (op: 'register' | 'unregister', key: string, pid?: number) => void,
) {
  verifierPidObserver = fn
}

export function registerVerifierPid(key: string, pid: number) {
  if (key && Number.isInteger(pid) && pid > 0) {
    activeVerifierPids.set(key, pid)
    verifierPidObserver?.('register', key, pid)
  }
}

export function unregisterVerifierPid(key: string) {
  activeVerifierPids.delete(key)
  verifierPidObserver?.('unregister', key)
}

export function getVerifierPid(key: string): number | undefined {
  return activeVerifierPids.get(key)
}

function buildProcChildrenMap(): Map<number, number[]> {
  const children = new Map<number, number[]>()
  for (const entry of readdirSync('/proc')) {
    if (!/^\d+$/.test(entry)) continue
    const pid = Number(entry)
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8')
      const rp = stat.lastIndexOf(')')
      if (rp < 0) continue
      const ppid = Number(stat.slice(rp + 2).split(' ')[1])
      if (!Number.isInteger(ppid)) continue
      let list = children.get(ppid)
      if (!list) {
        list = []
        children.set(ppid, list)
      }
      list.push(pid)
    } catch {}
  }
  return children
}

let procChildrenKernelSupport: boolean | undefined

function hasProcChildrenKernelSupport(): boolean {
  if (procChildrenKernelSupport !== undefined) return procChildrenKernelSupport
  if (process.platform !== 'linux') {
    procChildrenKernelSupport = false
    return false
  }
  try {
    const tids = readdirSync('/proc/self/task')
    for (const tid of tids) {
      if (!/^\d+$/.test(tid)) continue
      try {
        readFileSync(`/proc/self/task/${tid}/children`, 'utf8')
        procChildrenKernelSupport = true
        return true
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ESRCH') continue
        procChildrenKernelSupport = false
        return false
      }
    }
  } catch {}
  procChildrenKernelSupport = false
  return false
}

// Fast O(verifier_procs) Linux direct-child lookup via `/proc/<pid>/task/<tid>/children`.
// When the kernel supports `CONFIG_PROC_CHILDREN`, a disappeared child (`ENOENT`/`ESRCH`) returns
// `[]` (never triggering a system-wide `/proc` scan!). Returns `null` ONLY on kernels lacking
// `CONFIG_PROC_CHILDREN` so callers fall back to a single shared `/proc` parent map per batch.
function readDirectProcChildren(pid: number): number[] | null {
  if (!hasProcChildrenKernelSupport()) return null
  try {
    const tids = readdirSync(`/proc/${pid}/task`)
    const out: number[] = []
    for (const tid of tids) {
      if (!/^\d+$/.test(tid)) continue
      try {
        const raw = readFileSync(`/proc/${pid}/task/${tid}/children`, 'utf8').trim()
        if (!raw) continue
        for (const tok of raw.split(/\s+/)) {
          const cpid = Number(tok)
          if (Number.isInteger(cpid) && cpid > 0) out.push(cpid)
        }
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ESRCH') continue
        return null
      }
    }
    return out
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ESRCH') return []
    return null
  }
}

// Attribute resident memory strictly per verifier reservation using tracked child PID PSS:
// - `measured` preserves raw unclamped Pss so over-reservation consumption is never hidden from
//   policy accounting (`committedMiB = Math.max(reserved, measured)`).
// - `cgroupMeasured` uses strictly `Pss_Anon` so file-backed pages owned by another cgroup are
//   never credited against omend's daemon cgroup or host MemAvailable.
// Uses O(verifier_procs) `/proc/<pid>/task/*/children` traversal first, falling back to a single
// shared `/proc` parent map across all active verifiers if `CONFIG_PROC_CHILDREN` is unavailable.
export function measureVerifyCharges(
  entries: Iterable<{ charge: Charge; key?: string }>,
): Charge[] {
  const out: Charge[] = []
  let sharedFallbackMap: Map<number, number[]> | undefined
  for (const entry of entries) {
    const pid = entry.key ? getVerifierPid(entry.key) : undefined
    if (pid !== undefined) {
      const pss = readProcessTreePssMiB(pid, () => {
        if (!sharedFallbackMap) sharedFallbackMap = buildProcChildrenMap()
        return sharedFallbackMap
      })
      if (pss.valid) {
        out.push({
          ...entry.charge,
          measured: pss.measured,
          cgroupMeasured: pss.anonMeasured,
          physicalMeasured: pss.anonMeasured,
          measurementValid: true,
        })
        continue
      }
    }
    out.push(entry.charge)
  }
  return out
}

// Measure proportional resident memory strictly for a single tracked verifier process tree:
// - `measured` (Pss): full proportional residency for policy accounting (never hides over-reservation).
// - `anonMeasured` (Pss_Anon): strictly anonymous pages owned by this process tree's cgroup and
//   non-reclaimable in MemAvailable (avoids overcrediting file-backed pages charged to other cgroups).
export function readProcessTreePssMiB(
  rootPid: number,
  getFallbackMap?: () => Map<number, number[]>,
): {
  measured: number
  anonMeasured: number
  valid: boolean
} {
  if (process.platform !== 'linux' || !Number.isInteger(rootPid) || rootPid <= 0) {
    return { measured: 0, anonMeasured: 0, valid: false }
  }
  try {
    if (!existsSync(`/proc/${rootPid}/stat`)) {
      return { measured: 0, anonMeasured: 0, valid: false }
    }
    const queue: number[] = [rootPid]
    const seen = new Set<number>(queue)
    let fallbackChildren: Map<number, number[]> | undefined
    let totalPssKiB = 0
    let totalAnonKiB = 0
    let anyValid = false
    while (queue.length) {
      const pid = queue.pop()!
      try {
        const rollup = readFileSync(`/proc/${pid}/smaps_rollup`, 'utf8')
        const m = /^Pss:\s+(\d+)\s+kB/m.exec(rollup)
        if (m) {
          totalPssKiB += Number(m[1])
          anyValid = true
          const ma = /^Pss_Anon:\s+(\d+)\s+kB/m.exec(rollup)
          if (ma) totalAnonKiB += Number(ma[1])
        }
      } catch {
        // Conservatively omit unreadable process rather than over-crediting shared RSS.
      }
      const direct = fallbackChildren ? null : readDirectProcChildren(pid)
      const nextPids =
        direct ??
        (fallbackChildren ??= getFallbackMap ? getFallbackMap() : buildProcChildrenMap()).get(
          pid,
        ) ??
        []
      for (const next of nextPids) {
        if (!seen.has(next)) {
          seen.add(next)
          queue.push(next)
        }
      }
    }
    return anyValid
      ? {
          // Policy charge rounds UP conservatively; cgroup/physical resident credit rounds DOWN.
          measured: Math.ceil(totalPssKiB / 1024),
          anonMeasured: Math.floor(totalAnonKiB / 1024),
          valid: true,
        }
      : { measured: 0, anonMeasured: 0, valid: false }
  } catch {
    return { measured: 0, anonMeasured: 0, valid: false }
  }
}

// Combine pre-global-sample (T0) and post-global-sample (T2) host measurements around a global
// MemAvailable / ancestor-cgroup sample (T1):
// - Residency credit uses `min(T0, T2)` (immune to BOTH anonymous shrinkage AND anonymous growth
//   across the T1 sample!).
// - Policy commitment (`measured` / `recentPeak`) uses `max(T0, T2)` so peak demand is never hidden.
// - If either read failed (`measurementValid !== true`), residency credit drops to 0.
export function sandwichChargeCredits(pre: Charge[], post: Charge[]): Charge[] {
  const postById = new Map<string, Charge>()
  for (const p of post) if (p.id) postById.set(p.id, p)
  const seen = new Set<string>()
  const out: Charge[] = []
  for (let i = 0; i < pre.length; i++) {
    const c = pre[i]
    const p = c.id ? postById.get(c.id) : post[i]
    if (c.id) seen.add(c.id)
    if (!p) {
      out.push({
        ...c,
        cgroupMeasured: 0,
        physicalMeasured: 0,
        measurementValid: false,
      })
      continue
    }
    const measured = Math.max(c.measured, p.measured)
    const recentPeak = Math.max(c.recentPeak ?? 0, p.recentPeak ?? 0, measured)
    if (c.measurementValid !== true || p.measurementValid !== true) {
      out.push({
        ...c,
        measured,
        cgroupMeasured: 0,
        physicalMeasured: 0,
        measurementValid: false,
        recentPeak,
      })
      continue
    }
    const preCg = Math.max(0, c.cgroupMeasured ?? c.measured)
    const postCg = Math.max(0, p.cgroupMeasured ?? p.measured)
    const prePhys = Math.max(0, c.physicalMeasured ?? preCg)
    const postPhys = Math.max(0, p.physicalMeasured ?? postCg)
    const minPhys = Math.min(prePhys, postPhys)
    const minCg = Math.min(preCg, postCg, minPhys)
    out.push({
      ...c,
      measured,
      cgroupMeasured: minCg,
      physicalMeasured: minPhys,
      measurementValid: true,
      recentPeak,
    })
  }
  for (const p of post) {
    if (p.id && !seen.has(p.id)) {
      out.push({
        ...p,
        cgroupMeasured: 0,
        physicalMeasured: 0,
        measurementValid: false,
      })
    }
  }
  return out
}

export function reconfirmVerifyCharges(
  pre: Charge[],
  entries: Iterable<{ charge: Charge; key?: string }>,
): Charge[] {
  if (!pre.length) return pre
  return sandwichChargeCredits(pre, measureVerifyCharges(entries))
}

export type PressureLevel = 'green' | 'amber' | 'red'

export type MemorySnapshot = {
  availableMiB: number
  cgroupHeadroomMiB: number
  cgroupLimitMiB?: number
  workerOnlyCgroupHeadroomMiB: number
  workerOnlyCgroupLimitMiB?: number
  psi?: PsiMemory
  psiRed: boolean
  pressure: PressureLevel
  rawPressure: PressureLevel
  sampledAt: number
}

export type MemoryMonitorOptions = {
  now?: () => number
  readAvailable?: () => number
  readPsi?: () => PsiMemory | undefined
  readCgroupHeadroom?: () => number
  readWorkerCgroupBounds?: () => {
    sharedHeadroomMiB: number
    sharedLimitMiB?: number
    workerOnlyHeadroomMiB: number
    workerOnlyLimitMiB?: number
  }
  recoveryHoldMs?: number
  cacheTtlMs?: number
}

const DARWIN_VMSTAT_MAX_AGE_MS = 10000

// Pressure-aware memory monitor with hysteresis and non-blocking macOS vm_stat refresh.
export class MemoryMonitor {
  private readonly nowFn: () => number
  private readonly readAvailableFn: () => number
  private readonly readPsiFn: () => PsiMemory | undefined
  private readonly readWorkerCgFn: () => {
    sharedHeadroomMiB: number
    sharedLimitMiB?: number
    workerOnlyHeadroomMiB: number
    workerOnlyLimitMiB?: number
  }
  private readonly recoveryHoldMs: number
  private readonly cacheTtlMs: number
  private level: PressureLevel = 'green'
  private healthySince?: number
  private prevPsi?: { at: number; psi: PsiMemory }
  private lastSample?: MemorySnapshot
  private darwinAvail?: { mib: number; at: number }
  private darwinRefreshing = false

  constructor(opts: MemoryMonitorOptions = {}) {
    this.nowFn = opts.now ?? (() => Date.now())
    this.readAvailableFn = opts.readAvailable ?? (() => this.readAvailableDefault())
    this.readPsiFn = opts.readPsi ?? readPsiMemory
    this.readWorkerCgFn =
      opts.readWorkerCgroupBounds ??
      (opts.readCgroupHeadroom
        ? () => ({
            sharedHeadroomMiB: opts.readCgroupHeadroom!(),
            workerOnlyHeadroomMiB: Infinity,
          })
        : workerCgroupBounds)
    this.recoveryHoldMs = opts.recoveryHoldMs ?? 5000
    this.cacheTtlMs = opts.cacheTtlMs ?? 250
  }

  private readAvailableDefault(): number {
    if (process.platform === 'darwin') {
      const now = this.nowFn()
      if (!this.darwinRefreshing) {
        this.darwinRefreshing = true
        execFile('/usr/bin/vm_stat', { encoding: 'utf8', timeout: 2000 }, (err, stdout) => {
          this.darwinRefreshing = false
          if (!err && stdout) {
            const parsed = parseDarwinVmStat(stdout)
            if (parsed > 0) this.darwinAvail = { mib: parsed, at: this.nowFn() }
          }
        })
      }
      if (this.darwinAvail && now - this.darwinAvail.at <= DARWIN_VMSTAT_MAX_AGE_MS) {
        return this.darwinAvail.mib
      }
      this.darwinAvail = undefined
      return Math.floor(freemem() / 1048576)
    }
    return memoryAvailable()
  }

  invalidate() {
    this.lastSample = undefined
  }

  peekFresh(): MemorySnapshot | undefined {
    if (this.lastSample && this.nowFn() - this.lastSample.sampledAt < this.cacheTtlMs) {
      return this.lastSample
    }
    return undefined
  }

  isStale(): boolean {
    return !this.peekFresh()
  }

  sample(hostReserveMiB = 4096, force = false, amberFloorMiB = 512): MemorySnapshot {
    const now = this.nowFn()
    if (!force && this.lastSample && now - this.lastSample.sampledAt < this.cacheTtlMs) {
      return this.lastSample
    }
    const availableMiB = this.readAvailableFn()
    const cgBounds = this.readWorkerCgFn()
    const cgFree = cgBounds.sharedHeadroomMiB
    const workerOnlyCgFree = cgBounds.workerOnlyHeadroomMiB
    const psi = this.readPsiFn()
    const effectiveAvail = Math.min(availableMiB - hostReserveMiB, cgFree, workerOnlyCgFree)

    // Short-interval PSI delta catches sudden memory stalls before the 10-second EMA rises.
    let someSpikePct = 0
    let fullSpikePct = 0
    if (psi && this.prevPsi && now > this.prevPsi.at) {
      const dtUs = (now - this.prevPsi.at) * 1000
      const dSome = Math.max(0, psi.someTotalUs - this.prevPsi.psi.someTotalUs)
      const dFull = Math.max(0, psi.fullTotalUs - this.prevPsi.psi.fullTotalUs)
      someSpikePct = (dSome / dtUs) * 100
      fullSpikePct = (dFull / dtUs) * 100
    }
    if (psi) this.prevPsi = { at: now, psi }

    const psiRed = Boolean(psi && (psi.fullAvg10 >= 0.2 || psi.someAvg10 >= 5.0 || fullSpikePct >= 1.0))
    let raw: PressureLevel = 'green'
    if (effectiveAvail <= 0 || psiRed) {
      raw = 'red'
    } else if (
      effectiveAvail < amberFloorMiB ||
      (psi && (psi.someAvg10 >= 1.0 || someSpikePct >= 5.0))
    ) {
      raw = 'amber'
    }

    if (raw === 'red') {
      this.level = 'red'
      this.healthySince = undefined
    } else if (raw === 'amber') {
      if (this.level === 'green') this.level = 'amber'
      else if (this.level === 'red') {
        if (this.healthySince === undefined) this.healthySince = now
        else if (now - this.healthySince >= this.recoveryHoldMs) {
          this.level = 'amber'
          this.healthySince = undefined
        }
      } else {
        this.healthySince = undefined
      }
    } else {
      if (this.level === 'green') {
        this.healthySince = undefined
      } else {
        if (this.healthySince === undefined) this.healthySince = now
        else if (now - this.healthySince >= this.recoveryHoldMs) {
          this.level = this.level === 'red' ? 'amber' : 'green'
          this.healthySince = this.level === 'green' ? undefined : now
        }
      }
    }

    this.lastSample = {
      availableMiB,
      cgroupHeadroomMiB: cgFree,
      cgroupLimitMiB: cgBounds.sharedLimitMiB ?? Infinity,
      workerOnlyCgroupHeadroomMiB: workerOnlyCgFree,
      workerOnlyCgroupLimitMiB: cgBounds.workerOnlyLimitMiB ?? Infinity,
      psi,
      psiRed,
      pressure: this.level,
      rawPressure: raw,
      sampledAt: now,
    }
    return this.lastSample
  }
}

export function estimate(l: Limits, e: Endpoint, writer: boolean) {
  return writer ? l.writerMiB : l[`${e.engine}MiB`]
}

export type Charge = {
  id?: string
  kind?: 'reader' | 'writer' | 'verify'
  reserved: number
  measured: number
  // Resident memory guaranteed charged to this entity's cgroup (`memory.current` for cgroup
  // hosts; `Pss_Anon` for verifiers so foreign file-backed pages are never credited).
  cgroupMeasured?: number
  // Non-reclaimable resident memory already deducted from host MemAvailable (`memory.current`
  // minus reclaimable `file` + `slab_reclaimable` for cgroup hosts; `Pss_Anon` for verifiers).
  physicalMeasured?: number
  lastKnownMeasured?: number
  measurementValid?: boolean
  settled?: boolean
  recentPeak?: number
  pendingLaneMiB?: number
  activeLaneFloorMiB?: number
  hardLimit?: number
  writer: boolean
  starting: boolean
}

export function isAdaptiveMemory(l: Limits): boolean {
  return l.workerBudgetMiB === 'auto' || Boolean(l.adaptiveMemory)
}

// Conservative settled-host memory commitment:
// - Monotonic invariant: unsettled/starting/fallback hosts NEVER commit less than either their
//   conservative reservation OR the adaptive burst envelope (`unsettled >= settled`).
// - Settled hosts with valid live cgroup measurement commit max(measured, recentPeak) * factor + pad,
//   bounded below by a safe base+lane floor and above by hardLimit (or measured+pending if higher).
export function committedMiB(c: Charge, adaptive: boolean): number {
  const measured = Math.max(0, c.measured)
  const knownFloor = Math.max(measured, Math.max(0, c.lastKnownMeasured ?? 0))
  const pendingLane = Math.max(0, c.pendingLaneMiB ?? 0)
  const peak = Math.max(knownFloor, Math.max(0, c.recentPeak ?? knownFloor))
  const hasKnown = c.measurementValid === true || knownFloor > 0 || peak > 0
  const measuredFloor = hasKnown ? Math.max(knownFloor + pendingLane, peak) : 0
  if (!adaptive || c.kind === 'verify') {
    return Math.max(c.reserved, measuredFloor)
  }
  const factor = c.writer ? 1.25 : 1.2
  const pad = c.writer ? 64 : 48
  const baseFloor = c.writer ? 384 : 192
  const laneFloor = Math.max(0, c.activeLaneFloorMiB ?? 0)
  const predicted = Math.ceil(peak * factor) + pad + pendingLane
  const hardLimit = Math.max(c.reserved, c.hardLimit ?? c.reserved)
  const adaptiveEnvelope = hasKnown
    ? Math.max(
        knownFloor + pendingLane,
        Math.min(hardLimit, Math.max(baseFloor + laneFloor, predicted)),
      )
    : c.reserved
  if (c.starting || !c.settled || c.measurementValid !== true) {
    return Math.max(c.reserved, measuredFloor, adaptiveEnvelope)
  }
  return adaptiveEnvelope
}

// Pure cgroup v2 parser exported for deterministic testing:
// - `measured`: rounds UP (`Math.ceil`) for conservative policy commitment & saturation checks.
// - `nonReclaimableMiB`: reads strictly `anon` from `memory.stat` (bounded by `currentBytes` and
//   rounded DOWN) — NEVER subtracts `file` from a separate `memory.current` read, so file-cache
//   reclamation between reads can NEVER invent phantom physical residency!
// - `cgroupMeasured`: equals `nonReclaimableMiB` so file cache reclaimed or memory dropped
//   between sampling a child cgroup and subsequently sampling an ancestor cgroup NEVER overcredits
//   ancestor headroom.
export function computeCgroupMemoryMiB(
  currentBytes: number,
  statText?: string,
): { measured: number; cgroupMeasured: number; nonReclaimableMiB: number } {
  const measured = Math.ceil(currentBytes / 1048576)
  let nonReclaimableMiB = 0
  if (statText) {
    const anonMatch = /^anon\s+(\d+)$/m.exec(statText)
    if (anonMatch) {
      const anonBytes = Number(anonMatch[1])
      if (Number.isFinite(anonBytes) && anonBytes >= 0) {
        nonReclaimableMiB = Math.floor(Math.min(currentBytes, anonBytes) / 1048576)
      }
    }
  }
  const cgroupMeasured = nonReclaimableMiB
  return { measured, cgroupMeasured, nonReclaimableMiB }
}

export function readCgroupMemoryMiB(group: string): {
  measured: number
  cgroupMeasured: number
  nonReclaimableMiB: number
  valid: boolean
} {
  if (/^\/[\w.\-@/:]+\/omen-[\da-f-]{36}\.service$/.test(group) && !group.includes('..')) {
    try {
      const cgDir = join('/sys/fs/cgroup', group)
      // Read memory.current FIRST, then memory.stat (`anon`) SECOND:
      // - File-cache reclamation between reads leaves `anon` at true lower anon -> min(cur, anon) = true anon.
      // - Anon shrinkage between reads lowers `anon` -> min(cur, anon) = lower post-shrink anon.
      // - Anon growth between reads keeps `cur` at lower pre-growth bytes -> min(cur, anon) = lower cur.
      // Immune to ALL three inter-read races!
      const bytes = Number(readFileSync(join(cgDir, 'memory.current'), 'utf8').trim())
      if (Number.isFinite(bytes) && bytes > 0) {
        let statText: string | undefined
        try {
          statText = readFileSync(join(cgDir, 'memory.stat'), 'utf8')
        } catch {
          statText = undefined
        }
        return { ...computeCgroupMemoryMiB(bytes, statText), valid: true }
      }
    } catch {}
  }
  return { measured: 0, cgroupMeasured: 0, nonReclaimableMiB: 0, valid: false }
}

export function readSelfCgroupMemoryMiB(): { measured: number; valid: boolean } {
  if (process.platform !== 'linux') return { measured: 0, valid: false }
  try {
    const lines = readFileSync('/proc/self/cgroup', 'utf8').trim().split('\n')
    const v2 = lines.find((ln) => ln.startsWith('0::'))
    if (!v2) return { measured: 0, valid: false }
    const rel = v2.slice(3).trim()
    if (!rel.startsWith('/') || rel.includes('..')) return { measured: 0, valid: false }
    const cgDir = rel === '/' ? '/sys/fs/cgroup' : join('/sys/fs/cgroup', rel.slice(1))
    const bytes = Number(readFileSync(join(cgDir, 'memory.current'), 'utf8').trim())
    if (Number.isFinite(bytes) && bytes > 0) {
      return { measured: Math.ceil(bytes / 1048576), valid: true }
    }
  } catch {}
  return { measured: 0, valid: false }
}

export function charge(reserved: number, group: string, writer = false, starting = false): Charge {
  const { measured, cgroupMeasured, nonReclaimableMiB, valid } = readCgroupMemoryMiB(group)
  return {
    kind: writer ? 'writer' : 'reader',
    reserved,
    measured,
    cgroupMeasured,
    physicalMeasured: nonReclaimableMiB,
    measurementValid: valid,
    settled: false,
    hardLimit: reserved,
    writer,
    starting,
  }
}

export function running(j: Job, l: Limits) {
  let group = ''
  try {
    group = readFileSync(join(dir(j.attempt), 'cgroup'), 'utf8')
  } catch {}
  return charge(
    j.memoryMiB ?? estimate(l, j.endpoint, j.workspace.writer),
    group,
    j.workspace.writer,
    !existsSync(join(dir(j.attempt), 'ready')),
  )
}

// Kernel leases survive a daemon restart and are released on supervisor death.
export function tryPermit(kind: 'verify' | 'idle', limit: number) {
  for (let slot = 0; slot < limit; slot++) {
    const fd = openSync(join(state, 'permit-' + kind + '-' + slot), 'a+', 0o600)
    const res = flockSync(fd)
    if (res.status === 0) return { slot, release: () => closeSync(fd) }
    closeSync(fd)
    check(res.status === 75, 'Permit lock unavailable')
  }
}
// R42 P2-12: Non-blocking async permit acquisition via `flockAsync()` so waiting for verify slots
// on the scheduler event loop NEVER synchronously runs `spawnSync()`!
export async function tryPermitAsync(
  kind: 'verify' | 'idle',
  limit: number,
  signal?: AbortSignal,
) {
  for (let slot = 0; slot < limit; slot++) {
    signal?.throwIfAborted()
    const fd = openSync(join(state, 'permit-' + kind + '-' + slot), 'a+', 0o600)
    let kept = false
    try {
      const res = await flockAsync(fd)
      if (res.status === 0) {
        if (signal?.aborted) signal.throwIfAborted()
        kept = true
        return { slot, release: () => closeSync(fd) }
      }
      check(res.status === 75, 'Permit lock unavailable')
    } finally {
      if (!kept) closeSync(fd)
    }
  }
}
export async function verifier(limit: () => number, signal: AbortSignal) {
  for (;;) {
    signal.throwIfAborted()
    const permit = await tryPermitAsync('verify', limit(), signal)
    if (permit) return permit
    await sleep(150, undefined, { signal })
  }
}
