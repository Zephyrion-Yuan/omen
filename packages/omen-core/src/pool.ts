import { environmentFingerprint, securityFingerprint } from './fingerprints.js'
import { hash, socketDir, stable } from './paths.js'
import { join } from 'node:path'
import { profileKey } from './profiles.js'
import { engineSessionMiB, type Job, type Limits, type Outcome } from './types.js'
export function domain(j: Job) {
  return hash(
    stable([
      j.endpoint.engine,
      j.source,
      j.repoKey,
      profileKey(j.repo, j.endpoint),
      j.generation,
      securityFingerprint(j.repo, j.endpoint, j.workspace.writer),
      environmentFingerprint(j),
      j.workspace,
      j.memoryMiB,
    ]),
  )
}
export function eligible(j: Job) {
  return (
    !j.session &&
    !j.resumeFrom &&
    !j.workspace.writer &&
    !j.facts?.unverifiable &&
    j.workspace.path === j.repo.path
  )
}
export function layout(j: Job, l: Limits) {
  const width = eligible(j) ? l.maxMux[j.endpoint.engine] : 1
  const extra = width > 1 ? engineSessionMiB(l, j.endpoint.engine) : 0
  const key = eligible(j) ? hash(stable([domain(j), width, extra])) : j.attempt
  return { width, extra, key }
}
export const host = (j: Job) => j.hostId ?? j.attempt
export const socketPath = (id: string) => join(socketDir, 'h-' + id + '.sock')
export const unit = (id: string) => 'omen-' + id + '.service'
export function applyHostAbort(j: Job, result: Outcome, signal: AbortSignal): Outcome {
  if (!signal.aborted) {
    if (result.fault === 'host_lost') return { ...result, stopReason: 'host_lost' }
    if (result.fault === 'auth') return { ...result, stopReason: 'auth_failed' }
    return result
  }
  // Gemini can recover a published answer while the host is requesting a cloud stop.
  if (
    !result.fault && signal.reason?.name === 'TimeoutError' &&
    j.endpoint.engine === 'gemini' && !j.workspace.writer &&
    result.uncertain !== true && result.answer.trim()
  ) return result
  // AbortSignal retains the first reason even if the deadline fires after a cancellation.
  const stopReason = signal.reason?.name === 'TimeoutError' ? 'deadline_exceeded'
    : signal.reason === 'host_lost' ? 'host_lost' : 'user_cancelled'
  return {
    ...result, stopReason, fault: result.fault ?? 'task', reason: result.reason ?? stopReason,
    verified: false, verifiedDigest: undefined,
  }
}
export function isValidHostGroup(id: string, raw: string | null | undefined): boolean {
  if (typeof raw !== 'string' || !raw) return false
  if (raw.startsWith('process:')) {
    const parts = raw.split(':')
    const pid = Number(parts[1])
    // R45 P2-11: Bound PID strictly within signed 32-bit POSIX range supported by `process.kill()`.
    return (
      parts.length === 3 &&
      parts[2] === id &&
      Number.isSafeInteger(pid) &&
      pid > 1 &&
      pid <= 0x7fffffff
    )
  }
  return raw.startsWith('/') && raw.endsWith('/' + unit(id)) && !raw.includes('..')
}
