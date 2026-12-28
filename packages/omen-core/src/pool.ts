import { environmentFingerprint, securityFingerprint } from './fingerprints.js'
import { hash, socketDir, stable } from './paths.js'
import { join } from 'node:path'
import { profileKey } from './profiles.js'
import type { Job, Limits } from './types.js'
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
    j.endpoint.engine !== 'agy' &&
    !j.session &&
    !j.resumeFrom &&
    !j.workspace.writer &&
    !j.facts?.unverifiable &&
    j.workspace.path === j.repo.path
  )
}
export function layout(j: Job, l: Limits) {
  const width = eligible(j) ? l.maxMux[j.endpoint.engine] : 1
  const extra =
    width > 1 ? (j.endpoint.engine === 'codex' ? l.codexSessionMiB : l.opencodeSessionMiB) : 0
  const key = eligible(j) ? hash(stable([domain(j), width, extra])) : j.attempt
  return { width, extra, key }
}
export const host = (j: Job) => j.hostId ?? j.attempt
export const socketPath = (id: string) => join(socketDir, 'h-' + id + '.sock')
export const unit = (id: string) => 'omen-' + id + '.service'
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
