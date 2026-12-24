import { readFileSync, openSync, closeSync, existsSync } from 'node:fs'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { setTimeout as sleep } from 'node:timers/promises'
import { check, dir, state } from './paths.js'
import type { Job, Limits, Endpoint } from './types.js'

export function memoryAvailable(data = readFileSync('/proc/meminfo', 'utf8')) {
  const match = /^MemAvailable:\s+(\d+)\s+kB/m.exec(data)
  return match ? Math.floor(Number(match[1]) / 1024) : 0
}
export function estimate(l: Limits, e: Endpoint, writer: boolean) {
  return writer ? l.writerMiB : l[`${e.engine}MiB`]
}
export type Charge = { reserved: number; measured: number; writer: boolean; starting: boolean }
export function charge(reserved: number, group: string, writer = false, starting = false): Charge {
  let measured = 0
  if (/^\/[\w.\-@/:]+\/omen-[\da-f-]{36}\.service$/.test(group) && !group.includes('..')) {
    try {
      measured = Math.ceil(
        Number(readFileSync(join('/sys/fs/cgroup', group, 'memory.current'), 'utf8')) / 1048576,
      )
    } catch {}
  }
  return { reserved, measured, writer, starting }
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
    const lock = spawnSync('flock', ['-n', '-E', '75', '3'], {
      stdio: ['ignore', 'ignore', 'ignore', fd],
    })
    if (lock.status === 0) return { slot, release: () => closeSync(fd) }
    closeSync(fd)
    check(lock.status === 75, 'Permit lock unavailable')
  }
}
export async function verifier(limit: () => number, signal: AbortSignal) {
  for (;;) {
    signal.throwIfAborted()
    const permit = tryPermit('verify', limit())
    if (permit) return permit
    await sleep(150, undefined, { signal })
  }
}
