import { readFileSync, openSync, closeSync, existsSync } from 'node:fs'
import { join } from 'node:path'
import { execFileSync } from 'node:child_process'
import { freemem } from 'node:os'
import { setTimeout as sleep } from 'node:timers/promises'
import { check, dir, state } from './paths.js'
import { flockSync } from './flock.js'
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
    const res = flockSync(fd)
    if (res.status === 0) return { slot, release: () => closeSync(fd) }
    closeSync(fd)
    check(res.status === 75, 'Permit lock unavailable')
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
