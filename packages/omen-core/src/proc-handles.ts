import { existsSync, readdirSync, readFileSync, readlinkSync, statSync } from 'node:fs'
import { join, sep } from 'node:path'

export type OpenDirHandle = {
  pid: number
  kind: 'fd' | 'cwd'
  fd?: string
  target: string
}

export type OpenInodeHandle = {
  pid: number
  fd: string
  identity: string
  writable: boolean
}

function listOwnReadablePids():
  | { ok: true; pids: number[] }
  | { ok: false; reason: string } {
  if (!existsSync('/proc/self/fd')) {
    return { ok: false, reason: 'procfs (/proc/self/fd) unavailable' }
  }
  const myUid = typeof process.getuid === 'function' ? process.getuid() : undefined
  let entries: string[]
  try {
    entries = readdirSync('/proc')
  } catch (e) {
    return { ok: false, reason: 'Cannot enumerate /proc: ' + String(e) }
  }
  const pids: number[] = []
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue
    const pid = Number(name)
    if (myUid !== undefined) {
      try {
        const st = statSync('/proc/' + name)
        if (st.uid !== myUid) continue
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ESRCH') continue
        return { ok: false, reason: 'Cannot stat /proc/' + name + ': ' + String(e) }
      }
    }
    pids.push(pid)
  }
  return { ok: true, pids }
}

function isFdWritable(pid: number, fdName: string): boolean {
  try {
    const info = readFileSync('/proc/' + pid + '/fdinfo/' + fdName, 'utf8')
    const m = /^flags:\s*([0-7]+)/m.exec(info)
    if (!m) return true
    const flags = parseInt(m[1], 8)
    // POSIX O_ACCMODE = 3 (0 = O_RDONLY, 1 = O_WRONLY, 2 = O_RDWR).
    return (flags & 3) !== 0
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ESRCH') return false
    // Fail-closed if fdinfo of an inspectable handle cannot be read.
    return true
  }
}

// Check all same-UID processes for ANY open file descriptor or cwd pointing inside `dirPath`.
// Fail-closed: if `/proc` or a same-UID process's fd table cannot be inspected, returns `ok: false`.
export function checkOpenHandlesUnder(
  dirPath: string,
): { ok: true; handles: OpenDirHandle[] } | { ok: false; reason: string } {
  const pidList = listOwnReadablePids()
  if (!pidList.ok) return pidList

  const normalized = dirPath.endsWith(sep) ? dirPath.slice(0, -1) : dirPath
  const prefix = normalized + sep
  const matchesTarget = (raw: string) => {
    const cleaned = raw.endsWith(' (deleted)') ? raw.slice(0, -10) : raw
    return cleaned === normalized || cleaned.startsWith(prefix)
  }

  const handles: OpenDirHandle[] = []
  for (const pid of pidList.pids) {
    const base = '/proc/' + pid
    try {
      const cwd = readlinkSync(base + '/cwd')
      if (matchesTarget(cwd)) {
        handles.push({ pid, kind: 'cwd', target: cwd })
      }
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        // Non-dumpable daemons (`systemd --user`, `ssh-agent`, `(sd-pam)`) or exited processes.
        continue
      }
      return { ok: false, reason: 'Cannot inspect cwd of pid ' + pid + ': ' + String(e) }
    }

    let fds: string[]
    try {
      fds = readdirSync(base + '/fd')
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        continue
      }
      return { ok: false, reason: 'Cannot inspect fd table of pid ' + pid + ': ' + String(e) }
    }
    for (const fdName of fds) {
      try {
        const target = readlinkSync(join(base, 'fd', fdName))
        if (matchesTarget(target)) {
          handles.push({ pid, kind: 'fd', fd: fdName, target })
        }
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ESRCH') continue
      }
    }
  }
  return { ok: true, handles }
}

// Check all same-UID processes for open file descriptors referencing any inode in `targetIdentities`
// (`<dev>-<ino>`). Works even after rename/unlink because `statSync(/proc/<pid>/fd/<n>)` resolves
// the underlying open file inode directly.
export function checkOpenInodeHandles(
  targetIdentities: Set<string>,
  opts: { writeOnly?: boolean } = {},
): { ok: true; handles: OpenInodeHandle[] } | { ok: false; reason: string } {
  if (targetIdentities.size === 0) return { ok: true, handles: [] }
  const pidList = listOwnReadablePids()
  if (!pidList.ok) return pidList

  const handles: OpenInodeHandle[] = []
  for (const pid of pidList.pids) {
    const fdDir = '/proc/' + pid + '/fd'
    let fds: string[]
    try {
      fds = readdirSync(fdDir)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        continue
      }
      return { ok: false, reason: 'Cannot inspect fd table of pid ' + pid + ': ' + String(e) }
    }
    for (const fdName of fds) {
      let st
      try {
        st = statSync(join(fdDir, fdName), { bigint: true })
      } catch {
        continue
      }
      const idStr = st.dev + '-' + st.ino
      if (!targetIdentities.has(idStr)) continue
      const writable = isFdWritable(pid, fdName)
      if (!opts.writeOnly || writable) {
        handles.push({ pid, fd: fdName, identity: idStr, writable })
      }
    }
  }
  return { ok: true, handles }
}

const yieldProc = () => new Promise<void>((r) => setImmediate(r))

// P2-02: Non-blocking, event-loop-yielding async variants for `runGcAsync()`!
export async function checkOpenHandlesUnderAsync(
  dirPath: string,
): Promise<{ ok: true; handles: OpenDirHandle[] } | { ok: false; reason: string }> {
  const pidList = listOwnReadablePids()
  if (!pidList.ok) return pidList

  const normalized = dirPath.endsWith(sep) ? dirPath.slice(0, -1) : dirPath
  const prefix = normalized + sep
  const matchesTarget = (raw: string) => {
    const cleaned = raw.endsWith(' (deleted)') ? raw.slice(0, -10) : raw
    return cleaned === normalized || cleaned.startsWith(prefix)
  }

  const handles: OpenDirHandle[] = []
  for (let i = 0; i < pidList.pids.length; i++) {
    if (i > 0 && i % 16 === 0) await yieldProc()
    const pid = pidList.pids[i]
    const base = '/proc/' + pid
    try {
      const cwd = readlinkSync(base + '/cwd')
      if (matchesTarget(cwd)) {
        handles.push({ pid, kind: 'cwd', target: cwd })
      }
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        continue
      }
      return { ok: false, reason: 'Cannot inspect cwd of pid ' + pid + ': ' + String(e) }
    }

    let fds: string[]
    try {
      fds = readdirSync(base + '/fd')
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        continue
      }
      return { ok: false, reason: 'Cannot inspect fd table of pid ' + pid + ': ' + String(e) }
    }
    for (const fdName of fds) {
      try {
        const target = readlinkSync(join(base, 'fd', fdName))
        if (matchesTarget(target)) {
          handles.push({ pid, kind: 'fd', fd: fdName, target })
        }
      } catch (e: any) {
        if (e?.code === 'ENOENT' || e?.code === 'ESRCH') continue
      }
    }
  }
  return { ok: true, handles }
}

export async function checkOpenInodeHandlesAsync(
  targetIdentities: Set<string>,
  opts: { writeOnly?: boolean } = {},
): Promise<{ ok: true; handles: OpenInodeHandle[] } | { ok: false; reason: string }> {
  if (targetIdentities.size === 0) return { ok: true, handles: [] }
  const pidList = listOwnReadablePids()
  if (!pidList.ok) return pidList

  const handles: OpenInodeHandle[] = []
  for (let i = 0; i < pidList.pids.length; i++) {
    if (i > 0 && i % 16 === 0) await yieldProc()
    const pid = pidList.pids[i]
    const fdDir = '/proc/' + pid + '/fd'
    let fds: string[]
    try {
      fds = readdirSync(fdDir)
    } catch (e: any) {
      if (e?.code === 'ENOENT' || e?.code === 'ESRCH' || e?.code === 'EACCES' || e?.code === 'EPERM') {
        continue
      }
      return { ok: false, reason: 'Cannot inspect fd table of pid ' + pid + ': ' + String(e) }
    }
    for (const fdName of fds) {
      let st
      try {
        st = statSync(join(fdDir, fdName), { bigint: true })
      } catch {
        continue
      }
      const idStr = st.dev + '-' + st.ino
      if (!targetIdentities.has(idStr)) continue
      const writable = isFdWritable(pid, fdName)
      if (!opts.writeOnly || writable) {
        handles.push({ pid, fd: fdName, identity: idStr, writable })
      }
    }
  }
  return { ok: true, handles }
}
