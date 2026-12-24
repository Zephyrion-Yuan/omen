import { existsSync, readdirSync, readFileSync, readlinkSync, statSync } from 'node:fs'
import { execFile, spawnSync } from 'node:child_process'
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

function parseLsofDirHandles(stdout: string): OpenDirHandle[] {
  const handles: OpenDirHandle[] = []
  let curPid = 0
  let curFd = ''
  for (const line of stdout.split('\n')) {
    if (!line) continue
    const tag = line[0]
    const val = line.slice(1)
    if (tag === 'p') curPid = Number(val)
    else if (tag === 'f') curFd = val
    else if (tag === 'n' && curPid > 0) {
      handles.push(
        curFd === 'cwd'
          ? { pid: curPid, kind: 'cwd', target: val }
          : { pid: curPid, kind: 'fd', fd: curFd, target: val },
      )
    }
  }
  return handles
}

function parseLsofInodeHandles(
  stdout: string,
  targetIdentities: Set<string>,
  opts: { writeOnly?: boolean } = {},
): OpenInodeHandle[] {
  const handles: OpenInodeHandle[] = []
  let curPid = 0
  let curFd = ''
  let curAccess = ''
  let curDev = ''
  let curIno = ''
  const flush = () => {
    if (!curPid || !curFd || !curIno) return
    let idStr = ''
    if (curDev) {
      try {
        idStr = BigInt(curDev).toString() + '-' + curIno
      } catch {}
    }
    if (idStr && targetIdentities.has(idStr)) {
      const writable = curAccess === 'w' || curAccess === 'u'
      if (!opts.writeOnly || writable) {
        handles.push({ pid: curPid, fd: curFd, identity: idStr, writable })
      }
    }
    curFd = ''
    curAccess = ''
    curDev = ''
    curIno = ''
  }
  for (const line of stdout.split('\n')) {
    if (!line) continue
    const tag = line[0]
    const val = line.slice(1)
    if (tag === 'p') {
      flush()
      curPid = Number(val)
    } else if (tag === 'f') {
      flush()
      curFd = val
    } else if (tag === 'a') {
      curAccess = val
    } else if (tag === 'D') {
      curDev = val
    } else if (tag === 'i') {
      curIno = val
    }
  }
  flush()
  return handles
}

function runLsofAsync(
  args: string[],
  timeout: number,
  maxBuffer: number,
): Promise<{ ok: true; stdout: string } | { ok: false; reason: string }> {
  return new Promise((resolve) => {
    execFile(
      '/usr/sbin/lsof',
      args,
      { encoding: 'utf8', timeout, maxBuffer },
      (error, stdout, stderr) => {
        const out = typeof stdout === 'string' ? stdout : ''
        const errOut = typeof stderr === 'string' ? stderr.trim() : ''
        if (!error) return resolve({ ok: true, stdout: out })
        const code = (error as any).code
        const killed = (error as any).killed
        // Apple lsof exits 1 with empty stdout AND empty stderr when no handles match;
        // non-empty stderr on exit 1 indicates a real inspection error (e.g. EACCES/ENOENT) and MUST fail closed!
        if (!killed && code === 1 && !out.trim() && !errOut) {
          return resolve({ ok: true, stdout: '' })
        }
        return resolve({
          ok: false,
          reason: errOut
            ? 'lsof failed: ' + errOut
            : typeof code === 'number'
              ? 'lsof exited ' + String(code)
              : 'lsof failed: ' + String(error),
        })
      },
    )
  })
}

function checkOpenHandlesUnderDarwin(
  dirPath: string,
): { ok: true; handles: OpenDirHandle[] } | { ok: false; reason: string } {
  const res = spawnSync('/usr/sbin/lsof', ['-F', 'pfn', '-n', '-P', '+D', dirPath], {
    encoding: 'utf8',
    timeout: 5000,
    maxBuffer: 8 * 1024 * 1024,
  })
  if (res.error) return { ok: false, reason: 'lsof failed: ' + String(res.error) }
  const errOut = typeof res.stderr === 'string' ? res.stderr.trim() : ''
  // lsof returns 1 with empty stdout AND empty stderr when no open files match +D.
  if (res.status !== 0 && !(res.status === 1 && !res.stdout.trim() && !errOut)) {
    return {
      ok: false,
      reason: errOut ? 'lsof failed: ' + errOut : 'lsof exited ' + String(res.status),
    }
  }
  return { ok: true, handles: parseLsofDirHandles(res.stdout) }
}

function checkOpenInodeHandlesDarwin(
  targetIdentities: Set<string>,
  opts: { writeOnly?: boolean } = {},
): { ok: true; handles: OpenInodeHandle[] } | { ok: false; reason: string } {
  if (targetIdentities.size === 0) return { ok: true, handles: [] }
  const uid = typeof process.getuid === 'function' ? String(process.getuid()) : ''
  const args = ['-F', 'pfaDin', '-n', '-P', ...(uid ? ['-u', uid] : [])]
  const res = spawnSync('/usr/sbin/lsof', args, {
    encoding: 'utf8',
    timeout: 8000,
    maxBuffer: 16 * 1024 * 1024,
  })
  if (res.error) return { ok: false, reason: 'lsof failed: ' + String(res.error) }
  const errOut = typeof res.stderr === 'string' ? res.stderr.trim() : ''
  if (res.status !== 0 && !(res.status === 1 && !res.stdout.trim() && !errOut)) {
    return {
      ok: false,
      reason: errOut ? 'lsof failed: ' + errOut : 'lsof exited ' + String(res.status),
    }
  }
  return { ok: true, handles: parseLsofInodeHandles(res.stdout, targetIdentities, opts) }
}

async function checkOpenHandlesUnderDarwinAsync(
  dirPath: string,
): Promise<{ ok: true; handles: OpenDirHandle[] } | { ok: false; reason: string }> {
  const res = await runLsofAsync(['-F', 'pfn', '-n', '-P', '+D', dirPath], 5000, 8 * 1024 * 1024)
  if (!res.ok) return res
  return { ok: true, handles: parseLsofDirHandles(res.stdout) }
}

async function checkOpenInodeHandlesDarwinAsync(
  targetIdentities: Set<string>,
  opts: { writeOnly?: boolean } = {},
): Promise<{ ok: true; handles: OpenInodeHandle[] } | { ok: false; reason: string }> {
  if (targetIdentities.size === 0) return { ok: true, handles: [] }
  const uid = typeof process.getuid === 'function' ? String(process.getuid()) : ''
  const args = ['-F', 'pfaDin', '-n', '-P', ...(uid ? ['-u', uid] : [])]
  const res = await runLsofAsync(args, 8000, 16 * 1024 * 1024)
  if (!res.ok) return res
  return { ok: true, handles: parseLsofInodeHandles(res.stdout, targetIdentities, opts) }
}

// Check all same-UID processes for ANY open file descriptor or cwd pointing inside `dirPath`.
// Fail-closed: if `/proc` or a same-UID process's fd table cannot be inspected, returns `ok: false`.
export function checkOpenHandlesUnder(
  dirPath: string,
): { ok: true; handles: OpenDirHandle[] } | { ok: false; reason: string } {
  if (process.platform === 'darwin') return checkOpenHandlesUnderDarwin(dirPath)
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
  if (process.platform === 'darwin') return checkOpenInodeHandlesDarwin(targetIdentities, opts)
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
  if (process.platform === 'darwin') {
    return checkOpenHandlesUnderDarwinAsync(dirPath)
  }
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
  if (process.platform === 'darwin') {
    return checkOpenInodeHandlesDarwinAsync(targetIdentities, opts)
  }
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
