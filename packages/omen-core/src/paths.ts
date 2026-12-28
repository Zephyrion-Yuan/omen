import {
  constants,
  fstatSync,
  mkdirSync,
  writeFileSync,
  renameSync,
  openSync,
  closeSync,
  fsyncSync,
  readFileSync,
  statSync,
  realpathSync,
  unlinkSync,
} from 'node:fs'
import { createHash, randomUUID } from 'node:crypto'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

export const id = () => randomUUID()
export const hash = (data: string | Buffer) => createHash('sha256').update(data).digest('hex')
const darwinSystemPrefix = (p: string): string => {
  if (process.platform !== 'darwin') return p
  for (const prefix of ['/var', '/tmp', '/etc']) {
    if (p === prefix || p.startsWith(prefix + '/')) {
      try {
        const real = realpathSync(prefix)
        if (real !== prefix) return real + p.slice(prefix.length)
      } catch {}
    }
  }
  return p
}
const base = (variable: string, fallback: string) =>
  darwinSystemPrefix(resolve(process.env[variable] || join(homedir(), fallback), 'omen'))
export const state = base('XDG_STATE_HOME', '.local/state')
export const conf = base('XDG_CONFIG_HOME', '.config')
export const configPath = join(conf, 'models.jsonc')
// macOS limits sockaddr_un.sun_path to 103 bytes (+ NUL). Normal state paths fit directly
// inside `state`; only long state paths (e.g. /private/var/folders/.../T/...) spill sockets
// into a deterministic, UID-owned 0700 directory under /private/tmp.
export function resolveSocketDir(
  stateDir: string,
  platform: NodeJS.Platform = process.platform,
  uid = typeof process.getuid === 'function' ? process.getuid() : 0,
): string {
  if (platform !== 'darwin') return stateDir
  const sampleHostSock = join(stateDir, 'h-' + '0'.repeat(36) + '.sock')
  if (Buffer.byteLength(sampleHostSock) <= 100) return stateDir
  let tmpBase = '/tmp'
  try {
    tmpBase = realpathSync('/tmp')
  } catch {}
  return join(tmpBase, `om-${uid}-${hash(stateDir).slice(0, 12)}`)
}
export const socketDir = resolveSocketDir(state)
export const socket = join(socketDir, 'omend.sock')
export const adminSocket = join(socketDir, 'admin.sock')
export const portable =
  process.platform === 'darwin' ||
  (process.platform === 'linux' && process.env.OMEN_SUPERVISION === 'process')
export function groupAlive(pid: number) {
  check(Number.isSafeInteger(pid) && pid > 1 && pid <= 0x7fffffff, 'Invalid process group')
  try {
    process.kill(-pid, 0)
    return true
  } catch (e: any) {
    if (e.code === 'ESRCH') return false
    throw e
  }
}
export const err = (e: unknown) => (e instanceof Error ? e.message : String(e))
export function prepareFailure(e: unknown) {
  return {
    answer: '',
    fault: 'prepare',
    prepareFailed: true,
    reason: 'PREPARE_FAILED: ' + err(e),
  } as const
}
export function check(condition: unknown, reason: string): asserts condition {
  if (!condition) throw Error(reason)
}
export function privateDir(path: string) {
  mkdirSync(path, { recursive: true, mode: 0o700 })
  const st = statSync(path)
  check(
    st.isDirectory() &&
      st.uid === process.getuid?.() &&
      !(st.mode & 0o077) &&
      realpathSync(path) === path,
    'Private directory required: ' + path,
  )
  return path
}
export const dir = (attempt: string) => join(state, 'runs', attempt)
export function atomic(path: string, body: string | Buffer, onRenamed?: () => void) {
  const tmp = path + '.' + id()
  try {
    writeFileSync(tmp, body, { mode: 0o600, flag: 'wx', flush: true })
    renameSync(tmp, path)
  } catch (e) {
    try {
      unlinkSync(tmp)
    } catch {}
    throw e
  }
  onRenamed?.()
  const f = openSync(dirname(path), 'r')
  try {
    fsyncSync(f)
  } finally {
    closeSync(f)
  }
}
// Atomic rename without per-file fsync for artifacts already fenced by SQLite WAL or result/claimed.
export function atomicFast(path: string, body: string | Buffer) {
  const tmp = path + '.' + id()
  try {
    writeFileSync(tmp, body, { mode: 0o600, flag: 'wx' })
    renameSync(tmp, path)
  } catch (e) {
    try {
      unlinkSync(tmp)
    } catch {}
    throw e
  }
}
// Exclusive durable fence: creates the file with wx+flush and fsyncs its immediate directory
// PLUS its enclosing `runs/` and `state/` directory entries (R44 P1-10) so a power loss can
// never lose a newly created attempt directory entry while the SQLite outbox stays pending!
function fsyncDirBestEffort(p: string) {
  const f = openSync(p, 'r')
  try {
    fsyncSync(f)
  } finally {
    closeSync(f)
  }
}
export function writeExclusiveDurable(path: string, body: string | Buffer) {
  writeFileSync(path, body, { flag: 'wx', mode: 0o600, flush: true })
  const parent = dirname(path)
  fsyncDirBestEffort(parent)
  const grandParent = dirname(parent)
  if (grandParent !== parent) {
    fsyncDirBestEffort(grandParent)
    const rootDir = dirname(grandParent)
    if (rootDir !== grandParent && rootDir === state) {
      fsyncDirBestEffort(rootDir)
    }
  }
}
// R46 P1-04: Nonblocking, descriptor-validated JSON reader (`O_NONBLOCK | O_NOFOLLOW` +
// `fstatSync` regular-file & size check) so a FIFO at `job`/`result` can never hang a supervisor!
export function json(path: string) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const st = fstatSync(fd)
    check(st.isFile(), 'Expected regular JSON file: ' + path)
    check(st.size <= 64 * 1024 * 1024, 'JSON file too large: ' + path)
    return JSON.parse(readFileSync(fd, 'utf8'))
  } finally {
    closeSync(fd)
  }
}
export function stable(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(stable).join(',') + ']'
  if (value && typeof value === 'object')
    return (
      '{' +
      Object.keys(value)
        .sort()
        .map((k) => JSON.stringify(k) + ':' + stable((value as Record<string, unknown>)[k]))
        .join(',') +
      '}'
    )
  return JSON.stringify(value)
}

// R52 P2-10 & R53 P2-08: Incremental event-loop-yielding SHA-256 canonical digest that produces
// the exact byte-for-byte identical digest as `hash(stable(value))` without allocating a giant
// serialized string or blocking the scheduler thread on large manifests OR multi-MiB strings!
const STREAM_STRING_CHUNK = 65536
export async function hashStableAsync(value: unknown, yieldEvery = 128): Promise<string> {
  const h = createHash('sha256')
  let ops = 0
  const streamString = async (s: string): Promise<void> => {
    if (s.length <= STREAM_STRING_CHUNK) {
      h.update(JSON.stringify(s))
      return
    }
    h.update('"')
    let off = 0
    while (off < s.length) {
      let end = Math.min(s.length, off + STREAM_STRING_CHUNK)
      if (end < s.length) {
        const last = s.charCodeAt(end - 1)
        const next = s.charCodeAt(end)
        // R54 P2-13: Only extend across the chunk boundary when `last` and `next` form a genuine
        // UTF-16 surrogate pair (`0xD800..0xDBFF` followed by `0xDC00..0xDFFF`) so a lone high
        // surrogate followed by a valid pair never splits the pair!
        if (last >= 0xd800 && last <= 0xdbff && next >= 0xdc00 && next <= 0xdfff) end++
      }
      const chunk = JSON.stringify(s.slice(off, end))
      h.update(chunk.slice(1, -1))
      off = end
      if (off < s.length) {
        ops = 0
        await new Promise<void>((r) => setImmediate(r))
      }
    }
    h.update('"')
  }
  const write = async (v: unknown): Promise<void> => {
    if (typeof v === 'string') {
      await streamString(v)
      return
    }
    if (Array.isArray(v)) {
      h.update('[')
      for (let i = 0; i < v.length; i++) {
        if (i > 0) h.update(',')
        const item = v[i]
        if (Array.isArray(item)) {
          await write(item)
        } else if (typeof item === 'string' && item.length > STREAM_STRING_CHUNK) {
          await streamString(item)
        } else {
          const s = stable(item)
          if (s !== undefined) h.update(s)
        }
        if (++ops >= yieldEvery) {
          ops = 0
          await new Promise<void>((r) => setImmediate(r))
        }
      }
      h.update(']')
      return
    }
    if (v && typeof v === 'object') {
      h.update('{')
      const keys = Object.keys(v).sort()
      for (let i = 0; i < keys.length; i++) {
        if (i > 0) h.update(',')
        const k = keys[i]
        h.update(JSON.stringify(k) + ':')
        const child = (v as Record<string, unknown>)[k]
        if (child && typeof child === 'object') {
          await write(child)
        } else if (typeof child === 'string' && child.length > STREAM_STRING_CHUNK) {
          await streamString(child)
        } else {
          h.update(String(stable(child)))
        }
        if (++ops >= yieldEvery) {
          ops = 0
          await new Promise<void>((r) => setImmediate(r))
        }
      }
      h.update('}')
      return
    }
    const s = stable(v)
    h.update(s ?? '')
  }
  await write(value)
  return h.digest('hex')
}
