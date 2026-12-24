import {
  mkdirSync,
  writeFileSync,
  renameSync,
  openSync,
  closeSync,
  fsyncSync,
  readFileSync,
  statSync,
  realpathSync,
} from 'node:fs'
import { createHash, randomUUID } from 'node:crypto'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

const base = (variable: string, fallback: string) =>
  resolve(process.env[variable] || join(homedir(), fallback), 'omen')
export const state = base('XDG_STATE_HOME', '.local/state')
export const conf = base('XDG_CONFIG_HOME', '.config')
export const configPath = join(conf, 'models.jsonc')
export const socket = join(state, 'omend.sock')
export const adminSocket = join(state, 'admin.sock')
export const portable = process.platform === 'linux' && process.env.OMEN_SUPERVISION === 'process'
export function groupAlive(pid: number) {
  check(Number.isSafeInteger(pid) && pid > 1, 'Invalid process group')
  try {
    process.kill(-pid, 0)
    return true
  } catch (e: any) {
    if (e.code === 'ESRCH') return false
    throw e
  }
}
export const id = () => randomUUID()
export const hash = (data: string | Buffer) => createHash('sha256').update(data).digest('hex')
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
export function atomic(path: string, body: string | Buffer) {
  const tmp = path + '.' + id()
  writeFileSync(tmp, body, { mode: 0o600, flag: 'wx', flush: true })
  renameSync(tmp, path)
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
  writeFileSync(tmp, body, { mode: 0o600, flag: 'wx' })
  renameSync(tmp, path)
}
// Exclusive durable fence: creates the file with wx+flush and fsyncs its parent directory entry.
export function writeExclusiveDurable(path: string, body: string | Buffer) {
  writeFileSync(path, body, { flag: 'wx', mode: 0o600, flush: true })
  const f = openSync(dirname(path), 'r')
  try {
    fsyncSync(f)
  } finally {
    closeSync(f)
  }
}
export function json(path: string) {
  return JSON.parse(readFileSync(path, 'utf8'))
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
