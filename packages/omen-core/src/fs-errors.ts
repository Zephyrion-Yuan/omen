// Zero-npm-dependency filesystem & transient-error helpers.
// Keep strictly free of external package imports: transitively imported inside
// the isolated `engine.js` sandbox (`/opt/omen`, mounted without `node_modules`).
import { closeSync, constants, fstatSync, lstatSync, openSync, readSync } from 'node:fs'

export class OperationalFsError extends Error {
  readonly code?: string
  constructor(message: string, code?: string) {
    super(code && !message.startsWith(code + ':') ? code + ': ' + message : message)
    this.name = 'OperationalFsError'
    this.code = code
  }
}

const TRANSIENT_FS_CODES = new Set([
  'EIO',
  'EMFILE',
  'ENFILE',
  'EAGAIN',
  'EBUSY',
  'ENOMEM',
  'ENOBUFS',
  'ETIMEDOUT',
])

export function isTransientFsError(e: unknown): boolean {
  const msg = e instanceof Error ? e.message : typeof e === 'string' ? e : ''
  const code = (e as any)?.code
  const syscall = typeof (e as any)?.syscall === 'string' ? (e as any).syscall : ''
  // R55 P1-07 & R56 P1-04: Deterministic subprocess stdout/stderr `maxBuffer` overflow sets
  // `code='ENOBUFS'` (including `spawnSync git ENOBUFS`) — NEVER classify output overflow as transient!
  if (
    code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' ||
    /maxBuffer length exceeded/i.test(msg) ||
    (code === 'ENOBUFS' &&
      (syscall.startsWith('spawnSync') || /\bspawnSync\b.*\bENOBUFS\b/.test(msg)))
  ) {
    return false
  }
  if (e instanceof OperationalFsError || (e as any)?.name === 'OperationalFsError') return true
  if (typeof code === 'string' && TRANSIENT_FS_CODES.has(code)) return true
  return /^(?:OperationalFsError: )?(?:EIO|EMFILE|ENFILE|EAGAIN|EBUSY|ENOMEM|ENOBUFS|ETIMEDOUT)\b/.test(
    msg,
  )
}

// R55 P1-08 & R56 P1-04/P1-07: Shared classifier distinguishing deterministic subprocess maxBuffer
// overflow (`false`) from genuine transient FS or Git subprocess I/O errors (`true`) across
// `gitState()`, `recoverAllocatedWorkspace()`, `computeGitGcInventory()`, `copy.ts`, and `sandbox.ts`!
export function isTransientGitSubprocessError(e: unknown): boolean {
  const msg = e instanceof Error ? e.message : typeof e === 'string' ? e : ''
  const code = (e as any)?.code
  const syscall = typeof (e as any)?.syscall === 'string' ? (e as any).syscall : ''
  if (
    code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' ||
    /maxBuffer length exceeded/i.test(msg) ||
    (code === 'ENOBUFS' &&
      (syscall.startsWith('spawnSync') || /\bspawnSync\b.*\bENOBUFS\b/.test(msg)))
  ) {
    return false
  }
  if (isTransientFsError(e)) return true
  const rawStderr = (e as any)?.stderr
  const stderrText = Buffer.isBuffer(rawStderr)
    ? rawStderr.toString('utf8')
    : typeof rawStderr === 'string'
      ? rawStderr
      : ''
  const combined = stderrText + '\n' + msg
  return /Input\/output error|Too many open files|File table overflow|Cannot allocate memory|Resource temporarily unavailable|Device or resource busy|Operation timed out|Connection timed out|\b(?:EIO|EMFILE|ENFILE|ENOMEM|EAGAIN|EBUSY|ETIMEDOUT)\b/i.test(
    combined,
  )
}

// R36 P1-05 & R53 P1-03: Identify transient SQLite busy/locked/I/O/protocol/nomem errors
// (including extended numeric SQLite result codes via `code & 0xff`) so ownership recording and
// host-event replay defer cleanly instead of discarding unread events or dropping ownership!
export function isTransientDbError(e: unknown): boolean {
  const raw = (e as any)?.errcode ?? (e as any)?.code
  if (typeof raw === 'number') {
    const primary = raw & 0xff
    if (primary === 5 || primary === 6 || primary === 7 || primary === 10 || primary === 15) {
      return true
    }
  }
  if (
    typeof raw === 'string' &&
    /^(?:SQLITE_BUSY|SQLITE_LOCKED|SQLITE_IOERR|SQLITE_NOMEM|SQLITE_PROTOCOL)/.test(raw)
  ) {
    return true
  }
  const msg = e instanceof Error ? e.message : typeof e === 'string' ? e : ''
  return /database is locked|database table is locked|disk I\/O error|SQLITE_BUSY|SQLITE_LOCKED|SQLITE_IOERR|SQLITE_PROTOCOL/i.test(
    msg,
  )
}

// R38 P1-07: Throwing metadata probe distinguishing confirmed absence (`ENOENT`/`ENOTDIR`) from
// operational filesystem errors so lookup failures NEVER collapse into `false` and falsely prove
// non-launch!
export function probeFileExistsStrict(p: string): boolean {
  try {
    lstatSync(p)
    return true
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') return false
    throw new OperationalFsError(
      'Filesystem error probing ' + p + ': ' + (e?.message ?? String(e)),
      e?.code,
    )
  }
}

// R55 P2-13: Archive-specific strict probe requiring a genuine regular file (`st.isFile()` via
// `lstatSync`, rejecting symlinks/FIFOs/directories) while propagating operational FS errors!
export function probeRegularFileExistsStrict(p: string): boolean {
  try {
    return lstatSync(p).isFile()
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') return false
    throw new OperationalFsError(
      'Filesystem error probing ' + p + ': ' + (e?.message ?? String(e)),
      e?.code,
    )
  }
}

export type NonBlockingReadResult =
  | { ok: true; data: Buffer }
  | { ok: false; missing: boolean; sizeMismatch?: boolean; code?: string; reason: string }

// R38 P1-08 & P2-01: Descriptor-validated, `O_NONBLOCK | O_NOFOLLOW`, bounded regular-file reader
// that rejects special files (FIFOs/sockets/symlinks) and size mismatches BEFORE reading bytes,
// loops to EOF, and rejects concurrent growth or truncation!
export function readRegularFileNonBlockingSync(
  p: string,
  maxBytes: number,
  opts?: { throwTransient?: boolean; expectExactSize?: number },
): NonBlockingReadResult {
  let fd: number | undefined
  try {
    const flags = constants.O_RDONLY | (constants.O_NONBLOCK ?? 0) | (constants.O_NOFOLLOW ?? 0)
    fd = openSync(p, flags)
    const st = fstatSync(fd)
    if (!st.isFile()) {
      return {
        ok: false,
        missing: false,
        code: st.isDirectory() ? 'EISDIR' : undefined,
        reason: 'not a regular file',
      }
    }
    if (opts?.expectExactSize !== undefined && st.size !== opts.expectExactSize) {
      return { ok: false, missing: false, sizeMismatch: true, reason: 'size mismatch' }
    }
    if (st.size > maxBytes) {
      return { ok: false, missing: false, reason: 'exceeds max size' }
    }
    const chunks: Buffer[] = []
    let total = 0
    const chunkSize = Math.min(65536, Math.max(4096, st.size + 1))
    const tmp = Buffer.allocUnsafe(chunkSize)
    for (;;) {
      const n = readSync(fd, tmp, 0, tmp.length, null)
      if (n === 0) break
      total += n
      if (total > st.size || total > maxBytes) {
        if (opts?.throwTransient) {
          throw new OperationalFsError('Concurrent file growth while reading ' + p, 'EAGAIN')
        }
        return { ok: false, missing: false, reason: 'concurrent growth' }
      }
      chunks.push(Buffer.from(tmp.subarray(0, n)))
    }
    const stAfter = fstatSync(fd)
    if (total !== st.size || stAfter.size !== st.size) {
      if (opts?.throwTransient) {
        throw new OperationalFsError('Concurrent file size change while reading ' + p, 'EAGAIN')
      }
      return { ok: false, missing: false, reason: 'concurrent size change' }
    }
    const data = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, total)
    return { ok: true, data }
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
      return { ok: false, missing: true, reason: 'missing' }
    }
    if (opts?.throwTransient && isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error reading ' + p + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    return { ok: false, missing: false, code: e?.code, reason: e?.message ?? String(e) }
  } finally {
    if (fd !== undefined) {
      try {
        closeSync(fd)
      } catch {}
    }
  }
}
