import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  chmodSync,
  closeSync,
  constants,
  fchmodSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readlinkSync,
  readSync,
  realpathSync,
  rmSync,
  statSync,
  writeSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { basename, dirname, isAbsolute, join, posix, relative, resolve, sep } from 'node:path'
import type { ContextEvidence, ContextSpec, Job, Outcome, WorkspaceLease } from './types.js'

export type GeminiContextGitDiff =
  | 'working'
  | 'staged'
  | { mode: 'working' | 'staged' | 'ref'; ref?: string }

export interface GeminiContextInput {
  files?: string[]
  gitDiff?: GeminiContextGitDiff
  includeWriterDiff?: boolean
}

export type GeminiContextFileEvidence = ContextEvidence['files'][number]
export type GeminiContextEvidence = ContextEvidence

export interface PreparedGeminiContext {
  files: string[]
  bundleDir?: string
  bundleFiles?: string[]
  gitDiff?: GeminiContextGitDiff
  extraPromptPrefix?: string
  evidence: GeminiContextEvidence
}

export const MAX_GEMINI_OUTPUT_BYTES = 16 * 1024 * 1024
export const MAX_DIFF_BYTES = 16 * 1024 * 1024

const MAX_CONTEXT_FILES = 64
const MAX_CONTEXT_TOTAL_BYTES = 32 * 1024 * 1024
const PNG_SIGNATURE = Buffer.from('89504e470d0a1a0a', 'hex')
const CODE_REVIEW_ROLES = new Set(['strict_auditor', 'sanitized_auditor'])

export function isCodeReviewRole(role?: string): boolean {
  return typeof role === 'string' && CODE_REVIEW_ROLES.has(role)
}

// Match gemini-run-mcp a2b7dd1 sniffBinaryMime on the exact bytes we seal.
function isNativeMedia(buf: Buffer): boolean {
  if (buf.length < 4) return false
  const header = buf.toString('ascii', 0, 12)
  if (buf.subarray(0, 8).equals(PNG_SIGNATURE)) return true
  if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return true
  if (/^(GIF8[79]a|%PDF-|ID3)/.test(header)) return true
  if (header.startsWith('RIFF') && /^(WEBP|WAVE)$/.test(header.slice(8))) return true
  if (header.slice(4, 8) === 'ftyp' && /^(isom|iso2|mp41|mp42|avc1|m4v |qt  )$/i.test(header.slice(8)))
    return true
  // MPEG audio frame, excluding the UTF-16LE BOM and reserved header fields.
  return (
    buf[0] === 0xff && buf[1] !== 0xfe && (buf[1] & 0xe0) === 0xe0 &&
    (buf[1] & 0x18) !== 0x08 && (buf[1] & 0x06) !== 0 &&
    (buf[2] & 0xf0) !== 0xf0 && (buf[2] & 0xf0) !== 0 && (buf[2] & 0x0c) !== 0x0c
  )
}

function deliveryFailure(ev: ContextEvidence): string | undefined {
  // Older servers can omit telemetry. Check only explicitly reported pairs.
  if (
    ev.totalBytes + ev.gitDiffBytes > 0 &&
    ((ev.inlineEncodedBytes === 0 && ev.uploadedFiles === 0) ||
      (ev.filesDelivered === 0 && ev.bytesDelivered === 0))
  ) return 'Gemini reported zero context delivery for a non-empty bundle'
  const expectedText = ev.expectedTextFiles ?? ev.expectedFiles
  if (
    typeof expectedText === 'number' &&
    typeof ev.sentFiles === 'number' &&
    typeof ev.unchangedFiles === 'number'
  ) {
    const accounted = ev.sentFiles + ev.unchangedFiles
    if (accounted < expectedText) return `Gemini accounted for ${accounted} of ${expectedText} text files`
  }
  if (ev.expectedMediaFiles && typeof ev.uploadedFiles === 'number') {
    // In bundle mode one upload is the text manifest, even on an unchanged resume.
    const media = Math.max(0, ev.uploadedFiles - Number(ev.mode === 'bundle'))
    if (media < ev.expectedMediaFiles) return `Gemini uploaded ${media} of ${ev.expectedMediaFiles} media files`
  }
}

export function hasVerifiedContextEvidence(ev?: ContextEvidence): boolean {
  return (
    !!ev &&
    Array.isArray(ev.files) &&
    (ev.files.length > 0 || ev.gitDiffBytes > 0) &&
    ev.totalBytes + ev.gitDiffBytes > 0 &&
    !ev.truncated &&
    !deliveryFailure(ev)
  )
}

export function enforceGeminiContextEvidence(j: Job, out: Outcome): Outcome {
  if (j.workspace.writer || j.endpoint.engine !== 'gemini' || out.fault) return out
  const needsContext =
    (isCodeReviewRole(j.role) && !j.session) ||
    Boolean(j.requireContext) ||
    Boolean(j.expectedWriter)
  const ev = out.contextEvidence
  const undelivered = ev && deliveryFailure(ev)
  if (!undelivered && (!needsContext || hasVerifiedContextEvidence(ev))) return out
  return {
    ...out,
    fault: 'task',
    verified: false,
    verifiedDigest: undefined,
    reason: 'GEMINI_CONTEXT_EVIDENCE_MISSING: ' +
      (undelivered ?? 'review completed without verified context delivery'),
  }
}

function sha256Hex(data: Buffer | string): string {
  return createHash('sha256').update(data).digest('hex')
}

function validateGitRef(ref: unknown): string {
  if (typeof ref !== 'string' || ref.trim().length === 0) {
    throw new Error('GEMINI_CONTEXT_INVALID_REF: git diff ref must be a non-empty string')
  }
  if (ref.includes('\0') || /[\s\r\n]/.test(ref)) {
    throw new Error(`GEMINI_CONTEXT_INVALID_REF: git diff ref contains invalid characters: ${ref}`)
  }
  if (ref.startsWith('-')) {
    throw new Error(`GEMINI_CONTEXT_INVALID_REF: git diff ref must not start with "-": ${ref}`)
  }
  return ref
}

function resolveGitDiffArgs(gitDiff: GeminiContextGitDiff): { args: string[]; source: string } {
  if (gitDiff === 'working') return { args: [], source: 'working' }
  if (gitDiff === 'staged') return { args: ['--cached'], source: 'staged' }
  if (gitDiff && typeof gitDiff === 'object') {
    if (gitDiff.mode === 'working') return { args: [], source: 'working' }
    if (gitDiff.mode === 'staged') return { args: ['--cached'], source: 'staged' }
    if (gitDiff.mode === 'ref') {
      const cleanRef = validateGitRef(gitDiff.ref)
      return { args: [cleanRef], source: `ref:${cleanRef}` }
    }
  }
  throw new Error('GEMINI_CONTEXT_INVALID_GIT_DIFF: unsupported gitDiff specification')
}

function isGitWorkTree(realCwd: string): boolean {
  try {
    const out = execFileSync('git', ['rev-parse', '--is-inside-work-tree'], {
      cwd: realCwd,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    return out.trim() === 'true'
  } catch {
    return false
  }
}

function isValidGitRev(realCwd: string, rev: string): boolean {
  try {
    execFileSync('git', ['rev-parse', '--verify', '--quiet', rev], {
      cwd: realCwd,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    return true
  } catch {
    return false
  }
}

function openReadFlags(): number {
  return (
    constants.O_RDONLY |
    (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0) |
    (typeof constants.O_NONBLOCK === 'number' ? constants.O_NONBLOCK : 0)
  )
}

interface RegularFileErrorCodes {
  missing: string
  symlink: string
  notFile: string
  hardlink: string
  tooLarge: string
}

function readRegularFileNoFollow(
  filePath: string,
  maxBytes: number,
  label: string,
  codes: RegularFileErrorCodes,
): { buffer: Buffer; mode: number } {
  let lst
  try {
    lst = lstatSync(filePath)
  } catch (err) {
    throw new Error(
      `${codes.missing}: file does not exist: ${label} (${err instanceof Error ? err.message : String(err)})`,
    )
  }
  if (lst.isSymbolicLink()) {
    throw new Error(`${codes.symlink}: refusing to read symlink: ${label}`)
  }
  if (!lst.isFile()) {
    throw new Error(`${codes.notFile}: path is not a regular file: ${label}`)
  }

  let fd: number
  try {
    fd = openSync(filePath, openReadFlags())
  } catch (err: any) {
    if (err?.code === 'ELOOP') {
      throw new Error(`${codes.symlink}: refusing to follow symlink: ${label}`)
    }
    if (err?.code === 'ENOENT') {
      throw new Error(`${codes.missing}: file does not exist: ${label}`)
    }
    throw new Error(
      `${codes.missing}: cannot open file: ${label} (${err instanceof Error ? err.message : String(err)})`,
    )
  }

  try {
    const st = fstatSync(fd)
    if (!st.isFile()) {
      throw new Error(`${codes.notFile}: opened path is not a regular file: ${label}`)
    }
    if (st.nlink !== 1) {
      throw new Error(
        `${codes.hardlink}: refusing to read hardlinked file (nlink=${st.nlink}): ${label}`,
      )
    }
    if (st.size > maxBytes) {
      throw new Error(
        `${codes.tooLarge}: file (${st.size} bytes) exceeds limit (${maxBytes} bytes): ${label}`,
      )
    }

    const chunks: Buffer[] = []
    let total = 0
    const chunkSize = Math.min(64 * 1024, Math.max(1024, Math.floor(maxBytes) + 1))
    const scratch = Buffer.allocUnsafe(chunkSize)
    while (true) {
      const n = readSync(fd, scratch, 0, scratch.length, null)
      if (n === 0) break
      total += n
      if (total > maxBytes) {
        throw new Error(
          `${codes.tooLarge}: file exceeded limit (${maxBytes} bytes) while reading: ${label}`,
        )
      }
      chunks.push(Buffer.from(scratch.subarray(0, n)))
    }
    return { buffer: Buffer.concat(chunks, total), mode: st.mode }
  } finally {
    closeSync(fd)
  }
}

function tryReadRegularFileForDiff(
  filePath: string,
  maxBytes: number,
  label: string,
): { buffer: Buffer; mode: number; binary: boolean } | null {
  let lst
  try {
    lst = lstatSync(filePath)
  } catch {
    return null
  }
  if (lst.isSymbolicLink() || !lst.isFile()) return null

  let fd: number
  try {
    fd = openSync(filePath, openReadFlags())
  } catch (err: any) {
    if (err?.code === 'ELOOP' || err?.code === 'ENOENT') return null
    throw err
  }

  try {
    const st = fstatSync(fd)
    if (!st.isFile() || st.nlink !== 1) return null

    if (st.size > maxBytes) {
      // Peek first 8000 bytes to determine whether it is a binary file before failing size cap.
      const probe = Buffer.allocUnsafe(Math.min(8000, st.size))
      const n = readSync(fd, probe, 0, probe.length, 0)
      if (isBinaryBuffer(probe.subarray(0, n))) {
        return { buffer: Buffer.alloc(0), mode: st.mode, binary: true }
      }
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" (${st.size} bytes) exceeds ${MAX_DIFF_BYTES} bytes diff limit`,
      )
    }

    const chunks: Buffer[] = []
    let total = 0
    const chunkSize = Math.min(64 * 1024, Math.max(1024, Math.floor(maxBytes) + 1))
    const scratch = Buffer.allocUnsafe(chunkSize)
    while (true) {
      const n = readSync(fd, scratch, 0, scratch.length, null)
      if (n === 0) break
      total += n
      if (total > maxBytes) {
        const prefix = Buffer.concat(chunks, Math.min(total - n, 8000))
        const tail = scratch.subarray(0, Math.min(n, Math.max(0, 8000 - prefix.length)))
        if (isBinaryBuffer(Buffer.concat([prefix, tail]))) {
          return { buffer: Buffer.alloc(0), mode: st.mode, binary: true }
        }
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" exceeded ${MAX_DIFF_BYTES} bytes diff limit`,
        )
      }
      chunks.push(Buffer.from(scratch.subarray(0, n)))
    }
    const buffer = Buffer.concat(chunks, total)
    return { buffer, mode: st.mode, binary: isBinaryBuffer(buffer) }
  } finally {
    closeSync(fd)
  }
}

function readAddedRegularFileForDiff(
  filePath: string,
  maxBytes: number,
  label: string,
): { buffer: Buffer; mode: number; binary: boolean } | null {
  let fd: number
  try {
    fd = openSync(filePath, openReadFlags())
  } catch (err: any) {
    if (err?.code === 'ENOENT') return null
    if (err?.code === 'ELOOP') {
      throw new Error(
        `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent non-regular/non-symlink path ${label}`,
      )
    }
    throw err
  }

  try {
    const st = fstatSync(fd)
    if (!st.isFile()) {
      throw new Error(
        `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent non-regular/non-symlink path ${label}`,
      )
    }
    if (st.nlink !== 1) {
      throw new Error(
        `GEMINI_CONTEXT_HARDLINK: refusing to read hardlinked file (nlink=${st.nlink}): ${label}`,
      )
    }

    if (st.size > maxBytes) {
      // Peek first 8000 bytes to determine whether it is a binary file before failing size cap.
      const probe = Buffer.allocUnsafe(Math.min(8000, st.size))
      const n = readSync(fd, probe, 0, probe.length, 0)
      if (isBinaryBuffer(probe.subarray(0, n))) {
        return { buffer: Buffer.alloc(0), mode: st.mode, binary: true }
      }
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" (${st.size} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }

    const chunks: Buffer[] = []
    let total = 0
    const chunkSize = Math.min(64 * 1024, Math.max(1024, Math.floor(maxBytes) + 1))
    const scratch = Buffer.allocUnsafe(chunkSize)
    while (true) {
      const n = readSync(fd, scratch, 0, scratch.length, null)
      if (n === 0) break
      total += n
      if (total > maxBytes) {
        const prefix = Buffer.concat(chunks, Math.min(total - n, 8000))
        const tail = scratch.subarray(0, Math.min(n, Math.max(0, 8000 - prefix.length)))
        if (isBinaryBuffer(Buffer.concat([prefix, tail]))) {
          return { buffer: Buffer.alloc(0), mode: st.mode, binary: true }
        }
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" exceeded ${MAX_DIFF_BYTES} bytes diff limit`,
        )
      }
      chunks.push(Buffer.from(scratch.subarray(0, n)))
    }
    const buffer = Buffer.concat(chunks, total)
    return { buffer, mode: st.mode, binary: isBinaryBuffer(buffer) }
  } finally {
    closeSync(fd)
  }
}

function writeFileExclusiveReadOnly(destPath: string, data: Buffer): void {
  const flags =
    constants.O_WRONLY |
    constants.O_CREAT |
    constants.O_EXCL |
    (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0)
  const fd = openSync(destPath, flags, 0o600)
  try {
    let off = 0
    while (off < data.length) {
      off += writeSync(fd, data, off, data.length - off)
    }
    fchmodSync(fd, 0o400)
  } finally {
    closeSync(fd)
  }
}

function sealBundleDirReadOnly(rootDir: string): void {
  const dirs: string[] = []
  const collect = (dirPath: string) => {
    dirs.push(dirPath)
    const entries = readdirSync(dirPath, { withFileTypes: true })
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue
      const full = join(dirPath, entry.name)
      let lst
      try {
        lst = lstatSync(full)
      } catch {
        continue
      }
      if (!lst.isSymbolicLink() && lst.isDirectory()) {
        collect(full)
      }
    }
  }
  collect(rootDir)
  for (let i = dirs.length - 1; i >= 0; i--) {
    chmodSync(dirs[i], 0o500)
  }
}

export function cleanupSealedBundleDir(dirPath: string): void {
  if (!dirPath) return
  let rootLst
  try {
    rootLst = lstatSync(dirPath)
  } catch (err: any) {
    if (err?.code === 'ENOENT') return
    throw err
  }
  if (rootLst.isSymbolicLink()) {
    rmSync(dirPath, { force: true })
    return
  }
  if (rootLst.isDirectory()) {
    const unseal = (cur: string) => {
      chmodSync(cur, 0o700)
      let entries
      try {
        entries = readdirSync(cur, { withFileTypes: true })
      } catch {
        return
      }
      for (const entry of entries) {
        if (entry.isSymbolicLink()) continue
        const full = join(cur, entry.name)
        let lst
        try {
          lst = lstatSync(full)
        } catch {
          continue
        }
        if (!lst.isSymbolicLink() && lst.isDirectory()) {
          unseal(full)
        }
      }
    }
    unseal(dirPath)
  }
  rmSync(dirPath, { recursive: true, force: true })
}

function isBinaryBuffer(buf: Buffer): boolean {
  const len = Math.min(buf.length, 8000)
  for (let i = 0; i < len; i++) {
    if (buf[i] === 0) return true
  }
  return false
}

function splitLines(buf: Buffer): { lines: string[]; endsWithNewline: boolean } {
  if (buf.length === 0) return { lines: [], endsWithNewline: true }
  const text = new TextDecoder('utf-8', { fatal: false, ignoreBOM: true }).decode(buf)
  const endsWithNewline = text.endsWith('\n')
  const trimmed = endsWithNewline ? text.slice(0, -1) : text
  return { lines: trimmed.split('\n'), endsWithNewline }
}

function splitLinesWithNewline(buf: Buffer): string[] {
  if (buf.length === 0) return []
  const text = new TextDecoder('utf-8', { fatal: false, ignoreBOM: true }).decode(buf)
  const raw = text.split('\n')
  const out: string[] = []
  for (let i = 0; i < raw.length - 1; i++) {
    out.push(raw[i] + '\n')
  }
  if (raw[raw.length - 1].length > 0) {
    out.push(raw[raw.length - 1])
  }
  return out
}

function gitModeString(mode: number): string {
  return (mode & 0o111) !== 0 ? '100755' : '100644'
}

function formatAddedSymlinkDiff(rel: string, target: string): string {
  if (target.length === 0 || target.includes('\0')) {
    throw new Error(
      `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent symlink target for ${rel}`,
    )
  }
  const endsWithNewline = target.endsWith('\n')
  const trimmed = endsWithNewline ? target.slice(0, -1) : target
  const lines = trimmed.split('\n')
  const newRange = lines.length === 1 ? '+1' : `+1,${lines.length}`
  const body = lines.map((l) => '+' + l).join('\n') + '\n'
  const nlNote = endsWithNewline ? '' : '\\ No newline at end of file\n'
  return (
    `diff --git a/${rel} b/${rel}\n` +
    `new file mode 120000\n` +
    `--- /dev/null\n` +
    `+++ b/${rel}\n` +
    `@@ -0,0 ${newRange} @@\n` +
    body +
    nlNote
  )
}

function formatAddedFileDiff(rel: string, buf: Buffer, mode: number, binary: boolean): string {
  const modeStr = gitModeString(mode)
  if (binary) {
    return (
      `diff --git a/${rel} b/${rel}\n` +
      `new file mode ${modeStr}\n` +
      `Binary files /dev/null and b/${rel} differ\n`
    )
  }
  const { lines, endsWithNewline } = splitLines(buf)
  if (lines.length === 0) {
    return (
      `diff --git a/${rel} b/${rel}\n` +
      `new file mode ${modeStr}\n` +
      `--- /dev/null\n` +
      `+++ b/${rel}\n`
    )
  }
  const body = lines.map((l) => '+' + l).join('\n') + '\n'
  const nlNote = endsWithNewline ? '' : '\\ No newline at end of file\n'
  return (
    `diff --git a/${rel} b/${rel}\n` +
    `new file mode ${modeStr}\n` +
    `--- /dev/null\n` +
    `+++ b/${rel}\n` +
    `@@ -0,0 +1,${lines.length} @@\n` +
    body +
    nlNote
  )
}

function formatDeletedFileDiff(rel: string, buf: Buffer, mode: number, binary: boolean): string {
  const modeStr = gitModeString(mode)
  if (binary) {
    return (
      `diff --git a/${rel} b/${rel}\n` +
      `deleted file mode ${modeStr}\n` +
      `Binary files a/${rel} and /dev/null differ\n`
    )
  }
  const { lines, endsWithNewline } = splitLines(buf)
  if (lines.length === 0) {
    return (
      `diff --git a/${rel} b/${rel}\n` +
      `deleted file mode ${modeStr}\n` +
      `--- a/${rel}\n` +
      `+++ /dev/null\n`
    )
  }
  const body = lines.map((l) => '-' + l).join('\n') + '\n'
  const nlNote = endsWithNewline ? '' : '\\ No newline at end of file\n'
  return (
    `diff --git a/${rel} b/${rel}\n` +
    `deleted file mode ${modeStr}\n` +
    `--- a/${rel}\n` +
    `+++ /dev/null\n` +
    `@@ -1,${lines.length} +0,0 @@\n` +
    body +
    nlNote
  )
}

type DiffOp = {
  op: '=' | '-' | '+'
  line: string
  oldLine?: number
  newLine?: number
}

function myersDiffLines(a: string[], b: string[]): Array<{ op: '=' | '-' | '+'; line: string }> | null {
  const n = a.length
  const m = b.length
  const maxD = Math.min(n + m, 512)
  const offset = maxD
  const v = new Int32Array(2 * maxD + 1)
  const trace: Int32Array[] = []
  let foundD = -1

  for (let d = 0; d <= maxD; d++) {
    for (let k = -d; k <= d; k += 2) {
      let x: number
      if (k === -d || (k !== d && v[offset + k - 1] < v[offset + k + 1])) {
        x = v[offset + k + 1]
      } else {
        x = v[offset + k - 1] + 1
      }
      let y = x - k
      while (x < n && y < m && a[x] === b[y]) {
        x++
        y++
      }
      v[offset + k] = x
      if (x >= n && y >= m) {
        foundD = d
        break
      }
    }
    trace.push(v.slice(offset - d, offset + d + 1))
    if (foundD !== -1) break
  }

  if (foundD === -1) return null

  const ops: Array<{ op: '=' | '-' | '+'; line: string }> = []
  let x = n
  let y = m
  for (let d = foundD; d > 0; d--) {
    const prev = trace[d - 1]
    const prevOffset = d - 1
    const k = x - y
    let prevK: number
    if (k === -d || (k !== d && prev[prevOffset + k - 1] < prev[prevOffset + k + 1])) {
      prevK = k + 1
    } else {
      prevK = k - 1
    }
    const prevX = prev[prevOffset + prevK]
    const prevY = prevX - prevK
    while (x > prevX && y > prevY) {
      ops.push({ op: '=', line: a[x - 1] })
      x--
      y--
    }
    if (x === prevX) {
      ops.push({ op: '+', line: b[y - 1] })
      y--
    } else {
      ops.push({ op: '-', line: a[x - 1] })
      x--
    }
  }
  while (x > 0 && y > 0) {
    ops.push({ op: '=', line: a[x - 1] })
    x--
    y--
  }
  ops.reverse()
  return ops
}

function normalizeDiffRunOrder(
  rawOps: Array<{ op: '=' | '-' | '+'; line: string }>,
): Array<{ op: '=' | '-' | '+'; line: string }> {
  const out: Array<{ op: '=' | '-' | '+'; line: string }> = []
  let dels: Array<{ op: '-'; line: string }> = []
  let adds: Array<{ op: '+'; line: string }> = []
  const flush = () => {
    for (const d of dels) out.push(d)
    for (const a of adds) out.push(a)
    dels = []
    adds = []
  }
  for (const item of rawOps) {
    if (item.op === '=') {
      flush()
      out.push(item)
    } else if (item.op === '-') {
      dels.push({ op: '-', line: item.line })
    } else {
      adds.push({ op: '+', line: item.line })
    }
  }
  flush()
  return out
}

function formatModeOnlyDiff(rel: string, oldMode: number, newMode: number): string {
  const oldModeStr = gitModeString(oldMode)
  const newModeStr = gitModeString(newMode)
  if (oldModeStr === newModeStr) return ''
  return `diff --git a/${rel} b/${rel}\nold mode ${oldModeStr}\nnew mode ${newModeStr}\n`
}

function formatModifiedFileDiff(
  rel: string,
  oldBuf: Buffer,
  newBuf: Buffer,
  oldBinary: boolean,
  newBinary: boolean,
  oldMode?: number,
  newMode?: number,
): string {
  const oldModeStr = oldMode !== undefined ? gitModeString(oldMode) : undefined
  const newModeStr = newMode !== undefined ? gitModeString(newMode) : undefined
  const modeChanged =
    oldModeStr !== undefined && newModeStr !== undefined && oldModeStr !== newModeStr
  const modeHeader = modeChanged
    ? [`old mode ${oldModeStr}`, `new mode ${newModeStr}`]
    : []

  if (!oldBinary && !newBinary && oldBuf.equals(newBuf)) {
    if (!modeChanged) return ''
    return [`diff --git a/${rel} b/${rel}`, ...modeHeader].join('\n') + '\n'
  }
  if (oldBinary || newBinary) {
    if (oldBuf.length > 0 && newBuf.length > 0 && oldBuf.equals(newBuf)) {
      if (!modeChanged) return ''
      return [`diff --git a/${rel} b/${rel}`, ...modeHeader].join('\n') + '\n'
    }
    return (
      [
        `diff --git a/${rel} b/${rel}`,
        ...modeHeader,
        `Binary files a/${rel} and b/${rel} differ`,
      ].join('\n') + '\n'
    )
  }

  const oldTokens = splitLinesWithNewline(oldBuf)
  const newTokens = splitLinesWithNewline(newBuf)

  let prefix = 0
  while (
    prefix < oldTokens.length &&
    prefix < newTokens.length &&
    oldTokens[prefix] === newTokens[prefix]
  ) {
    prefix++
  }

  let suffix = 0
  while (
    suffix < oldTokens.length - prefix &&
    suffix < newTokens.length - prefix &&
    oldTokens[oldTokens.length - 1 - suffix] === newTokens[newTokens.length - 1 - suffix]
  ) {
    suffix++
  }

  const midOld = oldTokens.slice(prefix, oldTokens.length - suffix)
  const midNew = newTokens.slice(prefix, newTokens.length - suffix)

  const computed =
    midOld.length + midNew.length <= 4000 ? myersDiffLines(midOld, midNew) : null
  const midRawOps = normalizeDiffRunOrder(
    computed ?? [
      ...midOld.map((line) => ({ op: '-' as const, line })),
      ...midNew.map((line) => ({ op: '+' as const, line })),
    ],
  )

  const ops: DiffOp[] = []
  let oldLn = 1
  let newLn = 1
  for (let i = 0; i < prefix; i++) {
    ops.push({ op: '=', line: oldTokens[i], oldLine: oldLn++, newLine: newLn++ })
  }
  for (const item of midRawOps) {
    if (item.op === '=') {
      ops.push({ op: '=', line: item.line, oldLine: oldLn++, newLine: newLn++ })
    } else if (item.op === '-') {
      ops.push({ op: '-', line: item.line, oldLine: oldLn++ })
    } else {
      ops.push({ op: '+', line: item.line, newLine: newLn++ })
    }
  }
  for (let i = oldTokens.length - suffix; i < oldTokens.length; i++) {
    ops.push({ op: '=', line: oldTokens[i], oldLine: oldLn++, newLine: newLn++ })
  }

  // Group non-equal ops into unified diff hunks with 3 lines of context.
  const CONTEXT = 3
  const changeIndices: number[] = []
  for (let i = 0; i < ops.length; i++) {
    if (ops[i].op !== '=') changeIndices.push(i)
  }
  if (changeIndices.length === 0) {
    if (!modeChanged) return ''
    return [`diff --git a/${rel} b/${rel}`, ...modeHeader].join('\n') + '\n'
  }

  const hunks: Array<{ start: number; end: number }> = []
  let hStart = Math.max(0, changeIndices[0] - CONTEXT)
  let hEnd = Math.min(ops.length, changeIndices[0] + CONTEXT + 1)
  for (let k = 1; k < changeIndices.length; k++) {
    const nextStart = Math.max(0, changeIndices[k] - CONTEXT)
    const nextEnd = Math.min(ops.length, changeIndices[k] + CONTEXT + 1)
    if (nextStart <= hEnd) {
      hEnd = Math.max(hEnd, nextEnd)
    } else {
      hunks.push({ start: hStart, end: hEnd })
      hStart = nextStart
      hEnd = nextEnd
    }
  }
  hunks.push({ start: hStart, end: hEnd })

  const out: string[] = [
    `diff --git a/${rel} b/${rel}`,
    ...modeHeader,
    `--- a/${rel}`,
    `+++ b/${rel}`,
  ]

  for (const hunk of hunks) {
    let oldCount = 0
    let newCount = 0
    let firstOld = 0
    let firstNew = 0
    for (let i = hunk.start; i < hunk.end; i++) {
      const o = ops[i]
      if (o.op !== '+') {
        if (firstOld === 0 && o.oldLine !== undefined) firstOld = o.oldLine
        oldCount++
      }
      if (o.op !== '-') {
        if (firstNew === 0 && o.newLine !== undefined) firstNew = o.newLine
        newCount++
      }
    }
    if (oldCount === 0) {
      let prevOld = 0
      for (let i = hunk.start - 1; i >= 0; i--) {
        if (ops[i].oldLine !== undefined) {
          prevOld = ops[i].oldLine!
          break
        }
      }
      firstOld = prevOld
    }
    if (newCount === 0) {
      let prevNew = 0
      for (let i = hunk.start - 1; i >= 0; i--) {
        if (ops[i].newLine !== undefined) {
          prevNew = ops[i].newLine!
          break
        }
      }
      firstNew = prevNew
    }
    out.push(`@@ -${firstOld},${oldCount} +${firstNew},${newCount} @@`)
    for (let i = hunk.start; i < hunk.end; i++) {
      const o = ops[i]
      const hasNl = o.line.endsWith('\n')
      const content = hasNl ? o.line.slice(0, -1) : o.line
      out.push((o.op === '=' ? ' ' : o.op) + content)
      if (!hasNl) {
        out.push('\\ No newline at end of file')
      }
    }
  }

  return out.join('\n') + '\n'
}

function runBoundedGitDiffString(realCwd: string, args: string[], maxBytes: number): string {
  try {
    const out = execFileSync('git', ['diff', '--no-ext-diff', '--no-textconv', ...args, '--'], {
      cwd: realCwd,
      encoding: 'utf8',
      maxBuffer: Math.max(1, maxBytes + 1),
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    const bytes = Buffer.byteLength(out, 'utf8')
    if (bytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff (${bytes} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
    return out
  } catch (err: any) {
    if (err?.message?.startsWith('GEMINI_CONTEXT_')) throw err
    if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || err?.code === 'ENOBUFS') {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
    const detail =
      typeof err?.stderr === 'string' && err.stderr.trim()
        ? err.stderr.trim()
        : err instanceof Error
          ? err.message
          : String(err)
    throw new Error(`GEMINI_CONTEXT_GIT_ERROR: failed to compute git diff: ${detail}`)
  }
}

function isGitMetaRelPath(relPath: string): boolean {
  const normalized = relPath.replaceAll('\\', '/').replace(/^(?:\.\/)+/, '')
  return normalized === '.git' || normalized.startsWith('.git/')
}

function isParentTraversalRelPath(relPath: string): boolean {
  const normalized = relPath.split(sep).join('/')
  return normalized === '..' || normalized.startsWith('../')
}

function assembleGitWriterDiff(
  realWorkspace: string,
  trackedDiff: string,
  untrackedRaw: string,
  maxBytes: number,
): string {
  const parts: string[] = []
  let usedBytes = 0
  if (trackedDiff.length > 0) {
    parts.push(trackedDiff.endsWith('\n') ? trackedDiff : trackedDiff + '\n')
    usedBytes += Buffer.byteLength(parts[0], 'utf8')
    if (usedBytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git writer diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
  }

  const realWorkspacePrefix = realWorkspace.endsWith(sep) ? realWorkspace : realWorkspace + sep
  const untrackedPaths = untrackedRaw
    .split('\0')
    .filter((p) => p.length > 0)
    .sort()

  for (const relRaw of untrackedPaths) {
    if (
      relRaw.includes('\0') ||
      isAbsolute(relRaw) ||
      relRaw.startsWith('/') ||
      relRaw.startsWith('\\') ||
      isGitMetaRelPath(relRaw)
    ) {
      continue
    }
    const segs = relRaw.split(/[\\/]+/)
    if (segs.some((s) => s === '..')) continue
    const absPath = resolve(realWorkspace, relRaw)
    if (!absPath.startsWith(realWorkspacePrefix)) continue

    let realParent: string
    try {
      realParent = realpathSync(dirname(absPath))
    } catch (err: any) {
      if (err?.code === 'ENOENT') continue
      throw err
    }
    if (realParent !== realWorkspace && !realParent.startsWith(realWorkspacePrefix)) {
      continue
    }

    const canonicalEntryPath = join(realParent, basename(absPath))
    if (!canonicalEntryPath.startsWith(realWorkspacePrefix)) continue
    const rawRel = relative(realWorkspace, canonicalEntryPath)
    const rel = rawRel.split(sep).join('/')
    if (
      !rel ||
      rel === '.' ||
      isParentTraversalRelPath(rel) ||
      isAbsolute(rawRel) ||
      isAbsolute(rel) ||
      isGitMetaRelPath(rel)
    ) {
      continue
    }

    let st
    try {
      st = lstatSync(canonicalEntryPath)
    } catch (err: any) {
      if (err?.code === 'ENOENT') continue
      throw err
    }

    const remaining = maxBytes - usedBytes
    if (remaining <= 0) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git writer diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }

    let hunk: string
    if (st.isSymbolicLink()) {
      const targetBuf = readlinkSync(canonicalEntryPath, 'buffer')
      const targetBytes = targetBuf.length
      if (targetBytes > remaining) {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: symlink target for "${rel}" (${targetBytes} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
        )
      }
      if (targetBuf.length === 0 || targetBuf.includes(0)) {
        throw new Error(
          `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent symlink target for ${rel}`,
        )
      }
      let target: string
      try {
        target = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(targetBuf)
      } catch {
        throw new Error(
          `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent non-UTF-8 symlink target for ${rel}`,
        )
      }
      hunk = formatAddedSymlinkDiff(rel, target)
    } else if (st.isFile()) {
      if (st.nlink !== 1) {
        throw new Error(
          `GEMINI_CONTEXT_HARDLINK: refusing to read hardlinked file (nlink=${st.nlink}): ${rel}`,
        )
      }
      const read = readAddedRegularFileForDiff(canonicalEntryPath, remaining, rel)
      if (!read) continue
      hunk = formatAddedFileDiff(rel, read.buffer, read.mode, read.binary)
    } else {
      throw new Error(
        `GEMINI_CONTEXT_UNSUPPORTED_ENTRY: cannot represent non-regular/non-symlink path ${rel}`,
      )
    }

    const hunkBytes = Buffer.byteLength(hunk, 'utf8')
    if (usedBytes + hunkBytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git writer diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
    parts.push(hunk)
    usedBytes += hunkBytes
  }

  return parts.join('')
}

function captureGitWriterDiff(realWorkspace: string, base: string, maxBytes: number): string {
  validateGitRef(base)
  const trackedDiff = runBoundedGitDiffString(realWorkspace, [base], maxBytes)

  let untrackedRaw: string
  try {
    untrackedRaw = execFileSync('git', ['ls-files', '--others', '--exclude-standard', '-z'], {
      cwd: realWorkspace,
      encoding: 'utf8',
      maxBuffer: MAX_DIFF_BYTES,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
  } catch (err: any) {
    if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || err?.code === 'ENOBUFS') {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: untracked file listing exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
    const detail =
      typeof err?.stderr === 'string' && err.stderr.trim()
        ? err.stderr.trim()
        : err instanceof Error
          ? err.message
          : String(err)
    throw new Error(`GEMINI_CONTEXT_GIT_ERROR: failed to enumerate untracked files: ${detail}`)
  }

  return assembleGitWriterDiff(realWorkspace, trackedDiff, untrackedRaw, maxBytes)
}

function captureFrozenGitWriterDiff(
  realWorkspace: string,
  commonDir: string,
  base: string,
  maxBytes: number,
): string {
  validateGitRef(base)
  let realCommonDir: string
  try {
    realCommonDir = realpathSync(commonDir)
  } catch (err) {
    throw new Error(
      `GEMINI_CONTEXT_GIT_ERROR: cannot resolve frozenGit.commonDir "${commonDir}": ${err instanceof Error ? err.message : String(err)}`,
    )
  }
  if (!statSync(realCommonDir).isDirectory()) {
    throw new Error(
      `GEMINI_CONTEXT_GIT_ERROR: frozenGit.commonDir is not a directory: ${realCommonDir}`,
    )
  }

  const tmpIdxDir = mkdtempSync(join(tmpdir(), 'omen-gem-idx-'))
  try {
    chmodSync(tmpIdxDir, 0o700)
    const tmpIndexFile = join(tmpIdxDir, 'index')
    const gitEnv = {
      ...process.env,
      GIT_DIR: realCommonDir,
      GIT_WORK_TREE: realWorkspace,
      GIT_INDEX_FILE: tmpIndexFile,
    }

    try {
      execFileSync('git', [`--git-dir=${realCommonDir}`, 'read-tree', base], {
        env: gitEnv,
        stdio: ['ignore', 'pipe', 'pipe'],
      })
    } catch (err: any) {
      const detail =
        typeof err?.stderr === 'string' && err.stderr.trim()
          ? err.stderr.trim()
          : err instanceof Error
            ? err.message
            : String(err)
      throw new Error(
        `GEMINI_CONTEXT_GIT_ERROR: failed to read base tree "${base}" in frozen git view: ${detail}`,
      )
    }

    let trackedDiff: string
    try {
      trackedDiff = execFileSync(
        'git',
        [
          `--git-dir=${realCommonDir}`,
          `--work-tree=${realWorkspace}`,
          'diff',
          '--no-ext-diff',
          '--no-textconv',
          base,
          '--',
        ],
        {
          cwd: realWorkspace,
          env: gitEnv,
          encoding: 'utf8',
          maxBuffer: Math.max(1, maxBytes + 1),
          stdio: ['ignore', 'pipe', 'pipe'],
        },
      )
      const bytes = Buffer.byteLength(trackedDiff, 'utf8')
      if (bytes > maxBytes) {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff (${bytes} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
        )
      }
    } catch (err: any) {
      if (err?.message?.startsWith('GEMINI_CONTEXT_')) throw err
      if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || err?.code === 'ENOBUFS') {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
        )
      }
      const detail =
        typeof err?.stderr === 'string' && err.stderr.trim()
          ? err.stderr.trim()
          : err instanceof Error
            ? err.message
            : String(err)
      throw new Error(`GEMINI_CONTEXT_GIT_ERROR: failed to compute frozen git diff: ${detail}`)
    }

    let untrackedRaw: string
    try {
      untrackedRaw = execFileSync(
        'git',
        [
          `--git-dir=${realCommonDir}`,
          `--work-tree=${realWorkspace}`,
          'ls-files',
          '--others',
          '-z',
        ],
        {
          cwd: realWorkspace,
          env: gitEnv,
          encoding: 'utf8',
          maxBuffer: MAX_DIFF_BYTES,
          stdio: ['ignore', 'pipe', 'pipe'],
        },
      )
    } catch (err: any) {
      if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || err?.code === 'ENOBUFS') {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: untracked file listing exceeds ${MAX_DIFF_BYTES} bytes limit`,
        )
      }
      const detail =
        typeof err?.stderr === 'string' && err.stderr.trim()
          ? err.stderr.trim()
          : err instanceof Error
            ? err.message
            : String(err)
      throw new Error(
        `GEMINI_CONTEXT_GIT_ERROR: failed to enumerate untracked files in frozen git view: ${detail}`,
      )
    }

    return assembleGitWriterDiff(realWorkspace, trackedDiff, untrackedRaw, maxBytes)
  } finally {
    rmSync(tmpIdxDir, { recursive: true, force: true })
  }
}

interface CopyTreeEntry {
  path: string
  executable: boolean
}

function collectCopyTreeFiles(rootDir: string): { realRoot: string; files: Map<string, CopyTreeEntry> } {
  const realRoot = realpathSync(rootDir)
  if (!statSync(realRoot).isDirectory()) {
    throw new Error(`GEMINI_CONTEXT_INVALID_CWD: path is not a directory: ${realRoot}`)
  }
  const realRootPrefix = realRoot.endsWith(sep) ? realRoot : realRoot + sep
  const files = new Map<string, CopyTreeEntry>()

  const walk = (dirPath: string) => {
    const entries = readdirSync(dirPath, { withFileTypes: true }).sort((a, b) =>
      a.name.localeCompare(b.name),
    )
    for (const entry of entries) {
      if (entry.name === '.git') continue
      if (entry.isSymbolicLink()) continue
      const fullPath = join(dirPath, entry.name)
      let lst
      try {
        lst = lstatSync(fullPath)
      } catch {
        continue
      }
      if (lst.isSymbolicLink()) continue
      if (lst.isDirectory()) {
        walk(fullPath)
      } else if (lst.isFile()) {
        if (lst.nlink !== 1) continue
        if (!fullPath.startsWith(realRootPrefix)) continue
        const rawRel = relative(realRoot, fullPath)
        const rel = rawRel.split(sep).join('/')
        if (
          rel &&
          rel !== '.' &&
          !isParentTraversalRelPath(rel) &&
          !isAbsolute(rawRel) &&
          !isAbsolute(rel)
        ) {
          files.set(rel, { path: fullPath, executable: (lst.mode & 0o111) !== 0 })
        }
      }
    }
  }

  walk(realRoot)
  return { realRoot, files }
}

function compareCopyFiles(
  pathA: string,
  pathB: string,
): { status: 'identical' | 'mode_only' | 'different'; modeA: number; modeB: number } | null {
  let fdA: number | undefined
  let fdB: number | undefined
  try {
    fdA = openSync(pathA, openReadFlags())
    fdB = openSync(pathB, openReadFlags())
    const stA = fstatSync(fdA)
    const stB = fstatSync(fdB)
    if (!stA.isFile() || stA.nlink !== 1 || !stB.isFile() || stB.nlink !== 1) return null
    const execSame = ((stA.mode & 0o111) !== 0) === ((stB.mode & 0o111) !== 0)
    if (stA.size !== stB.size) return { status: 'different', modeA: stA.mode, modeB: stB.mode }
    const bufA = Buffer.allocUnsafe(64 * 1024)
    const bufB = Buffer.allocUnsafe(64 * 1024)
    let pos = 0
    while (pos < stA.size) {
      const nA = readSync(fdA, bufA, 0, bufA.length, pos)
      const nB = readSync(fdB, bufB, 0, bufB.length, pos)
      if (nA !== nB) return { status: 'different', modeA: stA.mode, modeB: stB.mode }
      if (nA === 0) break
      if (!bufA.subarray(0, nA).equals(bufB.subarray(0, nB))) {
        return { status: 'different', modeA: stA.mode, modeB: stB.mode }
      }
      pos += nA
    }
    return { status: execSame ? 'identical' : 'mode_only', modeA: stA.mode, modeB: stB.mode }
  } catch {
    return null
  } finally {
    if (fdA !== undefined) closeSync(fdA)
    if (fdB !== undefined) closeSync(fdB)
  }
}

function computeCopyUnifiedDiff(baseDir: string, workDir: string, maxBytes: number): string {
  const baseTree = collectCopyTreeFiles(baseDir)
  const workTree = collectCopyTreeFiles(workDir)
  const allRelPaths = [...new Set([...baseTree.files.keys(), ...workTree.files.keys()])].sort()

  const parts: string[] = []
  let usedBytes = 0

  for (const rel of allRelPaths) {
    const oldEntry = baseTree.files.get(rel)
    const newEntry = workTree.files.get(rel)

    let modeOnlyHunk = ''
    if (oldEntry && newEntry) {
      const cmp = compareCopyFiles(oldEntry.path, newEntry.path)
      if (cmp?.status === 'identical') continue
      if (cmp?.status === 'mode_only') {
        modeOnlyHunk = formatModeOnlyDiff(rel, cmp.modeA, cmp.modeB)
      }
    }

    const remaining = maxBytes - usedBytes
    if (remaining <= 0) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: copy writer diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }

    let hunk = modeOnlyHunk
    if (!hunk) {
      if (!oldEntry && newEntry) {
        const readNew = tryReadRegularFileForDiff(newEntry.path, remaining, rel)
        if (!readNew) continue
        hunk = formatAddedFileDiff(rel, readNew.buffer, readNew.mode, readNew.binary)
      } else if (oldEntry && !newEntry) {
        const readOld = tryReadRegularFileForDiff(oldEntry.path, remaining, rel)
        if (!readOld) continue
        hunk = formatDeletedFileDiff(rel, readOld.buffer, readOld.mode, readOld.binary)
      } else if (oldEntry && newEntry) {
        const readOld = tryReadRegularFileForDiff(oldEntry.path, remaining, rel)
        const readNew = tryReadRegularFileForDiff(newEntry.path, remaining, rel)
        if (!readOld && !readNew) continue
        if (!readOld && readNew) {
          hunk = formatAddedFileDiff(rel, readNew.buffer, readNew.mode, readNew.binary)
        } else if (readOld && !readNew) {
          hunk = formatDeletedFileDiff(rel, readOld.buffer, readOld.mode, readOld.binary)
        } else if (readOld && readNew) {
          hunk = formatModifiedFileDiff(
            rel,
            readOld.buffer,
            readNew.buffer,
            readOld.binary,
            readNew.binary,
            readOld.mode,
            readNew.mode,
          )
        }
      }
    }

    if (!hunk) continue
    const hunkBytes = Buffer.byteLength(hunk, 'utf8')
    if (usedBytes + hunkBytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: copy writer diff exceeds ${MAX_DIFF_BYTES} bytes limit`,
      )
    }
    parts.push(hunk)
    usedBytes += hunkBytes
  }

  return parts.join('')
}

function combineDiffSections(sections: string[]): string {
  if (sections.length === 0) return ''
  if (sections.length === 1) return sections[0]
  return sections.map((s) => (s.endsWith('\n') ? s : s + '\n')).join('\n')
}

export function captureGeminiHostPatch(opts: {
  repoPath: string
  workspacePath: string
  hasGit: boolean
  context?: ContextSpec | GeminiContextInput
  expectedWriter?: { workspace: WorkspaceLease; digest: string }
  frozenGit?: {
    commonDir: string
    expectedCommonIdentity: string
    commitOid: string
    treeOid: string
  }
}): { diff: string; bytes: number; sha256: string; source: string } | null {
  const ctx = opts.context
  const wantWriterDiff = Boolean(ctx?.includeWriterDiff)
  const wantGitDiff = ctx?.gitDiff !== undefined
  if (!wantWriterDiff && !wantGitDiff) return null

  const sections: string[] = []
  const sources: string[] = []
  let usedBytes = 0

  if (wantWriterDiff) {
    if (!opts.expectedWriter || typeof opts.expectedWriter.digest !== 'string' || !opts.expectedWriter.digest.trim()) {
      throw new Error(
        'GEMINI_CONTEXT_WRITER_REQUIRED: context.includeWriterDiff requires an expectedWriter snapshot',
      )
    }
    const writerWs = opts.expectedWriter.workspace
    if (writerWs.kind === 'git') {
      const realWorkspace = realpathSync(opts.workspacePath)
      const writerDiff = opts.frozenGit
        ? captureFrozenGitWriterDiff(
            realWorkspace,
            opts.frozenGit.commonDir,
            writerWs.base,
            MAX_DIFF_BYTES - usedBytes,
          )
        : (() => {
            if (!isGitWorkTree(realWorkspace) || !isValidGitRev(realWorkspace, writerWs.base)) {
              throw new Error(
                `GEMINI_CONTEXT_GIT_ERROR: cannot compute git writer diff from base "${writerWs.base}" in ${realWorkspace}`,
              )
            }
            return captureGitWriterDiff(
              realWorkspace,
              writerWs.base,
              MAX_DIFF_BYTES - usedBytes,
            )
          })()
      sources.push(`writer:${writerWs.base}`)
      if (writerDiff.length > 0) {
        sections.push(writerDiff)
        usedBytes += Buffer.byteLength(writerDiff, 'utf8')
      }
    } else if (writerWs.kind === 'copy') {
      const baseDir = join(dirname(writerWs.path), 'base')
      const copyDiff = computeCopyUnifiedDiff(
        baseDir,
        opts.workspacePath,
        MAX_DIFF_BYTES - usedBytes,
      )
      sources.push('writer:copy')
      if (copyDiff.length > 0) {
        sections.push(copyDiff)
        usedBytes += Buffer.byteLength(copyDiff, 'utf8')
      }
    } else {
      throw new Error(
        'GEMINI_CONTEXT_WRITER_REQUIRED: expectedWriter workspace must be a git or copy writer',
      )
    }
  }

  if (wantGitDiff) {
    const { args, source } = resolveGitDiffArgs(ctx!.gitDiff!)
    if (!opts.hasGit) {
      throw new Error('GEMINI_CONTEXT_NO_GIT: context.gitDiff requires a git workspace')
    }
    const realRepo = realpathSync(opts.repoPath)
    const repoDiff = runBoundedGitDiffString(
      realRepo,
      args,
      MAX_DIFF_BYTES - usedBytes,
    )
    sources.push(source)
    if (repoDiff.length > 0) {
      sections.push(repoDiff)
      usedBytes += Buffer.byteLength(repoDiff, 'utf8')
    }
  }

  const diff = combineDiffSections(sections)
  const bytes = Buffer.byteLength(diff, 'utf8')
  if (bytes > MAX_DIFF_BYTES) {
    throw new Error(
      `GEMINI_CONTEXT_DIFF_TOO_LARGE: combined diff (${bytes} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
    )
  }
  const sha256 = sha256Hex(Buffer.from(diff, 'utf8'))
  return {
    diff,
    bytes,
    sha256,
    source: sources.join('+'),
  }
}

export function prepareGeminiContext(opts: {
  cwd: string
  context?: GeminiContextInput
  role?: string
  requireContext?: boolean
  expectedWriter?: { digest: string; base?: string; copyBaseDir?: string }
  hasGit?: boolean
  bundleDir?: string
  preparedDiff?: { path: string; expectedSha256?: string; source?: string; allowedDir?: string }
  resuming?: boolean
}): PreparedGeminiContext {
  if (!opts || typeof opts.cwd !== 'string' || opts.cwd.trim().length === 0 || opts.cwd.includes('\0')) {
    throw new Error('GEMINI_CONTEXT_INVALID_CWD: cwd must be a non-empty directory path')
  }

  let realCwd: string
  try {
    realCwd = realpathSync(opts.cwd)
  } catch (err) {
    throw new Error(
      `GEMINI_CONTEXT_INVALID_CWD: cannot resolve cwd "${opts.cwd}": ${err instanceof Error ? err.message : String(err)}`,
    )
  }

  let cwdStat
  try {
    cwdStat = statSync(realCwd)
  } catch (err) {
    throw new Error(
      `GEMINI_CONTEXT_INVALID_CWD: cannot stat cwd "${realCwd}": ${err instanceof Error ? err.message : String(err)}`,
    )
  }
  if (!cwdStat.isDirectory()) {
    throw new Error(`GEMINI_CONTEXT_INVALID_CWD: cwd is not a directory: ${realCwd}`)
  }

  let realBundleDir: string | undefined
  let realBundleDirPrefix: string | undefined
  let createdBundleDir = false
  let createdBundlePath: string | undefined
  const bundleFiles: string[] = []
  if (opts.bundleDir !== undefined) {
    if (
      typeof opts.bundleDir !== 'string' ||
      opts.bundleDir.trim().length === 0 ||
      opts.bundleDir.includes('\0')
    ) {
      throw new Error('GEMINI_CONTEXT_INVALID_BUNDLE_DIR: bundleDir must be a non-empty directory path')
    }
    const resolvedBundlePath = resolve(opts.bundleDir)
    const parentDir = dirname(resolvedBundlePath)
    if (parentDir && parentDir !== resolvedBundlePath) {
      mkdirSync(parentDir, { recursive: true, mode: 0o700 })
    }
    try {
      mkdirSync(resolvedBundlePath, { mode: 0o700 })
    } catch (err: any) {
      if (err?.code === 'EEXIST') {
        throw new Error(
          `GEMINI_CONTEXT_BUNDLE_EXISTS: bundleDir already exists and cannot be overwritten: ${opts.bundleDir}`,
        )
      }
      throw new Error(
        `GEMINI_CONTEXT_INVALID_BUNDLE_DIR: cannot create bundleDir "${opts.bundleDir}": ${err instanceof Error ? err.message : String(err)}`,
      )
    }
    createdBundleDir = true
    createdBundlePath = resolvedBundlePath
  }

  try {
    if (createdBundlePath !== undefined) {
      chmodSync(createdBundlePath, 0o700)
      const bLst = lstatSync(createdBundlePath)
      if (bLst.isSymbolicLink() || !bLst.isDirectory()) {
        throw new Error(
          `GEMINI_CONTEXT_INVALID_BUNDLE_DIR: bundleDir must be a non-symlink directory: ${opts.bundleDir}`,
        )
      }
      realBundleDir = realpathSync(createdBundlePath)
      realBundleDirPrefix = realBundleDir.endsWith(sep) ? realBundleDir : realBundleDir + sep
    }
    const realCwdPrefix = realCwd.endsWith(sep) ? realCwd : realCwd + sep
    const ctx = opts.context

    const resolvedFiles: string[] = []
    const fileEvidence: GeminiContextFileEvidence[] = []
    const roots = new Set<string>()
    const pathMap: Record<string, string> = {}
    let totalBytes = 0
    let expectedMediaFiles = 0

    if (ctx?.files !== undefined) {
      if (!Array.isArray(ctx.files)) {
        throw new Error('GEMINI_CONTEXT_INVALID_FILES: context.files must be an array of relative paths')
      }
      for (const raw of ctx.files) {
        if (typeof raw !== 'string' || !/\S/.test(raw) || raw.includes('\0')) {
          throw new Error('GEMINI_CONTEXT_INVALID_PATH: file path must be a non-empty relative path')
        }
        if (isAbsolute(raw) || raw.startsWith('/') || raw.startsWith('\\') || /^[A-Za-z]:/.test(raw)) {
          throw new Error(`GEMINI_CONTEXT_ABSOLUTE_PATH: absolute paths are not allowed: ${raw}`)
        }
        const rawSegments = raw.split(/[\\/]+/)
        if (rawSegments.some((seg) => seg === '..')) {
          throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: path traversal ("..") is not allowed: ${raw}`)
        }
        const preNormalized = posix.normalize(raw.replaceAll('\\', '/'))
        if (
          !preNormalized ||
          preNormalized === '.' ||
          preNormalized === '..' ||
          preNormalized.startsWith('../')
        ) {
          throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: invalid relative path: ${raw}`)
        }

        const candidate = resolve(realCwd, raw)
        if (!candidate.startsWith(realCwdPrefix)) {
          throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: path escapes cwd: ${raw}`)
        }

        try {
          lstatSync(candidate)
        } catch (err) {
          throw new Error(
            `GEMINI_CONTEXT_MISSING_FILE: declared context file does not exist: ${raw} (${err instanceof Error ? err.message : String(err)})`,
          )
        }

        let realFile: string
        try {
          realFile = realpathSync(candidate)
        } catch (err) {
          throw new Error(
            `GEMINI_CONTEXT_MISSING_FILE: cannot resolve declared context file: ${raw} (${err instanceof Error ? err.message : String(err)})`,
          )
        }

        if (!realFile.startsWith(realCwdPrefix)) {
          throw new Error(`GEMINI_CONTEXT_SYMLINK_ESCAPE: resolved path escapes cwd: ${raw}`)
        }

        const rel = relative(realCwd, realFile)
        const normalizedRelPath = rel.split(sep).join('/')
        if (
          !normalizedRelPath ||
          normalizedRelPath === '.' ||
          isParentTraversalRelPath(normalizedRelPath) ||
          isAbsolute(rel) ||
          isAbsolute(normalizedRelPath)
        ) {
          throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: resolved path escapes cwd: ${raw}`)
        }

        if (resolvedFiles.includes(normalizedRelPath)) continue

        if (resolvedFiles.length >= MAX_CONTEXT_FILES) {
          throw new Error(
            `GEMINI_CONTEXT_TOO_MANY_FILES: declared context exceeds maximum of ${MAX_CONTEXT_FILES} files`,
          )
        }

        resolvedFiles.push(normalizedRelPath)
        roots.add(normalizedRelPath.split('/')[0].toLowerCase())
      }

      // Reserve a separate namespace even if a declared file occupies .omen-literal.
      let literalDir = '.omen-literal'
      for (let i = 1; roots.has(literalDir); i++) literalDir = '.omen-literal-' + i
      for (const normalizedRelPath of resolvedFiles) {
        const realFile = resolve(realCwd, normalizedRelPath)
        if (realpathSync(realFile) !== realFile) {
          throw new Error('GEMINI_CONTEXT_SYMLINK_ESCAPE: context path changed: ' + normalizedRelPath)
        }
        const { buffer: buf } = readRegularFileNoFollow(
          realFile,
          MAX_CONTEXT_TOTAL_BYTES - totalBytes,
          normalizedRelPath,
          {
            missing: 'GEMINI_CONTEXT_MISSING_FILE',
            symlink: 'GEMINI_CONTEXT_SYMLINK_ESCAPE',
            notFile: 'GEMINI_CONTEXT_NOT_REGULAR_FILE',
            hardlink: 'GEMINI_CONTEXT_HARDLINK',
            tooLarge: 'GEMINI_CONTEXT_TOO_LARGE',
          },
        )

        const sha256 = sha256Hex(buf)
        if (isNativeMedia(buf)) expectedMediaFiles++

        if (realBundleDir && realBundleDirPrefix) {
          // Upstream trims entries, interprets !excludes/globs and normalizes backslashes.
          let name = normalizedRelPath
          if (/^!|^\s|\s$|[*?[\]{}\\]/.test(name) || name.length > 1024) {
            const base = literalDir + '/' + sha256Hex(name).slice(0, 16)
            name = base
            for (let i = 1; Object.hasOwn(pathMap, name); i++) name = base + '-' + i
            pathMap[name] = normalizedRelPath
          }
          const destPath = resolve(realBundleDir, name)
          if (!destPath.startsWith(realBundleDirPrefix)) {
            throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: bundle path escapes bundleDir: ${normalizedRelPath}`)
          }
          mkdirSync(dirname(destPath), { recursive: true, mode: 0o700 })
          writeFileExclusiveReadOnly(destPath, buf)
          bundleFiles.push(name)
        }

        fileEvidence.push({ path: normalizedRelPath, bytes: buf.length, sha256 })
        totalBytes += buf.length
      }
    }

    let legacyGitDiff: GeminiContextGitDiff | undefined
    let diffBuf: Buffer | undefined
    let gitDiffBytes = 0
    let gitDiffSha256: string | undefined
    let gitDiffSource: string | undefined
    let frozenWriterDigest: string | undefined = opts.expectedWriter?.digest

    if (opts.preparedDiff !== undefined) {
      const pd = opts.preparedDiff
      if (typeof pd.path !== 'string' || pd.path.trim().length === 0 || pd.path.includes('\0')) {
        throw new Error('GEMINI_CONTEXT_DIFF_INVALID: preparedDiff.path must be a non-empty file path')
      }
      if (pd.allowedDir !== undefined) {
        if (
          typeof pd.allowedDir !== 'string' ||
          pd.allowedDir.trim().length === 0 ||
          pd.allowedDir.includes('\0')
        ) {
          throw new Error('GEMINI_CONTEXT_DIFF_INVALID: preparedDiff.allowedDir must be a non-empty directory path')
        }
        let realAllowedDir: string
        try {
          realAllowedDir = realpathSync(pd.allowedDir)
        } catch (err) {
          throw new Error(
            `GEMINI_CONTEXT_DIFF_INVALID: cannot resolve preparedDiff.allowedDir: ${pd.allowedDir} (${err instanceof Error ? err.message : String(err)})`,
          )
        }
        if (!statSync(realAllowedDir).isDirectory()) {
          throw new Error(`GEMINI_CONTEXT_DIFF_INVALID: preparedDiff.allowedDir is not a directory: ${realAllowedDir}`)
        }
        const allowedPrefix = realAllowedDir.endsWith(sep) ? realAllowedDir : realAllowedDir + sep
        let pdLst
        try {
          pdLst = lstatSync(pd.path)
        } catch (err) {
          throw new Error(
            `GEMINI_CONTEXT_DIFF_MISSING: prepared diff does not exist: ${pd.path} (${err instanceof Error ? err.message : String(err)})`,
          )
        }
        if (pdLst.isSymbolicLink()) {
          throw new Error(`GEMINI_CONTEXT_DIFF_SYMLINK: refusing to read symlink prepared diff: ${pd.path}`)
        }
        const realDiffPath = realpathSync(pd.path)
        if (!realDiffPath.startsWith(allowedPrefix)) {
          throw new Error(`GEMINI_CONTEXT_DIFF_ESCAPE: prepared diff escapes allowedDir: ${pd.path}`)
        }
      }

      const { buffer } = readRegularFileNoFollow(pd.path, MAX_DIFF_BYTES, pd.path, {
        missing: 'GEMINI_CONTEXT_DIFF_MISSING',
        symlink: 'GEMINI_CONTEXT_DIFF_SYMLINK',
        notFile: 'GEMINI_CONTEXT_DIFF_NOT_FILE',
        hardlink: 'GEMINI_CONTEXT_DIFF_HARDLINK',
        tooLarge: 'GEMINI_CONTEXT_DIFF_TOO_LARGE',
      })
      const actualSha = sha256Hex(buffer)
      if (pd.expectedSha256 !== undefined && actualSha !== pd.expectedSha256.toLowerCase()) {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_INTEGRITY: prepared diff SHA-256 mismatch (expected ${pd.expectedSha256}, got ${actualSha})`,
        )
      }
      diffBuf = buffer
      gitDiffBytes = buffer.length
      if (gitDiffBytes > 0) gitDiffSha256 = actualSha
      gitDiffSource = pd.source ?? 'prepared'
    } else {
      const localSections: string[] = []
      const localSources: string[] = []
      let localUsedBytes = 0

      if (ctx?.gitDiff !== undefined) {
        const { args, source } = resolveGitDiffArgs(ctx.gitDiff)
        if (opts.hasGit === false) {
          throw new Error('GEMINI_CONTEXT_NO_GIT: context.gitDiff requires a git workspace')
        }
        const gitDiffStr = runBoundedGitDiffString(realCwd, args, MAX_DIFF_BYTES - localUsedBytes)
        localSources.push(source)
        if (gitDiffStr.length > 0) {
          localSections.push(gitDiffStr)
          localUsedBytes += Buffer.byteLength(gitDiffStr, 'utf8')
        }
        legacyGitDiff = ctx.gitDiff
      }

      if (ctx?.includeWriterDiff) {
        if (
          !opts.expectedWriter ||
          typeof opts.expectedWriter.digest !== 'string' ||
          !opts.expectedWriter.digest.trim()
        ) {
          throw new Error(
            'GEMINI_CONTEXT_WRITER_REQUIRED: context.includeWriterDiff requires an expectedWriter snapshot',
          )
        }
        frozenWriterDigest = opts.expectedWriter.digest
        const base = opts.expectedWriter.base
        if (base !== undefined && base.length > 0) {
          validateGitRef(base)
        }
        if (opts.hasGit !== false && base && isGitWorkTree(realCwd) && isValidGitRev(realCwd, base)) {
          const writerDiff = captureGitWriterDiff(
            realCwd,
            base,
            MAX_DIFF_BYTES - localUsedBytes,
          )
          localSources.push(`writer:${base}`)
          if (writerDiff.length > 0) {
            localSections.push(writerDiff)
            localUsedBytes += Buffer.byteLength(writerDiff, 'utf8')
          }
          legacyGitDiff = { mode: 'ref', ref: base }
        } else if (opts.expectedWriter.copyBaseDir) {
          const copyDiff = computeCopyUnifiedDiff(
            opts.expectedWriter.copyBaseDir,
            realCwd,
            MAX_DIFF_BYTES - localUsedBytes,
          )
          localSources.push('writer:copy')
          if (copyDiff.length > 0) {
            localSections.push(copyDiff)
            localUsedBytes += Buffer.byteLength(copyDiff, 'utf8')
          }
        } else if (totalBytes + localUsedBytes === 0) {
          throw new Error(
            'GEMINI_CONTEXT_REQUIRED: Gemini Web review/audit tasks must declare context.files, context.gitDiff, or context.includeWriterDiff (with non-empty evidence) because Gemini Web cannot inspect local files autonomously.',
          )
        }
      }

      if (localSources.length > 0) {
        const combined = combineDiffSections(localSections)
        diffBuf = Buffer.from(combined, 'utf8')
        if (diffBuf.length > MAX_DIFF_BYTES) {
          throw new Error(
            `GEMINI_CONTEXT_DIFF_TOO_LARGE: combined diff (${diffBuf.length} bytes) exceeds ${MAX_DIFF_BYTES} bytes limit`,
          )
        }
        gitDiffBytes = diffBuf.length
        if (gitDiffBytes > 0) gitDiffSha256 = sha256Hex(diffBuf)
        gitDiffSource = localSources.join('+')
      }
    }

    if (totalBytes + gitDiffBytes > MAX_CONTEXT_TOTAL_BYTES) {
      throw new Error(
        `GEMINI_CONTEXT_TOO_LARGE: total context files + diff (${totalBytes + gitDiffBytes} bytes) exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
      )
    }

    if (realBundleDir && realBundleDirPrefix && diffBuf && diffBuf.length > 0) {
      let patchFileName = '.omen-context.diff'
      let suffix = 1
      while (roots.has(patchFileName)) {
        patchFileName = `.omen-context-${suffix++}.diff`
      }
      const patchDest = resolve(realBundleDir, patchFileName)
      if (!patchDest.startsWith(realBundleDirPrefix)) {
        throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: patch file escapes bundleDir: ${patchFileName}`)
      }
      writeFileExclusiveReadOnly(patchDest, diffBuf)
      bundleFiles.push(patchFileName)
    }

    if (
      ((isCodeReviewRole(opts.role) && !opts.resuming) ||
        Boolean(opts.requireContext) ||
        Boolean(opts.expectedWriter)) &&
      totalBytes + gitDiffBytes === 0
    ) {
      throw new Error(
        'GEMINI_CONTEXT_REQUIRED: Gemini Web review/audit tasks must declare context.files, context.gitDiff, or context.includeWriterDiff (with non-empty evidence) because Gemini Web cannot inspect local files autonomously.',
      )
    }

    if (realBundleDir) {
      sealBundleDirReadOnly(realBundleDir)
    }

    const expectedFiles = resolvedFiles.length + Number(gitDiffBytes > 0)
    const evidence: GeminiContextEvidence = {
      files: fileEvidence,
      expectedFiles,
      expectedTextFiles: expectedFiles - expectedMediaFiles,
      expectedMediaFiles,
      totalBytes,
      gitDiffBytes,
      ...(gitDiffSha256 !== undefined ? { gitDiffSha256 } : {}),
      ...(gitDiffSource !== undefined ? { gitDiffSource } : {}),
      ...(frozenWriterDigest !== undefined ? { frozenWriterDigest } : {}),
      truncated: false,
    }

    return {
      files: resolvedFiles,
      ...(Object.keys(pathMap).length
        ? { extraPromptPrefix: 'Bundle paths to original repository paths: ' + JSON.stringify(pathMap) + '\n\n' }
        : {}),
      ...(realBundleDir !== undefined ? { bundleDir: realBundleDir, bundleFiles } : {}),
      ...(realBundleDir === undefined && legacyGitDiff !== undefined ? { gitDiff: legacyGitDiff } : {}),
      evidence,
    }
  } catch (err) {
    if (createdBundleDir && (realBundleDir || createdBundlePath)) {
      try {
        cleanupSealedBundleDir(realBundleDir ?? createdBundlePath!)
      } catch {}
    }
    throw err
  }
}

export function readBoundedGeminiOutput(
  outputPath: string,
  allowedOutputsDir: string,
  maxBytes = MAX_GEMINI_OUTPUT_BYTES,
): string {
  if (
    typeof allowedOutputsDir !== 'string' ||
    allowedOutputsDir.trim().length === 0 ||
    allowedOutputsDir.includes('\0')
  ) {
    throw new Error('GEMINI_OUTPUT_INVALID_DIR: allowedOutputsDir must be a non-empty directory path')
  }
  if (typeof outputPath !== 'string' || outputPath.trim().length === 0 || outputPath.includes('\0')) {
    throw new Error('GEMINI_OUTPUT_INVALID_PATH: outputPath must be a non-empty file path')
  }
  if (typeof maxBytes !== 'number' || !Number.isFinite(maxBytes) || maxBytes < 0) {
    throw new Error('GEMINI_OUTPUT_INVALID_LIMIT: maxBytes must be a non-negative finite number')
  }

  let realDir: string
  try {
    realDir = realpathSync(allowedOutputsDir)
  } catch (err) {
    throw new Error(
      `GEMINI_OUTPUT_INVALID_DIR: allowedOutputsDir does not exist or cannot be resolved: ${allowedOutputsDir} (${err instanceof Error ? err.message : String(err)})`,
    )
  }
  if (!statSync(realDir).isDirectory()) {
    throw new Error(`GEMINI_OUTPUT_INVALID_DIR: allowedOutputsDir is not a directory: ${realDir}`)
  }
  const realDirPrefix = realDir.endsWith(sep) ? realDir : realDir + sep

  let lst
  try {
    lst = lstatSync(outputPath)
  } catch (err) {
    throw new Error(
      `GEMINI_OUTPUT_MISSING: output file does not exist: ${outputPath} (${err instanceof Error ? err.message : String(err)})`,
    )
  }
  if (lst.isSymbolicLink()) {
    throw new Error(`GEMINI_OUTPUT_SYMLINK: refusing to read symlink output file: ${outputPath}`)
  }
  if (!lst.isFile()) {
    throw new Error(`GEMINI_OUTPUT_NOT_FILE: output path is not a regular file: ${outputPath}`)
  }

  let realFile: string
  try {
    realFile = realpathSync(outputPath)
  } catch (err) {
    throw new Error(
      `GEMINI_OUTPUT_MISSING: cannot resolve output file: ${outputPath} (${err instanceof Error ? err.message : String(err)})`,
    )
  }
  if (!realFile.startsWith(realDirPrefix)) {
    throw new Error(
      `GEMINI_OUTPUT_ESCAPE: output file escapes allowed outputs directory: ${outputPath}`,
    )
  }

  const { buffer } = readRegularFileNoFollow(realFile, maxBytes, outputPath, {
    missing: 'GEMINI_OUTPUT_MISSING',
    symlink: 'GEMINI_OUTPUT_SYMLINK',
    notFile: 'GEMINI_OUTPUT_NOT_FILE',
    hardlink: 'GEMINI_OUTPUT_HARDLINK',
    tooLarge: 'GEMINI_OUTPUT_TOO_LARGE',
  })
  return new TextDecoder('utf-8', { fatal: false }).decode(buffer)
}
