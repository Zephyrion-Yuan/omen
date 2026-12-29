import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  closeSync,
  constants,
  fchmodSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readSync,
  realpathSync,
  statSync,
  writeSync,
} from 'node:fs'
import { dirname, isAbsolute, join, posix, relative, resolve, sep } from 'node:path'
import type { ContextSpec, WorkspaceLease } from './types.js'

export type GeminiContextGitDiff =
  | 'working'
  | 'staged'
  | { mode: 'working' | 'staged' | 'ref'; ref?: string }

export interface GeminiContextInput {
  files?: string[]
  gitDiff?: GeminiContextGitDiff
  includeWriterDiff?: boolean
}

export interface GeminiContextFileEvidence {
  path: string
  bytes: number
  sha256: string
}

export interface GeminiContextEvidence {
  files: GeminiContextFileEvidence[]
  totalBytes: number
  gitDiffBytes: number
  gitDiffSha256?: string
  gitDiffSource?: string
  frozenWriterDigest?: string
  inlineEncodedBytes?: number
  uploadedFiles?: number
  truncated: boolean
}

export interface PreparedGeminiContext {
  files: string[]
  bundleDir?: string
  bundleFiles?: string[]
  gitDiff?: GeminiContextGitDiff
  extraPromptPrefix?: string
  evidence: GeminiContextEvidence
}

export const MAX_GEMINI_OUTPUT_BYTES = 4 * 1024 * 1024

const MAX_CONTEXT_FILES = 64
const MAX_CONTEXT_TOTAL_BYTES = 32 * 1024 * 1024
const CODE_REVIEW_ROLES = new Set(['strict_auditor', 'sanitized_auditor'])

export function isCodeReviewRole(role?: string): boolean {
  return typeof role === 'string' && CODE_REVIEW_ROLES.has(role)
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
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" (${st.size} bytes) exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes diff limit`,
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
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: file "${label}" exceeded ${MAX_CONTEXT_TOTAL_BYTES} bytes diff limit`,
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

function writeFileNoFollow(destPath: string, data: Buffer, mode = 0o600): void {
  const flags =
    constants.O_WRONLY |
    constants.O_CREAT |
    constants.O_TRUNC |
    (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0)
  const fd = openSync(destPath, flags, mode)
  try {
    let off = 0
    while (off < data.length) {
      off += writeSync(fd, data, off, data.length - off)
    }
    fchmodSync(fd, mode)
  } finally {
    closeSync(fd)
  }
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
  const text = new TextDecoder('utf-8', { fatal: false }).decode(buf)
  const endsWithNewline = text.endsWith('\n')
  const trimmed = endsWithNewline ? text.slice(0, -1) : text
  return { lines: trimmed.split('\n'), endsWithNewline }
}

function gitModeString(mode: number): string {
  return (mode & 0o111) !== 0 ? '100755' : '100644'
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

function formatModifiedFileDiff(
  rel: string,
  oldBuf: Buffer,
  newBuf: Buffer,
  oldBinary: boolean,
  newBinary: boolean,
): string {
  if (!oldBinary && !newBinary && oldBuf.equals(newBuf)) return ''
  if (oldBinary || newBinary) {
    if (oldBuf.length > 0 && newBuf.length > 0 && oldBuf.equals(newBuf)) return ''
    return `diff --git a/${rel} b/${rel}\nBinary files a/${rel} and b/${rel} differ\n`
  }

  const oldSplit = splitLines(oldBuf)
  const newSplit = splitLines(newBuf)
  const oldLines = oldSplit.lines
  const newLines = newSplit.lines
  const oldEndsNl = oldSplit.endsWithNewline
  const newEndsNl = newSplit.endsWithNewline

  let prefix = 0
  const maxPrefixLimit =
    oldEndsNl === newEndsNl
      ? Math.min(oldLines.length, newLines.length)
      : Math.max(0, Math.min(oldLines.length, newLines.length) - 1)
  while (prefix < maxPrefixLimit && oldLines[prefix] === newLines[prefix]) {
    prefix++
  }

  let suffix = 0
  if (oldEndsNl === newEndsNl) {
    while (
      suffix < oldLines.length - prefix &&
      suffix < newLines.length - prefix &&
      oldLines[oldLines.length - 1 - suffix] === newLines[newLines.length - 1 - suffix]
    ) {
      suffix++
    }
  }

  const midOld = oldLines.slice(prefix, oldLines.length - suffix)
  const midNew = newLines.slice(prefix, newLines.length - suffix)

  let midRawOps: Array<{ op: '=' | '-' | '+'; line: string }>
  if (
    oldEndsNl !== newEndsNl &&
    midOld.length === 1 &&
    midNew.length === 1 &&
    midOld[0] === midNew[0]
  ) {
    midRawOps = [
      { op: '-', line: midOld[0] },
      { op: '+', line: midNew[0] },
    ]
  } else {
    const computed =
      midOld.length + midNew.length <= 4000 ? myersDiffLines(midOld, midNew) : null
    midRawOps =
      computed ?? [
        ...midOld.map((line) => ({ op: '-' as const, line })),
        ...midNew.map((line) => ({ op: '+' as const, line })),
      ]
  }

  const ops: DiffOp[] = []
  let oldLn = 1
  let newLn = 1
  for (let i = 0; i < prefix; i++) {
    ops.push({ op: '=', line: oldLines[i], oldLine: oldLn++, newLine: newLn++ })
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
  for (let i = oldLines.length - suffix; i < oldLines.length; i++) {
    ops.push({ op: '=', line: oldLines[i], oldLine: oldLn++, newLine: newLn++ })
  }

  // Group non-equal ops into unified diff hunks with 3 lines of context.
  const CONTEXT = 3
  const changeIndices: number[] = []
  for (let i = 0; i < ops.length; i++) {
    if (ops[i].op !== '=') changeIndices.push(i)
  }
  if (changeIndices.length === 0) return ''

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
      out.push((o.op === '=' ? ' ' : o.op) + o.line)
      if (
        (o.op === '-' || o.op === '=') &&
        !oldEndsNl &&
        o.oldLine === oldLines.length
      ) {
        out.push('\\ No newline at end of file')
      }
      if (
        o.op === '+' &&
        !newEndsNl &&
        o.newLine === newLines.length
      ) {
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
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff (${bytes} bytes) exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
      )
    }
    return out
  } catch (err: any) {
    if (err?.message?.startsWith('GEMINI_CONTEXT_')) throw err
    if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER') {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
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

function captureGitWriterDiff(realWorkspace: string, base: string, maxBytes: number): string {
  validateGitRef(base)
  const trackedDiff = runBoundedGitDiffString(realWorkspace, [base], maxBytes)
  const parts: string[] = []
  let usedBytes = 0
  if (trackedDiff.length > 0) {
    parts.push(trackedDiff.endsWith('\n') ? trackedDiff : trackedDiff + '\n')
    usedBytes += Buffer.byteLength(parts[0], 'utf8')
  }

  let untrackedRaw: string
  try {
    untrackedRaw = execFileSync('git', ['ls-files', '--others', '--exclude-standard', '-z'], {
      cwd: realWorkspace,
      encoding: 'utf8',
      maxBuffer: MAX_CONTEXT_TOTAL_BYTES,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
  } catch (err: any) {
    const detail =
      typeof err?.stderr === 'string' && err.stderr.trim()
        ? err.stderr.trim()
        : err instanceof Error
          ? err.message
          : String(err)
    throw new Error(`GEMINI_CONTEXT_GIT_ERROR: failed to enumerate untracked files: ${detail}`)
  }

  const realWorkspacePrefix = realWorkspace.endsWith(sep) ? realWorkspace : realWorkspace + sep
  const untrackedPaths = untrackedRaw
    .split('\0')
    .filter((p) => p.length > 0)
    .sort()

  for (const relRaw of untrackedPaths) {
    if (relRaw.includes('\0') || isAbsolute(relRaw) || relRaw.startsWith('/') || relRaw.startsWith('\\')) {
      continue
    }
    const segs = relRaw.split(/[\\/]+/)
    if (segs.some((s) => s === '..')) continue
    const absPath = resolve(realWorkspace, relRaw)
    if (!absPath.startsWith(realWorkspacePrefix)) continue

    let realPath: string
    try {
      const lst = lstatSync(absPath)
      if (lst.isSymbolicLink() || !lst.isFile()) continue
      realPath = realpathSync(absPath)
    } catch {
      continue
    }
    if (!realPath.startsWith(realWorkspacePrefix)) continue

    const rel = relative(realWorkspace, realPath).split(sep).join('/')
    const remaining = maxBytes - usedBytes
    if (remaining <= 0) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git writer diff exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
      )
    }

    const read = tryReadRegularFileForDiff(realPath, remaining, rel)
    if (!read) continue
    const hunk = formatAddedFileDiff(rel, read.buffer, read.mode, read.binary)
    const hunkBytes = Buffer.byteLength(hunk, 'utf8')
    if (usedBytes + hunkBytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git writer diff exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
      )
    }
    parts.push(hunk)
    usedBytes += hunkBytes
  }

  return parts.join('')
}

function collectCopyTreeFiles(rootDir: string): { realRoot: string; files: Map<string, string> } {
  const realRoot = realpathSync(rootDir)
  if (!statSync(realRoot).isDirectory()) {
    throw new Error(`GEMINI_CONTEXT_INVALID_CWD: path is not a directory: ${realRoot}`)
  }
  const realRootPrefix = realRoot.endsWith(sep) ? realRoot : realRoot + sep
  const files = new Map<string, string>()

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
        const rel = relative(realRoot, fullPath).split(sep).join('/')
        if (rel && !rel.startsWith('..') && !isAbsolute(rel)) {
          files.set(rel, fullPath)
        }
      }
    }
  }

  walk(realRoot)
  return { realRoot, files }
}

function filesAreIdentical(pathA: string, pathB: string): boolean | null {
  let fdA: number | undefined
  let fdB: number | undefined
  try {
    fdA = openSync(pathA, openReadFlags())
    fdB = openSync(pathB, openReadFlags())
    const stA = fstatSync(fdA)
    const stB = fstatSync(fdB)
    if (!stA.isFile() || stA.nlink !== 1 || !stB.isFile() || stB.nlink !== 1) return null
    if (stA.size !== stB.size) return false
    const bufA = Buffer.allocUnsafe(64 * 1024)
    const bufB = Buffer.allocUnsafe(64 * 1024)
    let pos = 0
    while (pos < stA.size) {
      const nA = readSync(fdA, bufA, 0, bufA.length, pos)
      const nB = readSync(fdB, bufB, 0, bufB.length, pos)
      if (nA !== nB) return false
      if (nA === 0) break
      if (!bufA.subarray(0, nA).equals(bufB.subarray(0, nB))) return false
      pos += nA
    }
    return true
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
    const oldPath = baseTree.files.get(rel)
    const newPath = workTree.files.get(rel)

    if (oldPath && newPath) {
      const same = filesAreIdentical(oldPath, newPath)
      if (same === true) continue
    }

    const remaining = maxBytes - usedBytes
    if (remaining <= 0) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: copy writer diff exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
      )
    }

    let hunk = ''
    if (!oldPath && newPath) {
      const readNew = tryReadRegularFileForDiff(newPath, remaining, rel)
      if (!readNew) continue
      hunk = formatAddedFileDiff(rel, readNew.buffer, readNew.mode, readNew.binary)
    } else if (oldPath && !newPath) {
      const readOld = tryReadRegularFileForDiff(oldPath, remaining, rel)
      if (!readOld) continue
      hunk = formatDeletedFileDiff(rel, readOld.buffer, readOld.mode, readOld.binary)
    } else if (oldPath && newPath) {
      const readOld = tryReadRegularFileForDiff(oldPath, remaining, rel)
      const readNew = tryReadRegularFileForDiff(newPath, remaining, rel)
      if (!readOld && !readNew) continue
      if (!readOld && readNew) {
        hunk = formatAddedFileDiff(rel, readNew.buffer, readNew.mode, readNew.binary)
      } else if (readOld && !readNew) {
        hunk = formatDeletedFileDiff(rel, readOld.buffer, readOld.mode, readOld.binary)
      } else if (readOld && readNew) {
        hunk = formatModifiedFileDiff(rel, readOld.buffer, readNew.buffer, readOld.binary, readNew.binary)
      }
    }

    if (!hunk) continue
    const hunkBytes = Buffer.byteLength(hunk, 'utf8')
    if (usedBytes + hunkBytes > maxBytes) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: copy writer diff exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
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
      if (!isGitWorkTree(realWorkspace) || !isValidGitRev(realWorkspace, writerWs.base)) {
        throw new Error(
          `GEMINI_CONTEXT_GIT_ERROR: cannot compute git writer diff from base "${writerWs.base}" in ${realWorkspace}`,
        )
      }
      const writerDiff = captureGitWriterDiff(
        realWorkspace,
        writerWs.base,
        MAX_CONTEXT_TOTAL_BYTES - usedBytes,
      )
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
        MAX_CONTEXT_TOTAL_BYTES - usedBytes,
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
      MAX_CONTEXT_TOTAL_BYTES - usedBytes,
    )
    sources.push(source)
    if (repoDiff.length > 0) {
      sections.push(repoDiff)
      usedBytes += Buffer.byteLength(repoDiff, 'utf8')
    }
  }

  const diff = combineDiffSections(sections)
  const bytes = Buffer.byteLength(diff, 'utf8')
  if (bytes > MAX_CONTEXT_TOTAL_BYTES) {
    throw new Error(
      `GEMINI_CONTEXT_DIFF_TOO_LARGE: combined diff (${bytes} bytes) exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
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
  const bundleFiles: string[] = []
  if (opts.bundleDir !== undefined) {
    if (
      typeof opts.bundleDir !== 'string' ||
      opts.bundleDir.trim().length === 0 ||
      opts.bundleDir.includes('\0')
    ) {
      throw new Error('GEMINI_CONTEXT_INVALID_BUNDLE_DIR: bundleDir must be a non-empty directory path')
    }
    mkdirSync(opts.bundleDir, { recursive: true, mode: 0o700 })
    const bLst = lstatSync(opts.bundleDir)
    if (bLst.isSymbolicLink() || !bLst.isDirectory()) {
      throw new Error(`GEMINI_CONTEXT_INVALID_BUNDLE_DIR: bundleDir must be a non-symlink directory: ${opts.bundleDir}`)
    }
    realBundleDir = realpathSync(opts.bundleDir)
    realBundleDirPrefix = realBundleDir.endsWith(sep) ? realBundleDir : realBundleDir + sep
  }

  const realCwdPrefix = realCwd.endsWith(sep) ? realCwd : realCwd + sep
  const ctx = opts.context

  const resolvedFiles: string[] = []
  const fileEvidence: GeminiContextFileEvidence[] = []
  const seenRelPaths = new Set<string>()
  let totalBytes = 0

  if (ctx?.files !== undefined) {
    if (!Array.isArray(ctx.files)) {
      throw new Error('GEMINI_CONTEXT_INVALID_FILES: context.files must be an array of relative paths')
    }
    for (const raw of ctx.files) {
      if (typeof raw !== 'string' || raw.trim().length === 0 || raw.includes('\0')) {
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
      if (!rel || rel === '.' || rel.startsWith('..') || isAbsolute(rel)) {
        throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: resolved path escapes cwd: ${raw}`)
      }

      const normalizedRelPath = rel.split(sep).join('/')
      if (seenRelPaths.has(normalizedRelPath)) continue

      if (fileEvidence.length >= MAX_CONTEXT_FILES) {
        throw new Error(
          `GEMINI_CONTEXT_TOO_MANY_FILES: declared context exceeds maximum of ${MAX_CONTEXT_FILES} files`,
        )
      }

      const { buffer: buf } = readRegularFileNoFollow(
        realFile,
        MAX_CONTEXT_TOTAL_BYTES - totalBytes,
        raw,
        {
          missing: 'GEMINI_CONTEXT_MISSING_FILE',
          symlink: 'GEMINI_CONTEXT_SYMLINK_ESCAPE',
          notFile: 'GEMINI_CONTEXT_NOT_REGULAR_FILE',
          hardlink: 'GEMINI_CONTEXT_HARDLINK',
          tooLarge: 'GEMINI_CONTEXT_TOO_LARGE',
        },
      )

      const sha256 = sha256Hex(buf)

      if (realBundleDir && realBundleDirPrefix) {
        const destPath = resolve(realBundleDir, normalizedRelPath)
        if (!destPath.startsWith(realBundleDirPrefix)) {
          throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: bundle path escapes bundleDir: ${normalizedRelPath}`)
        }
        mkdirSync(dirname(destPath), { recursive: true, mode: 0o700 })
        writeFileNoFollow(destPath, buf, 0o600)
        bundleFiles.push(normalizedRelPath)
      }

      seenRelPaths.add(normalizedRelPath)
      resolvedFiles.push(normalizedRelPath)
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

    const { buffer } = readRegularFileNoFollow(pd.path, MAX_CONTEXT_TOTAL_BYTES, pd.path, {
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
      const gitDiffStr = runBoundedGitDiffString(realCwd, args, MAX_CONTEXT_TOTAL_BYTES - localUsedBytes)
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
          MAX_CONTEXT_TOTAL_BYTES - localUsedBytes,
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
          MAX_CONTEXT_TOTAL_BYTES - localUsedBytes,
        )
        localSources.push('writer:copy')
        if (copyDiff.length > 0) {
          localSections.push(copyDiff)
          localUsedBytes += Buffer.byteLength(copyDiff, 'utf8')
        }
      } else if (resolvedFiles.length === 0 && localUsedBytes === 0) {
        throw new Error(
          'GEMINI_CONTEXT_REQUIRED: Gemini Web review/audit tasks must declare context.files, context.gitDiff, or context.includeWriterDiff (with non-empty evidence) because Gemini Web cannot inspect local files autonomously.',
        )
      }
    }

    if (localSources.length > 0) {
      const combined = combineDiffSections(localSections)
      diffBuf = Buffer.from(combined, 'utf8')
      if (diffBuf.length > MAX_CONTEXT_TOTAL_BYTES) {
        throw new Error(
          `GEMINI_CONTEXT_DIFF_TOO_LARGE: combined diff (${diffBuf.length} bytes) exceeds ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
        )
      }
      gitDiffBytes = diffBuf.length
      if (gitDiffBytes > 0) gitDiffSha256 = sha256Hex(diffBuf)
      gitDiffSource = localSources.join('+')
    }
  }

  if (realBundleDir && realBundleDirPrefix && diffBuf && diffBuf.length > 0) {
    let patchFileName = '.omen-context.diff'
    let suffix = 1
    while (seenRelPaths.has(patchFileName)) {
      patchFileName = `.omen-context-${suffix++}.diff`
    }
    const patchDest = resolve(realBundleDir, patchFileName)
    if (!patchDest.startsWith(realBundleDirPrefix)) {
      throw new Error(`GEMINI_CONTEXT_PATH_TRAVERSAL: patch file escapes bundleDir: ${patchFileName}`)
    }
    writeFileNoFollow(patchDest, diffBuf, 0o600)
    bundleFiles.push(patchFileName)
  }

  if (
    ((isCodeReviewRole(opts.role) && !opts.resuming) || Boolean(opts.expectedWriter)) &&
    resolvedFiles.length === 0 &&
    gitDiffBytes === 0
  ) {
    throw new Error(
      'GEMINI_CONTEXT_REQUIRED: Gemini Web review/audit tasks must declare context.files, context.gitDiff, or context.includeWriterDiff (with non-empty evidence) because Gemini Web cannot inspect local files autonomously.',
    )
  }

  const evidence: GeminiContextEvidence = {
    files: fileEvidence,
    totalBytes,
    gitDiffBytes,
    ...(gitDiffSha256 !== undefined ? { gitDiffSha256 } : {}),
    ...(gitDiffSource !== undefined ? { gitDiffSource } : {}),
    ...(frozenWriterDigest !== undefined ? { frozenWriterDigest } : {}),
    truncated: false,
  }

  return {
    files: resolvedFiles,
    ...(realBundleDir !== undefined ? { bundleDir: realBundleDir, bundleFiles } : {}),
    ...(realBundleDir === undefined && legacyGitDiff !== undefined ? { gitDiff: legacyGitDiff } : {}),
    evidence,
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
