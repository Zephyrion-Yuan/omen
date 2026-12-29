import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  openSync,
  readFileSync,
  readSync,
  realpathSync,
  statSync,
} from 'node:fs'
import { isAbsolute, posix, relative, resolve, sep } from 'node:path'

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
  gitDiffSource?: string
  frozenWriterDigest?: string
  inlineEncodedBytes?: number
  uploadedFiles?: number
  truncated: boolean
}

export interface PreparedGeminiContext {
  files: string[]
  gitDiff?: GeminiContextGitDiff
  extraPromptPrefix?: string
  evidence: GeminiContextEvidence
}

const MAX_CONTEXT_FILES = 64
const MAX_CONTEXT_TOTAL_BYTES = 32 * 1024 * 1024
const MAX_GIT_DIFF_BYTES = 16 * 1024 * 1024
const CODE_REVIEW_ROLES = new Set(['strict_auditor', 'sanitized_auditor'])

export function isCodeReviewRole(role?: string): boolean {
  return typeof role === 'string' && CODE_REVIEW_ROLES.has(role)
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

function runBoundedGitDiff(realCwd: string, args: string[]): number {
  try {
    const out = execFileSync('git', ['diff', '--no-ext-diff', '--no-textconv', ...args, '--'], {
      cwd: realCwd,
      encoding: 'utf8',
      maxBuffer: MAX_GIT_DIFF_BYTES,
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    const bytes = Buffer.byteLength(out, 'utf8')
    if (bytes > MAX_GIT_DIFF_BYTES) {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff (${bytes} bytes) exceeds ${MAX_GIT_DIFF_BYTES} bytes limit`,
      )
    }
    return bytes
  } catch (err: any) {
    if (err?.message?.startsWith('GEMINI_CONTEXT_')) throw err
    if (err?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER') {
      throw new Error(
        `GEMINI_CONTEXT_DIFF_TOO_LARGE: git diff exceeds ${MAX_GIT_DIFF_BYTES} bytes limit`,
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

export function prepareGeminiContext(opts: {
  cwd: string
  context?: GeminiContextInput
  role?: string
  expectedWriter?: { digest: string; base?: string }
  hasGit?: boolean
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

      let lst
      try {
        lst = lstatSync(candidate)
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

      const st = lst.isSymbolicLink() ? statSync(realFile) : lst
      if (!st.isFile()) {
        throw new Error(`GEMINI_CONTEXT_NOT_REGULAR_FILE: declared context path is not a regular file: ${raw}`)
      }

      const normalizedRelPath = rel.split(sep).join('/')
      if (seenRelPaths.has(normalizedRelPath)) continue

      if (fileEvidence.length >= MAX_CONTEXT_FILES) {
        throw new Error(
          `GEMINI_CONTEXT_TOO_MANY_FILES: declared context exceeds maximum of ${MAX_CONTEXT_FILES} files`,
        )
      }
      if (totalBytes + st.size > MAX_CONTEXT_TOTAL_BYTES) {
        throw new Error(
          `GEMINI_CONTEXT_TOO_LARGE: declared context files exceed ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
        )
      }

      const buf = readFileSync(realFile)
      if (totalBytes + buf.length > MAX_CONTEXT_TOTAL_BYTES) {
        throw new Error(
          `GEMINI_CONTEXT_TOO_LARGE: declared context files exceed ${MAX_CONTEXT_TOTAL_BYTES} bytes limit`,
        )
      }
      const sha256 = createHash('sha256').update(buf).digest('hex')
      seenRelPaths.add(normalizedRelPath)
      resolvedFiles.push(normalizedRelPath)
      fileEvidence.push({ path: normalizedRelPath, bytes: buf.length, sha256 })
      totalBytes += buf.length
    }
  }

  let effectiveGitDiff: GeminiContextGitDiff | undefined
  let gitDiffBytes = 0
  let gitDiffSource: string | undefined
  let frozenWriterDigest: string | undefined = opts.expectedWriter?.digest

  if (ctx?.gitDiff !== undefined) {
    const { args, source } = resolveGitDiffArgs(ctx.gitDiff)
    if (opts.hasGit === false) {
      throw new Error('GEMINI_CONTEXT_NO_GIT: context.gitDiff requires a git workspace')
    }
    gitDiffBytes = runBoundedGitDiff(realCwd, args)
    gitDiffSource = source
    effectiveGitDiff = ctx.gitDiff
  }

  if (ctx?.includeWriterDiff) {
    if (!opts.expectedWriter || typeof opts.expectedWriter.digest !== 'string' || !opts.expectedWriter.digest.trim()) {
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
      gitDiffBytes = runBoundedGitDiff(realCwd, [base])
      gitDiffSource = `writer:${base}`
      effectiveGitDiff = { mode: 'ref', ref: base }
    } else if (resolvedFiles.length === 0 && gitDiffBytes === 0) {
      throw new Error(
        'GEMINI_CONTEXT_REQUIRED: Gemini Web review/audit tasks must declare context.files, context.gitDiff, or context.includeWriterDiff (with non-empty evidence) because Gemini Web cannot inspect local files autonomously.',
      )
    }
  }

  if (
    (isCodeReviewRole(opts.role) || Boolean(opts.expectedWriter)) &&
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
    ...(gitDiffSource !== undefined ? { gitDiffSource } : {}),
    ...(frozenWriterDigest !== undefined ? { frozenWriterDigest } : {}),
    truncated: false,
  }

  return {
    files: resolvedFiles,
    ...(effectiveGitDiff !== undefined ? { gitDiff: effectiveGitDiff } : {}),
    evidence,
  }
}

export function readBoundedGeminiOutput(
  outputPath: string,
  allowedOutputsDir: string,
  maxBytes = 16 * 1024 * 1024,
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

  const flags = constants.O_RDONLY | (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0)
  const fd = openSync(realFile, flags)
  try {
    const st = fstatSync(fd)
    if (!st.isFile()) {
      throw new Error(`GEMINI_OUTPUT_NOT_FILE: opened output path is not a regular file: ${outputPath}`)
    }
    if (st.nlink !== 1) {
      throw new Error(
        `GEMINI_OUTPUT_HARDLINK: refusing to read hardlinked output file (nlink=${st.nlink}): ${outputPath}`,
      )
    }
    if (st.size > maxBytes) {
      throw new Error(
        `GEMINI_OUTPUT_TOO_LARGE: output file (${st.size} bytes) exceeds limit (${maxBytes} bytes)`,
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
          `GEMINI_OUTPUT_TOO_LARGE: output file exceeded limit (${maxBytes} bytes) while reading`,
        )
      }
      chunks.push(Buffer.from(scratch.subarray(0, n)))
    }
    const content = Buffer.concat(chunks, total)
    return new TextDecoder('utf-8', { fatal: false }).decode(content)
  } finally {
    closeSync(fd)
  }
}
