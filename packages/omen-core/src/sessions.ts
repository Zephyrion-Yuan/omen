// Runs inside the sandbox. The host sees an opaque data stream, never a
// sandbox-supplied file path. Login databases are not session archives.
import {
  closeSync,
  constants,
  existsSync,
  fchmodSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  writeFileSync,
} from 'node:fs'
import { createHash } from 'node:crypto'
import { lstat, open, realpath, readdir } from 'node:fs/promises'
import { dirname, join, relative, resolve, sep } from 'node:path'
import { homedir } from 'node:os'
import { execFileSync } from 'node:child_process'
import { StringDecoder } from 'node:string_decoder'
import { check } from './paths.js'
import type { Engine, Job } from './types.js'

export const SESSION_ARCHIVE_LIMIT = 64 * 1024 * 1024
export const archivePath = process.env.OMEN_ARCHIVE_PATH || '/run/omen/resume.json'
const GEMINI_SESSION_ID_RE = /^g_[0-9a-f]{16}$/
const GEMINI_CONVERSATION_ID_RE = /^c_[A-Za-z0-9_-]{6,128}$/
const GEMINI_ID_RE = /^(?:g_[0-9a-f]{16}|c_[A-Za-z0-9_-]{6,128})$/
const UNSAFE_GEMINI_PATH_PARTS = new Set(['', '.', '..', '__proto__', 'constructor', 'prototype'])

export function geminiDataDir() {
  return process.env.OMEN_GEMINI_DATA_DIR || join(process.env.TMPDIR || '/tmp', 'omen-gemini-state')
}
function sanitizeGeminiMetaId(v: unknown): string | undefined {
  return typeof v === 'string' && v.length > 0 && v.length <= 256 && !/[\x00-\x1f\x7f]/.test(v)
    ? v
    : undefined
}
function sanitizeGeminiSyncedFiles(session: {
  status?: unknown
  cloudStopped?: unknown
  syncedFiles?: unknown
}): Record<string, string> | undefined {
  // Upstream records hashes at routing time, before the turn has succeeded.
  const files = session.syncedFiles
  if (
    session.status !== 'completed' ||
    session.cloudStopped === false ||
    !files ||
    typeof files !== 'object' ||
    Object.getPrototypeOf(files) !== Object.prototype
  ) {
    return
  }
  const clean: Record<string, string> = Object.create(null)
  let count = 0
  for (const path in files) {
    if (
      !Object.hasOwn(files, path) ||
      path.length > 512 ||
      /^[A-Za-z]:|[\\\x00-\x1f\x7f-\x9f]/.test(path) ||
      path.split('/').some((part) => UNSAFE_GEMINI_PATH_PARTS.has(part))
    ) {
      continue
    }
    const hash = (files as Record<string, unknown>)[path]
    // gemini-run-mcp compares the first 16 lowercase hex digits of the file's SHA-256.
    if (typeof hash !== 'string' || !/^[0-9a-f]{16}$/.test(hash)) continue
    clean[path] = hash
    if (++count === 1024) break
  }
  return count ? clean : undefined
}
function writeSessionStubNoFollow(stubPath: string, content: string) {
  if (existsSync(stubPath)) {
    const existing = lstatSync(stubPath)
    check(existing.isFile() && existing.nlink === 1, 'Unsafe Gemini session stub path')
  }
  const flags =
    constants.O_WRONLY |
    constants.O_CREAT |
    constants.O_TRUNC |
    (typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0)
  const fd = openSync(stubPath, flags, 0o600)
  try {
    const st = fstatSync(fd)
    check(st.isFile() && st.nlink === 1, 'Unsafe Gemini session stub path')
    fchmodSync(fd, 0o600)
    writeFileSync(fd, content, 'utf8')
  } finally {
    closeSync(fd)
  }
}
function roots(j: Job) {
  if (j.endpoint.engine === 'codex') return ['.codex/sessions']
  if (j.endpoint.engine === 'agy')
    return ['.gemini/antigravity-cli/conversations', '.gemini/antigravity-cli/brain']
  return []
}
function validId(s: string, eng?: Engine) {
  if (eng === 'gemini') {
    check(GEMINI_ID_RE.test(s), 'Invalid native session ID')
    return
  }
  check(/^[\w-]{1,140}$/.test(s), 'Invalid native session ID')
}
function belongs(j: Job, name: string, sid: string) {
  const parts = name.split('/')
  if (parts.some((p) => !p || p === '.' || p === '..')) return false
  if (!roots(j).some((root) => name.startsWith(root + '/'))) return false
  if (j.endpoint.engine === 'codex')
    return name.endsWith('-' + sid + '.jsonl') || name.endsWith('/' + sid + '.jsonl')
  if (j.endpoint.engine === 'agy')
    return parts.includes(sid) || parts.at(-1)!.startsWith(sid + '.')
  return false
}
// Stream-read a single file directly into Base64 chunks (aligned to 3-byte boundaries via a
// 0..2 byte carry) bounded by `remainingBytes`: uses only a 64 KiB raw scratch buffer so peak
// memory NEVER doubles via Buffer.concat, and concurrent file growth cannot bypass the cap.
async function readBoundedFileBase64(
  path: string,
  remainingBytes: number,
  onNeedMore?: (need: number) => Promise<number>,
): Promise<{ body: string; bytesRead: number; limit: number }> {
  const fh = await open(path, 'r')
  try {
    const b64Parts: string[] = []
    let readTotal = 0
    let cap = remainingBytes
    // 65535 = 21845 * 3: divisible by 3 so full reads encode cleanly without padding.
    const scratch = Buffer.allocUnsafe(65535 + 2)
    let carryLen = 0
    for (;;) {
      const { bytesRead } = await fh.read(scratch, carryLen, 65535, null)
      if (bytesRead === 0) break
      readTotal += bytesRead
      if (readTotal > cap) {
        if (onNeedMore) cap = await onNeedMore(readTotal)
        check(readTotal <= cap, 'ARCHIVE_EXCEEDS_BUDGET')
      }
      const avail = carryLen + bytesRead
      const aligned = Math.floor(avail / 3) * 3
      if (aligned > 0) b64Parts.push(scratch.subarray(0, aligned).toString('base64'))
      carryLen = avail - aligned
      if (carryLen > 0) scratch.copy(scratch, 0, aligned, avail)
    }
    if (carryLen > 0) b64Parts.push(scratch.subarray(0, carryLen).toString('base64'))
    const body = b64Parts.length === 1 ? b64Parts[0] : b64Parts.join('')
    b64Parts.length = 0
    return { body, bytesRead: readTotal, limit: cap }
  } finally {
    await fh.close()
  }
}

export async function snapshotSession(
  j: Job,
  sid: string,
  channel?: { base: string; password: string },
  maxBytes = SESSION_ARCHIVE_LIMIT,
  requestPromote?: () => Promise<number>,
) {
  validId(sid, j.endpoint.engine)
  let cap = maxBytes
  let promoted = false
  const ensureCapacity = async (needed: number) => {
    if (needed <= cap) return cap
    if (!promoted && requestPromote) {
      promoted = true
      cap = await requestPromote()
    }
    check(needed <= cap, 'ARCHIVE_EXCEEDS_BUDGET')
    return cap
  }
  if (j.endpoint.engine === 'opencode') {
    check(channel, 'Missing archive server')
    const ac = new AbortController()
    const timer = setTimeout(() => ac.abort(), 8000)
    timer.unref?.()
    let resp: Response | undefined
    try {
      resp = await fetch(
        channel.base + '/api/experimental/session/' + encodeURIComponent(sid) + '/export',
        {
          headers: {
            authorization: 'Basic ' + Buffer.from('opencode:' + channel.password).toString('base64'),
          },
          signal: ac.signal,
          redirect: 'error',
        },
      )
      check(resp.ok && resp.body, 'Export unavailable')
      const contentLength = Number(resp.headers.get('content-length') ?? 0)
      if (Number.isFinite(contentLength) && contentLength > cap) {
        await ensureCapacity(contentLength)
      }
      // Decode stream incrementally via StringDecoder so raw Uint8Array chunks are never retained
      // or doubled through Buffer.concat.
      const decoder = new StringDecoder('utf8')
      const parts: string[] = []
      let size = 0
      for await (const chunk of resp.body as unknown as AsyncIterable<Uint8Array>) {
        size += chunk.byteLength
        if (size > cap) await ensureCapacity(size)
        parts.push(decoder.write(chunk))
      }
      const tail = decoder.end()
      if (tail) parts.push(tail)
      const text = parts.length === 1 ? parts[0] : parts.join('')
      parts.length = 0
      const { data } = JSON.parse(text)
      check(data?.info?.id === sid, 'Wrong session export')
      const out = Buffer.from(JSON.stringify(data))
      check(out.length <= SESSION_ARCHIVE_LIMIT, 'ARCHIVE_EXCEEDS_BUDGET')
      return out
    } catch (e) {
      // Immediately cancel any live HTTP export stream on deferral, budget rejection, or error
      // so deferred exclusive retries never leave a dangling backpressured server connection.
      ac.abort()
      try {
        await resp?.body?.cancel()
      } catch {}
      throw e
    } finally {
      clearTimeout(timer)
    }
  }
  if (j.endpoint.engine === 'gemini') {
    const sessionsDir = join(geminiDataDir(), 'sessions')
    let matched:
      | {
          sessionId?: string
          conversationId: string
          requestId?: string
          responseId?: string
          syncedFiles?: Record<string, string>
          exactSid: boolean
          updatedAt: number
        }
      | undefined
    if (existsSync(sessionsDir)) {
      const dirStat = await lstat(sessionsDir)
      if (dirStat.isDirectory()) {
        const realSessionsDir = await realpath(sessionsDir)
        for (const item of await readdir(sessionsDir, { withFileTypes: true })) {
          if (!item.isFile() || !item.name.endsWith('.json') || item.name === 'auth.json') continue
          const filePath = join(sessionsDir, item.name)
          let st
          try {
            st = await lstat(filePath)
          } catch {
            continue
          }
          if (!st.isFile() || st.nlink !== 1 || st.size > 1024 * 1024) continue
          let realFile: string
          try {
            realFile = await realpath(filePath)
          } catch {
            continue
          }
          if (!realFile.startsWith(realSessionsDir + sep)) continue
          let raw: any
          try {
            raw = JSON.parse(readFileSync(realFile, 'utf8'))
          } catch {
            continue
          }
          if (!raw || typeof raw !== 'object') continue
          const fileSid = typeof raw.sessionId === 'string' ? raw.sessionId : undefined
          const fileCid = typeof raw.conversationId === 'string' ? raw.conversationId : undefined
          if (fileSid !== sid && fileCid !== sid) continue
          if (!fileCid || !GEMINI_CONVERSATION_ID_RE.test(fileCid)) continue
          const validFileSid =
            fileSid && GEMINI_SESSION_ID_RE.test(fileSid) ? fileSid : undefined
          const curReq = sanitizeGeminiMetaId(raw.requestId)
          const curRes = sanitizeGeminiMetaId(raw.responseId)
          const parReq = sanitizeGeminiMetaId(raw.parentRequestId)
          const parRes = sanitizeGeminiMetaId(raw.parentResponseId)
          const hasCurPair = Boolean(curReq && curRes)
          const hasParPair = Boolean(parReq && parRes)
          const req = hasCurPair ? curReq : hasParPair ? parReq : undefined
          const res = hasCurPair ? curRes : hasParPair ? parRes : undefined
          const exactSid = fileSid === sid
          const updatedAt =
            typeof raw.updatedAt === 'number' && Number.isFinite(raw.updatedAt)
              ? raw.updatedAt
              : st.mtimeMs
          if (
            !matched ||
            (exactSid && !matched.exactSid) ||
            (exactSid === matched.exactSid && updatedAt >= matched.updatedAt)
          ) {
            matched = {
              ...(validFileSid ? { sessionId: validFileSid } : {}),
              conversationId: fileCid,
              ...(req && res ? { requestId: req, responseId: res } : {}),
              syncedFiles: sanitizeGeminiSyncedFiles(raw),
              exactSid,
              updatedAt,
            }
          }
        }
      }
    }
    let packet: Record<string, unknown> | undefined
    if (matched) {
      packet = {
        engine: 'gemini',
        sid,
        ...(matched.sessionId ? { sessionId: matched.sessionId } : {}),
        conversationId: matched.conversationId,
        ...(matched.syncedFiles ? { status: 'completed', syncedFiles: matched.syncedFiles } : {}),
        ...(matched.requestId && matched.responseId
          ? {
              requestId: matched.requestId,
              responseId: matched.responseId,
              parentRequestId: matched.requestId,
              parentResponseId: matched.responseId,
            }
          : {}),
      }
    } else if (sid.startsWith('c_') && GEMINI_CONVERSATION_ID_RE.test(sid)) {
      packet = {
        engine: 'gemini',
        sid,
        conversationId: sid,
      }
    }
    check(packet, 'No supported session files')
    const out = Buffer.from(JSON.stringify(packet))
    await ensureCapacity(out.length)
    check(out.length <= SESSION_ARCHIVE_LIMIT, 'ARCHIVE_EXCEEDS_BUDGET')
    return out
  }
  check(j.endpoint.engine === 'codex' || j.endpoint.engine === 'agy', 'Unsupported session engine')
  const files: { name: string; body: string }[] = []
  let bytes = 0
  for (const root of roots(j)) {
    const base = join(homedir(), root)
    if (!existsSync(base) || (await realpath(base)) !== base) continue
    const visit = async (folder: string): Promise<void> => {
      for (const item of await readdir(folder, { withFileTypes: true })) {
        const path = join(folder, item.name)
        if (item.isDirectory()) {
          if (j.endpoint.engine === 'codex' || folder !== base || item.name === sid)
            await visit(path)
          continue
        }
        const name = relative(homedir(), path)
        if (!item.isFile() || !belongs(j, name, sid)) continue
        const st = await lstat(path)
        check(
          st.nlink === 1 && st.isFile() && (await realpath(path)) === path,
          'Unsafe conversation file',
        )
        check(files.length < 4096, 'ARCHIVE_EXCEEDS_BUDGET')
        if (bytes + st.size > cap) await ensureCapacity(bytes + st.size)
        const res = await readBoundedFileBase64(path, cap - bytes, async (fileBytes) => {
          const nextCap = await ensureCapacity(bytes + fileBytes)
          return nextCap - bytes
        })
        cap = bytes + res.limit
        bytes += res.bytesRead
        files.push({ name, body: res.body })
      }
    }
    await visit(base)
  }
  check(files.length, 'No supported session files')
  return Buffer.from(JSON.stringify({ sid, files }))
}
export function restoreSession(j: Job) {
  const sid = j.session
  if (!sid) return
  validId(sid, j.endpoint.engine)
  const packet = JSON.parse(readFileSync(archivePath, 'utf8'))
  if (j.endpoint.engine === 'opencode') {
    check(packet.info?.id === sid, 'OpenCode archive mismatch')
    execFileSync(
      process.env.OMEN_ENGINE_BIN || '/opt/engine',
      [
        'session',
        'import',
        archivePath,
        '--directory',
        process.env.OMEN_WORK_DIR || '/work',
        '--standalone',
      ],
      { timeout: 30000, stdio: 'ignore' },
    )
    return
  }
  if (j.endpoint.engine === 'gemini') {
    check(
      packet &&
        typeof packet === 'object' &&
        packet.engine === 'gemini' &&
        typeof packet.conversationId === 'string' &&
        GEMINI_CONVERSATION_ID_RE.test(packet.conversationId) &&
        (packet.sid === undefined ||
          (typeof packet.sid === 'string' && GEMINI_ID_RE.test(packet.sid))) &&
        (packet.sessionId === undefined ||
          (typeof packet.sessionId === 'string' && GEMINI_SESSION_ID_RE.test(packet.sessionId))) &&
        (packet.sid === sid || packet.sessionId === sid || packet.conversationId === sid),
      'Gemini archive mismatch',
    )
    const sessionsDir = join(geminiDataDir(), 'sessions')
    mkdirSync(sessionsDir, { recursive: true, mode: 0o700 })
    check(lstatSync(sessionsDir).isDirectory(), 'Unsafe Gemini sessions directory')
    const stubSid =
      typeof packet.sessionId === 'string' && GEMINI_SESSION_ID_RE.test(packet.sessionId)
        ? packet.sessionId
        : typeof packet.sid === 'string' && GEMINI_SESSION_ID_RE.test(packet.sid)
          ? packet.sid
          : 'g_' + createHash('sha256').update(packet.conversationId).digest('hex').slice(0, 16)
    check(GEMINI_SESSION_ID_RE.test(stubSid), 'Invalid Gemini session stub ID')
    const curReq = sanitizeGeminiMetaId(packet.requestId)
    const curRes = sanitizeGeminiMetaId(packet.responseId)
    const parReq = sanitizeGeminiMetaId(packet.parentRequestId)
    const parRes = sanitizeGeminiMetaId(packet.parentResponseId)
    const hasCurPair = Boolean(curReq && curRes)
    const hasParPair = Boolean(parReq && parRes)
    const req = hasCurPair ? curReq : hasParPair ? parReq : undefined
    const res = hasCurPair ? curRes : hasParPair ? parRes : undefined
    const stubPath = join(sessionsDir, `${stubSid}.json`)
    const syncedFiles = sanitizeGeminiSyncedFiles(packet)
    const stub = JSON.stringify({
      sessionId: stubSid,
      conversationId: packet.conversationId,
      ...(syncedFiles ? { syncedFiles } : {}),
      ...(req && res
        ? {
            requestId: req,
            responseId: res,
            parentRequestId: req,
            parentResponseId: res,
          }
        : {}),
      status: 'completed',
      resumable: true,
      updatedAt: Date.now(),
    })
    writeSessionStubNoFollow(stubPath, stub)
    return
  }
  check(j.endpoint.engine === 'codex' || j.endpoint.engine === 'agy', 'Unsupported session engine')
  check(
    packet.sid === sid && Array.isArray(packet.files) && packet.files.length,
    'Session mismatch',
  )
  for (const f of packet.files) {
    const path = resolve(homedir(), f.name)
    check(path.startsWith(homedir() + sep) && belongs(j, f.name, sid), 'Invalid archive path')
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
    writeFileSync(path, Buffer.from(f.body, 'base64'), { flag: 'wx', mode: 0o600 })
  }
}
