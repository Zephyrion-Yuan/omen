// Runs inside the sandbox. The host sees an opaque data stream, never a
// sandbox-supplied file path. Login databases are not session archives.
import { readFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { lstat, open, realpath, readdir } from 'node:fs/promises'
import { dirname, join, relative, resolve, sep } from 'node:path'
import { homedir } from 'node:os'
import { execFileSync } from 'node:child_process'
import { StringDecoder } from 'node:string_decoder'
import { check } from './paths.js'
import type { Job } from './types.js'

export const SESSION_ARCHIVE_LIMIT = 64 * 1024 * 1024
export const archivePath = process.env.OMEN_ARCHIVE_PATH || '/run/omen/resume.json'
function roots(j: Job) {
  return j.endpoint.engine === 'codex'
    ? ['.codex/sessions']
    : ['.gemini/antigravity-cli/conversations', '.gemini/antigravity-cli/brain']
}
function validId(s: string) {
  check(/^[\w-]{1,140}$/.test(s), 'Invalid native session ID')
}
function belongs(j: Job, name: string, sid: string) {
  const parts = name.split('/')
  if (parts.some((p) => !p || p === '.' || p === '..')) return false
  if (!roots(j).some((root) => name.startsWith(root + '/'))) return false
  if (j.endpoint.engine === 'codex')
    return name.endsWith('-' + sid + '.jsonl') || name.endsWith('/' + sid + '.jsonl')
  return parts.includes(sid) || parts.at(-1)!.startsWith(sid + '.')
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
  validId(sid)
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
  validId(sid)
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
