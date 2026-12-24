// Runs inside the sandbox. The host sees an opaque data stream, never a
// sandbox-supplied file path. Login databases are not session archives.
import { readFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { lstat, realpath, readFile, readdir } from 'node:fs/promises'
import { dirname, join, relative, resolve, sep } from 'node:path'
import { homedir } from 'node:os'
import { execFileSync } from 'node:child_process'
import { check } from './paths.js'
import type { Job } from './types.js'

const limit = 64 * 1024 * 1024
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
export async function snapshotSession(
  j: Job,
  sid: string,
  channel?: { base: string; password: string },
) {
  validId(sid)
  if (j.endpoint.engine === 'opencode') {
    check(channel, 'Missing archive server')
    const resp = await fetch(
      channel.base + '/api/experimental/session/' + encodeURIComponent(sid) + '/export',
      {
        headers: {
          authorization: 'Basic ' + Buffer.from('opencode:' + channel.password).toString('base64'),
        },
        signal: AbortSignal.timeout(8000),
        redirect: 'error',
      },
    )
    check(resp.ok && resp.body, 'Export unavailable')
    const chunks: Uint8Array[] = []
    let size = 0
    for await (const chunk of resp.body as unknown as AsyncIterable<Uint8Array>) {
      size += chunk.byteLength
      check(size <= limit, 'Export exceeds limit')
      chunks.push(chunk)
    }
    const { data } = JSON.parse(Buffer.concat(chunks).toString())
    check(data?.info?.id === sid, 'Wrong session export')
    return Buffer.from(JSON.stringify(data))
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
        bytes += st.size
        check(bytes <= limit && files.length < 4096, 'Session archive limit')
        files.push({ name, body: (await readFile(path)).toString('base64') })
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
