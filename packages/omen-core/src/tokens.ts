import { closeSync, constants, fstatSync, openSync, readSync } from 'node:fs'
import { StringDecoder } from 'node:string_decoder'
import type { Tiktoken } from 'tiktoken'
import { get_encoding } from 'tiktoken'
import { isTransientFsError, OperationalFsError } from './profiles.js'
let codec: Tiktoken | undefined
function tokenizer() {
  return (codec ??= get_encoding('o200k_base'))
}
export const encode = (s: string) => tokenizer().encode(s, [], [])
const utf8 = new TextDecoder('utf-8', { fatal: true })
export function clip(text: string, max: number) {
  const a = encode(text)
  if (a.length <= max) return text
  for (let n = max; n > 0; n--)
    try {
      return utf8.decode(tokenizer().decode(a.slice(0, n)))
    } catch {}
  return ''
}
export function fill(texts: string[], budget: number) {
  // UTF-8 bytes upper-bound the BPE token count. Fast-path short wait
  // summaries, including failed and cancelled tasks without any answer.
  if (texts.reduce((n, s) => n + Buffer.byteLength(s), 0) <= budget) return texts.slice()
  const result = texts.map(() => ''),
    ordered = texts.map((s, i) => ({ s, i, n: encode(s).length })).sort((a, b) => a.n - b.n)
  for (const [j, t] of ordered.entries()) {
    result[t.i] = clip(t.s, Math.floor(budget / (texts.length - j)))
    budget -= encode(result[t.i]).length
  }
  return result
}
export function page(text: string, start: number, max: number) {
  const fragment = text.slice(start, start + max * 128 + 128)
  const content = clip(fragment, max)
  const end = start + content.length
  return { content, next: end < text.length ? end : null }
}

// R49 P2-12: Bounded streaming artifact pager (`O_NONBLOCK | O_NOFOLLOW` + `fstatSync().isFile()`)
// supporting arbitrarily large (>64 MiB) logs in O(1) memory while preserving exact UTF-16 cursor
// pagination semantics and stopping as soon as the requested window is filled!
export function readArtifactPage(
  filePath: string,
  start: number,
  max: number,
): { content: string; next: number | null } {
  const safeStart = Math.max(0, Math.floor(start))
  const windowChars = max * 128 + 128
  const targetEnd = safeStart + windowChars
  let fd: number | undefined
  try {
    const flags = constants.O_RDONLY | (constants.O_NONBLOCK ?? 0) | (constants.O_NOFOLLOW ?? 0)
    fd = openSync(filePath, flags)
    const st = fstatSync(fd)
    if (!st.isFile()) {
      throw Error('Artifact unreadable: not a regular file')
    }
    const decoder = new StringDecoder('utf8')
    const buf = Buffer.allocUnsafe(256 * 1024)
    let charPos = 0
    const parts: string[] = []
    let collected = 0
    let eof = false
    let hasTrailingChars = false
    const consumeText = (chunk: string) => {
      if (!chunk.length) return
      const chunkStart = charPos
      const chunkEnd = chunkStart + chunk.length
      charPos = chunkEnd
      if (chunkEnd <= safeStart) return
      if (chunkStart >= targetEnd) {
        hasTrailingChars = true
        return
      }
      const sliceStart = Math.max(0, safeStart - chunkStart)
      const sliceEnd = Math.min(chunk.length, targetEnd - chunkStart)
      if (sliceEnd > sliceStart) {
        const piece = chunk.slice(sliceStart, sliceEnd)
        parts.push(piece)
        collected += piece.length
      }
      if (chunkEnd > targetEnd) hasTrailingChars = true
    }
    for (;;) {
      if (collected >= windowChars && hasTrailingChars) break
      const n = readSync(fd, buf, 0, buf.length, null)
      if (n === 0) {
        eof = true
        consumeText(decoder.end())
        break
      }
      consumeText(decoder.write(buf.subarray(0, n)))
      if (collected >= windowChars) {
        // Probe whether any more bytes remain without decoding the rest of the file:
        if (!hasTrailingChars) {
          const probe = readSync(fd, buf, 0, 1, null)
          if (probe === 0) {
            eof = true
            consumeText(decoder.end())
          } else {
            hasTrailingChars = true
          }
        }
        break
      }
    }
    const fragment = parts.length <= 1 ? (parts[0] ?? '') : parts.join('')
    const content = clip(fragment, max)
    const end = safeStart + content.length
    const hasMore = content.length < fragment.length || hasTrailingChars || !eof
    return { content, next: hasMore && end < charPos ? end : hasMore && !eof ? end : null }
  } catch (e: any) {
    if (e?.code === 'ENOENT' || e?.code === 'ENOTDIR') {
      throw Error('Artifact unavailable')
    }
    if (isTransientFsError(e)) {
      throw new OperationalFsError(
        'Transient filesystem error reading artifact ' + filePath + ': ' + (e?.message ?? String(e)),
        e?.code,
      )
    }
    if (e instanceof Error && e.message.startsWith('Artifact ')) throw e
    throw Error('Artifact unreadable: ' + (e?.message ?? String(e)))
  } finally {
    if (fd !== undefined) {
      try {
        closeSync(fd)
      } catch {}
    }
  }
}
