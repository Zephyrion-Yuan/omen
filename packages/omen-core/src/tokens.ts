import type { Tiktoken } from 'tiktoken'
import { get_encoding } from 'tiktoken'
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
