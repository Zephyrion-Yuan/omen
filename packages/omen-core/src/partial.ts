import { constants } from 'node:fs'
import { open } from 'node:fs/promises'
import { join } from 'node:path'
import { readRegularFileNonBlockingSync } from './fs-errors.js'
import { deltaIdentity, routingId } from './tool-events.js'
import { clip } from './tokens.js'

export const MAX_PARTIAL_BYTES = 64 * 1024 * 1024
type Options = {
  folder: string
  cursor: number
  tokens: number
  threadId?: string
  turnId?: string
  stopReason?: string
  maxBytes?: number
  signal?: AbortSignal
}
export type PartialRequest = Options & { mode: 'read-partial'; signal: AbortSignal }
type Draft = { chars: number; window: string; seen?: Set<string> }
type Flags = {
  gapsDetected?: true
  outOfOrderDetected?: true
  truncated?: true
  identityAmbiguous?: true
}
const id = (v: unknown): v is string => typeof v === 'string' && v.trim().length > 0

// The task may already point to another attempt. Only use this attempt's result
// for metadata, never for draft content or a verification decision.
function metadata(folder: string) {
  const result = readRegularFileNonBlockingSync(join(folder, 'result'), 1024 * 1024)
  if (result.ok) {
    try {
      const r = JSON.parse(result.data.toString())
      const reasons = ['deadline_exceeded', 'user_cancelled', 'engine_interrupted', 'host_lost', 'auth_failed', 'completed']
      return {
        stopReason: reasons.includes(r.stopReason) ? r.stopReason : undefined,
        threadId: id(r.session) ? r.session : undefined,
      }
    } catch {}
  }
  return {}
}

export async function readPartial(opts: Options) {
  const { folder, cursor, tokens, signal, maxBytes = MAX_PARTIAL_BYTES } = opts
  signal?.throwIfAborted()
  const saved = opts.stopReason && opts.threadId ? {} : metadata(folder)
  const stopReason = opts.stopReason ?? saved.stopReason
  const base = { incomplete: true, verified: false, source: 'events', ...(stopReason && { stopReason }) } as const
  const flags: Flags = {}
  const empty = (reason: string) => ({
    ...base, ...flags, recoverable: false, recoverableChars: 0, content: '', next: null, reason,
  })
  const thread = opts.threadId || saved.threadId
  let activeThread = thread, activeTurn = opts.turnId
  let ended = false, seq = -1
  // Map order is start order. Only live final messages get a page window.
  const items = new Map<string, Draft | undefined>()
  // Suppressed rows can establish identity, but cannot start or complete a draft.
  const itemClaims = new Map<string, { type?: string; phase?: string | null }>()
  function claim(key: string, type?: string, phase?: string | null) {
    const prior = itemClaims.get(key)
    if (!prior) itemClaims.set(key, { type, phase })
    else if ((type !== undefined && prior.type !== undefined && type !== prior.type) ||
             (phase !== undefined && prior.phase !== undefined && phase !== prior.phase))
      flags.identityAmbiguous = true
    else {
      prior.type ??= type
      if (prior.phase === undefined) prior.phase = phase
    }
  }
  function advance(n?: number) {
    if (n === undefined) return true
    if (!Number.isSafeInteger(n) || n < 0) {
      flags.gapsDetected = true
      return false
    }
    if (n < seq) flags.outOfOrderDetected = true
    if (n <= seq) return false
    if (n > Math.max(seq, 0) + 1) flags.gapsDetected = true
    seq = n
    return true
  }
  function accept(row: any) {
    const e = row?.event ?? row
    const ordered = advance(row?.seq)
    if (e === 'end') return
    const method = e?.method
    if (typeof method !== 'string') {
      flags.gapsDetected = true
      return
    }
    if (method === 'omen/unattributedEvent') flags.identityAmbiguous = true
    const turn = method === 'turn/started' || method === 'turn/completed'
    const delta = method === 'item/agentMessage/delta'
    const started = method === 'item/started'
    if (!turn && !delta && !started && method !== 'item/completed') return
    const p = e.params, item = p?.item
    const sid = p?.threadId, tid = p?.turnId === undefined ? p?.turn?.id : p.turnId
    if (!id(sid) || !id(tid) ||
        routingId(sid, p.thread?.id, item?.threadId, item?.thread?.id) === null ||
        routingId(tid, p.turn?.id, item?.turnId, item?.turn?.id) === null) {
      flags.identityAmbiguous = true
      return
    }
    // Only an authoritative binding can exclude a different lane. A start
    // observed in the event file cannot resolve competing identities.
    if ((thread && sid !== thread) || (opts.turnId && tid !== opts.turnId)) return
    if ((activeThread && sid !== activeThread) || (activeTurn && tid !== activeTurn)) {
      flags.identityAmbiguous = true
      return
    }
    // Even a duplicate or late row can contradict the attempt's identity.
    activeThread ??= sid
    activeTurn ??= tid
    const key = delta ? p.itemId : item?.id
    if (turn) {
      if (method === 'turn/completed' && typeof p?.phase === 'string' && p.phase !== 'final_answer')
        flags.identityAmbiguous = true
      const terminal = p.turn?.items
      if (method === 'turn/completed' && Array.isArray(terminal)) {
        for (const v of terminal) {
          if (routingId(sid, v?.threadId, v?.thread?.id) === null ||
              routingId(tid, v?.turnId, v?.turn?.id) === null)
            flags.identityAmbiguous = true
          if (id(v?.id)) claim(v.id, v.type, v.phase)
        }
      }
    } else {
      if (!id(key) || (item?.id !== undefined && item.id !== key) ||
          (p.itemId !== undefined && p.itemId !== key) ||
          (started && (!id(item.type) || (item.type === 'agentMessage' && item.phase != null && !id(item.phase))))) {
        flags.identityAmbiguous = true
        return
      }
      const phase = started && item.type === 'agentMessage' ? item.phase ?? null : item?.phase
      if (item) claim(key, item.type, phase)
      if (delta || p.phase !== undefined) claim(key, delta ? 'agentMessage' : undefined, p.phase)
      if (delta && !items.has(key)) flags.identityAmbiguous = true
    }
    if (!ordered) return
    if (ended) {
      flags.outOfOrderDetected = true
      return
    }
    if (turn) {
      ended = method === 'turn/completed'
      return
    }
    if (started) {
      const { type, phase } = item
      if (!items.has(key)) {
        const final = type === 'agentMessage' && phase === 'final_answer'
        items.set(key, final ? { chars: 0, window: '' } : undefined)
      }
      return
    }
    if (method === 'item/completed') {
      items.set(key, undefined)
      return
    }
    const draft = items.get(key)
    if (!draft) return
    if (typeof p.delta !== 'string') {
      flags.gapsDetected = true
      return
    }
    const stable = deltaIdentity(row, p)
    if (stable !== undefined) {
      if (draft.seen?.has(stable)) return
      draft.seen ??= new Set()
      draft.seen.add(stable)
    }
    const offset = Math.max(0, cursor - draft.chars)
    const room = tokens * 128 + 128 - draft.window.length
    if (room > 0) draft.window += p.delta.slice(offset, offset + room)
    draft.chars += p.delta.length
  }

  const decoder = new TextDecoder('utf-8', { fatal: true })
  let corruptTail = false
  function parse(bytes: Buffer) {
    let row
    try {
      row = JSON.parse(decoder.decode(bytes))
    } catch {
      flags.gapsDetected = corruptTail = true
      return
    }
    corruptTail = false
    accept(row)
  }
  let file
  try {
    file = await open(join(folder, 'events'), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const st = await file.stat()
    signal?.throwIfAborted()
    if (!st.isFile()) return empty('Events unreadable: not a regular file')
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 0 || st.size > maxBytes) {
      flags.truncated = true
      return empty('Events exceed the partial recovery byte limit')
    }
    if (!st.size) return empty('Empty events file')
    // Pin the end even if a live writer keeps appending. Decode only whole lines.
    const stream = file.createReadStream({ end: st.size - 1, signal, autoClose: false })
    // Codex allows 16 MiB frames. Leave space for the journal envelope.
    const lineLimit = 16 * 1024 * 1024 + 1024
    let pending: Buffer[] = [], length = 0
    for await (const chunk of stream) {
      signal?.throwIfAborted()
      let start = 0
      for (let i = chunk.indexOf(10); i !== -1; i = chunk.indexOf(10, start)) {
        const part = chunk.subarray(start, i)
        if (length + part.length > lineLimit) flags.gapsDetected = flags.truncated = true
        else parse(pending.length ? Buffer.concat([...pending, part]) : part)
        pending = []
        length = 0
        start = i + 1
      }
      length += chunk.length - start
      if (length > lineLimit) flags.gapsDetected = flags.truncated = true
      else if (start < chunk.length) pending.push(chunk.subarray(start))
    }
    if (pending.length && length <= lineLimit) parse(Buffer.concat(pending))
    if (corruptTail) flags.truncated = true
    if (stream.bytesRead < st.size) flags.truncated = flags.gapsDetected = true
  } catch (error: any) {
    signal?.throwIfAborted()
    return empty(error?.code === 'ENOENT' ? 'Missing events file' : 'Events unreadable')
  } finally {
    await file?.close()
  }
  signal?.throwIfAborted()
  let latest: Draft | undefined, itemId: string | undefined
  for (const [key, draft] of items) {
    if (draft) {
      latest = draft
      itemId = key
    }
  }
  if (flags.identityAmbiguous)
    return empty('Ambiguous thread, turn or final_answer item identity')
  if (!latest?.chars)
    return empty(flags.gapsDetected ? 'Corrupt or truncated events' : 'No incomplete final_answer deltas')
  const content = clip(latest.window, tokens)
  const end = cursor + content.length
  return {
    ...base, ...flags, recoverable: true, itemId, recoverableChars: latest.chars,
    content, next: end < latest.chars ? end : null,
  }
}
