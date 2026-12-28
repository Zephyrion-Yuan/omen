import { parentPort } from 'node:worker_threads'
import { snapshotSession } from './sessions.js'

// Bounded archive worker supporting in-place budget promotion (avoids re-downloading large
// OpenCode exports while strictly bounding aggregate pre-allocated raw archive memory).
let pendingPromote: { resolve: (cap: number) => void; reject: (e: Error) => void } | undefined

parentPort!.on('message', async (msg: any) => {
  if (msg?.op === 'promoted') {
    const p = pendingPromote
    pendingPromote = undefined
    if (p) {
      if (msg.action === 'defer') p.reject(Error('ARCHIVE_DEFER_EXCLUSIVE'))
      else if (typeof msg.maxBytes === 'number' && msg.maxBytes > 0) p.resolve(msg.maxBytes)
      else p.reject(Error('ARCHIVE_EXCEEDS_BUDGET'))
    }
    return
  }
  const { job, sid, endpoint, maxBytes, canPromote } = msg
  try {
    const data = await snapshotSession(
      job,
      sid,
      endpoint,
      maxBytes,
      canPromote
        ? () =>
            new Promise<number>((resolve, reject) => {
              pendingPromote = { resolve, reject }
              parentPort!.postMessage({ op: 'promote' })
            })
        : undefined,
    )
    // Zero-copy ArrayBuffer transfer when Buffer owns its full ArrayBuffer (all payloads >4 KiB).
    const bytes =
      data.byteOffset === 0 && data.byteLength === data.buffer.byteLength
        ? new Uint8Array(data.buffer)
        : Uint8Array.from(data)
    parentPort!.postMessage({ ok: true, bytes }, [bytes.buffer])
  } catch (e: any) {
    pendingPromote = undefined
    const text = String(e?.message ?? e ?? '')
    parentPort!.postMessage({
      ok: false,
      oversized: text.includes('ARCHIVE_EXCEEDS_BUDGET'),
      retryExclusive: text.includes('ARCHIVE_DEFER_EXCLUSIVE'),
    })
  }
})
