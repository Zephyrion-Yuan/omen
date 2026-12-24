import { parentPort } from 'node:worker_threads'
import { snapshotSession } from './sessions.js'
// Serial requests from engine.ts. Keep JSON parsing, base64 encoding and native
// transfer work away from both protocol readers.
parentPort!.on('message', async ({ job, sid, endpoint }) => {
  try {
    const data = await snapshotSession(job, sid, endpoint)
    const bytes = new Uint8Array(data)
    parentPort!.postMessage(bytes, [bytes.buffer])
  } catch {
    parentPort!.postMessage(null)
  }
})
