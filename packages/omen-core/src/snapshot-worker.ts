import { parentPort, workerData } from 'node:worker_threads'
import { allocate, inspect, checkpoint, verifyWorkspace } from './work.js'
import type { Job } from './types.js'
const job: Job = workerData
if (job.workspace.kind === 'preparing') {
  const live = inspect(job.repo, job.repo.path, false)
  if (live.identity !== job.workspace.identity) throw Error('Source identity changed')
  parentPort!.postMessage(allocate(job.repo, job.task, true))
} else {
  verifyWorkspace({ ...job, expected: undefined })
  parentPort!.postMessage(checkpoint(job))
}
