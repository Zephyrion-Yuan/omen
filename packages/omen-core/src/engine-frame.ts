import type { Outcome } from './types.js'

// Keep serialized outcomes below the 32e6-character readers in shared-box.ts and sandbox.ts.
export const MAX_ENGINE_FRAME_CHARS = 30_000_000
export type EngineFrame = { attempt?: string; outcome?: Outcome; [key: string]: unknown }

export function serializeEngineFrame(frame: EngineFrame, maxChars = MAX_ENGINE_FRAME_CHARS): string {
  const { attempt, outcome } = frame
  let line = JSON.stringify(frame)
  if (!outcome || line.length <= maxChars) return line

  // Measure the actual JSON, including escapes, before sacrificing a valid answer.
  if (outcome.transcript !== undefined) {
    line = JSON.stringify({ attempt, outcome: { ...outcome, transcript: undefined } })
    if (line.length <= maxChars) return line
  }

  const failure: Outcome = {
    answer: '',
    fault: 'task',
    reason: 'OUTPUT_TOO_LARGE: serialized outcome exceeds transport frame limit',
  }
  const metadata: Partial<Outcome> = {
    measuredMicroUsd: outcome.measuredMicroUsd,
    usage: outcome.usage,
    session: outcome.session,
    model: outcome.model,
    deniedOps: outcome.deniedOps,
    uncertain: outcome.uncertain,
    usageCumulative: outcome.usageCumulative,
    webUrl: outcome.webUrl,
    contextEvidence: outcome.contextEvidence,
  }
  line = JSON.stringify({ attempt, outcome: { ...failure, ...metadata } })
  if (line.length <= maxChars) return line

  // If metadata alone overflows, keep each field that fits, billing first.
  line = JSON.stringify({ attempt, outcome: failure })
  for (const [key, value] of Object.entries(metadata)) {
    if (value === undefined) continue
    const next = JSON.stringify({ attempt, outcome: { ...failure, [key]: value } })
    if (next.length <= maxChars) {
      Object.assign(failure, { [key]: value })
      line = next
    }
  }
  return line
}
