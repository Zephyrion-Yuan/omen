import type { Outcome } from './types.js'

// Keep serialized outcomes below the 32e6-character readers in shared-box.ts and sandbox.ts.
export const MAX_ENGINE_FRAME_CHARS = 30_000_000
// Leave 4 MiB for host metadata under the scheduler's 64 MiB persisted JSON limit.
export const MAX_ENGINE_FRAME_UTF8_BYTES = 60 * 1024 * 1024
export type EngineFrame = { attempt?: string; outcome?: Outcome; [key: string]: unknown }

function fits(line: string, maxChars: number, maxBytes: number): boolean {
  return line.length <= maxChars && Buffer.byteLength(line, 'utf8') <= maxBytes
}

export function serializeEngineFrame(
  frame: EngineFrame,
  maxChars = MAX_ENGINE_FRAME_CHARS,
  maxBytes = MAX_ENGINE_FRAME_UTF8_BYTES,
): string {
  const { attempt, outcome } = frame
  let line = JSON.stringify(frame)
  if (!outcome || fits(line, maxChars, maxBytes)) return line

  // Measure the actual JSON, including escapes, before sacrificing a valid answer.
  if (outcome.transcript !== undefined) {
    line = JSON.stringify({ attempt, outcome: { ...outcome, transcript: undefined } })
    if (fits(line, maxChars, maxBytes)) return line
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
  if (fits(line, maxChars, maxBytes)) return line

  // If metadata alone overflows, keep each field that fits, billing first.
  line = JSON.stringify({ attempt, outcome: failure })
  for (const [key, value] of Object.entries(metadata)) {
    if (value === undefined) continue
    const next = JSON.stringify({ attempt, outcome: { ...failure, [key]: value } })
    if (fits(next, maxChars, maxBytes)) {
      Object.assign(failure, { [key]: value })
      line = next
    }
  }
  return line
}
