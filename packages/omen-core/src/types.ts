import { z } from 'zod'
import { MAX_MUX_WIDTH } from './limits-const.js'
export const name = z
  .string()
  .regex(/^[A-Za-z0-9][\w.-]{0,90}$/)
  .refine((x) => !['prototype', 'constructor', '__proto__'].includes(x))
export const sourceId = z
  .string()
  .max(230)
  .regex(/^[A-Za-z0-9][\w.~-]*(?:\/[\w.+:~-]+)*$/)
  .refine((s) =>
    s.split('/').every((k) => !['.', '..', '__proto__', 'prototype', 'constructor'].includes(k)),
  )
export const sourceSelector = z.union([z.literal('*'), z.array(sourceId).max(256)])
const list = z.array(name).max(128)
export const access = z.enum(['ro', 'rw'])
export const engine = z.enum(['codex', 'opencode', 'agy', 'gemini'])
export const egressHost = z
  .string()
  .min(1)
  .max(255)
  .regex(/^(?:\*\.)?[A-Za-z0-9.-]+(?::\d{1,5})?$/)
export const endpoint = z.strictObject({
  engine,
  provider: name,
  model: z.string().regex(/^[\w][\w.:/+~-]{0,180}$/),
  pool: name,
  effort: name.optional(),
  enabled: z.boolean().default(false),
  tier: z.int().min(0).max(4),
  caps: list,
  groups: list.min(1),
  priority: z.int().min(0).default(10),
  limit: z.int().min(1).max(1000).default(128),
  cost: z.int().min(0).max(1e10).default(1),
  account: name.default('default'),
  quota: z.enum(['native', 'manual', 'passive']).default('passive'),
  quotaBucket: name.optional(),
  // USD millionths per million tokens. No floating point money in the ledger.
  pricing: z
    .strictObject({
      reserve: z.int().positive().max(1e11),
      input: z.int().nonnegative().max(1e12),
      output: z.int().nonnegative().max(1e12),
      cached: z.int().nonnegative().max(1e12).optional(),
      daily: z.int().positive().max(1e13).optional(),
      version: name,
    })
    .optional(),
  context: z.int().nonnegative().default(0),
  egressHosts: z.array(egressHost).max(32).optional(),
})
const role = z.strictObject({
  tier: z.int().min(1).max(4),
  caps: list,
  chain: list,
  context: z.int().nonnegative().default(0),
})
const repo = z.strictObject({
  path: z.string().min(1),
  automatic: z.boolean().optional(),
  write: z.boolean().default(false),
  network: z.boolean().default(false),
  web: z.boolean().default(false),
  warmMs: z.int().min(0).max(300000).default(30000),
  cacheVerification: z.boolean().default(false),
  sources: sourceSelector.default('*'),
  accountScope: z.enum(['shared', 'isolated']).default('shared'),
  toolDirs: z.array(z.string().min(1)).max(32).default([]),
  deps: z
    .array(z.string().regex(/^[\w.-]+$/))
    .max(32)
    .default([]),
  verify: z.array(z.string().min(1)).max(64).default([]),
  egressHosts: z.array(egressHost).max(64).default([]),
})
const admission = z.strictObject({
  hostReserveMiB: z.int().min(512).max(1048576).default(4096),
  workerBudgetMiB: z.union([z.int().min(256).max(1048576), z.literal('auto')]).default('auto'),
  workerMaxMiB: z.int().min(256).max(1048576).optional(),
  adaptiveMemory: z.boolean().default(false),
  writerOvercommitRatio: z.number().min(1).max(4).default(1),
  readerReserveMiB: z.int().min(0).max(1048576).default(0),
  readerReserveSlots: z.int().min(0).max(256).default(0),
  readerReserveColdStarts: z.int().min(0).max(32).default(0),
  verifyReserveMiB: z.int().min(0).max(1048576).default(0),
  maxMux: z
    .strictObject({
      codex: z.int().min(1).max(MAX_MUX_WIDTH).default(8),
      opencode: z.int().min(1).max(MAX_MUX_WIDTH).default(8),
      agy: z.int().min(1).max(MAX_MUX_WIDTH).default(8),
      gemini: z.int().min(1).max(MAX_MUX_WIDTH).default(8),
    })
    .prefault({}),
  codexSessionMiB: z.int().min(8).max(1024).default(12),
  opencodeSessionMiB: z.int().min(12).max(1024).default(16),
  agySessionMiB: z.int().min(16).max(1024).default(64),
  geminiSessionMiB: z.int().min(4).max(1024).default(12),
  maxColdStarts: z.int().min(1).max(32).default(4),
  maxWriters: z.union([z.int().min(1).max(256), z.literal('auto')]).default('auto'),
  maxVerifiers: z.int().min(1).max(32).default(2),
  maxIdleHosts: z.int().min(0).max(64).default(4),
  initialWindow: z.int().min(1).max(256).default(4),
  writerMiB: z.int().min(512).max(131072).default(1536),
  codexMiB: z.int().min(256).max(65536).default(384),
  opencodeMiB: z.int().min(384).max(65536).default(640),
  agyMiB: z.int().min(256).max(65536).default(512),
  geminiMiB: z.int().min(128).max(65536).default(256),
}).transform((limits) => {
  // Keep explicit numeric budgets independent of the default 12 GiB auto ceiling.
  if (limits.workerBudgetMiB === 'auto') limits.workerMaxMiB ??= 12 * 1024
  return limits
})
export type Limits = z.infer<typeof admission>
export const config = z.strictObject({
  version: z.literal(2),
  capacity: z.int().min(1).max(256).default(128),
  maxNodes: z.int().min(1).max(256).default(128),
  admission: admission.prefault({}),
  maxAttempts: z.int().min(1).max(10).default(3),
  maxReviewRounds: z.int().min(0).max(4).default(2),
  maxSwitches: z.int().min(0).max(9).default(2),
  maxUpgrades: z.int().min(0).max(3).default(1),
  timeoutMs: z.int().min(1000).max(86400000).default(1800000),
  gcTtlHours: z.int().min(1).max(8760).default(168),
  daily: z.int().positive().default(1000),
  money: z
    .strictObject({
      daily: z.int().positive().max(1e13),
      perRun: z.int().positive().max(1e13),
      perTask: z.int().positive().max(1e13),
      maxUpgradeRatio: z.int().min(1).max(100).default(2),
    })
    .optional(),
  reservePercent: z.number().min(0).max(99).default(0),
  perRun: z.int().positive().default(512),
  perTask: z.int().positive().default(8),
  sources: z.record(sourceId, endpoint),
  roles: z.record(name, role),
  repos: z.record(name, repo),
  profiles: z.record(name, z.record(name, list)).default({}),
  autoGrant: z
    .strictObject({
      roots: z.array(z.string().min(2)).min(1),
      sources: z.union([z.literal('*'), z.array(sourceId).min(1)]).default('*'),
      network: z.boolean().default(false),
      write: z.boolean().default(false),
      web: z.boolean().default(false),
      byName: z.boolean().default(false),
    })
    .optional(),
  manageFromMcp: z.boolean().default(false),
})
export type Config = z.infer<typeof config>
export type Endpoint = z.infer<typeof endpoint>
export type Engine = Endpoint['engine']
export type Repo = Config['repos'][string]
export type SourceSelector = z.infer<typeof sourceSelector>
export const ENGINE_CAPABILITIES: Record<
  Engine,
  {
    readonly writable: boolean
    readonly requiresNetwork: boolean
    readonly localTools: boolean
    readonly allowedCaps: readonly string[] | null
  }
> = {
  codex: {
    writable: true,
    requiresNetwork: false,
    localTools: true,
    allowedCaps: null,
  },
  opencode: {
    writable: true,
    requiresNetwork: false,
    localTools: true,
    allowedCaps: null,
  },
  agy: {
    writable: true,
    requiresNetwork: false,
    localTools: true,
    allowedCaps: null,
  },
  gemini: {
    writable: false,
    requiresNetwork: true,
    localTools: false,
    allowedCaps: ['read', 'plan', 'reason', 'audit'],
  },
}
export function engineSupportsAccess(eng: Engine, acc: 'ro' | 'rw'): boolean {
  return acc === 'ro' || ENGINE_CAPABILITIES[eng].writable
}
export function engineSupportsRole(
  eng: Engine,
  roleCaps: readonly string[],
  acc: 'ro' | 'rw' = 'ro',
): boolean {
  if (!engineSupportsAccess(eng, acc)) return false
  const allowed = ENGINE_CAPABILITIES[eng].allowedCaps
  return allowed === null || roleCaps.every((c) => allowed.includes(c))
}
export function engineAllowsNetwork(eng: Engine, repo: Pick<Repo, 'network'>): boolean {
  return !ENGINE_CAPABILITIES[eng].requiresNetwork || Boolean(repo.network)
}
export function engineSessionMiB(limits: Limits, eng: Engine): number {
  if (eng === 'codex') return limits.codexSessionMiB
  if (eng === 'opencode') return limits.opencodeSessionMiB
  if (eng === 'agy') return limits.agySessionMiB
  if (eng === 'gemini') return limits.geminiSessionMiB
  return 0
}
export type RepoFacts = {
  writerKind?: 'git' | 'copy'
  deps: string[]
  toolDirs: string[]
  verify: string[]
  verifyKind: 'command' | 'integrity'
  scopedVerify?: string[]
  verifyExplicit?: boolean
  verifyDiscoverySig?: string
  envFingerprint?: string
  unverifiable?: boolean
}
const goal = z.string().trim().min(1).max(32000)
export const gitDiffSpec = z.union([
  z.enum(['working', 'staged']),
  z
    .strictObject({
      mode: z.enum(['working', 'staged', 'ref']),
      ref: z
        .string()
        .trim()
        .min(1)
        .max(200)
        .refine((s) => !s.startsWith('-'), 'gitDiff ref must not start with "-"')
        .optional(),
    })
    .refine(
      (v) => v.mode !== 'ref' || Boolean(v.ref),
      'gitDiff.ref is required when mode is "ref"',
    ),
])
export const contextSpec = z.strictObject({
  files: z
    .array(z.string().min(1).max(1024).refine((s) => s.trim().length > 0, 'File path cannot be blank'))
    .max(64)
    .default([]),
  gitDiff: gitDiffSpec.optional(),
  includeWriterDiff: z.boolean().default(false),
})
export type ContextSpec = z.infer<typeof contextSpec>
export const nodeSpec = z.strictObject({
  id: name,
  goal,
  role: name,
  model: sourceId.optional(),
  access: access.default('ro'),
  deps: z.array(name).max(256).default([]),
  verify: z.string().max(500).optional(),
  context: contextSpec.optional(),
  requireContext: z.boolean().optional(),
})
export type NodeSpec = z.infer<typeof nodeSpec>
const key = z.string().min(1).max(180)
const ms = z.int().nonnegative().max(600000)
const repoId = z.union([
  name,
  z
    .string()
    .max(4096)
    .regex(/^(?:~)?\/[^\x00-\x1f]+$/),
  z.literal('.'),
  z.string().regex(/^agent:[\w.-]+:[\w.-]+$/),
])
const C1_ESCAPE_RE = /[\u0090\u0098\u009b\u009d\u009e\u009f]/

// Single-pass O(N) ECMA-48 + tmux DCS passthrough escape stripper.
// Never backtracks (even on repeated unterminated openers) and discards incomplete
// trailing sequences (e.g. OSC/DCS/CSI truncated by SQL substr()).
export function stripTerminalEscapes(s: string): string {
  if (s.indexOf('\x1b') === -1 && !C1_ESCAPE_RE.test(s)) return s
  const n = s.length
  let out = ''
  let chunkStart = 0
  let i = 0
  const skipOsc = (start: number): number => {
    let j = start
    while (j < n) {
      const ch = s.charCodeAt(j)
      if (ch === 0x07 || ch === 0x9c) return j + 1
      if (ch === 0x1b && j + 1 < n && s.charCodeAt(j + 1) === 0x5c) return j + 2
      j++
    }
    return n
  }
  const skipStringSeq = (start: number): number => {
    let j = start
    while (j < n) {
      const ch = s.charCodeAt(j)
      if (ch === 0x9c) return j + 1
      if (ch === 0x1b) {
        if (j + 1 < n && s.charCodeAt(j + 1) === 0x1b) {
          // tmux passthrough doubles embedded ESC bytes inside DCS
          j += 2
          continue
        }
        if (j + 1 < n && s.charCodeAt(j + 1) === 0x5c) return j + 2
      }
      j++
    }
    return n
  }
  const skipCsi = (start: number): number => {
    let j = start
    while (j < n && s.charCodeAt(j) >= 0x30 && s.charCodeAt(j) <= 0x3f) j++
    while (j < n && s.charCodeAt(j) >= 0x20 && s.charCodeAt(j) <= 0x2f) j++
    if (j >= n) return n
    const fin = s.charCodeAt(j)
    return fin >= 0x40 && fin <= 0x7e ? j + 1 : j
  }
  while (i < n) {
    const ch = s.charCodeAt(i)
    if (ch === 0x1b) {
      if (i > chunkStart) out += s.slice(chunkStart, i)
      if (i + 1 >= n) {
        i = n
        chunkStart = n
        break
      }
      const next = s.charCodeAt(i + 1)
      if (next === 0x5d) {
        i = skipOsc(i + 2)
      } else if (next === 0x50 || next === 0x58 || next === 0x5e || next === 0x5f) {
        i = skipStringSeq(i + 2)
      } else if (next === 0x5b) {
        i = skipCsi(i + 2)
      } else {
        let j = i + 1
        while (j < n && s.charCodeAt(j) >= 0x20 && s.charCodeAt(j) <= 0x2f) j++
        if (j >= n) i = n
        else {
          const fin = s.charCodeAt(j)
          i = fin >= 0x30 && fin <= 0x7e ? j + 1 : i + 1
        }
      }
      chunkStart = i
    } else if (ch === 0x9d) {
      if (i > chunkStart) out += s.slice(chunkStart, i)
      i = skipOsc(i + 1)
      chunkStart = i
    } else if (ch === 0x90 || ch === 0x98 || ch === 0x9e || ch === 0x9f) {
      if (i > chunkStart) out += s.slice(chunkStart, i)
      i = skipStringSeq(i + 1)
      chunkStart = i
    } else if (ch === 0x9b) {
      if (i > chunkStart) out += s.slice(chunkStart, i)
      i = skipCsi(i + 1)
      chunkStart = i
    } else {
      i++
    }
  }
  if (chunkStart < n) out += s.slice(chunkStart)
  return out
}
const callerStr = (max: number) =>
  z
    .string()
    .max(max)
    .transform((s) =>
      stripTerminalEscapes(s)
        .replace(/[\x00-\x1f\x7f-\x9f]/g, ' ')
        .trim(),
    )
export const callerMeta = z.strictObject({
  via: z.enum(['mcp', 'cli', 'unknown']).default('unknown'),
  client: callerStr(128).optional(),
  clientVersion: callerStr(64).optional(),
  cwd: callerStr(4096).optional(),
  pid: z.int().positive().max(2147483647).optional(),
  ppid: z.int().positive().max(2147483647).optional(),
  conversationId: callerStr(128).optional(),
  paneId: callerStr(64).optional(),
  remote: z.boolean().default(false),
})
export type CallerMeta = z.infer<typeof callerMeta>
export type PersistedCaller = CallerMeta & {
  session?: string
  reqKey?: string
}
export type PsCallerGroup = {
  id: string
  via: CallerMeta['via']
  client: string
  clientVersion?: string
  cwd?: string
  pid?: number
  ppid?: number
  conversationId?: string
  paneId?: string
  remote: boolean
  connected: boolean
  active: number
  running: number
  preparing: number
  queued: number
  total: number
  repos: string[]
}
export type PsAgentRow = {
  run: string
  reqKey?: string
  epoch: number
  paused: boolean
  task: string
  name: string
  role: string
  workflow: string
  phase: string
  active: boolean
  access: 'ro' | 'rw'
  source?: string
  requestedModel?: string
  repo: string
  repoPath?: string
  workspacePath?: string
  attempt?: string
  hostId?: string
  tries: number
  createdAt: number
  startedAt?: number
  endedAt?: number
  elapsedMs: number
  goal: string
  reason?: string
  callerGroupId: string
  caller?: {
    via: CallerMeta['via']
    client: string
    clientVersion?: string
    cwd?: string
    pid?: number
    ppid?: number
    conversationId?: string
    paneId?: string
    session?: string
    remote: boolean
    connected: boolean
  }
}
export type PsHostRow = {
  id: string
  state: string
  used: number
  width: number
  writer: boolean
  reservedMiB: number
  hardLimitMiB?: number
  measuredMiB?: number
  committedMiB?: number
  source?: string
  repo?: string
  createdAt: number
  ageMs: number
}
export type PsSnapshot = {
  now: number
  all: boolean
  filtered: boolean
  summary: {
    activeAgents: number
    runningAgents: number
    preparingAgents: number
    queuedAgents: number
    activeRuns: number
    activeHosts: number
    idleHosts: number
    reservedMiB: number
    activeCallerSessions: number
    shownAgents: number
  }
  callers: PsCallerGroup[]
  agents: PsAgentRow[]
  hosts: PsHostRow[]
}
const singleWait = z.strictObject({
  key: key.optional(),
  run: name.optional(),
  targets: z.array(name).max(258).optional(),
  after: z.int().nonnegative().default(0),
  mode: z.enum(['any', 'all']).default('any'),
  ms: ms.default(0),
})
const batchWait = z
  .strictObject({
    runs: z.array(name).min(1).max(256),
    cursors: z.record(name, z.int().nonnegative()).optional(),
    mode: z.enum(['any', 'all']).default('any'),
    ms: ms.default(120000),
  })
  .superRefine(({ runs, cursors }, ctx) => {
    const ids = new Set(runs)
    if (ids.size !== runs.length) ctx.addIssue({ code: 'custom', message: 'Duplicate run ID' })
    if (Object.keys(cursors ?? {}).some((id) => !ids.has(id)))
      ctx.addIssue({ code: 'custom', message: 'Cursor for run outside wait set' })
  })
export type BatchWait = z.infer<typeof batchWait>
export const requests = {
  run: z.strictObject({
    key,
    repo: repoId,
    goal,
    role: name.optional(),
    model: sourceId.optional(),
    profile: name.optional(),
    caps: list.default([]),
    access: access.default('ro'),
    overrides: z.record(name, list.min(1)).default({}),
    workflow: z.enum(['single', 'review4', 'implement-audit', 'plan']).default('single'),
    nodes: z.array(nodeSpec).min(1).max(256).optional(),
    context: contextSpec.optional(),
    waitMs: ms.default(0),
    resume: name.optional(),
  }),
  wait: z.union([singleWait, batchWait]),
  read: z.strictObject({
    ref: name,
    task: name.optional(),
    cursor: z.int().min(0).default(0),
    tokens: z.int().min(4).max(8192).default(800),
    part: z
      .enum([
        'answer',
        'partial',
        'transcript',
        'events',
        'diff',
        'staged',
        'verify',
        'checkpoint',
        'changes',
        'stderr',
        'operations',
        'result',
      ])
      .default('answer'),
  }),
  control: z.strictObject({
    key,
    target: name,
    epoch: z.int().positive(),
    op: z.enum(['adopt', 'cancel', 'pause', 'resume', 'accept', 'retry', 'integrate']),
    input: goal.optional(),
    merge: z.boolean().optional(),
  }),
  roster: z.strictObject({
    op: z
      .enum([
        'list',
        'check',
        'show',
        'resolve',
        'sync',
        'enable',
        'disable',
        'prefer',
        'bind',
        'chain',
        'add',
        'remove',
      ])
      .default('list'),
    repo: repoId.optional(),
    access: access.optional(),
    role: name.optional(),
    source: sourceId.optional(),
    pool: name.optional(),
    chain: list.optional(),
    rev: z.string().optional(),
    scope: z.enum(['session', 'user']).default('session'),
  }),
  ps: z.strictObject({
    all: z.boolean().default(false),
    limit: z.int().min(1).max(200).default(20),
    repo: z.string().trim().min(1).max(512).optional(),
    caller: z.string().trim().min(1).max(512).optional(),
  }),
}
export type Submit = z.infer<typeof requests.run>
export type Control = z.infer<typeof requests.control>
export type Query = z.infer<typeof singleWait>
export type View = z.infer<typeof requests.read>
export type Roster = z.infer<typeof requests.roster>
export type PsQuery = z.infer<typeof requests.ps>
export type WorkspaceLease = { path: string; identity: string } & (
  | { kind: 'preparing'; writer: true }
  | {
      kind: 'reader'
      writer: false
      originKind?: 'repo' | 'git' | 'copy'
      sourceTask?: string
      copyBaseline?: string
      copyOriginIdentity?: string
    }
  | { kind: 'git'; writer: true; common: string; branch: string; base: string }
  | { kind: 'copy'; writer: true; origin: string; originIdentity: string; baseline: string }
)
export type Fault =
  | 'prepare'
  | 'environment_changed'
  | 'input'
  | 'unsupported_tool'
  | 'unsupported_protocol'
  | 'quota'
  | 'auth'
  | 'billing'
  | 'limit'
  | 'overload'
  | 'host_lost'
  | 'transport'
  | 'policy'
  | 'context'
  | 'task'
  | 'crash'
  | 'unknown'
export type Quota = {
  remaining: number | null
  resetAt?: number
  observedAt: number
  origin: 'codex' | 'agy' | 'manual' | 'passive'
}
export const gcOptions = z.strictObject({
  ttlHours: z.int().min(1).max(8760).optional(),
  dryRun: z.boolean().default(false),
  pruneObjects: z.boolean().default(false),
  quarantineGraceMs: z.int().min(0).max(7 * 24 * 3600 * 1000).optional(),
})
export type GcOptions = z.infer<typeof gcOptions>
export type Timings = {
  queueMs?: number
  dispatchMs?: number
  engineStartMs?: number
  firstEventMs?: number
  ttftMs?: number
  runMs?: number
  verifyMs?: number
  totalMs?: number
}
export type ActualAttribution = {
  model: string
  thinkingLevel: string
  modeCategory: string
  slug: string
  downgraded: boolean
}
export type ContextEvidence = {
  files: { path: string; bytes: number; sha256: string }[]
  totalBytes: number
  gitDiffBytes: number
  gitDiffSha256?: string
  gitDiffSource?: string
  frozenWriterDigest?: string
  expectedFiles?: number
  expectedTextFiles?: number
  expectedMediaFiles?: number
  mode?: 'none' | 'media' | 'inline' | 'bundle'
  sentFiles?: number
  unchangedFiles?: number
  bundleBytes?: number
  inlinedFiles?: number
  inlineEncodedBytes?: number
  uploadedFiles?: number
  filesDelivered?: number
  bytesDelivered?: number
  truncated: boolean
}
export type AttemptDetails = {
  stopReason?: 'deadline_exceeded' | 'user_cancelled' | 'engine_interrupted' | 'host_lost' | 'auth_failed' | 'completed'
  possiblyExternal?: boolean
  externalEvidence?: string
  logFailed?: boolean
  turnCompleted?: boolean
  recoveryHint?: string
  usageReliable?: boolean
  billingUnconfirmed?: boolean
  snapshotMissing?: boolean
  activity?: {
    stage?: 'reasoning' | 'tool' | 'drafting_final' | 'idle' | 'completed'
    lastCommandAt?: number
    lastTextDeltaAt?: number
    finalMessageCompletedAt?: number
    lastHeartbeatAt?: number
    finalAnswerChars?: number
  }
}
export type Outcome = AttemptDetails & {
  answer: string
  transcript?: string
  deniedOps?: number
  resumable?: boolean
  sessionWarning?: string
  session?: string
  model?: string
  usage?: Record<string, number>
  fault?: Fault
  delay?: number
  reason?: string
  uncertain?: boolean
  prepareFailed?: boolean
  verified?: boolean
  verifiedDigest?: string
  verificationMismatch?: boolean
  changes?: string[]
  checkpoint?: string
  checkpointCorrupt?: boolean
  // Provider-reported totals override estimates from configured prices.
  measuredMicroUsd?: number
  generation?: string
  quota?: Quota
  warm?: boolean
  usageCumulative?: Record<string, number>
  timings?: Timings
  actual?: ActualAttribution
  contextEvidence?: ContextEvidence
  webUrl?: string
  localBackpressure?: boolean
}
export type Job = {
  attempt: string
  task: string
  run: string
  epoch: number
  source: string
  endpoint: Endpoint
  repo: Repo
  facts?: RepoFacts
  workspace: WorkspaceLease
  goal: string
  role?: string
  context?: ContextSpec
  requireContext?: boolean
  preparedDiffPath?: string
  preparedDiffSha256?: string
  preparedDiffSource?: string
  preparedDiffBytes?: number
  timeout: number
  expected?: string
  unlaunchedBaseline?: boolean
  expectedWriter?: { workspace: WorkspaceLease; digest: string }
  readerView?: {
    path: string
    identity: string
    viewId: string
    genId: string
    frozenGit?: {
      commonDir: string
      expectedCommonIdentity: string
      commitOid: string
      treeOid: string
    }
    depMounts?: { src: string; target: string; venvRoot?: string }[]
    depCacheOverlays?: Record<string, boolean>
    depStamps?: { path: string; stamp: string }[]
  }
  session?: string
  authEpoch?: number
  routingRevision?: string
  repoKey?: string
  hostId?: string
  width?: number
  hostLimitMiB?: number
  memoryMiB?: number
  admittedIncrement?: number
  providerEpoch?: number
  sourceEpoch?: number
  providerWidth?: number
  sourceWidth?: number
  quotaRequired?: boolean
  previousUsage?: Record<string, number>
  generation?: string
  resumeFrom?: string
  priorRef?: string | null
  depSnapshots?: Record<string, { ref: string | null; epoch: number; phase: string }>
  submittedAt?: number
  admittedAt?: number
  verifyWorkDir?: string
  verifyFrozenGit?: {
    commonDir: string
    expectedCommonIdentity: string
    commitOid: string
    treeOid: string
  }
  verifyDepMounts?: { src: string; target: string; venvRoot?: string }[]
  verifyDepCacheOverlays?: Record<string, boolean>
}
