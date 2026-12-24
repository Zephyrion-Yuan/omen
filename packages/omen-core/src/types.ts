import { z } from 'zod'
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
export const engine = z.enum(['codex', 'opencode', 'agy'])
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
  workerBudgetMiB: z.int().min(256).max(1048576).default(6144),
  maxMux: z
    .strictObject({
      codex: z.int().min(1).max(16).default(8),
      opencode: z.int().min(1).max(16).default(8),
      agy: z.literal(1).default(1),
    })
    .prefault({}),
  codexSessionMiB: z.int().min(8).max(1024).default(12),
  opencodeSessionMiB: z.int().min(12).max(1024).default(16),
  maxColdStarts: z.int().min(1).max(32).default(4),
  maxWriters: z.int().min(1).max(64).default(3),
  maxVerifiers: z.int().min(1).max(32).default(2),
  maxIdleHosts: z.int().min(0).max(64).default(4),
  initialWindow: z.int().min(1).max(256).default(4),
  writerMiB: z.int().min(512).max(131072).default(1536),
  codexMiB: z.int().min(256).max(65536).default(384),
  opencodeMiB: z.int().min(384).max(65536).default(640),
  agyMiB: z.int().min(256).max(65536).default(512),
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
export type RepoFacts = {
  writerKind?: 'git' | 'copy'
  deps: string[]
  toolDirs: string[]
  verify: string[]
  verifyKind: 'command' | 'integrity'
  scopedVerify?: string[]
  verifyExplicit?: boolean
  envFingerprint?: string
}
const goal = z.string().trim().min(1).max(32000)
export const nodeSpec = z.strictObject({
  id: name,
  goal,
  role: name,
  model: sourceId.optional(),
  access: access.default('ro'),
  deps: z.array(name).max(256).default([]),
  verify: z.string().max(500).optional(),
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
    waitMs: ms.default(0),
    resume: name.optional(),
  }),
  wait: z.strictObject({
    key: key.optional(),
    run: name.optional(),
    targets: z.array(name).max(258).optional(),
    after: z.int().nonnegative().default(0),
    mode: z.enum(['any', 'all']).default('any'),
    ms: ms.default(0),
  }),
  read: z.strictObject({
    ref: name,
    task: name.optional(),
    cursor: z.int().min(0).default(0),
    tokens: z.int().min(4).max(8192).default(800),
    part: z
      .enum([
        'answer',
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
}
export type Submit = z.infer<typeof requests.run>
export type Control = z.infer<typeof requests.control>
export type Query = z.infer<typeof requests.wait>
export type View = z.infer<typeof requests.read>
export type Roster = z.infer<typeof requests.roster>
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
export type Outcome = {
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
  // Provider-reported totals override estimates from configured prices.
  measuredMicroUsd?: number
  generation?: string
  quota?: Quota
  warm?: boolean
  usageCumulative?: Record<string, number>
  timings?: Timings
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
  timeout: number
  expected?: string
  session?: string
  authEpoch?: number
  routingRevision?: string
  repoKey?: string
  hostId?: string
  width?: number
  hostLimitMiB?: number
  memoryMiB?: number
  providerEpoch?: number
  sourceEpoch?: number
  quotaRequired?: boolean
  previousUsage?: Record<string, number>
  generation?: string
  resumeFrom?: string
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
